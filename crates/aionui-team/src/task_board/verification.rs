//! Final checks run in a disposable copy. The task ID stays stable across
//! repairs so all downstream consumers remain blocked until acceptance.
use super::*;
use crate::check_runner::RunCheckCompletion;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::path::{Component, Path, PathBuf};
use std::{fs, io};

pub(crate) struct Verification {
    row: TeamTaskRow,
    snapshot: Snapshot,
}

struct Snapshot {
    dir: tempfile::TempDir,
    root: PathBuf,
    scope: Vec<String>,
    fingerprint: [u8; 32],
    paths: Vec<PathBuf>,
}

fn invalid(reason: impl ToString) -> TeamError {
    TeamError::InvalidRequest(reason.to_string())
}

fn files(root: &Path) -> io::Result<Vec<PathBuf>> {
    let mut cmd = std::process::Command::new("git");
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(0x08000000);
    }
    let output = cmd
        .current_dir(root)
        .args([
            "ls-files",
            "--cached",
            "--others",
            "--exclude-standard",
            "-z",
            "--",
            ".",
        ])
        .output()?;
    if !output.status.success() {
        return Err(io::Error::other("Snapshot verification requires a Git workspace"));
    }
    let mut paths = Vec::new();
    for raw in output.stdout.split(|&v| v == 0).filter(|s| !s.is_empty()) {
        let rel = PathBuf::from(std::str::from_utf8(raw).map_err(io::Error::other)?);
        if rel.starts_with(".aionui-team") {
            continue;
        }
        if !rel.components().all(|p| matches!(p, Component::Normal(_))) {
            return Err(io::Error::other("Invalid snapshot path"));
        }
        let src = root.join(&rel);
        if !src.try_exists()? {
            continue;
        }
        if fs::symlink_metadata(&src)?.file_type().is_symlink()
            || !src.is_file()
            || !src.canonicalize()?.starts_with(root)
        {
            return Err(io::Error::other(
                "Snapshot cannot include symlinks, external paths or submodules",
            ));
        }
        paths.push(rel);
    }
    paths.sort();
    paths.dedup();
    if paths.is_empty() {
        return Err(io::Error::other("Empty verification snapshot"));
    }
    Ok(paths)
}

fn fingerprint(root: &Path, paths: &[PathBuf], scope: &[String]) -> io::Result<[u8; 32]> {
    let mut digest = Sha256::new();
    let mut matched = false;
    for path in paths {
        let name = path.to_string_lossy().replace('\\', "/");
        if !scope.is_empty()
            && !scope.iter().any(|pattern| {
                let pattern = pattern.replace('\\', "/").to_ascii_lowercase();
                let prefix = pattern
                    .split(['*', '?', '['])
                    .next()
                    .unwrap_or_default()
                    .trim_start_matches("./");
                name.to_ascii_lowercase().starts_with(prefix)
            })
        {
            continue;
        }
        matched = true;
        let mut f = fs::File::open(root.join(path))?;
        digest.update(name.as_bytes());
        digest.update([0]);
        digest.update(f.metadata()?.len().to_le_bytes());
        io::copy(&mut f, &mut digest)?;
    }
    if !matched {
        return Err(io::Error::other(
            "No snapshot files match the task's owned paths. Use an attached check.",
        ));
    }
    Ok(digest.finalize().into())
}

impl Snapshot {
    fn capture(workspace: &str, scope: Vec<String>) -> io::Result<Self> {
        let root = Path::new(workspace).canonicalize()?;
        let dir = tempfile::Builder::new().prefix("aion-check-").tempdir()?;
        if dir.path().canonicalize()?.starts_with(&root) {
            return Err(io::Error::other("Temporary directory is inside the workspace"));
        }
        let paths = files(&root)?;
        let mut bytes = 0;
        for p in &paths {
            let source = root.join(p);
            bytes += source.metadata()?.len();
            if bytes > 1_073_741_824 {
                return Err(io::Error::other("Snapshot exceeds 1 GiB. Use an attached check."));
            }
            let dest = dir.path().join(p);
            if let Some(parent) = dest.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::copy(source, dest)?;
        }
        let fingerprint = fingerprint(dir.path(), &paths, &scope)?;
        Ok(Self {
            root,
            dir,
            scope,
            fingerprint,
            paths,
        })
    }

    fn unchanged(&self) -> io::Result<bool> {
        let paths = files(&self.root)?;
        Ok(
            fingerprint(self.dir.path(), &self.paths, &self.scope)? == self.fingerprint
                && fingerprint(&self.root, &paths, &self.scope)? == self.fingerprint,
        )
    }
}

impl Verification {
    pub(crate) fn cwd(&self) -> String {
        self.snapshot.dir.path().to_string_lossy().into_owned()
    }
    pub(crate) fn id(&self) -> &str {
        &self.row.id
    }
}

fn metadata(row: &TeamTaskRow) -> Result<Value, TeamError> {
    let value: Value = serde_json::from_str(row.metadata.as_deref().unwrap_or("{}"))?;
    if !value.is_object() {
        return Err(invalid("Expected task metadata object"));
    }
    Ok(value)
}

fn outcome(row: &TeamTaskRow, pass: bool, reason: &str) -> Result<TeamTaskRow, TeamError> {
    let mut updated = row.clone();
    let mut meta = metadata(row)?;
    let attempt = meta["attempt"].as_u64().unwrap_or(1);
    let state = if pass {
        "verified"
    } else if attempt >= 2 {
        "escalated"
    } else {
        "repair"
    };
    meta["verification"] = json!(state);
    meta["outcome"] = json!(reason);
    updated.metadata = Some(meta.to_string());
    updated.status = if pass { "completed" } else { "pending" }.into();
    if !pass {
        updated.kind = Some("fix".into());
        let previous = row.description.as_deref().unwrap_or_default();
        updated.description = Some(format!(
            "Verification attempt {attempt}: {reason}. Inspect the evidence, fix the cause, then rerun the final check with verify_task_id. Do not mark complete without a pass.\n{previous}"
        ));
    }
    updated.updated_at = now_ms();
    Ok(updated)
}

impl TaskBoard {
    pub(crate) async fn begin_verification(
        &self,
        team: &str,
        id: &str,
        slot: &str,
        workspace: &str,
    ) -> Result<Verification, TeamError> {
        let before = self
            .repo
            .find_task_by_id(&self.user_id, team, id)
            .await?
            .ok_or_else(|| TeamError::TaskNotFound(id.into()))?;
        let task = TeamTask::from_row(&before)?;
        if task.status != TaskStatus::InProgress
            || task.owner.as_deref() != Some(slot)
            || task.requires_review
            || !task.blocked_by.is_empty()
        {
            return Err(invalid(
                "Only your own unblocked in-progress task without a separate review requirement can be verified this way",
            ));
        }
        let scope = task.contract.map(|c| c.owned_paths).unwrap_or_default();
        let workspace = workspace.to_owned();
        let snapshot = tokio::task::spawn_blocking(move || Snapshot::capture(&workspace, scope))
            .await
            .map_err(invalid)?
            .map_err(invalid)?;
        let mut row = before.clone();
        let mut meta = metadata(&before)?;
        meta["attempt"] = json!(meta["attempt"].as_u64().unwrap_or_default().saturating_add(1));
        meta["verification"] = json!("verifying");
        meta["token"] = json!(generate_id());
        meta["author_slot_id"] = json!(slot);
        row.owner = None;
        row.metadata = Some(meta.to_string());
        row.updated_at = now_ms();
        if !self.repo.transition_check(&self.user_id, &before, &row).await? {
            return Err(invalid("Task changed during snapshot creation"));
        }
        self.emit_verification(&row)?;
        Ok(Verification { row, snapshot })
    }

    fn emit_verification(&self, row: &TeamTaskRow) -> Result<(), TeamError> {
        if let Some(events) = &self.events {
            events.broadcast_task_changed(task_to_response(&TeamTask::from_row(row)?), TeamTaskChange::Updated);
        }
        Ok(())
    }

    pub(crate) async fn finish_verification(
        &self,
        check: Arc<Verification>,
        result: &RunCheckCompletion,
    ) -> Result<Option<TeamTask>, TeamError> {
        let before = &check.row;
        let snapshot = check.clone();
        let same = tokio::task::spawn_blocking(move || snapshot.snapshot.unchanged().unwrap_or(false))
            .await
            .unwrap_or(false);
        let passed = same && !result.timed_out && !result.build_failed && result.exit_code == Some(0);
        let reason = if !same {
            "source changed or unreadable"
        } else if result.timed_out {
            "timeout"
        } else if result.build_failed {
            "build reported failure"
        } else if passed {
            "passed"
        } else {
            "command failed"
        };
        let evidence = format!("{} ({}). Log: {}", reason, result.check_id, result.log_path.display());
        let after = outcome(before, passed, &evidence)?;
        if !self.repo.transition_check(&self.user_id, before, &after).await? {
            return Ok(None);
        }
        if passed {
            let mut handoff = crate::state_files::read_task_result_md(
                &check.snapshot.root.to_string_lossy(),
                &before.team_id,
                &before.id,
            )
            .unwrap_or_default();
            handoff.push_str(&format!("\n\nSnapshot verification: {evidence}\n"));
            if let Err(e) = crate::state_files::write_task_result_md(
                &check.snapshot.root.to_string_lossy(),
                &before.team_id,
                &before.id,
                &handoff,
            ) {
                tracing::warn!(error=%e,"verification receipt could not be written");
            }
            self.check_unblocks(&before.team_id, &before.id, before).await?;
        }
        self.queue_diagnosis(&after).await?;
        self.emit_verification(&after)?;
        Ok(Some(TeamTask::from_row(&after)?))
    }

    // Only the winner of the verification transition can enqueue a diagnosis.
    async fn queue_diagnosis(&self, row: &TeamTaskRow) -> Result<(), TeamError> {
        let meta = metadata(row)?;
        if meta["verification"] != "escalated" || meta["attempt"] != 2 {
            return Ok(());
        }
        let options = TaskCreateOptions {
            kind: Some(TeamTaskKind::Review),
            metadata: Some(json!({"reviewed_task_id":row.id, "author_slot_id":meta["author_slot_id"]})),
            ..Default::default()
        };
        let description = format!(
            "Read-only diagnosis for task {}. Inspect the task, handoff and log. Report root cause and a focused next step to the Lead. Do not edit source or retry the task. Latest evidence: {}",
            row.id,
            meta["outcome"].as_str().unwrap_or_default()
        );
        self.create_task_with_options(
            &row.team_id,
            &format!("Diagnose: {}", row.subject),
            Some(&description),
            None,
            &[],
            options,
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn recover_verifications(&self, team: &str) -> Result<(), TeamError> {
        for row in self.repo.list_tasks(&self.user_id, team).await? {
            if row.status != "in_progress"
                || row.owner.is_some()
                || !row.metadata.as_deref().is_some_and(|s| s.contains("verifying"))
            {
                continue;
            }
            if metadata(&row)?["verification"] != "verifying" {
                continue;
            }
            let after = outcome(&row, false, "session interrupted before a verified result")?;
            if self.repo.transition_check(&self.user_id, &row, &after).await? {
                self.queue_diagnosis(&after).await?;
                self.emit_verification(&after)?;
            }
        }
        Ok(())
    }
}
