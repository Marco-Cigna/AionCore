use std::fs;
use std::path::{Path, PathBuf};

use aionui_common::now_ms;

use crate::types::{MailboxMessage, TaskStatus, TeamAgent, TeamTask};

/// Root directory for team runtime files: `<workspace>/.aionui-team/<team_id>`
/// (falls back to `<temp_dir>/aionui-team-state/<team_id>` when workspace is empty).
pub fn team_state_root(workspace: &str, team_id: &str) -> PathBuf {
    let safe_team = sanitize_segment(team_id);
    let trimmed = workspace.trim();
    if trimmed.is_empty() {
        std::env::temp_dir().join("aionui-team-state").join(safe_team)
    } else {
        Path::new(trimmed).join(".aionui-team").join(safe_team)
    }
}

pub fn member_state_path(workspace: &str, team_id: &str, slot_id: &str) -> PathBuf {
    team_state_root(workspace, team_id)
        .join("members")
        .join(sanitize_segment(slot_id))
        .join("state.md")
}

pub fn task_result_path(workspace: &str, team_id: &str, task_id: &str) -> PathBuf {
    team_state_root(workspace, team_id)
        .join("tasks")
        .join(sanitize_segment(task_id))
        .join("result.md")
}

pub fn task_result_rel_path(team_id: &str, task_id: &str) -> String {
    format!(
        ".aionui-team/{}/tasks/{}/result.md",
        sanitize_segment(team_id),
        sanitize_segment(task_id)
    )
}

pub fn check_log_path(workspace: &str, team_id: &str, check_id: &str) -> PathBuf {
    team_state_root(workspace, team_id)
        .join("checks")
        .join(format!("{}.log", sanitize_segment(check_id)))
}

/// Saves binary artifact bytes (e.g. screenshots — Phase 4.2) under
/// `.aionui-team/<team_id>/artifacts/<name>` and returns the saved file path.
pub fn save_artifact_bytes(workspace: &str, team_id: &str, filename: &str, bytes: &[u8]) -> std::io::Result<PathBuf> {
    let dir = team_state_root(workspace, team_id).join("artifacts");
    fs::create_dir_all(&dir)?;
    let path = dir.join(sanitize_filename(filename));
    fs::write(&path, bytes)?;
    Ok(path)
}

/// Archives any existing `state.md` to `archive/<timestamp>-state.md` and writes
/// the new `state.md` (Phase 2.2 / 2.2a). Returns `(state_path, archived_path)`.
pub fn write_member_state_md(
    workspace: &str,
    team_id: &str,
    slot_id: &str,
    content: &str,
) -> std::io::Result<(PathBuf, Option<PathBuf>)> {
    let state_path = member_state_path(workspace, team_id, slot_id);
    if let Some(parent) = state_path.parent() {
        fs::create_dir_all(parent)?;
    }

    let archived_path = if state_path.exists() {
        let archive_dir = state_path.parent().expect("state.md has parent").join("archive");
        fs::create_dir_all(&archive_dir)?;
        let archived = archive_dir.join(format!("{}-state.md", now_ms()));
        let _ = fs::copy(&state_path, &archived);
        Some(archived)
    } else {
        None
    };

    fs::write(&state_path, content)?;
    Ok((state_path, archived_path))
}

pub fn read_member_state_md(workspace: &str, team_id: &str, slot_id: &str) -> Option<String> {
    let path = member_state_path(workspace, team_id, slot_id);
    fs::read_to_string(path).ok().filter(|s| !s.trim().is_empty())
}

pub fn write_task_result_md(workspace: &str, team_id: &str, task_id: &str, content: &str) -> std::io::Result<PathBuf> {
    let path = task_result_path(workspace, team_id, task_id);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&path, content)?;
    Ok(path)
}

pub fn read_task_result_md(workspace: &str, team_id: &str, task_id: &str) -> Option<String> {
    let path = task_result_path(workspace, team_id, task_id);
    fs::read_to_string(path).ok()
}

/// Deterministic, fixed-format `state.md` generator (Phases 2.2 & 7.3).
///
/// Requires zero LLM calls so handoff rotation and Lead provider switching
/// always succeed even when the outgoing provider is rate-limited or offline.
#[allow(clippy::too_many_arguments)]
pub fn render_handoff_state_md(
    team_name: &str,
    workspace: &str,
    team_id: &str,
    agent: &TeamAgent,
    tasks: &[TeamTask],
    recent_messages: &[MailboxMessage],
    reason: &str,
    custom_summary: Option<&str>,
) -> String {
    let mut out = String::with_capacity(2048);
    out.push_str(&format!("# Handoff State — {} ({})\n\n", agent.name, agent.slot_id));
    out.push_str(&format!(
        "- Team: `{team_name}` (`{team_id}`)\n- Role: `{}`\n- Reason: {reason}\n- Generated at (ms): `{}`\n\n",
        agent.role,
        now_ms()
    ));

    out.push_str("## CURRENT STATE\n\n");
    if let Some(summary) = custom_summary.map(str::trim).filter(|s| !s.is_empty()) {
        out.push_str(summary);
        out.push_str("\n\n");
    } else {
        let active = tasks
            .iter()
            .filter(|t| matches!(t.status, TaskStatus::Pending | TaskStatus::InProgress))
            .count();
        let done = tasks.iter().filter(|t| t.status == TaskStatus::Completed).count();
        out.push_str(&format!(
            "Session rotated cleanly. Board status: {active} active task(s), {done} completed.\n\n"
        ));
    }

    out.push_str("## TASK BOARD SNAPSHOT\n\n");
    let active_tasks: Vec<&TeamTask> = tasks
        .iter()
        .filter(|t| matches!(t.status, TaskStatus::InProgress | TaskStatus::Pending))
        .take(25)
        .collect();
    if active_tasks.is_empty() {
        out.push_str("No active tasks on the board.\n\n");
    } else {
        for task in &active_tasks {
            let owner = task.owner.as_deref().unwrap_or("unassigned");
            let kind = task.kind.map(|k| k.as_str()).unwrap_or("task");
            out.push_str(&format!(
                "- [{}] `{}` ({}, owner: {}): {}\n",
                task.status, task.id, kind, owner, task.subject
            ));
        }
        out.push('\n');
    }

    // Include pointers + short excerpts for the latest completed task result.md files.
    let mut completed: Vec<&TeamTask> = tasks.iter().filter(|t| t.status == TaskStatus::Completed).collect();
    completed.sort_by_key(|b| std::cmp::Reverse(b.updated_at));
    let recent_completed: Vec<&TeamTask> = completed.into_iter().take(5).collect();
    if !recent_completed.is_empty() {
        out.push_str("## RECENT TASK RESULTS\n\n");
        for task in recent_completed {
            let rel = task
                .result_path
                .clone()
                .unwrap_or_else(|| task_result_rel_path(team_id, &task.id));
            let has_file = read_task_result_md(workspace, team_id, &task.id).is_some();
            if has_file {
                out.push_str(&format!("- `{}` — {} (`{rel}`)\n", task.id, task.subject));
            } else {
                out.push_str(&format!("- `{}` — {}\n", task.id, task.subject));
            }
        }
        out.push('\n');
    }

    if !recent_messages.is_empty() {
        out.push_str("## RECENT MESSAGES\n\n");
        for msg in recent_messages.iter().rev().take(8).rev() {
            let preview: String = msg.content.replace('\n', " ").chars().take(220).collect();
            out.push_str(&format!(
                "- `{}` → `{}`: {preview}\n",
                msg.from_agent_id, msg.to_agent_id
            ));
        }
        out.push('\n');
    }

    out.push_str("## NEXT ACTIONS\n\n");
    out.push_str("- Continue from the active task board and referenced `result.md` files above.\n");
    out.push_str("- Do not re-read full prior conversation history unless explicitly required.\n");
    out
}

fn sanitize_segment(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if cleaned.is_empty() {
        "default".to_owned()
    } else {
        cleaned
    }
}

fn sanitize_filename(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let trimmed = cleaned.trim_start_matches('.');
    if trimmed.is_empty() {
        format!("artifact-{}.bin", now_ms())
    } else {
        trimmed.to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::TeammateRole;

    #[test]
    fn write_member_state_archives_previous_version_and_reads_back() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().to_str().unwrap();

        let (p1, arch1) = write_member_state_md(ws, "team-1", "lead-1", "# First state").unwrap();
        assert!(p1.exists());
        assert!(arch1.is_none());
        assert_eq!(
            read_member_state_md(ws, "team-1", "lead-1").as_deref(),
            Some("# First state")
        );

        let (p2, arch2) = write_member_state_md(ws, "team-1", "lead-1", "# Second state").unwrap();
        assert_eq!(p1, p2);
        let archived = arch2.expect("previous state should be archived");
        assert!(archived.exists());
        assert_eq!(fs::read_to_string(archived).unwrap(), "# First state");
        assert_eq!(
            read_member_state_md(ws, "team-1", "lead-1").as_deref(),
            Some("# Second state")
        );
    }

    #[test]
    fn render_handoff_state_includes_tasks_results_and_messages() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().to_str().unwrap();
        write_task_result_md(ws, "team-1", "tk-done", "## STATUS\nPASS").unwrap();

        let agent = TeamAgent {
            slot_id: "lead-1".into(),
            name: "Lead".into(),
            role: TeammateRole::Lead,
            conversation_id: "conv-1".into(),
            backend: "claude".into(),
            model: "sonnet".into(),
            assistant_id: None,
            status: None,
            conversation_type: None,
            cli_path: None,
        };
        let tasks = vec![TeamTask {
            id: "tk-done".into(),
            team_id: "team-1".into(),
            subject: "Finish M2".into(),
            description: None,
            status: TaskStatus::Completed,
            owner: Some("w1".into()),
            blocked_by: vec![],
            blocks: vec![],
            metadata: None,
            kind: None,
            task_class: None,
            requires_review: false,
            exclusive_resource: None,
            contract: None,
            result_path: Some(task_result_rel_path("team-1", "tk-done")),
            created_at: 1,
            updated_at: 10,
        }];
        let rendered = render_handoff_state_md("Alpha", ws, "team-1", &agent, &tasks, &[], "context_budget", None);
        assert!(rendered.contains("## CURRENT STATE"));
        assert!(rendered.contains("## RECENT TASK RESULTS"));
        assert!(rendered.contains("tk-done"));
        assert!(rendered.contains("result.md"));
    }
}
