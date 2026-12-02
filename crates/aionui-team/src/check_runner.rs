use std::fs;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use aionui_common::generate_id;
use aionui_runtime::Builder;
use tokio::io::AsyncReadExt;
use tracing::{info, warn};

use crate::resource_lock::TeamResourceLocks;
use crate::state_files::check_log_path;

pub const DEFAULT_CHECK_TAIL_LINES: usize = 80;
pub const DEFAULT_CHECK_TIMEOUT_SECS: u64 = 600;

#[derive(Debug, Clone)]
pub struct RunCheckRequest {
    pub team_id: String,
    pub workspace: String,
    pub slot_id: String,
    pub command: String,
    pub cwd: Option<String>,
    pub label: Option<String>,
    pub tail_lines: usize,
    pub timeout_secs: u64,
    pub exclusive_resource: Option<String>,
}

#[derive(Debug, Clone)]
pub struct RunCheckCompletion {
    pub check_id: String,
    pub slot_id: String,
    pub label: Option<String>,
    pub command: String,
    pub exit_code: Option<i32>,
    pub timed_out: bool,
    pub duration_ms: u64,
    pub log_path: PathBuf,
    pub output_tail: String,
    pub total_lines: usize,
}

pub type CheckCompletionCallback =
    Arc<dyn Fn(RunCheckCompletion) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

#[derive(Debug, Clone)]
pub struct StartedCheck {
    pub check_id: String,
    pub log_path: PathBuf,
    pub exclusive_resource: Option<String>,
}

/// Launches a background command through `aionui_runtime::Builder` (Phase 3.3).
///
/// The tool call returns immediately so the agent can end its turn instead of
/// polling in shell loops. Once the command exits (or times out), the runtime
/// invokes `on_complete` with the exit code, full log path, and bounded tail.
pub fn spawn_background_check(
    request: RunCheckRequest,
    resource_locks: Arc<TeamResourceLocks>,
    on_complete: CheckCompletionCallback,
) -> StartedCheck {
    let check_id = generate_id();
    let log_path = check_log_path(&request.workspace, &request.team_id, &check_id);
    let started = StartedCheck {
        check_id: check_id.clone(),
        log_path: log_path.clone(),
        exclusive_resource: request.exclusive_resource.clone(),
    };

    tokio::spawn(async move {
        let _lock_guard = if let Some(ref resource) = request.exclusive_resource {
            let trimmed = resource.trim();
            if !trimmed.is_empty() {
                Some(
                    resource_locks
                        .acquire(trimmed, &request.slot_id, request.label.clone())
                        .await,
                )
            } else {
                None
            }
        } else {
            None
        };

        let start = Instant::now();
        let cwd = request
            .cwd
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .or_else(|| {
                let ws = request.workspace.trim();
                (!ws.is_empty()).then(|| PathBuf::from(ws))
            });

        let (exit_code, timed_out, combined_output) =
            execute_shell_command(&request.command, cwd.as_deref(), request.timeout_secs).await;
        let duration_ms = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);

        if let Some(parent) = log_path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        if let Err(error) = fs::write(&log_path, &combined_output) {
            warn!(
                team_id = %request.team_id,
                slot_id = %request.slot_id,
                check_id = %check_id,
                %error,
                "failed to persist team_run_check log"
            );
        }

        let tail_limit = request.tail_lines.clamp(10, 500);
        let (output_tail, total_lines) = bounded_tail(&combined_output, tail_limit);

        info!(
            team_id = %request.team_id,
            slot_id = %request.slot_id,
            check_id = %check_id,
            exit_code = ?exit_code,
            timed_out,
            duration_ms,
            total_lines,
            "team_run_check finished"
        );

        on_complete(RunCheckCompletion {
            check_id,
            slot_id: request.slot_id,
            label: request.label,
            command: request.command,
            exit_code,
            timed_out,
            duration_ms,
            log_path,
            output_tail,
            total_lines,
        })
        .await;
    });

    started
}

/// Formats the bounded completion message delivered back to the requesting agent.
pub fn format_check_completion_message(completion: &RunCheckCompletion) -> String {
    let status_label = if completion.timed_out {
        "TIMED OUT".to_owned()
    } else if completion.exit_code == Some(0) {
        "PASSED (exit 0)".to_owned()
    } else {
        format!(
            "FAILED (exit {})",
            completion
                .exit_code
                .map(|c| c.to_string())
                .unwrap_or_else(|| "unknown".into())
        )
    };
    let header = completion.label.as_deref().unwrap_or(&completion.command);
    format!(
        "[team_run_check] {header}: {status_label} in {}ms (total {} lines)\nFull log: `{}`\n\nOutput tail:\n```\n{}\n```",
        completion.duration_ms,
        completion.total_lines,
        completion.log_path.display(),
        completion.output_tail
    )
}

async fn execute_shell_command(
    command: &str,
    cwd: Option<&std::path::Path>,
    timeout_secs: u64,
) -> (Option<i32>, bool, String) {
    let mut builder = if cfg!(windows) {
        let mut b = Builder::clean_cli("powershell.exe");
        b.args(["-NoLogo", "-NoProfile", "-Command", command]);
        b
    } else {
        let mut b = Builder::clean_cli("sh");
        b.args(["-c", command]);
        b
    };
    if let Some(dir) = cwd {
        builder.current_dir(dir);
    }

    let mut child = match builder.spawn() {
        Ok(child) => child,
        Err(error) => return (None, false, format!("Failed to spawn check command: {error}\n")),
    };

    let stdout_handle = child.stdout.take().map(|mut out| {
        tokio::spawn(async move {
            let mut buf = Vec::new();
            let _ = out.read_to_end(&mut buf).await;
            buf
        })
    });
    let stderr_handle = child.stderr.take().map(|mut err| {
        tokio::spawn(async move {
            let mut buf = Vec::new();
            let _ = err.read_to_end(&mut buf).await;
            buf
        })
    });

    let timeout = Duration::from_secs(timeout_secs.clamp(5, 3600));
    let (exit_code, timed_out) = match tokio::time::timeout(timeout, child.wait()).await {
        Ok(Ok(status)) => (status.code(), false),
        Ok(Err(error)) => {
            return (None, false, format!("Failed waiting for check process: {error}\n"));
        }
        Err(_) => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            (None, true)
        }
    };

    let stdout_bytes = match stdout_handle {
        Some(h) => h.await.unwrap_or_default(),
        None => Vec::new(),
    };
    let stderr_bytes = match stderr_handle {
        Some(h) => h.await.unwrap_or_default(),
        None => Vec::new(),
    };

    let mut combined = String::from_utf8_lossy(&stdout_bytes).into_owned();
    if !stderr_bytes.is_empty() {
        if !combined.is_empty() && !combined.ends_with('\n') {
            combined.push('\n');
        }
        combined.push_str(&String::from_utf8_lossy(&stderr_bytes));
    }
    if timed_out {
        if !combined.is_empty() && !combined.ends_with('\n') {
            combined.push('\n');
        }
        combined.push_str(&format!("[timed out after {timeout_secs}s]"));
    }

    (exit_code, timed_out, combined)
}

pub fn bounded_tail(text: &str, max_lines: usize) -> (String, usize) {
    let lines: Vec<&str> = text.lines().collect();
    let total = lines.len();
    if total <= max_lines {
        (text.trim_end().to_owned(), total)
    } else {
        let skipped = total - max_lines;
        let tail = lines[skipped..].join("\n");
        (format!("... ({skipped} earlier line(s) omitted) ...\n{tail}"), total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_tail_keeps_last_n_lines() {
        let text = (1..=120).map(|i| format!("line-{i}")).collect::<Vec<_>>().join("\n");
        let (tail, total) = bounded_tail(&text, 20);
        assert_eq!(total, 120);
        assert!(tail.contains("100 earlier line(s) omitted"));
        assert!(tail.contains("line-101"));
        assert!(tail.contains("line-120"));
        assert!(!tail.contains("line-100\n"));
    }

    #[tokio::test]
    async fn spawn_background_check_runs_and_delivers_bounded_completion() {
        let dir = tempfile::tempdir().unwrap();
        let locks = Arc::new(TeamResourceLocks::new());
        let (tx, rx) = tokio::sync::oneshot::channel();
        let tx = Arc::new(std::sync::Mutex::new(Some(tx)));

        let cmd = if cfg!(windows) {
            "Write-Output 'hello-check'"
        } else {
            "echo hello-check"
        };
        let started = spawn_background_check(
            RunCheckRequest {
                team_id: "t1".into(),
                workspace: dir.path().to_string_lossy().into_owned(),
                slot_id: "w1".into(),
                command: cmd.into(),
                cwd: None,
                label: Some("smoke".into()),
                tail_lines: 20,
                timeout_secs: 30,
                exclusive_resource: Some("build".into()),
            },
            locks,
            Arc::new(move |completion| {
                let tx = Arc::clone(&tx);
                Box::pin(async move {
                    if let Some(sender) = tx.lock().unwrap().take() {
                        let _ = sender.send(completion);
                    }
                })
            }),
        );

        let completion = tokio::time::timeout(Duration::from_secs(20), rx)
            .await
            .expect("check must complete in time")
            .expect("completion channel closed");
        assert_eq!(completion.check_id, started.check_id);
        assert_eq!(completion.exit_code, Some(0));
        assert!(!completion.timed_out);
        assert!(completion.output_tail.contains("hello-check"));
        assert!(completion.log_path.exists());
    }
}
