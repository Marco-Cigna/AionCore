use std::collections::VecDeque;
use std::fs;
use std::future::Future;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use aionui_common::generate_id;
use aionui_runtime::{Builder, kill_process_tree};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::task::JoinHandle;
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
    pub build_failed: bool,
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

/// How long output readers may keep running after the command has exited (or
/// been killed). A process the command left running in the background can hold
/// the stdout/stderr pipes open indefinitely; after this grace period capture is
/// abandoned so the completion is always delivered and any resource lock is
/// always released.
const PIPE_DRAIN_GRACE: Duration = Duration::from_secs(10);
/// A single output line longer than this is split, so one runaway line without
/// a newline cannot grow memory without bound.
const MAX_LINE_BYTES: usize = 64 * 1024;

/// Launches a background command through `aionui_runtime::Builder` (Phase 3.3).
///
/// The tool call returns immediately so the agent can end its turn instead of
/// polling in shell loops. Once the command exits (or times out), the runtime
/// invokes `on_complete` with the exit code, full log path, and bounded tail.
///
/// Output is streamed straight to the log file; only the last `tail_lines`
/// lines are kept in memory. On timeout the whole process tree is killed.
pub fn spawn_background_check(
    request: RunCheckRequest,
    resource_locks: Arc<TeamResourceLocks>,
    on_complete: CheckCompletionCallback,
) -> StartedCheck {
    spawn_tracked_check(request, resource_locks, |_| {}, on_complete)
}

pub(crate) fn spawn_tracked_check(
    request: RunCheckRequest,
    resource_locks: Arc<TeamResourceLocks>,
    on_start: impl FnOnce(Option<(i64, i64)>) + Send + 'static,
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
        let requested = Instant::now();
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

        let acquired = Instant::now();
        on_start(_lock_guard.as_ref().and_then(|guard| guard.waited));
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

        let tail_limit = request.tail_lines.clamp(10, 500);
        let sink = Arc::new(Mutex::new(LogSink::open(&log_path, tail_limit)));
        let open_error = lock_sink(&sink).open_error.take();
        if let Some(error) = open_error {
            warn!(
                team_id = %request.team_id,
                slot_id = %request.slot_id,
                check_id = %check_id,
                %error,
                "failed to open team_run_check log; only the output tail will be kept"
            );
        }

        let setup_ms = millis(start.elapsed());
        let command = execute_shell_command(&request.command, cwd.as_deref(), request.timeout_secs, &sink).await;
        let exit_code = command.exit_code;
        let timed_out = command.timed_out;
        let duration_ms = millis(start.elapsed());
        let flush = Instant::now();
        let (output_tail, total_lines, build_failed, captured_log_bytes) = {
            let mut log = lock_sink(&sink);
            let (tail, total) = log.finish();
            (tail, total, log.build_failed, log.captured_bytes)
        };

        // Measure through the last flush, immediately before release. Keep
        // command text, resource names, labels and paths out of telemetry.
        let exclusive = _lock_guard.is_some();
        let log_flush_ms = millis(flush.elapsed());
        let lock_held_ms = exclusive.then(|| millis(acquired.elapsed()));
        info!(
            team_id = %request.team_id,
            slot_id = %request.slot_id,
            check_id = %check_id,
            exit_code = ?exit_code,
            timed_out,
            duration_ms,
            exclusive,
            explicit_cwd = request.cwd.as_deref().is_some_and(|s| !s.trim().is_empty()),
            lock_wait_ms = millis(acquired.duration_since(requested)),
            lock_held_ms,
            setup_ms,
            spawn_ms = command.spawn_ms,
            command_ms = command.command_ms,
            cleanup_ms = command.cleanup_ms,
            pipe_drain_ms = command.pipe_drain_ms,
            capture_abandoned = command.capture_abandoned,
            log_flush_ms,
            total_lines,
            captured_log_bytes,
            "team_run_check finished"
        );

        // The command has exited. A completion handler can immediately dispatch a dependent task.
        drop(_lock_guard);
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
            build_failed,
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
    } else if completion.build_failed && completion.exit_code == Some(0) {
        "BUILD FAILED reported despite exit 0".to_owned()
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

/// Streams command output to the log file while keeping only a bounded tail
/// of lines in memory.
struct LogSink {
    file: Option<BufWriter<fs::File>>,
    open_error: Option<std::io::Error>,
    tail: VecDeque<String>,
    tail_limit: usize,
    build_failed: bool,
    total_lines: usize,
    // Normalized bytes including notes and newlines, even when disk output fails.
    captured_bytes: u64,
}

impl LogSink {
    fn open(log_path: &Path, tail_limit: usize) -> Self {
        let opened = log_path
            .parent()
            .map_or(Ok(()), fs::create_dir_all)
            .and_then(|()| fs::File::create(log_path));
        let (file, open_error) = match opened {
            Ok(file) => (Some(BufWriter::new(file)), None),
            Err(error) => (None, Some(error)),
        };
        Self {
            file,
            open_error,
            tail: VecDeque::with_capacity(tail_limit + 1),
            tail_limit,
            total_lines: 0,
            build_failed: false,
            captured_bytes: 0,
        }
    }

    fn push_line(&mut self, line: &[u8]) {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if let Some(file) = self.file.as_mut()
            && (file.write_all(line).is_err() || file.write_all(b"\n").is_err())
        {
            // Stop writing after the first failure; the tail is still kept.
            self.file = None;
        }
        self.total_lines += 1;
        self.captured_bytes += line.len() as u64 + 1;
        let text = String::from_utf8_lossy(line);
        // A wrapper may swallow a failing Gradle exit code before the tail rolls over.
        self.build_failed |= text.trim() == "BUILD FAILED" || text.trim().starts_with("BUILD FAILED in ");
        self.tail.push_back(text.into_owned());
        if self.tail.len() > self.tail_limit {
            self.tail.pop_front();
        }
    }

    fn push_note(&mut self, note: &str) {
        self.push_line(note.as_bytes());
    }

    /// Flushes the log and returns `(bounded tail, total line count)`.
    fn finish(&mut self) -> (String, usize) {
        if let Some(file) = self.file.as_mut() {
            let _ = file.flush();
        }
        let shown = self.tail.iter().map(String::as_str).collect::<Vec<_>>().join("\n");
        let skipped = self.total_lines.saturating_sub(self.tail.len());
        let tail = if skipped == 0 {
            shown.trim_end().to_owned()
        } else {
            format!("... ({skipped} earlier line(s) omitted) ...\n{shown}")
        };
        (tail, self.total_lines)
    }
}

fn lock_sink(sink: &Mutex<LogSink>) -> MutexGuard<'_, LogSink> {
    sink.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn spawn_output_reader<R>(mut reader: R, sink: Arc<Mutex<LogSink>>) -> JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut buf = vec![0u8; 8192];
        let mut partial: Vec<u8> = Vec::new();
        loop {
            match reader.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    // Only copy a line spanning multiple reads. Borrow whole
                    // lines and keep the existing cap at the read boundary.
                    let mut rest = &buf[..n];
                    while let Some(end) = rest.iter().position(|&byte| byte == b'\n') {
                        if partial.is_empty() {
                            lock_sink(&sink).push_line(&rest[..end]);
                        } else {
                            partial.extend_from_slice(&rest[..end]);
                            lock_sink(&sink).push_line(&partial);
                            partial.clear();
                        }
                        rest = &rest[end + 1..];
                    }
                    partial.extend_from_slice(rest);
                    if partial.len() > MAX_LINE_BYTES {
                        let line = std::mem::take(&mut partial);
                        lock_sink(&sink).push_line(&line);
                    }
                }
            }
        }
        if !partial.is_empty() {
            lock_sink(&sink).push_line(&partial);
        }
    })
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

#[derive(Default)]
struct CheckCommandOutcome {
    exit_code: Option<i32>,
    timed_out: bool,
    spawn_ms: u64,
    command_ms: u64,
    cleanup_ms: u64,
    pipe_drain_ms: u64,
    capture_abandoned: bool,
}

/// Runs the command through the platform shell, streaming output into the sink.
async fn execute_shell_command(
    command: &str,
    cwd: Option<&Path>,
    timeout_secs: u64,
    sink: &Arc<Mutex<LogSink>>,
) -> CheckCommandOutcome {
    let launch = Instant::now();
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
        Err(error) => {
            lock_sink(sink).push_note(&format!("Failed to spawn check command: {error}"));
            return CheckCommandOutcome {
                spawn_ms: millis(launch.elapsed()),
                ..Default::default()
            };
        }
    };
    let spawn_ms = millis(launch.elapsed());
    let running = Instant::now();

    let mut readers: Vec<JoinHandle<()>> = Vec::with_capacity(2);
    if let Some(out) = child.stdout.take() {
        readers.push(spawn_output_reader(out, Arc::clone(sink)));
    }
    if let Some(err) = child.stderr.take() {
        readers.push(spawn_output_reader(err, Arc::clone(sink)));
    }

    let timeout = Duration::from_secs(timeout_secs.clamp(5, 3600));
    let result = tokio::time::timeout(timeout, child.wait()).await;
    let command_ms = millis(running.elapsed());
    let cleanup = Instant::now();
    let (exit_code, timed_out) = match result {
        Ok(Ok(status)) => (status.code(), false),
        Ok(Err(error)) => {
            lock_sink(sink).push_note(&format!("Failed waiting for check process: {error}"));
            kill_tree(&mut child).await;
            (None, false)
        }
        Err(_) => {
            // Kill the whole tree: killing only the shell would leave its
            // children running and holding the output pipes open.
            kill_tree(&mut child).await;
            (None, true)
        }
    };

    let cleanup_ms = millis(cleanup.elapsed());
    let draining = Instant::now();
    let drain_deadline = tokio::time::Instant::now() + PIPE_DRAIN_GRACE;
    let mut capture_abandoned = false;
    for mut reader in readers {
        if tokio::time::timeout_at(drain_deadline, &mut reader).await.is_err() {
            reader.abort();
            capture_abandoned = true;
        }
    }
    if capture_abandoned {
        lock_sink(sink).push_note(
            "[output capture stopped: a process started by the check kept its output open after the check ended]",
        );
    }
    if timed_out {
        lock_sink(sink).push_note(&format!(
            "[timed out after {}s; process tree killed]",
            timeout.as_secs()
        ));
    }

    CheckCommandOutcome {
        exit_code,
        timed_out,
        spawn_ms,
        command_ms,
        cleanup_ms,
        pipe_drain_ms: millis(draining.elapsed()),
        capture_abandoned,
    }
}

async fn kill_tree(child: &mut tokio::process::Child) {
    if let Err(error) = kill_process_tree(child).await {
        warn!(%error, "failed to kill team_run_check process tree; killing the shell only");
        let _ = child.kill().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn output_reader_handles_split_crlf_utf8_empty_lines_and_oversized_unterminated_lines() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("check.log");
        let sink = Arc::new(Mutex::new(LogSink::open(&path, 6)));
        let mut bytes = vec![b'x'; 8191];
        bytes.extend_from_slice(b"\r\n\nBUILD FAILED in 3s\nbad \xff\nlast");
        spawn_output_reader(std::io::Cursor::new(bytes), Arc::clone(&sink))
            .await
            .unwrap();
        let mut expected = vec![b'x'; 8191];
        expected.extend_from_slice(b"\n\nBUILD FAILED in 3s\nbad \xff\nlast\n");
        {
            let mut log = lock_sink(&sink);
            let (tail, count) = log.finish();
            assert_eq!(count, 5);
            assert!(log.build_failed);
            assert_eq!(log.captured_bytes, expected.len() as u64);
            assert!(tail.ends_with("\n\nBUILD FAILED in 3s\nbad \u{fffd}\nlast"));
            assert_eq!(fs::read(&path).unwrap(), expected);
        }

        let oversized = vec![b'y'; MAX_LINE_BYTES + 8192 + 1];
        spawn_output_reader(std::io::Cursor::new(oversized), Arc::clone(&sink))
            .await
            .unwrap();
        expected.extend(std::iter::repeat_n(b'y', MAX_LINE_BYTES + 8192));
        expected.extend_from_slice(b"\ny\n");
        let (tail, count) = lock_sink(&sink).finish();
        assert_eq!(count, 7);
        assert!(tail.starts_with("... (1 earlier line(s) omitted) ..."));
        assert_eq!(fs::read(&path).unwrap(), expected);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn simultaneous_output_readers_keep_whole_lines_and_the_disk_tail() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("check.log");
        let sink = Arc::new(Mutex::new(LogSink::open(&path, 10)));
        let lines = |name: &str| (0..2000).map(|i| format!("{name}-{i}")).collect::<Vec<_>>();
        let stdout = lines("out");
        let stderr = lines("err");
        let a = spawn_output_reader(std::io::Cursor::new(stdout.join("\r\n")), Arc::clone(&sink));
        let b = spawn_output_reader(std::io::Cursor::new(stderr.join("\n")), Arc::clone(&sink));
        a.await.unwrap();
        b.await.unwrap();
        let (tail, count) = lock_sink(&sink).finish();
        let log = fs::read_to_string(&path).unwrap();
        let rows: Vec<_> = log.lines().collect();
        assert_eq!(count, 4000);
        assert_eq!(rows.len(), count);
        assert_eq!(lock_sink(&sink).captured_bytes, log.len() as u64);
        assert_eq!(
            rows.iter()
                .filter(|s| s.starts_with("out-"))
                .copied()
                .collect::<Vec<_>>(),
            stdout
        );
        assert_eq!(
            rows.iter()
                .filter(|s| s.starts_with("err-"))
                .copied()
                .collect::<Vec<_>>(),
            stderr
        );
        assert_eq!(
            tail,
            format!("... (3990 earlier line(s) omitted) ...\n{}", rows[3990..].join("\n"))
        );
    }

    #[test]
    fn failed_subbuild_survives_tail_truncation() {
        let dir = tempfile::tempdir().unwrap();
        let mut sink = LogSink::open(&dir.path().join("check.log"), 1);
        sink.push_line(b"BUILD FAILED in 20s");
        sink.push_line(b"wrapper finished");
        assert!(!sink.finish().0.contains("FAILED"));
        assert!(sink.build_failed);
    }

    #[tokio::test]
    async fn failed_log_open_still_captures_tail_and_failure() {
        let dir = tempfile::tempdir().unwrap();
        let sink = Arc::new(Mutex::new(LogSink::open(dir.path(), 1)));
        assert!(lock_sink(&sink).open_error.is_some());
        let bytes = b"BUILD FAILED\r\nlast";
        spawn_output_reader(&bytes[..], Arc::clone(&sink)).await.unwrap();
        let mut log = lock_sink(&sink);
        assert_eq!(log.finish(), ("... (1 earlier line(s) omitted) ...\nlast".into(), 2));
        assert!(log.build_failed);
        assert_eq!(log.captured_bytes, b"BUILD FAILED\nlast\n".len() as u64);
    }

    #[tokio::test]
    async fn phase_measurements_cover_execution_without_changing_result_or_tail() {
        let dir = tempfile::tempdir().unwrap();
        let sink = Arc::new(Mutex::new(LogSink::open(&dir.path().join("check.log"), 10)));
        let command = if cfg!(windows) {
            "Start-Sleep -Milliseconds 100; Write-Output measured; exit 3"
        } else {
            "sleep 1; echo measured; exit 3"
        };
        let started = Instant::now();
        let result = execute_shell_command(command, Some(dir.path()), 10, &sink).await;
        let measured = result.spawn_ms + result.command_ms + result.cleanup_ms + result.pipe_drain_ms;
        assert!(measured <= millis(started.elapsed()));
        assert!(result.command_ms >= 50);
        assert_eq!(result.exit_code, Some(3));
        assert!(!result.timed_out);
        assert!(!result.capture_abandoned);
        assert!(lock_sink(&sink).finish().0.contains("measured"));
    }

    #[test]
    fn log_sink_keeps_last_n_lines_and_writes_full_log() {
        let dir = tempfile::tempdir().unwrap();
        let log_path = dir.path().join("checks").join("c1.log");
        let mut sink = LogSink::open(&log_path, 20);
        for i in 1..=120 {
            sink.push_line(format!("line-{i}\r").as_bytes());
        }
        let (tail, total) = sink.finish();
        assert_eq!(total, 120);
        assert!(tail.contains("100 earlier line(s) omitted"));
        assert!(tail.contains("line-101"));
        assert!(tail.contains("line-120"));
        assert!(!tail.contains("line-100\n"));
        assert!(!tail.contains('\r'));

        let full = fs::read_to_string(&log_path).unwrap();
        assert_eq!(full.lines().count(), 120);
        assert!(full.starts_with("line-1\n"));
    }

    /// A timed-out check must kill the whole process tree. Previously only the
    /// shell was killed; its child kept the output pipes open, so the check
    /// never completed and its exclusive resource lock was never released.
    #[tokio::test]
    async fn timed_out_check_kills_process_tree_and_releases_lock() {
        let dir = tempfile::tempdir().unwrap();
        let locks = Arc::new(TeamResourceLocks::new());
        let (tx, rx) = tokio::sync::oneshot::channel();
        let tx = Arc::new(std::sync::Mutex::new(Some(tx)));

        // A child process of the shell that outlives the timeout and inherits stdout.
        let cmd = if cfg!(windows) {
            "Write-Output started; ping -n 120 127.0.0.1"
        } else {
            "echo started; sleep 120; echo never"
        };
        spawn_background_check(
            RunCheckRequest {
                team_id: "t1".into(),
                workspace: dir.path().to_string_lossy().into_owned(),
                slot_id: "w1".into(),
                command: cmd.into(),
                cwd: None,
                label: Some("hang".into()),
                tail_lines: 20,
                timeout_secs: 5,
                exclusive_resource: Some("gradle".into()),
            },
            Arc::clone(&locks),
            Arc::new(move |completion| {
                let tx = Arc::clone(&tx);
                Box::pin(async move {
                    if let Some(sender) = tx.lock().unwrap().take() {
                        let _ = sender.send(completion);
                    }
                })
            }),
        );

        let completion = tokio::time::timeout(Duration::from_secs(60), rx)
            .await
            .expect("timed-out check must still complete")
            .expect("completion channel closed");
        assert!(completion.timed_out);
        assert!(completion.output_tail.contains("started"));
        assert!(completion.output_tail.contains("timed out after 5s"));
        assert!(
            !completion.output_tail.contains("output capture stopped"),
            "the child must be killed with the shell, not left holding the pipes: {}",
            completion.output_tail
        );
        // The lock must be released by the time the callback is delivered.
        tokio::time::timeout(Duration::from_secs(5), async {
            while locks.is_locked("gradle") {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("exclusive resource lock must be released after a timed-out check");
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
