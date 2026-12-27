//! Windows fork updates use the same per-user file as the desktop and installer.
//! Each check allows other readers, but denies write/delete sharing. The updater
//! opens for writing before requesting shutdown. Windows enforces both orders
//! atomically and closes handles on process exit, even after a crash.

use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::windows::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::check_runner::CheckCompletionCallback;
use crate::error::TeamError;

const FILE_SHARE_READ: u32 = 1;
const ERROR_SHARING_VIOLATION: i32 = 32;

pub(super) fn acquire() -> Result<File, TeamError> {
    let local = std::env::var_os("LOCALAPPDATA")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .ok_or_else(|| TeamError::InvalidRequest("Cannot locate the AionUi update directory".into()))?;
    acquire_in(&local).map_err(|error| {
        if error.raw_os_error() == Some(ERROR_SHARING_VIOLATION) {
            TeamError::InvalidRequest("An AionUi update is in progress. Retry the check after restart.".into())
        } else {
            tracing::warn!(%error, "cannot guard team check against AionUi updates");
            TeamError::InvalidRequest("Cannot protect the team check from an AionUi update".into())
        }
    })
}

fn acquire_in(local: &Path) -> io::Result<File> {
    let dir = local.join("AionUi-updates");
    let path = dir.join("team-checks.lock");
    let open = || OpenOptions::new().read(true).share_mode(FILE_SHARE_READ).open(&path);
    match open() {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            fs::create_dir_all(dir)?;
            // Create only on first use. A racing creator must still pass the
            // same restrictive open, and the persistent file is never removed.
            if let Err(error) = File::create_new(&path)
                && error.kind() != io::ErrorKind::AlreadyExists
            {
                return Err(error);
            }
            open()
        }
        result => result,
    }
}

/// The command can outlive its agent turn and session. Keep the handle in the
/// detached runner through resource waits, pipe drain and the final async report.
pub(super) fn protect_completion(file: File, complete: CheckCompletionCallback) -> CheckCompletionCallback {
    let lease = Arc::new(file);
    Arc::new(move |completion| {
        let lease = Arc::clone(&lease);
        let report = complete(completion);
        Box::pin(async move {
            let _lease = lease;
            report.await;
        })
    })
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::check_runner::{RunCheckRequest, spawn_background_check};
    use crate::resource_lock::TeamResourceLocks;

    // Same access as fs.openSync(path, 'a+') in the Electron updater.
    fn writer(local: &Path) -> io::Result<File> {
        OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(local.join("AionUi-updates/team-checks.lock"))
    }

    #[test]
    fn simultaneous_checks_block_updates_and_an_update_rejects_new_checks() {
        let dir = tempfile::tempdir().unwrap();
        let local = dir.path();
        let first = acquire_in(local).unwrap();
        let second = acquire_in(local).unwrap();
        assert_eq!(writer(local).unwrap_err().raw_os_error(), Some(ERROR_SHARING_VIOLATION));
        drop(first);
        assert_eq!(writer(local).unwrap_err().raw_os_error(), Some(ERROR_SHARING_VIOLATION));
        drop(second);
        let update = writer(local).unwrap();
        assert_eq!(
            acquire_in(local).unwrap_err().raw_os_error(),
            Some(ERROR_SHARING_VIOLATION)
        );
        drop(update);
        acquire_in(local).unwrap();
    }

    #[test]
    fn invalid_update_directory_cannot_start_an_unprotected_check() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("AionUi-updates"), b"occupied").unwrap();
        assert!(acquire_in(dir.path()).is_err());
    }

    #[tokio::test]
    async fn queued_check_blocks_updates_until_completion_report_finishes() {
        let dir = tempfile::tempdir().unwrap();
        let local = dir.path();
        let locks = Arc::new(TeamResourceLocks::new());
        let busy = locks.acquire("heavy", "other", None).await;
        let reporting = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let entered = Arc::clone(&reporting);
        let resume = Arc::clone(&release);
        let callback = protect_completion(
            acquire_in(local).unwrap(),
            Arc::new(move |completion| {
                let resume = Arc::clone(&resume);
                assert_eq!(completion.exit_code, Some(0));
                entered.notify_one();
                Box::pin(async move { resume.notified().await })
            }),
        );
        spawn_background_check(
            RunCheckRequest {
                team_id: "team".into(),
                workspace: local.to_string_lossy().into_owned(),
                slot_id: "worker".into(),
                command: "exit 0".into(),
                cwd: None,
                label: None,
                tail_lines: 10,
                timeout_secs: 15,
                exclusive_resource: Some("heavy".into()),
            },
            locks,
            callback,
        );
        assert_eq!(writer(local).unwrap_err().raw_os_error(), Some(ERROR_SHARING_VIOLATION));
        drop(busy);
        tokio::time::timeout(Duration::from_secs(30), reporting.notified())
            .await
            .unwrap();
        assert_eq!(writer(local).unwrap_err().raw_os_error(), Some(ERROR_SHARING_VIOLATION));
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match writer(local) {
                    Ok(_) => break,
                    Err(e) if e.raw_os_error() == Some(ERROR_SHARING_VIOLATION) => tokio::task::yield_now().await,
                    Err(e) => panic!("unexpected writer error: {e}"),
                }
            }
        })
        .await
        .unwrap();
    }
}
