use std::sync::Arc;

use aionui_api_types::TeamResourceLockStatus;
use aionui_common::{TimestampMs, now_ms};
use dashmap::DashMap;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Debug, Clone)]
struct ActiveLockHolder {
    slot_id: String,
    label: Option<String>,
    acquired_at: TimestampMs,
}

/// Team-level named exclusive resource locks (Phase 3.4).
///
/// Coordinates exclusive resources such as a single Gradle build or game client
/// across both `team_run_check` background commands and DAG task dispatch so
/// queued work waits on the lock without holding an LLM turn open.
#[derive(Default)]
pub struct TeamResourceLocks {
    semaphores: DashMap<String, Arc<Semaphore>>,
    holders: Arc<DashMap<String, ActiveLockHolder>>,
}

pub struct ResourceLockGuard {
    resource: String,
    holders: Arc<DashMap<String, ActiveLockHolder>>,
    pub(crate) waited: Option<(i64, i64)>,
    _permit: OwnedSemaphorePermit,
}

impl Drop for ResourceLockGuard {
    fn drop(&mut self) {
        self.holders.remove(&self.resource);
    }
}

impl TeamResourceLocks {
    pub fn new() -> Self {
        Self::default()
    }

    fn normalize(name: &str) -> String {
        name.trim().to_ascii_lowercase()
    }

    /// Acquires exclusive ownership of `resource`, waiting asynchronously if
    /// another check or task currently holds it.
    pub async fn acquire(&self, resource: &str, slot_id: &str, label: Option<String>) -> ResourceLockGuard {
        let key = Self::normalize(resource);
        let sem = self
            .semaphores
            .entry(key.clone())
            .or_insert_with(|| Arc::new(Semaphore::new(1)))
            .clone();
        let (permit, waited) = match sem.clone().try_acquire_owned() {
            Ok(permit) => (permit, None),
            Err(_) => {
                let start = now_ms();
                let permit = sem.acquire_owned().await.expect("resource lock semaphore never closed");
                (permit, Some((start, now_ms())))
            }
        };
        self.holders.insert(
            key.clone(),
            ActiveLockHolder {
                slot_id: slot_id.to_owned(),
                label,
                acquired_at: now_ms(),
            },
        );
        ResourceLockGuard {
            resource: key,
            holders: Arc::clone(&self.holders),
            waited,
            _permit: permit,
        }
    }

    /// Returns true if `resource` is currently held by a running check or task.
    pub fn is_locked(&self, resource: &str) -> bool {
        let key = Self::normalize(resource);
        self.holders.contains_key(&key)
    }

    /// Returns a sorted snapshot of all currently held shared-resource locks.
    pub fn active_locks(&self) -> Vec<TeamResourceLockStatus> {
        let mut locks: Vec<TeamResourceLockStatus> = self
            .holders
            .iter()
            .map(|entry| TeamResourceLockStatus {
                resource: entry.key().clone(),
                holder_slot_id: entry.value().slot_id.clone(),
                holder_label: entry.value().label.clone(),
                acquired_at: entry.value().acquired_at,
            })
            .collect();
        locks.sort_by(|a, b| a.resource.cmp(&b.resource));
        locks
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn lock_serializes_access_and_reports_active_holder() {
        let locks = Arc::new(TeamResourceLocks::new());
        assert!(!locks.is_locked("gradle"));

        let guard = locks.acquire("Gradle", "worker-1", Some("build".into())).await;
        assert!(locks.is_locked("gradle"));
        let active = locks.active_locks();
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].resource, "gradle");
        assert_eq!(active[0].holder_slot_id, "worker-1");

        let locks_clone = Arc::clone(&locks);
        let waiter = tokio::spawn(async move {
            let g2 = locks_clone.acquire("gradle", "worker-2", Some("test".into())).await;
            let holder = locks_clone.active_locks()[0].holder_slot_id.clone();
            drop(g2);
            holder
        });

        tokio::task::yield_now().await;
        assert_eq!(locks.active_locks()[0].holder_slot_id, "worker-1");

        drop(guard);
        let next_holder = waiter.await.unwrap();
        assert_eq!(next_holder, "worker-2");
        assert!(!locks.is_locked("gradle"));
    }
}
