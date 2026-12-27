//! Choose the persistence owner when publishing. A watcher may be saving an
//! older turn while the next one starts and finishes. Looking at the active
//! turn when dequeuing would either discard old text or save the new reply twice.
use std::sync::{Arc, Mutex, Weak};

use tokio::sync::{Notify, Semaphore, broadcast};

use super::{AgentStreamEvent, EVENT_CHANNEL_CAPACITY, RELAY_BUDGET, RelayWindow};

#[derive(Default)]
pub(super) struct RelayWindows {
    active: Weak<Semaphore>,
    draining: Weak<Semaphore>,
    background: Option<Inbox>,
}

struct Inbox {
    tx: broadcast::Sender<BackgroundFrame>,
    room: Arc<Notify>,
}

#[derive(Clone)]
pub enum BackgroundFrame {
    Event(AgentStreamEvent),
    /// Metadata observed even while a foreground relay owns persistence.
    Observe(AgentStreamEvent),
    /// End a detached continuation before the new foreground turn.
    Takeover,
}

/// Only the watcher reads this queue. Its receiver does not keep the session
/// alive. Optional subscribers to the regular broadcast never slow the pump.
pub struct BackgroundSubscription {
    rx: broadcast::Receiver<BackgroundFrame>,
    // Drop the receiver before waking a publisher waiting on the old queue.
    wake: WakeOnDrop,
}

struct WakeOnDrop(Arc<Notify>);

impl Drop for WakeOnDrop {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

impl BackgroundSubscription {
    pub async fn recv(&mut self) -> Result<BackgroundFrame, broadcast::error::RecvError> {
        let result = self.rx.recv().await;
        self.wake.0.notify_one();
        result
    }
}

impl RelayWindows {
    pub(super) fn subscribe(&mut self) -> BackgroundSubscription {
        let (tx, rx) = broadcast::channel(EVENT_CHANNEL_CAPACITY);
        let room = Arc::new(Notify::new());
        if let Some(old) = self.background.replace(Inbox { tx, room: room.clone() }) {
            old.room.notify_one();
        }
        BackgroundSubscription {
            rx,
            wake: WakeOnDrop(room),
        }
    }

    pub(super) fn open(&mut self) -> RelayWindow {
        let budget = Arc::new(Semaphore::new(RELAY_BUDGET));
        self.draining = Weak::new();
        self.active = Arc::downgrade(&budget);
        if let Some(inbox) = &self.background {
            let _ = inbox.tx.send(BackgroundFrame::Takeover);
            inbox.room.notify_one();
        }
        RelayWindow(budget)
    }

    pub(super) fn active(&self) -> Option<Arc<Semaphore>> {
        self.active.upgrade().filter(|s| !s.is_closed())
    }

    pub(super) fn send(&mut self, tx: &broadcast::Sender<AgentStreamEvent>, event: AgentStreamEvent) -> bool {
        let foreground = self.active().is_some();
        if foreground
            && self.background.is_some()
            && matches!(event, AgentStreamEvent::Finish(_) | AgentStreamEvent::Error(_))
        {
            // Release ownership at the wire boundary, not after the database
            // has finished closing out the foreground turn.
            self.draining = std::mem::take(&mut self.active);
        }
        if let Some(inbox) = &self.background {
            if !foreground {
                // Do not overwrite the queued foreground Finish with a burst
                // from the next turn while that consumer is still saving.
                if self.draining.strong_count() == 0 && tx.receiver_count() != 0 {
                    let _ = tx.send(event.clone());
                }
                return inbox.tx.send(BackgroundFrame::Event(event)).is_ok();
            }
            if matches!(
                event,
                AgentStreamEvent::MessageLifecycle(_)
                    | AgentStreamEvent::AcpSessionInfo(_)
                    | AgentStreamEvent::AcpModelInfo(_)
                    | AgentStreamEvent::AcpConfigOption(_)
            ) {
                let _ = inbox.tx.send(BackgroundFrame::Observe(event.clone()));
            }
        }
        tx.send(event).is_ok()
    }

    /// There is one async producer. Enqueue before parking on the background
    /// limit: if the user takes over while the pump is parked, this frame
    /// already belongs to the older reply. Control frames retain headroom.
    pub(super) async fn publish(
        windows: &Mutex<Self>,
        tx: &broadcast::Sender<AgentStreamEvent>,
        event: AgentStreamEvent,
    ) {
        let (active, blocked) = {
            let mut state = windows.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(window) = state.active() {
                (Some((window, event)), None)
            } else {
                state.send(tx, event);
                (None, state.blocked_background())
            }
        };
        if let Some(room) = blocked {
            Self::wait_for_room(windows, room).await;
        } else if let Some((window, event)) = active {
            if let Ok(permit) = window.acquire().await {
                permit.forget();
            }
            windows.lock().unwrap_or_else(|e| e.into_inner()).send(tx, event);
        }
    }

    fn blocked_background(&self) -> Option<Arc<Notify>> {
        self.background
            .as_ref()
            .filter(|inbox| self.active().is_none() && inbox.tx.receiver_count() != 0 && inbox.tx.len() >= RELAY_BUDGET)
            .map(|inbox| inbox.room.clone())
    }

    async fn wait_for_room(windows: &Mutex<Self>, mut room: Arc<Notify>) {
        loop {
            room.notified().await;
            let Some(still_blocked) = windows.lock().unwrap_or_else(|e| e.into_inner()).blocked_background() else {
                return;
            };
            room = still_blocked;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::EVENT_CHANNEL_CAPACITY;
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn ownership_follows_publication_even_when_both_readers_are_behind() {
        let mut windows = RelayWindows::default();
        let (tx, _) = broadcast::channel(EVENT_CHANNEL_CAPACITY);
        let mut background = windows.subscribe();
        let text = |s: &str| AgentStreamEvent::BackendTurnBound(s.into());
        windows.send(&tx, text("prior"));
        let mut active = tx.subscribe();
        let _owner = windows.open();
        windows.send(&tx, text("user"));
        windows.send(
            &tx,
            AgentStreamEvent::AcpSessionInfo(serde_json::json!({"title":"title"})),
        );
        windows.send(&tx, AgentStreamEvent::Finish(Default::default()));
        windows.send(&tx, text("next"));
        assert!(
            matches!(background.recv().await, Ok(BackgroundFrame::Event(AgentStreamEvent::BackendTurnBound(s))) if s == "prior")
        );
        assert!(matches!(background.recv().await, Ok(BackgroundFrame::Takeover)));
        assert!(matches!(
            background.recv().await,
            Ok(BackgroundFrame::Observe(AgentStreamEvent::AcpSessionInfo(_)))
        ));
        assert!(
            matches!(background.recv().await, Ok(BackgroundFrame::Event(AgentStreamEvent::BackendTurnBound(s))) if s == "next")
        );
        for _ in 0..EVENT_CHANNEL_CAPACITY {
            windows.send(&tx, AgentStreamEvent::SegmentBreak);
            background.recv().await.unwrap();
        }
        assert!(matches!(active.try_recv(), Ok(AgentStreamEvent::BackendTurnBound(s)) if s == "user"));
        assert!(matches!(active.try_recv(), Ok(AgentStreamEvent::AcpSessionInfo(_))));
        assert!(matches!(active.try_recv(), Ok(AgentStreamEvent::Finish(_))));
        assert!(active.is_empty());
    }

    #[tokio::test]
    async fn background_flow_control_is_local_and_wakes_on_takeover_or_detach() {
        let windows = Mutex::new(RelayWindows::default());
        let (tx, _observer) = broadcast::channel(EVENT_CHANNEL_CAPACITY);
        let mut background = windows.lock().unwrap().subscribe();
        let publish = || Box::pin(RelayWindows::publish(&windows, &tx, AgentStreamEvent::SegmentBreak));
        for _ in 1..RELAY_BUDGET {
            publish().await;
        }
        let mut wait = publish();
        assert!(futures_util::poll!(&mut wait).is_pending());
        let active = windows.lock().unwrap().open();
        tokio::time::timeout(Duration::from_secs(1), wait).await.unwrap();
        // All frames up to the blocked send must precede the takeover.
        for _ in 0..RELAY_BUDGET {
            assert!(matches!(
                background.recv().await,
                Ok(BackgroundFrame::Event(AgentStreamEvent::SegmentBreak))
            ));
        }
        assert!(matches!(background.recv().await, Ok(BackgroundFrame::Takeover)));
        drop(active);
        for _ in 1..RELAY_BUDGET {
            publish().await;
        }
        let mut wait = publish();
        assert!(futures_util::poll!(&mut wait).is_pending());
        background.recv().await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), wait).await.unwrap();
        let mut wait = publish();
        assert!(futures_util::poll!(&mut wait).is_pending());
        let replacement = windows.lock().unwrap().subscribe();
        tokio::time::timeout(Duration::from_secs(1), wait).await.unwrap();
        drop(background);
        for _ in 1..RELAY_BUDGET {
            publish().await;
        }
        let mut wait = publish();
        assert!(futures_util::poll!(&mut wait).is_pending());
        drop(replacement);
        tokio::time::timeout(Duration::from_secs(1), wait).await.unwrap();
    }
}
