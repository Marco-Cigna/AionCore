//! The persistence pump gets one ordered inbox. Optional observers retain their
//! own lossy cursors. A stalled sink must never block the stdout/control reader.
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use futures_util::stream::{self, BoxStream, StreamExt};
use tokio::sync::{Notify, broadcast};

use super::{BackendError, SessionEnvelope};
use crate::event::{SessionEvent, TurnOutcome};

const SLOTS: usize = 1024;
const HIGH_WATER: usize = SLOTS * 3 / 4;
const JOIN_LIMIT: usize = 4096;
// Allow individual tool results containing images. This bounds queued payload,
// not allocator overhead, the wire parser's current frame or observer storage.
const BYTE_LIMIT: usize = 32 * 1024 * 1024;
const OVERFLOW: &str = "Session event queue exceeded its limit. The reply may be incomplete.";

type Delivery = Result<SessionEnvelope, BackendError>;

#[derive(Clone)]
pub(crate) struct EventSender(Arc<Source>);

struct Source {
    observers: broadcast::Sender<SessionEnvelope>,
    inbox: Arc<Inbox>,
}

#[derive(Default)]
struct Inbox {
    attached: AtomicBool,
    state: Mutex<State>,
    ready: Notify,
}

#[derive(Default)]
struct State {
    queue: VecDeque<(SessionEnvelope, usize)>,
    bytes: usize,
    overflow: bool,
    closed: bool,
}

// An inbox never owns the source. Closing the last sender wakes a waiting
// reader even if a different task still owns a subscription.
impl Drop for Source {
    fn drop(&mut self) {
        self.inbox.state.lock().unwrap_or_else(|e| e.into_inner()).closed = true;
        self.inbox.ready.notify_one();
    }
}

struct Reader(Arc<Inbox>);

impl Drop for Reader {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        state.queue.clear();
        state.bytes = 0;
        self.0.attached.store(false, Ordering::Release);
    }
}

impl Reader {
    async fn next(&self) -> Option<Delivery> {
        loop {
            {
                let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
                if let Some((env, size)) = state.queue.pop_front() {
                    state.bytes -= size;
                    return Some(Ok(env));
                }
                if state.overflow {
                    return Some(Err(BackendError::Transport(OVERFLOW.into())));
                }
                if state.closed {
                    return None;
                }
            }
            self.0.ready.notified().await;
        }
    }
}

impl EventSender {
    pub(crate) fn channel(capacity: usize) -> (Self, broadcast::Receiver<SessionEnvelope>) {
        let (observers, rx) = broadcast::channel(capacity);
        (
            Self(Arc::new(Source {
                observers,
                inbox: Arc::default(),
            })),
            rx,
        )
    }

    pub(crate) fn subscribe(&self) -> broadcast::Receiver<SessionEnvelope> {
        self.0.observers.subscribe()
    }

    pub(super) fn has_owner(&self) -> bool {
        self.0.inbox.attached.load(Ordering::Acquire)
    }

    pub(super) fn observers(&self) -> &broadcast::Sender<SessionEnvelope> {
        &self.0.observers
    }

    pub(crate) fn persistence_events(&self) -> BoxStream<'static, Delivery> {
        let inbox = &self.0.inbox;
        if inbox.attached.swap(true, Ordering::AcqRel) {
            // A second consumer must not steal the first reader's events.
            return stream::once(async {
                Err(BackendError::CommandNotSupported {
                    command: "second_persistence_reader",
                })
            })
            .boxed();
        }
        stream::unfold(Some(Reader(inbox.clone())), |rx| async move {
            let rx = rx?;
            let item = rx.next().await?;
            let keep = item.is_ok();
            Some((item, keep.then_some(rx)))
        })
        .boxed()
    }

    pub(crate) fn send(&self, env: SessionEnvelope) -> Result<(), ()> {
        let source = &self.0;
        let inbox = &source.inbox;
        // Estimate complex payloads outside the critical section. Sessions
        // with observers only skip accounting entirely.
        let size = self.has_owner().then(|| payload_size(&env));
        let mut state = inbox.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.overflow {
            // The reader continues to service control responses. Nothing after
            // the failure may present this session as successfully completed.
            return Err(());
        }
        if !inbox.attached.load(Ordering::Acquire) {
            return source.observers.send(env).map(|_| ()).map_err(|_| ());
        }
        let pressure = state.queue.len() >= HIGH_WATER || state.bytes >= BYTE_LIMIT * 3 / 4;
        // Registration may have raced the first check.
        let size = size.unwrap_or_else(|| payload_size(&env));
        // Previews are replaceable. Authoritative text and results always use
        // the ordered path, even if their preview was suppressed.
        if matches!(env.event, SessionEvent::Preview { .. }) && (pressure || size > BYTE_LIMIT / 4) {
            return Ok(());
        }
        let has_space = size <= BYTE_LIMIT - state.bytes;
        if pressure
            && has_space
            && let Some((last, bytes)) = state.queue.back_mut()
            && let Some(added) = append_same_stream(last, &env)
        {
            *bytes += added;
            state.bytes += added;
            if source.observers.receiver_count() != 0 {
                let _ = source.observers.send(env);
            }
            return Ok(());
        }
        if !has_space || state.queue.len() == SLOTS {
            state.overflow = true;
            tracing::error!(
                depth = state.queue.len(),
                queued_bytes = state.bytes,
                "session delivery overflow; failing session"
            );
            let _ = source.observers.send(SessionEnvelope {
                session_id: env.session_id,
                turn_gen: env.turn_gen,
                event: SessionEvent::TurnResult {
                    is_error: true,
                    api_error_status: None,
                    result_text: OVERFLOW.into(),
                    epoch: env.turn_gen,
                    outcome: TurnOutcome::Failed,
                },
            });
            drop(state);
            inbox.ready.notify_one();
            return Err(());
        }
        // The usual path has only a persistence owner. Move its event without
        // cloning. Keep observer order identical across concurrent producers.
        if source.observers.receiver_count() != 0 {
            let _ = source.observers.send(env.clone());
        }
        let wake = state.queue.is_empty();
        state.queue.push_back((env, size));
        state.bytes += size;
        drop(state);
        if wake {
            inbox.ready.notify_one();
        }
        Ok(())
    }
}

fn append_same_stream(last: &mut SessionEnvelope, next: &SessionEnvelope) -> Option<usize> {
    if last.turn_gen != next.turn_gen || last.session_id != next.session_id {
        return None;
    }
    use SessionEvent::{MessageDelta, ToolOutputDelta};
    match (&mut last.event, &next.event) {
        (
            MessageDelta { item_id, text },
            MessageDelta {
                item_id: key,
                text: delta,
            },
        )
        | (
            ToolOutputDelta { item_id, text },
            ToolOutputDelta {
                item_id: key,
                text: delta,
            },
        ) if item_id == key && text.len().saturating_add(delta.len()) <= JOIN_LIMIT => {
            text.push_str(delta);
            Some(delta.len())
        }
        _ => None,
    }
}

fn payload_size(env: &SessionEnvelope) -> usize {
    use SessionEvent::{MessageDelta, Preview, ThoughtDelta, ToolOutputDelta};
    let bytes = match &env.event {
        MessageDelta { item_id, text } | ThoughtDelta { item_id, text } | ToolOutputDelta { item_id, text } => {
            item_id.len() + text.len()
        }
        Preview { text, .. } => text.len(),
        SessionEvent::Heartbeat
        | SessionEvent::TurnStarted { .. }
        | SessionEvent::Cancel
        | SessionEvent::UsageDelta { .. }
        | SessionEvent::Lagged { .. }
        | SessionEvent::Rewound { .. } => 0,
        SessionEvent::PromptAccepted { client_msg_id } | SessionEvent::MessageLifecycle { client_msg_id, .. } => {
            client_msg_id.len()
        }
        SessionEvent::AskResolved { request_id } | SessionEvent::PermissionResolved { request_id, .. } => {
            request_id.len()
        }
        SessionEvent::SessionTitle { title } => title.len(),
        SessionEvent::TurnDiffUpdated { diff } => diff.len(),
        SessionEvent::BackendTurnBound { backend_turn_id } => backend_turn_id.len(),
        SessionEvent::BackendBound { backend_session_id } => backend_session_id.as_ref().map_or(0, String::len),
        SessionEvent::ToolResult {
            tool_use_id,
            parent_tool_use_id,
            content,
            ..
        } => {
            use crate::event::ToolResultContent;
            let mut bytes = tool_use_id.len() + parent_tool_use_id.as_ref().map_or(0, String::len);
            for item in content {
                bytes += match item {
                    ToolResultContent::Text(text) => text.len(),
                    ToolResultContent::Image { media_type, data } => media_type.len() + data.len(),
                    ToolResultContent::FilePath {
                        path,
                        mime,
                        old_text,
                        new_text,
                    } => {
                        path.len()
                            + mime.as_ref().map_or(0, String::len)
                            + old_text.as_ref().map_or(0, String::len)
                            + new_text.as_ref().map_or(0, String::len)
                    }
                } + std::mem::size_of::<ToolResultContent>();
            }
            bytes
        }
        _ => {
            // Count nested JSON and media without allocating a serialized copy.
            struct Counter(usize);
            impl std::io::Write for Counter {
                fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                    self.0 = self.0.saturating_add(buf.len());
                    Ok(buf.len())
                }
                fn flush(&mut self) -> std::io::Result<()> {
                    Ok(())
                }
            }
            let mut counter = Counter(0);
            if serde_json::to_writer(&mut counter, &env.event).is_err() {
                return BYTE_LIMIT + 1;
            }
            counter.0
        }
    };
    bytes.saturating_add(env.session_id.len())
}
#[cfg(test)]
mod tests {
    use super::super::event_pressure::EventPressure;
    use super::*;

    fn env(event: SessionEvent) -> SessionEnvelope {
        SessionEnvelope {
            session_id: "s".into(),
            turn_gen: 1,
            event,
        }
    }

    fn chunk(i: usize) -> SessionEnvelope {
        let text = format!("item{i},");
        let item_id = (i / 64).to_string();
        env(match i % 256 {
            126 => SessionEvent::Permission {
                request_id: i.to_string(),
                kind: Default::default(),
                metadata: None,
                tool_name: None,
                input: None,
            },
            127 | 255 => SessionEvent::ToolResult {
                tool_use_id: item_id,
                is_error: false,
                content: vec![],
                parent_tool_use_id: None,
            },
            128..=254 => SessionEvent::ToolOutputDelta { item_id, text },
            _ => SessionEvent::MessageDelta { item_id, text },
        })
    }

    fn finish() -> SessionEnvelope {
        env(SessionEvent::TurnResult {
            is_error: false,
            api_error_status: None,
            result_text: String::new(),
            epoch: 1,
            outcome: Default::default(),
        })
    }

    #[tokio::test]
    async fn stalled_persistence_preserves_8192_mixed_events_and_controls_with_two_observers() {
        let (tx, mut idle) = EventSender::channel(SLOTS);
        let mut healthy = tx.subscribe();
        let mut owner = tx.persistence_events();
        // Fill the primary without polling it. A control on the same task
        // must be answered before the simulated stall is released.
        let (ack, rx) = tokio::sync::oneshot::channel();
        let gate = tokio::spawn(async move {
            let mut pressure = EventPressure::default();
            for i in 0..8192 {
                pressure.before_batch(&tx, 1).await;
                let frame = chunk(i);
                tx.send(frame.clone()).unwrap();
                assert_eq!(healthy.recv().await.unwrap(), frame);
            }
            tx.send(finish()).unwrap();
            assert_eq!(healthy.recv().await.unwrap(), finish());
            ack.send(()).unwrap();
            assert!(matches!(
                idle.try_recv(),
                Err(broadcast::error::TryRecvError::Lagged(_))
            ));
        });
        tokio::time::timeout(std::time::Duration::from_secs(3), rx)
            .await
            .unwrap()
            .unwrap();
        gate.await.unwrap();
        let mut i = 0;
        while i < 8192 {
            let frame = owner.next().await.unwrap().unwrap();
            let mut expected = chunk(i);
            i += 1;
            while expected != frame && i < 8192 {
                assert!(append_same_stream(&mut expected, &chunk(i)).is_some());
                i += 1;
            }
            assert_eq!(frame, expected);
        }
        assert_eq!(owner.next().await.unwrap().unwrap(), finish());
        assert!(owner.next().await.is_none());
    }

    #[tokio::test]
    async fn hard_limit_fails_explicitly_without_later_success_or_silent_overwrite() {
        let (tx, mut observer) = EventSender::channel(2 * SLOTS);
        let mut owner = tx.persistence_events();
        for _ in 0..SLOTS {
            tx.send(env(SessionEvent::Heartbeat)).unwrap();
        }
        assert!(tx.send(chunk(126)).is_err());
        assert!(tx.send(finish()).is_err());
        for _ in 0..SLOTS {
            assert_eq!(owner.next().await.unwrap().unwrap(), env(SessionEvent::Heartbeat));
            assert_eq!(observer.recv().await.unwrap(), env(SessionEvent::Heartbeat));
        }
        assert!(matches!(owner.next().await, Some(Err(BackendError::Transport(_)))));
        assert!(owner.next().await.is_none());
        assert!(matches!(
            observer.recv().await.unwrap().event,
            SessionEvent::TurnResult { is_error: true, .. }
        ));
        assert!(observer.try_recv().is_err());
    }

    #[tokio::test]
    async fn byte_budget_drops_only_preview_and_does_not_depend_on_free_slots() {
        let (tx, _) = EventSender::channel(SLOTS);
        let mut owner = tx.persistence_events();
        // Reserve the budget synthetically to exercise the byte limit without a huge allocation.
        tx.0.inbox.state.lock().unwrap().bytes = BYTE_LIMIT - 20;
        tx.send(env(SessionEvent::Preview {
            text: "replaceable".into(),
            sequence: 1,
        }))
        .unwrap();
        tx.send(chunk(1)).unwrap();
        assert!(
            tx.send(env(SessionEvent::MessageDelta {
                item_id: "a".into(),
                text: "large".repeat(10)
            }))
            .is_err()
        );
        assert_eq!(owner.next().await.unwrap().unwrap(), chunk(1));
        assert!(owner.next().await.unwrap().is_err());
    }

    #[tokio::test]
    async fn detached_reader_releases_buffer_and_reattaches_without_stale_data() {
        let (tx, _) = EventSender::channel(SLOTS);
        let mut owner = tx.persistence_events();
        let mut duplicate = tx.persistence_events();
        assert!(duplicate.next().await.unwrap().is_err());
        tx.send(chunk(0)).unwrap();
        assert_eq!(owner.next().await.unwrap().unwrap(), chunk(0));
        tx.send(chunk(1)).unwrap();
        drop(owner);
        assert!(tx.send(chunk(2)).is_err());
        let mut next = tx.persistence_events();
        tx.send(chunk(3)).unwrap();
        assert_eq!(next.next().await.unwrap().unwrap(), chunk(3));
        drop(tx);
        assert!(next.next().await.is_none());
    }

    #[test]
    fn append_never_crosses_sessions_generations_items_or_event_kinds() {
        let mut first = chunk(0);
        let mut other = chunk(1);
        other.turn_gen += 1;
        assert!(append_same_stream(&mut first, &other).is_none());
        other.turn_gen -= 1;
        other.session_id = "different".into();
        assert!(append_same_stream(&mut first, &other).is_none());
        assert!(append_same_stream(&mut first, &chunk(64)).is_none());
        assert!(
            append_same_stream(
                &mut first,
                &env(SessionEvent::ToolOutputDelta {
                    item_id: "0".into(),
                    text: "different".into()
                })
            )
            .is_none()
        );
        assert_eq!(first, chunk(0));
    }
}
