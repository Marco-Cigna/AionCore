//! Live tool output is a replaceable snapshot. The actual tool result takes
//! the normal path through the pump and is never truncated or rate limited.
use std::collections::{HashMap, VecDeque};
use std::time::Duration;

use tokio::time::Instant;

use super::{AgentStreamEvent, ToolCallEventData, ToolCallStatus};

const MAX_BYTES: usize = 64 * 1024;
const MARKER: &str = "[earlier tool output truncated]\n";
const INTERVAL: Duration = Duration::from_millis(100);

/// Retain only a bounded UTF-8 tail. A ring avoids shifting the entire
/// buffer for every small append once a verbose command fills it.
#[derive(Default)]
pub(super) struct Tail {
    bytes: VecDeque<u8>,
    clipped: bool,
    sent: u8,
    queued: bool,
}

impl Tail {
    pub(super) fn first(&self) -> bool {
        self.sent == 0
    }

    pub(super) fn push(&mut self, text: &str) {
        if self.bytes.len() + text.len() > MAX_BYTES {
            self.clipped = true;
        }
        let limit = if self.clipped {
            MAX_BYTES - MARKER.len()
        } else {
            MAX_BYTES
        };
        if text.len() >= limit {
            self.bytes.clear();
            self.bytes
                .extend(&text.as_bytes()[text.ceil_char_boundary(text.len() - limit)..]);
        } else {
            let discard = (self.bytes.len() + text.len()).saturating_sub(limit);
            self.bytes.drain(..discard);
            // If the cut split a character, discard its continuation bytes.
            while self.bytes.front().is_some_and(|b| b & 0xc0 == 0x80) {
                self.bytes.pop_front();
            }
            self.bytes.extend(text.as_bytes());
        }
    }

    pub(super) fn snapshot(&self) -> String {
        let mut out = Vec::with_capacity(self.bytes.len() + MARKER.len());
        if self.clipped {
            out.extend_from_slice(MARKER.as_bytes());
        }
        let (front, back) = self.bytes.as_slices();
        out.extend_from_slice(front);
        out.extend_from_slice(back);
        String::from_utf8(out).expect("preview cuts always start at a UTF-8 boundary")
    }

    fn frame(&mut self, id: &str, names: &HashMap<String, String>) -> AgentStreamEvent {
        self.sent = self.sent.saturating_add(1);
        self.queued = false;
        AgentStreamEvent::ToolCall(ToolCallEventData {
            call_id: id.to_owned(),
            name: names.get(id).cloned().unwrap_or_default(),
            args: serde_json::Value::Null,
            status: ToolCallStatus::Running,
            input: None,
            output: Some(self.snapshot()),
            description: None,
            parent_call_id: None,
        })
    }
}

/// A single FIFO per pump. Queue IDs, never copies of growing output. Keep
/// short calls responsive, then publish at most one noisy preview per tick.
#[derive(Default)]
pub(super) struct Previews {
    tails: HashMap<String, Tail>,
    pending: VecDeque<String>,
    deadline: Option<Instant>,
}

impl Previews {
    pub(super) fn tail(&mut self, id: &str) -> &mut Tail {
        self.tails.entry(id.to_owned()).or_default()
    }

    pub(super) fn update(&mut self, id: &str, names: &HashMap<String, String>) -> Option<AgentStreamEvent> {
        let tail = self.tails.get_mut(id)?;
        if tail.sent == 0 || (tail.sent < 16 && tail.bytes.len() <= 4096 && !tail.clipped) {
            return Some(tail.frame(id, names));
        }
        if !tail.queued {
            self.pending.push_back(id.to_owned());
            tail.queued = true;
            self.deadline.get_or_insert_with(|| Instant::now() + INTERVAL);
        }
        None
    }

    // Cancellation-safe inside the pump's select: mutate only after waking.
    pub(super) async fn due(&self) {
        match self.deadline {
            Some(deadline) => tokio::time::sleep_until(deadline).await,
            None => std::future::pending().await,
        }
    }

    pub(super) fn pop(&mut self, names: &HashMap<String, String>) -> Option<AgentStreamEvent> {
        let id = self.pending.pop_front()?;
        self.deadline = (!self.pending.is_empty()).then(|| Instant::now() + INTERVAL);
        Some(self.tails.get_mut(&id)?.frame(&id, names))
    }

    pub(super) fn remove(&mut self, id: &str) -> Option<Tail> {
        let tail = self.tails.remove(id)?;
        if tail.queued {
            self.pending.retain(|pending| pending != id);
            if self.pending.is_empty() {
                self.deadline = None;
            }
        }
        Some(tail)
    }

    // A delayed Running frame is a tool event to the relay. Emitting it
    // after text would split the text segment. Keep the tail for the next
    // delta, an empty result or a cancellation, but disarm its timer.
    pub(super) fn cancel_pending(&mut self) {
        for id in self.pending.drain(..) {
            if let Some(tail) = self.tails.get_mut(&id) {
                tail.queued = false;
            }
        }
        self.deadline = None;
    }

    pub(super) fn advance_generation(
        &mut self,
        open: &HashMap<String, String>,
        args: &HashMap<String, serde_json::Value>,
    ) {
        self.cancel_pending();
        self.tails
            .retain(|id, _| open.contains_key(id) && super::is_detached_exec_call(args.get(id)));
    }

    pub(super) fn retain_open(&mut self, open: &HashMap<String, String>) {
        self.tails.retain(|id, _| open.contains_key(id));
        self.pending.retain(|id| open.contains_key(id));
        if self.pending.is_empty() {
            self.deadline = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_tail_survives_large_and_split_utf8_writes() {
        let mut tail = Tail::default();
        let mut reference = "界".repeat(MAX_BYTES / 3);
        tail.push(&reference);
        assert_eq!(tail.snapshot(), reference);
        for part in [
            "💡!".to_owned(),
            "ß".repeat(MAX_BYTES),
            "終".repeat(3000),
            "tail".into(),
        ] {
            reference.push_str(&part);
            tail.push(&part);
            let cut = reference.ceil_char_boundary(reference.len() - (MAX_BYTES - MARKER.len()));
            assert_eq!(tail.snapshot(), format!("{MARKER}{}", &reference[cut..]));
            assert!(tail.bytes.len() <= MAX_BYTES - MARKER.len());
        }
    }

    #[tokio::test]
    async fn noisy_previews_queue_only_ids_flush_latest_and_cancel_in_order() {
        let mut previews = Previews::default();
        let names = HashMap::from([("a".to_owned(), "command".to_owned())]);
        for id in ["a", "b", "c"] {
            previews.tail(id).push("start");
            assert!(previews.update(id, &names).is_some());
            for _ in 0..1000 {
                previews.tail(id).push(&"x".repeat(4096));
                assert!(previews.update(id, &names).is_none());
            }
            previews.tail(id).push("latest");
            assert!(previews.update(id, &names).is_none());
        }
        assert_eq!(previews.pending.len(), 3);
        previews.remove("b");
        tokio::time::timeout(Duration::from_secs(2), previews.due())
            .await
            .unwrap();
        let Some(AgentStreamEvent::ToolCall(frame)) = previews.pop(&names) else {
            panic!("expected preview");
        };
        assert_eq!((frame.call_id.as_str(), frame.name.as_str()), ("a", "command"));
        let text = frame.output.unwrap();
        assert!(text.starts_with(MARKER) && text.ends_with("latest") && text.len() <= MAX_BYTES);
        assert_eq!(previews.pending.front().unwrap(), "c");
        previews.remove("c");
        assert!(previews.deadline.is_none());
        assert!(previews.pop(&names).is_none());
    }
}
