//! A second, lossy display path. The authoritative reader never consults
//! this state to produce text, tool results or the terminal event.
use std::time::{Duration, Instant};

use crate::event::SessionEvent;

const LIMIT: usize = 4096;
const INTERVAL: Duration = Duration::from_millis(125);

#[derive(Default)]
pub(super) struct Preview {
    item: String,
    text: String,
    sequence: u64,
    sent_at: Option<Instant>,
    pending_tools: usize,
    invalid: bool,
}

impl Preview {
    pub(super) fn configured() -> Option<Self> {
        (std::env::var_os("AIONUI_ANTIGRAVITY_PREVIEW").as_deref() == Some(std::ffi::OsStr::new("1")))
            .then(Self::default)
    }

    fn frame(&mut self) -> SessionEvent {
        self.sequence += 1;
        SessionEvent::Preview {
            text: self.text.clone(),
            sequence: self.sequence,
        }
    }

    fn clear(&mut self) -> Option<SessionEvent> {
        self.invalid = true;
        self.text.clear();
        self.sent_at.take().map(|_| self.frame())
    }

    pub(super) fn observe(&mut self, event: &SessionEvent, now: Instant) -> Option<SessionEvent> {
        match event {
            SessionEvent::MessageDelta { item_id, text } => {
                if self.pending_tools != 0 || item_id.is_empty() || text.is_empty() {
                    return None;
                }
                if self.item != *item_id {
                    self.item.clone_from(item_id);
                    self.text.clear();
                    self.invalid = false;
                    // First valid snapshot of a new item replaces the entire preview.
                    // Retain sent_at until validation so a malformed replacement clears it.
                }
                if self.invalid {
                    return None;
                }
                if text.contains('\u{fffd}') || self.text.len().saturating_add(text.len()) > LIMIT {
                    return self.clear();
                }
                let first = self.text.is_empty();
                self.text.push_str(text);
                if !first
                    && self
                        .sent_at
                        .is_some_and(|sent| now.saturating_duration_since(sent) < INTERVAL)
                {
                    return None;
                }
                self.sent_at = Some(now);
                Some(self.frame())
            }
            SessionEvent::ToolCall { .. } => {
                self.pending_tools += 1;
                self.clear()
            }
            SessionEvent::ToolResult { .. } => {
                self.pending_tools = self.pending_tools.saturating_sub(1);
                self.clear()
            }
            SessionEvent::Notice { .. } | SessionEvent::Permission { .. } | SessionEvent::Ask { .. } => self.clear(),
            // Final text / terminal delivery clears the preview in the renderer.
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{translate::Translator, wire::parse_line};
    use super::*;

    fn delta(id: &str, text: &str) -> SessionEvent {
        SessionEvent::MessageDelta {
            item_id: id.into(),
            text: text.into(),
        }
    }

    fn snapshot(sequence: u64, text: &str) -> Option<SessionEvent> {
        Some(SessionEvent::Preview {
            sequence,
            text: text.into(),
        })
    }

    #[test]
    fn first_immediate_then_bounded_snapshots_with_no_history() {
        let now = Instant::now();
        let mut preview = Preview::default();
        let first = preview.observe(&delta("1", "a"), now);
        assert_eq!(first, snapshot(1, "a"));
        assert!(serde_json::to_value(first).is_err());
        assert_eq!(preview.observe(&delta("1", "中"), now), None);
        assert_eq!(preview.observe(&delta("1", "b"), now + INTERVAL), snapshot(2, "a中b"));
        assert_eq!(preview.observe(&delta("1", "�"), now + INTERVAL), snapshot(3, ""));
        assert_eq!(preview.observe(&delta("1", "partial"), now + INTERVAL), None);
        assert_eq!(preview.observe(&delta("2", "next"), now), snapshot(4, "next"));
        assert_eq!(preview.observe(&delta("2", &"x".repeat(LIMIT)), now), snapshot(5, ""));
        assert_eq!(preview.observe(&delta("2", "late"), now), None);
        assert!(preview.text.is_empty());
    }

    #[test]
    fn tool_boundary_invalidates_the_old_item_but_allows_the_next_reply() {
        let now = Instant::now();
        let mut preview = Preview::default();
        let mut translator = Translator::default();
        let mut out = Vec::new();
        for line in [
            r#"{"event":"step_update","step_update":{"step_index":1,"state":"ACTIVE","step_type":"agent_response","text_delta":"interim"}}"#,
            r#"{"event":"step_update","step_update":{"step_index":2,"state":"ACTIVE","step_type":"tool","tool_name":"test"}}"#,
            r#"{"event":"step_update","step_update":{"step_index":2,"state":"DONE","step_type":"tool","tool_name":"test"}}"#,
            r#"{"event":"step_update","step_update":{"step_index":1,"state":"ACTIVE","step_type":"agent_response","text_delta":"late"}}"#,
            r#"{"event":"step_update","step_update":{"step_index":3,"state":"ACTIVE","step_type":"agent_response","text_delta":"fresh"}}"#,
        ] {
            for event in translator.translate(parse_line(line).unwrap()) {
                if let Some(frame) = preview.observe(&event, now) {
                    out.push(Some(frame));
                }
            }
        }
        assert_eq!(out, [snapshot(1, "interim"), snapshot(2, ""), snapshot(3, "fresh")]);
    }
}
