//! One Codex reader owns one conversation. Only that thread can drive its
//! reply, turn state, usage accounting and resume binding.
//!
//! Verified fields: Codex 0.180.0 app-server generate-json-schema --experimental,
//! ServerNotification.json and v2/ThreadStartedNotification.json (Thread.id,
//! parentThreadId, source.subAgent and the separate forkedFromId).

use serde_json::Value;
use tokio::sync::Mutex;

#[derive(Default)]
pub(super) struct ThreadScope {
    owner: Option<String>,
    awaiting_root: bool,
}

impl ThreadScope {
    pub(super) async fn accepts(&mut self, method: &str, params: &Value, binding: &Mutex<Option<String>>) -> bool {
        // Approval requests are process-wide reverse RPCs. Their resolutions
        // must reach the same request-id registry, including child approvals.
        if method == "serverRequest/resolved" {
            return true;
        }

        // Use the outer thread only. Parent collaboration items reference
        // other threads in their payload and still drive the subagent roster.
        let started = method == "thread/started";
        let id = if started {
            params.pointer("/thread/id")
        } else {
            params.get("threadId")
        };
        let Some(id) = id.and_then(Value::as_str).filter(|id| !id.is_empty()) else {
            return !started;
        };

        // Cache only a confirmed binding. The reader starts before the resume
        // handshake seeds it. Once known, deltas need no lock or allocation.
        if let Some(owner) = &self.owner {
            return id == owner;
        }
        let mut bound = binding.lock().await;
        if bound.is_none() && started {
            let thread = &params["thread"];
            if thread["parentThreadId"].is_string() || !thread["source"]["subAgent"].is_null() {
                // An early child's subsequent turn frames cannot establish the
                // conversation identity either. Wait for the owning thread.
                self.awaiting_root = true;
                return false;
            }
            *bound = Some(id.to_owned());
        }
        self.owner.clone_from(&bound);
        self.owner.as_deref().map_or(!self.awaiting_root, |owner| owner == id)
    }
}
