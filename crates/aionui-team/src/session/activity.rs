//! A lead may reuse only state acknowledged by the same conversation.
//! One pending snapshot replaces the last one. A retry before acknowledgement
//! therefore gets a complete snapshot, even if the previous send never started.
use super::TeamAgent;
use serde_json::{Value, json};
use std::collections::BTreeMap;

type Workers = BTreeMap<String, Value>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Format {
    Workers,
    Codex(u64),
    Fields(Option<u64>),
}

#[derive(Default)]
pub(super) struct Activity {
    last: Option<Snapshot>,
}

struct Snapshot {
    slot: String,
    conversation: String,
    backend: String,
    model: String,
    format: Format,
    pending: Option<String>,
    suffix_bytes: usize,
    workers: Workers,
}

impl Activity {
    pub(super) fn clear(&mut self, slot: &str) {
        if self.last.as_ref().is_some_and(|s| s.slot == slot) {
            self.last = None;
        }
    }

    pub(super) fn acknowledge(&mut self, batch: &str, conversation: &str, revision: Option<u64>) {
        if let Some(s) = self.last.as_mut()
            && s.pending.as_deref() == Some(batch)
            && s.conversation == conversation
            && (s.format == Format::Workers
                || revision.is_some_and(|id| s.format == Format::Fields(Some(id)) || s.format == Format::Codex(id)))
        {
            s.pending = None;
        }
    }

    /// A reader can detach or compact while the mailbox is mirrored. The
    /// activity is always the last block, after task details and role prompts.
    pub(super) fn revalidate(&mut self, batch: &str, current: Option<u64>, prompt: &mut String) {
        let Some(s) = self.last.as_mut().filter(|s| s.pending.as_deref() == Some(batch)) else {
            return;
        };
        let expected = match s.format {
            Format::Workers => return,
            Format::Codex(id) => Some(id),
            Format::Fields(id) => id,
        };
        if expected != current {
            prompt.truncate(prompt.len() - s.suffix_bytes);
            let full = render(None, &s.workers, false);
            s.suffix_bytes = full.len();
            prompt.push_str(&full);
            // Keep the old identity. An unmatched acknowledgement forces
            // another full snapshot once the new reader is confirmed.
        }
    }

    pub(super) fn prepare(
        &mut self,
        agent: &TeamAgent,
        batch: &str,
        reset: bool,
        format: Format,
        workers: Workers,
    ) -> String {
        let old = self.last.as_ref().filter(|s| {
            !reset
                && s.pending.is_none()
                && s.slot == agent.slot_id
                && s.conversation == agent.conversation_id
                && s.backend == agent.backend
                && s.model == agent.model
                && s.format == format
                && format != Format::Fields(None)
        });
        let message = render(
            old.map(|s| &s.workers),
            &workers,
            matches!(format, Format::Fields(Some(_))),
        );
        self.last = Some(Snapshot {
            slot: agent.slot_id.clone(),
            conversation: agent.conversation_id.clone(),
            backend: agent.backend.clone(),
            model: agent.model.clone(),
            format,
            pending: Some(batch.to_owned()),
            suffix_bytes: message.len(),
            workers,
        });
        message
    }
}

fn render(previous: Option<&Workers>, next: &Workers, fields: bool) -> String {
    let Some(old) = previous else {
        return format!(
            "\nWorker activity (Unix ms, full snapshot): {}",
            json!({"workers":next})
        );
    };
    let changed = next
        .iter()
        .filter(|(k, v)| old.get(*k) != Some(*v))
        .collect::<BTreeMap<_, _>>();
    let removed = old.keys().filter(|k| !next.contains_key(*k)).collect::<Vec<_>>();
    if changed.is_empty() && removed.is_empty() {
        return String::new();
    }
    let normal = format!(
        "\nWorker activity (Unix ms, changes only): {}",
        json!({"workers":changed,"removed":removed})
    );
    if !fields || changed.is_empty() {
        return normal;
    }
    let mut replace = BTreeMap::new();
    let mut edit = BTreeMap::new();
    for (id, worker) in changed {
        let Some((before, after)) = old.get(id).and_then(Value::as_object).zip(worker.as_object()) else {
            replace.insert(id, worker);
            continue;
        };
        // Only top-level null is a deletion. Nested values, including arrays
        // and their nulls, are atomic. Fall back for future nullable fields.
        let mut patch = serde_json::Map::new();
        for (key, value) in after {
            if before.get(key) != Some(value) {
                patch.insert(key.clone(), value.clone());
            }
        }
        for key in before.keys().filter(|k| !after.contains_key(*k)) {
            patch.insert(key.clone(), Value::Null);
        }
        let patch = Value::Object(patch);
        if after.values().any(Value::is_null) || patch.to_string().len() >= worker.to_string().len() {
            replace.insert(id, worker);
        } else {
            edit.insert(id, patch);
        }
    }
    if edit.is_empty() {
        return normal;
    }
    let compact = format!(
        "\nWorker activity (Unix ms; workers replace, edit sets fields, null deletes, removed drops workers): {}",
        json!({"workers":replace,"edit":edit,"removed":removed})
    );
    tracing::debug!(
        normal_bytes = normal.len(),
        sent_bytes = compact.len().min(normal.len()),
        "team worker activity"
    );
    if compact.len() < normal.len() { compact } else { normal }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn changes_require_the_same_model_context_and_successful_delivery() {
        let mut agent: TeamAgent = serde_json::from_value(json!({"slot_id":"lead","name":"lead","role":"lead",
            "conversation_id":"chat","backend":"codex","model":"one"}))
        .unwrap();
        let mut baseline = Activity::default();
        let state = || Workers::from([("a".into(), json!({"phase":"idle"}))]);
        let revision = Format::Fields(Some(1));
        assert!(
            baseline
                .prepare(&agent, "1", false, revision, state())
                .contains("full snapshot")
        );
        baseline.acknowledge("1", "chat", Some(2));
        assert!(
            baseline
                .prepare(&agent, "2", false, revision, state())
                .contains("full snapshot")
        );
        baseline.acknowledge("2", "chat", Some(1));
        assert!(baseline.prepare(&agent, "3", false, revision, state()).is_empty());
        let mut prompt = String::from("untouched");
        baseline.revalidate("3", Some(2), &mut prompt);
        assert!(prompt.starts_with("untouched\nWorker activity (Unix ms, full snapshot)"));
        baseline.acknowledge("3", "chat", Some(2));
        assert!(
            baseline
                .prepare(&agent, "4", false, Format::Fields(Some(2)), state())
                .contains("full snapshot")
        );
        baseline.acknowledge("4", "chat", Some(2));
        agent.model = "two".to_owned();
        assert!(
            baseline
                .prepare(&agent, "5", false, Format::Fields(Some(2)), state())
                .contains("full snapshot")
        );
        baseline.acknowledge("5", "chat", Some(2));
        assert!(
            baseline
                .prepare(&agent, "6", false, Format::Fields(None), state())
                .contains("full snapshot")
        );
        baseline.acknowledge("6", "chat", None);
        assert!(
            baseline
                .prepare(&agent, "7", false, Format::Fields(None), state())
                .contains("full snapshot")
        );
    }

    #[test]
    fn edits_are_smaller_and_restore_the_exact_worker_state() {
        let before = Workers::from([
            (
                "a".into(),
                json!({"phase":"idle","backend":"x".repeat(180),"assigned":["1"],"locks":["a"]}),
            ),
            ("b".into(), json!({"phase":"idle"})),
        ]);
        let after = Workers::from([
            (
                "a".into(),
                json!({"phase":"running","backend":"x".repeat(180),"assigned":["1","2"],"checks":[{"state":null}]}),
            ),
            ("c".into(), json!({"phase":"idle"})),
        ]);
        let text = render(Some(&before), &after, true);
        assert!(text.len() < render(Some(&before), &after, false).len());
        let delta: Value = serde_json::from_str(text.split_once("): ").unwrap().1).unwrap();
        let mut restored = before;
        for id in delta["removed"].as_array().unwrap() {
            restored.remove(id.as_str().unwrap());
        }
        restored.extend(serde_json::from_value::<Workers>(delta["workers"].clone()).unwrap());
        for (id, fields) in delta["edit"].as_object().unwrap() {
            let worker = restored.get_mut(id).unwrap().as_object_mut().unwrap();
            for (k, v) in fields.as_object().unwrap() {
                if v.is_null() {
                    worker.remove(k);
                } else {
                    worker.insert(k.clone(), v.clone());
                }
            }
        }
        assert_eq!(restored, after);
        assert_eq!(render(Some(&after), &after, true), "");
        let small = Workers::from([("c".into(), json!({"phase":"working"}))]);
        assert_eq!(render(Some(&after), &small, true), render(Some(&after), &small, false));
    }
}
