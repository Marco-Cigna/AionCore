//! Reconcile the requests belonging to one Codex turn, without changing the
//! context size. Wire fields verified in codex_conn.rs::usage_window_tests
//! (live 0.145.0 probe) and `codex app-server generate-json-schema`.

use crate::event::SessionEvent;
use serde_json::Value;

#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Counts {
    input: u64,
    output: u64,
    cache: u64,
    writes: u64,
    reasoning: u64,
}

impl Counts {
    fn parse(value: &Value) -> Option<Self> {
        let input = value.get("inputTokens")?.as_u64()?;
        let output = value.get("outputTokens")?.as_u64()?;
        let cache = value.get("cachedInputTokens")?.as_u64()?;
        let reasoning = value.get("reasoningOutputTokens")?.as_u64()?;
        let tokens = value.get("totalTokens")?.as_u64()?;
        // A context-only refresh can report positive occupancy and all zero
        // request counters. It contributes no new work.
        if cache > input
            || reasoning > output
            || ((input != 0 || output != 0) && tokens != input.checked_add(output)?)
        {
            return None;
        }
        Some(Self {
            input,
            output,
            cache,
            writes: value.get("cacheWriteInputTokens").map_or(Some(0), Value::as_u64)?,
            reasoning,
        })
    }

    fn add(self, next: Self) -> Option<Self> {
        Some(Self {
            input: self.input.checked_add(next.input)?,
            output: self.output.checked_add(next.output)?,
            cache: self.cache.checked_add(next.cache)?,
            writes: self.writes.checked_add(next.writes)?,
            reasoning: self.reasoning.checked_add(next.reasoning)?,
        })
    }
}

/// One reader, one active turn and constant memory regardless of report count.
#[derive(Default)]
pub(super) struct AttemptUsage {
    turn: Option<String>,
    generation: Option<u64>,
    previous: Option<(Counts, Counts, u64)>,
    sum: Option<Counts>,
}

impl AttemptUsage {
    pub(super) fn start(&mut self, generation: u64, turn: Option<&str>) -> bool {
        if self.generation != Some(generation) || self.turn.as_deref() != turn {
            self.generation = Some(generation);
            self.turn = turn.map(str::to_owned);
            self.previous = None;
            self.sum = Some(Counts::default());
            return true;
        }
        false
    }

    pub(super) fn active(&self, generation: u64, params: &Value) -> bool {
        self.generation == Some(generation)
            && self.turn.is_some()
            && self.turn.as_deref() == params.get("turnId").and_then(Value::as_str)
    }

    /// Return false only for an exact repeat or a stale turn. An uncertain
    /// interval still updates occupancy but invalidates work until a new turn.
    pub(super) fn apply(&mut self, generation: u64, params: &Value, event: &mut SessionEvent) -> bool {
        if self.generation.is_some_and(|prior| prior != generation) {
            return false;
        }
        let Some(active) = self.turn.as_deref() else {
            return true;
        };
        let Some(id) = params.get("turnId").and_then(Value::as_str) else {
            self.sum = None;
            return true;
        };
        if active != id {
            return false;
        }
        let Some((last, total)) = params
            .pointer("/tokenUsage/last")
            .and_then(Counts::parse)
            .zip(params.pointer("/tokenUsage/total").and_then(Counts::parse))
        else {
            self.sum = None;
            return true;
        };
        let Some(occupancy) = params.pointer("/tokenUsage/last/totalTokens").and_then(Value::as_u64) else {
            self.sum = None;
            return true;
        };
        if let Some((prev_last, prev_total, prev_occupancy)) = self.previous {
            if (last, total, occupancy) == (prev_last, prev_total, prev_occupancy) {
                return false;
            }
            if prev_total.add(last) != Some(total) {
                self.sum = None;
            }
        } else if total.input < last.input
            || total.output < last.output
            || total.cache < last.cache
            || total.reasoning < last.reasoning
            || total.writes < last.writes
        {
            self.sum = None;
        }
        self.previous = Some((last, total, occupancy));
        self.sum = self.sum.and_then(|sum| sum.add(last));
        if let Some(sum) = self.sum
            && let Some(total_tokens) = sum.input.checked_add(sum.output).filter(|&n| n > 0)
            && let SessionEvent::UsageDelta { breakdown, .. } = event
        {
            breakdown.attempt = Some(crate::event::AttemptTokens {
                input_tokens: sum.input,
                output_tokens: sum.output,
                cached_read_tokens: sum.cache,
                cached_write_tokens: sum.writes,
                thought_tokens: sum.reasoning,
                total_tokens,
            });
        }
        true
    }
}

/// Reader-local observations. Count usage notifications accepted after duplicate
/// filtering. These are not necessarily distinct model calls.
#[derive(Default)]
pub(super) struct TurnMetrics {
    started: Option<std::time::Instant>,
    first_text_ms: Option<u64>,
    last_text_ms: Option<u64>,
    compaction: Option<(String, String, std::time::Instant)>,
    reports: u64,
}

impl TurnMetrics {
    pub(super) fn start(&mut self) {
        *self = Self {
            started: Some(std::time::Instant::now()),
            ..Default::default()
        };
    }

    pub(super) fn report(&mut self) {
        self.reports = self.reports.saturating_add(1);
    }

    pub(super) fn text(&mut self) {
        if let Some(at) = self.started {
            let ms = at.elapsed().as_millis() as u64;
            self.first_text_ms.get_or_insert(ms);
            self.last_text_ms = Some(ms);
        }
    }

    pub(super) fn finish(&mut self, generation: u64) {
        if let Some(at) = self.started.take() {
            tracing::debug!(generation, first_text_ms=?self.first_text_ms, last_text_ms=?self.last_text_ms,
                reports=self.reports, elapsed_ms=at.elapsed().as_millis() as u64, "codex native turn timings");
        }
        self.compaction = None;
    }

    // ItemStartedNotification and ItemCompletedNotification from the native
    // 0.180.0 app-server schema. The legacy thread/compacted marker has no duration.
    pub(super) fn invalidates_context(&mut self, method: &str, params: &Value, generation: u64) -> bool {
        match method {
            "thread/started" => {
                self.compaction = None;
                true
            }
            "thread/compacted" => {
                tracing::debug!(generation, "codex compaction marker");
                true
            }
            "item/started" | "item/completed"
                if params.pointer("/item/type").and_then(Value::as_str) == Some("contextCompaction") =>
            {
                let key = params
                    .get("turnId")
                    .and_then(Value::as_str)
                    .zip(params.pointer("/item/id").and_then(Value::as_str));
                if method == "item/started" {
                    self.compaction = key.map(|(turn, id)| (turn.to_owned(), id.to_owned(), std::time::Instant::now()));
                    tracing::debug!(
                        generation,
                        before_text = self.first_text_ms.is_none(),
                        "codex compaction started"
                    );
                } else {
                    let duration_ms = self.compaction.take().and_then(|(turn, id, at)| {
                        (key == Some((turn.as_str(), id.as_str()))).then(|| at.elapsed().as_millis() as u64)
                    });
                    tracing::debug!(
                        generation,
                        ?duration_ms,
                        before_text = self.first_text_ms.is_none(),
                        "codex compaction completed"
                    );
                }
                true
            }
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn context_changes_include_legacy_unpaired_and_bracketed_compactions_only() {
        let mut m = TurnMetrics::default();
        let item = serde_json::json!({"turnId":"t","item":{"id":"i","type":"contextCompaction"}});
        assert!(!m.invalidates_context("item/started", &serde_json::json!({"item":{"type":"agentMessage"}}), 1));
        assert!(m.invalidates_context("item/completed", &item, 1));
        assert!(m.invalidates_context("item/started", &item, 1));
        assert!(m.compaction.is_some());
        assert!(m.invalidates_context("thread/compacted", &Value::Null, 1));
        assert!(m.invalidates_context("item/completed", &item, 1));
        assert!(m.compaction.is_none());
        assert!(m.invalidates_context("thread/started", &Value::Null, 2));
    }
}
