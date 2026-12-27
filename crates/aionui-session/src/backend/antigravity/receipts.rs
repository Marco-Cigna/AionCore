//! Accounting is independent of message rendering. Accept work only when
//! checked sums of explicit, distinct completed steps agree with a second
//! observation at the process boundary. A raw step, cumulative reading or
//! historical snapshot is never an attempt by itself.
//!
//! Wire fields: ~/aion/protocols/samples/antigravity-cli/1.1.8/ (see wire.rs).
//! Local cross-check: ~/.gemini/antigravity-cli/brain/<session>/<scope>/logs/
//! transcript_full.jsonl. Reconciled planner + checkpoint counters against 243
//! matched completions. A cancellation instead retained the last step. Do not
//! infer the same convention for new versions without testing the arithmetic.
use crate::event::AttemptTokens;

use super::wire::{AgyEvent, AgyState, AgyStepType, AgyUsage};

fn reading(raw: &AgyUsage) -> Option<AttemptTokens> {
    let input_tokens = raw.input_tokens?;
    let output_tokens = raw.output_tokens?;
    let total_tokens = raw.total_tokens;
    if total_tokens == 0 || input_tokens.checked_add(output_tokens)? != total_tokens {
        return None;
    }
    Some(AttemptTokens {
        input_tokens,
        output_tokens,
        cached_read_tokens: raw.cache_read_tokens?,
        cached_write_tokens: 0,
        thought_tokens: raw.thinking_tokens?,
        total_tokens,
    })
}

fn add(a: AttemptTokens, b: AttemptTokens) -> Option<AttemptTokens> {
    Some(AttemptTokens {
        input_tokens: a.input_tokens.checked_add(b.input_tokens)?,
        output_tokens: a.output_tokens.checked_add(b.output_tokens)?,
        cached_read_tokens: a.cached_read_tokens.checked_add(b.cached_read_tokens)?,
        cached_write_tokens: 0,
        thought_tokens: a.thought_tokens.checked_add(b.thought_tokens)?,
        total_tokens: a.total_tokens.checked_add(b.total_tokens)?,
    })
}

/// Scoped to one backend instance. Never restored from a persisted snapshot.
pub(super) struct Boundary {
    id: String,
    model: String,
    generation: u64,
    step: u64,
    totals: AttemptTokens,
}

pub(super) struct Receipts {
    generation: u64,
    resume: Option<String>,
    prior: Option<Boundary>,
    current: Option<Boundary>,
    input_seen: bool,
    response_seen: bool,
    invalid: bool,
    ended: bool,
}

impl Receipts {
    pub(super) fn new(generation: u64, resume: Option<String>, prior: Option<Boundary>) -> Self {
        Self {
            generation,
            resume,
            prior,
            current: None,
            input_seen: false,
            response_seen: false,
            invalid: false,
            ended: false,
        }
    }

    pub(super) fn invalidate(&mut self) {
        self.invalid = true;
    }

    pub(super) fn boundary(self) -> Option<Boundary> {
        if self.ended && !self.invalid {
            self.current
        } else {
            None
        }
    }

    pub(super) fn observe(&mut self, event: &AgyEvent) -> Option<AttemptTokens> {
        if self.invalid || self.ended {
            self.invalidate();
            return None;
        }
        // Fail closed on missing values, unknown step shapes or overflow.
        let receipt = self.checked(event);
        self.invalid = receipt.is_none();
        receipt.flatten()
    }

    fn checked(&mut self, event: &AgyEvent) -> Option<Option<AttemptTokens>> {
        match event {
            AgyEvent::Init(init) => {
                if self.current.is_some()
                    || init.conversation_id.trim().is_empty()
                    || self.resume.as_ref().is_some_and(|id| *id != init.conversation_id)
                {
                    return None;
                }
                let model = init.model.as_ref().filter(|m| !m.trim().is_empty())?;
                self.current = Some(Boundary {
                    id: init.conversation_id.clone(),
                    model: model.clone(),
                    generation: self.generation,
                    step: 0,
                    totals: AttemptTokens::default(),
                });
            }
            AgyEvent::StepUpdate(step) => {
                let current = self.current.as_mut()?;
                if (!step.conversation_id.is_empty() && step.conversation_id != current.id)
                    || matches!(step.state, AgyState::Unknown | AgyState::Error)
                    || matches!(step.step_type, AgyStepType::Unknown | AgyStepType::ErrorMessage)
                {
                    return None;
                }
                match (step.step_type, step.state) {
                    (AgyStepType::UserInput, AgyState::Done) if !self.input_seen && step.usage.is_none() => {
                        self.input_seen = true;
                        current.step = step.step_index;
                        if self.prior.as_ref().is_some_and(|p| p.step >= current.step) {
                            return None;
                        }
                    }
                    (AgyStepType::AgentResponse | AgyStepType::Checkpoint, AgyState::Done) => {
                        if !self.input_seen || step.step_index <= current.step {
                            return None;
                        }
                        let work = reading(step.usage.as_ref()?)?;
                        current.totals = add(current.totals, work)?;
                        current.step = step.step_index;
                        self.response_seen |= step.step_type == AgyStepType::AgentResponse;
                    }
                    (AgyStepType::UserInput, AgyState::Done) => return None,
                    _ if step.usage.is_some() => return None,
                    _ => {}
                }
            }
            AgyEvent::Result(result) => {
                self.ended = true;
                let current = self.current.as_mut()?;
                if !self.response_seen || result.status != "SUCCESS" || result.conversation_id != current.id {
                    return None;
                }
                let totals = reading(result.usage.as_ref()?)?;
                let work = current.totals;
                current.totals = totals;
                let prior = match (&self.resume, &self.prior) {
                    (None, None) => AttemptTokens::default(),
                    (Some(_), None) => {
                        // First complete reading following restart or interruption
                        // establishes a baseline but contributes no attempt.
                        return Some(None);
                    }
                    (Some(_), Some(p))
                        if p.id == current.id
                            && p.model == current.model
                            && p.generation.checked_add(1) == Some(current.generation) =>
                    {
                        p.totals
                    }
                    _ => return None,
                };
                if add(prior, work)? != totals {
                    return None;
                }
                return Some(Some(work));
            }
        }
        Some(None)
    }
}

#[cfg(test)]
mod tests {
    use super::super::wire::parse_line;
    use super::*;
    use serde_json::{Value, json};

    fn usage(n: u64) -> Value {
        json!({"input_tokens":n,"output_tokens":n,"thinking_tokens":n,
               "cache_read_tokens":n * 8,"total_tokens":n * 2})
    }

    fn fixture(step: u64, total: u64) -> Vec<Value> {
        vec![
            json!({"event":"init","conversation_id":"c","init":{"model":"m"}}),
            json!({"event":"step_update","step_update":{"step_index":step,"step_type":"user_input","state":"DONE"}}),
            json!({"event":"step_update","step_update":{"step_index":step+1,"step_type":"checkpoint","state":"DONE","usage":usage(1)}}),
            json!({"event":"step_update","step_update":{"step_index":step+2,"step_type":"agent_response","state":"DONE","usage":usage(2)}}),
            json!({"event":"result","result":{"conversation_id":"c","status":"SUCCESS","usage":usage(total)}}),
        ]
    }

    fn play(mut r: Receipts, frames: Vec<Value>) -> (Option<AttemptTokens>, Option<Boundary>) {
        let mut result = None;
        for frame in frames {
            result = r.observe(&parse_line(&frame.to_string()).unwrap());
        }
        (result, r.boundary())
    }

    #[test]
    fn checkpoint_and_response_must_reconcile_without_adding_cached_reads_again() {
        let (first, baseline) = play(Receipts::new(1, None, None), fixture(0, 3));
        assert_eq!(first.unwrap().total_tokens, 6);
        assert_eq!(first.unwrap().cached_read_tokens, 24);
        let (next, _) = play(Receipts::new(2, Some("c".into()), baseline), fixture(3, 6));
        assert_eq!(first, next);
        let (unknown, baseline) = play(Receipts::new(1, Some("c".into()), None), fixture(10, 13));
        assert_eq!(unknown, None);
        let (next, _) = play(Receipts::new(2, Some("c".into()), baseline), fixture(13, 16));
        assert_eq!(next, first);
    }

    #[test]
    fn reject_partial_mixed_reset_or_duplicate_reports() {
        for i in 0..11 {
            let mut frames = fixture(0, 3);
            match i {
                0 => frames[4]["result"]["status"] = json!("INTERRUPTED"),
                1 => frames[4]["result"]["conversation_id"] = json!("other"),
                2 => frames[3]["step_update"]["usage"]["cache_read_tokens"] = Value::Null,
                3 => frames[3]["step_update"]["usage"]["total_tokens"] = json!(0),
                4 => frames.insert(3, frames[2].clone()),
                5 => frames[3]["step_update"]["conversation_id"] = json!("other"),
                6 => frames[4]["result"]["usage"] = usage(1),
                7 => frames[3]["step_update"]["usage"]["cache_read_tokens"] = json!(u64::MAX),
                8 => {
                    frames.remove(2);
                }
                9 => {
                    frames.remove(1);
                }
                _ => frames[3]["step_update"]["step_type"] = json!("future_type"),
            }
            let (result, boundary) = play(Receipts::new(1, None, None), frames);
            assert_eq!(result, None, "case {i}");
            assert!(boundary.is_none(), "case {i}");
        }
    }
}
