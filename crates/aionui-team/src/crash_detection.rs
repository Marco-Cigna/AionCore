//! Classify fatal agent stream events into recoverable (rate-limited) vs crash.
//!
//! Paired with W4-D20a `detect_crash`. Rate-limit errors are surfaced as
//! `TeammateStatus::Failed` without going through crash recovery (no kill,
//! no testament) — see interface-contracts §23.

use aionui_ai_agent::protocol::events::AgentStreamEvent;
use regex::Regex;
use std::sync::OnceLock;

fn rate_limit_regex() -> &'static Regex {
    static REGEX: OnceLock<Regex> = OnceLock::new();
    REGEX.get_or_init(|| {
        Regex::new(r"(?i)429|rate.?limit|quota|too many requests").expect("rate-limit regex must compile")
    })
}

/// Compute the next permitted probe from a provider error. Explicit reset times
/// win. Unknown hard limits are probed conservatively and ordinary HTTP 429s
/// get a short cooldown. The deadline is scoped to the affected worker.
pub(crate) fn quota_retry_at(error: &str, now: i64) -> Option<i64> {
    use chrono::{Local, TimeZone, Utc};
    static LIMIT: OnceLock<Regex> = OnceLock::new();
    static RELATIVE: OnceLock<Regex> = OnceLock::new();
    static CLOCK: OnceLock<Regex> = OnceLock::new();
    let limit = LIMIT.get_or_init(|| Regex::new(r"(?i)\b(?:429|too many requests|rate[- ]limit(?:ed| exceeded)?|quota (?:reached|exceeded|exhausted)|hit your (?:usage|\d+-hour) limit)\b").unwrap());
    if !limit.is_match(error) {
        return None;
    }
    let relative = RELATIVE.get_or_init(|| Regex::new(r"(?i)(?:resets? in|retry in|retry-after:?)\s+(?:(\d+)\s*h(?:ours?)?\s*)?(?:(\d+)\s*m(?:inutes?)?\s*)?(?:(\d+)\s*s(?:econds?)?\b|(\d+)\b)?").unwrap());
    if let Some(c) = relative.captures(error) {
        let number = |i| c.get(i).and_then(|v| v.as_str().parse::<i64>().ok()).unwrap_or(0);
        let seconds = number(1)
            .saturating_mul(3600)
            .saturating_add(number(2).saturating_mul(60))
            .saturating_add(number(3))
            .saturating_add(number(4));
        if seconds > 0 {
            return Some(now.saturating_add(seconds.min(604800) * 1000));
        }
    }
    fn next_clock<T: TimeZone>(zone: T, now: i64, hour: u32, minute: u32) -> Option<i64> {
        let date = chrono::DateTime::<Utc>::from_timestamp_millis(now)?
            .with_timezone(&zone)
            .date_naive();
        for day in [date, date.succ_opt()?] {
            let local = day.and_hms_opt(hour, minute, 0)?;
            if let Some(reset) = zone.from_local_datetime(&local).earliest()
                && reset.timestamp_millis() > now
            {
                return Some(reset.timestamp_millis());
            }
        }
        None
    }
    let clock = CLOCK.get_or_init(|| {
        Regex::new(r"(?i)(?:resets?|try again at)\s+(\d{1,2})(?::(\d{2}))?\s*(am|pm)\b(?:\s+\(([\w/+-]+)\))?").unwrap()
    });
    if let Some(c) = clock.captures(error) {
        let hour: u32 = c[1].parse().ok()?;
        let minute = c.get(2).and_then(|m| m.as_str().parse().ok()).unwrap_or(0);
        if (1..=12).contains(&hour) && minute < 60 {
            let hour = hour % 12 + if c[3].eq_ignore_ascii_case("pm") { 12 } else { 0 };
            let reset = match c.get(4) {
                Some(z) => z
                    .as_str()
                    .parse::<chrono_tz::Tz>()
                    .ok()
                    .and_then(|z| next_clock(z, now, hour, minute)),
                None => next_clock(Local, now, hour, minute),
            };
            if reset.is_some() {
                return reset;
            }
        }
    }
    let hard_limit = error.to_ascii_lowercase();
    Some(
        now.saturating_add(if hard_limit.contains("quota") || hard_limit.contains("hit your") {
            300_000
        } else {
            60_000
        }),
    )
}

/// Returns true when an [`AgentStreamEvent::Error`] message looks like an
/// upstream rate-limit / quota response.
pub fn is_rate_limited(event: &AgentStreamEvent) -> bool {
    match event {
        AgentStreamEvent::Error(data) => rate_limit_regex().is_match(&data.message),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aionui_ai_agent::protocol::events::{ErrorEventData, StartEventData};

    #[test]
    fn provider_deadlines_distinguish_caps_from_execution_errors() {
        let now = chrono::DateTime::parse_from_rfc3339("2026-12-06T10:00:00Z")
            .unwrap()
            .timestamp_millis();
        assert_eq!(
            quota_retry_at("Third-party quota reached. Resets in 4h55m2s.", now),
            Some(now + 17_702_000)
        );
        assert_eq!(
            quota_retry_at("You've hit your 5-hour limit - resets 11pm (Australia/Sydney)", now),
            Some(now + 7_200_000)
        );
        assert_eq!(quota_retry_at("HTTP 429 Retry-After: 40", now), Some(now + 40_000));
        assert_eq!(quota_retry_at("test failure at line 1429", now), None);
    }

    fn error_event(message: &str) -> AgentStreamEvent {
        AgentStreamEvent::Error(ErrorEventData::legacy(message, None))
    }

    #[test]
    fn http_429_is_rate_limited() {
        assert!(is_rate_limited(&error_event("HTTP 429 Too Many Requests")));
    }

    #[test]
    fn rate_limit_phrase_is_rate_limited() {
        assert!(is_rate_limited(&error_event(
            "Anthropic API: rate limit exceeded, retry later"
        )));
    }

    #[test]
    fn plain_error_is_not_rate_limited() {
        assert!(!is_rate_limited(&error_event("syntax error at line 42")));
    }

    #[test]
    fn non_error_event_is_not_rate_limited() {
        assert!(!is_rate_limited(&AgentStreamEvent::Start(StartEventData::default())));
    }
}

// ---------------------------------------------------------------------------
// Crash detection (W4-D20a)
// ---------------------------------------------------------------------------

/// Reason an agent was classified as crashed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CrashReason {
    ProcessExited,
    SessionNotFound,
    Unknown(String),
}

/// Detect crash from an agent stream event.
/// Returns Some(reason) if the event indicates a crash, None otherwise.
pub fn detect_crash(event: &AgentStreamEvent) -> Option<CrashReason> {
    match event {
        AgentStreamEvent::Error(data) => {
            let msg = &data.message;
            if msg.contains("process exited unexpectedly") || msg.contains("process exited") {
                Some(CrashReason::ProcessExited)
            } else if msg.contains("Session not found") || msg.contains("session not found") {
                Some(CrashReason::SessionNotFound)
            } else {
                Some(CrashReason::Unknown(msg.clone()))
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod crash_tests {
    use super::*;
    use aionui_ai_agent::protocol::events::ErrorEventData;

    #[test]
    fn detect_crash_process_exited() {
        let event = AgentStreamEvent::Error(ErrorEventData::legacy("process exited unexpectedly", None));
        assert_eq!(detect_crash(&event), Some(CrashReason::ProcessExited));
    }

    #[test]
    fn detect_crash_session_not_found() {
        let event = AgentStreamEvent::Error(ErrorEventData::legacy("Session not found", None));
        assert_eq!(detect_crash(&event), Some(CrashReason::SessionNotFound));
    }

    #[test]
    fn detect_crash_other_error() {
        let event = AgentStreamEvent::Error(ErrorEventData::legacy("something else broke", None));
        assert_eq!(
            detect_crash(&event),
            Some(CrashReason::Unknown("something else broke".into()))
        );
    }

    #[test]
    fn detect_crash_non_error_returns_none() {
        let event = AgentStreamEvent::Start(aionui_ai_agent::protocol::events::StartEventData { session_id: None });
        assert_eq!(detect_crash(&event), None);
    }
}
