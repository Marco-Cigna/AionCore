//! Passive session telemetry. Never send messages or enqueue work from this monitor.
use super::*;
use crate::types::TeamTask;
use aionui_api_types::TeamWorkerTime;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};

const MAX_GAP: i64 = 16_000;
type Phases = BTreeMap<String, String>;

#[derive(Default, Serialize, Deserialize)]
struct Observation {
    slots: Phases,
    tasks: Phases,
}

fn task_phases(tasks: &[TeamTask], live: &BTreeMap<String, Value>, paused: bool) -> Phases {
    let mut result = Phases::new();
    for task in tasks
        .iter()
        .filter(|t| matches!(t.status, TaskStatus::Pending | TaskStatus::InProgress))
    {
        let owner = task.owner.as_ref().and_then(|id| live.get(id));
        let phase = if paused {
            "inactive"
        } else if let Some(state) = owner {
            let sole = state["assigned"].as_array().is_some_and(|a| a.len() == 1);
            let check = state["checks"].as_array().and_then(|checks| {
                checks
                    .iter()
                    .find(|check| check["task_id"].as_str().map_or(sole, |id| id == task.id))
            });
            if let Some(check) = check {
                if check["state"] == "resource" {
                    "waiting"
                } else {
                    "checks"
                }
            } else if state["phase"] == "running" && state["active_task"].as_str().map_or(sole, |id| id == task.id) {
                if matches!(state["current_tool"].as_str(), Some("check" | "minecraft")) {
                    "checks"
                } else {
                    "work"
                }
            } else if state["phase"] == "running" && state["active_task"].is_null() {
                // An ambiguous active turn must not be charged to all owned tasks.
                continue;
            } else {
                "waiting"
            }
        } else {
            "waiting"
        };
        result.insert(task.id.clone(), phase.to_owned());
    }
    result
}

fn classify(state: &Value) -> Option<&'static str> {
    match state["checks"][0]["state"].as_str() {
        Some("testing" | "checking") => return Some("checks"),
        Some("resource") => return Some("resource"),
        _ => {}
    }
    Some(match state["phase"].as_str()? {
        "running" if matches!(state["current_tool"].as_str(), Some("check" | "minecraft")) => "checks",
        "running" => "work",
        "checking" => "checks",
        "cooldown" => "quota",
        "failed" | "paused" => "unavailable",
        "assigned" if state["dependencies"].as_array().is_some_and(|d| !d.is_empty()) => "dependency",
        "assigned" | "queued" | "starting" | "approval" | "blocked" => "waiting",
        "idle" if state["queued"].as_u64().unwrap_or(0) > 0 => "waiting",
        "idle" => "idle",
        _ => return None,
    })
}

fn phases(
    tasks: &[TeamTask],
    agents: &[TeamAgent],
    live: &BTreeMap<String, Value>,
    settings: &TeamEfficiencySettings,
    locks: &HashSet<String>,
    deferred: &HashSet<String>,
) -> Phases {
    if settings.paused {
        return Phases::new();
    }
    let mut slots = Phases::new();
    let mut candidates = Vec::new();
    let mut suspended = HashSet::new();
    for agent in agents.iter().filter(|a| a.role == TeammateRole::Teammate) {
        let id = &agent.slot_id;
        let Some(phase) = live.get(id).and_then(classify) else {
            continue;
        };
        if matches!(phase, "quota" | "unavailable") {
            suspended.insert(id.clone());
        } else if phase == "idle" && !deferred.contains(id) {
            candidates.push(agent.clone());
        }
        slots.insert(id.clone(), phase.to_owned());
    }
    let open = tasks
        .iter()
        .any(|t| matches!(t.status, TaskStatus::Pending | TaskStatus::InProgress));
    let active = slots.iter().any(|(slot, p)| {
        matches!(p.as_str(), "checks" | "work" | "resource")
            || matches!(live[slot]["phase"].as_str(), Some("approval" | "queued" | "starting"))
    });
    if !open && !active {
        return Phases::new();
    }

    // Plan only, with the same capacity, path, review and resource constraints
    // as dispatch. One ready task can represent at most one missed assignment.
    let mut policy = settings.clone();
    policy.auto_dispatch = true;
    for assignment in crate::dispatcher::select_ready_dispatch_assignments_with_suspended_slots(
        tasks,
        &candidates,
        &policy,
        locks,
        &suspended,
    ) {
        slots.insert(assignment.target_slot_id, "ready".into());
    }
    slots
}

impl TeamSession {
    #[cfg(test)]
    pub(super) async fn worker_sample(&self) -> Result<Phases, TeamError> {
        Ok(self.observation().await?.slots)
    }
    async fn observation(&self) -> Result<Observation, TeamError> {
        let settings = self.efficiency_settings();
        let tasks = self.scheduler.list_tasks().await?;
        if settings.paused {
            return Ok(Observation {
                slots: Phases::new(),
                tasks: task_phases(&tasks, &BTreeMap::new(), true),
            });
        }
        let live = self.try_live_state(&tasks).await?;
        let agents = self.scheduler.list_agents().await;
        let locks = self
            .resource_locks()
            .active_locks()
            .into_iter()
            .map(|l| l.resource)
            .collect();
        let deferred = self.orchestration.defer_until.iter().map(|e| e.key().clone()).collect();
        Ok(Observation {
            slots: phases(&tasks, &agents, &live, &settings, &locks, &deferred),
            tasks: task_phases(&tasks, &live, false),
        })
    }

    pub(crate) async fn observe_worker_time(&self) {
        let mut timer = tokio::time::interval(Duration::from_secs(10));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut previous: Option<(i64, Observation)> = None;
        loop {
            timer.tick().await;
            let sample = match self.observation().await {
                Ok(sample) => sample,
                Err(error) => {
                    previous = None;
                    warn!(team_id=%self.team_id(), %error, "worker observation skipped");
                    continue;
                }
            };
            let end = now_ms();
            if let Some((start, old)) = previous.replace((end, sample))
                && (1..=MAX_GAP).contains(&(end - start))
                && let Ok(payload) = serde_json::to_string(&old)
                && let Err(error) = self
                    .repo
                    .record_worker_interval(&self.user_id, self.team_id(), start, end, &payload)
                    .await
            {
                warn!(team_id=%self.team_id(), %error, "worker observation not saved");
            }
        }
    }
}

// Closed intervals never bridge app restarts, sleep or failed reads. Empty
// samples are observed but excluded from utilisation and dispatch efficiency.
pub(crate) fn summarize(rows: Vec<(i64, i64, String)>, now: i64) -> TeamWorkerTime {
    window(rows, now - 3_600_000, now, &BTreeMap::new()).0
}

pub(crate) fn window(
    rows: Vec<(i64, i64, String)>,
    since: i64,
    now: i64,
    completed: &BTreeMap<String, (i64, i64)>,
) -> (TeamWorkerTime, BTreeMap<String, BTreeMap<String, i64>>) {
    let mut result = TeamWorkerTime::default();
    let mut totals = BTreeMap::<String, BTreeMap<String, i64>>::new();
    let mut cursor = since;
    for (start, end, encoded) in rows {
        let left = start.max(cursor);
        let right = end.min(now);
        let elapsed = right - left;
        if elapsed <= 0 || end.saturating_sub(start) > MAX_GAP {
            continue;
        }
        let Ok(observation) = serde_json::from_str::<Observation>(&encoded).or_else(|_| {
            serde_json::from_str::<Phases>(&encoded).map(|slots| Observation {
                slots,
                tasks: Phases::new(),
            })
        }) else {
            continue;
        };
        cursor = end;
        result.observed_ms += elapsed;
        if !observation.slots.is_empty() {
            result.active_ms += elapsed;
        }
        for (slot, phase) in observation.slots {
            *result.by_slot.entry(slot).or_default().entry(phase).or_default() += elapsed;
        }
        for (task, phase) in observation.tasks {
            if let Some(&(created, finished)) = completed.get(&task) {
                let ms = right.min(finished) - left.max(created);
                if ms > 0 {
                    *totals.entry(task).or_default().entry(phase).or_default() += ms;
                }
            }
        }
    }
    (result, totals)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn window_clips_overlap_excludes_paused_sleep_restart_and_corrupt_data() {
        let running = json!({"a":"work","b":"quota"}).to_string();
        let now = 3_605_000;
        let result = summarize(
            vec![
                (0, 10_000, running.clone()),
                (8_000, 20_000, running.clone()),
                (20_000, 30_000, "{}".into()),
                (30_000, 300_000, running),
                (300_000, 310_000, "invalid".into()),
                (now - 8000, now + 1000, json!({"a":"checks","b":"ready"}).to_string()),
            ],
            now,
        );
        assert_eq!(result.observed_ms, 33_000);
        assert_eq!(result.active_ms, 23_000);
        assert_eq!(result.by_slot["a"]["work"], 15_000);
        assert_eq!(result.by_slot["b"]["quota"], 15_000);
        assert_eq!(result.by_slot["a"]["checks"], 8_000);
        assert_eq!(result.by_slot["b"]["ready"], 8_000);
    }

    #[test]
    fn distinguishes_blockers_from_work_and_unknown() {
        for (sample, expected) in [
            (json!({"phase":"assigned","dependencies":["a"]}), "dependency"),
            (json!({"phase":"assigned"}), "waiting"),
            (json!({"phase":"approval"}), "waiting"),
            (json!({"phase":"idle","queued":1}), "waiting"),
            (json!({"phase":"running","current_tool":"minecraft"}), "checks"),
            (json!({"phase":"running","checks":[{"state":"testing"}]}), "checks"),
            (json!({"phase":"running","checks":[{"state":"resource"}]}), "resource"),
            (json!({"phase":"cooldown"}), "quota"),
            (json!({"phase":"running"}), "work"),
            (json!({"phase":"failed"}), "unavailable"),
        ] {
            assert_eq!(classify(&sample), Some(expected));
        }
        assert_eq!(classify(&json!({"phase":"unknown"})), None);
    }
}
