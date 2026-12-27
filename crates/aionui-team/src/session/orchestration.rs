//! Session-local progress and coalescing. The durable task board and mailbox
//! remain authoritative across restarts. No runtime handle is persisted.
use super::*;
use crate::types::TeamTask;
use crate::work_coordinator::SlotPhase;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};
use std::sync::Mutex;

#[derive(Default)]
pub(crate) struct Orchestration {
    pub(crate) defer_until: DashMap<String, i64>,
    pub(crate) checks: DashMap<String, BackgroundCheck>,
    pub(crate) verification_checks: DashMap<String, BackgroundCheck>,
    notices: Mutex<BTreeMap<String, String>>,
    pub(super) activity: Mutex<activity::Activity>,
    reads: Mutex<BTreeMap<String, (String, Instant, String)>>,
}

#[derive(Clone)]
pub(crate) struct BackgroundCheck {
    slot: String,
    task_id: Option<String>,
    since: i64,
    resource: Option<String>,
    running: bool,
    tests: bool,
    activity: &'static str,
}

impl BackgroundCheck {
    fn state(&self) -> &'static str {
        if !self.running {
            "resource"
        } else if self.tests {
            "testing"
        } else {
            "checking"
        }
    }
}

impl Orchestration {
    pub(crate) fn register_check(
        &self,
        key: String,
        slot: &str,
        task_id: Option<String>,
        command: &str,
        resource: Option<&str>,
    ) {
        // Only label recognizable test invocations. Never send shell text to the board.
        static TEST: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
            regex::Regex::new(r"(?i)(?:^|[\s;&|])(?:cargo(?:\s+\+\S+)?\s+test|(?:npm|pnpm|yarn|bun|go|dotnet|mvn)\s+(?:run\s+)?test|(?:npx\s+)?(?:pytest|vitest|jest|playwright\s+test)|python(?:3)?\s+-m\s+(?:pytest|unittest)|[^\s;&|]*gradle(?:w)?(?:\.bat)?\s+(?:[^;&|\r\n]*\s+)?(?:[:\w.-]*:)?(?:test|[\w.-]*(?:gameTest|integrationTest|unitTest|clientTest|serverTest)[\w.-]*))(?:\s|$|[;&|])").expect("test command regex")
        });
        let resource = resource.map(str::trim).filter(|s| !s.is_empty());
        let target = if key.starts_with("verification/") {
            &self.verification_checks
        } else {
            &self.checks
        };
        target.insert(
            key,
            BackgroundCheck {
                slot: slot.to_owned(),
                task_id,
                since: now_ms(),
                resource: resource.map(str::to_owned),
                running: resource.is_none(),
                tests: TEST.is_match(command),
                activity: tool_activity::command_kind(command),
            },
        );
    }

    pub(crate) fn start_check(&self, key: &str) {
        if let Some(mut check) = self
            .checks
            .get_mut(key)
            .or_else(|| self.verification_checks.get_mut(key))
        {
            check.running = true;
            check.since = now_ms();
        }
    }

    pub(crate) fn checking(&self, slot: &str) -> bool {
        self.checks.iter().any(|c| c.slot == slot)
    }
    pub(crate) fn note(&self, key: String, body: String) {
        let mut pending = self.notices.lock().unwrap_or_else(|p| p.into_inner());
        if pending.len() < 64 || pending.contains_key(&key) {
            pending.insert(key, body);
        } else {
            pending.insert("more".into(), "Other changes are on the task board.".into());
        }
    }

    // Only compress exact repeats from the same active turn. Never cache a
    // response for another caller, cursor, batch, or after a context reset.
    pub(crate) fn repeated(&self, key: &str, batch: &str, body: &str) -> bool {
        if body.len() > 512 * 1024 {
            return false;
        }
        let mut reads = self.reads.lock().unwrap_or_else(|p| p.into_inner());
        if reads
            .get(key)
            .is_some_and(|(id, at, old)| id == batch && at.elapsed() < Duration::from_secs(60) && old == body)
        {
            return true;
        }
        reads.insert(key.to_owned(), (batch.to_owned(), Instant::now(), body.to_owned()));
        false
    }
}

impl TeamSession {
    pub(super) async fn inspect_assignments(&self, notified: &mut HashSet<String>, now: i64) -> Result<(), TeamError> {
        let settings = self.efficiency_settings();
        if settings.paused {
            return Ok(());
        }
        let Some(lead) = self.scheduler.find_lead_slot_id().await else {
            return Ok(());
        };
        let tasks = self.scheduler.list_tasks().await?;
        let done = tasks
            .iter()
            .filter(|t| t.status == TaskStatus::Completed)
            .map(|t| &t.id)
            .collect::<HashSet<_>>();
        let assigned = tasks
            .iter()
            .filter(|t| {
                matches!(t.status, TaskStatus::InProgress | TaskStatus::Pending)
                    && t.owner.as_deref().is_some_and(|s| !s.is_empty() && s != lead)
                    && t.blocked_by.iter().all(|id| done.contains(id))
            })
            .collect::<Vec<_>>();
        if assigned.is_empty() {
            notified.clear();
            return Ok(());
        }
        let receipts = self
            .repo
            .stalled_receipts(&self.user_id, self.team_id(), now - 120_000)
            .await?;
        let progress = self.repo.member_progress(&self.user_id, self.team_id()).await?;
        let locks = self.resource_locks().active_locks();
        let mut current = HashSet::new();
        let mut alerts = Vec::new();
        let mut released = false;
        for task in assigned {
            let slot = task.owner.as_deref().unwrap_or_default();
            let state = self.work_coordinator.slot_snapshot(slot);
            if self.orchestration.checking(slot)
                || locks.iter().any(|l| l.holder_slot_id == slot)
                || state
                    .as_ref()
                    .is_some_and(|s| s.state == SlotPhase::Paused || s.quota_retry_at_ms.is_some_and(|at| at > now))
            {
                continue;
            }
            let last = progress.iter().find(|p| p.slot == slot);
            let active = state.as_ref().is_some_and(|s| s.active_batch.is_some());
            let since = task.updated_at.max(last.map_or(0, |p| p.at)).max(
                state
                    .as_ref()
                    .and_then(|s| s.active_turn_started_at_ms)
                    .unwrap_or_default(),
            );
            let age = now.saturating_sub(since);
            if age < 30_000 {
                continue;
            }
            let phase = if active {
                if age < 300_000 {
                    continue;
                }
                if last.is_some_and(|p| p.kind == "tool_call" && p.status == "work") {
                    "long command still active; check progress, do not duplicate"
                } else {
                    "active turn without recent progress; inspect before intervening"
                }
            } else if age >= 120_000 {
                "no active turn after two minutes; inspect delivery or approvals"
            } else {
                // Wake an existing loop once, never enqueue a duplicate assignment.
                let key = format!("wake/{}/{slot}/{}", task.id, task.updated_at);
                if !notified.contains(&key) {
                    self.event_loops.notify(slot);
                }
                current.insert(key);
                continue;
            };
            let mut reason = phase;
            if !active
                && settings.auto_dispatch
                && let Some((receipt, _, _)) = receipts.iter().find(|(_, id, owner)| id == &task.id && owner == slot)
                && let Ok(gate) = self.work_coordinator.begin_runtime_restart(slot)
            {
                // The idle gate forbids concurrent claims. The database also
                // refuses changed owners, stale receipts and any started task.
                let returned = self
                    .repo
                    .return_assignment(&self.user_id, self.team_id(), slot, &task.id, receipt)
                    .await;
                self.work_coordinator.abort_runtime_restart(slot, &gate);
                if returned? {
                    self.orchestration.defer_until.insert(slot.to_owned(), now + 120_000);
                    self.task_board.reload_and_broadcast(self.team_id(), &task.id).await?;
                    reason = "never started; returned to pending for redistribution";
                    released = true;
                }
            }
            let key = format!("alert/{}/{slot}/{since}/{reason}", task.id);
            if !notified.contains(&key) {
                alerts.push(format!("Task {} on {slot}: {reason}.", task.id));
            }
            current.insert(key);
        }
        if !alerts.is_empty() {
            self.enqueue_worker_notice(
                &lead,
                &alerts.join("\n"),
                "Assignments needing follow-up",
                WorkSource::DeliveryFailureNotification,
            )
            .await?;
        }
        *notified = current;
        if released && let Some(service) = self.service_upgrade() {
            service.try_auto_dispatch_team(self.team_id()).await?;
        }
        Ok(())
    }

    pub(crate) async fn live_state(&self, tasks: &[TeamTask]) -> BTreeMap<String, Value> {
        self.try_live_state(tasks).await.unwrap_or_default()
    }

    pub(super) async fn try_live_state(&self, tasks: &[TeamTask]) -> Result<BTreeMap<String, Value>, TeamError> {
        let mut result = BTreeMap::new();
        let progress = self.repo.member_progress(&self.user_id, self.team_id()).await?;
        let locks = self.resource_locks().active_locks();
        let done: HashSet<_> = tasks
            .iter()
            .filter(|t| t.status == TaskStatus::Completed)
            .map(|t| &t.id)
            .collect();
        for agent in self.scheduler.list_agents().await {
            let slot = agent.slot_id.as_str();
            let s = self.work_coordinator.slot_snapshot(slot);
            let quota = s.as_ref().and_then(|s| s.quota_retry_at_ms).filter(|at| *at > now_ms());
            let mut checks = self
                .orchestration
                .checks
                .iter()
                .chain(self.orchestration.verification_checks.iter())
                .filter(|e| e.slot == slot)
                .map(|e| e.value().clone())
                .collect::<Vec<_>>();
            checks.sort_by_key(|c| (!c.running, !c.tests, c.since, c.task_id.clone()));
            let checking = checks.first();
            let owned = tasks
                .iter()
                .filter(|t| {
                    t.owner.as_deref() == Some(slot) && matches!(t.status, TaskStatus::InProgress | TaskStatus::Pending)
                })
                .collect::<Vec<_>>();
            let latest = progress.iter().find(|p| p.slot == slot);
            let active = s.as_ref().is_some_and(|s| s.active_batch.is_some());
            let waiting = active
                && latest.is_some_and(|p| {
                    matches!(p.kind.as_str(), "permission" | "request_permission")
                        && !matches!(p.status.as_str(), "finish" | "error")
                });
            let phase = match s.as_ref() {
                Some(s) if matches!(s.runtime_constraint, RuntimeConstraint::Failed { .. }) => "failed",
                Some(s) if s.state == SlotPhase::Paused => "paused",
                _ if waiting => "approval",
                _ if checking.is_some() => "checking",
                _ if active => "running",
                _ if quota.is_some() => "cooldown",
                Some(s) if s.state == SlotPhase::Starting => "starting",
                Some(s) if s.state == SlotPhase::Blocked => "blocked",
                Some(s) if s.state == SlotPhase::Queued => "queued",
                _ if !owned.is_empty() => "assigned",
                _ => "idle",
            };
            let tool = latest.and_then(|p| tool_activity::tool_kind(p.tool_meta.as_deref()?));
            let started = s.as_ref().and_then(|s| s.active_turn_started_at_ms);
            let current_tool = tool.filter(|(_, closed)| {
                !closed
                    && phase == "running"
                    && latest.is_some_and(|p| p.status == "work" && started.is_some_and(|start| p.at >= start))
            });
            let mut state = json!({
                "backend":agent.backend, "phase":phase,
                "queued":s.as_ref().map_or(0,|s|s.queued_background_count+s.queued_foreground_count),
                "active_task":s.as_ref().and_then(|s|s.active_task_id.as_ref()),
                "started_at":started,
                "current_tool":current_tool.map(|(kind,_)|kind),
                "last_tool":tool.map(|(kind,_)|kind),
                "last_progress_at":latest.map(|p|p.at), "activity":latest.map(|p|&p.kind),
                "check_since":checking.map(|c| c.since),"retry_at":quota,
                "checks":checks.iter().map(|c|json!({"state":c.state(),"task_id":c.task_id,"resource":c.resource,"since":c.since,"activity":c.running.then_some(c.activity)})).collect::<Vec<_>>(),
                "assigned":owned.iter().map(|a|&a.id).collect::<Vec<_>>(),
                "dependencies":owned.iter().flat_map(|a|a.blocked_by.iter()).filter(|id|!done.contains(*id)).collect::<Vec<_>>(),
                "locks":locks.iter().filter(|l|l.holder_slot_id==slot).map(|l|&l.resource).collect::<Vec<_>>()
            });
            state
                .as_object_mut()
                .unwrap()
                .retain(|_, v| !v.is_null() && !v.as_array().is_some_and(Vec::is_empty));
            result.insert(agent.slot_id, state);
        }
        Ok(result)
    }

    pub(crate) fn acknowledge_activity(&self, batch: &str, conversation: &str) {
        let revision = self.turn_port.prompt_context_revision(conversation);
        self.orchestration
            .activity
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .acknowledge(batch, conversation, revision);
    }

    pub(crate) fn revalidate_activity(&self, batch: &str, conversation: &str, prompt: &mut String) {
        let revision = self.turn_port.prompt_context_revision(conversation);
        self.orchestration
            .activity
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .revalidate(batch, revision, prompt);
    }

    pub(super) async fn lead_briefing(&self, agent: &TeamAgent, batch: &str, tasks: &[TeamTask], cold: bool) -> String {
        let delta = match self.try_live_state(tasks).await {
            Ok(mut workers) => {
                workers.remove(&agent.slot_id);
                let enabled = self.efficiency_settings().wake_diff_enabled;
                static FIELD_EDITS: std::sync::LazyLock<bool> =
                    std::sync::LazyLock::new(|| std::env::var("AIONUI_TEAM_ACTIVITY_DELTAS").as_deref() == Ok("1"));
                let format = if enabled && agent.backend == "codex" {
                    let revision = self.turn_port.prompt_context_revision(&agent.conversation_id);
                    if *FIELD_EDITS {
                        activity::Format::Fields(revision)
                    } else {
                        revision.map_or(activity::Format::Workers, activity::Format::Codex)
                    }
                } else {
                    activity::Format::Workers
                };
                self.orchestration
                    .activity
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .prepare(agent, batch, cold || !enabled, format, workers)
            }
            Err(_) => {
                // A read failure must never imply that every worker disappeared.
                self.orchestration
                    .activity
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .clear(&agent.slot_id);
                String::from("\nWorker activity unavailable.")
            }
        };
        let dispatch = if self.efficiency_settings().auto_dispatch && !self.efficiency_settings().paused {
            "Auto-dispatch enabled. Leave independent work unowned unless directed."
        } else {
            "Auto-dispatch off or paused."
        };
        format!(
            "\n\n{dispatch} Prioritize human requests. Worker reports, checks and stall alerts arrive automatically. Do not poll or sleep. End this turn when waiting.{delta}"
        )
    }

    // Reconstruct from the team's persisted records rather than replaying
    // an old state.md or re-enqueuing already acknowledged messages.
    pub(super) async fn resume_summary(&self, tasks: &[TeamTask]) -> Option<String> {
        if tasks.is_empty() {
            return None;
        }
        let mut recent = tasks
            .iter()
            .filter(|t| t.status == TaskStatus::Completed)
            .collect::<Vec<_>>();
        recent.sort_by_key(|t| std::cmp::Reverse(t.updated_at));
        let mut out =
            String::from("Resumed team. Historical context only. Check current ownership before resuming work.\n");
        for t in recent.iter().take(5) {
            out.push_str(&format!(
                "Completed {} {} ({})\n",
                t.id,
                t.subject.chars().take(110).collect::<String>(),
                t.result_path.as_deref().unwrap_or("no result path")
            ));
        }
        let lead = self.scheduler.find_lead_slot_id().await?;
        let rows = self
            .repo
            .list_messages_by_team(self.team_id(), 60)
            .await
            .unwrap_or_default();
        for row in rows
            .iter()
            .filter(|m| m.read && m.from_agent_id == lead && m.msg_type == "message")
            .take(4)
        {
            out.push_str(&format!(
                "Past delegation to {}: {}\n",
                row.to_agent_id,
                row.content.chars().take(200).collect::<String>()
            ));
        }
        Some(out)
    }

    pub(crate) async fn flush_progress(&self) {
        if self.efficiency_settings().paused {
            return;
        }
        let Some(lead) = self.scheduler.find_lead_slot_id().await else {
            return;
        };
        let updates = std::mem::take(&mut *self.orchestration.notices.lock().unwrap_or_else(|p| p.into_inner()));
        if updates.is_empty() {
            return;
        }
        let text = updates.values().cloned().collect::<Vec<_>>().join("\n");
        if let Err(error) = self
            .enqueue_worker_notice(&lead, &text, "Worker updates", WorkSource::TeamProgress)
            .await
        {
            warn!(team_id=%self.team.id,%error,"worker updates deferred");
            for (k, v) in updates {
                self.orchestration.note(k, v);
            }
        }
    }
}
