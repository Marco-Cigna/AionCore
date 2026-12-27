use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use aionui_api_types::{TeamChildTurnPayload, TeamRunStatus};
use aionui_common::now_ms;

use crate::events::{TEAM_CHILD_TURN_CANCELLED_EVENT, TEAM_CHILD_TURN_COMPLETED_EVENT, TEAM_CHILD_TURN_STARTED_EVENT};
use crate::mailbox::Mailbox;
use crate::ports::{
    AgentTurnExecutionError, AgentTurnExecutionPort, AgentTurnRequest, AgentTurnSource, AgentTurnStarted,
    AgentTurnStartedCallback,
};
use crate::scheduler::TeammateManager;
use crate::session::{PrepareBatchResult, TeamSession, WakeInput};
use crate::team_run::target_role_for;
use crate::types::TeammateStatus;
use crate::work_coordinator::{BatchFailureResult, CommitResult, StartCommitResult, WorkBatch};
use crate::work_source::WorkSource;

pub struct EventLoopRegistry {
    notifiers: DashMap<String, Arc<Notify>>,
    handles: DashMap<String, JoinHandle<()>>,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
    shutdown_rx: tokio::sync::watch::Receiver<bool>,
    lifecycle: Mutex<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventLoopRegistrationError {
    Duplicate,
    Stopped,
}

impl Default for EventLoopRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl EventLoopRegistry {
    pub fn new() -> Self {
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        Self {
            notifiers: DashMap::new(),
            handles: DashMap::new(),
            shutdown_tx,
            shutdown_rx,
            lifecycle: Mutex::new(false),
        }
    }

    pub fn has(&self, slot_id: &str) -> bool {
        self.notifiers.contains_key(slot_id)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.notifiers.len()
    }

    pub fn notify(&self, slot_id: &str) {
        if let Some(notify) = self.notifiers.get(slot_id) {
            notify.notify_one();
        }
    }

    pub fn spawn(&self, slot_id: &str, ctx: AgentLoopContext) -> Result<(), EventLoopRegistrationError> {
        let stopped = self.lock_lifecycle();
        if *stopped {
            return Err(EventLoopRegistrationError::Stopped);
        }
        let notify = Arc::new(Notify::new());
        match self.notifiers.entry(slot_id.to_owned()) {
            Entry::Occupied(_) => {
                debug!(
                    team_id = %ctx.team_id,
                    slot_id,
                    "agent event loop registration ignored because slot is already registered"
                );
                return Err(EventLoopRegistrationError::Duplicate);
            }
            Entry::Vacant(entry) => {
                entry.insert(notify.clone());
            }
        }
        let handle = tokio::spawn(run_event_loop(notify, self.shutdown_rx.clone(), ctx));
        self.handles.insert(slot_id.to_owned(), handle);
        Ok(())
    }

    pub fn remove(&self, slot_id: &str) {
        let _lifecycle = self.lock_lifecycle();
        self.notifiers.remove(slot_id);
        if let Some((_, handle)) = self.handles.remove(slot_id) {
            handle.abort();
        }
    }

    pub fn shutdown(&self) {
        let mut stopped = self.lock_lifecycle();
        if *stopped {
            return;
        }
        *stopped = true;
        let _ = self.shutdown_tx.send(true);
        for entry in self.handles.iter() {
            entry.value().abort();
        }
        self.handles.clear();
        self.notifiers.clear();
    }

    fn lock_lifecycle(&self) -> MutexGuard<'_, bool> {
        self.lifecycle.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

pub struct AgentLoopContext {
    pub team_id: String,
    pub slot_id: String,
    pub user_id: String,
    pub session: Arc<TeamSession>,
    pub scheduler: Arc<TeammateManager>,
    pub mailbox: Arc<Mailbox>,
    pub turn_port: Arc<dyn AgentTurnExecutionPort>,
    pub registry: Arc<EventLoopRegistry>,
}

fn is_retryable_start_skip(error: &AgentTurnExecutionError) -> bool {
    matches!(error, AgentTurnExecutionError::Skipped { reason } if reason.contains("already running"))
}

async fn run_event_loop(
    notify: Arc<Notify>,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
    ctx: AgentLoopContext,
) {
    info!(
        team_id = %ctx.team_id,
        slot_id = %ctx.slot_id,
        "agent event loop started"
    );
    loop {
        tokio::select! {
            biased;
            _ = shutdown_rx.wait_for(|stopped| *stopped) => return,
            _ = notify.notified() => {}
        }

        loop {
            if *shutdown_rx.borrow() {
                return;
            }
            if let Some(until) = ctx
                .session
                .work_coordinator()
                .slot_snapshot(&ctx.slot_id)
                .and_then(|s| s.quota_retry_at_ms)
            {
                let wait = Duration::from_millis(until.saturating_sub(now_ms()).max(0) as u64);
                tokio::select! {
                    _ = shutdown_rx.wait_for(|stopped| *stopped) => return,
                    _ = notify.notified() => continue,
                    _ = tokio::time::sleep(wait) => {}
                }
                ctx.session.work_coordinator().clear_expired_quota(&ctx.slot_id);
                if let Some(service) = ctx.session.service_upgrade() {
                    let _ = service.try_auto_dispatch_team(&ctx.team_id).await;
                }
            }
            // Phase 1.3: coalesce Background-priority wakes briefly so multiple
            // background mails land in one turn. Higher-priority work breaks out
            // of the window immediately.
            if let Some(window) = ctx.session.background_batch_window(&ctx.slot_id) {
                let deadline = tokio::time::Instant::now() + window;
                loop {
                    tokio::select! {
                        biased;
                        _ = shutdown_rx.wait_for(|stopped| *stopped) => return,
                        _ = tokio::time::sleep_until(deadline) => break,
                        _ = notify.notified() => {
                            if ctx.session.background_batch_window(&ctx.slot_id).is_none() {
                                break;
                            }
                        }
                    }
                }
            }
            match ctx.session.prepare_next_batch(&ctx.slot_id).await {
                Ok(PrepareBatchResult::Execute { batch, input }) => {
                    if execute_and_finalize(&ctx, *batch, input, &mut shutdown_rx).await == ExecuteResult::WaitForSignal
                    {
                        break;
                    }
                }
                Ok(PrepareBatchResult::SettleSignals { intent_ids }) => {
                    ctx.session.handle_signal_intents(&ctx.slot_id, &intent_ids).await;
                }
                Ok(
                    PrepareBatchResult::WaitingForCompletion
                    | PrepareBatchResult::Blocked
                    | PrepareBatchResult::Quiescent,
                ) => break,
                Err(error) => {
                    warn!(
                        team_id = %ctx.team_id,
                        slot_id = %ctx.slot_id,
                        error = %error,
                        "event loop reconcile failed"
                    );
                    break;
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExecuteResult {
    ContinueDraining,
    WaitForSignal,
}

async fn execute_and_finalize(
    ctx: &AgentLoopContext,
    batch: WorkBatch,
    input: WakeInput,
    shutdown_rx: &mut tokio::sync::watch::Receiver<bool>,
) -> ExecuteResult {
    ctx.session.clear_slot_idle(&ctx.slot_id);
    ctx.session.mirror_unread_to_conversation(&input).await;
    let _ = ctx.scheduler.set_status(&ctx.slot_id, TeammateStatus::Working).await;

    let agent_role = input.agent_role;
    let agent_backend = input.agent_backend.clone();
    let agent_model = input.agent_model.clone();
    let active_task_id = input.active_task_id.clone();
    let started_task_id = active_task_id.clone();
    let is_lead = agent_role == crate::types::TeammateRole::Lead;
    if is_lead && let Some(label) = batch.primary_work_source.lead_activity_label() {
        ctx.session
            .project_team_system_message(
                &ctx.slot_id,
                &input.conversation_id,
                &format!("wake:{}", batch.batch_id),
                label,
            )
            .await;
    }

    // Phase 2.1: task-scoped sessions — when a non-Lead worker switches to a
    // different task_id (or backend/model), reset its backend context anchor
    // before running the new task turn so old task history is not replayed.
    if agent_role != crate::types::TeammateRole::Lead
        && let Some(ref tid) = active_task_id
        && ctx.session.efficiency_settings().task_scoped_sessions
        && ctx.session.check_and_update_task_session_fingerprint(
            &ctx.slot_id,
            tid,
            &agent_backend,
            agent_model.as_deref().unwrap_or(""),
        )
        && let Some(service) = ctx.session.service_upgrade()
        && let Err(error) = service
            .reset_worker_context_for_new_task(&ctx.user_id, &ctx.team_id, &ctx.slot_id)
            .await
    {
        warn!(
            team_id = %ctx.team_id,
            slot_id = %ctx.slot_id,
            task_id = %tid,
            %error,
            "task-scoped context reset failed (continuing with existing session)"
        );
    }

    let started_at = now_ms();

    let files = input
        .unread
        .iter()
        .filter_map(|message| message.files.as_ref())
        .flatten()
        .cloned()
        .collect();
    let unread_message_ids = input
        .unread
        .iter()
        .map(|message| message.id.clone())
        .collect::<Vec<_>>();
    let started_seen = Arc::new(AtomicBool::new(false));
    let coordinator = ctx.session.work_coordinator().clone();
    let cancellation_port = ctx.session.cancellation_port().clone();
    let user_id = ctx.user_id.clone();
    let conversation_id = input.conversation_id.clone();
    let callback_batch = batch.clone();
    let callback_started = started_seen.clone();
    let receipt = input
        .unread
        .iter()
        .find(|m| {
            m.from_agent_id == "system" && m.summary.as_deref().is_some_and(|s| s.starts_with("task-assignment/"))
        })
        .map(|m| m.id.clone());
    let lead_ids = if is_lead {
        unread_message_ids.clone()
    } else {
        Vec::new()
    };
    let receipt_session = ctx.session.clone();
    let callback_emitter = ctx.session.team_event_emitter();
    let on_started: AgentTurnStartedCallback = Arc::new(move |started: AgentTurnStarted| {
        let coordinator = coordinator.clone();
        let cancellation_port = cancellation_port.clone();
        let user_id = user_id.clone();
        let conversation_id = conversation_id.clone();
        let batch = callback_batch.clone();
        let callback_started = callback_started.clone();
        let emitter = callback_emitter.clone();
        let started_task_id = started_task_id.clone();
        let receipt = receipt.clone();
        let receipt_session = receipt_session.clone();
        let lead_ids = lead_ids.clone();
        Box::pin(async move {
            callback_started.store(true, Ordering::SeqCst);
            match coordinator.mark_started(&batch, &started.turn_id, started_task_id.as_deref()) {
                StartCommitResult::Accepted => {
                    if !lead_ids.is_empty() {
                        receipt_session.record_lead_start(started.turn_id.clone(), lead_ids, now_ms());
                    }
                    if let Some(receipt) = receipt
                        && let Err(error) = receipt_session.record_assignment_start(&receipt).await
                    {
                        warn!(%error,"could not persist assignment start");
                    }
                    if let Some(team_run_id) = started.team_run_id {
                        emitter.broadcast_child_turn(
                            TEAM_CHILD_TURN_STARTED_EVENT,
                            TeamChildTurnPayload {
                                team_id: emitter.team_id().to_owned(),
                                team_run_id,
                                slot_id: started.slot_id,
                                role: started.role,
                                conversation_id: started.conversation_id,
                                turn_id: started.turn_id,
                                status: TeamRunStatus::Running,
                                reason: None,
                                replacement_message_id: None,
                            },
                        );
                    }
                }
                StartCommitResult::CancelImmediately => {
                    let interrupt = coordinator.take_interrupt_metadata(&batch.batch_id);
                    if let Err(error) = cancellation_port
                        .cancel_agent_turn(&user_id, &conversation_id, &started.turn_id)
                        .await
                    {
                        warn!(
                            slot_id = %batch.slot_id,
                            batch_id = %batch.batch_id,
                            turn_id = %started.turn_id,
                            error = %error,
                            "late-start team batch cancellation failed"
                        );
                    }
                    coordinator.cancel_batch(&batch, "late_start_cancelled");
                    if let Some(team_run_id) = started.team_run_id {
                        emitter.broadcast_child_turn(
                            TEAM_CHILD_TURN_CANCELLED_EVENT,
                            TeamChildTurnPayload {
                                team_id: emitter.team_id().to_owned(),
                                team_run_id,
                                slot_id: started.slot_id,
                                role: started.role,
                                conversation_id: started.conversation_id,
                                turn_id: started.turn_id,
                                status: TeamRunStatus::Cancelled,
                                reason: interrupt.as_ref().and_then(|metadata| metadata.reason.clone()),
                                replacement_message_id: interrupt.map(|metadata| metadata.replacement_message_id),
                            },
                        );
                    }
                }
                StartCommitResult::StaleOwner => {}
            }
        })
    });
    let mut content = input.first_message;
    if is_lead && !batch.is_command && agent_backend == "codex" {
        ctx.session
            .revalidate_activity(&batch.batch_id, &input.conversation_id, &mut content);
    }
    let request = AgentTurnRequest {
        team_run_id: batch.team_run_ids.first().cloned(),
        team_id: ctx.team_id.clone(),
        slot_id: ctx.slot_id.clone(),
        role: target_role_for(input.agent_role),
        conversation_id: input.conversation_id.clone(),
        user_id: ctx.user_id.clone(),
        content,
        files,
        source: AgentTurnSource::Mailbox {
            unread_count: unread_message_ids.len(),
            unread_message_ids,
        },
        on_started: Some(on_started),
    };

    let outcome = match ctx.turn_port.run_agent_turn(request).await {
        Ok(outcome) => outcome,
        Err(error) if !started_seen.load(Ordering::SeqCst) && is_retryable_start_skip(&error) => {
            ctx.session.work_coordinator().retry_start(&batch, "already_running");
            let _ = ctx.scheduler.set_status(&ctx.slot_id, TeammateStatus::Idle).await;
            return ExecuteResult::WaitForSignal;
        }
        Err(error) => {
            if ctx.session.work_coordinator().is_batch_cancelled(&batch) {
                // The turn never reached `mark_started`, so neither the interrupting
                // caller (it had no turn_id) nor the late-start callback claimed this
                // batch's interrupt metadata. Drain it here or it stays in the
                // coordinator for the rest of the session. There is no turn_id to
                // hang a child-turn event on, so the reason is logged instead.
                if let Some(metadata) = ctx.session.work_coordinator().take_interrupt_metadata(&batch.batch_id) {
                    info!(
                        team_id = %ctx.team_id,
                        slot_id = %ctx.slot_id,
                        batch_id = %batch.batch_id,
                        replacement_message_id = %metadata.replacement_message_id,
                        has_reason = metadata.reason.is_some(),
                        "interrupted team batch never started; interrupt metadata drained without a child-turn event"
                    );
                }
                let _ = ctx.scheduler.set_status(&ctx.slot_id, TeammateStatus::Idle).await;
                finalize_scheduler_turn(ctx).await;
                return ExecuteResult::ContinueDraining;
            }
            warn!(
                team_id = %ctx.team_id,
                slot_id = %ctx.slot_id,
                batch_id = %batch.batch_id,
                error = %error,
                "agent turn start failed"
            );
            let error_summary = error.to_string();
            if is_lead {
                ctx.session
                    .project_team_system_message(
                        &ctx.slot_id,
                        &input.conversation_id,
                        &format!("failure:{}", batch.batch_id),
                        "The Lead could not start this turn.",
                    )
                    .await;
            }
            ctx.session.clear_wake_board_snapshot(&ctx.slot_id);
            ctx.session
                .record_turn_usage(
                    &ctx.slot_id,
                    &input.conversation_id,
                    &batch.batch_id,
                    active_task_id,
                    batch.primary_work_source,
                    &agent_backend,
                    agent_model,
                    "failed",
                    None,
                    started_at,
                    now_ms(),
                )
                .await;
            let unstarted_receipts = if started_seen.load(Ordering::SeqCst) {
                &[][..]
            } else {
                &input.unread
            };
            if handle_quota(ctx, &batch, Some(&error_summary), unstarted_receipts).await {
                return ExecuteResult::ContinueDraining;
            }
            let failure = ctx.session.work_coordinator().fail_batch(&batch, "turn_start_failed");
            let _ = ctx.scheduler.set_status(&ctx.slot_id, TeammateStatus::Error).await;
            finalize_failed_delivery(ctx, &batch, &failure, Some(&error_summary), shutdown_rx).await;
            return ExecuteResult::ContinueDraining;
        }
    };

    let finished_at = now_ms();
    let is_cancelled = ctx.session.work_coordinator().is_batch_cancelled(&batch);
    let usage_status = if is_cancelled {
        "cancelled"
    } else if outcome.status.is_success() {
        "completed"
    } else {
        "failed"
    };
    ctx.session
        .record_turn_usage(
            &ctx.slot_id,
            &outcome.conversation_id,
            &outcome.turn_id,
            active_task_id,
            batch.primary_work_source,
            &agent_backend,
            agent_model,
            usage_status,
            outcome.usage.as_ref(),
            started_at,
            finished_at,
        )
        .await;

    if is_lead && usage_status != "completed" {
        let outcome_label = if is_cancelled {
            "The Lead turn was interrupted."
        } else {
            "The Lead turn failed."
        };
        ctx.session
            .project_team_system_message(
                &ctx.slot_id,
                &outcome.conversation_id,
                &format!("outcome:{}", batch.batch_id),
                outcome_label,
            )
            .await;
    }

    let mut should_finalize_idle = true;
    let (terminal_status, terminal_team_run_ids) = if is_cancelled {
        let _ = ctx.scheduler.set_status(&ctx.slot_id, TeammateStatus::Idle).await;
        (None, batch.team_run_ids.clone())
    } else if outcome.status.is_success() {
        let completion = ctx.session.work_coordinator().complete_batch_with_ack(&batch);
        if completion.commit_result == CommitResult::Committed {
            if !batch.is_command {
                ctx.session
                    .acknowledge_board(&ctx.slot_id, &batch.batch_id, &outcome.conversation_id);
                if is_lead {
                    ctx.session
                        .acknowledge_activity(&batch.batch_id, &outcome.conversation_id);
                }
            }
            mark_message_ids_read(ctx, &batch, &completion.ack_message_ids).await;
        }
        (
            (completion.commit_result == CommitResult::Committed).then_some(TeamRunStatus::Completed),
            completion.team_run_ids,
        )
    } else {
        should_finalize_idle = false;
        ctx.session.clear_wake_board_snapshot(&ctx.slot_id);
        // A started turn may already have edited files or invoked an external tool.
        // Keep its owner until the Lead can check the result and hand it off.
        if handle_quota(ctx, &batch, outcome.error_message.as_deref(), &[]).await {
            for id in &batch.team_run_ids {
                ctx.session.team_event_emitter().broadcast_child_turn(
                    TEAM_CHILD_TURN_COMPLETED_EVENT,
                    TeamChildTurnPayload {
                        team_id: ctx.team_id.clone(),
                        team_run_id: id.clone(),
                        slot_id: ctx.slot_id.clone(),
                        role: target_role_for(input.agent_role),
                        conversation_id: outcome.conversation_id.clone(),
                        turn_id: outcome.turn_id.clone(),
                        status: TeamRunStatus::Failed,
                        reason: Some("model_quota".into()),
                        replacement_message_id: None,
                    },
                );
            }
            return ExecuteResult::ContinueDraining;
        }
        let failure = ctx.session.work_coordinator().fail_batch(&batch, "turn_failed");
        let _ = ctx.scheduler.set_status(&ctx.slot_id, TeammateStatus::Error).await;
        finalize_failed_delivery(ctx, &batch, &failure, outcome.error_message.as_deref(), shutdown_rx).await;
        (
            (failure.commit_result == CommitResult::Committed).then_some(TeamRunStatus::Failed),
            batch.team_run_ids.clone(),
        )
    };
    if let Some(status) = terminal_status {
        let emitter = ctx.session.team_event_emitter();
        for team_run_id in &terminal_team_run_ids {
            emitter.broadcast_child_turn(
                TEAM_CHILD_TURN_COMPLETED_EVENT,
                TeamChildTurnPayload {
                    team_id: ctx.team_id.clone(),
                    team_run_id: team_run_id.clone(),
                    slot_id: ctx.slot_id.clone(),
                    role: target_role_for(input.agent_role),
                    conversation_id: outcome.conversation_id.clone(),
                    turn_id: outcome.turn_id.clone(),
                    status: status.clone(),
                    reason: None,
                    replacement_message_id: None,
                },
            );
        }
    }

    if should_finalize_idle {
        finalize_scheduler_turn(ctx).await;
        ctx.session.record_slot_idle_now(&ctx.slot_id);

        if let Some(service) = ctx.session.service_upgrade() {
            // Phase 2.2: automatic context-budget handoff rotation when context_size
            // crosses the configured threshold (`min(percent * window, max_tokens)`).
            // Workers only: the Lead's context is the user's conversation.
            let eff = ctx.session.efficiency_settings();
            if outcome.status.is_success()
                && !is_cancelled
                && agent_role != crate::types::TeammateRole::Lead
                && eff.auto_rotate_on_budget
                && let Some(context_size) = outcome.usage.as_ref().and_then(|u| u.context_size)
            {
                let threshold = eff.context_rotation_threshold(outcome.usage.as_ref().and_then(|u| u.context_window));
                if let Some(threshold) = threshold
                    && threshold > 0
                    && context_size >= threshold
                    && ctx.session.try_claim_auto_handoff(&ctx.slot_id)
                {
                    let svc = Arc::clone(&service);
                    let team_id = ctx.team_id.clone();
                    let slot_id = ctx.slot_id.clone();
                    let session = Arc::clone(&ctx.session);
                    tokio::spawn(async move {
                        if let Err(error) = svc.trigger_auto_handoff(&team_id, &slot_id, "context_budget").await {
                            warn!(team_id = %team_id, slot_id = %slot_id, %error, "automatic context-budget handoff failed");
                        }
                        session.release_auto_handoff(&slot_id);
                    });
                }
            }

            // Phase 3.1: auto-dispatch newly ready tasks once a slot becomes idle.
            if outcome.status.is_success() && !is_cancelled {
                let _ = service.try_auto_dispatch_team(&ctx.team_id).await;
            }

            // Phase 4.3: put workers that have been idle past `worker_idle_timeout_secs` to sleep.
            if eff.worker_idle_timeout_secs > 0 {
                let stale_slots = ctx.session.idle_slots_exceeding(eff.worker_idle_timeout_secs);
                for stale_slot in stale_slots {
                    if stale_slot == ctx.slot_id {
                        continue;
                    }
                    let _ = service.sleep_agent(&ctx.user_id, &ctx.team_id, &stale_slot).await;
                }
            }
        }
    }
    ExecuteResult::ContinueDraining
}

async fn handle_quota(
    ctx: &AgentLoopContext,
    batch: &WorkBatch,
    error: Option<&str>,
    unread: &[crate::types::MailboxMessage],
) -> bool {
    let Some(until) = error.and_then(|e| crate::crash_detection::quota_retry_at(e, now_ms())) else {
        return false;
    };
    if ctx
        .session
        .work_coordinator()
        .defer_quota_batch(batch, until)
        .commit_result
        != CommitResult::Committed
    {
        return true;
    }
    if let Err(error) = ctx.session.persist_quota(&ctx.slot_id, until).await {
        warn!(team_id=%ctx.team_id, slot_id=%ctx.slot_id, %error,"could not persist quota cooldown");
    }
    let _ = ctx.scheduler.set_status(&ctx.slot_id, TeammateStatus::Idle).await;
    let mut returned = 0;
    for message in unread {
        match ctx.session.return_quota_assignment(&ctx.slot_id, message).await {
            Ok(true) => returned += 1,
            Err(error) => {
                warn!(team_id=%ctx.team_id, slot_id=%ctx.slot_id, %error, "could not requeue quota-limited assignment")
            }
            Ok(false) => {}
        }
    }
    warn!(team_id=%ctx.team_id, slot_id=%ctx.slot_id, retry_at_ms=until, returned, "worker capacity limited");
    if ctx
        .session
        .work_coordinator()
        .mark_delivery_failure_notified(&ctx.slot_id)
        && let Some(lead) = ctx.scheduler.find_lead_slot_id().await
        && lead != ctx.slot_id
    {
        let content = format!(
            "Worker {} is waiting for model capacity. Next retry (Unix ms): {until}. {returned} scheduler assignment(s) returned to the board. Other messages remain queued. For started work, inspect the worker's changes and last saved result, then hand off unfinished tasks to an available worker.",
            ctx.slot_id
        );
        if let Err(error) = ctx
            .session
            .enqueue_worker_notice(
                &lead,
                &content,
                "Worker waiting for model capacity",
                WorkSource::DeliveryFailureNotification,
            )
            .await
        {
            warn!(team_id=%ctx.team_id, %error, "could not notify Lead of quota restriction");
        }
    }
    if let Some(service) = ctx.session.service_upgrade() {
        let _ = service.try_auto_dispatch_team(&ctx.team_id).await;
    }
    true
}

async fn finalize_scheduler_turn(ctx: &AgentLoopContext) {
    let any_teammate_queued = ctx.session.has_queued_or_active_teammate_work().await;
    match ctx
        .scheduler
        .finalize_turn_with_queue_state(&ctx.slot_id, any_teammate_queued)
        .await
    {
        Ok(Some(wake_target)) if wake_target != ctx.slot_id => {
            if let Err(error) = ctx
                .session
                .enqueue_leader_settle_signal(&wake_target, WorkSource::IdleNotification)
                .await
            {
                warn!(
                    team_id = %ctx.team_id,
                    slot_id = %ctx.slot_id,
                    wake_target,
                    error = %error,
                    "leader settle signal enqueue failed"
                );
            }
        }
        Ok(_) => {}
        Err(error) => warn!(
            team_id = %ctx.team_id,
            slot_id = %ctx.slot_id,
            error = %error,
            "scheduler turn finalization failed"
        ),
    }
}

async fn finalize_failed_delivery(
    ctx: &AgentLoopContext,
    batch: &WorkBatch,
    failure: &BatchFailureResult,
    error_summary: Option<&str>,
    shutdown_rx: &mut tokio::sync::watch::Receiver<bool>,
) {
    if failure.exhausted_message_ids.is_empty() {
        // Phase 1.4: quiet delivery retry with exponential backoff — do not wake
        // or notify the Lead before the final retry fails.
        let base_ms = ctx.session.efficiency_settings().delivery_retry_backoff_ms;
        if base_ms > 0 {
            let shift = failure.retry_attempt.saturating_sub(1).min(4);
            let delay_ms = base_ms.saturating_mul(1u64 << shift).min(30_000);
            debug!(
                team_id = %ctx.team_id,
                slot_id = %ctx.slot_id,
                batch_id = %batch.batch_id,
                attempt = failure.retry_attempt,
                delay_ms,
                "backing off before quiet team delivery retry"
            );
            tokio::select! {
                biased;
                _ = shutdown_rx.wait_for(|stopped| *stopped) => {}
                _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => {}
            }
        }
        return;
    }
    warn!(
        team_id = %ctx.team_id,
        slot_id = %ctx.slot_id,
        batch_id = %batch.batch_id,
        exhausted_message_count = failure.exhausted_message_ids.len(),
        "team batch delivery retry limit reached; messages abandoned and slot paused"
    );
    mark_message_ids_read(ctx, batch, &failure.exhausted_message_ids).await;
    // Phase 1.4: notify the Lead at most once per teammate failure streak until
    // the teammate succeeds on a turn (or its runtime is restarted/reset).
    if !ctx
        .session
        .work_coordinator()
        .mark_delivery_failure_notified(&ctx.slot_id)
    {
        debug!(
            team_id = %ctx.team_id,
            slot_id = %ctx.slot_id,
            batch_id = %batch.batch_id,
            "suppressing duplicate delivery exhaustion notice to lead"
        );
        return;
    }
    if let Err(error) = ctx
        .session
        .notify_leader_delivery_exhausted(&ctx.slot_id, failure.exhausted_message_ids.len(), error_summary)
        .await
    {
        warn!(
            team_id = %ctx.team_id,
            slot_id = %ctx.slot_id,
            batch_id = %batch.batch_id,
            error = %error,
            "team delivery exhaustion notice to lead failed"
        );
    }
}

async fn mark_message_ids_read(ctx: &AgentLoopContext, batch: &WorkBatch, message_ids: &[String]) {
    if message_ids.is_empty() {
        return;
    }
    match ctx.mailbox.mark_read_batch(&ctx.team_id, message_ids).await {
        Ok(()) => debug!(
            team_id = %ctx.team_id,
            slot_id = %ctx.slot_id,
            batch_id = %batch.batch_id,
            ack_count = message_ids.len(),
            "team batch mailbox messages marked read"
        ),
        Err(error) => warn!(
            team_id = %ctx.team_id,
            slot_id = %ctx.slot_id,
            batch_id = %batch.batch_id,
            error = %error,
            "team batch mailbox terminal mark-read failed"
        ),
    }
}

#[cfg(test)]
mod registry_lifecycle_tests {
    use std::sync::{Arc, mpsc};
    use std::time::Duration;

    use super::EventLoopRegistry;

    #[test]
    fn remove_waits_for_in_progress_registration_lifecycle() {
        let registry = Arc::new(EventLoopRegistry::new());
        let lifecycle = registry.lock_lifecycle();
        let (calling_tx, calling_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let worker = Arc::clone(&registry);
        let thread = std::thread::spawn(move || {
            calling_tx.send(()).unwrap();
            worker.remove("worker-1");
            done_tx.send(()).unwrap();
        });
        calling_rx.recv().unwrap();
        assert!(done_rx.recv_timeout(Duration::from_millis(50)).is_err());
        drop(lifecycle);
        done_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        thread.join().unwrap();
    }
}
