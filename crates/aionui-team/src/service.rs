mod describe_support;
mod response_builder;
pub(crate) mod spawn_support;
#[cfg(windows)]
mod update_guard;

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock, Weak};

use aionui_ai_agent::{ActiveLeaseRegistry, AgentError, AgentInstance, IWorkerTaskManager, IdleCleanupCoordinator};
use aionui_api_types::ChatFileRef;
use aionui_api_types::{
    AddAgentRequest, AssistantMcpBindingChanged, CreateTeamRequest, GetConfigOptionsResponse,
    InterruptTeamAgentRequest, SetConfigOptionRequest, SetConfigOptionResponse, TeamActivityCursor,
    TeamActivityPageResponse, TeamAgentResponse, TeamAgentRuntimeStatus, TeamContextResetAvailability,
    TeamContextResetResponse, TeamContextResetRuntimeStatus, TeamContextResetStatus, TeamInterruptAgentResponse,
    TeamMailboxMessageResponse, TeamResponse, TeamRunAckResponse, TeamRunStateResponse, TeamSessionBinding,
    TeamSessionPhase, TeamSessionStatus, TeamSessionStatusPayload, TeamTaskResponse, TeamToolCall,
    TeamToolContextResponse, TeamToolErrorCode, TeamToolErrorPayload, TeamToolTransport, WebSocketMessage,
};
use aionui_common::{AgentKillReason, ConversationStatus, TimestampMs, generate_id, now_ms};
use aionui_db::models::TeamRow;
use aionui_db::{
    ActivityCursor, IAgentMetadataRepository, IAssistantDefinitionRepository, IAssistantOverlayRepository,
    IProviderRepository, ITeamRepository, IUserOrderStore, OrderItemRef, OrderItemType, PageDirection,
    UpdateTeamParams,
};
use aionui_project::{ProjectService, canonical};
use aionui_realtime::EventBroadcaster;
use dashmap::DashMap;
use tracing::{debug, info, warn};

use crate::activity_mapping::{
    mailbox_row_to_response, message_row_to_activity_item, sort_activity_items, task_row_to_activity_item,
    task_to_response,
};
use crate::error::TeamError;
use crate::event_loop::{AgentLoopContext, EventLoopRegistrationError};
use crate::events::{
    TEAM_CREATED_EVENT, TEAM_REMOVED_EVENT, TEAM_RENAMED_EVENT, TEAM_SESSION_STATUS_CHANGED_EVENT, TeamEventEmitter,
};
use crate::member_runtime::{
    AttachLease, AttachOutcome, AttachWaiter, BeginRemove, MemberRuntimeFailure, MemberRuntimeSnapshot, ReserveAttach,
};
use crate::message_projection::{TeamMessageProjection, TeamProjectionMessageStore, TeamProjectionRequest};
use crate::ports::{
    AgentTurnCancellationPort, AgentTurnExecutionPort, NativeSlashCommandPort, NoopNativeSlashCommandPort,
    TeamAssistantCatalogPort, TeamToolCapabilityPort, UnknownTeamToolCapabilityPort,
};
use crate::prompt_dump::TeamPromptDumpConfig;
use crate::provisioning::{TeamAgentProvisioner, TeamConversationProvisioningPort};
use crate::runtime_tools::{
    ResolvedTeamToolContext, agent_for_conversation, error_payload, execute_with_scheduler, role_to_tool_role,
};
use crate::session::{
    AgentMessageQueueResult, TeamSession, attach_member_runtime, attach_member_runtime_after_kill,
    spawn_attach_agent_process_bg,
};
use crate::team_run::TeamRunManager;
use crate::types::{Team, TeamAgent, TeamTask, TeammateRole};
use crate::work_coordinator::{
    McpRefreshDisposition, ObserveMessagesResult, RuntimeConstraint, RuntimeRestartGate, RuntimeRestartRejection,
};
use crate::work_source::WorkSource;
use crate::workspace::validate_create_workspace_path;

/// Default number of activity items returned when the client omits `limit`.
pub const DEFAULT_ACTIVITY_LIMIT: i64 = 500;
/// Hard upper bound for the activity `limit` query parameter.
pub const MAX_ACTIVITY_LIMIT: i64 = 1000;
/// Upper bound on how many task ids one dependency-resolution request may
/// look up, to bound query size regardless of client input.
pub const MAX_TASK_ID_LOOKUP: usize = 200;
/// How long auto-dispatch waits for a starting worker before routing its
/// template model and effort.
const ROUTED_SETTINGS_START_WAIT: std::time::Duration = std::time::Duration::from_secs(15);

/// Which item kinds the unified activity feed returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivityKind {
    /// Merged messages and tasks.
    All,
    /// Messages only.
    Message,
    /// Tasks only.
    Task,
}

pub(crate) fn inherit_team_workspace(extra: &mut serde_json::Value, workspace: &str) {
    if !workspace.trim().is_empty() {
        extra["workspace"] = serde_json::Value::String(workspace.to_owned());
    }
}

/// Why a member's model selection is being persisted. Decides whether a runtime
/// that is mid-start may block the write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ModelPersistTrigger {
    /// A direct preference update from the model endpoint. Nothing has been
    /// applied yet, so a runtime that is mid-start is a legitimate reason to
    /// refuse — the caller can retry once it settles.
    ExplicitRequest,
    /// The member's runtime has already accepted the switch through the generic
    /// config-option path. Persistence must go through regardless of runtime
    /// state: refusing would leave the roster disagreeing with a live runtime.
    RuntimeConfirmed,
}

impl ModelPersistTrigger {
    fn as_str(self) -> &'static str {
        match self {
            Self::ExplicitRequest => "explicit_request",
            Self::RuntimeConfirmed => "runtime_confirmed",
        }
    }
}

struct SessionEntry {
    session: Arc<TeamSession>,
    slow_monitor_handle: tokio::task::JoinHandle<()>,
}

pub struct TeamIdleCleanupCoordinator {
    service: Arc<TeamSessionService>,
    active_leases: Arc<ActiveLeaseRegistry>,
}

impl TeamIdleCleanupCoordinator {
    pub fn new(service: Arc<TeamSessionService>, active_leases: Arc<ActiveLeaseRegistry>) -> Self {
        Self { service, active_leases }
    }
}

#[async_trait::async_trait]
impl IdleCleanupCoordinator for TeamIdleCleanupCoordinator {
    async fn cleanup_idle_conversations(
        &self,
        idle_conversation_ids: Vec<String>,
        idle_threshold_ms: TimestampMs,
    ) -> Vec<String> {
        self.service
            .cleanup_idle_team_runtime_tasks(idle_conversation_ids, &self.active_leases, idle_threshold_ms)
            .await
    }
}

struct MemberRuntimeReconcileWork {
    agent: TeamAgent,
    waiter: AttachWaiter,
    owner: Option<AttachLease>,
}

pub struct TeamSessionService {
    repo: Arc<dyn ITeamRepository>,
    agent_metadata_repo: Arc<dyn IAgentMetadataRepository>,
    assistant_catalog: Arc<dyn TeamAssistantCatalogPort>,
    assistant_definition_repo: Arc<dyn IAssistantDefinitionRepository>,
    assistant_overlay_repo: Arc<dyn IAssistantOverlayRepository>,
    provider_repo: Arc<dyn IProviderRepository>,
    conversation_port: Arc<dyn TeamConversationProvisioningPort>,
    projection_store: Arc<dyn TeamProjectionMessageStore>,
    broadcaster: Arc<dyn EventBroadcaster>,
    task_manager: Arc<dyn IWorkerTaskManager>,
    turn_port: Arc<dyn AgentTurnExecutionPort>,
    cancellation_port: Arc<dyn AgentTurnCancellationPort>,
    capability_port: Arc<dyn TeamToolCapabilityPort>,
    /// Native slash-command recognizer injected into each `TeamSession`
    /// (ELECTRON-3RN). No-op by default (see `NoopNativeSlashCommandPort`).
    slash_command_port: Arc<dyn NativeSlashCommandPort>,
    backend_binary_path: Arc<PathBuf>,
    prompt_dump: TeamPromptDumpConfig,
    sessions: Arc<DashMap<String, SessionEntry>>,
    /// Per-team mutex serializing membership mutations with session startup so
    /// callers cannot read-modify-write the `agents` JSON or rebuild a runtime
    /// session from a stale roster snapshot.
    add_agent_locks: Arc<DashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Per-team mutex serializing `ensure_session` so concurrent callers cannot
    /// race and start two sessions for the same team.
    ensure_session_locks: Arc<DashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Project-bind side branch (optional). `None` → team binding is a no-op,
    /// so team create/read behaves exactly as before.
    project_service: Arc<RwLock<Option<Arc<ProjectService>>>>,
    /// Sidebar ordering store (optional). Set → `remove_team` cascade-deletes the
    /// team's `user_order` rows (design §4.3, path 2). `None` → no-op, so team
    /// deletion behaves exactly as before.
    user_order: Arc<RwLock<Option<Arc<dyn IUserOrderStore>>>>,
    /// Back-pointer used by [`TeamSession::spawn_agent`] to reach DB-facing
    /// orchestration without threading the service through every session method.
    /// Stored as `Weak` so the session map does not create a strong cycle with
    /// the service that owns it. Set once during [`TeamSessionService::new`]
    /// via [`Arc::new_cyclic`].
    self_ref: Weak<TeamSessionService>,
}

impl TeamSessionService {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        repo: Arc<dyn ITeamRepository>,
        agent_metadata_repo: Arc<dyn IAgentMetadataRepository>,
        assistant_catalog: Arc<dyn TeamAssistantCatalogPort>,
        assistant_definition_repo: Arc<dyn IAssistantDefinitionRepository>,
        assistant_overlay_repo: Arc<dyn IAssistantOverlayRepository>,
        provider_repo: Arc<dyn IProviderRepository>,
        conversation_port: Arc<dyn TeamConversationProvisioningPort>,
        projection_store: Arc<dyn TeamProjectionMessageStore>,
        broadcaster: Arc<dyn EventBroadcaster>,
        task_manager: Arc<dyn IWorkerTaskManager>,
        turn_port: Arc<dyn AgentTurnExecutionPort>,
        cancellation_port: Arc<dyn AgentTurnCancellationPort>,
        backend_binary_path: Arc<PathBuf>,
    ) -> Arc<Self> {
        Self::new_with_prompt_dump(
            repo,
            agent_metadata_repo,
            assistant_catalog,
            assistant_definition_repo,
            assistant_overlay_repo,
            provider_repo,
            conversation_port,
            projection_store,
            broadcaster,
            task_manager,
            turn_port,
            cancellation_port,
            Arc::new(NoopNativeSlashCommandPort),
            Arc::new(UnknownTeamToolCapabilityPort),
            backend_binary_path,
            TeamPromptDumpConfig::disabled(),
        )
    }

    /// Construct with an explicit backend-capability resolver while keeping
    /// the default no-op slash catalog and disabled prompt dump.
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_capability_port(
        repo: Arc<dyn ITeamRepository>,
        agent_metadata_repo: Arc<dyn IAgentMetadataRepository>,
        assistant_catalog: Arc<dyn TeamAssistantCatalogPort>,
        assistant_definition_repo: Arc<dyn IAssistantDefinitionRepository>,
        assistant_overlay_repo: Arc<dyn IAssistantOverlayRepository>,
        provider_repo: Arc<dyn IProviderRepository>,
        conversation_port: Arc<dyn TeamConversationProvisioningPort>,
        projection_store: Arc<dyn TeamProjectionMessageStore>,
        broadcaster: Arc<dyn EventBroadcaster>,
        task_manager: Arc<dyn IWorkerTaskManager>,
        turn_port: Arc<dyn AgentTurnExecutionPort>,
        cancellation_port: Arc<dyn AgentTurnCancellationPort>,
        capability_port: Arc<dyn TeamToolCapabilityPort>,
        backend_binary_path: Arc<PathBuf>,
    ) -> Arc<Self> {
        Self::new_with_prompt_dump(
            repo,
            agent_metadata_repo,
            assistant_catalog,
            assistant_definition_repo,
            assistant_overlay_repo,
            provider_repo,
            conversation_port,
            projection_store,
            broadcaster,
            task_manager,
            turn_port,
            cancellation_port,
            Arc::new(NoopNativeSlashCommandPort),
            capability_port,
            backend_binary_path,
            TeamPromptDumpConfig::disabled(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_prompt_dump(
        repo: Arc<dyn ITeamRepository>,
        agent_metadata_repo: Arc<dyn IAgentMetadataRepository>,
        assistant_catalog: Arc<dyn TeamAssistantCatalogPort>,
        assistant_definition_repo: Arc<dyn IAssistantDefinitionRepository>,
        assistant_overlay_repo: Arc<dyn IAssistantOverlayRepository>,
        provider_repo: Arc<dyn IProviderRepository>,
        conversation_port: Arc<dyn TeamConversationProvisioningPort>,
        projection_store: Arc<dyn TeamProjectionMessageStore>,
        broadcaster: Arc<dyn EventBroadcaster>,
        task_manager: Arc<dyn IWorkerTaskManager>,
        turn_port: Arc<dyn AgentTurnExecutionPort>,
        cancellation_port: Arc<dyn AgentTurnCancellationPort>,
        slash_command_port: Arc<dyn NativeSlashCommandPort>,
        capability_port: Arc<dyn TeamToolCapabilityPort>,
        backend_binary_path: Arc<PathBuf>,
        prompt_dump: TeamPromptDumpConfig,
    ) -> Arc<Self> {
        Arc::new_cyclic(|weak| Self {
            repo,
            agent_metadata_repo,
            assistant_catalog,
            assistant_definition_repo,
            assistant_overlay_repo,
            provider_repo,
            conversation_port,
            projection_store,
            broadcaster,
            task_manager,
            turn_port,
            cancellation_port,
            slash_command_port,
            capability_port,
            backend_binary_path,
            prompt_dump,
            sessions: Arc::new(DashMap::new()),
            add_agent_locks: Arc::new(DashMap::new()),
            ensure_session_locks: Arc::new(DashMap::new()),
            project_service: Arc::new(RwLock::new(None)),
            user_order: Arc::new(RwLock::new(None)),
            self_ref: weak.clone(),
        })
    }

    pub(crate) fn provisioner(&self) -> TeamAgentProvisioner {
        TeamAgentProvisioner::new(
            self.repo.clone(),
            self.agent_metadata_repo.clone(),
            self.assistant_catalog.clone(),
            self.provider_repo.clone(),
            self.conversation_port.clone(),
            self.capability_port.clone(),
        )
    }

    /// Apply an assistant MCP binding event to matching members in active team
    /// sessions. Persisted snapshots update immediately; ready idle runtimes are
    /// rebuilt now, while active work records a deferred refresh.
    pub async fn handle_assistant_mcp_binding_changed(&self, event: AssistantMcpBindingChanged) {
        let sessions = self
            .sessions
            .iter()
            .filter(|entry| entry.session.user_id() == event.user_id)
            .map(|entry| Arc::clone(&entry.session))
            .collect::<Vec<_>>();
        for session in sessions {
            let agents = session.scheduler().list_agents().await;
            for agent in agents
                .into_iter()
                .filter(|agent| agent.assistant_id.as_deref() == Some(event.assistant_id.as_str()))
            {
                self.refresh_member_mcp_binding(&session, &event.user_id, &agent).await;
            }
        }
    }

    /// Re-resolve the MCP binding of EVERY member in EVERY active session.
    ///
    /// Recovery path for when binding-change events were missed rather than
    /// observed — the shared event bus can drop events under load, and a dropped
    /// event would otherwise leave a member running a stale MCP set until its
    /// next attach. Idempotent: members whose fingerprint already matches take
    /// the `Unchanged` branch and are left alone.
    pub async fn reconcile_all_assistant_mcp_bindings(&self) {
        let sessions = self
            .sessions
            .iter()
            .map(|entry| Arc::clone(&entry.session))
            .collect::<Vec<_>>();
        let session_count = sessions.len();
        let mut member_count = 0usize;
        for session in sessions {
            let user_id = session.user_id().to_owned();
            for agent in session.scheduler().list_agents().await {
                member_count += 1;
                self.refresh_member_mcp_binding(&session, &user_id, &agent).await;
            }
        }
        info!(
            session_count,
            member_count, "reconciled assistant MCP bindings across active team sessions"
        );
    }

    /// Refresh one member's persisted MCP snapshot and decide what to do with its
    /// runtime: leave dormant/failed slots alone, defer while attaching or
    /// removing, and restart a ready idle runtime so it picks the new set up.
    async fn refresh_member_mcp_binding(&self, session: &Arc<TeamSession>, user_id: &str, agent: &TeamAgent) {
        let fingerprint = match self.provisioner().refresh_agent_mcp_snapshot(user_id, agent).await {
            Ok(Some(fingerprint)) => fingerprint,
            Ok(None) => return,
            Err(error) => {
                warn!(
                    team_id = session.team_id(),
                    slot_id = agent.slot_id,
                    assistant_id = agent.assistant_id.as_deref().unwrap_or_default(),
                    error = %error,
                    "assistant MCP snapshot refresh failed"
                );
                return;
            }
        };
        match session.member_runtimes().snapshot(&agent.slot_id) {
            MemberRuntimeSnapshot::Absent
            | MemberRuntimeSnapshot::Failed { .. }
            | MemberRuntimeSnapshot::SessionStopped => {}
            MemberRuntimeSnapshot::Attaching { .. } | MemberRuntimeSnapshot::Removing { .. } => {
                session
                    .work_coordinator()
                    .defer_mcp_refresh(&agent.slot_id, &fingerprint);
            }
            MemberRuntimeSnapshot::Ready => {
                match session
                    .work_coordinator()
                    .request_mcp_refresh(&agent.slot_id, &fingerprint)
                {
                    McpRefreshDisposition::Unchanged | McpRefreshDisposition::Deferred => {}
                    McpRefreshDisposition::RestartNow => {
                        if let Err(error) = self
                            .restart_queued_agent_runtime(user_id, session.team_id(), &agent.slot_id)
                            .await
                        {
                            session
                                .work_coordinator()
                                .defer_mcp_refresh(&agent.slot_id, &fingerprint);
                            warn!(
                                team_id = session.team_id(),
                                slot_id = agent.slot_id,
                                error = %error,
                                "assistant MCP runtime refresh deferred after restart race"
                            );
                        }
                    }
                }
            }
        }
    }

    /// Inject the project-bind service (project-bind side branch). When unset,
    /// binding/backfill are no-ops.
    pub fn with_project_service(&self, project_service: Arc<ProjectService>) {
        if let Ok(mut guard) = self.project_service.write() {
            *guard = Some(project_service);
        }
    }

    /// Inject the sidebar ordering store so `remove_team` cascade-deletes the
    /// team's `user_order` rows (design §4.3, path 2). When unset, the cascade is
    /// a no-op. Member conversations are handled separately by the conversation
    /// delete hook (they route through `ConversationService::delete`).
    pub fn with_user_order_store(&self, user_order: Arc<dyn IUserOrderStore>) {
        if let Ok(mut guard) = self.user_order.write() {
            *guard = Some(user_order);
        }
    }

    /// Best-effort cascade of a removed team's `user_order` row (design §4.3,
    /// path 2). Store unset → no-op. An error is logged, not propagated: an
    /// orphan `team` row self-heals on read (the pinned group only emits teams
    /// present in the live aggregate), so it must never block team deletion.
    async fn remove_team_order_row(&self, user_id: &str, team_id: &str) {
        let store = self.user_order.read().ok().and_then(|guard| guard.clone());
        let Some(store) = store else { return };
        let item = OrderItemRef::new(OrderItemType::Team, team_id);
        if let Err(err) = store.remove_item(user_id, &item).await {
            warn!(
                user_id = %user_id,
                team_id = %team_id,
                error = %err,
                "sidebar: failed to cascade-delete user_order row for removed team"
            );
        }
    }

    /// Resolve a team workspace into `(project_id, folder_id)`. Best-effort:
    /// missing service / empty workspace / bad URI / resolve error → `(None, None)`,
    /// logged at `warn`. Never affects team create/read.
    async fn resolve_binding_best_effort(&self, user_id: &str, workspace: &str) -> (Option<String>, Option<String>) {
        let project_service = self.project_service.read().ok().and_then(|guard| guard.clone());
        let Some(project_service) = project_service else {
            return (None, None);
        };
        if workspace.trim().is_empty() {
            return (None, None);
        }
        let uri = match canonical::to_file_uri(Path::new(workspace)) {
            Ok(uri) => uri,
            Err(err) => {
                warn!(error = err.code(), "team project bind skipped: bad workspace uri");
                return (None, None);
            }
        };
        match project_service.resolve_existing(user_id, uri).await {
            Ok(out) => (Some(out.project.project_id), Some(out.folder.folder_id)),
            Err(err) => {
                warn!(error = err.code(), "team project bind skipped");
                (None, None)
            }
        }
    }

    /// Lazily backfill `teams.project_id`/`folder_id` on read. Best-effort;
    /// no-op when already bound, workspace empty, or service unset.
    async fn backfill_team_binding_best_effort(&self, row: &TeamRow) {
        if row.project_id.is_some() || row.workspace.trim().is_empty() {
            return;
        }
        let (Some(project_id), Some(folder_id)) = self.resolve_binding_best_effort(&row.user_id, &row.workspace).await
        else {
            return;
        };
        let params = UpdateTeamParams {
            project_id: Some(project_id),
            folder_id: Some(folder_id),
            ..Default::default()
        };
        if let Err(err) = self.repo.update_team(&row.user_id, &row.id, &params).await {
            warn!(team_id = %row.id, error = %err, "team project bind: backfill update failed");
        }
    }

    async fn load_owned_team(&self, user_id: &str, team_id: &str) -> Result<Team, TeamError> {
        let row = self.load_owned_team_row(user_id, team_id).await?;
        Ok(Team::from_row(&row)?)
    }

    async fn load_owned_team_row(&self, user_id: &str, team_id: &str) -> Result<TeamRow, TeamError> {
        self.repo
            .get_team(user_id, team_id)
            .await?
            .ok_or_else(|| TeamError::TeamNotFound(team_id.into()))
    }

    pub(crate) async fn team_owner_user_id(&self, team_id: &str) -> Result<String, TeamError> {
        let row = self
            .repo
            .get_team_for_restore(team_id)
            .await?
            .ok_or_else(|| TeamError::TeamNotFound(team_id.into()))?;
        Ok(row.user_id)
    }

    /// Returns the most recent team-wide mailbox messages (all recipients),
    /// newest first, for the read-only activity view. `limit` is clamped to
    /// `[1, MAX_ACTIVITY_LIMIT]`. Ownership is enforced first via a scoped
    /// lookup: a missing team and another user's team both surface as
    /// `TeamNotFound`, so team existence is never leaked across users.
    pub async fn list_team_mailbox(
        &self,
        user_id: &str,
        team_id: &str,
        limit: i64,
    ) -> Result<Vec<TeamMailboxMessageResponse>, TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        let clamped = limit.clamp(1, MAX_ACTIVITY_LIMIT);
        let rows = self.repo.list_messages_by_team(team_id, clamped).await?;
        let responses: Vec<TeamMailboxMessageResponse> = rows.iter().map(mailbox_row_to_response).collect();
        info!(kind = "team", team_id, count = responses.len(), "team mailbox listed");
        Ok(responses)
    }

    /// Returns the team's tasks, newest first (`created_at` DESC, `id` as a
    /// stable secondary key), truncated to a clamped `limit`, for the
    /// read-only activity view. Reuses the existing ASC `list_tasks` and sorts
    /// in the service. Ownership is enforced first.
    pub async fn list_team_tasks(
        &self,
        user_id: &str,
        team_id: &str,
        limit: i64,
    ) -> Result<Vec<TeamTaskResponse>, TeamError> {
        self.list_board_tasks(user_id, team_id, limit, false).await
    }

    pub(crate) async fn list_board_tasks(
        &self,
        user_id: &str,
        team_id: &str,
        limit: i64,
        include_open: bool,
    ) -> Result<Vec<TeamTaskResponse>, TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        let clamped = limit.clamp(1, MAX_ACTIVITY_LIMIT);
        let rows = self.repo.list_tasks(user_id, team_id).await?;
        let mut tasks: Vec<TeamTask> = rows.iter().filter_map(|r| TeamTask::from_row(r).ok()).collect();
        tasks.sort_by(|a, b| b.created_at.cmp(&a.created_at).then_with(|| b.id.cmp(&a.id)));
        let status_by_id: std::collections::HashMap<_, _> =
            tasks.iter().map(|task| (task.id.as_str(), task.status)).collect();
        let responses: Vec<TeamTaskResponse> = tasks
            .iter()
            .enumerate()
            .filter(|(i, t)| {
                *i < clamped as usize
                    || (include_open
                        && matches!(
                            t.status,
                            crate::types::TaskStatus::InProgress | crate::types::TaskStatus::Pending
                        ))
            })
            .map(|(_, task)| {
                let mut response = task_to_response(task);
                response.unresolved_dependencies = Some(
                    task.blocked_by
                        .iter()
                        .filter_map(|id| {
                            let status = match status_by_id.get(id.as_str()) {
                                Some(crate::types::TaskStatus::Completed) => return None,
                                Some(crate::types::TaskStatus::Deleted) => "deleted",
                                Some(_) => "open",
                                None => "missing",
                            };
                            Some((id.clone(), status.to_owned()))
                        })
                        .collect(),
                );
                response
            })
            .collect();
        info!(kind = "team", team_id, count = responses.len(), "team tasks listed");
        Ok(responses)
    }

    /// Returns the team's tasks matching `ids` (newest first), for resolving
    /// dependency (`blocked_by`) subjects that may lie outside the loaded
    /// activity page. Ownership is enforced first; `ids` is clamped to
    /// `MAX_TASK_ID_LOOKUP`. An empty `ids` yields an empty result.
    pub async fn list_team_tasks_by_ids(
        &self,
        user_id: &str,
        team_id: &str,
        ids: &[String],
    ) -> Result<Vec<TeamTaskResponse>, TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let capped = &ids[..ids.len().min(MAX_TASK_ID_LOOKUP)];
        let rows = self.repo.list_tasks_by_ids(user_id, team_id, capped).await?;
        let tasks: Vec<TeamTask> = rows.iter().filter_map(|r| TeamTask::from_row(r).ok()).collect();
        let responses: Vec<TeamTaskResponse> = tasks.iter().map(task_to_response).collect();
        info!(
            kind = "team",
            team_id,
            count = responses.len(),
            "team tasks resolved by ids"
        );
        Ok(responses)
    }

    /// Returns one keyset-paginated page of the unified activity feed (messages
    /// and/or tasks per `kind`), ordered by `(created_at, id)` in `direction`.
    /// Ownership is enforced first, so another user's team is indistinguishable
    /// from a missing one (`TeamNotFound`). For `kind = All`, each stream is
    /// fetched up to `limit` rows and merged; the global top-`limit` is
    /// mathematically complete (any item newer/older than the cursor is within
    /// its own stream's top-`limit`). `has_more` is conservative: a full sub-
    /// query or a post-merge truncation both flag "possibly more".
    pub async fn list_team_activity(
        &self,
        user_id: &str,
        team_id: &str,
        cursor: Option<ActivityCursor>,
        direction: PageDirection,
        kind: ActivityKind,
        limit: i64,
    ) -> Result<TeamActivityPageResponse, TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        let limit = limit.clamp(1, MAX_ACTIVITY_LIMIT);

        let (mut items, mailbox_full, tasks_full) = match kind {
            ActivityKind::Message => {
                let rows = self
                    .repo
                    .list_messages_by_team_paged(team_id, cursor.clone(), direction, limit)
                    .await?;
                let full = rows.len() as i64 == limit;
                (
                    rows.iter().map(message_row_to_activity_item).collect::<Vec<_>>(),
                    full,
                    false,
                )
            }
            ActivityKind::Task => {
                let rows = self
                    .repo
                    .list_tasks_paged(user_id, team_id, cursor.clone(), direction, limit)
                    .await?;
                let full = rows.len() as i64 == limit;
                (
                    rows.iter().filter_map(task_row_to_activity_item).collect::<Vec<_>>(),
                    false,
                    full,
                )
            }
            ActivityKind::All => {
                let msgs = self
                    .repo
                    .list_messages_by_team_paged(team_id, cursor.clone(), direction, limit)
                    .await?;
                let tasks = self
                    .repo
                    .list_tasks_paged(user_id, team_id, cursor.clone(), direction, limit)
                    .await?;
                let mailbox_full = msgs.len() as i64 == limit;
                let tasks_full = tasks.len() as i64 == limit;
                let mut merged: Vec<_> = msgs
                    .iter()
                    .map(message_row_to_activity_item)
                    .chain(tasks.iter().filter_map(task_row_to_activity_item))
                    .collect();
                sort_activity_items(&mut merged, direction);
                (merged, mailbox_full, tasks_full)
            }
        };

        // Truncate to the top `limit`; whether we cut anything feeds `has_more`.
        let truncated = items.len() as i64 > limit;
        items.truncate(limit as usize);

        let has_more = mailbox_full || tasks_full || truncated;
        let next_cursor = if has_more {
            items.last().map(|i| TeamActivityCursor {
                ts: i.created_at,
                id: i.id.clone(),
            })
        } else {
            None
        };

        info!(
            kind = "team",
            team_id,
            count = items.len(),
            first_page = cursor.is_none(),
            "team activity listed"
        );

        Ok(TeamActivityPageResponse {
            items,
            next_cursor,
            has_more,
        })
    }

    pub async fn renew_active_lease(
        &self,
        user_id: &str,
        team_id: &str,
        active_leases: &ActiveLeaseRegistry,
    ) -> Result<(), TeamError> {
        let team = match self.repo.get_team(user_id, team_id).await {
            Ok(Some(row)) => Team::from_row(&row).map_err(TeamError::from),
            Ok(None) => Err(TeamError::TeamNotFound(team_id.to_owned())),
            Err(error) => Err(TeamError::Database(error)),
        };
        let team = match team {
            Ok(team) => team,
            Err(error @ TeamError::TeamNotFound(_)) => {
                debug!(
                    kind = "team",
                    team_id,
                    user_id,
                    error = %error,
                    "Team active lease renew rejected"
                );
                return Err(error);
            }
            Err(error) => {
                warn!(
                    kind = "team",
                    team_id,
                    user_id,
                    error = %error,
                    "Team active lease renew failed"
                );
                return Err(error);
            }
        };

        let conversation_ids = team
            .agents
            .iter()
            .map(|agent| agent.conversation_id.as_str())
            .filter(|conversation_id| !conversation_id.trim().is_empty());
        let (covered_count, expires_at) = active_leases.renew_many(conversation_ids);

        debug!(
            kind = "team",
            team_id, covered_count, expires_at, "Team active lease renewed"
        );
        Ok(())
    }

    /// Restore sessions for all existing teams. Called once at app startup
    /// so that MCP servers are available before any user sends a message.
    pub async fn restore_all_sessions(&self) {
        let teams = match self.repo.list_teams_for_restore().await {
            Ok(t) => t,
            Err(e) => {
                tracing::warn!(error = %e, "failed to list teams for session restore");
                return;
            }
        };
        for team in &teams {
            if let Err(e) = self.ensure_session_inner(&team.id, None).await {
                tracing::warn!(team_id = %team.id, error = %e, "failed to restore session on startup");
                continue;
            }
        }
        if !teams.is_empty() {
            tracing::info!(count = teams.len(), "team sessions restored on startup");
        }
    }

    pub async fn create_team(&self, user_id: &str, req: CreateTeamRequest) -> Result<TeamResponse, TeamError> {
        if req.agents.is_empty() {
            return Err(TeamError::InvalidRequest("at least one agent is required".into()));
        }
        if req
            .agents
            .iter()
            .any(|agent| agent.conversation_id.as_deref().is_some_and(|id| !id.trim().is_empty()))
        {
            return Err(TeamError::InvalidRequest(
                "creating Team agents from existing conversations are no longer supported; omit agents[].conversation_id"
                    .into(),
            ));
        }

        let shared_workspace = match req.workspace.as_deref() {
            Some(workspace) if !workspace.is_empty() => Some(validate_create_workspace_path(workspace)?),
            _ => None,
        };

        let team_id = generate_id();
        let now = now_ms();

        let provisioned = self
            .provisioner()
            .provision_initial_agents(user_id, &team_id, &req.agents, shared_workspace.as_deref())
            .await?;
        let agents = provisioned.agents;
        let lead_agent_id = provisioned.lead_agent_id;
        let team_workspace = provisioned.team_workspace;
        let agents_json = serde_json::to_string(&agents)?;

        // Project-bind side branch (best-effort; never affects team creation).
        let (project_id, folder_id) = self.resolve_binding_best_effort(user_id, &team_workspace).await;

        let row = TeamRow {
            id: team_id.clone(),
            user_id: user_id.to_owned(),
            name: req.name.clone(),
            workspace: team_workspace.clone(),
            workspace_mode: "shared".into(),
            agents: agents_json,
            lead_agent_id: lead_agent_id.clone(),
            session_mode: None,
            agents_version: "1.0.1".into(),
            created_at: now,
            updated_at: now,
            project_id,
            folder_id,
            efficiency_settings: None,
        };
        self.repo.create_team(&row).await?;

        let team = Team {
            id: team_id,
            name: req.name,
            workspace: team_workspace,
            agents,
            lead_agent_id,
            created_at: now,
            updated_at: now,
            efficiency_settings: aionui_api_types::TeamEfficiencySettings::default(),
        };

        info!(
            team_id = %team.id,
            workspace_source = if shared_workspace.is_some() {
                "user_supplied"
            } else {
                "auto_from_leader"
            },
            agent_count = team.agents.len(),
            "Team created"
        );

        self.broadcast_team_created(user_id, &team.id, &team.name);

        self.build_team_response(user_id, &team).await
    }

    pub async fn list_teams(&self, user_id: &str) -> Result<Vec<TeamResponse>, TeamError> {
        let rows = self.repo.list_teams_by_user(user_id).await?;
        let mut teams = Vec::with_capacity(rows.len());
        for row in &rows {
            match Team::from_row(row) {
                Ok(team) => match self.build_team_response(user_id, &team).await {
                    Ok(resp) => teams.push(resp),
                    Err(e) => {
                        tracing::warn!(team_id = %row.id, error = %e, "skipping team with build error");
                    }
                },
                Err(e) => {
                    tracing::warn!(team_id = %row.id, error = %e, "skipping team with invalid agents JSON");
                }
            }
        }
        Ok(teams)
    }

    pub async fn get_team(&self, user_id: &str, team_id: &str) -> Result<TeamResponse, TeamError> {
        let lock = self
            .add_agent_locks
            .entry(team_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _guard = lock.lock().await;
        let row = self.load_owned_team_row(user_id, team_id).await?;
        // Project-bind side branch: lazily backfill binding only when a single
        // team is opened (never during list_teams / lease renew).
        self.backfill_team_binding_best_effort(&row).await;
        let team = Team::from_row(&row)?;
        // Deliberately does NOT reconcile legacy model facts. That repair reads
        // three extra tables PER MEMBER, and this is a plain read endpoint the
        // frontend hits whenever a team is opened. Session start owns the repair
        // (`ensure_session`), which is the point where a stale roster would
        // actually feed a rebuilt runtime.
        self.build_team_response(user_id, &team).await
    }

    pub async fn remove_team(&self, user_id: &str, team_id: &str) -> Result<(), TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;

        self.stop_team_runtime_and_agents(team_id, &team, AgentKillReason::TeamDeleted)
            .await;

        for agent in &team.agents {
            let _ = self
                .conversation_port
                .delete_team_conversation(user_id, &agent.conversation_id)
                .await;
        }

        self.repo.delete_mailbox_by_team(user_id, team_id).await?;
        self.repo.delete_tasks_by_team(user_id, team_id).await?;
        self.repo.delete_turn_usage_by_team(user_id, team_id).await?;
        self.repo.delete_team(user_id, team_id).await?;

        // Cascade the team's sidebar ordering row (design §4.3, path 2). Members'
        // conversation rows are dropped by the conversation delete hook via the
        // `delete_team_conversation` calls above. Best-effort: an orphan `team`
        // row self-heals on read (the pinned group only emits teams present in
        // the live aggregate), so it never blocks deletion.
        self.remove_team_order_row(user_id, team_id).await;

        self.add_agent_locks.remove(team_id);

        info!(team_id = %team_id, "Team removed");
        self.broadcast_team_removed(user_id, team_id);
        Ok(())
    }

    pub(crate) async fn performance(&self, user: &str, id: &str, hours: u32) -> Result<serde_json::Value, TeamError> {
        let team = self.load_owned_team(user, id).await?;
        crate::performance::report(self.repo.as_ref(), user, &team, hours).await
    }

    /// Returns per-member and per-task turn usage summaries for a team (Phase 0.3).
    pub async fn get_team_usage(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: Option<String>,
        task_id: Option<String>,
        since_ms: Option<i64>,
        recent_limit: usize,
    ) -> Result<aionui_api_types::TeamUsageSummaryResponse, TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;
        let query = aionui_db::TeamTurnUsageQuery {
            slot_id,
            task_id,
            since_ms,
            limit: None,
        };
        let rows = self.repo.list_turn_usage(user_id, team_id, &query).await?;
        let clamped_limit = recent_limit.clamp(1, 500);
        let mut summary = crate::usage::summarize_team_usage(team_id, &team.agents, &rows, clamped_limit);
        if query.slot_id.is_none()
            && query.task_id.is_none()
            && let Ok(session) = self.published_session(team_id)
        {
            summary.live_workers = session.live_state(&session.scheduler().list_tasks().await?).await;
        }
        if query.slot_id.is_none() && query.task_id.is_none() && query.since_ms.is_none() {
            let now = now_ms();
            match self.repo.worker_intervals(user_id, team_id, now - 3_600_000).await {
                Ok(rows) => summary.worker_time = Some(crate::session::worker_time::summarize(rows, now)),
                Err(error) => warn!(%team_id, %error, "worker time unavailable"),
            }
        }
        if query.slot_id.is_none() && query.task_id.is_none() && query.since_ms.is_none() {
            let (assignments, started, total_start_delay_ms, quota_incidents) =
                self.repo.assignment_metrics(user_id, team_id).await?;
            summary.scheduling = Some(aionui_api_types::TeamSchedulingMetrics {
                assignments,
                started,
                total_start_delay_ms,
                quota_incidents,
            });
        }
        Ok(summary)
    }

    /// Reads the team's persisted efficiency settings (falling back to defaults).
    pub async fn get_efficiency_settings(
        &self,
        user_id: &str,
        team_id: &str,
    ) -> Result<aionui_api_types::TeamEfficiencySettings, TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;
        Ok(team.efficiency_settings)
    }

    /// Updates a team's efficiency settings in SQLite and propagates them to
    /// the live `TeamSession` if active.
    pub async fn update_efficiency_settings(
        &self,
        user_id: &str,
        team_id: &str,
        req: aionui_api_types::UpdateTeamEfficiencySettingsRequest,
    ) -> Result<aionui_api_types::TeamEfficiencySettings, TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;
        let mut settings = team.efficiency_settings;
        if let Some(idle_notify) = req.idle_notify {
            settings.idle_notify = idle_notify;
        }
        if let Some(team_settled_wake) = req.team_settled_wake {
            settings.team_settled_wake = team_settled_wake;
        }
        if let Some(window_ms) = req.background_batch_window_ms {
            settings.background_batch_window_ms = window_ms;
        }
        if let Some(wake_diff_enabled) = req.wake_diff_enabled {
            settings.wake_diff_enabled = wake_diff_enabled;
        }
        if let Some(backoff_ms) = req.delivery_retry_backoff_ms {
            settings.delivery_retry_backoff_ms = backoff_ms;
        }
        if let Some(task_scoped_sessions) = req.task_scoped_sessions {
            settings.task_scoped_sessions = task_scoped_sessions;
        }
        if let Some(context_budget_percent) = req.context_budget_percent {
            settings.context_budget_percent = context_budget_percent;
        }
        if let Some(context_budget_max_tokens) = req.context_budget_max_tokens {
            settings.context_budget_max_tokens = context_budget_max_tokens;
        }
        if let Some(auto_rotate_on_budget) = req.auto_rotate_on_budget {
            settings.auto_rotate_on_budget = auto_rotate_on_budget;
        }
        if let Some(auto_dispatch) = req.auto_dispatch {
            settings.auto_dispatch = auto_dispatch;
        }
        if let Some(max_workers) = req.max_workers {
            settings.max_workers = max_workers;
        }
        if let Some(worker_idle_timeout_secs) = req.worker_idle_timeout_secs {
            settings.worker_idle_timeout_secs = worker_idle_timeout_secs;
        }
        if let Some(lead_only_chat) = req.lead_only_chat {
            settings.lead_only_chat = lead_only_chat;
        }
        if let Some(paused) = req.paused {
            settings.paused = paused;
        }
        if let Some(auto_pause_at_limit_percent) = req.auto_pause_at_limit_percent {
            settings.auto_pause_at_limit_percent = auto_pause_at_limit_percent;
        }
        if let Some(fallback_lead_backend) = req.fallback_lead_backend {
            settings.fallback_lead_backend = fallback_lead_backend
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty());
        }
        if let Some(fallback_lead_model) = req.fallback_lead_model {
            settings.fallback_lead_model = fallback_lead_model
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty());
        }
        if let Some(role_templates) = req.role_templates {
            settings.role_templates = role_templates;
        }
        let settings = settings.normalized();
        let serialized = serde_json::to_string(&settings)?;
        self.repo
            .update_team(
                user_id,
                team_id,
                &UpdateTeamParams {
                    efficiency_settings: Some(serialized),
                    ..Default::default()
                },
            )
            .await?;
        if let Some(session) = self.sessions.get(team_id).map(|e| Arc::clone(&e.session)) {
            session.set_efficiency_settings(settings.clone());
        }
        Ok(settings)
    }

    /// Tear down a team's live runtime and every member agent process WITHOUT
    /// deleting any data. Shared by `remove_team` (which then drops the rows)
    /// and `stop_team_processes` (archive, which keeps them). Best-effort: a
    /// stuck kill is bounded by a 3s timeout, mirroring the delete path.
    async fn stop_team_runtime_and_agents(&self, team_id: &str, team: &Team, reason: AgentKillReason) {
        self.stop_session_unchecked(team_id);

        let kill_futures: Vec<_> = team
            .agents
            .iter()
            .map(|agent| self.task_manager.kill_and_wait(&agent.conversation_id, Some(reason)))
            .collect();

        let _ = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            futures_util::future::join_all(kill_futures),
        )
        .await;
    }

    /// Archive-time teardown: stop the team runtime and kill every member agent
    /// process, but keep all rows intact (the archive flip lives in the sidebar
    /// service). Mirrors the process-stopping half of `remove_team` so an
    /// archived team stops streaming just like a deleted one; unarchiving
    /// cold-starts a fresh runtime.
    pub async fn stop_team_processes(&self, user_id: &str, team_id: &str) -> Result<(), TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;
        self.stop_team_runtime_and_agents(team_id, &team, AgentKillReason::Archived)
            .await;
        Ok(())
    }

    pub async fn rename_team(&self, user_id: &str, team_id: &str, name: &str) -> Result<(), TeamError> {
        self.load_owned_team(user_id, team_id).await?;

        self.repo
            .update_team(
                user_id,
                team_id,
                &UpdateTeamParams {
                    name: Some(name.to_owned()),
                    ..Default::default()
                },
            )
            .await?;
        self.broadcast_team_renamed(user_id, team_id, name);
        Ok(())
    }

    pub async fn add_agent(
        &self,
        user_id: &str,
        team_id: &str,
        req: AddAgentRequest,
    ) -> Result<TeamAgentResponse, TeamError> {
        let lock = self
            .add_agent_locks
            .entry(team_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _guard = lock.lock().await;

        let row = self.load_owned_team_row(user_id, team_id).await?;
        let mut team = Team::from_row(&row)?;
        let agent = self.provisioner().add_agent(user_id, &row, &mut team, req).await?;

        if let Some(session) = self.sessions.get(team_id).map(|e| Arc::clone(&e.session)) {
            let reservation = session.reserve_dynamic_member_attach(&agent);
            session.add_manual_agent(&agent).await?;
            let service = self
                .self_ref
                .upgrade()
                .ok_or_else(|| TeamError::InvalidRequest("add_agent requires a live TeamSessionService".into()))?;
            self.broadcast_agent_runtime_status(user_id, team_id, &agent, TeamAgentRuntimeStatus::Pending, None);
            spawn_attach_agent_process_bg(
                service,
                session,
                user_id.to_owned(),
                agent.clone(),
                self.task_manager.clone(),
                reservation,
                // User-initiated add: failures surface inline, do not wake leader.
                false,
            );
            info!(
                team_id = %team_id,
                slot_id = %agent.slot_id,
                assistant_id = %agent.assistant_id.as_deref().unwrap_or(""),
                role = %agent.role,
                notification_written = true,
                wake_requested = true,
                "manual teammate added"
            );
        } else {
            TeamEventEmitter::new(team_id.to_owned(), user_id.to_owned(), self.broadcaster.clone())
                .broadcast_agent_spawned(&agent);
            info!(
                team_id = %team_id,
                slot_id = %agent.slot_id,
                assistant_id = %agent.assistant_id.as_deref().unwrap_or(""),
                role = %agent.role,
                notification_written = false,
                wake_requested = false,
                "manual teammate added"
            );
        }

        self.build_agent_response(user_id, team_id, &agent).await
    }

    pub async fn remove_agent(&self, user_id: &str, team_id: &str, slot_id: &str) -> Result<(), TeamError> {
        let lock = self
            .add_agent_locks
            .entry(team_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let (removed, session, removal_lease) = {
            let _guard = lock.lock().await;
            let team = self.load_owned_team(user_id, team_id).await?;
            let removed = team
                .agents
                .iter()
                .find(|agent| agent.slot_id == slot_id)
                .cloned()
                .ok_or_else(|| TeamError::AgentNotFound(slot_id.into()))?;
            if removed.role == crate::types::TeammateRole::Lead {
                return Err(TeamError::InvalidRequest("cannot remove the team lead".into()));
            }
            let session = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session));
            let removal = session
                .as_ref()
                .map(|session| session.member_runtimes().begin_remove(slot_id));
            let removal_lease = match removal {
                Some(BeginRemove::Start(lease)) => Some(lease),
                Some(BeginRemove::Join(waiter)) => {
                    drop(_guard);
                    return match waiter.wait().await {
                        AttachOutcome::Removed => Ok(()),
                        AttachOutcome::Failed(failure) => Err(TeamError::MemberRuntimeFailed {
                            team_id: team_id.to_owned(),
                            slot_id: removed.slot_id,
                            conversation_id: removed.conversation_id,
                            public_reason: failure.public_reason,
                        }),
                        AttachOutcome::Ready | AttachOutcome::SessionStopped => {
                            Err(TeamError::SessionNotFound(team_id.to_owned()))
                        }
                    };
                }
                Some(BeginRemove::Absent | BeginRemove::SessionStopped) | None => None,
            };
            (removed, session, removal_lease)
        };

        // Cancellation and process cleanup intentionally happen without the
        // membership lock. Concurrent ensure calls observe Removing and join
        // the same registry operation instead of starting a replacement.
        if let Some(session) = &session {
            session.event_loops().remove(slot_id);
        }
        self.task_manager
            .kill_and_wait(&removed.conversation_id, Some(AgentKillReason::TeamDeleted))
            .await;

        let persist_result = {
            let _guard = lock.lock().await;
            let mut current = self.load_owned_team(user_id, team_id).await?;
            current.agents.retain(|agent| agent.slot_id != slot_id);
            let agents_json = serde_json::to_string(&current.agents)?;
            self.repo
                .update_team(
                    user_id,
                    team_id,
                    &UpdateTeamParams {
                        agents: Some(agents_json),
                        ..Default::default()
                    },
                )
                .await
        };

        if let Err(error) = persist_result {
            if let (Some(session), Some(lease)) = (&session, removal_lease.as_ref()) {
                session
                    .member_runtimes()
                    .restore_attach_required_after_remove_persist_error(
                        lease,
                        MemberRuntimeFailure {
                            classification: "membership_persist_failed",
                            public_reason: "Agent runtime needs to restart after membership update failed".to_owned(),
                        },
                    );
                self.refresh_member_runtime_status(session).await;
            }
            return Err(error.into());
        }

        let published_session = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session));
        let active_session = if let Some(current) = published_session {
            let current_removal_lease = if session.as_ref().is_some_and(|captured| Arc::ptr_eq(captured, &current)) {
                removal_lease
            } else {
                match current.member_runtimes().begin_remove(slot_id) {
                    BeginRemove::Start(lease) => Some(lease),
                    BeginRemove::Join(waiter) => {
                        let _ = waiter.wait().await;
                        None
                    }
                    BeginRemove::Absent | BeginRemove::SessionStopped => None,
                }
            };
            current.event_loops().remove(slot_id);
            self.task_manager
                .kill_and_wait(&removed.conversation_id, Some(AgentKillReason::TeamDeleted))
                .await;
            match current.scheduler().remove_agent(slot_id).await {
                Ok(_) | Err(TeamError::AgentNotFound(_)) => {}
                Err(error) => return Err(error),
            }
            if let Some(lease) = current_removal_lease.as_ref() {
                current.member_runtimes().finish_remove(lease);
            }
            Some(current)
        } else {
            None
        };

        if let Err(error) = self
            .conversation_port
            .delete_team_conversation(user_id, &removed.conversation_id)
            .await
        {
            warn!(
                team_id,
                slot_id,
                conversation_id = %removed.conversation_id,
                error = %error,
                "removed team member conversation cleanup failed"
            );
        }

        if let Some(session) = active_session.filter(|session| self.capture_published_session(session).is_some()) {
            session.notify_leader_membership_removed(&removed).await?;
            self.refresh_member_runtime_status(&session).await;
            info!(
                team_id = %team_id,
                slot_id = %removed.slot_id,
                assistant_id = %removed.assistant_id.as_deref().unwrap_or(""),
                role = %removed.role,
                notification_written = true,
                wake_requested = true,
                "manual teammate removed"
            );
        } else {
            TeamEventEmitter::new(team_id.to_owned(), user_id.to_owned(), self.broadcaster.clone())
                .broadcast_agent_removed(slot_id);
            info!(
                team_id = %team_id,
                slot_id = %removed.slot_id,
                assistant_id = %removed.assistant_id.as_deref().unwrap_or(""),
                role = %removed.role,
                notification_written = false,
                wake_requested = false,
                "manual teammate removed"
            );
        }

        Ok(())
    }

    pub async fn rename_agent(&self, user_id: &str, team_id: &str, slot_id: &str, name: &str) -> Result<(), TeamError> {
        let lock = self
            .add_agent_locks
            .entry(team_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _guard = lock.lock().await;

        let mut team = self.load_owned_team(user_id, team_id).await?;

        let normalized = crate::scheduler::normalize_name(name);
        if normalized.is_empty() {
            return Err(TeamError::InvalidRequest(
                "rename_agent.name is empty after normalization".into(),
            ));
        }

        // Uniqueness check against all other agents in the team.
        let has_conflict = team
            .agents
            .iter()
            .any(|a| a.slot_id != slot_id && crate::scheduler::normalize_name(&a.name) == normalized);
        if has_conflict {
            return Err(TeamError::DuplicateAgentName(name.to_owned()));
        }

        let agent = team
            .agents
            .iter_mut()
            .find(|a| a.slot_id == slot_id)
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.into()))?;
        agent.name = name.to_owned();

        let agents_json = serde_json::to_string(&team.agents)?;
        self.repo
            .update_team(
                user_id,
                team_id,
                &UpdateTeamParams {
                    agents: Some(agents_json),
                    ..Default::default()
                },
            )
            .await?;

        if let Some(session) = self.sessions.get(team_id).map(|e| Arc::clone(&e.session)) {
            let _ = session.rename_agent(slot_id, name).await;
        }

        Ok(())
    }

    pub async fn update_agent_model(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
        model: &str,
    ) -> Result<(), TeamError> {
        let model = model.trim();
        if model.is_empty() {
            return Err(TeamError::InvalidRequest("model must not be empty".into()));
        }
        self.persist_member_model_selection(user_id, team_id, slot_id, model, ModelPersistTrigger::ExplicitRequest)
            .await
    }

    /// Record that a team member's model is now `model`, in every place a rebuilt
    /// member runtime reads it from.
    ///
    /// Sole implementation on purpose. A model switch has to land in three places
    /// — the conversation's persisted runtime state, the team roster, and the live
    /// session's in-memory agent — and both entry points (the explicit model
    /// endpoint and the generic config-option path) must update all three.
    /// Previously each did half and the frontend chained them, so a failure
    /// between the two calls left the runtime switched and the roster stale.
    async fn persist_member_model_selection(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
        model: &str,
        trigger: ModelPersistTrigger,
    ) -> Result<(), TeamError> {
        let lock = self
            .add_agent_locks
            .entry(team_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _guard = lock.lock().await;
        let mut team = self.load_owned_team(user_id, team_id).await?;
        let target = team
            .agents
            .iter()
            .find(|agent| agent.slot_id == slot_id)
            .cloned()
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
        // Only an explicit preference update is refused mid-start. When the
        // runtime has ALREADY accepted the switch, refusing here would drop the
        // persistence and silently revert the member on its next rebuild.
        if trigger == ModelPersistTrigger::ExplicitRequest && self.member_runtime_is_starting(team_id, &target.slot_id)
        {
            return Err(Self::member_runtime_starting_error(team_id, &target));
        }
        let agent = team
            .agents
            .iter_mut()
            .find(|agent| agent.slot_id == slot_id)
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
        let conversation_id = agent.conversation_id.clone();

        self.conversation_port
            .persist_confirmed_model(&conversation_id, model)
            .await?;
        agent.model = model.to_owned();
        self.repo
            .update_team(
                user_id,
                team_id,
                &UpdateTeamParams {
                    agents: Some(serde_json::to_string(&team.agents)?),
                    ..Default::default()
                },
            )
            .await?;

        if let Some(session) = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session)) {
            session.update_agent_model(slot_id, model).await?;
        }
        if trigger == ModelPersistTrigger::ExplicitRequest && target.model != model {
            self.project_model_notice(user_id, team_id, &target, format!("Model preference set to {model}"))
                .await;
        }
        info!(
            team_id,
            slot_id,
            conversation_id,
            model,
            trigger = trigger.as_str(),
            "team agent model preference persisted"
        );
        Ok(())
    }

    async fn project_model_notice(&self, user_id: &str, team_id: &str, agent: &TeamAgent, content: String) {
        let projection = TeamMessageProjection::new(self.projection_store.clone(), self.broadcaster.clone());
        if let Err(error) = projection
            .project(TeamProjectionRequest::team_system_visible(
                user_id,
                team_id,
                &agent.slot_id,
                &agent.conversation_id,
                content,
                generate_id(),
            ))
            .await
        {
            warn!(team_id, slot_id = %agent.slot_id, %error, "Could not record model notice in member chat");
        }
    }

    async fn reconcile_legacy_team_models(
        &self,
        user_id: &str,
        team_id: &str,
        team: &mut Team,
    ) -> Result<(), TeamError> {
        let mut roster_changed = false;
        let mut repaired = Vec::new();

        for agent in &mut team.agents {
            let facts = self
                .conversation_port
                .conversation_model_facts(&agent.conversation_id)
                .await?;
            let Some(model) = facts
                .confirmed_model_id
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
            else {
                continue;
            };
            let seed_changed = facts.runtime_seed_model_id.as_deref() != Some(model.as_str());
            if seed_changed {
                self.conversation_port
                    .patch_runtime_config(&agent.conversation_id, serde_json::json!({ "current_model_id": model }))
                    .await?;
            }
            let agent_changed = agent.model != model;
            if agent_changed {
                agent.model.clone_from(&model);
                roster_changed = true;
            }
            if seed_changed || agent_changed {
                repaired.push((agent.slot_id.clone(), model));
            }
        }

        if roster_changed {
            self.repo
                .update_team(
                    user_id,
                    team_id,
                    &UpdateTeamParams {
                        agents: Some(serde_json::to_string(&team.agents)?),
                        ..Default::default()
                    },
                )
                .await?;
        }
        if let Some(session) = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session)) {
            for (slot_id, model) in &repaired {
                session.update_agent_model(slot_id, model).await?;
            }
        }
        if !repaired.is_empty() {
            info!(
                team_id,
                repaired_agent_count = repaired.len(),
                "reconciled legacy team model facts"
            );
        }
        Ok(())
    }

    /// Start the team's MCP server and rebuild every agent process so it
    /// carries a fresh `team_mcp_stdio_config` pointing at the new server.
    ///
    /// Flow (mcp.md §4.3):
    /// 1. Start `TeamSession` (opens the MCP TCP server).
    /// 2. For each agent: persist `team_mcp_stdio_config` into
    ///    `conversation.extra` → `task_manager.kill_and_wait(conv_id, TeamMcpRebuild)`
    ///    → `TeamConversationProvisioningPort::warmup_agent_process(...)`
    ///    rebuilds the ACP process with
    ///    the new extra.
    /// 3. Spawn per-agent event loops that drain the mailbox whenever notified.
    /// 4. Only insert into `sessions` after every step above succeeds — on
    ///    any failure, stop the session and leave the map untouched so a
    ///    retry can start cleanly.
    pub async fn ensure_session(&self, user_id: &str, team_id: &str) -> Result<(), TeamError> {
        self.load_owned_team_row(user_id, team_id).await?;
        self.ensure_session_inner(team_id, Some(user_id)).await
    }

    async fn ensure_session_inner(&self, team_id: &str, requested_user_id: Option<&str>) -> Result<(), TeamError> {
        let membership_lock = self
            .add_agent_locks
            .entry(team_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let membership_guard = membership_lock.lock().await;

        let row = match self.repo.get_team_for_restore(team_id).await {
            Ok(Some(row)) => row,
            Ok(None) => {
                if let Some(user_id) = requested_user_id {
                    self.broadcast_session_status(
                        user_id,
                        team_id,
                        TeamSessionStatus::Failed,
                        Some(TeamSessionPhase::LoadingTeam),
                        |p| {
                            p.error = Some(format!("team not found: {team_id}"));
                        },
                    );
                }
                return Err(TeamError::TeamNotFound(team_id.into()));
            }
            Err(e) => {
                if let Some(user_id) = requested_user_id {
                    self.broadcast_session_status(
                        user_id,
                        team_id,
                        TeamSessionStatus::Failed,
                        Some(TeamSessionPhase::LoadingTeam),
                        |p| {
                            p.error = Some(e.to_string());
                        },
                    );
                }
                return Err(e.into());
            }
        };
        let user_id = row.user_id.clone();
        let mut team = Team::from_row(&row)?;
        self.reconcile_legacy_team_models(&user_id, team_id, &mut team).await?;
        let agents_snapshot: Vec<TeamAgent> = team.agents.clone();

        if let Some(session) = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session)) {
            let work = self
                .reserve_member_runtime_reconciliation(&session, &agents_snapshot)
                .await?;
            drop(membership_guard);
            return self
                .complete_member_runtime_reconciliation(team_id, &user_id, session, work)
                .await;
        }

        let lock = self
            .ensure_session_locks
            .entry(team_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let ensure_guard = lock.lock().await;

        if let Some(session) = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session)) {
            let work = self
                .reserve_member_runtime_reconciliation(&session, &agents_snapshot)
                .await?;
            drop(membership_guard);
            drop(ensure_guard);
            return self
                .complete_member_runtime_reconciliation(team_id, &user_id, session, work)
                .await;
        }

        self.broadcast_session_status(
            &user_id,
            team_id,
            TeamSessionStatus::Starting,
            Some(TeamSessionPhase::LoadingTeam),
            |_| {},
        );

        self.broadcast_session_status(
            &user_id,
            team_id,
            TeamSessionStatus::Starting,
            Some(TeamSessionPhase::StartingBridge),
            |_| {},
        );

        let session = match TeamSession::start_with_prompt_dump(
            team,
            self.repo.clone(),
            self.broadcaster.clone(),
            self.backend_binary_path.clone(),
            self.task_manager.clone(),
            self.turn_port.clone(),
            self.cancellation_port.clone(),
            self.projection_store.clone(),
            user_id.clone(),
            self.self_ref.clone(),
            self.prompt_dump.clone(),
        )
        .await
        {
            Ok(session) => Arc::new(session.with_slash_command_port(self.slash_command_port.clone())),
            Err(e) => {
                self.broadcast_session_status(
                    &user_id,
                    team_id,
                    TeamSessionStatus::Failed,
                    Some(TeamSessionPhase::StartingBridge),
                    |p| {
                        p.error = Some(e.to_string());
                    },
                );
                return Err(e);
            }
        };

        self.broadcast_session_status(
            &user_id,
            team_id,
            TeamSessionStatus::Starting,
            Some(TeamSessionPhase::AttachingAgents),
            |_| {},
        );

        let service = self
            .self_ref
            .upgrade()
            .ok_or_else(|| TeamError::InvalidRequest("team service is shutting down".to_owned()))?;

        // Leader-only warmup: only the lead slot is attached at first start.
        // Teammates stay dormant (Absent in the registry) until a delivery
        // lazily wakes them (spec 5.1).
        let Some(leader) = agents_snapshot
            .iter()
            .find(|agent| agent.role == TeammateRole::Lead)
            .cloned()
        else {
            let error = TeamError::InvalidRequest("team has no lead agent".to_owned());
            self.broadcast_session_status(
                &user_id,
                team_id,
                TeamSessionStatus::Failed,
                Some(TeamSessionPhase::AttachingAgents),
                |p| p.error = Some(error.to_string()),
            );
            session.stop();
            return Err(error);
        };

        // Publish the session BEFORE attaching so the single attach path
        // (`attach_member_runtime`) observes it as the current published
        // session. Drop the startup guards before awaiting the attach: that
        // path re-acquires the membership lock (via `refresh_member_runtime_status`)
        // and the ensure lock (via `cleanup_stale_member_runtime_task` on
        // failure), so holding them here would deadlock. Concurrent ensures
        // that were blocked on membership_guard now observe the published
        // session and take the reconciliation path instead of cold-starting.
        let slow_monitor_handle = Self::spawn_slow_monitor(session.clone());
        let entry = SessionEntry {
            session: session.clone(),
            slow_monitor_handle,
        };
        self.sessions.insert(team_id.to_owned(), entry);
        drop(membership_guard);
        drop(ensure_guard);

        self.broadcast_agent_runtime_status(&user_id, team_id, &leader, TeamAgentRuntimeStatus::Pending, None);
        let leader_outcome = match session.member_runtimes().reserve_attach(&leader.slot_id, false) {
            ReserveAttach::Start(lease) => {
                attach_member_runtime(
                    Arc::clone(&service),
                    session.clone(),
                    user_id.clone(),
                    leader.clone(),
                    self.task_manager.clone(),
                    lease,
                    // Leader cold-start failure bubbles to a session-level Failed
                    // (full-screen card), not an inline per-member notice.
                    false,
                )
                .await
            }
            ReserveAttach::Join(waiter) | ReserveAttach::Removing(waiter) => waiter.wait().await,
            ReserveAttach::AlreadyReady => AttachOutcome::Ready,
            ReserveAttach::SessionStopped => AttachOutcome::SessionStopped,
        };

        match leader_outcome {
            AttachOutcome::Ready | AttachOutcome::Removed => {}
            AttachOutcome::Failed(failure) => {
                self.broadcast_session_status(
                    &user_id,
                    team_id,
                    TeamSessionStatus::Failed,
                    Some(TeamSessionPhase::AttachingAgents),
                    |p| p.error = Some(failure.public_reason.clone()),
                );
                session.stop();
                self.sessions.remove(team_id);
                return Err(TeamError::MemberRuntimeFailed {
                    team_id: team_id.to_owned(),
                    slot_id: leader.slot_id.clone(),
                    conversation_id: leader.conversation_id.clone(),
                    public_reason: failure.public_reason,
                });
            }
            AttachOutcome::SessionStopped => {
                session.stop();
                self.sessions.remove(team_id);
                return Err(TeamError::InvalidRequest(
                    "team session stopped during leader warmup".to_owned(),
                ));
            }
        }

        // Teammates start dormant; the leader's Ready was already broadcast by
        // its successful attach.
        for agent in agents_snapshot.iter().filter(|a| a.role != TeammateRole::Lead) {
            self.broadcast_agent_runtime_status(&user_id, team_id, agent, TeamAgentRuntimeStatus::Dormant, None);
        }

        self.broadcast_session_status(
            &user_id,
            team_id,
            TeamSessionStatus::Starting,
            Some(TeamSessionPhase::Recovering),
            |_| {},
        );

        if let Err(err) = session.try_start_recovery_drain("ensure_session_ready").await {
            warn!(
                team_id,
                error = %err,
                "team recovery scan failed after session ensure"
            );
        }

        self.broadcast_session_status(&user_id, team_id, TeamSessionStatus::Ready, None, |p| {
            p.server_count = Some(agents_snapshot.len());
        });

        Ok(())
    }

    async fn reserve_member_runtime_reconciliation(
        &self,
        session: &Arc<TeamSession>,
        agents: &[TeamAgent],
    ) -> Result<Vec<MemberRuntimeReconcileWork>, TeamError> {
        let scheduler_slots = session
            .scheduler()
            .list_agents()
            .await
            .into_iter()
            .map(|agent| agent.slot_id)
            .collect::<HashSet<_>>();
        let mut work = Vec::new();

        for agent in agents {
            if !scheduler_slots.contains(&agent.slot_id) {
                session.scheduler().add_agent(agent).await;
            }
            let snapshot = session.member_runtimes().snapshot(&agent.slot_id);
            // Skip dormant teammates: an Absent non-lead member was never
            // triggered, so a re-ensure (second warmupSession, model switch,
            // retry) must NOT wake it, or it would punch through lazy warmup
            // (spec 5.1). The leader, Ready-repair, Failed-retry, and in-flight
            // members still reconcile.
            if matches!(snapshot, MemberRuntimeSnapshot::Absent) && agent.role != TeammateRole::Lead {
                continue;
            }
            let reservation = match snapshot {
                MemberRuntimeSnapshot::Ready if self.task_manager.get_task(&agent.conversation_id).is_none() => {
                    session.member_runtimes().reserve_repair(&agent.slot_id)
                }
                MemberRuntimeSnapshot::Ready => ReserveAttach::AlreadyReady,
                _ => session.member_runtimes().reserve_attach(&agent.slot_id, true),
            };

            match reservation {
                ReserveAttach::Start(owner) => {
                    self.broadcast_agent_runtime_status(
                        session.user_id(),
                        session.team_id(),
                        agent,
                        TeamAgentRuntimeStatus::Pending,
                        None,
                    );
                    work.push(MemberRuntimeReconcileWork {
                        agent: agent.clone(),
                        waiter: owner.waiter(),
                        owner: Some(owner),
                    });
                }
                ReserveAttach::Join(waiter) | ReserveAttach::Removing(waiter) => {
                    info!(
                        team_id = session.team_id(),
                        slot_id = agent.slot_id,
                        conversation_id = agent.conversation_id,
                        operation_id = waiter.operation_id(),
                        generation = session.generation(),
                        duration_ms = 0,
                        error_classification = "none",
                        "team member runtime reconciliation waiting"
                    );
                    work.push(MemberRuntimeReconcileWork {
                        agent: agent.clone(),
                        waiter,
                        owner: None,
                    });
                }
                ReserveAttach::AlreadyReady => {}
                ReserveAttach::SessionStopped => {
                    return Err(TeamError::InvalidRequest(
                        "team session stopped during reconciliation reservation".to_owned(),
                    ));
                }
            }
        }
        Ok(work)
    }

    async fn complete_member_runtime_reconciliation(
        &self,
        team_id: &str,
        user_id: &str,
        session: Arc<TeamSession>,
        work: Vec<MemberRuntimeReconcileWork>,
    ) -> Result<(), TeamError> {
        // Session-level `Starting` is leader-scoped (spec 5.4/5.5): only a
        // leader (re)attach may raise the overlay. Reconciliation that touches
        // only teammates (Ready-repair, Failed-retry of a non-lead member) keeps
        // its progress inline via `agentRuntimeStatusChanged`.
        if work.iter().any(|item| item.agent.role == TeammateRole::Lead) {
            self.publish_member_runtime_starting_if_current(&session);
        }
        let mut waiters = Vec::with_capacity(work.len());
        for item in work {
            let waiter = item.waiter;
            if let Some(owner) = item.owner {
                tokio::spawn(attach_member_runtime(
                    self.self_ref
                        .upgrade()
                        .ok_or_else(|| TeamError::InvalidRequest("team service is shutting down".to_owned()))?,
                    Arc::clone(&session),
                    user_id.to_owned(),
                    item.agent.clone(),
                    self.task_manager.clone(),
                    owner,
                    // Reconciliation repairs runtimes without a fresh delivery to
                    // re-delegate; failures surface via runtime status only.
                    false,
                ));
            }
            waiters.push((item.agent, waiter));
        }

        let outcomes = futures_util::future::join_all(
            waiters
                .into_iter()
                .map(|(agent, waiter)| async move { (agent, waiter.wait().await) }),
        )
        .await;

        let membership_lock = self
            .add_agent_locks
            .entry(team_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _membership_guard = membership_lock.lock().await;
        let current_agents = match self.repo.get_team(user_id, team_id).await? {
            Some(row) => Team::from_row(&row)?.agents,
            None => return Err(TeamError::TeamNotFound(team_id.to_owned())),
        };
        let current_slots = current_agents
            .iter()
            .map(|agent| agent.slot_id.as_str())
            .collect::<HashSet<_>>();
        let current_session = self
            .sessions
            .get(team_id)
            .ok_or_else(|| TeamError::SessionNotFound(team_id.to_owned()))?;
        if !Arc::ptr_eq(&current_session.session, &session) {
            return Err(TeamError::SessionNotFound(team_id.to_owned()));
        }

        for (agent, outcome) in outcomes {
            if !current_slots.contains(agent.slot_id.as_str()) {
                continue;
            }
            match outcome {
                AttachOutcome::Ready | AttachOutcome::Removed => {}
                AttachOutcome::Failed(failure) => {
                    // Session-level Failed / the whole-team error are leader-scoped
                    // (spec 5.4/5.5): only a leader failure raises the full-screen
                    // failure card and blocks the team. A teammate reconciliation
                    // failure stays inline — its `agentRuntimeStatusChanged=failed`
                    // already fired in `attach_member_runtime` — and the team stays
                    // usable because the leader is ready. `ensure_session` (invoked
                    // on mount, model switches, and before sends via warmupSession)
                    // must not fail just because an unrelated teammate is broken.
                    if agent.role == TeammateRole::Lead {
                        self.broadcast_session_status(
                            user_id,
                            team_id,
                            TeamSessionStatus::Failed,
                            Some(TeamSessionPhase::AttachingAgents),
                            |payload| payload.error = Some(failure.public_reason.clone()),
                        );
                        return Err(TeamError::MemberRuntimeFailed {
                            team_id: team_id.to_owned(),
                            slot_id: agent.slot_id,
                            conversation_id: agent.conversation_id,
                            public_reason: failure.public_reason,
                        });
                    }
                }
                AttachOutcome::SessionStopped => {
                    return Err(TeamError::InvalidRequest(
                        "team session stopped during reconciliation".to_owned(),
                    ));
                }
            }
        }

        self.broadcast_session_status(user_id, team_id, TeamSessionStatus::Ready, None, |payload| {
            payload.server_count = Some(current_agents.len());
        });
        Ok(())
    }

    pub(crate) async fn cleanup_stale_member_runtime_task(
        &self,
        captured_session: &TeamSession,
        conversation_id: &str,
    ) {
        let lock = self
            .ensure_session_locks
            .entry(captured_session.team_id().to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _guard = lock.lock().await;
        if self
            .sessions
            .get(captured_session.team_id())
            .is_some_and(|entry| !std::ptr::eq(entry.session.as_ref(), captured_session))
        {
            return;
        }
        self.task_manager
            .kill_and_wait(conversation_id, Some(AgentKillReason::TeamMcpRebuild))
            .await;
    }

    pub async fn get_conversation_config_options(
        &self,
        user_id: &str,
        team_id: &str,
        conversation_id: &str,
    ) -> Result<GetConfigOptionsResponse, TeamError> {
        let row = self.load_owned_team_row(user_id, team_id).await?;

        let team = Team::from_row(&row)?;
        let member = team
            .agents
            .iter()
            .find(|agent| agent.conversation_id == conversation_id)
            .ok_or_else(|| TeamError::AgentNotFound(conversation_id.to_owned()))?;
        if self.member_runtime_is_starting(team_id, &member.slot_id) {
            return Err(Self::member_runtime_starting_error(team_id, member));
        }

        self.conversation_port.get_config_options(conversation_id).await
    }

    pub async fn set_conversation_config_option(
        &self,
        user_id: &str,
        team_id: &str,
        conversation_id: &str,
        option_id: &str,
        request: SetConfigOptionRequest,
    ) -> Result<SetConfigOptionResponse, TeamError> {
        let row = self.load_owned_team_row(user_id, team_id).await?;
        let team = Team::from_row(&row)?;
        let member = team
            .agents
            .iter()
            .find(|agent| agent.conversation_id == conversation_id)
            .ok_or_else(|| TeamError::AgentNotFound(conversation_id.to_owned()))?;
        if self.member_runtime_is_starting(team_id, &member.slot_id) {
            return Err(Self::member_runtime_starting_error(team_id, member));
        }

        let options = self.conversation_port.get_config_options(conversation_id).await?;
        let is_global_mode = member.role == TeammateRole::Lead
            && options.config_options.iter().any(|option| {
                option.id == option_id && (option.category.as_deref() == Some("mode") || option.id == "mode")
            });
        if is_global_mode
            && let Some(starting_member) = team
                .agents
                .iter()
                .find(|agent| self.member_runtime_is_starting(team_id, &agent.slot_id))
        {
            return Err(Self::member_runtime_starting_error(team_id, starting_member));
        }
        // Matches the frontend's own model-option lookup (category first, then a
        // literal `model` id), so both sides agree on which option is the model.
        let is_model_option = options.config_options.iter().any(|option| {
            option.id == option_id && (option.category.as_deref() == Some("model") || option.id == "model")
        });
        let slot_id = member.slot_id.clone();
        // Captured before the call moves `request`. This is the value to persist,
        // NOT the option's `current_value` in the response: a `PendingNextTurn`
        // confirmation deliberately still reads back the OLD value, so echoing the
        // readback would persist the model the user just switched away from.
        let requested_model = is_model_option.then(|| request.value.trim().to_owned());

        let response = self
            .conversation_port
            .set_config_option(conversation_id, option_id, request)
            .await?;

        // The runtime accepted the switch, so the roster and the persisted
        // conversation state must follow — including for `PendingNextTurn`, where
        // the value governs from the next turn and would otherwise be lost on the
        // next rebuild. A persistence failure must NOT be reported as a failed
        // switch, because the switch already happened; log it and let the
        // session-start reconcile repair the roster.
        if let Some(model) = requested_model.filter(|value| !value.is_empty())
            && let Err(error) = self
                .persist_member_model_selection(
                    user_id,
                    team_id,
                    &slot_id,
                    &model,
                    ModelPersistTrigger::RuntimeConfirmed,
                )
                .await
        {
            warn!(
                team_id,
                slot_id,
                conversation_id,
                model,
                error = %error,
                "team member model switch applied but could not be persisted"
            );
        }

        Ok(response)
    }

    fn member_runtime_is_starting(&self, team_id: &str, slot_id: &str) -> bool {
        self.sessions
            .get(team_id)
            .and_then(|entry| entry.session.work_coordinator().slot_snapshot(slot_id))
            .is_some_and(|snapshot| matches!(snapshot.runtime_constraint, RuntimeConstraint::Starting { .. }))
    }

    fn member_runtime_starting_error(team_id: &str, member: &TeamAgent) -> TeamError {
        TeamError::MemberRuntimeStarting {
            team_id: team_id.to_owned(),
            slot_id: member.slot_id.clone(),
            conversation_id: member.conversation_id.clone(),
        }
    }

    fn broadcast_session_status<F>(
        &self,
        user_id: &str,
        team_id: &str,
        status: TeamSessionStatus,
        phase: Option<TeamSessionPhase>,
        customize: F,
    ) where
        F: FnOnce(&mut TeamSessionStatusPayload),
    {
        let mut payload = TeamSessionStatusPayload {
            team_id: team_id.to_owned(),
            status,
            phase,
            server_count: None,
            error: None,
        };
        customize(&mut payload);
        // Session-level status drives the full-screen warmup overlay (leader-only,
        // spec 5.4/5.5). This is a low-volume lifecycle boundary per team, so log
        // at info for production diagnosability — the reason is already the
        // sanitized public failure text, never a raw payload.
        info!(
            team_id = %payload.team_id,
            status = ?payload.status,
            phase = ?payload.phase,
            server_count = ?payload.server_count,
            error = payload.error.as_deref().unwrap_or(""),
            "team session status broadcast"
        );
        // Keep per-user scoping so the overlay event reaches only the owning
        // user's WebSocket subscribers.
        let mut value = serde_json::to_value(payload).expect("serialize team session status payload");
        value["user_id"] = serde_json::Value::String(user_id.to_owned());
        let event = WebSocketMessage::new(TEAM_SESSION_STATUS_CHANGED_EVENT, value);
        self.broadcaster.broadcast(event);
    }

    fn spawn_slow_monitor(session: Arc<TeamSession>) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            // Both futures are dropped when this session generation is stopped.
            tokio::join!(session.observe_worker_time(), Self::monitor_assignments(&session));
        })
    }

    async fn monitor_assignments(session: &TeamSession) {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(15));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut notified = HashSet::new();
        loop {
            interval.tick().await;
            session.flush_progress().await;
            if let Err(error) = session.check_assignment_stalls(&mut notified).await {
                warn!(team_id=%session.team_id(), %error,"could not check stalled assignments");
            }
            let snapshot = session.work_coordinator().snapshot();
            let mut expired = false;
            for slot in &snapshot.slots {
                expired |= session.work_coordinator().clear_expired_quota(&slot.slot_id);
            }
            let before = session.orchestration.defer_until.len();
            if before > 0 {
                session
                    .orchestration
                    .defer_until
                    .retain(|_, deadline| *deadline > now_ms());
            }
            if (expired || before > session.orchestration.defer_until.len())
                && let Some(service) = session.service_upgrade()
            {
                let _ = service.try_auto_dispatch_team(session.team_id()).await;
            }
            let current = if expired {
                session.work_coordinator().snapshot()
            } else {
                snapshot
            };
            session.team_run_manager().publish_snapshot_update(&current);
        }
    }

    fn broadcast_team_created(&self, user_id: &str, team_id: &str, team_name: &str) {
        info!(team_id = %team_id, event_name = TEAM_CREATED_EVENT, "team event broadcast");
        self.broadcaster.broadcast(WebSocketMessage::new(
            TEAM_CREATED_EVENT,
            serde_json::json!({ "user_id": user_id, "team_id": team_id, "team_name": team_name }),
        ));
        self.broadcast_team_list_changed(user_id, team_id, "created");
    }

    fn broadcast_team_removed(&self, user_id: &str, team_id: &str) {
        info!(team_id = %team_id, event_name = TEAM_REMOVED_EVENT, "team event broadcast");
        self.broadcaster.broadcast(WebSocketMessage::new(
            TEAM_REMOVED_EVENT,
            serde_json::json!({ "user_id": user_id, "team_id": team_id }),
        ));
        self.broadcast_team_list_changed(user_id, team_id, "removed");
    }

    fn broadcast_team_renamed(&self, user_id: &str, team_id: &str, team_name: &str) {
        info!(team_id = %team_id, event_name = TEAM_RENAMED_EVENT, "team event broadcast");
        self.broadcaster.broadcast(WebSocketMessage::new(
            TEAM_RENAMED_EVENT,
            serde_json::json!({ "user_id": user_id, "team_id": team_id, "team_name": team_name }),
        ));
        self.broadcast_team_list_changed(user_id, team_id, "renamed");
    }

    fn broadcast_team_list_changed(&self, user_id: &str, team_id: &str, action: &str) {
        info!(team_id = %team_id, event_name = crate::events::TEAM_LIST_CHANGED_EVENT, action, "team event broadcast");
        self.broadcaster.broadcast(WebSocketMessage::new(
            crate::events::TEAM_LIST_CHANGED_EVENT,
            serde_json::json!({ "user_id": user_id, "team_id": team_id, "action": action }),
        ));
    }

    pub(crate) fn broadcast_agent_runtime_status(
        &self,
        user_id: &str,
        team_id: &str,
        agent: &TeamAgent,
        status: TeamAgentRuntimeStatus,
        error: Option<String>,
    ) {
        TeamEventEmitter::new(team_id.to_owned(), user_id.to_owned(), self.broadcaster.clone())
            .broadcast_agent_runtime_status(agent, status, error);
    }

    /// Register an event loop for an attaching agent.
    ///
    /// Called from `attach_member_runtime` (the single attach path used by
    /// leader cold-start, reconciliation, `add_agent`, `spawn_agent`, and lazy
    /// wakeup) after the agent process warms up, so it gets its own drain loop.
    pub(crate) fn register_event_loop(
        &self,
        session: &Arc<TeamSession>,
        slot_id: &str,
    ) -> Result<bool, EventLoopRegistrationError> {
        let registry = session.event_loops();

        let ctx = AgentLoopContext {
            team_id: session.team_id().to_owned(),
            slot_id: slot_id.to_owned(),
            user_id: session.user_id().to_owned(),
            session: session.clone(),
            scheduler: session.scheduler().clone(),
            mailbox: session.mailbox().clone(),
            turn_port: self.turn_port.clone(),
            registry: registry.clone(),
        };
        match registry.spawn(slot_id, ctx) {
            Ok(()) => {
                info!(
                    team_id = session.team_id(),
                    slot_id,
                    generation = session.generation(),
                    "agent event loop registered"
                );
                Ok(true)
            }
            Err(EventLoopRegistrationError::Duplicate) => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub async fn get_session_user_id(&self, team_id: &str) -> Option<String> {
        self.sessions.get(team_id).map(|e| e.session.user_id().to_owned())
    }

    pub(crate) fn capture_published_session(&self, expected: &TeamSession) -> Option<Arc<TeamSession>> {
        self.sessions
            .get(expected.team_id())
            .and_then(|entry| std::ptr::eq(entry.session.as_ref(), expected).then(|| Arc::clone(&entry.session)))
    }

    /// Run a synchronous side effect only while `expected` is still the
    /// published session. Keeping the map guard alive through `action`
    /// serializes the effect with session removal/replacement.
    pub(crate) fn with_published_session<R>(
        &self,
        expected: &TeamSession,
        action: impl FnOnce(&TeamSession) -> R,
    ) -> Option<R> {
        let entry = self.sessions.get(expected.team_id())?;
        std::ptr::eq(entry.session.as_ref(), expected).then(|| action(&entry.session))
    }

    pub(crate) fn publish_member_runtime_ready_if_current(&self, expected: &TeamSession, agent: &TeamAgent) -> bool {
        self.with_published_session(expected, |_| {
            self.broadcast_agent_runtime_status(
                expected.user_id(),
                expected.team_id(),
                agent,
                TeamAgentRuntimeStatus::Ready,
                None,
            );
        })
        .is_some()
    }

    pub(crate) fn publish_member_runtime_starting_if_current(&self, expected: &TeamSession) -> bool {
        self.with_published_session(expected, |_| {
            self.broadcast_session_status(
                expected.user_id(),
                expected.team_id(),
                TeamSessionStatus::Starting,
                Some(TeamSessionPhase::AttachingAgents),
                |_| {},
            );
        })
        .is_some()
    }

    pub(crate) fn publish_member_runtime_failed_if_current(&self, expected: &TeamSession, reason: &str) -> bool {
        self.with_published_session(expected, |_| {
            self.broadcast_session_status(
                expected.user_id(),
                expected.team_id(),
                TeamSessionStatus::Failed,
                Some(TeamSessionPhase::AttachingAgents),
                |payload| payload.error = Some(reason.to_owned()),
            );
        })
        .is_some()
    }

    pub(crate) async fn refresh_member_runtime_status(&self, expected: &TeamSession) {
        let membership_lock = self
            .add_agent_locks
            .entry(expected.team_id().to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _membership_guard = membership_lock.lock().await;
        let Ok(Some(row)) = self.repo.get_team(expected.user_id(), expected.team_id()).await else {
            return;
        };
        let Ok(team) = Team::from_row(&row) else {
            return;
        };

        // Session-level status is leader-scoped: "Ready = leader ready = team
        // usable" (spec 5.2). It drives the full-screen warmup overlay, which
        // must reflect the leader only (spec 5.4/5.5). Teammate runtimes
        // (dormant/pending/ready/failed) are surfaced per-member via
        // `agentRuntimeStatusChanged` and must NOT flip the session status, or
        // the overlay would resurface on lazy wakeup / add-member and a teammate
        // failure would raise the full-screen failure card.
        let Some(leader) = team.agents.iter().find(|agent| agent.role == TeammateRole::Lead) else {
            // No lead in the roster is a malformed team; bootstrap already
            // reports it. Nothing to publish here.
            return;
        };

        match expected.member_runtimes().snapshot(&leader.slot_id) {
            MemberRuntimeSnapshot::Ready => {
                let _ = self.with_published_session(expected, |_| {
                    self.broadcast_session_status(
                        expected.user_id(),
                        expected.team_id(),
                        TeamSessionStatus::Ready,
                        None,
                        |payload| {
                            payload.server_count = Some(team.agents.len());
                        },
                    );
                });
            }
            MemberRuntimeSnapshot::Failed { failure, .. } => {
                self.publish_member_runtime_failed_if_current(expected, &failure.public_reason);
            }
            // An in-flight leader attach/remove (cold start, repair, retry) is
            // the only case that legitimately raises the overlay again. The lead
            // cannot be removed, so `Removing` is defensive.
            MemberRuntimeSnapshot::Attaching { .. } | MemberRuntimeSnapshot::Removing { .. } => {
                self.publish_member_runtime_starting_if_current(expected);
            }
            // The leader is attached at bootstrap and never dormant in steady
            // state; treat a stray Absent defensively as in-flight rather than
            // prematurely declaring Ready.
            MemberRuntimeSnapshot::Absent => {
                self.publish_member_runtime_starting_if_current(expected);
            }
            MemberRuntimeSnapshot::SessionStopped => {}
        }
    }

    pub async fn get_run_state(&self, user_id: &str, team_id: &str) -> Result<TeamRunStateResponse, TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        let session = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session));
        let Some(session) = session else {
            return Ok(TeamRunStateResponse {
                session_generation: None,
                active_run: None,
                slot_work: Vec::new(),
            });
        };
        let snapshot = session.work_coordinator().snapshot();
        let active_run = session.team_run_manager().current_payload(&snapshot).filter(|run| {
            matches!(
                run.status,
                aionui_api_types::TeamRunStatus::Accepted
                    | aionui_api_types::TeamRunStatus::Running
                    | aionui_api_types::TeamRunStatus::Cancelling
            )
        });
        let slot_work = snapshot.slots.iter().map(TeamRunManager::slot_payload).collect();
        Ok(TeamRunStateResponse {
            session_generation: Some(snapshot.session_generation),
            active_run,
            slot_work,
        })
    }

    pub(crate) async fn project_lead_task_activity(
        &self,
        team_id: &str,
        caller_slot_id: &str,
        task: &TeamTask,
        action: &str,
    ) {
        let Some(session) = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session)) else {
            return;
        };
        let Ok(caller) = session.scheduler().get_agent(caller_slot_id).await else {
            return;
        };
        if caller.role != TeammateRole::Lead {
            return;
        }
        session
            .project_team_system_message(
                caller_slot_id,
                &caller.conversation_id,
                &format!("task:{action}:{}:{}", task.id, task.updated_at),
                &format!(
                    "{action} task {} ({})

{}",
                    task.id, task.status, task.subject
                ),
            )
            .await;
    }

    pub fn get_session_scheduler(&self, team_id: &str) -> Option<Arc<crate::scheduler::TeammateManager>> {
        self.sessions.get(team_id).map(|e| e.session.scheduler().clone())
    }

    pub async fn resolve_team_tool_context(
        &self,
        user_id: &str,
        conversation_id: &str,
    ) -> Result<ResolvedTeamToolContext, TeamToolErrorPayload> {
        let Some(binding_lookup) = self
            .conversation_port
            .lookup_team_binding_by_conversation(conversation_id)
            .await
            .map_err(|error| error_payload(TeamToolErrorCode::RuntimeContextMissing, error.to_string()))?
        else {
            return Err(error_payload(
                TeamToolErrorCode::ConversationNotFound,
                "conversation not found",
            ));
        };

        if binding_lookup.user_id != user_id {
            return Err(error_payload(
                TeamToolErrorCode::PermissionDenied,
                "conversation does not belong to user",
            ));
        }

        let Some(team_id) = binding_lookup.team_id.clone() else {
            return Ok(ResolvedTeamToolContext {
                response: TeamToolContextResponse {
                    in_team: false,
                    conversation_id: conversation_id.to_owned(),
                    team_id: None,
                    team_name: None,
                    slot_id: None,
                    role: None,
                    agent_name: None,
                    transport: None,
                    allowed_tools: Vec::new(),
                },
                context: None,
            });
        };

        let team_row = self
            .repo
            .get_team(user_id, &team_id)
            .await
            .map_err(|error| error_payload(TeamToolErrorCode::RuntimeContextMissing, error.to_string()))?
            .ok_or_else(|| error_payload(TeamToolErrorCode::TeamNotFound, "team not found"))?;

        let binding = TeamSessionBinding {
            team_id: team_id.clone(),
            slot_id: binding_lookup.slot_id,
            role: binding_lookup.role,
            runtime_seed: Default::default(),
            mcp: None,
        };
        let agents: Vec<crate::types::TeamAgent> = serde_json::from_str(&team_row.agents)
            .map_err(|error| error_payload(TeamToolErrorCode::RuntimeContextMissing, error.to_string()))?;
        let agent = agent_for_conversation(&agents, conversation_id, &binding)?;
        let context = crate::tool_executor::TeamToolContext {
            team_id: team_id.clone(),
            caller_slot_id: agent.slot_id.clone(),
            caller_role: agent.role,
            user_id: Some(user_id.to_owned()),
            conversation_id: Some(conversation_id.to_owned()),
            transport: TeamToolTransport::CliAssumed,
        };
        let allowed_tools = aionui_api_types::team_tool_descriptors_for_role(role_to_tool_role(agent.role))
            .into_iter()
            .map(|descriptor| descriptor.name)
            .collect::<Vec<_>>();
        Ok(ResolvedTeamToolContext {
            response: TeamToolContextResponse {
                in_team: true,
                conversation_id: conversation_id.to_owned(),
                team_id: Some(team_id),
                team_name: Some(team_row.name),
                slot_id: Some(agent.slot_id.clone()),
                role: Some(role_to_tool_role(agent.role)),
                agent_name: Some(agent.name.clone()),
                transport: Some(TeamToolTransport::CliAssumed),
                allowed_tools,
            },
            context: Some(context),
        })
    }

    pub async fn execute_team_tool(
        &self,
        context: &crate::tool_executor::TeamToolContext,
        call: TeamToolCall,
    ) -> Result<serde_json::Value, TeamToolErrorPayload> {
        let scheduler = self
            .get_session_scheduler(&context.team_id)
            .ok_or_else(|| error_payload(TeamToolErrorCode::TeamNotFound, "active team session not found"))?;
        execute_with_scheduler(&scheduler, &self.self_ref, context, call).await
    }

    #[cfg(test)]
    fn session_has_slow_monitor(&self, team_id: &str) -> bool {
        self.sessions
            .get(team_id)
            .map(|entry| !entry.slow_monitor_handle.is_finished())
            .unwrap_or(false)
    }

    #[cfg(test)]
    fn session_count_for_test(&self) -> usize {
        self.sessions.len()
    }

    pub async fn stop_session(&self, user_id: &str, team_id: &str) -> Result<(), TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        self.stop_session_unchecked(team_id);
        Ok(())
    }

    pub fn stop_sessions_for_user(&self, user_id: &str) -> usize {
        let team_ids: Vec<String> = self
            .sessions
            .iter()
            .filter(|entry| entry.session.user_id() == user_id)
            .map(|entry| entry.key().clone())
            .collect();
        let stopped = team_ids.len();
        for team_id in team_ids {
            self.stop_session_unchecked(&team_id);
        }
        stopped
    }

    fn stop_session_unchecked(&self, team_id: &str) {
        if let Some((_, entry)) = self.sessions.remove(team_id) {
            entry.slow_monitor_handle.abort();
            entry.session.stop();
        }
    }

    pub async fn cleanup_idle_team_runtime_tasks(
        &self,
        idle_conversation_ids: Vec<String>,
        active_leases: &ActiveLeaseRegistry,
        idle_threshold_ms: TimestampMs,
    ) -> Vec<String> {
        if idle_conversation_ids.is_empty() {
            return Vec::new();
        }

        let idle_conversation_set: HashSet<String> = idle_conversation_ids.iter().cloned().collect();
        let now = now_ms();
        let mut handled_conversations = HashSet::new();
        let mut cleanup_teams = Vec::new();

        for entry in self.sessions.iter() {
            let team_id = entry.key().clone();
            let session = Arc::clone(&entry.session);
            let agents = session.scheduler().list_agents().await;
            let matched_idle_count = agents
                .iter()
                .filter(|agent| idle_conversation_set.contains(&agent.conversation_id))
                .count();
            if matched_idle_count == 0 {
                continue;
            }

            for agent in &agents {
                handled_conversations.insert(agent.conversation_id.clone());
            }

            if session.team_run_manager().current_active_run_id().is_some() {
                debug!(
                    team_id,
                    matched_idle_count, "team idle cleanup skipped because team run is active"
                );
                continue;
            }

            if agents
                .iter()
                .any(|agent| active_leases.active_until(&agent.conversation_id).is_some())
            {
                debug!(
                    team_id,
                    matched_idle_count, "team idle cleanup skipped because at least one member has an active lease"
                );
                continue;
            }

            if !agents.iter().all(|agent| {
                self.task_manager
                    .get_task(&agent.conversation_id)
                    .map(|task| is_idle_collectable_team_member(&task, now, idle_threshold_ms))
                    .unwrap_or(true)
            }) {
                debug!(
                    team_id,
                    matched_idle_count, "team idle cleanup skipped because at least one member runtime task is active"
                );
                continue;
            }

            cleanup_teams.push((team_id, agents, matched_idle_count));
        }

        for (team_id, agents, matched_idle_count) in cleanup_teams {
            info!(
                team_id,
                matched_idle_count,
                member_count = agents.len(),
                "team idle cleanup stopping idle team session"
            );
            info!(team_id, reason = "idle_cleanup", "broadcasting team session stopped");
            if let Some(entry) = self.sessions.get(&team_id) {
                self.broadcast_session_status(
                    entry.session.user_id(),
                    &team_id,
                    TeamSessionStatus::Stopped,
                    None,
                    |_| {},
                );
            }
            self.stop_session_unchecked(&team_id);
            for agent in agents {
                self.task_manager
                    .kill_and_wait(&agent.conversation_id, Some(AgentKillReason::IdleTimeout))
                    .await;
            }
        }

        idle_conversation_ids
            .into_iter()
            .filter(|conversation_id| !handled_conversations.contains(conversation_id))
            .collect()
    }

    pub async fn send_message(
        &self,
        user_id: &str,
        team_id: &str,
        content: &str,
        files: Option<Vec<ChatFileRef>>,
    ) -> Result<TeamRunAckResponse, TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        self.ensure_session_inner(team_id, Some(user_id)).await?;
        let (content, files) = self.resolve_message_attachments(user_id, content, files).await?;
        let session = self.published_session(team_id)?;
        session.send_message(&content, files).await
    }

    pub async fn send_message_to_agent(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
        content: &str,
        files: Option<Vec<ChatFileRef>>,
    ) -> Result<TeamRunAckResponse, TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;
        if team.efficiency_settings.lead_only_chat {
            let target = team
                .agents
                .iter()
                .find(|a| a.slot_id == slot_id)
                .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
            if target.role != TeammateRole::Lead {
                return Err(TeamError::Forbidden(
                    "Direct messages to workers are disabled in Lead-only chat mode; ask the Lead instead.".into(),
                ));
            }
        }
        self.ensure_session_inner(team_id, Some(user_id)).await?;
        let (content, files) = self.resolve_message_attachments(user_id, content, files).await?;
        let session = self.published_session(team_id)?;
        session.send_message_to_agent(slot_id, &content, files).await
    }

    pub async fn interrupt_agent(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
        request: InterruptTeamAgentRequest,
    ) -> Result<TeamInterruptAgentResponse, TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        self.ensure_session_inner(team_id, Some(user_id)).await?;
        let (message, files) = self
            .resolve_message_attachments(user_id, &request.message, request.files)
            .await?;
        self.published_session(team_id)?
            .interrupt_agent_from_user(slot_id, &message, files, request.reason, request.queued_policy)
            .await
    }

    pub(crate) fn published_session(&self, team_id: &str) -> Result<Arc<TeamSession>, TeamError> {
        self.sessions
            .get(team_id)
            .map(|entry| Arc::clone(&entry.session))
            .ok_or_else(|| TeamError::SessionNotFound(team_id.to_owned()))
    }

    pub(crate) async fn clear_worker_cooldowns(
        &self,
        team_id: &str,
        caller: &str,
    ) -> Result<crate::claude_quota::RecoveryReport, TeamError> {
        let session = self.published_session(team_id)?;
        if session.scheduler().get_agent(caller).await?.role != TeammateRole::Lead {
            return Err(TeamError::LeaderOnly("team_clear_worker_cooldowns".into()));
        }
        if session.user_id() != "system_default_user" {
            return Err(TeamError::InvalidRequest(
                "Claude account recovery requires a local desktop session".into(),
            ));
        }
        Ok(session
            .recheck_claude_quota(crate::claude_quota::Scope::Workers, crate::claude_quota::current())
            .await)
    }

    pub(crate) async fn peek_agent_messages(
        &self,
        team_id: &str,
        slot_id: &str,
    ) -> Result<crate::session::AgentInboxPeek, TeamError> {
        self.published_session(team_id)?.peek_agent_messages(slot_id).await
    }

    pub(crate) async fn observe_agent_messages(
        &self,
        team_id: &str,
        slot_id: &str,
        expected_batch_id: &str,
        message_ids: &[String],
    ) -> Result<ObserveMessagesResult, TeamError> {
        self.published_session(team_id)?
            .observe_agent_messages(slot_id, expected_batch_id, message_ids)
            .await
    }

    /// Resolve a send's attachments to absolute paths and re-inline them into
    /// the content (`[[AION_FILES]]` form) at the team send boundary. Atomic;
    /// empty/absent `files` is a no-op needing no project service.
    async fn resolve_message_attachments(
        &self,
        user_id: &str,
        content: &str,
        files: Option<Vec<ChatFileRef>>,
    ) -> Result<(String, Option<Vec<String>>), TeamError> {
        let files = match files {
            Some(files) if !files.is_empty() => files,
            _ => return Ok((content.to_owned(), None)),
        };
        let project = self
            .project_service
            .read()
            .ok()
            .and_then(|guard| guard.clone())
            .ok_or_else(|| {
                TeamError::InvalidRequest("project service unavailable; cannot resolve file attachments".into())
            })?;
        let upload_root = std::env::temp_dir().join("aionui");
        let resolved = project
            .resolve_chat_message(user_id, content, &files, &upload_root)
            .await
            .map_err(|err| TeamError::InvalidRequest(err.to_string()))?;
        Ok((resolved.content, Some(resolved.files)))
    }

    /// Directed retry/wakeup for a single member runtime (dormant or failed),
    /// reusing the one attach path. Backs the send-box "retry start" entry.
    /// `reserve_attach(slot, true)` retries a `Failed` member; a dormant
    /// (`Absent`) member is attached fresh. Non-blocking: the attach runs in
    /// the background and any preserved unread mailbox rows are re-drained by
    /// the member's event loop via `reconcile_mailbox`.
    pub async fn attach_agent_runtime(&self, user_id: &str, team_id: &str, slot_id: &str) -> Result<(), TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        self.ensure_session_inner(team_id, Some(user_id)).await?;
        let session = {
            let entry = self
                .sessions
                .get(team_id)
                .ok_or_else(|| TeamError::SessionNotFound(team_id.into()))?;
            Arc::clone(&entry.session)
        };
        let agent = session.scheduler().get_agent(slot_id).await?;
        let service = self
            .self_ref
            .upgrade()
            .ok_or_else(|| TeamError::InvalidRequest("team service is shutting down".to_owned()))?;
        let reservation = session.member_runtimes().reserve_attach(slot_id, true);
        self.broadcast_agent_runtime_status(user_id, team_id, &agent, TeamAgentRuntimeStatus::Pending, None);
        spawn_attach_agent_process_bg(
            service,
            Arc::clone(&session),
            user_id.to_owned(),
            agent,
            self.task_manager.clone(),
            reservation,
            // Directed user retry: failures surface inline, do not wake the leader.
            false,
        );
        Ok(())
    }

    /// Force-rebuild one team member runtime while preserving its conversation
    /// and resume anchor. This waits for the shared attach path to reach a
    /// terminal outcome so callers only receive success once the runtime is
    /// ready.
    pub async fn restart_agent_runtime(&self, user_id: &str, team_id: &str, slot_id: &str) -> Result<(), TeamError> {
        self.restart_agent_runtime_inner(user_id, team_id, slot_id, false).await
    }

    pub(crate) async fn restart_queued_agent_runtime(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
    ) -> Result<(), TeamError> {
        self.restart_agent_runtime_inner(user_id, team_id, slot_id, true).await
    }

    async fn restart_agent_runtime_inner(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
        allow_queued: bool,
    ) -> Result<(), TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;
        let requested_agent = team
            .agents
            .iter()
            .find(|agent| agent.slot_id == slot_id)
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
        if allow_queued {
            self.ensure_session_inner(team_id, Some(user_id)).await?;
        }
        let session = {
            let entry = self.sessions.get(team_id).ok_or_else(|| TeamError::RuntimeNotReady {
                conversation_id: requested_agent.conversation_id.clone(),
            })?;
            Arc::clone(&entry.session)
        };
        self.restart_in_session(&session, slot_id, allow_queued).await
    }

    // A cooldown recheck runs inside an existing team. It must never start
    // a new session or target a replacement session after shutdown.
    pub(crate) async fn restart_in_session(
        &self,
        expected: &TeamSession,
        slot_id: &str,
        allow_queued: bool,
    ) -> Result<(), TeamError> {
        let team_id = expected.team_id();
        let user_id = expected.user_id();
        let session = self
            .capture_published_session(expected)
            .ok_or_else(|| TeamError::SessionNotFound(team_id.to_owned()))?;
        let agent = session.scheduler().get_agent(slot_id).await?;
        let service = self
            .self_ref
            .upgrade()
            .ok_or_else(|| TeamError::InvalidRequest("team service is shutting down".to_owned()))?;
        let busy_error = || TeamError::MemberBusy {
            team_id: team_id.to_owned(),
            slot_id: slot_id.to_owned(),
            conversation_id: agent.conversation_id.clone(),
        };
        if !allow_queued {
            match session.member_runtimes().snapshot(slot_id) {
                MemberRuntimeSnapshot::Ready => {}
                MemberRuntimeSnapshot::Attaching { .. } => {
                    return Err(TeamError::MemberRuntimeStarting {
                        team_id: team_id.to_owned(),
                        slot_id: slot_id.to_owned(),
                        conversation_id: agent.conversation_id.clone(),
                    });
                }
                MemberRuntimeSnapshot::Removing { .. } => {
                    return Err(TeamError::InvalidRequest(format!(
                        "team member runtime is being removed: {slot_id}"
                    )));
                }
                MemberRuntimeSnapshot::Absent
                | MemberRuntimeSnapshot::Failed { .. }
                | MemberRuntimeSnapshot::SessionStopped => {
                    return Err(TeamError::RuntimeNotReady {
                        conversation_id: agent.conversation_id.clone(),
                    });
                }
            }
        }
        let restart_gate = if allow_queued {
            session.work_coordinator().begin_mcp_runtime_restart(slot_id)
        } else {
            session.work_coordinator().begin_runtime_restart(slot_id)
        }
        .map_err(|rejection| match rejection {
            RuntimeRestartRejection::Busy => busy_error(),
            RuntimeRestartRejection::Removing => {
                TeamError::InvalidRequest(format!("team member runtime is being removed: {slot_id}"))
            }
            RuntimeRestartRejection::SessionStopped => TeamError::SessionNotFound(team_id.to_owned()),
        })?;

        let lease = match session.member_runtimes().reserve_restart(slot_id) {
            ReserveAttach::Start(lease) => lease,
            ReserveAttach::Join(_) | ReserveAttach::AlreadyReady => {
                session.work_coordinator().abort_runtime_restart(slot_id, &restart_gate);
                return Err(busy_error());
            }
            ReserveAttach::Removing(_) => {
                session.work_coordinator().abort_runtime_restart(slot_id, &restart_gate);
                return Err(TeamError::InvalidRequest(format!(
                    "team member runtime is being removed: {slot_id}"
                )));
            }
            ReserveAttach::SessionStopped => {
                session.work_coordinator().abort_runtime_restart(slot_id, &restart_gate);
                return Err(TeamError::SessionNotFound(team_id.to_owned()));
            }
        };

        self.broadcast_agent_runtime_status(user_id, team_id, &agent, TeamAgentRuntimeStatus::Pending, None);
        info!(
            team_id,
            slot_id,
            conversation_id = agent.conversation_id,
            "team member runtime restart requested"
        );
        match attach_member_runtime(
            service,
            Arc::clone(&session),
            user_id.to_owned(),
            agent.clone(),
            self.task_manager.clone(),
            lease,
            false,
        )
        .await
        {
            AttachOutcome::Ready => Ok(()),
            AttachOutcome::Failed(failure) => Err(TeamError::MemberRuntimeFailed {
                team_id: team_id.to_owned(),
                slot_id: slot_id.to_owned(),
                conversation_id: agent.conversation_id,
                public_reason: failure.public_reason,
            }),
            AttachOutcome::Removed => Err(TeamError::AgentNotFound(slot_id.to_owned())),
            AttachOutcome::SessionStopped => Err(TeamError::SessionNotFound(team_id.to_owned())),
        }
    }

    /// Reset one team member's ACP resume anchor and synchronously rebuild its
    /// runtime. Conversation metadata and visible history are deliberately
    /// retained; only the backend thread identity is cleared.
    pub async fn clear_agent_context(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
    ) -> Result<TeamContextResetResponse, TeamError> {
        self.clear_agent_context_inner(user_id, team_id, slot_id).await
    }

    /// MCP calls originate from an already-running team session. Keeping this
    /// variant free of `ensure_session` avoids a recursive async type through
    /// `TeamMcpServer::start` while retaining the same reset orchestration.
    pub(crate) async fn clear_agent_context_in_session(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
    ) -> Result<TeamContextResetResponse, TeamError> {
        self.clear_agent_context_inner(user_id, team_id, slot_id).await
    }

    async fn clear_agent_context_inner(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
    ) -> Result<TeamContextResetResponse, TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;
        let agent = team
            .agents
            .iter()
            .find(|agent| agent.slot_id == slot_id)
            .cloned()
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
        let session = self.sessions.get(team_id).map(|entry| Arc::clone(&entry.session));
        let capability = self
            .context_reset_capability_for_session(user_id, &agent, session.as_deref())
            .await?;
        match capability.availability {
            TeamContextResetAvailability::Ready => {}
            TeamContextResetAvailability::LeaderNotTargetable => {
                return Err(TeamError::ContextResetLeaderNotTargetable {
                    team_id: team_id.to_owned(),
                    slot_id: slot_id.to_owned(),
                    conversation_id: agent.conversation_id,
                });
            }
            TeamContextResetAvailability::Unsupported => {
                return Err(TeamError::MemberUnsupported {
                    team_id: team_id.to_owned(),
                    slot_id: slot_id.to_owned(),
                    conversation_id: agent.conversation_id,
                    backend: agent.backend,
                });
            }
            availability => {
                return Err(TeamError::ContextResetUnavailable {
                    team_id: team_id.to_owned(),
                    slot_id: slot_id.to_owned(),
                    conversation_id: agent.conversation_id,
                    availability,
                });
            }
        }
        let session = session.ok_or_else(|| TeamError::ContextResetUnavailable {
            team_id: team_id.to_owned(),
            slot_id: slot_id.to_owned(),
            conversation_id: agent.conversation_id.clone(),
            availability: TeamContextResetAvailability::SessionStopped,
        })?;
        let service = self
            .self_ref
            .upgrade()
            .ok_or_else(|| TeamError::InvalidRequest("team service is shutting down".to_owned()))?;
        let busy_error = || TeamError::MemberBusy {
            team_id: team_id.to_owned(),
            slot_id: slot_id.to_owned(),
            conversation_id: agent.conversation_id.clone(),
        };
        let restart_gate = session
            .work_coordinator()
            .begin_runtime_restart(slot_id)
            .map_err(|rejection| match rejection {
                RuntimeRestartRejection::Busy => busy_error(),
                RuntimeRestartRejection::Removing => TeamError::ContextResetUnavailable {
                    team_id: team_id.to_owned(),
                    slot_id: slot_id.to_owned(),
                    conversation_id: agent.conversation_id.clone(),
                    availability: TeamContextResetAvailability::Removing,
                },
                RuntimeRestartRejection::SessionStopped => TeamError::ContextResetUnavailable {
                    team_id: team_id.to_owned(),
                    slot_id: slot_id.to_owned(),
                    conversation_id: agent.conversation_id.clone(),
                    availability: TeamContextResetAvailability::SessionStopped,
                },
            })?;

        let preserved_unread_count = match session.mailbox().peek_unread(team_id, slot_id).await {
            Ok(messages) => messages.len(),
            Err(error) => {
                session.work_coordinator().abort_runtime_restart(slot_id, &restart_gate);
                return Err(error);
            }
        };

        let lease = match session.member_runtimes().reserve_restart(slot_id) {
            ReserveAttach::Start(lease) => lease,
            ReserveAttach::Join(_) | ReserveAttach::AlreadyReady => {
                session.work_coordinator().abort_runtime_restart(slot_id, &restart_gate);
                return Err(busy_error());
            }
            ReserveAttach::Removing(_) => {
                session.work_coordinator().abort_runtime_restart(slot_id, &restart_gate);
                return Err(TeamError::ContextResetUnavailable {
                    team_id: team_id.to_owned(),
                    slot_id: slot_id.to_owned(),
                    conversation_id: agent.conversation_id.clone(),
                    availability: TeamContextResetAvailability::Removing,
                });
            }
            ReserveAttach::SessionStopped => {
                session.work_coordinator().abort_runtime_restart(slot_id, &restart_gate);
                return Err(TeamError::ContextResetUnavailable {
                    team_id: team_id.to_owned(),
                    slot_id: slot_id.to_owned(),
                    conversation_id: agent.conversation_id.clone(),
                    availability: TeamContextResetAvailability::SessionStopped,
                });
            }
        };
        let operation_id = lease.operation_id();

        self.broadcast_agent_runtime_status(user_id, team_id, &agent, TeamAgentRuntimeStatus::Pending, None);
        info!(
            team_id,
            slot_id,
            conversation_id = agent.conversation_id,
            operation_id,
            preserved_unread_count,
            "team member context reset requested"
        );
        self.task_manager
            .kill_and_wait(&agent.conversation_id, Some(AgentKillReason::TeamContextReset))
            .await;
        let cleared = match self
            .conversation_port
            .clear_context_anchor(user_id, &agent.conversation_id)
            .await
        {
            Ok(cleared) => cleared,
            Err(error) => {
                let recovery = attach_member_runtime_after_kill(
                    Arc::clone(&service),
                    Arc::clone(&session),
                    user_id.to_owned(),
                    agent.clone(),
                    self.task_manager.clone(),
                    lease,
                    false,
                )
                .await;
                warn!(
                    team_id,
                    slot_id,
                    conversation_id = agent.conversation_id,
                    operation_id,
                    recovery_ready = matches!(recovery, AttachOutcome::Ready),
                    error = %error,
                    "team member context reset failed before anchor clear"
                );
                return Err(error);
            }
        };
        if !cleared {
            let recovery = attach_member_runtime_after_kill(
                Arc::clone(&service),
                Arc::clone(&session),
                user_id.to_owned(),
                agent.clone(),
                self.task_manager.clone(),
                lease,
                false,
            )
            .await;
            let runtime_status = if matches!(recovery, AttachOutcome::Ready) {
                TeamContextResetRuntimeStatus::Ready
            } else {
                TeamContextResetRuntimeStatus::Failed
            };
            warn!(
                team_id,
                slot_id,
                conversation_id = agent.conversation_id,
                operation_id,
                preserved_unread_count,
                runtime_ready = runtime_status == TeamContextResetRuntimeStatus::Ready,
                "team member context reset was not applied"
            );
            return Ok(TeamContextResetResponse {
                reset_status: TeamContextResetStatus::NotApplied,
                runtime_status,
                preserved_unread_count,
            });
        }

        info!(
            team_id,
            slot_id,
            conversation_id = agent.conversation_id,
            operation_id,
            preserved_unread_count,
            "team member context reset anchor cleared"
        );
        session.clear_wake_board_snapshot(slot_id);
        session.clear_delivery_failure_notified(slot_id);
        let role_prompt_error = session.scheduler().require_role_prompt(slot_id).await.err();
        if let Some(error) = &role_prompt_error {
            warn!(
                team_id,
                slot_id,
                conversation_id = agent.conversation_id,
                operation_id,
                error = %error,
                "team member context reset could not schedule role prompt reinjection"
            );
        }

        let attach_outcome = attach_member_runtime_after_kill(
            service,
            Arc::clone(&session),
            user_id.to_owned(),
            agent.clone(),
            self.task_manager.clone(),
            lease,
            false,
        )
        .await;
        let runtime_status = if role_prompt_error.is_none() && matches!(attach_outcome, AttachOutcome::Ready) {
            TeamContextResetRuntimeStatus::Ready
        } else {
            TeamContextResetRuntimeStatus::Failed
        };
        if let Err(error) = session.project_context_reset_notice(slot_id, runtime_status).await {
            warn!(
                team_id,
                slot_id,
                conversation_id = agent.conversation_id,
                operation_id,
                error = %error,
                "team member context reset notice projection failed"
            );
        }
        if runtime_status == TeamContextResetRuntimeStatus::Ready {
            info!(
                team_id,
                slot_id,
                conversation_id = agent.conversation_id,
                operation_id,
                preserved_unread_count,
                "team member context reset completed"
            );
        } else {
            warn!(
                team_id,
                slot_id,
                conversation_id = agent.conversation_id,
                operation_id,
                preserved_unread_count,
                "team member context reset completed but runtime attach failed"
            );
        }
        Ok(TeamContextResetResponse {
            reset_status: TeamContextResetStatus::Completed,
            runtime_status,
            preserved_unread_count,
        })
    }

    pub async fn cancel_run(
        &self,
        user_id: &str,
        team_id: &str,
        team_run_id: &str,
        target_slot_id: Option<String>,
        reason: Option<String>,
    ) -> Result<(), TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        self.ensure_session_inner(team_id, Some(user_id)).await?;
        let session = {
            let entry = self
                .sessions
                .get(team_id)
                .ok_or_else(|| TeamError::SessionNotFound(team_id.into()))?;
            Arc::clone(&entry.session)
        };
        session.cancel_run(team_run_id, target_slot_id, reason).await
    }

    pub async fn cancel_child_turn(
        &self,
        user_id: &str,
        team_id: &str,
        team_run_id: &str,
        slot_id: &str,
        reason: Option<String>,
    ) -> Result<(), TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        self.ensure_session_inner(team_id, Some(user_id)).await?;
        let session = {
            let entry = self
                .sessions
                .get(team_id)
                .ok_or_else(|| TeamError::SessionNotFound(team_id.into()))?;
            Arc::clone(&entry.session)
        };
        session.cancel_child_turn(team_run_id, slot_id, reason).await
    }

    pub async fn pause_slot_work(
        &self,
        user_id: &str,
        team_id: &str,
        team_run_id: &str,
        slot_id: &str,
        reason: Option<String>,
    ) -> Result<(), TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        self.ensure_session_inner(team_id, Some(user_id)).await?;
        let session = {
            let entry = self
                .sessions
                .get(team_id)
                .ok_or_else(|| TeamError::SessionNotFound(team_id.into()))?;
            Arc::clone(&entry.session)
        };
        session.pause_slot_work(team_run_id, slot_id, reason).await
    }

    pub async fn set_session_mode(&self, user_id: &str, team_id: &str, mode: &str) -> Result<(), TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;
        if let Some(starting_member) = team
            .agents
            .iter()
            .find(|agent| self.member_runtime_is_starting(team_id, &agent.slot_id))
        {
            return Err(Self::member_runtime_starting_error(team_id, starting_member));
        }
        let provisioner = self.provisioner();
        self.repo
            .update_team(
                user_id,
                team_id,
                &UpdateTeamParams {
                    session_mode: Some(mode.to_owned()),
                    ..Default::default()
                },
            )
            .await?;

        for agent in &team.agents {
            let mode_applied = match self.task_manager.get_task(&agent.conversation_id) {
                Some(instance) => match set_active_agent_session_mode(&instance, mode).await {
                    Ok(()) => true,
                    Err(e) => {
                        warn!(
                            team_id,
                            slot_id = %agent.slot_id,
                            conversation_id = %agent.conversation_id,
                            error = %e,
                            "failed to set session mode on agent"
                        );
                        false
                    }
                },
                None => true,
            };
            if mode_applied && let Err(e) = provisioner.update_session_mode_seed(agent, mode).await {
                warn!(
                    team_id,
                    slot_id = %agent.slot_id,
                    conversation_id = %agent.conversation_id,
                    error = %e,
                    "failed to persist team session mode seed"
                );
            }
        }

        Ok(())
    }

    pub async fn send_agent_message_from_agent(
        &self,
        team_id: &str,
        from_slot_id: &str,
        to_slot_id: &str,
        content: &str,
        files: Option<Vec<String>>,
    ) -> Result<AgentMessageQueueResult, TeamError> {
        let session = {
            let entry = self
                .sessions
                .get(team_id)
                .ok_or_else(|| TeamError::SessionNotFound(team_id.into()))?;
            Arc::clone(&entry.session)
        };
        session
            .send_agent_message_from_agent(from_slot_id, to_slot_id, content, files)
            .await
    }

    pub async fn interrupt_agent_from_agent(
        &self,
        team_id: &str,
        from_slot_id: &str,
        to_slot_id: &str,
        message: &str,
        files: Option<Vec<String>>,
        reason: Option<String>,
    ) -> Result<TeamInterruptAgentResponse, TeamError> {
        self.published_session(team_id)?
            .interrupt_agent_from_agent(from_slot_id, to_slot_id, message, files, reason)
            .await
    }

    pub async fn shutdown_agent_in_session(
        &self,
        team_id: &str,
        caller_slot_id: &str,
        target_slot_id: &str,
        reason: Option<String>,
    ) -> Result<(), TeamError> {
        let session = {
            let entry = self
                .sessions
                .get(team_id)
                .ok_or_else(|| TeamError::SessionNotFound(team_id.into()))?;
            Arc::clone(&entry.session)
        };
        session.shutdown_agent(caller_slot_id, target_slot_id, reason).await
    }

    pub(crate) async fn wake_leader_after_recovery_message(
        &self,
        team_id: &str,
        source_slot_id: &str,
        source: WorkSource,
    ) -> Result<(), TeamError> {
        let entry = self
            .sessions
            .get(team_id)
            .ok_or_else(|| TeamError::SessionNotFound(team_id.into()))?;
        entry
            .session
            .wake_leader_after_recovery_message(source_slot_id, source)
            .await
    }

    // -----------------------------------------------------------------------
    // M2–M4 Team Efficiency Orchestration APIs
    // -----------------------------------------------------------------------

    /// Blocks new work on a member and reserves its runtime for a rebuild, using
    /// the same guard pair as `clear_agent_context` (restart gate + runtime
    /// lease), so no turn can start between the "is it idle?" check and the kill.
    ///
    /// Queued mail is allowed: it stays in the mailbox and is delivered to the
    /// rebuilt runtime. With `force_now`, an in-flight turn is cancelled first and
    /// this waits (bounded) for it to wind down. On error nothing has changed.
    async fn gate_member_rebuild(
        &self,
        user_id: &str,
        team_id: &str,
        session: &TeamSession,
        agent: &TeamAgent,
        force_now: bool,
        cancel_reason: &'static str,
    ) -> Result<(RuntimeRestartGate, AttachLease), TeamError> {
        const FORCE_REBUILD_WAIT: std::time::Duration = std::time::Duration::from_secs(15);
        let slot_id = agent.slot_id.as_str();
        let busy_error = || TeamError::MemberBusy {
            team_id: team_id.to_owned(),
            slot_id: slot_id.to_owned(),
            conversation_id: agent.conversation_id.clone(),
        };
        let removing_error = || TeamError::InvalidRequest(format!("team member runtime is being removed: {slot_id}"));

        let deadline = tokio::time::Instant::now() + FORCE_REBUILD_WAIT;
        let mut cancel_sent = false;
        let gate = loop {
            // Queued work may stay queued (it survives the rebuild); only an
            // active turn blocks the gate.
            match session.work_coordinator().begin_mcp_runtime_restart(slot_id) {
                Ok(gate) => break gate,
                Err(RuntimeRestartRejection::Busy) if force_now && tokio::time::Instant::now() < deadline => {
                    if !cancel_sent
                        && let Some(snapshot) = session.work_coordinator().slot_snapshot(slot_id)
                        && let Some(batch) = snapshot.active_batch
                    {
                        cancel_sent = true;
                        if let Some(turn_id) = snapshot.active_turn_id {
                            let _ = self
                                .cancellation_port
                                .cancel_agent_turn(user_id, &agent.conversation_id, &turn_id)
                                .await;
                        }
                        session.work_coordinator().cancel_batch(&batch, cancel_reason);
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                Err(RuntimeRestartRejection::Busy) => return Err(busy_error()),
                Err(RuntimeRestartRejection::Removing) => return Err(removing_error()),
                Err(RuntimeRestartRejection::SessionStopped) => {
                    return Err(TeamError::SessionNotFound(team_id.to_owned()));
                }
            }
        };

        let lease = match session.member_runtimes().reserve_restart(slot_id) {
            ReserveAttach::Start(lease) => lease,
            ReserveAttach::Join(_) | ReserveAttach::AlreadyReady => {
                session.work_coordinator().abort_runtime_restart(slot_id, &gate);
                return Err(busy_error());
            }
            ReserveAttach::Removing(_) => {
                session.work_coordinator().abort_runtime_restart(slot_id, &gate);
                return Err(removing_error());
            }
            ReserveAttach::SessionStopped => {
                session.work_coordinator().abort_runtime_restart(slot_id, &gate);
                return Err(TeamError::SessionNotFound(team_id.to_owned()));
            }
        };
        Ok((gate, lease))
    }

    /// Rejects members whose backend cannot drop its resume anchor (context
    /// reset is ACP-only). Rotating such a member would kill and restart it but
    /// replay the same history, so it is refused instead.
    async fn require_context_reset_support(
        &self,
        user_id: &str,
        team_id: &str,
        agent: &TeamAgent,
    ) -> Result<(), TeamError> {
        if self
            .conversation_port
            .supports_context_reset(user_id, &agent.conversation_id)
            .await?
        {
            return Ok(());
        }
        Err(TeamError::MemberUnsupported {
            team_id: team_id.to_owned(),
            slot_id: agent.slot_id.clone(),
            conversation_id: agent.conversation_id.clone(),
            backend: agent.backend.clone(),
        })
    }

    /// Phase 2.2: Save a clean `state.md` handoff for a member, archive the
    /// previous handoff, clear the backend context anchor, and restart the
    /// member runtime cleanly.
    ///
    /// The Lead can be rotated here only by an explicit user request; automatic
    /// context-budget rotation never targets the Lead (see
    /// [`Self::trigger_auto_handoff`]).
    pub async fn handoff_agent(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
        req: aionui_api_types::TeamHandoffRequest,
    ) -> Result<aionui_api_types::TeamHandoffResponse, TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;
        let agent = team
            .agents
            .iter()
            .find(|a| a.slot_id == slot_id)
            .cloned()
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
        self.require_context_reset_support(user_id, team_id, &agent).await?;

        let tasks = self
            .repo
            .list_tasks(user_id, team_id)
            .await?
            .into_iter()
            .filter_map(|row| TeamTask::from_row(&row).ok())
            .collect::<Vec<_>>();
        let recent_messages = self
            .repo
            .list_messages_by_team(team_id, 50)
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|m| m.to_agent_id == slot_id)
            .filter_map(|row| crate::types::MailboxMessage::from_row(&row))
            .collect::<Vec<_>>();
        let reason = req.reason.as_deref().unwrap_or("manual_handoff");
        let markdown = crate::state_files::render_handoff_state_md(
            &team.name,
            &team.workspace,
            team_id,
            &agent,
            &tasks,
            &recent_messages,
            reason,
            req.summary.as_deref(),
        );

        let session = self.sessions.get(team_id).map(|e| Arc::clone(&e.session));
        // Gate before touching anything so a failure leaves the member as it was.
        let rebuild = match session.as_deref() {
            Some(sess) => Some(
                self.gate_member_rebuild(user_id, team_id, sess, &agent, req.force_now, "handoff_force_now")
                    .await?,
            ),
            None => None,
        };

        let (state_path, archived_path) =
            match crate::state_files::write_member_state_md(&team.workspace, team_id, slot_id, &markdown) {
                Ok(paths) => paths,
                Err(error) => {
                    if let (Some(sess), Some((gate, _))) = (session.as_deref(), rebuild.as_ref()) {
                        sess.work_coordinator().abort_runtime_restart(slot_id, gate);
                    }
                    return Err(TeamError::InvalidRequest(format!("failed to write state.md: {error}")));
                }
            };
        let state_path_str = state_path.to_string_lossy().into_owned();
        let archived_path_str = archived_path.map(|p| p.to_string_lossy().into_owned());

        self.task_manager
            .kill_and_wait(&agent.conversation_id, Some(AgentKillReason::TeamContextReset))
            .await;
        let anchor_result = self
            .conversation_port
            .clear_context_anchor(user_id, &agent.conversation_id)
            .await;

        let mut runtime_status = TeamContextResetRuntimeStatus::Ready;
        let mut session_rotated = false;
        if let (Some(sess), Some((_gate, lease))) = (session, rebuild) {
            if matches!(anchor_result, Ok(true)) {
                sess.clear_wake_board_snapshot(slot_id);
                sess.clear_delivery_failure_notified(slot_id);
                sess.clear_task_session_fingerprint(slot_id);
                sess.set_pending_handoff_state(slot_id, markdown);
                let _ = sess.scheduler().require_role_prompt(slot_id).await;
                session_rotated = true;
            }

            // Always re-attach: the runtime was killed above, and the lease is
            // what lifts the restart gate again.
            if let Some(service) = self.self_ref.upgrade() {
                self.broadcast_agent_runtime_status(user_id, team_id, &agent, TeamAgentRuntimeStatus::Pending, None);
                let outcome = attach_member_runtime_after_kill(
                    service,
                    Arc::clone(&sess),
                    user_id.to_owned(),
                    agent.clone(),
                    self.task_manager.clone(),
                    lease,
                    false,
                )
                .await;
                if !matches!(outcome, AttachOutcome::Ready) {
                    runtime_status = TeamContextResetRuntimeStatus::Failed;
                }
            } else {
                runtime_status = TeamContextResetRuntimeStatus::Failed;
            }
            if session_rotated {
                let _ = sess
                    .project_team_system_divider(
                        slot_id,
                        format!("Context rotated for {} · handoff saved to {state_path_str}", agent.name),
                    )
                    .await;
            }
        }

        match anchor_result {
            Err(error) => {
                warn!(team_id, slot_id, %error, "team member handoff could not clear the context anchor");
                return Err(error);
            }
            Ok(false) => {
                warn!(team_id, slot_id, "team member handoff did not clear the context anchor");
                return Err(TeamError::InvalidRequest(
                    "handoff saved, but the member's context could not be cleared".into(),
                ));
            }
            Ok(true) => {}
        }

        info!(
            team_id,
            slot_id,
            reason,
            state_path = %state_path_str,
            archived_path = ?archived_path_str,
            "team member handoff rotation completed"
        );
        Ok(aionui_api_types::TeamHandoffResponse {
            team_id: team_id.to_owned(),
            slot_id: slot_id.to_owned(),
            state_path: state_path_str,
            archived_path: archived_path_str,
            session_rotated,
            runtime_status,
        })
    }

    /// Background trigger called by the event loop when a slot crosses its
    /// configured context budget threshold (Phase 2.2).
    ///
    /// Never rotates the Lead: its context is the user's conversation, and the
    /// existing context-reset path deliberately refuses to target it. Members
    /// that cannot reset context, or that picked up new work in the meantime,
    /// are skipped quietly; the check runs again at their next turn end.
    pub(crate) async fn trigger_auto_handoff(
        &self,
        team_id: &str,
        slot_id: &str,
        reason: &str,
    ) -> Result<(), TeamError> {
        let user_id = self.team_owner_user_id(team_id).await?;
        let team = self.load_owned_team(&user_id, team_id).await?;
        let Some(agent) = team.agents.iter().find(|a| a.slot_id == slot_id) else {
            return Ok(());
        };
        if agent.role == TeammateRole::Lead {
            return Ok(());
        }
        if !self
            .conversation_port
            .supports_context_reset(&user_id, &agent.conversation_id)
            .await?
        {
            debug!(
                team_id,
                slot_id, "automatic handoff skipped: backend cannot reset context"
            );
            return Ok(());
        }
        match self
            .handoff_agent(
                &user_id,
                team_id,
                slot_id,
                aionui_api_types::TeamHandoffRequest {
                    reason: Some(reason.to_owned()),
                    summary: None,
                    force_now: false,
                },
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(TeamError::MemberBusy { .. }) => {
                debug!(team_id, slot_id, "automatic handoff deferred: member started new work");
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    /// Phase 2.1: Reset a worker's backend context anchor between tasks so
    /// unrelated task histories don't bleed across task boundaries.
    ///
    /// Runs inside the worker's own event loop just before its next turn, so no
    /// other turn can start on the slot meanwhile. Skips the Lead and backends
    /// that cannot reset context (killing those would only replay the history).
    pub(crate) async fn reset_worker_context_for_new_task(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
    ) -> Result<(), TeamError> {
        let session = self.published_session(team_id)?;
        let agent = session.scheduler().get_agent(slot_id).await?;
        if agent.role == TeammateRole::Lead {
            return Ok(());
        }
        if !self
            .conversation_port
            .supports_context_reset(user_id, &agent.conversation_id)
            .await?
        {
            debug!(
                team_id,
                slot_id, "task-scoped reset skipped: backend cannot reset context"
            );
            return Ok(());
        }
        self.task_manager
            .kill_and_wait(&agent.conversation_id, Some(AgentKillReason::TeamContextReset))
            .await;
        let _ = self
            .conversation_port
            .clear_context_anchor(user_id, &agent.conversation_id)
            .await;
        session.clear_wake_board_snapshot(slot_id);
        let _ = session.scheduler().require_role_prompt(slot_id).await;
        self.conversation_port
            .warmup_agent_process(user_id, &agent.conversation_id, &self.task_manager)
            .await?;
        info!(team_id, slot_id, "task-scoped worker session reset completed");
        Ok(())
    }

    /// Phase 2.3: Persist a task's full markdown report to `.aionui-team/<team>/tasks/<id>/result.md`.
    pub(crate) async fn write_task_result(
        &self,
        team_id: &str,
        task_id: &str,
        markdown: &str,
    ) -> Result<String, TeamError> {
        let user_id = self.team_owner_user_id(team_id).await?;
        let team = self.load_owned_team(&user_id, team_id).await?;
        let _ = crate::state_files::write_task_result_md(&team.workspace, team_id, task_id, markdown)
            .map_err(|e| TeamError::InvalidRequest(format!("failed to write result.md: {e}")))?;
        Ok(crate::state_files::task_result_rel_path(team_id, task_id))
    }

    /// Phase 2.3 / 6.7: Read a task's `result.md` file for the task detail drawer.
    pub async fn get_task_result(
        &self,
        user_id: &str,
        team_id: &str,
        task_id: &str,
    ) -> Result<aionui_api_types::TeamTaskResultResponse, TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;
        let task_row = self
            .repo
            .find_task_by_id(user_id, team_id, task_id)
            .await?
            .ok_or_else(|| TeamError::TaskNotFound(task_id.to_owned()))?;
        let rel_path = task_row
            .result_path
            .unwrap_or_else(|| crate::state_files::task_result_rel_path(team_id, task_id));
        let content = crate::state_files::read_task_result_md(&team.workspace, team_id, task_id);
        Ok(aionui_api_types::TeamTaskResultResponse {
            team_id: team_id.to_owned(),
            task_id: task_id.to_owned(),
            result_path: rel_path,
            exists: content.is_some(),
            content,
        })
    }

    /// Phase 3.3: Launch a background build/test/lint check under an optional
    /// named exclusive resource lock; wakes ONLY the calling slot on finish.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn run_team_check(
        &self,
        team_id: &str,
        caller_slot_id: &str,
        command: String,
        label: Option<String>,
        verify_task_id: Option<String>,
        cwd: Option<String>,
        exclusive_resource: Option<String>,
        timeout_secs: Option<u64>,
        tail_lines: Option<usize>,
    ) -> Result<serde_json::Value, TeamError> {
        let session = self.published_session(team_id)?;
        // Protect queued checks too, before changing any verification state.
        #[cfg(windows)]
        let update_guard = update_guard::acquire()?;
        let locks = Arc::clone(session.resource_locks());
        let session_weak = Arc::downgrade(&session);
        let slot_for_cb = caller_slot_id.to_owned();
        let verification = if let Some(id) = verify_task_id.as_deref() {
            if cwd.is_some() || !Self::auto_dispatch_enabled(&session) || session.orchestration.checking(caller_slot_id)
            {
                return Err(TeamError::InvalidRequest(
                    "Snapshot verification requires active auto-dispatch, no cwd and no attached checks".into(),
                ));
            }
            let check = session
                .task_board()
                .begin_verification(team_id, id, caller_slot_id, session.team_workspace())
                .await?;
            Some(Arc::new(check))
        } else {
            None
        };
        let cwd = verification.as_ref().map(|v| v.cwd()).or(cwd);
        let req = crate::check_runner::RunCheckRequest {
            team_id: team_id.to_owned(),
            workspace: session.team_workspace().to_owned(),
            slot_id: caller_slot_id.to_owned(),
            command,
            cwd,
            label,
            tail_lines: tail_lines
                .unwrap_or(crate::check_runner::DEFAULT_CHECK_TAIL_LINES)
                .clamp(10, 400),
            timeout_secs: timeout_secs
                .unwrap_or(crate::check_runner::DEFAULT_CHECK_TIMEOUT_SECS)
                .clamp(5, 1800),
            exclusive_resource,
        };
        // Detached verification may overlap an unrelated turn. It is visible in
        // telemetry without reserving a worker for the dispatcher.
        let check_key = if verification.is_some() {
            format!("verification/{}", generate_id())
        } else {
            generate_id()
        };
        let task_id = verify_task_id.clone().or_else(|| {
            session
                .work_coordinator()
                .slot_snapshot(caller_slot_id)
                .and_then(|s| s.active_task_id)
        });
        session.orchestration.register_check(
            check_key.clone(),
            caller_slot_id,
            task_id,
            &req.command,
            req.exclusive_resource.as_deref(),
        );
        let start_session = session_weak.clone();
        let start_key = check_key.clone();
        let wait_repo = self.repo.clone();
        let wait_slot = caller_slot_id.to_string();
        let wait_resource = req.exclusive_resource.clone();
        let on_start = move |waited| {
            if let Some(sess) = start_session.upgrade() {
                if let (Some((start, end)), Some(resource)) = (waited, wait_resource) {
                    let team = sess.team_id().to_string();
                    let user = sess.user_id().to_string();
                    tokio::spawn(async move {
                        if let Err(error) = wait_repo
                            .record_lock_wait(
                                &user,
                                &team,
                                &wait_slot,
                                &resource.trim().to_ascii_lowercase(),
                                start,
                                end,
                            )
                            .await
                        {
                            warn!(%error,"resource timing skipped");
                        }
                    });
                }
                sess.orchestration.start_check(&start_key);
            }
        };
        let on_complete: crate::check_runner::CheckCompletionCallback = Arc::new(move |completion| {
            let check_key = check_key.clone();
            let verification = verification.clone();
            let session_weak = session_weak.clone();
            let slot_id = slot_for_cb.clone();
            Box::pin(async move {
                let Some(sess) = session_weak.upgrade() else {
                    return;
                };
                if let Some(check) = verification {
                    sess.orchestration.verification_checks.remove(&check_key);
                    let id = check.id().to_owned();
                    let outcome = sess.task_board().finish_verification(check, &completion).await;
                    let note = match outcome {
                        Ok(Some(task)) => {
                            if task.status == crate::types::TaskStatus::Completed
                                && !task.blocks.is_empty()
                                && let Some(service) = sess.service_upgrade()
                                && let Ok(tasks) = sess.scheduler().list_tasks().await
                            {
                                let sender = sess
                                    .scheduler()
                                    .find_lead_slot_id()
                                    .await
                                    .unwrap_or_else(|| slot_id.clone());
                                for downstream in tasks.iter().filter(|t| task.blocks.contains(&t.id)) {
                                    crate::mcp::server::maybe_notify_task_owner(
                                        sess.scheduler(),
                                        &Arc::downgrade(&service),
                                        sess.team_id(),
                                        &sender,
                                        downstream,
                                        "unblock",
                                    )
                                    .await;
                                }
                            }
                            format!(
                                "Task {id}: {}. Check {}. See {}. Escalated repairs require Lead review before reassignment.",
                                task.verification().unwrap_or("updated"),
                                completion.check_id,
                                completion.log_path.display()
                            )
                        }
                        Ok(None) => format!("Task {id} changed. Ignored stale verification {}.", completion.check_id),
                        Err(e) => format!("Task {id} verification could not be recorded. Lead review required: {e}"),
                    };
                    sess.orchestration.note(format!("verification/{id}"), note);
                    if let Some(service) = sess.service_upgrade() {
                        let _ = service.try_auto_dispatch_team(sess.team_id()).await;
                    }
                    return;
                }
                sess.orchestration.checks.remove(&check_key);
                let body = crate::check_runner::format_check_completion_message(&completion);
                let summary = format!(
                    "Check {} {} ({} ms)",
                    completion.check_id,
                    if completion.timed_out {
                        "timed out"
                    } else if completion.exit_code == Some(0) {
                        "passed"
                    } else {
                        "failed"
                    },
                    completion.duration_ms
                );
                if let Err(error) = sess.enqueue_check_completion(&slot_id, &body, &summary).await {
                    warn!(
                        slot_id = %slot_id,
                        check_id = %completion.check_id,
                        %error,
                        "failed to deliver team_run_check completion to caller slot"
                    );
                }
                if sess.scheduler().find_lead_slot_id().await.as_deref() != Some(&slot_id) {
                    sess.orchestration
                        .note(format!("check/{}", completion.check_id), format!("{slot_id} {summary}"));
                }
                if let Some(service) = sess.service_upgrade() {
                    let _ = service.try_auto_dispatch_team(sess.team_id()).await;
                }
            })
        });
        #[cfg(windows)]
        let on_complete = update_guard::protect_completion(update_guard, on_complete);
        let started = crate::check_runner::spawn_tracked_check(req, locks, on_start, on_complete);
        Ok(serde_json::json!({
            "status": "running",
            "check_id": started.check_id,
            "verify_task_id": verify_task_id,
            "log_path": started.log_path.to_string_lossy(),
            "exclusive_resource": started.exclusive_resource,
        }))
    }

    /// Applies a role template's routed model and reasoning effort to the
    /// worker an auto-dispatched task is about to wake.
    ///
    /// Best-effort: the task is still delivered when this fails. The model is
    /// only switched to one the worker's backend actually offers (see
    /// [`crate::dispatcher::choose_routed_model`]), and effort only to an exact
    /// thought-level choice, so a Claude template entry never lands on a Codex
    /// worker. Both go through the same path as the member's model menu, so
    /// the live runtime switches and the roster is persisted.
    async fn apply_routed_worker_settings(
        &self,
        user_id: &str,
        team_id: &str,
        agent: &TeamAgent,
        assignment: &crate::dispatcher::DispatchAssignment,
    ) {
        use crate::dispatcher::{choose_routed_effort, choose_routed_model};

        if assignment.routed_models.is_empty() && assignment.routed_effort.is_none() {
            return;
        }
        // A worker that is still starting refuses config reads and preference
        // writes, so routing it now would be dropped and the runtime would come
        // up on its old model. Give the start a bounded moment to finish.
        let start_wait = std::time::Instant::now();
        while self.member_runtime_is_starting(team_id, &agent.slot_id)
            && start_wait.elapsed() < ROUTED_SETTINGS_START_WAIT
        {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
        let conversation_id = agent.conversation_id.as_str();
        let mut options = match self
            .get_conversation_config_options(user_id, team_id, conversation_id)
            .await
        {
            Ok(response) => response.config_options,
            Err(error) => {
                debug!(team_id, slot_id = %agent.slot_id, %error, "routed settings: worker config options unavailable");
                Vec::new()
            }
        };

        let model_option = options
            .iter()
            .find(|option| option.category.as_deref() == Some("model") || option.id == "model")
            .cloned();
        let offered_models: Option<Vec<String>> = model_option
            .as_ref()
            .map(|option| {
                option
                    .options
                    .iter()
                    .map(|choice| choice.value.clone())
                    .collect::<Vec<_>>()
            })
            .filter(|models| !models.is_empty());
        if let Some(model) = choose_routed_model(&assignment.routed_models, offered_models.as_deref()) {
            let current = model_option
                .as_ref()
                .and_then(|option| option.current_value.as_deref())
                .unwrap_or(agent.model.as_str());
            if current != model {
                match model_option.as_ref() {
                    Some(option) => {
                        let request = SetConfigOptionRequest {
                            value: model.to_owned(),
                        };
                        match self
                            .set_conversation_config_option(user_id, team_id, conversation_id, &option.id, request)
                            .await
                        {
                            // A model switch can change the thought-level choices.
                            Ok(response) => {
                                if let Some(updated) = response.config_options {
                                    options = updated;
                                }
                            }
                            Err(error) => {
                                warn!(team_id, slot_id = %agent.slot_id, model, %error, "routed model switch failed");
                            }
                        }
                    }
                    // No live model option (runtime not up yet): persist so the
                    // next start uses it. Only provider-scoped entries reach here.
                    None => {
                        if let Err(error) = self
                            .persist_member_model_selection(
                                user_id,
                                team_id,
                                &agent.slot_id,
                                model,
                                ModelPersistTrigger::ExplicitRequest,
                            )
                            .await
                        {
                            warn!(team_id, slot_id = %agent.slot_id, model, %error, "routed model persist failed");
                        }
                    }
                }
            }
        }

        let effort_option = options.iter().find(|option| {
            option.category.as_deref() == Some("thought_level")
                || matches!(option.id.as_str(), "effort" | "reasoning_effort" | "thought_level")
        });
        let routed_effort = match effort_option {
            Some(option) => {
                let offered: Vec<String> = option.options.iter().map(|choice| choice.value.clone()).collect();
                let value = choose_routed_effort(assignment.routed_effort.as_deref(), &offered).map(str::to_owned);
                if let Some(ref value) = value
                    && option.current_value.as_deref() != Some(value.as_str())
                {
                    let request = SetConfigOptionRequest { value: value.clone() };
                    if let Err(error) = self
                        .set_conversation_config_option(user_id, team_id, conversation_id, &option.id, request)
                        .await
                    {
                        warn!(team_id, slot_id = %agent.slot_id, effort = %value, %error, "routed effort switch failed");
                    }
                }
                value
            }
            // Runtime not up: the template effort is already clamped to
            // low/medium/high, and the session drops an unsupported value when
            // it re-applies it on open.
            None if options.is_empty() => assignment.routed_effort.clone(),
            None => None,
        };
        // The live switch only reaches the current session; a task-scoped
        // rotation reopens from the persisted preference, so persist it too.
        if let Some(value) = routed_effort {
            match self
                .conversation_port
                .persist_confirmed_effort(conversation_id, &value)
                .await
            {
                Ok(()) => info!(team_id, slot_id = %agent.slot_id, effort = %value, "routed effort persisted"),
                Err(error) => {
                    warn!(team_id, slot_id = %agent.slot_id, effort = %value, %error, "routed effort persist failed");
                }
            }
        }
    }

    /// Phase 3.1 / 3.2 / 3.5: Deterministically assign ready, unassigned tasks
    /// to idle worker slots without waking the Lead.
    ///
    /// Each task is delivered at most once:
    /// - passes are serialized per team by the session dispatch lock, so two
    ///   concurrent triggers never plan from the same board snapshot;
    /// - each task is claimed with an atomic `pending + unowned -> in_progress`
    ///   update, so a task that was claimed or assigned elsewhere in the meantime
    ///   is skipped instead of being sent again;
    /// - owned tasks are never auto-dispatched (the task tools already notify
    ///   their owner), see [`crate::dispatcher::select_ready_dispatch_assignments`].
    pub(crate) async fn try_auto_dispatch_team(&self, team_id: &str) -> Result<usize, TeamError> {
        let Some(session) = self.sessions.get(team_id).map(|e| Arc::clone(&e.session)) else {
            return Ok(0);
        };
        if !Self::auto_dispatch_enabled(&session) {
            return Ok(0);
        }
        let _dispatch_guard = session.dispatch_lock().lock().await;
        // Settings may have changed (pause) while waiting for the lock.
        let settings = session.efficiency_settings();
        if !settings.auto_dispatch || settings.paused {
            return Ok(0);
        }
        let agents = session.scheduler().list_agents().await;
        let active_locks: HashSet<String> = session
            .resource_locks()
            .active_locks()
            .into_iter()
            .map(|lock| lock.resource)
            .collect();

        let snapshot = session.work_coordinator().snapshot();
        let suspended_slots = snapshot
            .slots
            .iter()
            .filter(|slot| {
                slot.active_batch.is_none()
                    && (slot.state == crate::work_coordinator::SlotPhase::Paused
                        || slot.quota_retry_at_ms.is_some()
                        || matches!(
                            slot.runtime_constraint,
                            crate::work_coordinator::RuntimeConstraint::Failed { .. }
                        ))
            })
            .map(|slot| slot.slot_id.clone())
            .collect();
        let mut unavailable: HashSet<String> = snapshot
            .slots
            .iter()
            .filter(|s| {
                s.quota_retry_at_ms.is_some()
                    || s.active_batch.is_some()
                    || s.queued_foreground_count + s.queued_background_count > 0
                    || matches!(
                        s.runtime_constraint,
                        crate::work_coordinator::RuntimeConstraint::Removing { .. }
                            | crate::work_coordinator::RuntimeConstraint::SessionStopped
                    )
            })
            .map(|s| s.slot_id.clone())
            .collect();
        let user_id = session.user_id().to_owned();
        let mut dispatched = 0usize;
        'replan: loop {
            let tasks = session.scheduler().list_tasks().await?;
            let candidates = agents
                .iter()
                .filter(|agent| {
                    !unavailable.contains(&agent.slot_id)
                        && !session.orchestration.checking(&agent.slot_id)
                        && !session.orchestration.defer_until.contains_key(&agent.slot_id)
                })
                .cloned()
                .collect::<Vec<_>>();
            let assignments = crate::dispatcher::select_ready_dispatch_assignments_with_suspended_slots(
                &tasks,
                &candidates,
                &settings,
                &active_locks,
                &suspended_slots,
            );
            for assignment in assignments {
                // Reserve each candidate for at most one attempt in this pass,
                // including slots which acquired unrelated work since our snapshot.
                unavailable.insert(assignment.target_slot_id.clone());
                let _publication = session.lock_assignment_publication(&assignment.target_slot_id).await;
                if session
                    .work_coordinator()
                    .slot_snapshot(&assignment.target_slot_id)
                    .is_some_and(|s| {
                        s.quota_retry_at_ms.is_some()
                            || s.active_batch.is_some()
                            || s.queued_foreground_count + s.queued_background_count > 0
                            || s.state == crate::work_coordinator::SlotPhase::Paused
                    })
                {
                    continue 'replan;
                }
                let task = tasks
                    .iter()
                    .find(|task| task.id == assignment.task_id)
                    .expect("planned task exists");
                let notice = format!(
                    "Task #{}: {}\n{}\nInspect any existing changes and check results before resuming. Record verification and unresolved issues in the task result.",
                    task.id,
                    task.subject,
                    task.description.as_deref().unwrap_or_default()
                );

                if !Self::auto_dispatch_enabled(&session) {
                    break 'replan;
                }
                let receipt = aionui_db::models::MailboxMessageRow {
                    id: generate_id(),
                    team_id: team_id.to_owned(),
                    to_agent_id: assignment.target_slot_id.clone(),
                    from_agent_id: "system".to_owned(),
                    msg_type: "message".to_owned(),
                    content: notice,
                    summary: Some(format!("task-assignment/{}", task.id)),
                    read: false,
                    files: None,
                    created_at: now_ms(),
                };
                if !self.repo.claim_with_receipt(&user_id, &task.id, &receipt).await? {
                    continue 'replan;
                }
                if let Some(agent) = agents.iter().find(|a| a.slot_id == assignment.target_slot_id) {
                    self.apply_routed_worker_settings(&user_id, team_id, agent, &assignment)
                        .await;
                }
                session.team_event_emitter().broadcast_mailbox_changed(
                    mailbox_row_to_response(&receipt),
                    aionui_api_types::TeamMailboxChange::Created,
                );
                session.task_board().reload_and_broadcast(team_id, &task.id).await?;
                if let Err(error) = session.enqueue_assignment(&receipt.to_agent_id, &receipt.id).await {
                    warn!(team_id, task_id=%task.id, slot_id=%receipt.to_agent_id, %error, "assignment delivery failed");
                    if self
                        .repo
                        .return_assignment(&user_id, team_id, &receipt.to_agent_id, &task.id, &receipt.id)
                        .await?
                    {
                        session.task_board().reload_and_broadcast(team_id, &task.id).await?;
                    }
                    continue 'replan;
                }
                dispatched += 1;
                info!(
                    team_id,
                    task_id = %assignment.task_id,
                    slot_id = %assignment.target_slot_id,
                    routed_models = ?assignment.routed_models,
                    routed_effort = ?assignment.routed_effort,
                    "auto-dispatched ready task to idle worker"
                );
            }
            break;
        }
        Ok(dispatched)
    }

    fn auto_dispatch_enabled(session: &TeamSession) -> bool {
        let settings = session.efficiency_settings();
        settings.auto_dispatch && !settings.paused
    }

    /// Phase 3.4: List currently held named resource locks for the team.
    pub async fn list_resource_locks(
        &self,
        user_id: &str,
        team_id: &str,
    ) -> Result<Vec<aionui_api_types::TeamResourceLockStatus>, TeamError> {
        self.load_owned_team(user_id, team_id).await?;
        let Some(session) = self.sessions.get(team_id).map(|e| Arc::clone(&e.session)) else {
            return Ok(Vec::new());
        };
        Ok(session.resource_locks().active_locks())
    }

    /// Phase 3.6: Pause automatic dispatch immediately (in-flight turns finish
    /// cleanly; no new queued tasks are dispatched until resumed).
    pub async fn pause_team(
        &self,
        user_id: &str,
        team_id: &str,
    ) -> Result<aionui_api_types::TeamPauseStateResponse, TeamError> {
        self.update_efficiency_settings(
            user_id,
            team_id,
            aionui_api_types::UpdateTeamEfficiencySettingsRequest {
                paused: Some(true),
                ..Default::default()
            },
        )
        .await?;
        Ok(aionui_api_types::TeamPauseStateResponse {
            team_id: team_id.to_owned(),
            paused: true,
            dispatched_tasks: 0,
        })
    }

    /// Phase 3.6: Resume automatic dispatch and immediately dispatch any ready tasks.
    pub async fn resume_team(
        &self,
        user_id: &str,
        team_id: &str,
    ) -> Result<aionui_api_types::TeamPauseStateResponse, TeamError> {
        self.update_efficiency_settings(
            user_id,
            team_id,
            aionui_api_types::UpdateTeamEfficiencySettingsRequest {
                paused: Some(false),
                ..Default::default()
            },
        )
        .await?;
        let dispatched_tasks = self.try_auto_dispatch_team(team_id).await.unwrap_or(0);
        Ok(aionui_api_types::TeamPauseStateResponse {
            team_id: team_id.to_owned(),
            paused: false,
            dispatched_tasks,
        })
    }

    /// Phase 4.3: Put an idle non-Lead worker process to sleep (zero RAM/process
    /// cost while keeping the slot on the roster for instant lazy re-attach).
    pub async fn sleep_agent(
        &self,
        user_id: &str,
        team_id: &str,
        slot_id: &str,
    ) -> Result<aionui_api_types::TeamSleepAgentResponse, TeamError> {
        let team = self.load_owned_team(user_id, team_id).await?;
        let agent = team
            .agents
            .iter()
            .find(|a| a.slot_id == slot_id)
            .cloned()
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
        if agent.role == TeammateRole::Lead {
            return Err(TeamError::InvalidRequest("cannot sleep the team lead".into()));
        }

        let mut asleep = false;
        if let Some(session) = self.sessions.get(team_id).map(|e| Arc::clone(&e.session)) {
            if session.work_coordinator().slot_snapshot(slot_id).is_some_and(|s| {
                s.active_batch.is_some() || s.queued_foreground_count > 0 || s.queued_background_count > 0
            }) {
                return Err(TeamError::MemberBusy {
                    team_id: team_id.to_owned(),
                    slot_id: slot_id.to_owned(),
                    conversation_id: agent.conversation_id.clone(),
                });
            }
            if session.member_runtimes().mark_dormant(slot_id) {
                session.event_loops().remove(slot_id);
                session.clear_slot_idle(slot_id);
                self.task_manager
                    .kill_and_wait(&agent.conversation_id, Some(AgentKillReason::IdleTimeout))
                    .await;
                let _ = session
                    .scheduler()
                    .set_status(slot_id, crate::types::TeammateStatus::Idle)
                    .await;
                self.broadcast_agent_runtime_status(user_id, team_id, &agent, TeamAgentRuntimeStatus::Dormant, None);
                asleep = true;
            }
        }
        info!(team_id, slot_id, asleep, "team worker sleep processed");
        Ok(aionui_api_types::TeamSleepAgentResponse {
            team_id: team_id.to_owned(),
            slot_id: slot_id.to_owned(),
            asleep,
        })
    }

    /// Phase 7.3: Switch the Lead's backend/provider and/or model mid-project
    /// while preserving `lead_agent_id`, conversation timeline, task board, and
    /// mailbox via automatic `state.md` handoff.
    ///
    /// Ordered so a failure never leaves the Lead dead: everything that can be
    /// validated or persisted is done while the old runtime still runs, new work
    /// is gated before the kill, and once killed the Lead is always re-attached.
    pub async fn switch_lead_provider(
        &self,
        user_id: &str,
        team_id: &str,
        req: aionui_api_types::SwitchLeadProviderRequest,
    ) -> Result<aionui_api_types::SwitchLeadProviderResponse, TeamError> {
        use crate::service::spawn_support::{agent_type_for_backend, cli_backend_metadata, session_mode_for_backend};

        let new_backend = req.backend.trim().to_owned();
        if new_backend.is_empty() {
            return Err(TeamError::InvalidRequest("backend must not be empty".into()));
        }
        let lock = self
            .add_agent_locks
            .entry(team_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone();
        let _guard = lock.lock().await;

        let mut team = self.load_owned_team(user_id, team_id).await?;
        let lead_idx = team
            .agents
            .iter()
            .position(|a| a.role == TeammateRole::Lead)
            .ok_or_else(|| TeamError::AgentNotFound("no lead agent in team".into()))?;
        let previous_lead = team.agents[lead_idx].clone();
        let lead_slot_id = previous_lead.slot_id.clone();
        let lead_conversation_id = previous_lead.conversation_id.clone();
        let previous_backend = previous_lead.backend.clone();
        let previous_model = previous_lead.model.clone();
        // ACP and Antigravity both persist a session anchor, but require distinct
        // conversation types. Other cross-runtime switches remain unsupported.
        use aionui_common::AgentType;
        let previous_metadata = cli_backend_metadata(&self.agent_metadata_repo, user_id, &previous_backend).await?;
        let previous_type = agent_type_for_backend(previous_metadata.as_ref(), &previous_backend)?;
        let new_metadata = cli_backend_metadata(&self.agent_metadata_repo, user_id, &new_backend).await?;
        let new_type = agent_type_for_backend(new_metadata.as_ref(), &new_backend)?;
        let native_switch = matches!(
            (previous_type, new_type),
            (AgentType::Acp, AgentType::Antigravity)
                | (AgentType::Antigravity, AgentType::Acp | AgentType::Antigravity)
        );
        if new_type != previous_type && !native_switch {
            return Err(TeamError::InvalidRequest(format!(
                "cannot switch the Lead from {previous_backend} to {new_backend}: different agent types"
            )));
        }
        let destination = if native_switch {
            Some(
                new_metadata
                    .as_ref()
                    .filter(|m| m.enabled && m.last_check_status.as_deref() != Some("missing"))
                    .ok_or_else(|| {
                        TeamError::InvalidRequest(format!("Lead provider {new_backend} is missing or disabled"))
                    })?,
            )
        } else {
            None
        };
        let new_model = match req.model.as_deref().map(str::trim).filter(|m| !m.is_empty()) {
            Some(model) => model.to_owned(),
            None if new_backend == previous_backend => previous_model.clone(),
            None => new_metadata
                .as_ref()
                .and_then(spawn_support::catalog_default_model)
                .unwrap_or_default(),
        };
        if previous_type != AgentType::Antigravity {
            self.require_context_reset_support(user_id, team_id, &previous_lead)
                .await?;
        }
        // The new CLI needs its own auto-approve mode id; keeping the old
        // backend's id could leave the Lead waiting on a permission prompt.
        let new_session_mode = session_mode_for_backend(&new_backend, new_type, new_metadata.as_ref());

        let tasks = self
            .repo
            .list_tasks(user_id, team_id)
            .await?
            .into_iter()
            .filter_map(|row| TeamTask::from_row(&row).ok())
            .collect::<Vec<_>>();
        let recent_messages = self
            .repo
            .list_messages_by_team(team_id, 50)
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|m| m.to_agent_id == lead_slot_id)
            .filter_map(|row| crate::types::MailboxMessage::from_row(&row))
            .collect::<Vec<_>>();
        let reason = req.reason.unwrap_or_else(|| {
            format!("lead_provider_switch ({previous_backend}/{previous_model} -> {new_backend}/{new_model})")
        });
        let markdown = crate::state_files::render_handoff_state_md(
            &team.name,
            &team.workspace,
            team_id,
            &previous_lead,
            &tasks,
            &recent_messages,
            &reason,
            None,
        );

        let mut config_patch = serde_json::json!({"backend": new_backend, "current_model_id": new_model});
        let mut rollback_patch = serde_json::json!({"backend": previous_backend, "current_model_id": previous_model});
        if previous_backend != new_backend
            && let Some(metadata) = &new_metadata
        {
            // ACP resolves an explicit agent_id before the cached session identity or backend slug.
            rollback_patch["agent_id"] = self
                .conversation_port
                .runtime_agent_id(&lead_conversation_id)
                .await?
                .into();
            config_patch["agent_id"] = metadata.id.clone().into();
        }
        let session = self.sessions.get(team_id).map(|e| Arc::clone(&e.session));
        let rebuild = match session.as_deref() {
            Some(sess) => Some(
                self.gate_member_rebuild(
                    user_id,
                    team_id,
                    sess,
                    &previous_lead,
                    req.force_now,
                    "lead_provider_switch",
                )
                .await?,
            ),
            None => None,
        };
        let abort_gate = || {
            if let (Some(sess), Some((gate, _))) = (session.as_deref(), rebuild.as_ref()) {
                sess.work_coordinator().abort_runtime_restart(&lead_slot_id, gate);
            }
        };

        let state_path =
            match crate::state_files::write_member_state_md(&team.workspace, team_id, &lead_slot_id, &markdown) {
                Ok((path, _)) => path,
                Err(error) => {
                    abort_gate();
                    return Err(TeamError::InvalidRequest(format!(
                        "failed to write Lead handoff state.md: {error}"
                    )));
                }
            };
        let state_path_str = state_path.to_string_lossy().into_owned();

        // Persist the new config while the old runtime is still alive; if any of
        // this fails, roll back and leave the Lead untouched.
        team.agents[lead_idx].backend = new_backend.clone();
        team.agents[lead_idx].model = new_model.clone();
        if let Some(metadata) = destination {
            let lead = &mut team.agents[lead_idx];
            lead.conversation_type = Some(new_type.serde_name().to_owned());
            lead.cli_path = None;
            if lead.assistant_id.as_deref().is_some_and(|id| id.starts_with("bare:")) {
                lead.assistant_id = Some(format!("bare:{}", metadata.id));
            }
        }
        let updated_lead = team.agents[lead_idx].clone();
        let agents_json = serde_json::to_string(&team.agents)?;
        if let Some(metadata) = destination {
            let change = aionui_db::LeadRuntimeSwitch {
                slot: &lead_slot_id,
                conversation: &lead_conversation_id,
                previous_type: previous_type.serde_name(),
                previous_backend: &previous_backend,
                agent_type: new_type.serde_name(),
                backend: &new_backend,
                model: &new_model,
                mode: &new_session_mode,
                agent_id: &metadata.id,
                agent_source: &metadata.agent_source,
                assistant_id: updated_lead.assistant_id.as_deref(),
                agents_json: &agents_json,
            };
            if let Err(error) = self.repo.switch_lead_runtime(user_id, team_id, change).await {
                abort_gate();
                return Err(error.into());
            }
        } else {
            if let Err(error) = self
                .conversation_port
                .patch_runtime_config(&lead_conversation_id, config_patch)
                .await
            {
                abort_gate();
                return Err(error);
            }
            let persisted = match self
                .provisioner()
                .update_session_mode_seed(&updated_lead, &new_session_mode)
                .await
            {
                Ok(()) => self
                    .repo
                    .update_team(
                        user_id,
                        team_id,
                        &UpdateTeamParams {
                            agents: Some(agents_json),
                            ..Default::default()
                        },
                    )
                    .await
                    .map_err(TeamError::from),
                Err(error) => Err(error),
            };
            if let Err(error) = persisted {
                let previous_mode =
                    session_mode_for_backend(&previous_backend, previous_type, previous_metadata.as_ref());
                let _ = self
                    .conversation_port
                    .patch_runtime_config(&lead_conversation_id, rollback_patch)
                    .await;
                let _ = self
                    .provisioner()
                    .update_session_mode_seed(&previous_lead, &previous_mode)
                    .await;
                abort_gate();
                return Err(error);
            }
        }
        // Point of no return: kill, clear the anchor, and always re-attach.
        self.task_manager
            .kill_and_wait(&lead_conversation_id, Some(AgentKillReason::TeamContextReset))
            .await;
        if let Err(error) = self
            .conversation_port
            .clear_context_anchor(user_id, &lead_conversation_id)
            .await
        {
            warn!(team_id, slot_id = %lead_slot_id, %error, "lead switch could not clear the context anchor");
        }

        let model_label = if new_model.is_empty() {
            "provider default"
        } else {
            &new_model
        };
        let mut divider_message = format!("Lead switched to {new_backend} · {model_label} · handoff saved");
        let mut runtime_status = TeamContextResetRuntimeStatus::Ready;
        if let (Some(sess), Some((_gate, lease))) = (session, rebuild) {
            if let Err(error) = sess.update_agent_runtime(&updated_lead).await {
                warn!(team_id, slot_id = %lead_slot_id, %error, "lead switch could not update the live roster");
            }
            if previous_backend != new_backend || previous_model != new_model {
                sess.work_coordinator().clear_quota_before(&lead_slot_id, i64::MAX);
                for (slot, backend, model, until) in self
                    .repo
                    .active_capacity_windows(user_id, team_id)
                    .await
                    .unwrap_or_default()
                {
                    if slot == lead_slot_id && backend == new_backend && model == new_model {
                        sess.work_coordinator()
                            .restore_quota(&slot, aionui_api_types::TeamRunTargetRole::Lead, until);
                    }
                }
            }
            sess.clear_wake_board_snapshot(&lead_slot_id);
            sess.clear_delivery_failure_notified(&lead_slot_id);
            sess.set_pending_handoff_state(&lead_slot_id, markdown);
            let _ = sess.scheduler().require_role_prompt(&lead_slot_id).await;

            // The roster is committed and the attach lease protects this slot.
            // Both attach outcomes re-acquire the membership lock when publishing
            // session status, so retaining it here deadlocks the switch request.
            drop(_guard);
            if let Some(service) = self.self_ref.upgrade() {
                self.broadcast_agent_runtime_status(
                    user_id,
                    team_id,
                    &updated_lead,
                    TeamAgentRuntimeStatus::Pending,
                    None,
                );
                let outcome = attach_member_runtime_after_kill(
                    service,
                    Arc::clone(&sess),
                    user_id.to_owned(),
                    updated_lead.clone(),
                    self.task_manager.clone(),
                    lease,
                    false,
                )
                .await;
                if !matches!(outcome, AttachOutcome::Ready) {
                    runtime_status = TeamContextResetRuntimeStatus::Failed;
                }
            } else {
                runtime_status = TeamContextResetRuntimeStatus::Failed;
            }
            if matches!(runtime_status, TeamContextResetRuntimeStatus::Failed) {
                divider_message.push_str(" · Lead failed to restart");
            }
        }
        self.project_model_notice(user_id, team_id, &updated_lead, divider_message.clone())
            .await;

        info!(
            team_id,
            slot_id = %lead_slot_id,
            previous_backend,
            new_backend,
            new_model,
            state_path = %state_path_str,
            "team lead provider switched"
        );
        Ok(aionui_api_types::SwitchLeadProviderResponse {
            team_id: team_id.to_owned(),
            lead_slot_id,
            previous_backend,
            backend: new_backend,
            model: new_model,
            state_path: state_path_str,
            divider_message,
            runtime_status,
        })
    }
}

async fn set_active_agent_session_mode(instance: &AgentInstance, mode: &str) -> Result<(), AgentError> {
    #[allow(unreachable_patterns)]
    match instance {
        AgentInstance::Acp(_) => instance.set_config_option("mode", mode).await.map(|_| ()),
        AgentInstance::Aionrs(manager) => manager.set_mode(mode).await,
        _ => instance.set_config_option("mode", mode).await.map(|_| ()),
    }
}

fn is_idle_collectable_team_member(task: &AgentInstance, now: TimestampMs, idle_threshold_ms: TimestampMs) -> bool {
    if !matches!(
        task.status(),
        None | Some(ConversationStatus::Pending | ConversationStatus::Finished)
    ) {
        return false;
    }
    now.saturating_sub(task.last_activity_at()) > idle_threshold_ms
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use aionui_ai_agent::types::{BuildTaskOptions, SendMessageData};
    use aionui_ai_agent::{
        ActiveLeaseRegistry, AgentError, AgentInstance, AgentSendError, AgentStreamEvent, IAgentTask, IMockAgent,
        IWorkerTaskManager, IdleCleanupCoordinator,
    };
    use aionui_api_types::{
        AddAgentRequest, ConfigOptionConfirmation, SetConfigOptionRequest, SetConfigOptionResponse,
        TeamContextResetAvailability, TeamContextResetRuntimeStatus, TeamContextResetStatus, TeamRunTargetRole,
    };
    use aionui_common::{AgentKillReason, AgentType, ConversationStatus, TimestampMs, now_ms};
    use aionui_db::{IConversationRepository, ITeamRepository};
    use tokio::sync::broadcast;

    use super::TeamIdleCleanupCoordinator;
    use crate::member_runtime::{MemberRuntimeFailure, ReserveAttach};
    use crate::test_utils::workspace_harness::{
        setup_with_factory_metadata_team_repo_and_conversation_repo,
        setup_with_factory_metadata_team_repo_conversation_repo_and_broadcaster,
        setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager,
        single_agent_team_request,
    };
    use crate::types::MailboxMessageType;
    use crate::work_coordinator::{CausalBinding, EnqueueRequest, ReconcileDecision, RuntimeConstraint};
    use crate::work_source::WorkSource;
    use crate::{TeamError, TeamSession};

    struct ModeSettingAgent {
        conversation_id: String,
        agent_type: AgentType,
        mode_result: Mutex<Result<(), String>>,
        event_tx: broadcast::Sender<AgentStreamEvent>,
        status: Option<ConversationStatus>,
        last_activity_at: TimestampMs,
    }

    impl ModeSettingAgent {
        fn accepts_mode(conversation_id: &str) -> Self {
            Self::new(conversation_id, Ok(()))
        }

        fn rejects_mode(conversation_id: &str, message: &str) -> Self {
            Self::new(conversation_id, Err(message.to_owned()))
        }

        fn new(conversation_id: &str, mode_result: Result<(), String>) -> Self {
            let (event_tx, _) = broadcast::channel(1);
            Self {
                conversation_id: conversation_id.to_owned(),
                agent_type: AgentType::Acp,
                mode_result: Mutex::new(mode_result),
                event_tx,
                status: None,
                last_activity_at: now_ms(),
            }
        }

        fn idle_finished(conversation_id: &str) -> Self {
            Self::accepts_mode(conversation_id)
                .with_status(Some(ConversationStatus::Finished))
                .with_last_activity(now_ms() - 600_000)
        }

        fn idle_pending_aionrs(conversation_id: &str) -> Self {
            Self::accepts_mode(conversation_id)
                .with_agent_type(AgentType::Aionrs)
                .with_status(Some(ConversationStatus::Pending))
                .with_last_activity(now_ms() - 600_000)
        }

        fn with_agent_type(mut self, agent_type: AgentType) -> Self {
            self.agent_type = agent_type;
            self
        }

        fn with_status(mut self, status: Option<ConversationStatus>) -> Self {
            self.status = status;
            self
        }

        fn with_last_activity(mut self, last_activity_at: TimestampMs) -> Self {
            self.last_activity_at = last_activity_at;
            self
        }
    }

    #[async_trait::async_trait]
    impl IAgentTask for ModeSettingAgent {
        fn agent_type(&self) -> AgentType {
            self.agent_type
        }

        fn conversation_id(&self) -> &str {
            &self.conversation_id
        }

        fn workspace(&self) -> &str {
            "/tmp/aioncore-team-mode-test"
        }

        fn status(&self) -> Option<ConversationStatus> {
            self.status
        }

        fn last_activity_at(&self) -> TimestampMs {
            self.last_activity_at
        }

        fn subscribe(&self) -> broadcast::Receiver<AgentStreamEvent> {
            self.event_tx.subscribe()
        }

        async fn send_message(&self, _data: SendMessageData) -> Result<(), AgentSendError> {
            Ok(())
        }

        async fn cancel(&self) -> Result<(), AgentError> {
            Ok(())
        }

        fn kill(&self, _reason: Option<AgentKillReason>) -> Result<(), AgentError> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl IMockAgent for ModeSettingAgent {
        async fn set_config_option(&self, option_id: &str, value: &str) -> Result<SetConfigOptionResponse, AgentError> {
            assert_eq!(option_id, "mode");
            assert_eq!(value, "read-only");
            match self.mode_result.lock().unwrap().clone() {
                Ok(()) => Ok(SetConfigOptionResponse {
                    confirmation: ConfigOptionConfirmation::Observed,
                    config_options: None,
                }),
                Err(message) => Err(AgentError::bad_request(message)),
            }
        }
    }

    struct StaticTaskManager {
        tasks: HashMap<String, AgentInstance>,
    }

    impl StaticTaskManager {
        fn new(tasks: HashMap<String, AgentInstance>) -> Self {
            Self { tasks }
        }
    }

    #[async_trait::async_trait]
    impl IWorkerTaskManager for StaticTaskManager {
        fn get_task(&self, conversation_id: &str) -> Option<AgentInstance> {
            self.tasks.get(conversation_id).cloned()
        }

        async fn get_or_build_task(
            &self,
            _conversation_id: &str,
            _options: BuildTaskOptions,
        ) -> Result<AgentInstance, AgentError> {
            Err(AgentError::internal("static task manager does not build tasks"))
        }

        fn kill(&self, _conversation_id: &str, _reason: Option<AgentKillReason>) -> Result<(), AgentError> {
            Ok(())
        }

        fn kill_and_wait(
            &self,
            _conversation_id: &str,
            _reason: Option<AgentKillReason>,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
            Box::pin(std::future::ready(()))
        }

        async fn clear(&self) {}

        fn active_count(&self) -> usize {
            self.tasks.len()
        }

        fn collect_idle(&self, _idle_threshold_ms: TimestampMs) -> Vec<String> {
            Vec::new()
        }
    }

    struct MutableTaskManager {
        tasks: Mutex<HashMap<String, AgentInstance>>,
        kills: Mutex<Vec<String>>,
    }

    impl MutableTaskManager {
        fn new() -> Self {
            Self {
                tasks: Mutex::new(HashMap::new()),
                kills: Mutex::new(Vec::new()),
            }
        }

        fn insert_mode_agent(&self, conversation_id: &str) {
            self.tasks.lock().unwrap().insert(
                conversation_id.to_owned(),
                AgentInstance::Mock(Arc::new(ModeSettingAgent::accepts_mode(conversation_id))),
            );
        }

        fn insert_idle_finished_agent(&self, conversation_id: &str) {
            self.tasks.lock().unwrap().insert(
                conversation_id.to_owned(),
                AgentInstance::Mock(Arc::new(ModeSettingAgent::idle_finished(conversation_id))),
            );
        }

        fn insert_idle_pending_aionrs_agent(&self, conversation_id: &str) {
            self.tasks.lock().unwrap().insert(
                conversation_id.to_owned(),
                AgentInstance::Mock(Arc::new(ModeSettingAgent::idle_pending_aionrs(conversation_id))),
            );
        }

        fn remove(&self, conversation_id: &str) {
            self.tasks.lock().unwrap().remove(conversation_id);
        }

        fn reset_kills(&self) {
            self.kills.lock().unwrap().clear();
        }

        fn kills(&self) -> Vec<String> {
            self.kills.lock().unwrap().clone()
        }
    }

    fn two_agent_team_request(name: &str) -> aionui_api_types::CreateTeamRequest {
        aionui_api_types::CreateTeamRequest {
            name: name.into(),
            agents: vec![
                aionui_api_types::TeamAgentInput {
                    name: "Lead".into(),
                    role: "lead".into(),
                    backend: Some("acp".into()),
                    model: "claude".into(),
                    assistant_id: None,
                    conversation_id: None,
                },
                aionui_api_types::TeamAgentInput {
                    name: "Worker".into(),
                    role: "teammate".into(),
                    backend: Some("acp".into()),
                    model: "claude".into(),
                    assistant_id: None,
                    conversation_id: None,
                },
            ],
            workspace: None,
        }
    }

    fn team_with_aionrs_worker_request(name: &str) -> aionui_api_types::CreateTeamRequest {
        let mut request = two_agent_team_request(name);
        request.agents.push(aionui_api_types::TeamAgentInput {
            name: "Butler".into(),
            role: "teammate".into(),
            backend: Some("aionrs".into()),
            model: "claude-sonnet".into(),
            assistant_id: None,
            conversation_id: None,
        });
        request
    }

    fn mark_member_runtime_ready(session: &TeamSession, slot_id: &str) {
        let lease = match session.member_runtimes().reserve_attach(slot_id, false) {
            ReserveAttach::Start(lease) => lease,
            other => panic!("ready-state seed must start, got {other:?}"),
        };
        assert!(session.member_runtimes().commit_ready(&lease));
        session
            .work_coordinator()
            .set_runtime_constraint(slot_id, RuntimeConstraint::Ready);
    }

    #[async_trait::async_trait]
    impl IWorkerTaskManager for MutableTaskManager {
        fn get_task(&self, conversation_id: &str) -> Option<AgentInstance> {
            self.tasks.lock().unwrap().get(conversation_id).cloned()
        }

        async fn get_or_build_task(
            &self,
            _conversation_id: &str,
            _options: BuildTaskOptions,
        ) -> Result<AgentInstance, AgentError> {
            Err(AgentError::internal("mutable task manager does not build tasks"))
        }

        fn kill(&self, conversation_id: &str, _reason: Option<AgentKillReason>) -> Result<(), AgentError> {
            self.kills.lock().unwrap().push(conversation_id.to_owned());
            self.remove(conversation_id);
            Ok(())
        }

        fn kill_and_wait(
            &self,
            conversation_id: &str,
            reason: Option<AgentKillReason>,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
            let _ = self.kill(conversation_id, reason);
            Box::pin(std::future::ready(()))
        }

        async fn clear(&self) {
            self.tasks.lock().unwrap().clear();
        }

        fn active_count(&self) -> usize {
            self.tasks.lock().unwrap().len()
        }

        fn collect_idle(&self, _idle_threshold_ms: TimestampMs) -> Vec<String> {
            Vec::new()
        }
    }

    #[tokio::test]
    async fn session_has_slow_monitor() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Slow Monitor"))
            .await
            .unwrap();

        svc.ensure_session("user-test", &created.id).await.unwrap();

        assert!(svc.session_has_slow_monitor(&created.id));
        svc.stop_session("user-test", &created.id).await.unwrap();
    }

    #[tokio::test]
    async fn stop_sessions_for_user_keeps_other_user_sessions() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let owned = svc
            .create_team("user-test", single_agent_team_request("Owned Session"))
            .await
            .unwrap();
        let other = svc
            .create_team("user-other", single_agent_team_request("Other Session"))
            .await
            .unwrap();

        svc.ensure_session("user-test", &owned.id).await.unwrap();
        svc.ensure_session("user-other", &other.id).await.unwrap();

        assert_eq!(svc.stop_sessions_for_user("user-test"), 1);
        assert_eq!(svc.session_count_for_test(), 1);
        assert!(!svc.session_has_slow_monitor(&owned.id));
        assert!(svc.session_has_slow_monitor(&other.id));

        svc.stop_session("user-other", &other.id).await.unwrap();
    }

    #[tokio::test]
    async fn ensure_session_emits_agent_runtime_ready_after_member_warmup() {
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_and_broadcaster();
        let created = svc
            .create_team("user-test", single_agent_team_request("Runtime Events"))
            .await
            .unwrap();
        let assistant = created.assistants.first().expect("team assistant");

        svc.ensure_session("user-test", &created.id).await.unwrap();

        let events = broadcaster.events_by_name("team.agentRuntimeStatusChanged");
        let statuses: Vec<&str> = events
            .iter()
            .map(|event| event.data.get("status").and_then(serde_json::Value::as_str).unwrap())
            .collect();

        assert_eq!(statuses, vec!["pending", "ready"]);
        assert_eq!(
            events[0].data.get("team_id").and_then(serde_json::Value::as_str),
            Some(created.id.as_str())
        );
        assert_eq!(
            events[0].data.get("slot_id").and_then(serde_json::Value::as_str),
            Some(assistant.slot_id.as_str())
        );
        assert_eq!(
            events[0]
                .data
                .get("conversation_id")
                .and_then(serde_json::Value::as_str),
            Some(assistant.conversation_id.as_str())
        );
    }

    #[tokio::test]
    async fn ensure_session_repairs_only_missing_member_runtime_in_place() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Runtime Repair"))
            .await
            .unwrap();
        let lead = created.assistants.iter().find(|agent| agent.role == "lead").unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();

        svc.ensure_session("user-test", &created.id).await.unwrap();
        // Leader-only warmup: only the lead runtime exists after first start;
        // the worker stays dormant (spec 5.1), so repair now targets the lead.
        task_manager.insert_mode_agent(&lead.conversation_id);
        task_manager.reset_kills();
        let original_session = Arc::clone(&svc.sessions.get(&created.id).expect("session").session);
        let original_generation = original_session.generation();
        // Simulate the lead runtime disappearing so reconciliation repairs it in place.
        task_manager.remove(&lead.conversation_id);

        svc.ensure_session("user-test", &created.id).await.unwrap();

        let current_session = Arc::clone(&svc.sessions.get(&created.id).expect("session").session);
        assert!(Arc::ptr_eq(&original_session, &current_session));
        assert_eq!(current_session.generation(), original_generation);
        assert_eq!(task_manager.kills(), vec![lead.conversation_id.clone()]);
        assert!(current_session.event_loops().has(&lead.slot_id));
        // The dormant worker is never woken by reconciliation (spec 5.1).
        assert!(!current_session.event_loops().has(&worker.slot_id));

        let events = broadcaster.events_by_name("team.agentRuntimeStatusChanged");
        let lead_statuses: Vec<&str> = events
            .iter()
            .filter(|event| {
                event.data.get("slot_id").and_then(serde_json::Value::as_str) == Some(lead.slot_id.as_str())
            })
            .map(|event| event.data.get("status").and_then(serde_json::Value::as_str).unwrap())
            .collect();
        assert_eq!(lead_statuses, vec!["pending", "ready", "pending", "ready"]);

        let worker_statuses: Vec<&str> = events
            .iter()
            .filter(|event| {
                event.data.get("slot_id").and_then(serde_json::Value::as_str) == Some(worker.slot_id.as_str())
            })
            .map(|event| event.data.get("status").and_then(serde_json::Value::as_str).unwrap())
            .collect();
        assert_eq!(worker_statuses, vec!["dormant"]);
    }

    #[tokio::test]
    async fn restart_agent_runtime_forces_a_ready_member_through_the_attach_chain() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", single_agent_team_request("Runtime Restart Ready"))
            .await
            .unwrap();
        let lead = created.assistants.first().unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        task_manager.insert_mode_agent(&lead.conversation_id);
        task_manager.reset_kills();

        svc.restart_agent_runtime("user-test", &created.id, &lead.slot_id)
            .await
            .unwrap();

        assert_eq!(task_manager.kills(), vec![lead.conversation_id.clone()]);
        let statuses = broadcaster
            .events_by_name("team.agentRuntimeStatusChanged")
            .into_iter()
            .filter(|event| {
                event.data.get("slot_id").and_then(serde_json::Value::as_str) == Some(lead.slot_id.as_str())
            })
            .filter_map(|event| {
                event
                    .data
                    .get("status")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned)
            })
            .collect::<Vec<_>>();
        assert_eq!(statuses, vec!["pending", "ready", "pending", "ready"]);
    }

    #[tokio::test]
    async fn recovering_switched_worker_restarts_only_worker_and_lead_can_recheck_via_mcp() {
        use crate::claude_quota::{Account, Scope};
        use crate::service::spawn_support::tests::agent_metadata_row;
        use crate::types::TeammateRole;
        let db = aionui_db::init_database_memory().await.unwrap();
        let repo = Arc::new(aionui_db::SqliteTeamRepository::new(db.pool().clone()));
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _conv, broadcaster) = crate::test_utils::workspace_harness::setup_with_team_storage(
            repo.clone(),
            vec![agent_metadata_row("claude", Some("bypassPermissions"))],
            task_manager.clone(),
        );
        let user = "system_default_user";
        let mut request = two_agent_team_request("Worker recovery");
        request.agents[1].backend = Some("claude".into());
        let created = svc.create_team(user, request).await.unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        let lead = created
            .assistants
            .iter()
            .find(|agent| agent.role != "teammate")
            .unwrap();
        repo.record_capacity_window(
            user,
            &created.id,
            aionui_db::TeamCapacityWindow {
                slot: &worker.slot_id,
                backend: "claude",
                model: &worker.model,
                until: now_ms() + 3600000,
                claude_account: Some(2),
            },
        )
        .await
        .unwrap();
        svc.ensure_session(user, &created.id).await.unwrap();
        let session = svc.published_session(&created.id).unwrap();
        task_manager.insert_mode_agent(&worker.conversation_id);
        task_manager.reset_kills();
        let switched = Some(Account {
            number: 1,
            exhausted: false,
            usage_verified: true,
        });
        let report = tokio::time::timeout(
            std::time::Duration::from_secs(8),
            session.recheck_claude_quota(Scope::Workers, std::future::ready(switched)),
        )
        .await
        .unwrap();
        assert_eq!(report.cleared, vec![worker.slot_id.clone()]);
        assert_eq!(task_manager.kills(), vec![worker.conversation_id.clone()]);
        assert!(
            repo.active_capacity_windows(user, &created.id)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            broadcaster
                .events_by_name("team.agentRuntimeStatusChanged")
                .iter()
                .any(|e| e.data["slot_id"] == worker.slot_id && e.data["status"] == "ready")
        );
        let weak = Arc::downgrade(&svc);
        for (slot, role, allowed) in [
            (&worker.slot_id, TeammateRole::Teammate, false),
            (&worker.slot_id, TeammateRole::Lead, false),
            (&lead.slot_id, TeammateRole::Lead, true),
        ] {
            let result = crate::mcp::server::dispatch_tool(
                "team_clear_worker_cooldowns",
                &serde_json::json!({}),
                session.scheduler(),
                &weak,
                &created.id,
                slot,
                role,
            )
            .await;
            assert_eq!(result.is_ok(), allowed);
            if let Ok(json) = result {
                assert_eq!(
                    serde_json::from_str::<serde_json::Value>(&json).unwrap(),
                    serde_json::json!({"cleared":[],"retained":{}})
                );
            }
        }
        assert_eq!(task_manager.kills().len(), 1);
        svc.stop_session(user, &created.id).await.unwrap();
    }

    #[tokio::test]
    async fn restart_agent_runtime_rejects_absent_and_failed_members() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Runtime Restart Dormant"))
            .await
            .unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        task_manager.reset_kills();

        let absent_error = svc
            .restart_agent_runtime("user-test", &created.id, &worker.slot_id)
            .await
            .unwrap_err();
        assert!(matches!(
            absent_error,
            TeamError::RuntimeNotReady { conversation_id }
                if conversation_id == worker.conversation_id
        ));
        assert!(task_manager.kills().is_empty());

        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        let failed_lease = match session.member_runtimes().reserve_restart(&worker.slot_id) {
            ReserveAttach::Start(lease) => lease,
            other => panic!("failed state seed must start, got {other:?}"),
        };
        let attaching_error = svc
            .restart_agent_runtime("user-test", &created.id, &worker.slot_id)
            .await
            .unwrap_err();
        assert!(matches!(
            attaching_error,
            TeamError::MemberRuntimeStarting {
                team_id,
                slot_id,
                conversation_id,
            } if team_id == created.id
                && slot_id == worker.slot_id
                && conversation_id == worker.conversation_id
        ));
        assert!(task_manager.kills().is_empty());

        assert!(session.member_runtimes().commit_failed(
            &failed_lease,
            MemberRuntimeFailure {
                classification: "transport",
                public_reason: "Agent runtime failed to start".to_owned(),
            },
        ));
        session.work_coordinator().set_runtime_constraint(
            &worker.slot_id,
            RuntimeConstraint::Failed {
                operation_id: failed_lease.operation_id(),
                classification: "transport",
            },
        );
        task_manager.reset_kills();

        let failed_error = svc
            .restart_agent_runtime("user-test", &created.id, &worker.slot_id)
            .await
            .unwrap_err();
        assert!(matches!(
            failed_error,
            TeamError::RuntimeNotReady { conversation_id }
                if conversation_id == worker.conversation_id
        ));
        assert!(task_manager.kills().is_empty());
    }

    #[tokio::test]
    async fn restart_agent_runtime_does_not_start_an_unpublished_team_session() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", single_agent_team_request("Runtime Restart Starting"))
            .await
            .unwrap();
        let lead = created.assistants.first().unwrap();

        let error = svc
            .restart_agent_runtime("user-test", &created.id, &lead.slot_id)
            .await
            .unwrap_err();

        assert!(matches!(
            error,
            TeamError::RuntimeNotReady { conversation_id }
                if conversation_id == lead.conversation_id
        ));
        assert!(!svc.sessions.contains_key(&created.id));
        assert!(task_manager.kills().is_empty());
    }

    #[tokio::test]
    async fn restart_agent_runtime_rejects_active_work_without_killing_the_runtime() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", single_agent_team_request("Runtime Restart Busy"))
            .await
            .unwrap();
        let lead = created.assistants.first().unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        task_manager.insert_mode_agent(&lead.conversation_id);
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        let lease = session
            .work_coordinator()
            .acquire_enqueue(EnqueueRequest {
                slot_id: lead.slot_id.clone(),
                role: TeamRunTargetRole::Lead,
                source: WorkSource::UserMessage,
                binding: CausalBinding::UserVisible,
            })
            .unwrap();
        session
            .work_coordinator()
            .commit_enqueue(&lease, Some("message-1".to_owned()))
            .unwrap();
        assert!(matches!(
            session.work_coordinator().next(&lead.slot_id),
            ReconcileDecision::Claim(_)
        ));
        task_manager.reset_kills();

        let error = svc
            .restart_agent_runtime("user-test", &created.id, &lead.slot_id)
            .await
            .unwrap_err();

        assert!(matches!(
            error,
            TeamError::MemberBusy {
                team_id,
                slot_id,
                conversation_id,
            } if team_id == created.id
                && slot_id == lead.slot_id
                && conversation_id == lead.conversation_id
        ));
        assert!(task_manager.kills().is_empty());
    }

    #[tokio::test]
    async fn restart_agent_runtime_rejects_a_stopped_member_registry() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", single_agent_team_request("Runtime Restart Stopped"))
            .await
            .unwrap();
        let lead = created.assistants.first().unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        task_manager.insert_mode_agent(&lead.conversation_id);
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        assert!(session.member_runtimes().stop());
        task_manager.reset_kills();

        let error = svc
            .restart_agent_runtime("user-test", &created.id, &lead.slot_id)
            .await
            .unwrap_err();

        assert!(matches!(
            error,
            TeamError::RuntimeNotReady { conversation_id }
                if conversation_id == lead.conversation_id
        ));
        assert!(task_manager.kills().is_empty());
    }

    #[tokio::test]
    async fn starting_member_blocks_only_its_config_and_model_updates() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", two_agent_team_request("Starting Config Gate"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let lead = created.assistants.iter().find(|agent| agent.role == "lead").unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        session
            .work_coordinator()
            .set_runtime_constraint(&lead.slot_id, RuntimeConstraint::Ready);
        session
            .work_coordinator()
            .set_runtime_constraint(&worker.slot_id, RuntimeConstraint::Starting { operation_id: 42 });

        let lead_result = svc
            .set_conversation_config_option(
                "user-test",
                &created.id,
                &lead.conversation_id,
                "model",
                SetConfigOptionRequest {
                    value: "ready-slot-model".to_owned(),
                },
            )
            .await
            .expect("a Ready slot remains configurable");
        assert_eq!(lead_result.confirmation, ConfigOptionConfirmation::Observed);

        let global_mode_error = svc
            .set_conversation_config_option(
                "user-test",
                &created.id,
                &lead.conversation_id,
                "mode",
                SetConfigOptionRequest {
                    value: "full_auto".to_owned(),
                },
            )
            .await
            .expect_err("leader mode must not partially update while another member is Starting");
        assert!(matches!(
            global_mode_error,
            TeamError::MemberRuntimeStarting { ref slot_id, .. } if slot_id == &worker.slot_id
        ));

        let config_error = svc
            .set_conversation_config_option(
                "user-test",
                &created.id,
                &worker.conversation_id,
                "model",
                SetConfigOptionRequest {
                    value: "blocked-model".to_owned(),
                },
            )
            .await
            .expect_err("a Starting slot must reject config changes");
        assert!(matches!(
            config_error,
            TeamError::MemberRuntimeStarting { ref slot_id, .. } if slot_id == &worker.slot_id
        ));

        let model_error = svc
            .update_agent_model("user-test", &created.id, &worker.slot_id, "blocked-model")
            .await
            .expect_err("the model endpoint must share the Starting gate");
        assert!(matches!(
            model_error,
            TeamError::MemberRuntimeStarting { ref slot_id, .. } if slot_id == &worker.slot_id
        ));
    }

    #[tokio::test]
    async fn session_mode_update_is_rejected_before_persistence_when_any_member_is_starting() {
        let (svc, repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", two_agent_team_request("Starting Mode Gate"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        session
            .work_coordinator()
            .set_runtime_constraint(&worker.slot_id, RuntimeConstraint::Starting { operation_id: 42 });
        let before = repo
            .get_team("user-test", &created.id)
            .await
            .unwrap()
            .expect("team row")
            .session_mode;

        let error = svc
            .set_session_mode("user-test", &created.id, "full_auto")
            .await
            .expect_err("global mode must wait for every member runtime");

        assert!(matches!(
            error,
            TeamError::MemberRuntimeStarting { ref slot_id, .. } if slot_id == &worker.slot_id
        ));
        let after = repo
            .get_team("user-test", &created.id)
            .await
            .unwrap()
            .expect("team row")
            .session_mode;
        assert_eq!(after, before);
    }

    #[tokio::test]
    async fn clear_agent_context_resets_anchor_and_runtime_state_without_membership_noise() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Clear Context"))
            .await
            .unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        mark_member_runtime_ready(&session, &worker.slot_id);
        assert!(session.scheduler().take_needs_role_prompt(&worker.slot_id).await);
        session
            .mailbox()
            .write(
                &created.id,
                &worker.slot_id,
                "lead",
                MailboxMessageType::Message,
                "stale unread",
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            session
                .mailbox()
                .peek_unread(&created.id, &worker.slot_id)
                .await
                .unwrap()
                .len(),
            1
        );
        svc.set_session_mode("user-test", &created.id, "full_auto")
            .await
            .unwrap();
        let original_mode = conv_repo.get_extra(&worker.conversation_id).unwrap()["session_mode"].clone();
        let original_model = worker.model.clone();
        task_manager.insert_mode_agent(&worker.conversation_id);
        task_manager.reset_kills();
        let spawned_before = broadcaster.events_by_name("team.agentSpawned").len();
        let removed_before = broadcaster.events_by_name("team.agentRemoved").len();
        let notices_before = broadcaster.events_by_name("team.teammateMessage").len();

        let outcome = svc
            .clear_agent_context_in_session("user-test", &created.id, &worker.slot_id)
            .await
            .unwrap();

        assert_eq!(outcome.reset_status, TeamContextResetStatus::Completed);
        assert_eq!(outcome.runtime_status, TeamContextResetRuntimeStatus::Ready);
        assert_eq!(outcome.preserved_unread_count, 1);
        assert_eq!(task_manager.kills(), vec![worker.conversation_id.clone()]);
        let extra = conv_repo.get_extra(&worker.conversation_id).unwrap();
        assert_eq!(extra["mock_acp_session_id"], serde_json::Value::Null);
        assert_eq!(extra["session_mode"], original_mode);
        assert_eq!(
            svc.get_team("user-test", &created.id)
                .await
                .unwrap()
                .assistants
                .into_iter()
                .find(|agent| agent.slot_id == worker.slot_id)
                .unwrap()
                .model,
            original_model
        );
        let unread = session
            .mailbox()
            .peek_unread(&created.id, &worker.slot_id)
            .await
            .unwrap();
        assert_eq!(unread.len(), 1);
        assert_eq!(unread[0].content, "stale unread");
        assert!(session.scheduler().take_needs_role_prompt(&worker.slot_id).await);
        assert_eq!(broadcaster.events_by_name("team.agentSpawned").len(), spawned_before);
        assert_eq!(broadcaster.events_by_name("team.agentRemoved").len(), removed_before);
        let notices = broadcaster.events_by_name("team.teammateMessage");
        assert_eq!(notices.len(), notices_before + 1);
        let notice: aionui_api_types::TeamContextResetNotice = serde_json::from_str(
            notices
                .last()
                .and_then(|event| event.data.get("content"))
                .and_then(serde_json::Value::as_str)
                .expect("semantic reset notice"),
        )
        .unwrap();
        assert_eq!(notice.kind, "context_reset");
        assert_eq!(notice.member_name, worker.name);
        assert_eq!(notice.runtime_status, TeamContextResetRuntimeStatus::Ready);
    }

    #[tokio::test]
    async fn clear_agent_context_rejects_queued_work_without_kill_or_anchor_change() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Clear Busy"))
            .await
            .unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        mark_member_runtime_ready(&session, &worker.slot_id);
        let lease = session
            .work_coordinator()
            .acquire_enqueue(EnqueueRequest {
                slot_id: worker.slot_id.clone(),
                role: TeamRunTargetRole::Teammate,
                source: WorkSource::UserMessage,
                binding: CausalBinding::UserVisible,
            })
            .unwrap();
        session
            .work_coordinator()
            .commit_enqueue(&lease, Some("queued-message".to_owned()))
            .unwrap();
        task_manager.reset_kills();

        let error = svc
            .clear_agent_context_in_session("user-test", &created.id, &worker.slot_id)
            .await
            .unwrap_err();

        assert!(matches!(
            error,
            TeamError::ContextResetUnavailable {
                availability: TeamContextResetAvailability::Busy,
                ..
            }
        ));
        assert!(task_manager.kills().is_empty());
        assert_eq!(
            conv_repo.get_extra(&worker.conversation_id).unwrap()["mock_acp_session_id"],
            "anchor"
        );
    }

    #[tokio::test]
    async fn clear_agent_context_rejects_stopped_session_without_starting_or_mutating_it() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Clear Stopped"))
            .await
            .unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();

        let error = svc
            .clear_agent_context("user-test", &created.id, &worker.slot_id)
            .await
            .unwrap_err();

        assert!(matches!(
            error,
            TeamError::ContextResetUnavailable {
                availability: TeamContextResetAvailability::SessionStopped,
                ..
            }
        ));
        assert!(!svc.sessions.contains_key(&created.id));
        assert!(task_manager.kills().is_empty());
        assert_eq!(
            conv_repo.get_extra(&worker.conversation_id).unwrap()["mock_acp_session_id"],
            "anchor"
        );
    }

    #[tokio::test]
    async fn clear_agent_context_reports_completed_when_fresh_runtime_attach_fails() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Clear Partial"))
            .await
            .unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        mark_member_runtime_ready(&session, &worker.slot_id);
        task_manager.insert_mode_agent(&worker.conversation_id);
        conv_repo.mark_runtime_attach_failed(&worker.conversation_id);

        let outcome = svc
            .clear_agent_context("user-test", &created.id, &worker.slot_id)
            .await
            .unwrap();

        assert_eq!(outcome.reset_status, TeamContextResetStatus::Completed);
        assert_eq!(outcome.runtime_status, TeamContextResetRuntimeStatus::Failed);
        assert_eq!(
            conv_repo.get_extra(&worker.conversation_id).unwrap()["mock_acp_session_id"],
            serde_json::Value::Null
        );
        let notices = broadcaster.events_by_name("team.teammateMessage");
        let notice: aionui_api_types::TeamContextResetNotice = serde_json::from_str(
            notices
                .last()
                .and_then(|event| event.data.get("content"))
                .and_then(serde_json::Value::as_str)
                .expect("partial-success semantic reset notice"),
        )
        .unwrap();
        assert_eq!(notice.runtime_status, TeamContextResetRuntimeStatus::Failed);
    }

    #[tokio::test]
    async fn clear_agent_context_rejects_wrong_owner_and_aionrs_before_kill() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", team_with_aionrs_worker_request("Clear Unsupported"))
            .await
            .unwrap();
        let butler = created.assistants.iter().find(|agent| agent.name == "Butler").unwrap();
        let lead = created.assistants.iter().find(|agent| agent.role == "lead").unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        task_manager.insert_mode_agent(&lead.conversation_id);
        task_manager.reset_kills();

        let ownership_error = svc
            .clear_agent_context("other-user", &created.id, &butler.slot_id)
            .await
            .unwrap_err();
        assert!(matches!(ownership_error, TeamError::TeamNotFound(_)));
        assert!(task_manager.kills().is_empty());

        let refreshed = svc.get_team("user-test", &created.id).await.unwrap();
        let leader_capability = &refreshed
            .assistants
            .iter()
            .find(|agent| agent.slot_id == lead.slot_id)
            .unwrap()
            .context_reset;
        assert!(!leader_capability.supported);
        assert_eq!(
            leader_capability.availability,
            TeamContextResetAvailability::LeaderNotTargetable
        );
        let unsupported_capability = &refreshed
            .assistants
            .iter()
            .find(|agent| agent.slot_id == butler.slot_id)
            .unwrap()
            .context_reset;
        assert!(!unsupported_capability.supported);
        assert_eq!(
            unsupported_capability.availability,
            TeamContextResetAvailability::Unsupported
        );

        let leader_error = svc
            .clear_agent_context("user-test", &created.id, &lead.slot_id)
            .await
            .unwrap_err();
        assert!(matches!(
            leader_error,
            TeamError::ContextResetLeaderNotTargetable { .. }
        ));
        assert!(task_manager.kills().is_empty());

        let unsupported = svc
            .clear_agent_context("user-test", &created.id, &butler.slot_id)
            .await
            .unwrap_err();
        assert!(matches!(unsupported, TeamError::MemberUnsupported { backend, .. } if backend == "aionrs"));
        assert!(task_manager.kills().is_empty());
    }

    #[tokio::test]
    async fn clear_messages_follow_normal_team_send_paths_without_resetting_context() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, repo, _task_manager, conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let mut request = two_agent_team_request("Clear Slash");
        request.agents[1].name = "My Worker".into();
        let created = svc.create_team("user-test", request).await.unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        let lead = created.assistants.iter().find(|agent| agent.role == "lead").unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        task_manager.insert_mode_agent(&lead.conversation_id);
        task_manager.insert_mode_agent(&worker.conversation_id);
        task_manager.reset_kills();

        let leader_ack = svc
            .send_message("user-test", &created.id, "/clear", None)
            .await
            .unwrap();
        let member_ack = svc
            .send_message_to_agent("user-test", &created.id, &worker.slot_id, "/clear", None)
            .await
            .unwrap();
        let named_ack = svc
            .send_message("user-test", &created.id, " \t/clear\t  My Worker \t", None)
            .await
            .unwrap();

        assert_eq!(leader_ack.run.target_slot_id, lead.slot_id);
        assert_eq!(named_ack.run.target_slot_id, lead.slot_id);
        let worker_messages = repo
            .list_messages_by_ids(std::slice::from_ref(&member_ack.message_id))
            .await
            .unwrap();
        assert!(
            worker_messages
                .iter()
                .any(|message| { message.id == member_ack.message_id && message.content == "/clear" })
        );
        assert_eq!(
            conv_repo.get_extra(&lead.conversation_id).unwrap()["mock_acp_session_id"],
            "anchor"
        );
        assert_eq!(
            conv_repo.get_extra(&worker.conversation_id).unwrap()["mock_acp_session_id"],
            "anchor"
        );
        assert!(broadcaster.events_by_name("team.teammateMessage").is_empty());
    }

    #[tokio::test]
    async fn no_work_reconciliation_rejects_replaced_session() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("No work replacement"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let old = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        svc.stop_session("user-test", &created.id).await.unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();

        let result = svc
            .complete_member_runtime_reconciliation(&created.id, "user-test", old, Vec::new())
            .await;
        assert!(matches!(result, Err(crate::TeamError::SessionNotFound(_))));
    }

    #[tokio::test]
    async fn replaced_session_cannot_publish_dynamic_runtime_ready() {
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_and_broadcaster();
        let created = svc
            .create_team("user-test", single_agent_team_request("Runtime ready generation fence"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let old = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        let agent = old.scheduler().list_agents().await.remove(0);

        svc.stop_session("user-test", &created.id).await.unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let ready_before = broadcaster
            .events_by_name("team.agentRuntimeStatusChanged")
            .into_iter()
            .filter(|event| event.data.get("status").and_then(serde_json::Value::as_str) == Some("ready"))
            .count();

        assert!(!svc.publish_member_runtime_ready_if_current(&old, &agent));
        let ready_after = broadcaster
            .events_by_name("team.agentRuntimeStatusChanged")
            .into_iter()
            .filter(|event| event.data.get("status").and_then(serde_json::Value::as_str) == Some("ready"))
            .count();
        assert_eq!(ready_after, ready_before, "old generations must not publish Ready");
    }

    #[tokio::test]
    async fn stale_cleanup_does_not_kill_replacement_runtime() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", single_agent_team_request("Cleanup fence"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let old = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        svc.stop_session("user-test", &created.id).await.unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let conversation_id = created.assistants[0].conversation_id.clone();
        task_manager.insert_mode_agent(&conversation_id);

        svc.cleanup_stale_member_runtime_task(&old, &conversation_id).await;

        assert!(task_manager.get_task(&conversation_id).is_some());
    }

    #[tokio::test]
    async fn idle_cleanup_stops_team_session_and_kills_all_members_when_team_is_collectable() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Idle Cleanup"))
            .await
            .unwrap();
        let lead = created.assistants.iter().find(|agent| agent.role == "lead").unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        task_manager.insert_idle_finished_agent(&lead.conversation_id);
        task_manager.insert_idle_finished_agent(&worker.conversation_id);

        svc.ensure_session("user-test", &created.id).await.unwrap();

        let unhandled = svc
            .cleanup_idle_team_runtime_tasks(vec![lead.conversation_id.clone()], &ActiveLeaseRegistry::new(), 300_000)
            .await;

        assert!(unhandled.is_empty());
        assert_eq!(svc.session_count_for_test(), 0);
        assert_eq!(task_manager.active_count(), 0);
    }

    #[tokio::test]
    async fn idle_cleanup_broadcasts_team_session_stopped() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Idle Cleanup Stopped Broadcast"))
            .await
            .unwrap();
        let lead = created.assistants.iter().find(|agent| agent.role == "lead").unwrap();
        let worker = created
            .assistants
            .iter()
            .find(|agent| agent.role == "teammate")
            .unwrap();
        task_manager.insert_idle_finished_agent(&lead.conversation_id);
        task_manager.insert_idle_finished_agent(&worker.conversation_id);

        svc.ensure_session("user-test", &created.id).await.unwrap();

        let unhandled = svc
            .cleanup_idle_team_runtime_tasks(vec![lead.conversation_id.clone()], &ActiveLeaseRegistry::new(), 300_000)
            .await;

        assert!(unhandled.is_empty());
        assert_eq!(svc.session_count_for_test(), 0);
        assert_eq!(task_manager.active_count(), 0);

        let stopped_events: Vec<_> = broadcaster
            .events_by_name("team.sessionStatusChanged")
            .into_iter()
            .filter(|event| event.data.get("status").and_then(serde_json::Value::as_str) == Some("stopped"))
            .collect();
        assert_eq!(
            stopped_events.len(),
            1,
            "idle cleanup must broadcast exactly one stopped status"
        );
        assert_eq!(
            stopped_events[0]
                .data
                .get("team_id")
                .and_then(serde_json::Value::as_str),
            Some(created.id.as_str())
        );
    }

    #[tokio::test]
    async fn explicit_stop_session_does_not_broadcast_team_session_stopped() {
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_and_broadcaster();
        let created = svc
            .create_team(
                "user-test",
                single_agent_team_request("Explicit Stop No Stopped Broadcast"),
            )
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();

        svc.stop_session("user-test", &created.id).await.unwrap();

        let stopped_count = broadcaster
            .events_by_name("team.sessionStatusChanged")
            .into_iter()
            .filter(|event| event.data.get("status").and_then(serde_json::Value::as_str) == Some("stopped"))
            .count();
        assert_eq!(stopped_count, 0, "explicit stop must not broadcast a stopped status");
    }

    #[test]
    fn idle_collectable_team_member_accepts_idle_pending_aionrs_runtime() {
        let task = AgentInstance::Mock(Arc::new(ModeSettingAgent::idle_pending_aionrs("aionrs-idle")));

        assert!(super::is_idle_collectable_team_member(&task, now_ms(), 300_000));
    }

    #[test]
    fn idle_collectable_team_member_rejects_running_aionrs_runtime() {
        let task = AgentInstance::Mock(Arc::new(
            ModeSettingAgent::accepts_mode("aionrs-running")
                .with_agent_type(AgentType::Aionrs)
                .with_status(Some(ConversationStatus::Running))
                .with_last_activity(now_ms() - 600_000),
        ));

        assert!(!super::is_idle_collectable_team_member(&task, now_ms(), 300_000));
    }

    #[tokio::test]
    async fn idle_cleanup_stops_team_session_when_aionrs_member_is_idle_pending() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", team_with_aionrs_worker_request("Idle Aionrs Cleanup"))
            .await
            .unwrap();
        let lead = created.assistants.iter().find(|agent| agent.role == "lead").unwrap();
        let acp_worker = created.assistants.iter().find(|agent| agent.name == "Worker").unwrap();
        let aionrs_worker = created.assistants.iter().find(|agent| agent.name == "Butler").unwrap();
        task_manager.insert_idle_finished_agent(&lead.conversation_id);
        task_manager.insert_idle_finished_agent(&acp_worker.conversation_id);
        task_manager.insert_idle_pending_aionrs_agent(&aionrs_worker.conversation_id);

        svc.ensure_session("user-test", &created.id).await.unwrap();

        let unhandled = svc
            .cleanup_idle_team_runtime_tasks(
                vec![lead.conversation_id.clone(), acp_worker.conversation_id.clone()],
                &ActiveLeaseRegistry::new(),
                300_000,
            )
            .await;

        assert!(unhandled.is_empty());
        assert_eq!(svc.session_count_for_test(), 0);
        assert_eq!(task_manager.active_count(), 0);
    }

    #[tokio::test]
    async fn team_idle_cleanup_coordinator_delegates_to_team_service() {
        let task_manager = Arc::new(MutableTaskManager::new());
        let (svc, _repo, _task_manager, _conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager.clone());
        let created = svc
            .create_team("user-test", two_agent_team_request("Idle Coordinator"))
            .await
            .unwrap();
        for agent in &created.assistants {
            task_manager.insert_idle_finished_agent(&agent.conversation_id);
        }

        svc.ensure_session("user-test", &created.id).await.unwrap();
        let coordinator = TeamIdleCleanupCoordinator::new(svc.clone(), Arc::new(ActiveLeaseRegistry::new()));

        let unhandled = coordinator
            .cleanup_idle_conversations(vec![created.assistants[0].conversation_id.clone()], 300_000)
            .await;

        assert!(unhandled.is_empty());
        assert_eq!(svc.session_count_for_test(), 0);
        assert_eq!(task_manager.active_count(), 0);
    }

    #[tokio::test]
    async fn manual_add_agent_in_active_session_emits_runtime_ready_after_background_attach() {
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_and_broadcaster();
        let created = svc
            .create_team("user-test", single_agent_team_request("Manual Runtime Events"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();

        let added = svc
            .add_agent(
                "user-test",
                &created.id,
                AddAgentRequest {
                    name: "Worker".to_owned(),
                    role: "teammate".to_owned(),
                    backend: Some("acp".to_owned()),
                    model: "claude".to_owned(),
                    assistant_id: None,
                },
            )
            .await
            .unwrap();

        let events = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                let events = broadcaster.events_by_name("team.agentRuntimeStatusChanged");
                let added_events: Vec<_> = events
                    .into_iter()
                    .filter(|event| {
                        event.data.get("slot_id").and_then(serde_json::Value::as_str) == Some(added.slot_id.as_str())
                    })
                    .collect();
                if added_events
                    .iter()
                    .any(|event| event.data.get("status").and_then(serde_json::Value::as_str) == Some("ready"))
                {
                    break added_events;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("runtime ready event should be emitted");
        let statuses: Vec<&str> = events
            .iter()
            .map(|event| event.data.get("status").and_then(serde_json::Value::as_str).unwrap())
            .collect();

        assert_eq!(statuses, vec!["pending", "ready"]);
        let session = Arc::clone(&svc.sessions.get(&created.id).expect("session").session);
        assert_eq!(session.event_loops().len(), 2, "new slot must own one event loop");
        assert!(session.event_loops().has(&added.slot_id));
        assert_eq!(
            session.member_runtimes().snapshot(&added.slot_id),
            crate::member_runtime::MemberRuntimeSnapshot::Ready
        );
    }

    #[tokio::test]
    async fn dynamic_member_is_reserved_before_membership_event() {
        let (svc, _repo, _task_manager, _conv_repo, broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_and_broadcaster();
        let created = svc
            .create_team("user-test", single_agent_team_request("Reservation ordering"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &created.id).await.unwrap();
        let session = Arc::clone(&svc.sessions.get(&created.id).unwrap().session);
        let observed = Arc::new(std::sync::Mutex::new(None));
        let observed_for_event = Arc::clone(&observed);
        broadcaster.set_observer(Arc::new(move |event| {
            if event.name != crate::events::TEAM_AGENT_SPAWNED_EVENT {
                return;
            }
            let slot_id = event
                .data
                .get("assistant")
                .and_then(|assistant| assistant.get("slot_id"))
                .and_then(serde_json::Value::as_str);
            if let Some(slot_id) = slot_id {
                *observed_for_event.lock().unwrap() = Some(session.member_runtimes().snapshot(slot_id));
            }
        }));

        svc.add_agent(
            "user-test",
            &created.id,
            AddAgentRequest {
                name: "Worker".to_owned(),
                role: "teammate".to_owned(),
                backend: Some("acp".to_owned()),
                model: "claude".to_owned(),
                assistant_id: None,
            },
        )
        .await
        .unwrap();

        assert!(matches!(
            observed.lock().unwrap().as_ref(),
            Some(
                crate::member_runtime::MemberRuntimeSnapshot::Attaching { .. }
                    | crate::member_runtime::MemberRuntimeSnapshot::Ready
            )
        ));
    }

    #[tokio::test]
    async fn set_session_mode_persists_team_mode_and_new_agents_inherit_it() {
        let (svc, repo, _task_manager, conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Team Mode Seed"))
            .await
            .unwrap();

        svc.set_session_mode("user-test", &created.id, "full_auto")
            .await
            .unwrap();

        let row = repo
            .get_team("user-test", &created.id)
            .await
            .unwrap()
            .expect("team row");
        assert_eq!(row.session_mode.as_deref(), Some("full_auto"));

        let added = svc
            .add_agent(
                "user-test",
                &created.id,
                AddAgentRequest {
                    name: "Worker".to_owned(),
                    role: "teammate".to_owned(),
                    backend: Some("acp".to_owned()),
                    model: "claude".to_owned(),
                    assistant_id: None,
                },
            )
            .await
            .unwrap();
        let extra = conv_repo
            .get_extra(&added.conversation_id)
            .expect("added conversation extra");

        assert_eq!(
            extra.get("session_mode").and_then(serde_json::Value::as_str),
            Some("full_auto")
        );
    }

    #[tokio::test]
    async fn set_session_mode_does_not_persist_agent_seed_when_active_runtime_rejects_mode() {
        let accepting_conversation_id = "conv-accepts";
        let rejecting_conversation_id = "conv-rejects";
        let task_manager = Arc::new(StaticTaskManager::new(HashMap::from([
            (
                accepting_conversation_id.to_owned(),
                AgentInstance::Mock(Arc::new(ModeSettingAgent::accepts_mode(accepting_conversation_id))),
            ),
            (
                rejecting_conversation_id.to_owned(),
                AgentInstance::Mock(Arc::new(ModeSettingAgent::rejects_mode(
                    rejecting_conversation_id,
                    "Value 'read-only' is not selectable for config option 'mode'",
                ))),
            ),
        ])));
        let (svc, repo, _task_manager, conv_repo, _broadcaster) =
            setup_with_factory_metadata_team_repo_conversation_repo_broadcaster_and_task_manager(task_manager);
        let created = svc
            .create_team("user-test", single_agent_team_request("Partial Mode Seed"))
            .await
            .unwrap();
        let mut row = repo
            .get_team("user-test", &created.id)
            .await
            .unwrap()
            .expect("team row");
        row.agents = serde_json::json!([
            {
                "slot_id": "slot-accepts",
                "name": "Codex CLI",
                "role": "lead",
                "conversation_id": accepting_conversation_id,
                "backend": "codex",
                "model": "openai.gpt-5.5",
                "assistant_id": "bare:codex"
            },
            {
                "slot_id": "slot-rejects",
                "name": "Claude Code",
                "role": "teammate",
                "conversation_id": rejecting_conversation_id,
                "backend": "claude",
                "model": "global.anthropic.claude-opus-4-8",
                "assistant_id": "bare:claude"
            }
        ])
        .to_string();
        repo.update_team(
            "user-test",
            &created.id,
            &aionui_db::UpdateTeamParams {
                agents: Some(row.agents),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        conv_repo
            .create(&aionui_db::models::ConversationRow {
                id: accepting_conversation_id.to_owned(),
                user_id: "user-test".to_owned(),
                name: "Codex CLI".to_owned(),
                r#type: AgentType::Acp.serde_name().to_owned(),
                extra: serde_json::json!({
                    "current_mode_id": "default",
                    "session_mode": "default"
                })
                .to_string(),
                model: None,
                status: Some("pending".to_owned()),
                source: None,
                channel_chat_id: None,
                pinned: false,
                pinned_at: None,
                created_at: now_ms(),
                updated_at: now_ms(),
                project_id: None,
                folder_id: None,
                name_source: None,
            })
            .await
            .unwrap();
        conv_repo
            .create(&aionui_db::models::ConversationRow {
                id: rejecting_conversation_id.to_owned(),
                user_id: "user-test".to_owned(),
                name: "Claude Code".to_owned(),
                r#type: AgentType::Acp.serde_name().to_owned(),
                extra: serde_json::json!({
                    "current_mode_id": "default",
                    "session_mode": "default"
                })
                .to_string(),
                model: None,
                status: Some("pending".to_owned()),
                source: None,
                channel_chat_id: None,
                pinned: false,
                pinned_at: None,
                created_at: now_ms(),
                updated_at: now_ms(),
                project_id: None,
                folder_id: None,
                name_source: None,
            })
            .await
            .unwrap();

        svc.set_session_mode("user-test", &created.id, "read-only")
            .await
            .unwrap();

        let team = repo
            .get_team("user-test", &created.id)
            .await
            .unwrap()
            .expect("team row");
        assert_eq!(team.session_mode.as_deref(), Some("read-only"));

        let accepting_extra = conv_repo.get_extra(accepting_conversation_id).unwrap();
        assert_eq!(
            accepting_extra.get("session_mode").and_then(serde_json::Value::as_str),
            Some("read-only")
        );

        let rejecting_extra = conv_repo.get_extra(rejecting_conversation_id).unwrap();
        assert_eq!(
            rejecting_extra.get("session_mode").and_then(serde_json::Value::as_str),
            Some("default")
        );
    }

    #[tokio::test]
    async fn run_state_returns_none_without_session_and_does_not_create_session() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Run State"))
            .await
            .unwrap();
        svc.stop_session("user-test", &created.id).await.unwrap();

        assert_eq!(svc.session_count_for_test(), 0);

        let state = svc.get_run_state("user-test", &created.id).await.unwrap();

        assert!(state.active_run.is_none());
        assert_eq!(svc.session_count_for_test(), 0);
    }

    #[tokio::test]
    async fn config_options_returns_snapshot_without_creating_team_session() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Config Options"))
            .await
            .unwrap();
        let conversation_id = &created.assistants[0].conversation_id;

        assert_eq!(svc.session_count_for_test(), 0);

        let options = svc
            .get_conversation_config_options("user-test", &created.id, conversation_id)
            .await
            .unwrap();

        assert_eq!(options.config_options[0].id, "model");
        assert_eq!(svc.session_count_for_test(), 0);
    }

    #[tokio::test]
    async fn run_state_returns_current_active_payload() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Active Run State"))
            .await
            .unwrap();

        let ack = svc.send_message("user-test", &created.id, "hello", None).await.unwrap();
        let state = svc.get_run_state("user-test", &created.id).await.unwrap();
        let active_run = state.active_run.expect("active run state");

        assert_eq!(active_run.team_id, created.id);
        assert_eq!(active_run.team_run_id, ack.run.team_run_id);
        assert_eq!(active_run.status, ack.run.status);
        assert_eq!(active_run.target_slot_id, ack.run.target_slot_id);
        assert_eq!(active_run.target_role, ack.run.target_role);
        assert_eq!(active_run.queued_intent_count, 1);
        assert_eq!(active_run.slot_work.len(), 1);
        assert_eq!(active_run.slot_work[0].slot_id, ack.run.slot_work[0].slot_id);
    }

    #[tokio::test]
    async fn config_options_return_member_runtime_snapshot() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Team Config"))
            .await
            .unwrap();
        let conversation_id = created.assistants[0].conversation_id.clone();

        let response = svc
            .get_conversation_config_options("user-test", &created.id, &conversation_id)
            .await
            .unwrap();

        let model = response
            .config_options
            .iter()
            .find(|option| option.id == "model")
            .expect("model config option");
        assert_eq!(model.current_value.as_deref(), Some("claude"));
    }

    fn routed_assignment(
        slot_id: &str,
        models: &[(&str, bool)],
        effort: Option<&str>,
    ) -> crate::dispatcher::DispatchAssignment {
        crate::dispatcher::DispatchAssignment {
            task_id: "task-1".into(),
            target_slot_id: slot_id.into(),
            routed_models: models
                .iter()
                .map(|(model, provider_scoped)| crate::dispatcher::RoutedModel {
                    model: (*model).into(),
                    provider_scoped: *provider_scoped,
                })
                .collect(),
            routed_effort: effort.map(str::to_owned),
        }
    }

    #[tokio::test]
    async fn routed_settings_apply_effort_but_skip_a_model_the_worker_does_not_offer() {
        let (svc, _repo, _task_manager, conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Routed Codex"))
            .await
            .unwrap();
        let conversation_id = created.assistants[0].conversation_id.clone();
        conv_repo.set_extra_value(
            &conversation_id,
            "mock_offered_models",
            serde_json::json!(["claude", "gpt-6.2-sol", "gpt-6-luna"]),
        );
        conv_repo.set_extra_value(
            &conversation_id,
            "mock_effort_options",
            serde_json::json!(["low", "medium", "high"]),
        );
        let team = svc.load_owned_team("user-test", &created.id).await.unwrap();
        let agent = team.agents[0].clone();

        // A generic "sonnet" template entry must not land on a backend without it.
        let assignment = routed_assignment(&agent.slot_id, &[("sonnet", false)], Some("high"));
        svc.apply_routed_worker_settings("user-test", &created.id, &agent, &assignment)
            .await;

        let extra = conv_repo.get_extra(&conversation_id).unwrap();
        assert_eq!(extra["current_model_id"], "claude", "model must be left alone");
        assert_eq!(extra["effort"], "high", "routed effort must be applied");
    }

    #[tokio::test]
    async fn routed_settings_switch_to_an_offered_model_and_persist_it() {
        let (svc, _repo, _task_manager, conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Routed Claude"))
            .await
            .unwrap();
        let conversation_id = created.assistants[0].conversation_id.clone();
        conv_repo.set_extra_value(
            &conversation_id,
            "mock_offered_models",
            serde_json::json!(["claude", "sonnet", "haiku"]),
        );
        let team = svc.load_owned_team("user-test", &created.id).await.unwrap();
        let agent = team.agents[0].clone();

        let assignment = routed_assignment(&agent.slot_id, &[("gpt-6-luna", false), ("haiku", false)], Some("high"));
        svc.apply_routed_worker_settings("user-test", &created.id, &agent, &assignment)
            .await;

        let extra = conv_repo.get_extra(&conversation_id).unwrap();
        assert_eq!(extra["current_model_id"], "haiku");
        assert!(
            extra.get("effort").is_none(),
            "no thought-level option, so effort is skipped"
        );
        let reloaded = svc.load_owned_team("user-test", &created.id).await.unwrap();
        assert_eq!(reloaded.agents[0].model, "haiku", "roster must follow the switch");
    }

    #[tokio::test]
    async fn config_options_reports_runtime_not_ready_for_member_conversation() {
        let (svc, _repo, _task_manager, conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Team Config Pending"))
            .await
            .unwrap();
        let conversation_id = created.assistants[0].conversation_id.clone();
        conv_repo.mark_runtime_not_ready(&conversation_id);

        let err = svc
            .get_conversation_config_options("user-test", &created.id, &conversation_id)
            .await
            .expect_err("member runtime readiness should be reported distinctly");

        assert!(matches!(
            err,
            crate::error::TeamError::RuntimeNotReady {
                conversation_id: ref id
            } if id == &conversation_id
        ));
    }

    #[tokio::test]
    async fn config_options_reject_non_member_conversation() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Team Config Reject"))
            .await
            .unwrap();

        let err = svc
            .get_conversation_config_options("user-test", &created.id, "other-conversation")
            .await
            .expect_err("non-member conversation must be rejected");

        assert!(matches!(err, crate::error::TeamError::AgentNotFound(_)));
    }

    #[tokio::test]
    async fn config_options_reject_cross_user_access() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Team Config Owner"))
            .await
            .unwrap();
        let conversation_id = created.assistants[0].conversation_id.clone();

        let err = svc
            .get_conversation_config_options("other-user", &created.id, &conversation_id)
            .await
            .expect_err("team config options must reject cross-user access");

        assert!(matches!(err, crate::error::TeamError::TeamNotFound(_)));
    }

    #[tokio::test]
    async fn m2_handoff_agent_writes_and_archives_state_md_for_lead() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Handoff Team"))
            .await
            .unwrap();
        let lead_slot = created.assistants[0].slot_id.clone();

        let first = svc
            .handoff_agent(
                "user-test",
                &created.id,
                &lead_slot,
                aionui_api_types::TeamHandoffRequest {
                    reason: Some("first_rotation".into()),
                    summary: Some("Working on M2 handoff".into()),
                    force_now: false,
                },
            )
            .await
            .unwrap();
        assert_eq!(first.slot_id, lead_slot);
        assert!(std::path::Path::new(&first.state_path).exists());
        assert!(first.archived_path.is_none());

        let second = svc
            .handoff_agent(
                "user-test",
                &created.id,
                &lead_slot,
                aionui_api_types::TeamHandoffRequest {
                    reason: Some("second_rotation".into()),
                    summary: Some("Continuing M2".into()),
                    force_now: false,
                },
            )
            .await
            .unwrap();
        assert!(second.archived_path.is_some());
        assert!(std::path::Path::new(second.archived_path.as_ref().unwrap()).exists());
    }

    #[tokio::test]
    async fn m3_pause_and_resume_team_persists_state() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Pause Team"))
            .await
            .unwrap();

        let paused = svc.pause_team("user-test", &created.id).await.unwrap();
        assert!(paused.paused);
        let settings = svc.get_efficiency_settings("user-test", &created.id).await.unwrap();
        assert!(settings.paused);

        let resumed = svc.resume_team("user-test", &created.id).await.unwrap();
        assert!(!resumed.paused);
        let settings = svc.get_efficiency_settings("user-test", &created.id).await.unwrap();
        assert!(!settings.paused);
    }

    #[tokio::test]
    async fn m3_lead_only_chat_rejects_direct_worker_messages() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Lead Only Team"))
            .await
            .unwrap();
        let worker = svc
            .add_agent(
                "user-test",
                &created.id,
                AddAgentRequest {
                    name: "Worker-1".into(),
                    role: "teammate".into(),
                    backend: Some("acp".into()),
                    model: "claude".into(),
                    assistant_id: None,
                },
            )
            .await
            .unwrap();

        svc.update_efficiency_settings(
            "user-test",
            &created.id,
            aionui_api_types::UpdateTeamEfficiencySettingsRequest {
                lead_only_chat: Some(true),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let err = svc
            .send_message_to_agent("user-test", &created.id, &worker.slot_id, "bypass lead", None)
            .await
            .expect_err("direct message to worker must be rejected in lead-only mode");
        assert!(matches!(err, TeamError::Forbidden(_)));
    }

    #[tokio::test]
    async fn m3_task_result_roundtrips_markdown_file() {
        let (svc, repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Result Team"))
            .await
            .unwrap();
        repo.create_task(
            "user-test",
            &aionui_db::models::TeamTaskRow {
                id: "t-res-1".into(),
                team_id: created.id.clone(),
                subject: "Build feature".into(),
                description: None,
                status: "completed".into(),
                owner: None,
                blocked_by: "[]".into(),
                blocks: "[]".into(),
                metadata: None,
                kind: Some("implement".into()),
                task_class: Some("standard".into()),
                requires_review: false,
                exclusive_resource: None,
                contract: None,
                result_path: None,
                created_at: 1,
                updated_at: 2,
            },
        )
        .await
        .unwrap();

        let rel = svc
            .write_task_result(&created.id, "t-res-1", "STATUS: completed\nSUMMARY: All tests pass.")
            .await
            .unwrap();
        assert!(rel.ends_with("t-res-1/result.md"));

        let res = svc.get_task_result("user-test", &created.id, "t-res-1").await.unwrap();
        assert!(res.exists);
        assert!(res.content.unwrap().contains("All tests pass."));
    }

    #[tokio::test]
    async fn m4_switch_lead_provider_updates_backend_and_saves_handoff() {
        use crate::service::spawn_support::tests::agent_metadata_row;
        let (svc, _repo, _task_manager, conv_repo, broadcaster) =
            crate::test_utils::workspace_harness::setup_with_agent_metadata_rows(vec![agent_metadata_row(
                "codex",
                Some("codex-full-auto"),
            )]);
        let created = svc
            .create_team("user-test", single_agent_team_request("Switch Lead Team"))
            .await
            .unwrap();

        let switched = svc
            .switch_lead_provider(
                "user-test",
                &created.id,
                aionui_api_types::SwitchLeadProviderRequest {
                    backend: "codex".into(),
                    model: Some("gpt-5.3-codex".into()),
                    reason: Some("limit_reached".into()),
                    force_now: false,
                },
            )
            .await
            .unwrap();
        assert_eq!(switched.backend, "codex");
        assert_eq!(switched.model, "gpt-5.3-codex");
        assert!(switched.divider_message.contains("codex"));
        assert!(
            broadcaster
                .events_by_name(crate::events::TEAMMATE_MESSAGE_EVENT)
                .iter()
                .any(|event| event.data["content"] == switched.divider_message)
        );
        assert!(std::path::Path::new(&switched.state_path).exists());

        let reloaded = svc.get_team("user-test", &created.id).await.unwrap();
        assert_eq!(reloaded.assistants[0].backend, "codex");
        assert_eq!(reloaded.assistants[0].model, "gpt-5.3-codex");

        // The new CLI's own auto-approve mode is seeded, not the old backend's.
        let extra = conv_repo.get_extra(&reloaded.assistants[0].conversation_id).unwrap();
        assert_eq!(extra["backend"], "codex");
        assert_eq!(extra["session_mode"], "codex-full-auto");
        assert_eq!(extra["agent_id"], "agent-codex");
    }

    #[tokio::test]
    async fn active_lead_switch_finishes_when_attach_refreshes_membership() {
        use crate::service::spawn_support::tests::agent_metadata_row;
        let (svc, ..) = crate::test_utils::workspace_harness::setup_with_agent_metadata_rows(vec![agent_metadata_row(
            "codex",
            Some("codex-full-auto"),
        )]);
        let team = svc
            .create_team("user-test", single_agent_team_request("Active Lead"))
            .await
            .unwrap();
        svc.ensure_session("user-test", &team.id).await.unwrap();
        let switched = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            svc.switch_lead_provider(
                "user-test",
                &team.id,
                aionui_api_types::SwitchLeadProviderRequest {
                    backend: "codex".into(),
                    model: None,
                    reason: None,
                    force_now: false,
                },
            ),
        )
        .await
        .expect("Lead attach must not wait on its own membership lock")
        .unwrap();
        assert!(matches!(switched.runtime_status, TeamContextResetRuntimeStatus::Ready));
    }

    #[tokio::test]
    async fn switch_lead_provider_uses_destination_default_and_preserves_same_provider_model() {
        use crate::service::spawn_support::tests::agent_metadata_row;
        let mut codex = agent_metadata_row("codex", None);
        codex.available_models = Some(r#"{"current_model_id":"codex-default"}"#.into());
        let (svc, _, _, conversations, _) =
            crate::test_utils::workspace_harness::setup_with_agent_metadata_rows(vec![codex]);
        let team = svc
            .create_team("user-test", single_agent_team_request("Defaults"))
            .await
            .unwrap();
        for (model, expected) in [(None, "codex-default"), (Some("custom"), "custom"), (None, "custom")] {
            let switched = svc
                .switch_lead_provider(
                    "user-test",
                    &team.id,
                    aionui_api_types::SwitchLeadProviderRequest {
                        backend: "codex".into(),
                        model: model.map(str::to_owned),
                        reason: None,
                        force_now: false,
                    },
                )
                .await
                .unwrap();
            assert_eq!(switched.model, expected);
            let agent = &svc.get_team("user-test", &team.id).await.unwrap().assistants[0];
            assert_eq!(agent.model, expected);
            assert_eq!(
                conversations.get_extra(&agent.conversation_id).unwrap()["current_model_id"],
                expected
            );
        }
    }

    #[tokio::test]
    async fn switch_lead_provider_rejects_unknown_or_cross_type_backend_without_changes() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Switch Reject Team"))
            .await
            .unwrap();
        let before = svc.get_team("user-test", &created.id).await.unwrap();

        for backend in ["not-a-backend", "aionrs"] {
            let err = svc
                .switch_lead_provider(
                    "user-test",
                    &created.id,
                    aionui_api_types::SwitchLeadProviderRequest {
                        backend: backend.into(),
                        model: Some("some-model".into()),
                        reason: None,
                        force_now: false,
                    },
                )
                .await
                .expect_err("invalid target backend must be rejected");
            assert!(matches!(err, TeamError::InvalidRequest(_)), "{backend}: {err:?}");
        }

        let after = svc.get_team("user-test", &created.id).await.unwrap();
        assert_eq!(after.assistants[0].backend, before.assistants[0].backend);
        assert_eq!(after.assistants[0].model, before.assistants[0].model);
    }

    #[tokio::test]
    async fn auto_handoff_never_rotates_the_lead() {
        let (svc, _repo, _task_manager, _conv_repo) = setup_with_factory_metadata_team_repo_and_conversation_repo();
        let created = svc
            .create_team("user-test", single_agent_team_request("Auto Handoff Lead"))
            .await
            .unwrap();
        let lead_slot = created.assistants[0].slot_id.clone();
        let workspace = svc.load_owned_team("user-test", &created.id).await.unwrap().workspace;

        svc.trigger_auto_handoff(&created.id, &lead_slot, "context_budget")
            .await
            .unwrap();

        let state_path = crate::state_files::member_state_path(&workspace, &created.id, &lead_slot);
        assert!(!state_path.exists(), "automatic rotation must not touch the Lead");
    }
}
