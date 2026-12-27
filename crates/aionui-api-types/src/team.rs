use aionui_common::TimestampMs;
use serde::{Deserialize, Deserializer, Serialize};

use crate::TeamMcpStdioConfig;
use crate::chat_file::ChatFileRef;
use crate::{ConversationMcpStatus, SessionMcpServer};

// ---------------------------------------------------------------------------
// A. Team management — Request DTOs
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// B. Team MCP selection
// ---------------------------------------------------------------------------

/// One assistant's explicitly selected MCP servers, ready to freeze into a
/// team member conversation's final runtime snapshot fields.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamMcpSelection {
    /// Complete explicit selection, including builtin ids. This preserves the
    /// assistant binding fingerprint even when a selected row is malformed or
    /// currently unavailable.
    pub selected_ids: Vec<String>,
    /// Selected non-builtin MCP row ids.
    pub mcp_server_ids: Vec<String>,
    /// Selected builtin MCP servers in neutral form (stdio launch commands
    /// already resolved).
    pub session_mcp_servers: Vec<SessionMcpServer>,
    /// Preclassified failures for selected builtin rows that could not be
    /// converted into a runtime server. Valid rows are classified per agent
    /// when the full runtime snapshot is built.
    pub mcp_statuses: Vec<ConversationMcpStatus>,
}

/// Stable representation used to deduplicate assistant MCP binding refreshes.
pub fn assistant_mcp_binding_fingerprint(ids: &[String]) -> String {
    let mut ids = ids.to_vec();
    ids.sort();
    ids.dedup();
    serde_json::to_string(&ids).unwrap_or_else(|_| "[]".to_owned())
}

/// Input for a single agent when creating a team or adding an agent.
///
/// Each agent gets its own conversation. Create requests must include exactly
/// one agent with role `lead` or `leader`; that explicit role becomes the team
/// lead.
#[derive(Debug, Clone)]
pub struct TeamAgentInput {
    pub name: String,
    pub role: String,
    pub backend: Option<String>,
    pub model: String,
    pub assistant_id: Option<String>,
    /// Deprecated request-side field retained so old clients receive a clear
    /// validation error instead of silently reusing a solo conversation.
    ///
    /// New Team creation requests must omit this field or set it to null/empty.
    pub conversation_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct TeamAgentInputCompat {
    #[serde(default)]
    pub assistant_id: Option<String>,
    pub name: String,
    pub role: String,
    pub model: String,
    #[serde(default)]
    pub conversation_id: Option<String>,
}

fn normalize_assistant_id(assistant_id: Option<String>) -> Option<String> {
    assistant_id
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

impl<'de> Deserialize<'de> for TeamAgentInput {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = TeamAgentInputCompat::deserialize(deserializer)?;
        let assistant_id =
            normalize_assistant_id(raw.assistant_id).ok_or_else(|| serde::de::Error::missing_field("assistant_id"))?;

        Ok(Self {
            name: raw.name,
            role: raw.role,
            backend: None,
            model: raw.model,
            assistant_id: Some(assistant_id),
            conversation_id: raw.conversation_id,
        })
    }
}

/// Request body for `POST /api/teams`.
///
/// Creates a team with the given name and agent list.
/// Exactly one agent with role `lead` or `leader` is designated as the lead.
#[derive(Debug, Deserialize)]
pub struct CreateTeamRequest {
    pub name: String,
    #[serde(alias = "assistants")]
    pub agents: Vec<TeamAgentInput>,
    #[serde(default)]
    pub workspace: Option<String>,
}

/// Request body for `PATCH /api/teams/:id/name`.
#[derive(Debug, Deserialize)]
pub struct RenameTeamRequest {
    pub name: String,
}

// ---------------------------------------------------------------------------
// B. Agent management — Request DTOs
// ---------------------------------------------------------------------------

/// Request body for `POST /api/teams/:id/agents`.
///
/// Adds a new agent to an existing team. A conversation is
/// created automatically for the new agent.
#[derive(Debug)]
pub struct AddAgentRequest {
    pub name: String,
    pub role: String,
    pub backend: Option<String>,
    pub model: String,
    pub assistant_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AddAgentRequestCompat {
    #[serde(default)]
    assistant: Option<TeamAgentInput>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    role: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    assistant_id: Option<String>,
}

impl<'de> Deserialize<'de> for AddAgentRequest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = AddAgentRequestCompat::deserialize(deserializer)?;
        if let Some(assistant) = raw.assistant {
            return Ok(Self {
                name: assistant.name,
                role: assistant.role,
                backend: None,
                model: assistant.model,
                assistant_id: assistant.assistant_id,
            });
        }

        let name = raw.name.ok_or_else(|| serde::de::Error::missing_field("name"))?;
        let role = raw.role.ok_or_else(|| serde::de::Error::missing_field("role"))?;
        let model = raw.model.ok_or_else(|| serde::de::Error::missing_field("model"))?;
        let assistant_id =
            normalize_assistant_id(raw.assistant_id).ok_or_else(|| serde::de::Error::missing_field("assistant_id"))?;

        Ok(Self {
            name,
            role,
            backend: None,
            model,
            assistant_id: Some(assistant_id),
        })
    }
}

/// Request body for `PATCH /api/teams/:id/agents/:slotId/name`.
#[derive(Debug, Deserialize)]
pub struct RenameAgentRequest {
    pub name: String,
}

// ---------------------------------------------------------------------------
// C. Team runtime context — persisted conversation.extra contract
// ---------------------------------------------------------------------------

/// Typed Team binding decoded from a team-owned conversation's `extra`.
///
/// This is the runtime-build contract consumed after `SessionContextBuilder`
/// has parsed persisted JSON. `team_id` is the ownership marker; `slot_id`
/// and `role` identify the agent slot when the conversation is attached to an
/// active Team session.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamSessionBinding {
    pub team_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default)]
    pub runtime_seed: TeamRuntimeSeed,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp: Option<TeamMcpRuntimeConfig>,
}

impl TeamSessionBinding {
    pub fn from_extra_str(extra: &str) -> Result<Option<Self>, serde_json::Error> {
        let value: serde_json::Value = serde_json::from_str(extra)?;
        Self::from_extra_value(&value)
    }

    pub fn from_extra_value(extra: &serde_json::Value) -> Result<Option<Self>, serde_json::Error> {
        let Some(team_id) = extra_string_field(extra, "teamId") else {
            return Ok(None);
        };

        let mcp = match extra.get("team_mcp_stdio_config").cloned() {
            Some(value) if !value.is_null() => Some(TeamMcpRuntimeConfig {
                stdio: serde_json::from_value(value)?,
            }),
            _ => None,
        };

        Ok(Some(Self {
            team_id,
            slot_id: extra_string_field(extra, "slot_id"),
            role: extra_string_field(extra, "role"),
            runtime_seed: TeamRuntimeSeed {
                backend: extra_string_field(extra, "backend"),
                session_mode: extra_string_field(extra, "session_mode"),
                current_model_id: extra_string_field(extra, "current_model_id"),
            },
            mcp,
        }))
    }

    pub fn team_id_marker_from_extra_str(extra: &str) -> Option<String> {
        let value: serde_json::Value = serde_json::from_str(extra).ok()?;
        extra_string_field(&value, "teamId")
    }
}

fn extra_string_field(extra: &serde_json::Value, key: &str) -> Option<String> {
    extra
        .get(key)
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .map(str::to_owned)
}

/// Startup seed values Team provisioning persists for runtime build.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamRuntimeSeed {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_model_id: Option<String>,
}

/// Typed Team MCP runtime configuration.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamMcpRuntimeConfig {
    pub stdio: TeamMcpStdioConfig,
}

// ---------------------------------------------------------------------------
// D. Message & session — Request DTOs
// ---------------------------------------------------------------------------

/// Request body for `POST /api/teams/:id/messages`.
///
/// Sends a user message to the team lead's mailbox, triggering a
/// wake cycle. `files` is optional and — when present — forwarded
/// to the underlying agent together with the wake payload.
#[derive(Debug, Deserialize)]
pub struct SendTeamMessageRequest {
    pub content: String,
    #[serde(default)]
    pub files: Option<Vec<ChatFileRef>>,
}

/// Request body for `POST /api/teams/:id/agents/:slotId/messages`.
///
/// Sends a user message directly to a specific agent's mailbox.
/// `files` semantics match [`SendTeamMessageRequest`].
#[derive(Debug, Deserialize)]
pub struct SendAgentMessageRequest {
    pub content: String,
    #[serde(default)]
    pub files: Option<Vec<ChatFileRef>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamQueuedPolicy {
    #[default]
    Retain,
    Discard,
}

#[derive(Debug, Deserialize)]
pub struct InterruptTeamAgentRequest {
    pub message: String,
    #[serde(default)]
    pub files: Option<Vec<ChatFileRef>>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub queued_policy: TeamQueuedPolicy,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamInterruptOutcome {
    Interrupted,
    QueuedNoActiveTurn,
    CompletedRace,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamRunTargetRole {
    Lead,
    Teammate,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamRunStatus {
    Accepted,
    Running,
    Cancelling,
    Completed,
    Cancelled,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamRunSource {
    UserMessage,
    /// A team run opened by a system/lifecycle wake (member add/remove,
    /// recovery drain, idle settle, spawn welcome) rather than a user message,
    /// so every agent turn runs inside exactly one run and run-scoped tools are
    /// always permitted. Distinguished from `UserMessage` for observability.
    SystemLifecycle,
}

#[derive(Debug, Deserialize)]
pub struct CancelTeamRunRequest {
    #[serde(default)]
    pub target_slot_id: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct CancelTeamChildTurnRequest {
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct PauseTeamSlotRequest {
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamRunAckResponse {
    pub enqueue_status: TeamMessageEnqueueStatus,
    pub message_id: String,
    pub run: TeamRunPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamSlotWorkState {
    Idle,
    Queued,
    Starting,
    Running,
    Paused,
    Blocked,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamSlotBlockedReason {
    RuntimeStarting,
    RuntimeFailed,
    Removing,
    SessionStopped,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamMessageEnqueueStatus {
    Accepted,
    Queued,
    BlockedRuntimeStarting,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamSlotWorkPayload {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota_retry_at_ms: Option<TimestampMs>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_since_ms: Option<TimestampMs>,
    pub slot_id: String,
    pub role: TeamRunTargetRole,
    pub state: TeamSlotWorkState,
    pub queued_foreground_count: usize,
    pub queued_background_count: usize,
    pub active_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_task_id: Option<String>,
    pub active_turn_started_at_ms: Option<TimestampMs>,
    pub active_turn_elapsed_ms: Option<u64>,
    pub active_turn_slow: Option<bool>,
    pub active_turn_slow_threshold_ms: Option<u64>,
    pub blocked_reason: Option<TeamSlotBlockedReason>,
    pub team_run_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamRunPayload {
    pub team_id: String,
    pub team_run_id: String,
    pub source: TeamRunSource,
    pub has_user_intervention: bool,
    pub target_slot_id: String,
    pub target_role: TeamRunTargetRole,
    pub status: TeamRunStatus,
    pub queued_intent_count: usize,
    pub starting_batch_count: usize,
    pub running_batch_count: usize,
    pub active_enqueue_lease_count: usize,
    pub slot_work: Vec<TeamSlotWorkPayload>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamRunStateResponse {
    pub session_generation: Option<String>,
    pub active_run: Option<TeamRunPayload>,
    pub slot_work: Vec<TeamSlotWorkPayload>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamChildTurnPayload {
    pub team_id: String,
    pub team_run_id: String,
    pub slot_id: String,
    pub role: TeamRunTargetRole,
    pub conversation_id: String,
    pub turn_id: String,
    pub status: TeamRunStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replacement_message_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamInterruptAgentResponse {
    pub outcome: TeamInterruptOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub interrupted_turn_id: Option<String>,
    pub message_id: String,
    pub target: TeamSlotWorkPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamSendMessageQueuedResponse {
    pub team_run_id: Option<String>,
    pub target: TeamSlotWorkPayload,
}

/// Per-slot work-state broadcast, emitted whenever a single slot's work state
/// transitions — independently of any team run.
///
/// `team.run*` events carry `slot_work` only for slots bound to the active
/// tracked run, so a slot that starts/finishes work outside a run (e.g. a
/// leader self-wake draining its mailbox for a membership-change notice) would
/// otherwise leave the frontend's per-slot view stale until a full reconcile.
/// This event closes that gap: the frontend updates the one slot verbatim.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamSlotWorkChangedPayload {
    pub team_id: String,
    pub slot_work: TeamSlotWorkPayload,
}

// ---------------------------------------------------------------------------
// E. Team management — Response DTOs
// ---------------------------------------------------------------------------

/// Whether a team member can start a fresh backend context right now.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamContextResetAvailability {
    Ready,
    Initializing,
    Busy,
    Dormant,
    Failed,
    Removing,
    SessionStopped,
    Unsupported,
    LeaderNotTargetable,
}

/// Server-authoritative context-reset capability for one team member.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamContextResetCapability {
    pub supported: bool,
    pub availability: TeamContextResetAvailability,
}

/// Whether clearing the persisted backend session anchor took effect.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamContextResetStatus {
    Completed,
    NotApplied,
}

/// Terminal replacement-runtime state after a context-reset attempt.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamContextResetRuntimeStatus {
    Ready,
    Failed,
}

/// Structured outcome returned by both the HTTP and Lead-only MCP reset paths.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamContextResetResponse {
    pub reset_status: TeamContextResetStatus,
    pub runtime_status: TeamContextResetRuntimeStatus,
    pub preserved_unread_count: usize,
}

/// Semantic payload persisted for a localized team context-reset system notice.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamContextResetNotice {
    pub kind: String,
    pub member_name: String,
    pub runtime_status: TeamContextResetRuntimeStatus,
}

/// Single agent within a team response.
///
/// Corresponds to the `TeamAgent` shared type in the API Spec.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamAgentResponse {
    pub slot_id: String,
    #[serde(default)]
    pub assistant_name: String,
    pub name: String,
    pub role: String,
    pub conversation_id: String,
    #[serde(default)]
    pub assistant_backend: String,
    pub backend: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub icon: Option<String>,
    pub model: String,
    #[serde(
        skip_serializing_if = "Option::is_none",
        alias = "custom_agent_id",
        alias = "customAgentId"
    )]
    pub assistant_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default)]
    pub pending_confirmations: usize,
    pub context_reset: TeamContextResetCapability,
}

/// Full team response returned by create, get, and list endpoints.
///
/// Corresponds to the `TTeam` shared type in the API Spec.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamResponse {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub workspace: String,
    #[serde(alias = "agents")]
    pub assistants: Vec<TeamAgentResponse>,
    #[serde(skip_serializing_if = "Option::is_none", alias = "lead_agent_id")]
    pub leader_assistant_id: Option<String>,
    pub created_at: TimestampMs,
    pub updated_at: TimestampMs,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub efficiency_settings: Option<TeamEfficiencySettings>,
}

/// Controls how teammate idle transitions notify and wake the team Lead.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum IdleNotifyPolicy {
    /// Write idle mail without waking the Lead; it rides along on the next real wake.
    #[default]
    Passive,
    /// Wake the Lead only if the teammate ended its turn without messaging the Lead
    /// and without updating any task on the board.
    OnSilence,
    /// Legacy behaviour: write idle mail and wake the Lead when settled.
    Always,
}

/// Default coalesce window (ms) for Background-priority wakes.
pub const DEFAULT_BACKGROUND_BATCH_WINDOW_MS: u64 = 3_000;
/// Maximum allowed coalesce window (ms) for Background-priority wakes.
pub const MAX_BACKGROUND_BATCH_WINDOW_MS: u64 = 30_000;
/// Default initial backoff (ms) before retrying a failed teammate delivery.
pub const DEFAULT_DELIVERY_RETRY_BACKOFF_MS: u64 = 2_000;
/// Maximum allowed initial backoff (ms) for delivery retries.
pub const MAX_DELIVERY_RETRY_BACKOFF_MS: u64 = 30_000;
/// Default context budget percentage of model window before handoff rotation.
pub const DEFAULT_CONTEXT_BUDGET_PERCENT: u8 = 50;
/// Default hard context token ceiling before handoff rotation.
pub const DEFAULT_CONTEXT_BUDGET_MAX_TOKENS: u64 = 120_000;
/// Default worker slot concurrency cap.
pub const DEFAULT_MAX_WORKERS: u32 = 2;
/// Default idle timeout (seconds) before elastic worker pool puts an idle worker to sleep.
pub const DEFAULT_WORKER_IDLE_TIMEOUT_SECS: u64 = 300;

fn default_true() -> bool {
    true
}

fn default_background_batch_window_ms() -> u64 {
    DEFAULT_BACKGROUND_BATCH_WINDOW_MS
}

fn default_delivery_retry_backoff_ms() -> u64 {
    DEFAULT_DELIVERY_RETRY_BACKOFF_MS
}

fn default_context_budget_percent() -> u8 {
    DEFAULT_CONTEXT_BUDGET_PERCENT
}

fn default_context_budget_max_tokens() -> u64 {
    DEFAULT_CONTEXT_BUDGET_MAX_TOKENS
}

fn default_max_workers() -> u32 {
    DEFAULT_MAX_WORKERS
}

fn default_worker_idle_timeout_secs() -> u64 {
    DEFAULT_WORKER_IDLE_TIMEOUT_SECS
}

/// Kind of task on the board, selecting the role template (Phase 3.0).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum TeamTaskKind {
    Implement,
    Test,
    Fix,
    Research,
    Review,
    Release,
}

impl TeamTaskKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Implement => "implement",
            Self::Test => "test",
            Self::Fix => "fix",
            Self::Research => "research",
            Self::Review => "review",
            Self::Release => "release",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "implement" => Some(Self::Implement),
            "test" => Some(Self::Test),
            "fix" => Some(Self::Fix),
            "research" => Some(Self::Research),
            "review" => Some(Self::Review),
            "release" => Some(Self::Release),
            _ => None,
        }
    }
}

/// Complexity/routing tier picked by the Lead while planning (Phase 3.2).
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum TeamTaskClass {
    Mechanical,
    #[default]
    Standard,
    Complex,
}

impl TeamTaskClass {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Mechanical => "mechanical",
            Self::Standard => "standard",
            Self::Complex => "complex",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "mechanical" => Some(Self::Mechanical),
            "standard" => Some(Self::Standard),
            "complex" => Some(Self::Complex),
            _ => None,
        }
    }
}

/// Structured task contract rendered into a worker's session prefix (Phase 2.4).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamTaskContract {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub objective: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub owned_paths: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub do_not_touch: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub interfaces: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub acceptance_criteria: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_checks: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_handoff: Option<String>,
}

/// Role template keyed by task `kind` (Phases 3.0, 3.2, 4.1, 6.5).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamRoleTemplate {
    pub kind: TeamTaskKind,
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub prompt: String,
    #[serde(default)]
    pub rules: String,
    #[serde(default)]
    pub skills: Vec<String>,
    /// MCP server names/IDs allowed for this role (`aionui-team` is always included).
    #[serde(default)]
    pub mcp_allowlist: Vec<String>,
    /// Model map keyed by `mechanical` / `standard` / `complex` (or `<provider>:<class>`).
    #[serde(default)]
    pub models_by_class: std::collections::BTreeMap<String, String>,
    /// Reasoning effort (`low` | `medium` | `high`; defaults to `medium`, never `max`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
    /// Worker agent backends auto-dispatch prefers for this kind, best first, keyed by
    /// `mechanical` / `standard` / `complex` (`standard` is the fallback), e.g.
    /// `{"standard": ["codex", "claude"]}`. A free worker of an earlier backend wins;
    /// with none free, any free worker is used. Empty = no preference (slot order).
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub agents_by_class: std::collections::BTreeMap<String, Vec<String>>,
}

/// Per-team efficiency controls (stored as JSON in `teams.efficiency_settings`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamEfficiencySettings {
    #[serde(default)]
    pub idle_notify: IdleNotifyPolicy,
    /// Wake the Lead once when every teammate is settled and no teammate has queued work.
    #[serde(default = "default_true")]
    pub team_settled_wake: bool,
    /// Coalesce window (ms) for Background-priority work so multiple mails land in one turn.
    #[serde(default = "default_background_batch_window_ms")]
    pub background_batch_window_ms: u64,
    /// Send only task-board changes since the member's last wake after the initial full wake.
    #[serde(default = "default_true")]
    pub wake_diff_enabled: bool,
    /// Base backoff (ms) before quietly retrying a failed teammate delivery (doubles per attempt).
    #[serde(default = "default_delivery_retry_backoff_ms")]
    pub delivery_retry_backoff_ms: u64,
    /// Start a fresh backend session when a worker switches to a different task (Phase 2.1).
    #[serde(default = "default_true")]
    pub task_scoped_sessions: bool,
    /// Rotate a member's session via `state.md` when context reaches this % of model window (Phase 2.2).
    #[serde(default = "default_context_budget_percent")]
    pub context_budget_percent: u8,
    /// Hard token ceiling for context rotation (`0` disables the token cap; Phase 2.2).
    #[serde(default = "default_context_budget_max_tokens")]
    pub context_budget_max_tokens: u64,
    /// Automatically perform `state.md` handoff rotation when a member exceeds its context budget.
    #[serde(default = "default_true")]
    pub auto_rotate_on_budget: bool,
    /// Automatically dispatch ready DAG tasks to free workers when blockers complete (Phase 3.1).
    #[serde(default = "default_true")]
    pub auto_dispatch: bool,
    /// Maximum concurrent worker slots running tasks (Phase 3.0 / 4.3).
    #[serde(default = "default_max_workers")]
    pub max_workers: u32,
    /// Put idle worker slots to sleep after N seconds (`0` disables auto-sleep; Phase 4.3).
    #[serde(default = "default_worker_idle_timeout_secs")]
    pub worker_idle_timeout_secs: u64,
    /// Refuse direct user chat messages to non-Lead team members (Phase 6.6).
    #[serde(default)]
    pub lead_only_chat: bool,
    /// Runtime pause brake: when true, no new tasks start (Phase 3.6).
    #[serde(default)]
    pub paused: bool,
    /// Opt-in plan-limit % at which the app automatically pauses the team (Phase 3.6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_pause_at_limit_percent: Option<u8>,
    /// Optional fallback Lead provider backend for limit-aware switching (Phase 7.5).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback_lead_backend: Option<String>,
    /// Optional fallback Lead model for limit-aware switching (Phase 7.5).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback_lead_model: Option<String>,
    /// Role templates keyed by task `kind` (Phases 3.0, 3.2, 4.1, 6.5).
    /// Always serialized (even when empty) because clients treat it as a required array.
    #[serde(default)]
    pub role_templates: Vec<TeamRoleTemplate>,
}

impl Default for TeamEfficiencySettings {
    fn default() -> Self {
        Self {
            idle_notify: IdleNotifyPolicy::Passive,
            team_settled_wake: true,
            background_batch_window_ms: DEFAULT_BACKGROUND_BATCH_WINDOW_MS,
            wake_diff_enabled: true,
            delivery_retry_backoff_ms: DEFAULT_DELIVERY_RETRY_BACKOFF_MS,
            task_scoped_sessions: true,
            context_budget_percent: DEFAULT_CONTEXT_BUDGET_PERCENT,
            context_budget_max_tokens: DEFAULT_CONTEXT_BUDGET_MAX_TOKENS,
            auto_rotate_on_budget: true,
            auto_dispatch: true,
            max_workers: DEFAULT_MAX_WORKERS,
            worker_idle_timeout_secs: DEFAULT_WORKER_IDLE_TIMEOUT_SECS,
            lead_only_chat: false,
            paused: false,
            auto_pause_at_limit_percent: None,
            fallback_lead_backend: None,
            fallback_lead_model: None,
            role_templates: Vec::new(),
        }
    }
}

impl TeamEfficiencySettings {
    /// Returns a clamped copy safe for runtime timers and limits.
    pub fn normalized(mut self) -> Self {
        if self
            .fallback_lead_backend
            .as_deref()
            .is_some_and(|b| b.trim().eq_ignore_ascii_case("gemini"))
        {
            self.fallback_lead_backend = None;
            self.fallback_lead_model = None;
        }
        self.background_batch_window_ms = self.background_batch_window_ms.min(MAX_BACKGROUND_BATCH_WINDOW_MS);
        self.delivery_retry_backoff_ms = self.delivery_retry_backoff_ms.min(MAX_DELIVERY_RETRY_BACKOFF_MS);
        self.context_budget_percent = self.context_budget_percent.clamp(10, 95);
        self.max_workers = self.max_workers.clamp(1, 16);
        if let Some(pct) = self.auto_pause_at_limit_percent {
            self.auto_pause_at_limit_percent = Some(pct.clamp(50, 99));
        }
        self
    }

    /// Computes the context token threshold at which rotation should fire, if enabled.
    pub fn context_rotation_threshold(&self, context_window: Option<u64>) -> Option<u64> {
        if !self.auto_rotate_on_budget {
            return None;
        }
        let ratio_cap = context_window
            .filter(|&w| w > 0)
            .map(|w| (u128::from(w) * u128::from(self.context_budget_percent) / 100) as u64);
        match (ratio_cap, self.context_budget_max_tokens) {
            (Some(r), 0) => Some(r),
            (Some(r), max_t) => Some(r.min(max_t)),
            (None, 0) => None,
            (None, max_t) => Some(max_t),
        }
    }
}

/// Partial update request for `PATCH /api/teams/{id}/efficiency-settings`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct UpdateTeamEfficiencySettingsRequest {
    pub idle_notify: Option<IdleNotifyPolicy>,
    pub team_settled_wake: Option<bool>,
    pub background_batch_window_ms: Option<u64>,
    pub wake_diff_enabled: Option<bool>,
    pub delivery_retry_backoff_ms: Option<u64>,
    pub task_scoped_sessions: Option<bool>,
    pub context_budget_percent: Option<u8>,
    pub context_budget_max_tokens: Option<u64>,
    pub auto_rotate_on_budget: Option<bool>,
    pub auto_dispatch: Option<bool>,
    pub max_workers: Option<u32>,
    pub worker_idle_timeout_secs: Option<u64>,
    pub lead_only_chat: Option<bool>,
    pub paused: Option<bool>,
    /// Absent → keep, `null` → clear (turn auto-pause off), number → set.
    #[serde(
        default,
        deserialize_with = "deserialize_optional_nullable",
        skip_serializing_if = "Option::is_none"
    )]
    pub auto_pause_at_limit_percent: Option<Option<u8>>,
    /// Absent → keep, `null` → clear, string → set.
    #[serde(
        default,
        deserialize_with = "deserialize_optional_nullable",
        skip_serializing_if = "Option::is_none"
    )]
    pub fallback_lead_backend: Option<Option<String>>,
    /// Absent → keep, `null` → clear, string → set.
    #[serde(
        default,
        deserialize_with = "deserialize_optional_nullable",
        skip_serializing_if = "Option::is_none"
    )]
    pub fallback_lead_model: Option<Option<String>>,
    pub role_templates: Option<Vec<TeamRoleTemplate>>,
}

/// Distinguishes an absent PATCH field from an explicit JSON `null`:
/// - JSON field absent → `None` (keep current value)
/// - JSON `null` → `Some(None)` (clear the value)
/// - JSON value → `Some(Some(value))` (set new value)
fn deserialize_optional_nullable<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Ok(Some(Option::deserialize(deserializer)?))
}

/// Request for `POST /api/teams/{id}/agents/{slot_id}/handoff` (Phase 2.2).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamHandoffRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Optional explicit handoff summary; when omitted, runtime builds `state.md` from board + results + recent messages.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default)]
    pub force_now: bool,
}

/// Response for `POST /api/teams/{id}/agents/{slot_id}/handoff` (Phase 2.2).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamHandoffResponse {
    pub team_id: String,
    pub slot_id: String,
    pub state_path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archived_path: Option<String>,
    pub session_rotated: bool,
    pub runtime_status: TeamContextResetRuntimeStatus,
}

/// Request for `POST /api/teams/{id}/lead/switch-provider` (Phase 7.3).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SwitchLeadProviderRequest {
    pub backend: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default)]
    pub force_now: bool,
}

/// Response for `POST /api/teams/{id}/lead/switch-provider` (Phase 7.3).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SwitchLeadProviderResponse {
    pub team_id: String,
    pub lead_slot_id: String,
    pub previous_backend: String,
    pub backend: String,
    pub model: String,
    pub state_path: String,
    pub divider_message: String,
    pub runtime_status: TeamContextResetRuntimeStatus,
}

/// Response for `POST /api/teams/{id}/pause` and `POST /api/teams/{id}/resume` (Phase 3.6).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamPauseStateResponse {
    pub team_id: String,
    pub paused: bool,
    pub dispatched_tasks: usize,
}

/// Response for `GET /api/teams/{id}/tasks/{task_id}/result` (Phase 2.3).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamTaskResultResponse {
    pub team_id: String,
    pub task_id: String,
    pub result_path: String,
    pub exists: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
}

/// Active shared-resource lock snapshot (Phase 3.4).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamResourceLockStatus {
    pub resource: String,
    pub holder_slot_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub holder_label: Option<String>,
    pub acquired_at: TimestampMs,
}

/// Response for `POST /api/teams/{id}/agents/{slot_id}/sleep` (Phase 4.3 / 6.2).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TeamSleepAgentResponse {
    pub team_id: String,
    pub slot_id: String,
    pub asleep: bool,
}

/// Single recorded team member turn with work source, active task, and optional token metrics.
///
/// Missing token/context values stay `None` ("unknown") when a backend does not report them.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamTurnUsageRecord {
    pub id: String,
    pub team_id: String,
    pub slot_id: String,
    pub conversation_id: String,
    pub turn_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    pub work_source: String,
    pub backend: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_read_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_write_tokens: Option<u64>,
    /// Provider-normalized input and output for this attempt. Omitted if unverified.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempt_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thought_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    pub started_at: TimestampMs,
    pub finished_at: TimestampMs,
}

/// Aggregated usage metrics across a set of turns.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct TeamUsageAggregate {
    pub turns: u64,
    /// Sum of the known attempt totals only. Never add cache buckets to this.
    #[serde(default)]
    pub known_tokens: u64,
    pub unknown_usage_turns: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_write_tokens: u64,
    pub thought_tokens: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avg_context_size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_context_size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    pub wakes_by_source: std::collections::BTreeMap<String, u64>,
}

/// Per-member aggregated usage summary.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamMemberUsageSummary {
    pub slot_id: String,
    pub name: String,
    pub role: String,
    pub backend: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latest_context_size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
    pub totals: TeamUsageAggregate,
}

/// Per-task aggregated usage summary.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamTaskUsageSummary {
    pub task_id: String,
    #[serde(default)]
    pub latest_turn_by_slot: Vec<TeamTurnUsageRecord>,
    pub totals: TeamUsageAggregate,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamSchedulingMetrics {
    pub assignments: i64,
    pub started: i64,
    pub total_start_delay_ms: i64,
    pub quota_incidents: i64,
}

/// Milliseconds from the rolling hour of session observations, excluding observation gaps.
#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamWorkerTime {
    pub observed_ms: i64,
    pub active_ms: i64,
    pub by_slot: std::collections::BTreeMap<String, std::collections::BTreeMap<String, i64>>,
}

/// Response for `GET /api/teams/{id}/usage`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamUsageSummaryResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_time: Option<TeamWorkerTime>,
    /// Latest per-slot progress for a running team. No command arguments or output.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub live_workers: std::collections::BTreeMap<String, serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduling: Option<TeamSchedulingMetrics>,
    pub team_id: String,
    pub totals: TeamUsageAggregate,
    pub by_member: Vec<TeamMemberUsageSummary>,
    pub by_task: Vec<TeamTaskUsageSummary>,
    pub recent_turns: Vec<TeamTurnUsageRecord>,
}

/// Type alias for team list responses.
pub type TeamListResponse = Vec<TeamResponse>;

// ---------------------------------------------------------------------------
// F. WebSocket event payloads
// ---------------------------------------------------------------------------

/// Payload for `team.agentStatusChanged` WebSocket event.
///
/// Pushed when an agent's runtime status changes (e.g., idle → working).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamAgentStatusPayload {
    pub team_id: String,
    pub slot_id: String,
    pub status: String,
}

/// Payload for `team.agentSpawned` WebSocket event.
///
/// Pushed when the lead dynamically creates a new agent via
/// `team_spawn_agent`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamAgentSpawnedPayload {
    pub team_id: String,
    #[serde(alias = "agent")]
    pub assistant: TeamAgentResponse,
}

/// Payload for `team.agentRemoved` WebSocket event.
///
/// Pushed when an agent is removed from the team.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamAgentRemovedPayload {
    pub team_id: String,
    pub slot_id: String,
}

/// Payload for `team.agentRenamed` WebSocket event.
///
/// Pushed when an agent's display name is changed.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamAgentRenamedPayload {
    pub team_id: String,
    pub slot_id: String,
    pub name: String,
}

/// Runtime attach/warmup status for a team agent.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TeamAgentRuntimeStatus {
    /// Never triggered — the teammate has not yet been lazily woken and does
    /// not block team Ready.
    Dormant,
    Pending,
    Ready,
    Failed,
}

/// Payload for `team.agentRuntimeStatusChanged` WebSocket event.
///
/// Pushed when a team member's runtime attach/warmup lifecycle changes.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamAgentRuntimeStatusPayload {
    pub team_id: String,
    pub slot_id: String,
    pub conversation_id: String,
    pub status: TeamAgentRuntimeStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Team-level session availability status for `team.sessionStatusChanged`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TeamSessionStatus {
    Starting,
    Ready,
    Failed,
    Stopped,
}

/// Diagnostic phase for team session startup.
///
/// Frontend gating must use [`TeamSessionStatus`]. This phase identifies
/// which ensure-session step is currently running or failed.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum TeamSessionPhase {
    LoadingTeam,
    StartingBridge,
    AttachingAgents,
    Recovering,
}

/// Payload for `team.sessionStatusChanged` WebSocket event.
///
/// Pushed when the whole team session moves through startup, ready, or
/// failed states. Member runtime details are reported separately through
/// `team.agentRuntimeStatusChanged`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamSessionStatusPayload {
    pub team_id: String,
    pub status: TeamSessionStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<TeamSessionPhase>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub server_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Payload for `team.teammateMessage` WebSocket event.
///
/// Pushed when a teammate sends a message to another agent within the
/// team; identifies both the sender (`from_slot_id` / `from_name`) and
/// the conversation the message belongs to.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TeammateMessagePayload {
    pub conversation_id: String,
    pub content: String,
    pub from_slot_id: String,
    pub from_name: String,
}

// ---------------------------------------------------------------------------
// G. Team activity (mailbox & tasks) — read DTOs & event payloads
// ---------------------------------------------------------------------------

/// Read-only projection of a `mailbox` row for the team activity view.
///
/// Returned by `GET /api/teams/{id}/mailbox` and embedded in
/// [`TeamMailboxChangedPayload`]. `files` is normalized to a plain list
/// (empty when the row had none or the stored JSON was malformed).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamMailboxMessageResponse {
    pub id: String,
    pub team_id: String,
    pub from_agent_id: String,
    pub to_agent_id: String,
    pub msg_type: String,
    pub content: String,
    pub summary: Option<String>,
    pub files: Vec<String>,
    pub read: bool,
    pub created_at: TimestampMs,
}

/// Read-only projection of a `team_tasks` row for the team activity view.
///
/// Returned by `GET /api/teams/{id}/tasks` and embedded in
/// [`TeamTaskChangedPayload`]. `metadata` is intentionally omitted (not
/// needed by the v1 activity view).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamTaskResponse {
    /// Public lifecycle only, never expose internal check tokens or arbitrary metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification: Option<String>,
    /// Unresolved dependencies, including dependencies outside the requested page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unresolved_dependencies: Option<std::collections::BTreeMap<String, String>>,
    pub id: String,
    pub team_id: String,
    pub subject: String,
    pub description: Option<String>,
    pub status: String,
    pub owner: Option<String>,
    pub blocked_by: Vec<String>,
    pub blocks: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<TeamTaskKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_class: Option<TeamTaskClass>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub requires_review: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exclusive_resource: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contract: Option<TeamTaskContract>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_path: Option<String>,
    pub created_at: TimestampMs,
    pub updated_at: TimestampMs,
}

/// Discriminates a unified activity item.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamActivityKind {
    Message,
    Task,
}

/// One entry of the unified team activity feed. `created_at`/`id` are surfaced
/// at top level so the client can sort/cursor without unwrapping the payload.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamActivityItemResponse {
    pub kind: TeamActivityKind,
    pub created_at: TimestampMs,
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<TeamMailboxMessageResponse>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task: Option<TeamTaskResponse>,
}

/// Keyset cursor echoed back for the next page.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamActivityCursor {
    pub ts: TimestampMs,
    pub id: String,
}

/// Response of `GET /api/teams/{id}/activity`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamActivityPageResponse {
    pub items: Vec<TeamActivityItemResponse>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<TeamActivityCursor>,
    pub has_more: bool,
}

/// Kind of mailbox change carried by `team.mailboxChanged`.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamMailboxChange {
    /// A new message was written to the mailbox.
    Created,
    /// An existing message was marked as read.
    Read,
}

/// Kind of task change carried by `team.taskChanged`.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TeamTaskChange {
    /// A new task was created.
    Created,
    /// An existing task was updated (deletion is an update to `status=deleted`).
    Updated,
}

/// Payload for the `team.taskChanged` WebSocket event.
///
/// Pushed after a task is created or updated so the activity view can
/// upsert it by id in real time.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamTaskChangedPayload {
    pub team_id: String,
    pub task: TeamTaskResponse,
    pub change: TeamTaskChange,
}

/// Payload for the `team.mailboxChanged` WebSocket event.
///
/// Pushed after a message is written (`created`) or marked read (`read`) so
/// the activity view can upsert it by id and keep read badges accurate.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TeamMailboxChangedPayload {
    pub team_id: String,
    pub message: TeamMailboxMessageResponse,
    pub change: TeamMailboxChange,
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // -- Efficiency settings ---------------------------------------------------

    #[test]
    fn efficiency_settings_patch_distinguishes_null_from_absent() {
        let cleared: UpdateTeamEfficiencySettingsRequest = serde_json::from_value(json!({
            "auto_pause_at_limit_percent": null,
            "fallback_lead_backend": null,
            "fallback_lead_model": null,
        }))
        .unwrap();
        assert_eq!(cleared.auto_pause_at_limit_percent, Some(None));
        assert_eq!(cleared.fallback_lead_backend, Some(None));
        assert_eq!(cleared.fallback_lead_model, Some(None));

        let set: UpdateTeamEfficiencySettingsRequest =
            serde_json::from_value(json!({ "auto_pause_at_limit_percent": 80 })).unwrap();
        assert_eq!(set.auto_pause_at_limit_percent, Some(Some(80)));
        assert_eq!(set.fallback_lead_backend, None);

        let absent: UpdateTeamEfficiencySettingsRequest = serde_json::from_value(json!({})).unwrap();
        assert_eq!(absent, UpdateTeamEfficiencySettingsRequest::default());
    }

    #[test]
    fn efficiency_settings_always_serialize_role_templates() {
        let value = serde_json::to_value(TeamEfficiencySettings::default()).unwrap();
        assert_eq!(value["role_templates"], json!([]));
    }

    // -- Unified team activity feed -------------------------------------------

    #[test]
    fn team_activity_item_serializes_with_kind_tag() {
        let item = TeamActivityItemResponse {
            kind: TeamActivityKind::Message,
            created_at: 1000,
            id: "m1".into(),
            message: Some(TeamMailboxMessageResponse {
                id: "m1".into(),
                team_id: "t1".into(),
                from_agent_id: "a".into(),
                to_agent_id: "b".into(),
                msg_type: "message".into(),
                content: "hi".into(),
                summary: None,
                files: vec![],
                read: false,
                created_at: 1000,
            }),
            task: None,
        };
        let v = serde_json::to_value(&item).unwrap();
        assert_eq!(v["kind"], "message");
        assert_eq!(v["id"], "m1");
        assert!(v.get("task").is_none() || v["task"].is_null());
    }

    #[test]
    fn team_activity_page_roundtrips() {
        let page = TeamActivityPageResponse {
            items: vec![],
            next_cursor: Some(TeamActivityCursor { ts: 42, id: "x".into() }),
            has_more: true,
        };
        let json = serde_json::to_string(&page).unwrap();
        let back: TeamActivityPageResponse = serde_json::from_str(&json).unwrap();
        assert!(back.has_more);
        assert_eq!(back.next_cursor.unwrap().ts, 42);
    }

    // -- A. Team management requests ------------------------------------------

    #[test]
    fn deserialize_create_team_request_full() {
        let raw = json!({
            "name": "Team Alpha",
            "agents": [
                {
                    "name": "Lead",
                    "role": "lead",
                    "model": "claude",
                    "assistant_id": "assistant-x"
                },
                {
                    "name": "Worker",
                    "role": "teammate",
                    "model": "claude",
                    "assistant_id": "assistant-y"
                }
            ]
        });
        let req: CreateTeamRequest = serde_json::from_value(raw).unwrap();
        assert_eq!(req.name, "Team Alpha");
        assert_eq!(req.agents.len(), 2);
        assert_eq!(req.agents[0].name, "Lead");
        assert_eq!(req.agents[0].role, "lead");
        assert!(req.agents[0].backend.is_none());
        assert_eq!(req.agents[0].model, "claude");
        assert_eq!(req.agents[0].assistant_id.as_deref(), Some("assistant-x"));
        assert_eq!(req.agents[1].name, "Worker");
        assert_eq!(req.agents[1].assistant_id.as_deref(), Some("assistant-y"));
    }

    #[test]
    fn deserialize_create_team_request_from_assistants_field() {
        let raw = json!({
            "name": "Team Alpha",
            "assistants": [
                {
                    "name": "Lead",
                    "role": "lead",
                    "model": "claude",
                    "assistant_id": "assistant-x"
                }
            ]
        });
        let req: CreateTeamRequest = serde_json::from_value(raw).unwrap();
        assert_eq!(req.name, "Team Alpha");
        assert_eq!(req.agents.len(), 1);
        assert_eq!(req.agents[0].name, "Lead");
        assert_eq!(req.agents[0].assistant_id.as_deref(), Some("assistant-x"));
        assert!(req.agents[0].backend.is_none());
    }

    #[test]
    fn deserialize_team_agent_input_with_conversation_id() {
        let raw = json!({
            "name": "Lead",
            "role": "lead",
            "model": "claude",
            "assistant_id": "assistant-x",
            "conversation_id": "existing-conv-123"
        });
        let input: TeamAgentInput = serde_json::from_value(raw).unwrap();
        assert_eq!(input.conversation_id.as_deref(), Some("existing-conv-123"));
    }

    #[test]
    fn deserialize_team_agent_input_rejects_legacy_custom_agent_id() {
        let raw = json!({
            "name": "Lead",
            "role": "lead",
            "backend": "acp",
            "model": "claude",
            "custom_agent_id": "assistant-legacy"
        });
        let result = serde_json::from_value::<TeamAgentInput>(raw);
        assert!(result.is_err());
    }

    #[test]
    fn deserialize_team_agent_input_conversation_id_defaults_to_none() {
        let raw = json!({
            "name": "Lead",
            "role": "lead",
            "model": "claude",
            "assistant_id": "assistant-x"
        });
        let input: TeamAgentInput = serde_json::from_value(raw).unwrap();
        assert!(input.conversation_id.is_none());
    }

    #[test]
    fn deserialize_team_agent_input_allows_missing_backend_when_assistant_id_present() {
        let raw = json!({
            "name": "Lead",
            "role": "lead",
            "model": "claude",
            "assistant_id": "assistant-x"
        });
        let input: TeamAgentInput = serde_json::from_value(raw).unwrap();
        assert!(input.backend.is_none());
        assert_eq!(input.assistant_id.as_deref(), Some("assistant-x"));
    }

    #[test]
    fn deserialize_team_agent_input_rejects_backend_field() {
        let raw = json!({
            "name": "Lead",
            "role": "lead",
            "backend": "acp",
            "model": "claude",
            "assistant_id": "assistant-x"
        });
        let result = serde_json::from_value::<TeamAgentInput>(raw);
        assert!(result.is_err());
    }

    #[test]
    fn deserialize_team_agent_input_requires_assistant_id() {
        let raw = json!({
            "name": "Lead",
            "role": "lead",
            "backend": "acp",
            "model": "claude"
        });
        let result = serde_json::from_value::<TeamAgentInput>(raw);
        assert!(result.is_err());
    }

    #[test]
    fn deserialize_create_team_request_empty_agents() {
        let raw = json!({ "name": "Empty", "agents": [] });
        let req: CreateTeamRequest = serde_json::from_value(raw).unwrap();
        assert!(req.agents.is_empty());
    }

    #[test]
    fn deserialize_create_team_request_missing_name() {
        let raw = json!({ "agents": [] });
        let result = serde_json::from_value::<CreateTeamRequest>(raw);
        assert!(result.is_err());
    }

    #[test]
    fn deserialize_create_team_request_missing_agents() {
        let raw = json!({ "name": "Team" });
        let result = serde_json::from_value::<CreateTeamRequest>(raw);
        assert!(result.is_err());
    }

    #[test]
    fn deserialize_rename_team_request() {
        let raw = json!({ "name": "New Name" });
        let req: RenameTeamRequest = serde_json::from_value(raw).unwrap();
        assert_eq!(req.name, "New Name");
    }

    #[test]
    fn deserialize_rename_team_request_missing_name() {
        let raw = json!({});
        let result = serde_json::from_value::<RenameTeamRequest>(raw);
        assert!(result.is_err());
    }

    // -- B. Agent management requests -----------------------------------------

    #[test]
    fn deserialize_add_agent_request() {
        let raw = json!({
            "name": "Helper",
            "role": "teammate",
            "model": "claude",
            "assistant_id": "assistant-1"
        });
        let req: AddAgentRequest = serde_json::from_value(raw).unwrap();
        assert_eq!(req.name, "Helper");
        assert_eq!(req.role, "teammate");
        assert!(req.backend.is_none());
        assert_eq!(req.model, "claude");
        assert_eq!(req.assistant_id.as_deref(), Some("assistant-1"));
    }

    #[test]
    fn deserialize_add_agent_request_rejects_custom_agent_id() {
        let raw = json!({
            "name": "Custom",
            "role": "teammate",
            "model": "claude",
            "custom_agent_id": "custom-1"
        });
        let result = serde_json::from_value::<AddAgentRequest>(raw);
        assert!(result.is_err());
    }

    #[test]
    fn deserialize_add_agent_request_with_assistant_id() {
        let raw = json!({
            "name": "Custom",
            "role": "teammate",
            "model": "claude",
            "assistant_id": "assistant-1"
        });
        let req: AddAgentRequest = serde_json::from_value(raw).unwrap();
        assert_eq!(req.assistant_id.as_deref(), Some("assistant-1"));
    }

    #[test]
    fn deserialize_add_agent_request_from_assistant_field() {
        let raw = json!({
            "assistant": {
                "name": "Helper",
                "role": "teammate",
                "model": "claude",
                "assistant_id": "assistant-1"
            }
        });
        let req: AddAgentRequest = serde_json::from_value(raw).unwrap();
        assert_eq!(req.name, "Helper");
        assert_eq!(req.role, "teammate");
        assert_eq!(req.model, "claude");
        assert_eq!(req.assistant_id.as_deref(), Some("assistant-1"));
        assert!(req.backend.is_none());
    }

    #[test]
    fn deserialize_add_agent_request_missing_name() {
        let raw = json!({
            "role": "teammate",
            "model": "claude",
            "assistant_id": "assistant-1"
        });
        let result = serde_json::from_value::<AddAgentRequest>(raw);
        assert!(result.is_err());
    }

    #[test]
    fn deserialize_add_agent_request_requires_assistant_id() {
        let raw = json!({ "name": "X", "role": "teammate", "model": "claude" });
        let result = serde_json::from_value::<AddAgentRequest>(raw);
        assert!(result.is_err());
    }

    #[test]
    fn deserialize_add_agent_request_allows_missing_backend_when_assistant_id_present() {
        let raw = json!({
            "name": "X",
            "role": "teammate",
            "model": "claude",
            "assistant_id": "assistant-1"
        });
        let req = serde_json::from_value::<AddAgentRequest>(raw).unwrap();
        assert!(req.backend.is_none());
        assert_eq!(req.assistant_id.as_deref(), Some("assistant-1"));
    }

    #[test]
    fn deserialize_add_agent_request_rejects_backend_field() {
        let raw = json!({
            "name": "X",
            "role": "teammate",
            "backend": "acp",
            "model": "claude",
            "assistant_id": "assistant-1"
        });
        let result = serde_json::from_value::<AddAgentRequest>(raw);
        assert!(result.is_err());
    }

    #[test]
    fn deserialize_rename_agent_request() {
        let raw = json!({ "name": "New Agent Name" });
        let req: RenameAgentRequest = serde_json::from_value(raw).unwrap();
        assert_eq!(req.name, "New Agent Name");
    }

    #[test]
    fn deserialize_rename_agent_request_missing_name() {
        let raw = json!({});
        let result = serde_json::from_value::<RenameAgentRequest>(raw);
        assert!(result.is_err());
    }

    // -- C. Message & session requests ----------------------------------------

    #[test]
    fn deserialize_send_team_message_request() {
        let raw = json!({ "content": "Hello team!" });
        let req: SendTeamMessageRequest = serde_json::from_value(raw).unwrap();
        assert_eq!(req.content, "Hello team!");
    }

    #[test]
    fn deserialize_send_team_message_request_missing_content() {
        let raw = json!({});
        let result = serde_json::from_value::<SendTeamMessageRequest>(raw);
        assert!(result.is_err());
    }

    #[test]
    fn deserialize_send_agent_message_request() {
        let raw = json!({ "content": "Do this task" });
        let req: SendAgentMessageRequest = serde_json::from_value(raw).unwrap();
        assert_eq!(req.content, "Do this task");
    }

    #[test]
    fn deserialize_send_agent_message_request_missing_content() {
        let raw = json!({});
        let result = serde_json::from_value::<SendAgentMessageRequest>(raw);
        assert!(result.is_err());
    }

    // -- D. Response DTOs -----------------------------------------------------

    #[test]
    fn serialize_team_agent_response_snake_case() {
        let agent = TeamAgentResponse {
            slot_id: "slot-1".into(),
            assistant_name: "Lead Agent".into(),
            name: "Lead Agent".into(),
            role: "lead".into(),
            conversation_id: "conv-1".into(),
            assistant_backend: "acp".into(),
            backend: "acp".into(),
            icon: Some("/api/assets/logos/ai-major/claude.svg".into()),
            model: "claude".into(),
            assistant_id: Some("assistant-x".into()),
            status: Some("idle".into()),
            pending_confirmations: 2,
            context_reset: TeamContextResetCapability {
                supported: true,
                availability: TeamContextResetAvailability::Ready,
            },
        };
        let json = serde_json::to_value(&agent).unwrap();
        assert_eq!(json["slot_id"], "slot-1");
        assert_eq!(json["assistant_name"], "Lead Agent");
        assert_eq!(json["name"], "Lead Agent");
        assert_eq!(json["role"], "lead");
        assert_eq!(json["conversation_id"], "conv-1");
        assert_eq!(json["assistant_backend"], "acp");
        assert_eq!(json["backend"], "acp");
        assert_eq!(json["icon"], "/api/assets/logos/ai-major/claude.svg");
        assert_eq!(json["model"], "claude");
        assert_eq!(json["assistant_id"], "assistant-x");
        assert!(json.get("custom_agent_id").is_none());
        assert_eq!(json["status"], "idle");
        assert_eq!(json["pending_confirmations"], 2);
    }

    #[test]
    fn serialize_team_agent_response_optional_fields_omitted() {
        let agent = TeamAgentResponse {
            slot_id: "slot-2".into(),
            assistant_name: "Worker".into(),
            name: "Worker".into(),
            role: "teammate".into(),
            conversation_id: "conv-2".into(),
            assistant_backend: "acp".into(),
            backend: "acp".into(),
            icon: None,
            model: "claude".into(),
            assistant_id: None,
            status: None,
            pending_confirmations: 0,
            context_reset: TeamContextResetCapability {
                supported: true,
                availability: TeamContextResetAvailability::Dormant,
            },
        };
        let json = serde_json::to_value(&agent).unwrap();
        assert!(json.get("icon").is_none());
        assert!(json.get("custom_agent_id").is_none());
        assert!(json.get("status").is_none());
    }

    #[test]
    fn serialize_team_response_snake_case() {
        let team = TeamResponse {
            id: "team-1".into(),
            name: "Alpha".into(),
            workspace: "/workspace/team-1".into(),
            assistants: vec![TeamAgentResponse {
                slot_id: "slot-1".into(),
                assistant_name: "Lead".into(),
                name: "Lead".into(),
                role: "lead".into(),
                conversation_id: "conv-1".into(),
                assistant_backend: "acp".into(),
                backend: "acp".into(),
                icon: Some("/api/assets/logos/ai-major/claude.svg".into()),
                model: "claude".into(),
                assistant_id: Some("assistant-x".into()),
                status: None,
                pending_confirmations: 0,
                context_reset: TeamContextResetCapability {
                    supported: false,
                    availability: TeamContextResetAvailability::LeaderNotTargetable,
                },
            }],
            leader_assistant_id: Some("slot-1".into()),
            created_at: 1700000000000,
            updated_at: 1700001000000,
            efficiency_settings: None,
        };
        let json = serde_json::to_value(&team).unwrap();
        assert_eq!(json["id"], "team-1");
        assert_eq!(json["name"], "Alpha");
        assert_eq!(json["workspace"], "/workspace/team-1");
        assert_eq!(json["leader_assistant_id"], "slot-1");
        assert_eq!(json["created_at"], 1700000000000_i64);
        assert_eq!(json["updated_at"], 1700001000000_i64);
        assert_eq!(json["assistants"].as_array().unwrap().len(), 1);
        assert_eq!(json["assistants"][0]["slot_id"], "slot-1");
    }

    #[test]
    fn serialize_team_response_no_lead() {
        let team = TeamResponse {
            id: "team-2".into(),
            name: "Beta".into(),
            workspace: String::new(),
            assistants: vec![],
            leader_assistant_id: None,
            created_at: 1700000000000,
            updated_at: 1700000000000,
            efficiency_settings: None,
        };
        let json = serde_json::to_value(&team).unwrap();
        assert!(json.get("leader_assistant_id").is_none());
        assert!(json["assistants"].as_array().unwrap().is_empty());
    }

    // -- E. WebSocket event payloads ------------------------------------------

    #[test]
    fn serialize_team_agent_status_payload() {
        let payload = TeamAgentStatusPayload {
            team_id: "team-1".into(),
            slot_id: "slot-1".into(),
            status: "working".into(),
        };
        let json = serde_json::to_value(&payload).unwrap();
        assert_eq!(json["team_id"], "team-1");
        assert_eq!(json["slot_id"], "slot-1");
        assert_eq!(json["status"], "working");
    }

    #[test]
    fn serialize_team_agent_spawned_payload() {
        let payload = TeamAgentSpawnedPayload {
            team_id: "team-1".into(),
            assistant: TeamAgentResponse {
                slot_id: "slot-3".into(),
                assistant_name: "Dynamic Worker".into(),
                name: "Dynamic Worker".into(),
                role: "teammate".into(),
                conversation_id: "conv-3".into(),
                assistant_backend: "claude".into(),
                backend: "claude".into(),
                icon: Some("/api/assets/logos/ai-major/claude.svg".into()),
                model: "opus".into(),
                assistant_id: None,
                status: Some("idle".into()),
                pending_confirmations: 0,
                context_reset: TeamContextResetCapability {
                    supported: true,
                    availability: TeamContextResetAvailability::Ready,
                },
            },
        };
        let json = serde_json::to_value(&payload).unwrap();
        assert_eq!(json["team_id"], "team-1");
        assert_eq!(json["assistant"]["slot_id"], "slot-3");
        assert_eq!(json["assistant"]["name"], "Dynamic Worker");
        assert_eq!(json["assistant"]["role"], "teammate");
        assert_eq!(json["assistant"]["status"], "idle");
    }

    #[test]
    fn serialize_team_agent_removed_payload() {
        let payload = TeamAgentRemovedPayload {
            team_id: "team-1".into(),
            slot_id: "slot-2".into(),
        };
        let json = serde_json::to_value(&payload).unwrap();
        assert_eq!(json["team_id"], "team-1");
        assert_eq!(json["slot_id"], "slot-2");
    }

    #[test]
    fn serialize_team_agent_renamed_payload() {
        let payload = TeamAgentRenamedPayload {
            team_id: "team-1".into(),
            slot_id: "slot-1".into(),
            name: "Renamed Agent".into(),
        };
        let json = serde_json::to_value(&payload).unwrap();
        assert_eq!(json["team_id"], "team-1");
        assert_eq!(json["slot_id"], "slot-1");
        assert_eq!(json["name"], "Renamed Agent");
    }

    // -- Roundtrip tests ------------------------------------------------------

    #[test]
    fn team_agent_response_roundtrip() {
        let agent = TeamAgentResponse {
            slot_id: "slot-1".into(),
            assistant_name: "Agent".into(),
            name: "Agent".into(),
            role: "lead".into(),
            conversation_id: "conv-1".into(),
            assistant_backend: "acp".into(),
            backend: "acp".into(),
            icon: Some("/api/assets/logos/ai-major/claude.svg".into()),
            model: "claude".into(),
            assistant_id: Some("custom-1".into()),
            status: Some("working".into()),
            pending_confirmations: 1,
            context_reset: TeamContextResetCapability {
                supported: false,
                availability: TeamContextResetAvailability::LeaderNotTargetable,
            },
        };
        let json = serde_json::to_string(&agent).unwrap();
        let parsed: TeamAgentResponse = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, agent);
    }

    #[test]
    fn team_response_roundtrip() {
        let team = TeamResponse {
            id: "team-1".into(),
            name: "Alpha".into(),
            workspace: "/workspace/team-1".into(),
            assistants: vec![
                TeamAgentResponse {
                    slot_id: "s1".into(),
                    assistant_name: "Lead".into(),
                    name: "Lead".into(),
                    role: "lead".into(),
                    conversation_id: "c1".into(),
                    assistant_backend: "acp".into(),
                    backend: "acp".into(),
                    icon: None,
                    model: "claude".into(),
                    assistant_id: None,
                    status: None,
                    pending_confirmations: 0,
                    context_reset: TeamContextResetCapability {
                        supported: false,
                        availability: TeamContextResetAvailability::LeaderNotTargetable,
                    },
                },
                TeamAgentResponse {
                    slot_id: "s2".into(),
                    assistant_name: "Worker".into(),
                    name: "Worker".into(),
                    role: "teammate".into(),
                    conversation_id: "c2".into(),
                    assistant_backend: "acp".into(),
                    backend: "acp".into(),
                    icon: Some("/api/assets/logos/tools/coding/codex.svg".into()),
                    model: "claude".into(),
                    assistant_id: Some("x".into()),
                    status: Some("idle".into()),
                    pending_confirmations: 3,
                    context_reset: TeamContextResetCapability {
                        supported: true,
                        availability: TeamContextResetAvailability::Ready,
                    },
                },
            ],
            leader_assistant_id: Some("s1".into()),
            created_at: 1000,
            updated_at: 2000,
            efficiency_settings: None,
        };
        let json = serde_json::to_string(&team).unwrap();
        let parsed: TeamResponse = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, team);
    }

    #[test]
    fn team_efficiency_settings_defaults_and_normalization() {
        let parsed: TeamEfficiencySettings = serde_json::from_str("{}").unwrap();
        assert_eq!(parsed, TeamEfficiencySettings::default());
        assert_eq!(parsed.idle_notify, IdleNotifyPolicy::Passive);
        assert!(parsed.team_settled_wake);
        assert!(parsed.wake_diff_enabled);

        let clamped = TeamEfficiencySettings {
            background_batch_window_ms: 999_999,
            delivery_retry_backoff_ms: 999_999,
            ..Default::default()
        }
        .normalized();
        assert_eq!(clamped.background_batch_window_ms, MAX_BACKGROUND_BATCH_WINDOW_MS);
        assert_eq!(clamped.delivery_retry_backoff_ms, MAX_DELIVERY_RETRY_BACKOFF_MS);
    }

    #[test]
    fn team_agent_status_payload_roundtrip() {
        let payload = TeamAgentStatusPayload {
            team_id: "t1".into(),
            slot_id: "s1".into(),
            status: "thinking".into(),
        };
        let json = serde_json::to_string(&payload).unwrap();
        let parsed: TeamAgentStatusPayload = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, payload);
    }

    #[test]
    fn team_agent_spawned_payload_roundtrip() {
        let payload = TeamAgentSpawnedPayload {
            team_id: "t1".into(),
            assistant: TeamAgentResponse {
                slot_id: "s3".into(),
                assistant_name: "New".into(),
                name: "New".into(),
                role: "teammate".into(),
                conversation_id: "c3".into(),
                assistant_backend: "claude".into(),
                backend: "claude".into(),
                icon: None,
                model: "sonnet".into(),
                assistant_id: None,
                status: None,
                pending_confirmations: 0,
                context_reset: TeamContextResetCapability {
                    supported: true,
                    availability: TeamContextResetAvailability::Dormant,
                },
            },
        };
        let json = serde_json::to_string(&payload).unwrap();
        let parsed: TeamAgentSpawnedPayload = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, payload);
    }

    #[test]
    fn context_reset_outcome_and_notice_use_the_final_wire_contract() {
        let outcome = TeamContextResetResponse {
            reset_status: TeamContextResetStatus::Completed,
            runtime_status: TeamContextResetRuntimeStatus::Failed,
            preserved_unread_count: 3,
        };
        assert_eq!(
            serde_json::to_value(outcome).unwrap(),
            json!({
                "reset_status": "completed",
                "runtime_status": "failed",
                "preserved_unread_count": 3,
            })
        );

        let notice = TeamContextResetNotice {
            kind: "context_reset".into(),
            member_name: "Writer".into(),
            runtime_status: TeamContextResetRuntimeStatus::Ready,
        };
        assert_eq!(
            serde_json::to_value(notice).unwrap(),
            json!({
                "kind": "context_reset",
                "member_name": "Writer",
                "runtime_status": "ready",
            })
        );
    }

    #[test]
    fn team_agent_removed_payload_roundtrip() {
        let payload = TeamAgentRemovedPayload {
            team_id: "t1".into(),
            slot_id: "s2".into(),
        };
        let json = serde_json::to_string(&payload).unwrap();
        let parsed: TeamAgentRemovedPayload = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, payload);
    }

    #[test]
    fn team_agent_renamed_payload_roundtrip() {
        let payload = TeamAgentRenamedPayload {
            team_id: "t1".into(),
            slot_id: "s1".into(),
            name: "Renamed".into(),
        };
        let json = serde_json::to_string(&payload).unwrap();
        let parsed: TeamAgentRenamedPayload = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, payload);
    }

    // -- Deserialize from snake_case JSON (matching Rust field names) -----------

    #[test]
    fn deserialize_team_agent_response_from_snake_case() {
        let raw = json!({
            "slot_id": "s1",
            "name": "Agent",
            "role": "lead",
            "conversation_id": "c1",
            "backend": "acp",
            "model": "claude",
            "custom_agent_id": "cust-1",
            "status": "idle",
            "context_reset": {
                "supported": false,
                "availability": "leader_not_targetable"
            }
        });
        let agent: TeamAgentResponse = serde_json::from_value(raw).unwrap();
        assert_eq!(agent.slot_id, "s1");
        assert_eq!(agent.conversation_id, "c1");
        assert_eq!(agent.assistant_id.as_deref(), Some("cust-1"));
        assert_eq!(agent.status.as_deref(), Some("idle"));
        assert_eq!(agent.pending_confirmations, 0);
        assert_eq!(
            agent.context_reset,
            TeamContextResetCapability {
                supported: false,
                availability: TeamContextResetAvailability::LeaderNotTargetable,
            }
        );
    }

    #[test]
    fn deserialize_team_response_from_snake_case() {
        let raw = json!({
            "id": "team-1",
            "name": "Alpha",
            "agents": [],
            "lead_agent_id": "s1",
            "created_at": 1000,
            "updated_at": 2000
        });
        let team: TeamResponse = serde_json::from_value(raw).unwrap();
        assert_eq!(team.id, "team-1");
        assert!(team.assistants.is_empty());
        assert_eq!(team.leader_assistant_id.as_deref(), Some("s1"));
        assert_eq!(team.created_at, 1000);
    }

    // -- F. TeamSessionStatus / TeamSessionPhase serde roundtrip -----------------

    fn assert_session_status_roundtrip(status: TeamSessionStatus, wire: &str) {
        let json = serde_json::to_value(&status).unwrap();
        assert_eq!(json, serde_json::Value::String(wire.into()));
        let parsed: TeamSessionStatus = serde_json::from_value(json).unwrap();
        assert_eq!(parsed, status);
    }

    fn assert_session_phase_roundtrip(phase: TeamSessionPhase, wire: &str) {
        let json = serde_json::to_value(&phase).unwrap();
        assert_eq!(json, serde_json::Value::String(wire.into()));
        let parsed: TeamSessionPhase = serde_json::from_value(json).unwrap();
        assert_eq!(parsed, phase);
    }

    #[test]
    fn team_session_status_roundtrips() {
        assert_session_status_roundtrip(TeamSessionStatus::Starting, "starting");
        assert_session_status_roundtrip(TeamSessionStatus::Ready, "ready");
        assert_session_status_roundtrip(TeamSessionStatus::Failed, "failed");
        assert_session_status_roundtrip(TeamSessionStatus::Stopped, "stopped");
    }

    #[test]
    fn team_session_phase_roundtrips() {
        assert_session_phase_roundtrip(TeamSessionPhase::LoadingTeam, "loading_team");
        assert_session_phase_roundtrip(TeamSessionPhase::StartingBridge, "starting_bridge");
        assert_session_phase_roundtrip(TeamSessionPhase::AttachingAgents, "attaching_agents");
        assert_session_phase_roundtrip(TeamSessionPhase::Recovering, "recovering");
    }

    // -- G. TeamSessionStatusPayload & TeammateMessagePayload --------------------

    #[test]
    fn serialize_team_session_status_payload_all_fields_present() {
        let payload = TeamSessionStatusPayload {
            team_id: "team-1".into(),
            status: TeamSessionStatus::Ready,
            phase: Some(TeamSessionPhase::Recovering),
            server_count: Some(7),
            error: Some("boom".into()),
        };
        let json = serde_json::to_value(&payload).unwrap();
        assert_eq!(json["team_id"], "team-1");
        assert_eq!(json["status"], "ready");
        assert_eq!(json["phase"], "recovering");
        assert_eq!(json["server_count"], 7);
        assert_eq!(json["error"], "boom");
    }

    #[test]
    fn serialize_team_session_status_payload_optional_fields_omitted() {
        let payload = TeamSessionStatusPayload {
            team_id: "team-1".into(),
            status: TeamSessionStatus::Starting,
            phase: None,
            server_count: None,
            error: None,
        };
        let json = serde_json::to_value(&payload).unwrap();
        assert_eq!(json["team_id"], "team-1");
        assert_eq!(json["status"], "starting");
        assert!(json.get("phase").is_none());
        assert!(json.get("server_count").is_none());
        assert!(json.get("error").is_none());
    }

    #[test]
    fn serialize_teammate_message_payload_all_fields_present() {
        let payload = TeammateMessagePayload {
            conversation_id: "conv-9".into(),
            content: "ping".into(),
            from_slot_id: "slot-1".into(),
            from_name: "Lead".into(),
        };
        let json = serde_json::to_value(&payload).unwrap();
        assert_eq!(json["conversation_id"], "conv-9");
        assert_eq!(json["content"], "ping");
        assert_eq!(json["from_slot_id"], "slot-1");
        assert_eq!(json["from_name"], "Lead");
    }

    fn active_slot_work() -> TeamSlotWorkPayload {
        TeamSlotWorkPayload {
            quota_retry_at_ms: None,
            idle_since_ms: None,
            slot_id: "lead-1".into(),
            role: TeamRunTargetRole::Lead,
            state: TeamSlotWorkState::Running,
            queued_foreground_count: 2,
            queued_background_count: 1,
            active_turn_id: Some("turn-1".into()),
            active_task_id: None,
            active_turn_started_at_ms: Some(10),
            active_turn_elapsed_ms: Some(25),
            active_turn_slow: Some(false),
            active_turn_slow_threshold_ms: Some(600_000),
            blocked_reason: None,
            team_run_id: Some("run-1".into()),
        }
    }

    fn active_run_payload() -> TeamRunPayload {
        TeamRunPayload {
            team_id: "team-1".into(),
            team_run_id: "run-1".into(),
            source: TeamRunSource::UserMessage,
            has_user_intervention: true,
            target_slot_id: "lead-1".into(),
            target_role: TeamRunTargetRole::Lead,
            status: TeamRunStatus::Running,
            queued_intent_count: 2,
            starting_batch_count: 0,
            running_batch_count: 1,
            active_enqueue_lease_count: 0,
            slot_work: vec![active_slot_work()],
        }
    }

    #[test]
    fn team_run_source_serializes_snake_case() {
        assert_eq!(
            serde_json::to_value(TeamRunSource::UserMessage).unwrap(),
            serde_json::json!("user_message")
        );
    }

    #[test]
    fn team_slot_work_payload_serializes_authoritative_coordinator_state() {
        assert_eq!(
            serde_json::to_value(active_slot_work()).unwrap(),
            serde_json::json!({
                "slot_id": "lead-1",
                "role": "lead",
                "state": "running",
                "queued_foreground_count": 2,
                "queued_background_count": 1,
                "active_turn_id": "turn-1",
                "active_turn_started_at_ms": 10,
                "active_turn_elapsed_ms": 25,
                "active_turn_slow": false,
                "active_turn_slow_threshold_ms": 600000,
                "blocked_reason": null,
                "team_run_id": "run-1"
            })
        );
    }

    #[test]
    fn team_run_payload_serializes_authoritative_work_counts() {
        let value = serde_json::to_value(active_run_payload()).unwrap();
        assert_eq!(value["queued_intent_count"], 2);
        assert_eq!(value["running_batch_count"], 1);
        assert_eq!(value["slot_work"][0]["state"], "running");
        assert!(value.get("content").is_none());
    }

    #[test]
    fn team_run_ack_embeds_the_complete_run_snapshot() {
        let ack = TeamRunAckResponse {
            enqueue_status: TeamMessageEnqueueStatus::Queued,
            message_id: "message-1".into(),
            run: active_run_payload(),
        };

        let value = serde_json::to_value(ack).unwrap();
        assert_eq!(value["enqueue_status"], "queued");
        assert_eq!(value["message_id"], "message-1");
        assert_eq!(value["run"]["team_run_id"], "run-1");
        assert_eq!(value["run"]["slot_work"][0]["active_turn_id"], "turn-1");
    }

    #[test]
    fn team_run_state_response_keeps_global_slot_work_without_active_run() {
        let value = serde_json::to_value(TeamRunStateResponse {
            session_generation: Some("generation-1".into()),
            active_run: None,
            slot_work: vec![active_slot_work()],
        })
        .unwrap();

        assert_eq!(value["session_generation"], "generation-1");
        assert!(value["active_run"].is_null());
        assert_eq!(value["slot_work"][0]["slot_id"], "lead-1");
    }

    #[test]
    fn team_slot_work_block_reasons_serialize_snake_case() {
        assert_eq!(
            serde_json::to_value(TeamSlotBlockedReason::RuntimeStarting).unwrap(),
            serde_json::json!("runtime_starting")
        );
        assert_eq!(
            serde_json::to_value(TeamSlotBlockedReason::SessionStopped).unwrap(),
            serde_json::json!("session_stopped")
        );
    }

    #[test]
    fn team_send_message_queued_response_serializes_authoritative_target() {
        let response = TeamSendMessageQueuedResponse {
            team_run_id: Some("run-1".into()),
            target: active_slot_work(),
        };
        let value = serde_json::to_value(response).unwrap();

        assert_eq!(value["team_run_id"], "run-1");
        assert_eq!(value["target"]["state"], "running");
        assert_eq!(value["target"]["queued_foreground_count"], 2);
    }

    #[test]
    fn team_session_binding_decodes_persisted_extra_contract() {
        let extra = serde_json::json!({
            "teamId": "team-1",
            "slot_id": "lead-1",
            "role": "lead",
            "backend": "claude",
            "session_mode": "full_auto",
            "current_model_id": "opus",
            "team_mcp_stdio_config": {
                "team_id": "team-1",
                "port": 4242,
                "token": "token",
                "slot_id": "lead-1",
                "binary_path": "/tmp/aioncore"
            }
        });

        let binding = TeamSessionBinding::from_extra_value(&extra).unwrap().unwrap();

        assert_eq!(binding.team_id, "team-1");
        assert_eq!(binding.slot_id.as_deref(), Some("lead-1"));
        assert_eq!(binding.role.as_deref(), Some("lead"));
        assert_eq!(binding.runtime_seed.backend.as_deref(), Some("claude"));
        assert_eq!(binding.runtime_seed.session_mode.as_deref(), Some("full_auto"));
        assert_eq!(binding.runtime_seed.current_model_id.as_deref(), Some("opus"));
        let mcp = binding.mcp.unwrap();
        assert_eq!(mcp.stdio.team_id, "team-1");
        assert_eq!(mcp.stdio.slot_id, "lead-1");
    }

    #[test]
    fn team_session_binding_ignores_missing_or_blank_team_marker() {
        assert!(
            TeamSessionBinding::from_extra_value(&serde_json::json!({}))
                .unwrap()
                .is_none()
        );
        assert!(
            TeamSessionBinding::from_extra_value(&serde_json::json!({"teamId": "  "}))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn team_session_binding_marker_reader_extracts_team_id_only() {
        let extra = r#"{"teamId":"team-9","team_mcp_stdio_config":{"invalid":true}}"#;
        assert_eq!(
            TeamSessionBinding::team_id_marker_from_extra_str(extra).as_deref(),
            Some("team-9")
        );
    }

    #[test]
    fn team_agent_runtime_status_dormant_serializes_snake_case() {
        assert_eq!(
            serde_json::to_value(TeamAgentRuntimeStatus::Dormant).unwrap(),
            json!("dormant")
        );
        let parsed: TeamAgentRuntimeStatus = serde_json::from_value(json!("dormant")).unwrap();
        assert_eq!(parsed, TeamAgentRuntimeStatus::Dormant);
    }

    #[test]
    fn interrupt_request_defaults_to_retaining_the_existing_queue() {
        let request: InterruptTeamAgentRequest = serde_json::from_value(json!({
            "message": "corrected requirement"
        }))
        .unwrap();
        assert_eq!(request.queued_policy, TeamQueuedPolicy::Retain);
        assert!(request.files.is_none());
        assert!(request.reason.is_none());
    }

    // -- G. Team activity read DTOs & events ----------------------------------

    #[test]
    fn team_mailbox_message_response_field_names_and_roundtrip() {
        let resp = TeamMailboxMessageResponse {
            id: "m1".into(),
            team_id: "t1".into(),
            from_agent_id: "a2".into(),
            to_agent_id: "a1".into(),
            msg_type: "message".into(),
            content: "hello".into(),
            summary: Some("hi".into()),
            files: vec!["/tmp/a.txt".into()],
            read: false,
            created_at: 1000,
        };
        let value = serde_json::to_value(&resp).unwrap();
        assert_eq!(value["id"], json!("m1"));
        assert_eq!(value["team_id"], json!("t1"));
        assert_eq!(value["from_agent_id"], json!("a2"));
        assert_eq!(value["to_agent_id"], json!("a1"));
        assert_eq!(value["msg_type"], json!("message"));
        assert_eq!(value["summary"], json!("hi"));
        assert_eq!(value["files"], json!(["/tmp/a.txt"]));
        assert_eq!(value["read"], json!(false));
        assert_eq!(value["created_at"], json!(1000));
        let restored: TeamMailboxMessageResponse = serde_json::from_value(value).unwrap();
        assert_eq!(restored, resp);
    }

    #[test]
    fn team_task_response_field_names_and_roundtrip_no_metadata() {
        let resp = TeamTaskResponse {
            verification: None,
            unresolved_dependencies: None,
            id: "tk1".into(),
            team_id: "t1".into(),
            subject: "Build".into(),
            description: None,
            status: "in_progress".into(),
            owner: Some("a1".into()),
            blocked_by: vec!["tk0".into()],
            blocks: vec!["tk2".into()],
            kind: None,
            task_class: None,
            requires_review: false,
            exclusive_resource: None,
            contract: None,
            result_path: None,
            created_at: 1,
            updated_at: 2,
        };
        let value = serde_json::to_value(&resp).unwrap();
        assert_eq!(value["status"], json!("in_progress"));
        assert_eq!(value["blocked_by"], json!(["tk0"]));
        assert_eq!(value["blocks"], json!(["tk2"]));
        assert!(value.get("metadata").is_none(), "metadata must not be exposed");
        let restored: TeamTaskResponse = serde_json::from_value(value).unwrap();
        assert_eq!(restored, resp);
    }

    #[test]
    fn team_mailbox_change_serializes_snake_case() {
        assert_eq!(
            serde_json::to_value(TeamMailboxChange::Created).unwrap(),
            json!("created")
        );
        assert_eq!(serde_json::to_value(TeamMailboxChange::Read).unwrap(), json!("read"));
        let parsed: TeamMailboxChange = serde_json::from_value(json!("read")).unwrap();
        assert_eq!(parsed, TeamMailboxChange::Read);
    }

    #[test]
    fn team_task_change_serializes_snake_case() {
        assert_eq!(serde_json::to_value(TeamTaskChange::Created).unwrap(), json!("created"));
        assert_eq!(serde_json::to_value(TeamTaskChange::Updated).unwrap(), json!("updated"));
        let parsed: TeamTaskChange = serde_json::from_value(json!("updated")).unwrap();
        assert_eq!(parsed, TeamTaskChange::Updated);
    }

    #[test]
    fn team_task_changed_payload_shape() {
        let payload = TeamTaskChangedPayload {
            team_id: "t1".into(),
            task: TeamTaskResponse {
                verification: None,
                unresolved_dependencies: None,
                id: "tk1".into(),
                team_id: "t1".into(),
                subject: "Build".into(),
                description: None,
                status: "pending".into(),
                owner: None,
                blocked_by: vec![],
                blocks: vec![],
                kind: None,
                task_class: None,
                requires_review: false,
                exclusive_resource: None,
                contract: None,
                result_path: None,
                created_at: 1,
                updated_at: 1,
            },
            change: TeamTaskChange::Created,
        };
        let value = serde_json::to_value(&payload).unwrap();
        assert_eq!(value["team_id"], json!("t1"));
        assert_eq!(value["change"], json!("created"));
        assert_eq!(value["task"]["id"], json!("tk1"));
        let restored: TeamTaskChangedPayload = serde_json::from_value(value).unwrap();
        assert_eq!(restored, payload);
    }

    #[test]
    fn team_mailbox_changed_payload_shape() {
        let payload = TeamMailboxChangedPayload {
            team_id: "t1".into(),
            message: TeamMailboxMessageResponse {
                id: "m1".into(),
                team_id: "t1".into(),
                from_agent_id: "a2".into(),
                to_agent_id: "a1".into(),
                msg_type: "message".into(),
                content: "hi".into(),
                summary: None,
                files: vec![],
                read: true,
                created_at: 1,
            },
            change: TeamMailboxChange::Read,
        };
        let value = serde_json::to_value(&payload).unwrap();
        assert_eq!(value["team_id"], json!("t1"));
        assert_eq!(value["change"], json!("read"));
        assert_eq!(value["message"]["id"], json!("m1"));
        assert_eq!(value["message"]["read"], json!(true));
        let restored: TeamMailboxChangedPayload = serde_json::from_value(value).unwrap();
        assert_eq!(restored, payload);
    }
}
