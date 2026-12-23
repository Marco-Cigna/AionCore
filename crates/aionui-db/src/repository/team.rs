use crate::error::DbError;
use crate::models::{MailboxMessageRow, TeamRow, TeamTaskRow, TeamTurnUsageRow};

/// Timings only. No prompts, chat bodies or command lines.
#[derive(Default, Debug)]
pub struct PerformanceRows {
    pub completed: Vec<(String, i64, i64, bool)>,
    pub assignments: Vec<(i64, Option<i64>)>,
    pub limits: Vec<(String, String, i64, i64)>,
    pub lead: Vec<(i64, i64, Option<i64>)>,
    pub waits: Vec<(String, String, i64, i64)>,
    pub recording_since: Option<i64>,
}

/// Internal projection only. Tool metadata is classified before crossing the team API.
#[derive(sqlx::FromRow)]
pub struct MemberProgress {
    pub slot: String,
    pub at: i64,
    pub kind: String,
    pub status: String,
    pub tool_meta: Option<String>,
}

/// Switch the runtime binding without replacing the conversation or its history.
pub struct LeadRuntimeSwitch<'a> {
    pub slot: &'a str,
    pub conversation: &'a str,
    pub previous_type: &'a str,
    pub previous_backend: &'a str,
    pub agent_type: &'a str,
    pub backend: &'a str,
    pub model: &'a str,
    pub mode: &'a str,
    pub agent_id: &'a str,
    pub agent_source: &'a str,
    pub assistant_id: Option<&'a str>,
    pub agents_json: &'a str,
}

#[derive(Clone, Copy)]
pub struct TeamCapacityWindow<'a> {
    pub slot: &'a str,
    pub backend: &'a str,
    pub model: &'a str,
    pub until: i64,
    pub claude_account: Option<u32>,
}

/// Sort/paging direction for the activity feed cursor queries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageDirection {
    /// Newest first; `load more` walks toward older rows.
    Desc,
    /// Oldest first; `load more` walks toward newer rows.
    Asc,
}

/// Keyset-pagination cursor. Rows strictly beyond `(created_at, id)` in the
/// requested direction are returned. `id` is compared lexicographically to
/// match the `ORDER BY ... id` tiebreak.
#[derive(Debug, Clone)]
pub struct ActivityCursor {
    pub created_at: i64,
    pub id: String,
}

/// Parameters for updating a team record.
#[derive(Debug, Clone, Default)]
pub struct UpdateTeamParams {
    pub name: Option<String>,
    pub workspace: Option<String>,
    pub agents: Option<String>,
    pub lead_agent_id: Option<String>,
    pub session_mode: Option<String>,
    /// Project binding (project-bind side branch); `Some` sets the column.
    pub project_id: Option<String>,
    pub folder_id: Option<String>,
    /// JSON-serialized `TeamEfficiencySettings`; `Some` sets the column.
    pub efficiency_settings: Option<String>,
}

/// Optional filters for listing `team_turn_usage` rows.
#[derive(Debug, Clone, Default)]
pub struct TeamTurnUsageQuery {
    pub slot_id: Option<String>,
    pub task_id: Option<String>,
    pub since_ms: Option<i64>,
    pub limit: Option<i64>,
}

/// Parameters for updating a task record.
#[derive(Debug, Clone, Default)]
pub struct UpdateTaskParams {
    pub status: Option<String>,
    pub description: Option<String>,
    pub owner: Option<String>,
    pub blocked_by: Option<String>,
    pub metadata: Option<String>,
    pub kind: Option<String>,
    pub task_class: Option<String>,
    pub requires_review: Option<bool>,
    pub exclusive_resource: Option<String>,
    pub contract: Option<String>,
    pub result_path: Option<String>,
}

/// Data access abstraction for team collaboration tables.
///
/// Covers three tables: `teams`, `mailbox`, and `team_tasks`.
///
/// Object-safe via `async_trait` to support `Arc<dyn ITeamRepository>`.
#[async_trait::async_trait]
pub trait ITeamRepository: Send + Sync {
    // ── Team CRUD ────────────────────────────────────────────────────

    /// Inserts a new team record.
    async fn create_team(&self, row: &TeamRow) -> Result<(), DbError>;

    /// Returns all teams for startup/session restore.
    async fn list_teams_for_restore(&self) -> Result<Vec<TeamRow>, DbError>;

    /// Returns teams owned by `user_id`, ordered by creation time ascending.
    async fn list_teams_by_user(&self, user_id: &str) -> Result<Vec<TeamRow>, DbError>;

    /// Returns a single team owned by `user_id`, or `None` if not found.
    async fn get_team(&self, user_id: &str, team_id: &str) -> Result<Option<TeamRow>, DbError>;

    /// Returns a single team for startup/session restore.
    async fn get_team_for_restore(&self, team_id: &str) -> Result<Option<TeamRow>, DbError>;

    /// Updates a team by id with the provided fields.
    /// Returns `DbError::NotFound` if absent.
    async fn update_team(&self, user_id: &str, team_id: &str, params: &UpdateTeamParams) -> Result<(), DbError>;

    async fn switch_lead_runtime(
        &self,
        _user: &str,
        _team: &str,
        _change: LeadRuntimeSwitch<'_>,
    ) -> Result<(), DbError> {
        Err(DbError::Conflict(
            "This repository cannot switch Lead runtime types".into(),
        ))
    }

    /// Deletes a team by id. Returns `DbError::NotFound` if absent.
    async fn delete_team(&self, user_id: &str, team_id: &str) -> Result<(), DbError>;

    // ── Mailbox ──────────────────────────────────────────────────────

    /// Writes a message to the mailbox.
    async fn write_message(&self, user_id: &str, row: &MailboxMessageRow) -> Result<(), DbError>;

    /// Atomically reads all unread messages for `to_agent_id` in a team
    /// and marks them as read. Uses `BEGIN IMMEDIATE` for atomicity.
    async fn read_unread_and_mark(
        &self,
        user_id: &str,
        team_id: &str,
        to_agent_id: &str,
    ) -> Result<Vec<MailboxMessageRow>, DbError>;

    /// Reads all unread messages for `to_agent_id` without marking them as read.
    async fn peek_unread(
        &self,
        user_id: &str,
        team_id: &str,
        to_agent_id: &str,
    ) -> Result<Vec<MailboxMessageRow>, DbError>;

    /// Reads the requested unread messages for `to_agent_id` without marking
    /// them as read. Missing or already-read IDs are omitted. Rows are ordered
    /// like `peek_unread` (`created_at ASC, id ASC`) so callers may rely on FIFO
    /// order regardless of the order of `ids`.
    async fn peek_unread_by_ids(
        &self,
        user_id: &str,
        team_id: &str,
        to_agent_id: &str,
        ids: &[String],
    ) -> Result<Vec<MailboxMessageRow>, DbError>;

    /// Marks the given message IDs as read. IDs that don't exist are silently ignored.
    async fn mark_read_batch(&self, user_id: &str, team_id: &str, ids: &[String]) -> Result<(), DbError>;

    /// Returns message history for an agent, optionally limited.
    /// Messages are ordered by `created_at` ascending.
    async fn get_history(
        &self,
        user_id: &str,
        team_id: &str,
        to_agent_id: &str,
        limit: Option<i64>,
    ) -> Result<Vec<MailboxMessageRow>, DbError>;

    /// Returns the most recent messages for the whole team, ordered by
    /// `created_at` descending and capped at `limit`. Backs the read-only
    /// team activity view (all recipients, not a single mailbox).
    async fn list_messages_by_team(&self, team_id: &str, limit: i64) -> Result<Vec<MailboxMessageRow>, DbError>;

    /// Keyset-paginated team-wide messages for the activity feed. Returns up to
    /// `limit` rows strictly beyond `cursor` in `direction` order (no cursor =
    /// first page). Ordered `(created_at, id)` per direction.
    async fn list_messages_by_team_paged(
        &self,
        team_id: &str,
        cursor: Option<ActivityCursor>,
        direction: PageDirection,
        limit: i64,
    ) -> Result<Vec<MailboxMessageRow>, DbError>;

    /// Returns the message rows with the given ids, ordered by `created_at`
    /// descending. Used to build full payloads after a batch read-mark.
    /// An empty `ids` slice yields an empty result without querying.
    async fn list_messages_by_ids(&self, ids: &[String]) -> Result<Vec<MailboxMessageRow>, DbError>;

    /// Deletes all mailbox messages belonging to a team.
    async fn delete_mailbox_by_team(&self, user_id: &str, team_id: &str) -> Result<(), DbError>;

    // ── Tasks ────────────────────────────────────────────────────────

    /// Creates a new task.
    async fn create_task(&self, user_id: &str, row: &TeamTaskRow) -> Result<(), DbError>;
    /// Publish a fully linked graph in one transaction, before it can be dispatched.
    async fn create_plan(&self, _user: &str, _rows: &[TeamTaskRow]) -> Result<(), DbError> {
        Err(DbError::NotFound("atomic plans unavailable".into()))
    }
    /// Compare-and-swap the verification state. A late completion cannot overwrite reassignment.
    async fn transition_check(
        &self,
        _user: &str,
        _before: &TeamTaskRow,
        _after: &TeamTaskRow,
    ) -> Result<bool, DbError> {
        Ok(false)
    }

    /// Finds a task by exact id within a team.
    async fn find_task_by_id(
        &self,
        user_id: &str,
        team_id: &str,
        task_id: &str,
    ) -> Result<Option<TeamTaskRow>, DbError>;

    /// Updates a task by id with the provided fields.
    /// Returns `DbError::NotFound` if absent.
    async fn update_task(
        &self,
        user_id: &str,
        team_id: &str,
        task_id: &str,
        params: &UpdateTaskParams,
    ) -> Result<(), DbError>;

    /// Returns all tasks for a team, ordered by `created_at` ascending.
    async fn list_tasks(&self, user_id: &str, team_id: &str) -> Result<Vec<TeamTaskRow>, DbError>;

    /// Keyset-paginated team tasks for the activity feed (user-scoped). Up to
    /// `limit` rows strictly beyond `cursor` in `direction` order.
    async fn list_tasks_paged(
        &self,
        user_id: &str,
        team_id: &str,
        cursor: Option<ActivityCursor>,
        direction: PageDirection,
        limit: i64,
    ) -> Result<Vec<TeamTaskRow>, DbError>;

    /// Returns the task rows with the given ids within a team (user-scoped),
    /// ordered by `created_at` descending. Used to resolve dependency
    /// (`blocked_by`) subjects for tasks that may lie outside the loaded
    /// activity page. An empty `ids` slice yields an empty result without
    /// querying. Unknown ids are silently ignored.
    async fn list_tasks_by_ids(
        &self,
        user_id: &str,
        team_id: &str,
        ids: &[String],
    ) -> Result<Vec<TeamTaskRow>, DbError>;

    /// Appends `blocked_task_id` to the `blocks` JSON array of `task_id`.
    /// This is a transactional JSON array append operation.
    async fn append_to_blocks(
        &self,
        user_id: &str,
        team_id: &str,
        task_id: &str,
        blocked_task_id: &str,
    ) -> Result<(), DbError>;

    /// Removes `unblocked_task_id` from the `blocked_by` JSON array of `task_id`.
    /// This is a transactional JSON array removal operation.
    async fn remove_from_blocked_by(
        &self,
        user_id: &str,
        team_id: &str,
        task_id: &str,
        unblocked_task_id: &str,
    ) -> Result<(), DbError>;

    /// Deletes all tasks belonging to a team.
    async fn delete_tasks_by_team(&self, user_id: &str, team_id: &str) -> Result<(), DbError>;

    /// Atomically claims a task for `owner`: moves it `pending -> in_progress`
    /// and sets the owner, but only while it is still pending and unowned.
    ///
    /// Returns `true` when this call won the claim. Runtime auto-dispatch relies
    /// on this so a task can never be handed to two workers. The default
    /// implementation is a non-atomic read-then-write for in-memory test repos;
    /// SQLite overrides it with a single conditional `UPDATE`.
    async fn claim_pending_task(
        &self,
        user_id: &str,
        team_id: &str,
        task_id: &str,
        owner: &str,
    ) -> Result<bool, DbError> {
        let Some(row) = self.find_task_by_id(user_id, team_id, task_id).await? else {
            return Ok(false);
        };
        if row.status != "pending" || row.owner.as_deref().is_some_and(|o| !o.is_empty()) {
            return Ok(false);
        }
        self.update_task(
            user_id,
            team_id,
            task_id,
            &UpdateTaskParams {
                status: Some("in_progress".to_owned()),
                owner: Some(owner.to_owned()),
                ..Default::default()
            },
        )
        .await?;
        Ok(true)
    }

    /// Atomically persist a claim and the worker's receipt. SQLite implements
    /// this as a transaction. The fallback serves in-memory repositories.
    async fn claim_with_receipt(&self, user: &str, task: &str, receipt: &MailboxMessageRow) -> Result<bool, DbError> {
        if !self
            .claim_pending_task(user, &receipt.team_id, task, &receipt.to_agent_id)
            .await?
        {
            return Ok(false);
        }
        if let Err(error) = self.write_message(user, receipt).await {
            self.release_task_claim(user, &receipt.team_id, task, &receipt.to_agent_id)
                .await?;
            return Err(error);
        }
        Ok(true)
    }

    /// Release only this exact attempt, atomically retiring its unread receipt.
    /// Repositories without attempt fencing leave ownership intact.
    async fn return_assignment(
        &self,
        _user: &str,
        _team: &str,
        _slot: &str,
        _task: &str,
        _receipt: &str,
    ) -> Result<bool, DbError> {
        Ok(false)
    }

    async fn record_assignment_start(&self, _user: &str, _team: &str, _receipt: &str, _at: i64) -> Result<(), DbError> {
        Ok(())
    }
    async fn enable_performance(&self, _user: &str, _team: &str) -> Result<(), DbError> {
        Ok(())
    }
    async fn performance_rows(
        &self,
        _user: &str,
        _team: &str,
        _since: i64,
        _now: i64,
    ) -> Result<PerformanceRows, DbError> {
        Ok(PerformanceRows::default())
    }
    async fn record_lead_batch(
        &self,
        _user: &str,
        _team: &str,
        _turn: &str,
        _ids: &[String],
        _at: i64,
    ) -> Result<(), DbError> {
        Ok(())
    }
    async fn record_lock_wait(
        &self,
        _user: &str,
        _team: &str,
        _slot: &str,
        _resource: &str,
        _start: i64,
        _end: i64,
    ) -> Result<(), DbError> {
        Ok(())
    }
    async fn record_capacity_at(
        &self,
        user: &str,
        team: &str,
        window: TeamCapacityWindow<'_>,
        _at: i64,
    ) -> Result<(), DbError> {
        self.record_capacity_window(user, team, window).await
    }
    /// Closed observation intervals only. The payload contains slot IDs and phase codes.
    async fn record_worker_interval(
        &self,
        _user: &str,
        _team: &str,
        _start: i64,
        _end: i64,
        _phases: &str,
    ) -> Result<(), DbError> {
        Ok(())
    }

    async fn worker_intervals(
        &self,
        _user: &str,
        _team: &str,
        _since: i64,
    ) -> Result<Vec<(i64, i64, String)>, DbError> {
        Ok(Vec::new())
    }

    async fn member_progress(&self, _user: &str, _team: &str) -> Result<Vec<MemberProgress>, DbError> {
        Ok(vec![])
    }
    async fn stalled_receipts(
        &self,
        _user: &str,
        _team: &str,
        _before: i64,
    ) -> Result<Vec<(String, String, String)>, DbError> {
        Ok(vec![])
    }
    async fn record_capacity_window(
        &self,
        _user: &str,
        _team: &str,
        _window: TeamCapacityWindow<'_>,
    ) -> Result<(), DbError> {
        Ok(())
    }
    /// Preflight before restarting a worker. Release repeats this check atomically.
    async fn can_release_switched_claude_window(
        &self,
        _user: &str,
        _team: &str,
        _window: TeamCapacityWindow<'_>,
    ) -> Result<bool, DbError> {
        Ok(false)
    }
    async fn release_switched_claude_window(
        &self,
        _user: &str,
        _team: &str,
        _window: TeamCapacityWindow<'_>,
    ) -> Result<bool, DbError> {
        Ok(false)
    }
    async fn active_capacity_windows(
        &self,
        _user: &str,
        _team: &str,
    ) -> Result<Vec<(String, String, String, i64)>, DbError> {
        Ok(vec![])
    }
    async fn assignment_metrics(&self, _user: &str, _team: &str) -> Result<(i64, i64, i64, i64), DbError> {
        Ok((0, 0, 0, 0))
    }

    /// Undoes [`Self::claim_pending_task`] when the claimed worker could not be
    /// notified: returns the task to `pending` and clears the owner, but only
    /// while it is still `in_progress` and owned by `owner`.
    async fn release_task_claim(
        &self,
        user_id: &str,
        team_id: &str,
        task_id: &str,
        owner: &str,
    ) -> Result<bool, DbError> {
        let Some(row) = self.find_task_by_id(user_id, team_id, task_id).await? else {
            return Ok(false);
        };
        if row.status != "in_progress" || row.owner.as_deref() != Some(owner) {
            return Ok(false);
        }
        self.update_task(
            user_id,
            team_id,
            task_id,
            &UpdateTaskParams {
                status: Some("pending".to_owned()),
                ..Default::default()
            },
        )
        .await?;
        Ok(true)
    }

    // ── Turn Usage Metrics ───────────────────────────────────────────

    /// Records a single turn usage row for a team member.
    async fn insert_turn_usage(&self, _user_id: &str, _row: &TeamTurnUsageRow) -> Result<(), DbError> {
        Ok(())
    }

    /// Lists recorded turn usage rows for a team ordered by `finished_at DESC`.
    async fn list_turn_usage(
        &self,
        _user_id: &str,
        _team_id: &str,
        _query: &TeamTurnUsageQuery,
    ) -> Result<Vec<TeamTurnUsageRow>, DbError> {
        Ok(Vec::new())
    }

    /// Deletes all recorded turn usage rows belonging to a team.
    async fn delete_turn_usage_by_team(&self, _user_id: &str, _team_id: &str) -> Result<(), DbError> {
        Ok(())
    }
}
