use aionui_common::now_ms;
use sqlx::SqlitePool;

use crate::error::DbError;
use crate::models::{MailboxMessageRow, TeamRow, TeamTaskRow, TeamTurnUsageRow};
use crate::repository::team::{
    ActivityCursor, ITeamRepository, PageDirection, TeamTurnUsageQuery, UpdateTaskParams, UpdateTeamParams,
};

/// SQLite-backed implementation of [`ITeamRepository`].
#[derive(Clone, Debug)]
pub struct SqliteTeamRepository {
    pool: SqlitePool,
}

impl SqliteTeamRepository {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }
}

#[async_trait::async_trait]
impl ITeamRepository for SqliteTeamRepository {
    // ── Team CRUD ────────────────────────────────────────────────────

    async fn create_team(&self, row: &TeamRow) -> Result<(), DbError> {
        sqlx::query(
            "INSERT INTO teams (id, user_id, name, workspace, workspace_mode, agents, lead_agent_id, session_mode, agents_version, created_at, updated_at, project_id, folder_id, efficiency_settings) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&row.id)
        .bind(&row.user_id)
        .bind(&row.name)
        .bind(&row.workspace)
        .bind(&row.workspace_mode)
        .bind(&row.agents)
        .bind(&row.lead_agent_id)
        .bind(&row.session_mode)
        .bind(&row.agents_version)
        .bind(row.created_at)
        .bind(row.updated_at)
        .bind(&row.project_id)
        .bind(&row.folder_id)
        .bind(&row.efficiency_settings)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn list_teams_for_restore(&self) -> Result<Vec<TeamRow>, DbError> {
        let rows = sqlx::query_as::<_, TeamRow>("SELECT * FROM teams ORDER BY created_at ASC")
            .fetch_all(&self.pool)
            .await?;
        Ok(rows)
    }

    async fn list_teams_by_user(&self, user_id: &str) -> Result<Vec<TeamRow>, DbError> {
        // Archived teams are hidden from the active list; they surface only in the
        // sidebar archive read model. Restore paths use the `_for_restore` variants.
        let rows = sqlx::query_as::<_, TeamRow>(
            "SELECT * FROM teams WHERE user_id = ? AND archived_at IS NULL ORDER BY created_at ASC",
        )
        .bind(user_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    async fn get_team(&self, user_id: &str, team_id: &str) -> Result<Option<TeamRow>, DbError> {
        let row = sqlx::query_as::<_, TeamRow>("SELECT * FROM teams WHERE user_id = ? AND id = ?")
            .bind(user_id)
            .bind(team_id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row)
    }

    async fn get_team_for_restore(&self, team_id: &str) -> Result<Option<TeamRow>, DbError> {
        let row = sqlx::query_as::<_, TeamRow>("SELECT * FROM teams WHERE id = ?")
            .bind(team_id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row)
    }

    async fn update_team(&self, user_id: &str, team_id: &str, params: &UpdateTeamParams) -> Result<(), DbError> {
        let mut set_clauses = Vec::new();
        if params.name.is_some() {
            set_clauses.push("name = ?");
        }
        if params.workspace.is_some() {
            set_clauses.push("workspace = ?");
        }
        if params.agents.is_some() {
            set_clauses.push("agents = ?");
        }
        if params.lead_agent_id.is_some() {
            set_clauses.push("lead_agent_id = ?");
        }
        if params.session_mode.is_some() {
            set_clauses.push("session_mode = ?");
        }
        if params.project_id.is_some() {
            set_clauses.push("project_id = ?");
        }
        if params.folder_id.is_some() {
            set_clauses.push("folder_id = ?");
        }
        if params.efficiency_settings.is_some() {
            set_clauses.push("efficiency_settings = ?");
        }

        if set_clauses.is_empty() {
            return Ok(());
        }

        set_clauses.push("updated_at = ?");
        let sql = format!(
            "UPDATE teams SET {} WHERE user_id = ? AND id = ?",
            set_clauses.join(", ")
        );

        let mut query = sqlx::query(&sql);
        if let Some(ref name) = params.name {
            query = query.bind(name);
        }
        if let Some(ref workspace) = params.workspace {
            query = query.bind(workspace);
        }
        if let Some(ref agents) = params.agents {
            query = query.bind(agents);
        }
        if let Some(ref lead_agent_id) = params.lead_agent_id {
            query = query.bind(lead_agent_id);
        }
        if let Some(ref session_mode) = params.session_mode {
            query = query.bind(session_mode);
        }
        if let Some(ref project_id) = params.project_id {
            query = query.bind(project_id);
        }
        if let Some(ref folder_id) = params.folder_id {
            query = query.bind(folder_id);
        }
        if let Some(ref efficiency_settings) = params.efficiency_settings {
            query = query.bind(efficiency_settings);
        }
        query = query.bind(now_ms());
        query = query.bind(user_id);
        query = query.bind(team_id);

        let result = query.execute(&self.pool).await?;
        if result.rows_affected() == 0 {
            return Err(DbError::NotFound(format!("team {team_id}")));
        }
        Ok(())
    }

    async fn delete_team(&self, user_id: &str, team_id: &str) -> Result<(), DbError> {
        let result = sqlx::query("DELETE FROM teams WHERE user_id = ? AND id = ?")
            .bind(user_id)
            .bind(team_id)
            .execute(&self.pool)
            .await?;
        if result.rows_affected() == 0 {
            return Err(DbError::NotFound(format!("team {team_id}")));
        }
        Ok(())
    }

    // ── Mailbox ──────────────────────────────────────────────────────

    async fn write_message(&self, user_id: &str, row: &MailboxMessageRow) -> Result<(), DbError> {
        let result = sqlx::query(
            "INSERT INTO mailbox \
                (id, team_id, to_agent_id, from_agent_id, type, content, summary, files, read, created_at) \
             SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ? \
             WHERE EXISTS (SELECT 1 FROM teams t WHERE t.id = ? AND t.user_id = ?)",
        )
        .bind(&row.id)
        .bind(&row.team_id)
        .bind(&row.to_agent_id)
        .bind(&row.from_agent_id)
        .bind(&row.msg_type)
        .bind(&row.content)
        .bind(&row.summary)
        .bind(&row.files)
        .bind(row.read)
        .bind(row.created_at)
        .bind(&row.team_id)
        .bind(user_id)
        .execute(&self.pool)
        .await?;
        if result.rows_affected() == 0 {
            return Err(DbError::NotFound(format!("team {}", row.team_id)));
        }
        Ok(())
    }

    async fn read_unread_and_mark(
        &self,
        user_id: &str,
        team_id: &str,
        to_agent_id: &str,
    ) -> Result<Vec<MailboxMessageRow>, DbError> {
        // Use BEGIN IMMEDIATE for atomicity: prevents concurrent readers
        // from seeing the same unread messages.
        let mut tx = self.pool.begin().await?;

        // SQLite does not support RETURNING on UPDATE, so we use a
        // two-step approach within the same IMMEDIATE transaction.
        sqlx::query("PRAGMA read_uncommitted = false").execute(&mut *tx).await?;

        let rows = sqlx::query_as::<_, MailboxMessageRow>(
            "SELECT id, team_id, to_agent_id, from_agent_id, \
                    type, content, summary, files, read, created_at \
             FROM mailbox \
             WHERE team_id = ? AND to_agent_id = ? AND read = 0 \
               AND EXISTS (SELECT 1 FROM teams t WHERE t.id = mailbox.team_id AND t.user_id = ?) \
             ORDER BY created_at ASC",
        )
        .bind(team_id)
        .bind(to_agent_id)
        .bind(user_id)
        .fetch_all(&mut *tx)
        .await?;

        if !rows.is_empty() {
            sqlx::query(
                "UPDATE mailbox SET read = 1 \
                 WHERE team_id = ? AND to_agent_id = ? AND read = 0 \
                   AND EXISTS (SELECT 1 FROM teams t WHERE t.id = mailbox.team_id AND t.user_id = ?)",
            )
            .bind(team_id)
            .bind(to_agent_id)
            .bind(user_id)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(rows)
    }

    async fn peek_unread(
        &self,
        user_id: &str,
        team_id: &str,
        to_agent_id: &str,
    ) -> Result<Vec<MailboxMessageRow>, DbError> {
        let rows = sqlx::query_as::<_, MailboxMessageRow>(
            "SELECT id, team_id, to_agent_id, from_agent_id, \
                    type, content, summary, files, read, created_at \
             FROM mailbox \
             WHERE team_id = ? AND to_agent_id = ? AND read = 0 \
               AND EXISTS (SELECT 1 FROM teams t WHERE t.id = mailbox.team_id AND t.user_id = ?) \
             ORDER BY created_at ASC, id ASC",
        )
        .bind(team_id)
        .bind(to_agent_id)
        .bind(user_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    async fn peek_unread_by_ids(
        &self,
        user_id: &str,
        team_id: &str,
        to_agent_id: &str,
        ids: &[String],
    ) -> Result<Vec<MailboxMessageRow>, DbError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut rows = Vec::new();
        for chunk in ids.chunks(500) {
            let placeholders = chunk.iter().map(|_| "?").collect::<Vec<_>>().join(",");
            let sql = format!(
                "SELECT id, team_id, to_agent_id, from_agent_id, \
                        type, content, summary, files, read, created_at \
                 FROM mailbox \
                 WHERE team_id = ? AND to_agent_id = ? AND read = 0 \
                   AND id IN ({placeholders}) \
                   AND EXISTS (SELECT 1 FROM teams t WHERE t.id = mailbox.team_id AND t.user_id = ?) \
                 ORDER BY created_at ASC, id ASC"
            );
            let mut query = sqlx::query_as::<_, MailboxMessageRow>(&sql)
                .bind(team_id)
                .bind(to_agent_id);
            for id in chunk {
                query = query.bind(id);
            }
            query = query.bind(user_id);
            rows.extend(query.fetch_all(&self.pool).await?);
        }
        // Each chunk is ordered by SQL, but chunk boundaries would still interleave
        // out of order, so restore the global FIFO order the trait promises.
        rows.sort_by(|left, right| {
            left.created_at
                .cmp(&right.created_at)
                .then_with(|| left.id.cmp(&right.id))
        });
        Ok(rows)
    }

    async fn mark_read_batch(&self, user_id: &str, team_id: &str, ids: &[String]) -> Result<(), DbError> {
        if ids.is_empty() {
            return Ok(());
        }
        // SQLite placeholder limit is 999; batch if needed.
        for chunk in ids.chunks(500) {
            let placeholders: String = chunk.iter().map(|_| "?").collect::<Vec<_>>().join(",");
            let sql = format!(
                "UPDATE mailbox SET read = 1 \
                 WHERE team_id = ? AND id IN ({placeholders}) \
                   AND EXISTS (SELECT 1 FROM teams t WHERE t.id = mailbox.team_id AND t.user_id = ?)"
            );
            let mut query = sqlx::query(&sql);
            query = query.bind(team_id);
            for id in chunk {
                query = query.bind(id);
            }
            query = query.bind(user_id);
            query.execute(&self.pool).await?;
        }
        Ok(())
    }

    async fn get_history(
        &self,
        user_id: &str,
        team_id: &str,
        to_agent_id: &str,
        limit: Option<i64>,
    ) -> Result<Vec<MailboxMessageRow>, DbError> {
        let rows = if let Some(limit) = limit {
            sqlx::query_as::<_, MailboxMessageRow>(
                "SELECT id, team_id, to_agent_id, from_agent_id, \
                        type, content, summary, files, read, created_at \
                 FROM mailbox \
                 WHERE team_id = ? AND to_agent_id = ? \
                   AND EXISTS (SELECT 1 FROM teams t WHERE t.id = mailbox.team_id AND t.user_id = ?) \
                 ORDER BY created_at ASC \
                 LIMIT ?",
            )
            .bind(team_id)
            .bind(to_agent_id)
            .bind(user_id)
            .bind(limit)
            .fetch_all(&self.pool)
            .await?
        } else {
            sqlx::query_as::<_, MailboxMessageRow>(
                "SELECT id, team_id, to_agent_id, from_agent_id, \
                        type, content, summary, files, read, created_at \
                 FROM mailbox \
                 WHERE team_id = ? AND to_agent_id = ? \
                   AND EXISTS (SELECT 1 FROM teams t WHERE t.id = mailbox.team_id AND t.user_id = ?) \
                 ORDER BY created_at ASC",
            )
            .bind(team_id)
            .bind(to_agent_id)
            .bind(user_id)
            .fetch_all(&self.pool)
            .await?
        };
        Ok(rows)
    }

    async fn list_messages_by_team(&self, team_id: &str, limit: i64) -> Result<Vec<MailboxMessageRow>, DbError> {
        let rows = sqlx::query_as::<_, MailboxMessageRow>(
            "SELECT id, team_id, to_agent_id, from_agent_id, \
                    type, content, summary, files, read, created_at \
             FROM mailbox \
             WHERE team_id = ? \
             ORDER BY created_at DESC \
             LIMIT ?",
        )
        .bind(team_id)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    async fn list_messages_by_team_paged(
        &self,
        team_id: &str,
        cursor: Option<ActivityCursor>,
        direction: PageDirection,
        limit: i64,
    ) -> Result<Vec<MailboxMessageRow>, DbError> {
        let (cmp, order) = match direction {
            PageDirection::Desc => ("<", "DESC"),
            PageDirection::Asc => (">", "ASC"),
        };
        let cursor_clause = if cursor.is_some() {
            format!("AND (created_at {cmp} ? OR (created_at = ? AND id {cmp} ?)) ")
        } else {
            String::new()
        };
        let sql = format!(
            "SELECT id, team_id, to_agent_id, from_agent_id, \
                    type, content, summary, files, read, created_at \
             FROM mailbox \
             WHERE team_id = ? {cursor_clause}\
             ORDER BY created_at {order}, id {order} \
             LIMIT ?"
        );
        let mut q = sqlx::query_as::<_, MailboxMessageRow>(&sql).bind(team_id);
        if let Some(c) = &cursor {
            q = q.bind(c.created_at).bind(c.created_at).bind(&c.id);
        }
        let rows = q.bind(limit).fetch_all(&self.pool).await?;
        Ok(rows)
    }

    async fn list_messages_by_ids(&self, ids: &[String]) -> Result<Vec<MailboxMessageRow>, DbError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        // SQLite placeholder limit is 999; batch in the same way as
        // `mark_read_batch` and merge the chunks.
        let mut out = Vec::new();
        for chunk in ids.chunks(500) {
            let placeholders: String = chunk.iter().map(|_| "?").collect::<Vec<_>>().join(",");
            let sql = format!(
                "SELECT id, team_id, to_agent_id, from_agent_id, \
                        type, content, summary, files, read, created_at \
                 FROM mailbox \
                 WHERE id IN ({placeholders}) \
                 ORDER BY created_at DESC"
            );
            let mut query = sqlx::query_as::<_, MailboxMessageRow>(&sql);
            for id in chunk {
                query = query.bind(id);
            }
            let rows = query.fetch_all(&self.pool).await?;
            out.extend(rows);
        }
        Ok(out)
    }

    async fn delete_mailbox_by_team(&self, user_id: &str, team_id: &str) -> Result<(), DbError> {
        sqlx::query(
            "DELETE FROM mailbox \
             WHERE team_id = ? \
               AND EXISTS (SELECT 1 FROM teams t WHERE t.id = mailbox.team_id AND t.user_id = ?)",
        )
        .bind(team_id)
        .bind(user_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    // ── Tasks ────────────────────────────────────────────────────────

    async fn create_task(&self, user_id: &str, row: &TeamTaskRow) -> Result<(), DbError> {
        let result = sqlx::query(
            "INSERT INTO team_tasks \
                (id, team_id, subject, description, status, owner, \
                 blocked_by, blocks, metadata, kind, task_class, requires_review, \
                 exclusive_resource, contract, result_path, created_at, updated_at) \
             SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ? \
             WHERE EXISTS (SELECT 1 FROM teams t WHERE t.id = ? AND t.user_id = ?)",
        )
        .bind(&row.id)
        .bind(&row.team_id)
        .bind(&row.subject)
        .bind(&row.description)
        .bind(&row.status)
        .bind(&row.owner)
        .bind(&row.blocked_by)
        .bind(&row.blocks)
        .bind(&row.metadata)
        .bind(&row.kind)
        .bind(&row.task_class)
        .bind(row.requires_review)
        .bind(&row.exclusive_resource)
        .bind(&row.contract)
        .bind(&row.result_path)
        .bind(row.created_at)
        .bind(row.updated_at)
        .bind(&row.team_id)
        .bind(user_id)
        .execute(&self.pool)
        .await?;
        if result.rows_affected() == 0 {
            return Err(DbError::NotFound(format!("team {}", row.team_id)));
        }
        Ok(())
    }

    async fn find_task_by_id(
        &self,
        user_id: &str,
        team_id: &str,
        task_id: &str,
    ) -> Result<Option<TeamTaskRow>, DbError> {
        let row = sqlx::query_as::<_, TeamTaskRow>(
            "SELECT * FROM team_tasks \
             WHERE team_id = ? AND id = ? \
               AND EXISTS (SELECT 1 FROM teams t WHERE t.id = team_tasks.team_id AND t.user_id = ?)",
        )
        .bind(team_id)
        .bind(task_id)
        .bind(user_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    async fn update_task(
        &self,
        user_id: &str,
        team_id: &str,
        task_id: &str,
        params: &UpdateTaskParams,
    ) -> Result<(), DbError> {
        let mut set_clauses = Vec::new();
        if params.status.is_some() {
            set_clauses.push("status = ?");
        }
        if params.description.is_some() {
            set_clauses.push("description = ?");
        }
        if params.owner.is_some() {
            set_clauses.push("owner = ?");
        }
        if params.blocked_by.is_some() {
            set_clauses.push("blocked_by = ?");
        }
        if params.metadata.is_some() {
            set_clauses.push("metadata = ?");
        }
        if params.kind.is_some() {
            set_clauses.push("kind = ?");
        }
        if params.task_class.is_some() {
            set_clauses.push("task_class = ?");
        }
        if params.requires_review.is_some() {
            set_clauses.push("requires_review = ?");
        }
        if params.exclusive_resource.is_some() {
            set_clauses.push("exclusive_resource = ?");
        }
        if params.contract.is_some() {
            set_clauses.push("contract = ?");
        }
        if params.result_path.is_some() {
            set_clauses.push("result_path = ?");
        }

        if set_clauses.is_empty() {
            return Ok(());
        }

        set_clauses.push("updated_at = ?");
        let sql = format!(
            "UPDATE team_tasks SET {} \
             WHERE team_id = ? AND id = ? \
               AND EXISTS (SELECT 1 FROM teams t WHERE t.id = team_tasks.team_id AND t.user_id = ?)",
            set_clauses.join(", ")
        );

        let mut query = sqlx::query(&sql);
        if let Some(ref status) = params.status {
            query = query.bind(status);
        }
        if let Some(ref description) = params.description {
            query = query.bind(description);
        }
        if let Some(ref owner) = params.owner {
            query = query.bind(owner);
        }
        if let Some(ref blocked_by) = params.blocked_by {
            query = query.bind(blocked_by);
        }
        if let Some(ref metadata) = params.metadata {
            query = query.bind(metadata);
        }
        if let Some(ref kind) = params.kind {
            query = query.bind(kind);
        }
        if let Some(ref task_class) = params.task_class {
            query = query.bind(task_class);
        }
        if let Some(requires_review) = params.requires_review {
            query = query.bind(requires_review);
        }
        if let Some(ref exclusive_resource) = params.exclusive_resource {
            query = query.bind(exclusive_resource);
        }
        if let Some(ref contract) = params.contract {
            query = query.bind(contract);
        }
        if let Some(ref result_path) = params.result_path {
            query = query.bind(result_path);
        }
        query = query.bind(now_ms());
        query = query.bind(team_id);
        query = query.bind(task_id);
        query = query.bind(user_id);

        let result = query.execute(&self.pool).await?;
        if result.rows_affected() == 0 {
            return Err(DbError::NotFound(format!("task {task_id}")));
        }
        Ok(())
    }

    async fn list_tasks(&self, user_id: &str, team_id: &str) -> Result<Vec<TeamTaskRow>, DbError> {
        let rows = sqlx::query_as::<_, TeamTaskRow>(
            "SELECT * FROM team_tasks \
             WHERE team_id = ? \
               AND EXISTS (SELECT 1 FROM teams t WHERE t.id = team_tasks.team_id AND t.user_id = ?) \
             ORDER BY created_at ASC",
        )
        .bind(team_id)
        .bind(user_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    async fn list_tasks_by_ids(
        &self,
        user_id: &str,
        team_id: &str,
        ids: &[String],
    ) -> Result<Vec<TeamTaskRow>, DbError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        // SQLite placeholder limit is 999; chunk defensively like
        // `list_messages_by_ids` and merge the results.
        let mut out = Vec::new();
        for chunk in ids.chunks(500) {
            let placeholders: String = chunk.iter().map(|_| "?").collect::<Vec<_>>().join(",");
            let sql = format!(
                "SELECT * FROM team_tasks \
                 WHERE team_id = ? \
                   AND EXISTS (SELECT 1 FROM teams t WHERE t.id = team_tasks.team_id AND t.user_id = ?) \
                   AND id IN ({placeholders}) \
                 ORDER BY created_at DESC"
            );
            let mut q = sqlx::query_as::<_, TeamTaskRow>(&sql).bind(team_id).bind(user_id);
            for id in chunk {
                q = q.bind(id);
            }
            out.extend(q.fetch_all(&self.pool).await?);
        }
        Ok(out)
    }

    async fn list_tasks_paged(
        &self,
        user_id: &str,
        team_id: &str,
        cursor: Option<ActivityCursor>,
        direction: PageDirection,
        limit: i64,
    ) -> Result<Vec<TeamTaskRow>, DbError> {
        let (cmp, order) = match direction {
            PageDirection::Desc => ("<", "DESC"),
            PageDirection::Asc => (">", "ASC"),
        };
        let cursor_clause = if cursor.is_some() {
            format!("AND (created_at {cmp} ? OR (created_at = ? AND id {cmp} ?)) ")
        } else {
            String::new()
        };
        let sql = format!(
            "SELECT * FROM team_tasks \
             WHERE team_id = ? \
               AND EXISTS (SELECT 1 FROM teams t WHERE t.id = team_tasks.team_id AND t.user_id = ?) \
               {cursor_clause}\
             ORDER BY created_at {order}, id {order} \
             LIMIT ?"
        );
        let mut q = sqlx::query_as::<_, TeamTaskRow>(&sql).bind(team_id).bind(user_id);
        if let Some(c) = &cursor {
            q = q.bind(c.created_at).bind(c.created_at).bind(&c.id);
        }
        let rows = q.bind(limit).fetch_all(&self.pool).await?;
        Ok(rows)
    }

    async fn append_to_blocks(
        &self,
        user_id: &str,
        team_id: &str,
        task_id: &str,
        blocked_task_id: &str,
    ) -> Result<(), DbError> {
        // Read current blocks, append, and write back within a transaction.
        let mut tx = self.pool.begin().await?;

        let row = sqlx::query_as::<_, TeamTaskRow>(
            "SELECT * FROM team_tasks \
             WHERE team_id = ? AND id = ? \
               AND EXISTS (SELECT 1 FROM teams t WHERE t.id = team_tasks.team_id AND t.user_id = ?)",
        )
        .bind(team_id)
        .bind(task_id)
        .bind(user_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| DbError::NotFound(format!("task {task_id}")))?;

        let mut blocks: Vec<String> = serde_json::from_str(&row.blocks).unwrap_or_default();
        if !blocks.contains(&blocked_task_id.to_string()) {
            blocks.push(blocked_task_id.to_string());
        }
        let new_blocks = serde_json::to_string(&blocks).unwrap_or_else(|_| "[]".to_string());

        sqlx::query(
            "UPDATE team_tasks SET blocks = ?, updated_at = ? \
             WHERE team_id = ? AND id = ? \
               AND EXISTS (SELECT 1 FROM teams t WHERE t.id = team_tasks.team_id AND t.user_id = ?)",
        )
        .bind(&new_blocks)
        .bind(now_ms())
        .bind(team_id)
        .bind(task_id)
        .bind(user_id)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(())
    }

    async fn remove_from_blocked_by(
        &self,
        user_id: &str,
        team_id: &str,
        task_id: &str,
        unblocked_task_id: &str,
    ) -> Result<(), DbError> {
        // Read current blocked_by, remove, and write back within a transaction.
        let mut tx = self.pool.begin().await?;

        let row = sqlx::query_as::<_, TeamTaskRow>(
            "SELECT * FROM team_tasks \
             WHERE team_id = ? AND id = ? \
               AND EXISTS (SELECT 1 FROM teams t WHERE t.id = team_tasks.team_id AND t.user_id = ?)",
        )
        .bind(team_id)
        .bind(task_id)
        .bind(user_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| DbError::NotFound(format!("task {task_id}")))?;

        let mut blocked_by: Vec<String> = serde_json::from_str(&row.blocked_by).unwrap_or_default();
        blocked_by.retain(|id| id != unblocked_task_id);
        let new_blocked_by = serde_json::to_string(&blocked_by).unwrap_or_else(|_| "[]".to_string());

        sqlx::query(
            "UPDATE team_tasks SET blocked_by = ?, updated_at = ? \
             WHERE team_id = ? AND id = ? \
               AND EXISTS (SELECT 1 FROM teams t WHERE t.id = team_tasks.team_id AND t.user_id = ?)",
        )
        .bind(&new_blocked_by)
        .bind(now_ms())
        .bind(team_id)
        .bind(task_id)
        .bind(user_id)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(())
    }

    async fn delete_tasks_by_team(&self, user_id: &str, team_id: &str) -> Result<(), DbError> {
        sqlx::query(
            "DELETE FROM team_tasks \
             WHERE team_id = ? \
               AND EXISTS (SELECT 1 FROM teams t WHERE t.id = team_tasks.team_id AND t.user_id = ?)",
        )
        .bind(team_id)
        .bind(user_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn claim_pending_task(
        &self,
        user_id: &str,
        team_id: &str,
        task_id: &str,
        owner: &str,
    ) -> Result<bool, DbError> {
        let result = sqlx::query(
            "UPDATE team_tasks SET status = 'in_progress', owner = ?, updated_at = ? \
             WHERE team_id = ? AND id = ? AND status = 'pending' \
               AND (owner IS NULL OR owner = '') \
               AND EXISTS (SELECT 1 FROM teams t WHERE t.id = team_tasks.team_id AND t.user_id = ?)",
        )
        .bind(owner)
        .bind(now_ms())
        .bind(team_id)
        .bind(task_id)
        .bind(user_id)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    async fn claim_with_receipt(&self, user: &str, task: &str, receipt: &MailboxMessageRow) -> Result<bool, DbError> {
        let mut tx = self.pool.begin().await?;
        let claimed = sqlx::query(
            "UPDATE team_tasks SET status='in_progress', owner=?, dispatch_attempt=?, updated_at=?
            WHERE team_id=? AND id=? AND status='pending' AND COALESCE(owner,'')=''
            AND EXISTS (SELECT 1 FROM teams WHERE id=team_tasks.team_id AND user_id=?)",
        )
        .bind(&receipt.to_agent_id)
        .bind(&receipt.id)
        .bind(receipt.created_at)
        .bind(&receipt.team_id)
        .bind(task)
        .bind(user)
        .execute(&mut *tx)
        .await?;
        if claimed.rows_affected() == 0 {
            return Ok(false);
        }
        sqlx::query(
            "INSERT INTO mailbox(id,team_id,to_agent_id,from_agent_id,type,content,summary,read,created_at)
            VALUES(?,?,?,'system','message',?,?,0,?)",
        )
        .bind(&receipt.id)
        .bind(&receipt.team_id)
        .bind(&receipt.to_agent_id)
        .bind(&receipt.content)
        .bind(&receipt.summary)
        .bind(receipt.created_at)
        .execute(&mut *tx)
        .await?;
        sqlx::query("INSERT INTO team_dispatch_attempts(id,team_id,task_id,slot_id,assigned_at) VALUES(?,?,?,?,?)")
            .bind(&receipt.id)
            .bind(&receipt.team_id)
            .bind(task)
            .bind(&receipt.to_agent_id)
            .bind(receipt.created_at)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn return_assignment(
        &self,
        user: &str,
        team: &str,
        slot: &str,
        task: &str,
        receipt: &str,
    ) -> Result<bool, DbError> {
        // The trigger retires the old mailbox receipt in the same transaction.
        let updated = sqlx::query(
            "UPDATE team_tasks SET owner=NULL,status='pending',updated_at=?
            WHERE team_id=? AND id=? AND owner=? AND status='in_progress' AND dispatch_attempt=?
            AND EXISTS (SELECT 1 FROM team_dispatch_attempts a WHERE a.id=team_tasks.dispatch_attempt AND a.started_at IS NULL)
            AND EXISTS (SELECT 1 FROM teams WHERE id=team_tasks.team_id AND user_id=?)",
        )
        .bind(now_ms())
        .bind(team)
        .bind(task)
        .bind(slot)
        .bind(receipt)
        .bind(user)
        .execute(&self.pool)
        .await?;
        Ok(updated.rows_affected() == 1)
    }

    async fn record_assignment_start(&self, user: &str, team: &str, receipt: &str, at: i64) -> Result<(), DbError> {
        sqlx::query(
            "UPDATE team_dispatch_attempts SET started_at=? WHERE id=? AND team_id=? AND started_at IS NULL
            AND finished_at IS NULL AND EXISTS(SELECT 1 FROM teams WHERE id=? AND user_id=?)",
        )
        .bind(at)
        .bind(receipt)
        .bind(team)
        .bind(team)
        .bind(user)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
    async fn stalled_receipts(
        &self,
        user: &str,
        team: &str,
        before: i64,
    ) -> Result<Vec<(String, String, String)>, DbError> {
        Ok(sqlx::query_as(
            "SELECT a.id,a.task_id,a.slot_id FROM team_dispatch_attempts a JOIN teams t ON t.id=a.team_id
            JOIN team_tasks k ON k.team_id=a.team_id AND k.id=a.task_id AND k.dispatch_attempt=a.id
            WHERE t.user_id=? AND t.id=? AND a.finished_at IS NULL AND a.assigned_at<=?
            AND MAX(k.updated_at, COALESCE(a.started_at,a.assigned_at))<=?
            ORDER BY a.assigned_at,a.id",
        )
        .bind(user)
        .bind(team)
        .bind(before)
        .bind(before)
        .fetch_all(&self.pool)
        .await?)
    }
    async fn record_capacity_window(
        &self,
        user: &str,
        team: &str,
        slot: &str,
        backend: &str,
        model: &str,
        until: i64,
    ) -> Result<(), DbError> {
        sqlx::query(
            "INSERT INTO team_capacity_windows(team_id,slot_id,backend,model,blocked_at,retry_at)
            SELECT id,?,?,?,?,? FROM teams WHERE id=? AND user_id=?
            ON CONFLICT(team_id,slot_id,blocked_at) DO UPDATE SET retry_at=MAX(retry_at,excluded.retry_at)",
        )
        .bind(slot)
        .bind(backend)
        .bind(model)
        .bind(now_ms())
        .bind(until)
        .bind(team)
        .bind(user)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
    async fn active_capacity_windows(
        &self,
        user: &str,
        team: &str,
    ) -> Result<Vec<(String, String, String, i64)>, DbError> {
        Ok(sqlx::query_as("SELECT w.slot_id,w.backend,w.model,MAX(w.retry_at) FROM team_capacity_windows w JOIN teams t ON t.id=w.team_id
            WHERE t.id=? AND t.user_id=? AND w.retry_at>? GROUP BY w.slot_id,w.backend,w.model")
            .bind(team).bind(user).bind(now_ms()).fetch_all(&self.pool).await?)
    }
    async fn assignment_metrics(&self, user: &str, team: &str) -> Result<(i64, i64, i64, i64), DbError> {
        Ok(sqlx::query_as("SELECT COUNT(a.id),COUNT(a.started_at),COALESCE(SUM(MAX(0,a.started_at-a.assigned_at)),0),
            (SELECT COUNT(*) FROM team_capacity_windows WHERE team_id=t.id)
            FROM teams t LEFT JOIN team_dispatch_attempts a ON a.team_id=t.id WHERE t.id=? AND t.user_id=? GROUP BY t.id")
            .bind(team).bind(user).fetch_optional(&self.pool).await?.unwrap_or_default())
    }

    async fn release_task_claim(
        &self,
        user_id: &str,
        team_id: &str,
        task_id: &str,
        owner: &str,
    ) -> Result<bool, DbError> {
        let result = sqlx::query(
            "UPDATE team_tasks SET status = 'pending', owner = NULL, updated_at = ? \
             WHERE team_id = ? AND id = ? AND status = 'in_progress' AND owner = ? \
               AND EXISTS (SELECT 1 FROM teams t WHERE t.id = team_tasks.team_id AND t.user_id = ?)",
        )
        .bind(now_ms())
        .bind(team_id)
        .bind(task_id)
        .bind(owner)
        .bind(user_id)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    // ── Turn Usage Metrics ───────────────────────────────────────────

    async fn insert_turn_usage(&self, user_id: &str, row: &TeamTurnUsageRow) -> Result<(), DbError> {
        sqlx::query(
            "INSERT INTO team_turn_usage \
             (id, team_id, slot_id, conversation_id, turn_id, task_id, work_source, backend, model, status, \
              input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, thought_tokens, \
              context_size, context_window, cost_usd, started_at, finished_at) \
             SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ? \
             WHERE EXISTS (SELECT 1 FROM teams t WHERE t.id = ? AND t.user_id = ?)",
        )
        .bind(&row.id)
        .bind(&row.team_id)
        .bind(&row.slot_id)
        .bind(&row.conversation_id)
        .bind(&row.turn_id)
        .bind(&row.task_id)
        .bind(&row.work_source)
        .bind(&row.backend)
        .bind(&row.model)
        .bind(&row.status)
        .bind(row.input_tokens)
        .bind(row.output_tokens)
        .bind(row.cache_read_tokens)
        .bind(row.cache_write_tokens)
        .bind(row.thought_tokens)
        .bind(row.context_size)
        .bind(row.context_window)
        .bind(row.cost_usd)
        .bind(row.started_at)
        .bind(row.finished_at)
        .bind(&row.team_id)
        .bind(user_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn list_turn_usage(
        &self,
        user_id: &str,
        team_id: &str,
        query_params: &TeamTurnUsageQuery,
    ) -> Result<Vec<TeamTurnUsageRow>, DbError> {
        let mut sql = String::from(
            "SELECT u.id, u.team_id, u.slot_id, u.conversation_id, u.turn_id, u.task_id, u.work_source, \
                    u.backend, u.model, u.status, u.input_tokens, u.output_tokens, u.cache_read_tokens, \
                    u.cache_write_tokens, u.thought_tokens, u.context_size, u.context_window, u.cost_usd, \
                    u.started_at, u.finished_at \
             FROM team_turn_usage u \
             INNER JOIN teams t ON t.id = u.team_id \
             WHERE u.team_id = ? AND t.user_id = ?",
        );
        if query_params.slot_id.is_some() {
            sql.push_str(" AND u.slot_id = ?");
        }
        if query_params.task_id.is_some() {
            sql.push_str(" AND u.task_id = ?");
        }
        if query_params.since_ms.is_some() {
            sql.push_str(" AND u.finished_at >= ?");
        }
        sql.push_str(" ORDER BY u.finished_at DESC, u.id DESC");
        if query_params.limit.is_some() {
            sql.push_str(" LIMIT ?");
        }

        let mut query = sqlx::query_as::<_, TeamTurnUsageRow>(&sql).bind(team_id).bind(user_id);
        if let Some(ref slot_id) = query_params.slot_id {
            query = query.bind(slot_id);
        }
        if let Some(ref task_id) = query_params.task_id {
            query = query.bind(task_id);
        }
        if let Some(since_ms) = query_params.since_ms {
            query = query.bind(since_ms);
        }
        if let Some(limit) = query_params.limit {
            query = query.bind(limit);
        }

        let rows = query.fetch_all(&self.pool).await?;
        Ok(rows)
    }

    async fn delete_turn_usage_by_team(&self, user_id: &str, team_id: &str) -> Result<(), DbError> {
        sqlx::query(
            "DELETE FROM team_turn_usage \
             WHERE team_id = ? \
               AND EXISTS (SELECT 1 FROM teams t WHERE t.id = team_turn_usage.team_id AND t.user_id = ?)",
        )
        .bind(team_id)
        .bind(user_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}
