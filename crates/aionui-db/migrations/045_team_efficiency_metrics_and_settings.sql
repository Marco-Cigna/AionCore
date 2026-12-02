-- Team efficiency settings and per-turn usage tracking (M1: Phases 0.3 & 1.x).
--
-- `teams.efficiency_settings` stores optional JSON overrides for team efficiency
-- policies (`idle_notify`, `team_settled_wake`, `background_batch_window_ms`,
-- `wake_diff_enabled`, `delivery_retry_backoff_ms`). NULL means runtime defaults.
--
-- `team_turn_usage` records one row per completed/failed/cancelled team member
-- turn with work source, active task ID (if any), and token/context metrics.
-- Token columns stay NULL when the underlying backend does not report them.

ALTER TABLE teams ADD COLUMN efficiency_settings TEXT;

CREATE TABLE IF NOT EXISTS team_turn_usage (
    id                 TEXT    PRIMARY KEY,
    team_id            TEXT    NOT NULL,
    slot_id            TEXT    NOT NULL,
    conversation_id    TEXT    NOT NULL,
    turn_id            TEXT    NOT NULL,
    task_id            TEXT,
    work_source        TEXT    NOT NULL,
    backend            TEXT    NOT NULL,
    model              TEXT,
    status             TEXT    NOT NULL,
    input_tokens       INTEGER,
    output_tokens      INTEGER,
    cache_read_tokens  INTEGER,
    cache_write_tokens INTEGER,
    thought_tokens     INTEGER,
    context_size       INTEGER,
    context_window     INTEGER,
    cost_usd           REAL,
    started_at         INTEGER NOT NULL,
    finished_at        INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_team_turn_usage_team_finished
    ON team_turn_usage(team_id, finished_at DESC);

CREATE INDEX IF NOT EXISTS idx_team_turn_usage_team_slot
    ON team_turn_usage(team_id, slot_id, finished_at DESC);

CREATE INDEX IF NOT EXISTS idx_team_turn_usage_team_task
    ON team_turn_usage(team_id, task_id);
