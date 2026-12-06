-- Mailbox receipt for the current scheduler-owned assignment.
ALTER TABLE team_tasks ADD COLUMN dispatch_attempt TEXT;
CREATE TABLE team_dispatch_attempts (
    id TEXT PRIMARY KEY,
    team_id TEXT NOT NULL REFERENCES teams(id) ON DELETE CASCADE,
    task_id TEXT NOT NULL,
    slot_id TEXT NOT NULL,
    assigned_at INTEGER NOT NULL,
    started_at INTEGER,
    finished_at INTEGER,
    outcome TEXT
);
CREATE INDEX team_dispatch_open ON team_dispatch_attempts(team_id, finished_at, started_at, assigned_at);
CREATE TABLE team_capacity_windows (
    team_id TEXT NOT NULL REFERENCES teams(id) ON DELETE CASCADE,
    slot_id TEXT NOT NULL,
    backend TEXT NOT NULL,
    model TEXT NOT NULL,
    blocked_at INTEGER NOT NULL,
    retry_at INTEGER NOT NULL,
    PRIMARY KEY (team_id, slot_id, blocked_at)
);
CREATE INDEX team_capacity_active ON team_capacity_windows(team_id, retry_at);

CREATE TRIGGER team_clear_dispatch_attempt AFTER UPDATE OF owner, status ON team_tasks
WHEN OLD.dispatch_attempt IS NOT NULL AND NEW.dispatch_attempt = OLD.dispatch_attempt
 AND (NEW.owner IS NOT OLD.owner OR NEW.status != OLD.status)
BEGIN
    UPDATE team_dispatch_attempts SET finished_at=NEW.updated_at,
        outcome=CASE WHEN NEW.status='completed' THEN 'completed' ELSE 'released' END
        WHERE id=OLD.dispatch_attempt AND finished_at IS NULL;
    UPDATE team_tasks SET dispatch_attempt = NULL WHERE id = NEW.id AND team_id = NEW.team_id;
    UPDATE mailbox SET read = 1 WHERE id = OLD.dispatch_attempt AND team_id = NEW.team_id;
END;
