-- Additive telemetry. No changes to existing task or mailbox columns.
CREATE TABLE IF NOT EXISTS team_metrics_since(
    team_id TEXT PRIMARY KEY REFERENCES teams(id) ON DELETE CASCADE, at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS team_completed_at(
    team_id TEXT NOT NULL REFERENCES teams(id) ON DELETE CASCADE, task_id TEXT NOT NULL,
    at INTEGER NOT NULL, estimated INTEGER NOT NULL, PRIMARY KEY(team_id,task_id)) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS team_measure_finish AFTER UPDATE OF status ON team_tasks
WHEN OLD.status != NEW.status AND NEW.status='completed'
BEGIN
    INSERT INTO team_completed_at VALUES(NEW.team_id,NEW.id,NEW.updated_at,0)
    ON CONFLICT(team_id,task_id) DO UPDATE SET at=excluded.at,estimated=0;
END;
CREATE TRIGGER IF NOT EXISTS team_measure_reopen AFTER UPDATE OF status ON team_tasks
WHEN OLD.status='completed' AND NEW.status!='completed'
BEGIN
    DELETE FROM team_completed_at WHERE team_id=NEW.team_id AND task_id=NEW.id;
END;
CREATE TRIGGER IF NOT EXISTS team_measure_insert AFTER INSERT ON team_tasks
WHEN NEW.status='completed'
BEGIN
    INSERT OR REPLACE INTO team_completed_at VALUES(NEW.team_id,NEW.id,NEW.updated_at,0);
END;
CREATE TABLE IF NOT EXISTS team_lead_batches(
    team_id TEXT NOT NULL REFERENCES teams(id) ON DELETE CASCADE, message_id TEXT NOT NULL,
    turn_id TEXT NOT NULL, started INTEGER NOT NULL, PRIMARY KEY(team_id,message_id)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS team_lead_start ON team_lead_batches(team_id,started);
CREATE TABLE IF NOT EXISTS team_lock_waits(
    team_id TEXT NOT NULL REFERENCES teams(id) ON DELETE CASCADE, slot TEXT NOT NULL, resource TEXT NOT NULL,
    started INTEGER NOT NULL, ended INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS team_wait_end ON team_lock_waits(team_id,ended);
CREATE INDEX IF NOT EXISTS team_reply_lookup ON mailbox(team_id,from_agent_id,to_agent_id,created_at);
