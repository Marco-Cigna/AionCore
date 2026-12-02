-- Task contracts, kinds, classes, review gate, exclusive resource locks,
-- and result file pointers for team orchestration (M2/M3).

ALTER TABLE team_tasks ADD COLUMN kind TEXT;
ALTER TABLE team_tasks ADD COLUMN task_class TEXT;
ALTER TABLE team_tasks ADD COLUMN requires_review INTEGER NOT NULL DEFAULT 0;
ALTER TABLE team_tasks ADD COLUMN exclusive_resource TEXT;
ALTER TABLE team_tasks ADD COLUMN contract TEXT;
ALTER TABLE team_tasks ADD COLUMN result_path TEXT;
