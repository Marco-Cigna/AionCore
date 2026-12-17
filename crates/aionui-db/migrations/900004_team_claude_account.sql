-- Local claude-swap slot number only. Unknown/legacy windows keep their deadline.
ALTER TABLE team_capacity_windows ADD COLUMN claude_account INTEGER;
