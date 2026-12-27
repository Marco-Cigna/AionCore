-- A context snapshot cannot reconstruct a multi-request turn. Leave historical
-- rows untouched. NULL means there was no reconciled attempt total.
ALTER TABLE team_turn_usage ADD COLUMN attempt_tokens INTEGER;
