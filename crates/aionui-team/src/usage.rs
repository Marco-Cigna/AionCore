use std::collections::{BTreeMap, HashMap};

use aionui_api_types::{
    TeamMemberUsageSummary, TeamTaskUsageSummary, TeamTurnUsageRecord, TeamUsageAggregate, TeamUsageSummaryResponse,
};
use aionui_db::models::TeamTurnUsageRow;

use crate::types::TeamAgent;

/// Validate the provider's attempt scope before adding a row to team, task or
/// member totals. Historical Codex snapshots and Antigravity intervals cannot
/// establish a complete attempt. Context and costs remain independently useful.
pub(crate) fn attempt_tokens(row: &TeamTurnUsageRow) -> Option<u64> {
    let input = u64::try_from(row.input_tokens?).ok()?;
    let output = u64::try_from(row.output_tokens?).ok()?;
    let billed = input.checked_add(output)?;
    match row.backend.as_str() {
        "codex" => {
            // See codex_conn.rs::live_token_usage_maps_last_as_occupancy_and_drops_the_window.
            // Cache reads are already in input. Do not infer work from an old final snapshot.
            let total = u64::try_from(row.attempt_tokens?).ok()?;
            let reads = u64::try_from(row.cache_read_tokens.unwrap_or_default()).ok()?;
            (total == billed && reads <= input).then_some(total)
        }
        "antigravity" => {
            // Only receipts reconciled by backend/antigravity/receipts.rs.
            // The provider's explicit total must balance input + output.
            let total = u64::try_from(row.attempt_tokens?).ok()?;
            (total > 0 && total == billed).then_some(total)
        }
        "claude" => {
            // adapter/claude.rs emits the result aggregate with disjoint cache
            // buckets. Before the new column, zero cache buckets were omitted.
            let total = billed
                .checked_add(u64::try_from(row.cache_read_tokens.unwrap_or_default()).ok()?)?
                .checked_add(u64::try_from(row.cache_write_tokens.unwrap_or_default()).ok()?)?;
            row.attempt_tokens
                .is_none_or(|v| u64::try_from(v) == Ok(total))
                .then_some(total)
        }
        _ => None,
    }
}

/// Convert a DB row into its API record representation.
pub fn row_to_record(row: &TeamTurnUsageRow) -> TeamTurnUsageRecord {
    TeamTurnUsageRecord {
        id: row.id.clone(),
        team_id: row.team_id.clone(),
        slot_id: row.slot_id.clone(),
        conversation_id: row.conversation_id.clone(),
        turn_id: row.turn_id.clone(),
        task_id: row.task_id.clone(),
        work_source: row.work_source.clone(),
        backend: row.backend.clone(),
        model: row.model.clone(),
        status: row.status.clone(),
        attempt_tokens: attempt_tokens(row),
        input_tokens: row.input_tokens.and_then(|v| u64::try_from(v).ok()),
        output_tokens: row.output_tokens.and_then(|v| u64::try_from(v).ok()),
        cache_read_tokens: row.cache_read_tokens.and_then(|v| u64::try_from(v).ok()),
        cache_write_tokens: row.cache_write_tokens.and_then(|v| u64::try_from(v).ok()),
        thought_tokens: row.thought_tokens.and_then(|v| u64::try_from(v).ok()),
        context_size: row.context_size.and_then(|v| u64::try_from(v).ok()),
        context_window: row.context_window.and_then(|v| u64::try_from(v).ok()),
        cost_usd: row.cost_usd,
        started_at: row.started_at,
        finished_at: row.finished_at,
    }
}

#[derive(Default)]
struct AggregateAcc {
    turns: u64,
    known_tokens: u64,
    unknown_usage_turns: u64,
    input_tokens: u64,
    output_tokens: u64,
    cache_read_tokens: u64,
    cache_write_tokens: u64,
    thought_tokens: u64,
    context_sum: u128,
    context_count: u64,
    max_context_size: Option<u64>,
    cost_usd_sum: f64,
    cost_known: bool,
    wakes_by_source: BTreeMap<String, u64>,
}

impl AggregateAcc {
    fn record(&mut self, rec: &TeamTurnUsageRecord) {
        self.turns = self.turns.saturating_add(1);
        *self.wakes_by_source.entry(rec.work_source.clone()).or_insert(0) += 1;

        if let Some(total) = rec.attempt_tokens {
            self.known_tokens = self.known_tokens.saturating_add(total);
            self.input_tokens = self.input_tokens.saturating_add(rec.input_tokens.unwrap_or_default());
            self.output_tokens = self.output_tokens.saturating_add(rec.output_tokens.unwrap_or_default());
            self.cache_read_tokens = self
                .cache_read_tokens
                .saturating_add(rec.cache_read_tokens.unwrap_or_default());
            self.cache_write_tokens = self
                .cache_write_tokens
                .saturating_add(rec.cache_write_tokens.unwrap_or_default());
            self.thought_tokens = self
                .thought_tokens
                .saturating_add(rec.thought_tokens.unwrap_or_default());
        } else {
            self.unknown_usage_turns = self.unknown_usage_turns.saturating_add(1);
        }
        if let Some(ctx) = rec.context_size {
            self.context_sum = self.context_sum.saturating_add(u128::from(ctx));
            self.context_count = self.context_count.saturating_add(1);
            self.max_context_size = Some(self.max_context_size.map_or(ctx, |prev| prev.max(ctx)));
        }
        if let Some(cost) = rec.cost_usd {
            self.cost_usd_sum += cost;
            self.cost_known = true;
        }
    }

    fn finish(self) -> TeamUsageAggregate {
        let avg_context_size = if self.context_count > 0 {
            Some((self.context_sum / u128::from(self.context_count)) as u64)
        } else {
            None
        };
        TeamUsageAggregate {
            turns: self.turns,
            known_tokens: self.known_tokens,
            unknown_usage_turns: self.unknown_usage_turns,
            input_tokens: self.input_tokens,
            output_tokens: self.output_tokens,
            cache_read_tokens: self.cache_read_tokens,
            cache_write_tokens: self.cache_write_tokens,
            thought_tokens: self.thought_tokens,
            avg_context_size,
            max_context_size: self.max_context_size,
            cost_usd: self.cost_known.then_some(self.cost_usd_sum),
            wakes_by_source: self.wakes_by_source,
        }
    }
}

/// Aggregate raw turn rows (ordered newest-first) into a full team usage summary.
pub fn summarize_team_usage(
    team_id: &str,
    agents: &[TeamAgent],
    rows: &[TeamTurnUsageRow],
    recent_limit: usize,
) -> TeamUsageSummaryResponse {
    let records: Vec<TeamTurnUsageRecord> = rows.iter().map(row_to_record).collect();
    let agent_by_slot: HashMap<&str, &TeamAgent> = agents.iter().map(|a| (a.slot_id.as_str(), a)).collect();

    let mut totals = AggregateAcc::default();
    let mut member_accs: BTreeMap<String, (AggregateAcc, Option<u64>, Option<u64>, String)> = BTreeMap::new();
    let mut task_accs: BTreeMap<String, AggregateAcc> = BTreeMap::new();

    let mut latest_by_task = BTreeMap::new();
    for rec in &records {
        totals.record(rec);
        let entry = member_accs
            .entry(rec.slot_id.clone())
            .or_insert_with(|| (AggregateAcc::default(), None, None, rec.backend.clone()));
        entry.0.record(rec);
        // `records` is newest-first, so the first non-None context value seen is the latest.
        if entry.1.is_none() && rec.context_size.is_some() {
            entry.1 = rec.context_size;
        }
        if entry.2.is_none() && rec.context_window.is_some() {
            entry.2 = rec.context_window;
        }
        if let Some(ref task_id) = rec.task_id {
            task_accs.entry(task_id.clone()).or_default().record(rec);
            latest_by_task
                .entry(task_id.clone())
                .or_insert_with(BTreeMap::new)
                .entry(rec.slot_id.clone())
                .or_insert_with(|| rec.clone());
        }
    }

    let mut by_member = Vec::with_capacity(member_accs.len().max(agents.len()));
    let mut seen_slots = std::collections::HashSet::new();
    for agent in agents {
        seen_slots.insert(agent.slot_id.clone());
        let (acc, latest_ctx, ctx_window) = member_accs
            .remove(&agent.slot_id)
            .map(|(acc, ctx, win, _)| (acc, ctx, win))
            .unwrap_or_default();
        by_member.push(TeamMemberUsageSummary {
            slot_id: agent.slot_id.clone(),
            name: agent.name.clone(),
            role: agent.role.to_string(),
            backend: agent.backend.clone(),
            latest_context_size: latest_ctx,
            context_window: ctx_window,
            totals: acc.finish(),
        });
    }
    for (slot_id, (acc, latest_ctx, ctx_window, backend)) in member_accs {
        if seen_slots.contains(&slot_id) {
            continue;
        }
        let name = agent_by_slot
            .get(slot_id.as_str())
            .map(|a| a.name.clone())
            .unwrap_or_else(|| slot_id.clone());
        by_member.push(TeamMemberUsageSummary {
            slot_id,
            name,
            role: "removed".to_owned(),
            backend,
            latest_context_size: latest_ctx,
            context_window: ctx_window,
            totals: acc.finish(),
        });
    }

    let by_task = task_accs
        .into_iter()
        .map(|(task_id, acc)| TeamTaskUsageSummary {
            latest_turn_by_slot: latest_by_task
                .remove(&task_id)
                .unwrap_or_default()
                .into_values()
                .collect(),
            task_id,
            totals: acc.finish(),
        })
        .collect();

    TeamUsageSummaryResponse {
        worker_time: None,
        live_workers: Default::default(),
        scheduling: None,
        team_id: team_id.to_owned(),
        totals: totals.finish(),
        by_member,
        by_task,
        recent_turns: records.into_iter().take(recent_limit).collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::TeammateRole;

    fn agent(slot_id: &str, name: &str, role: TeammateRole) -> TeamAgent {
        TeamAgent {
            slot_id: slot_id.into(),
            name: name.into(),
            role,
            conversation_id: format!("conv-{slot_id}"),
            backend: "claude".into(),
            model: "sonnet".into(),
            assistant_id: None,
            status: None,
            conversation_type: None,
            cli_path: None,
        }
    }

    #[test]
    fn summarizes_known_and_unknown_turns_by_member_and_task() {
        let agents = vec![
            agent("lead", "Lead", TeammateRole::Lead),
            agent("dev", "Dev", TeammateRole::Teammate),
        ];
        let rows = vec![
            TeamTurnUsageRow {
                id: "u2".into(),
                team_id: "t1".into(),
                slot_id: "dev".into(),
                conversation_id: "conv-dev".into(),
                turn_id: "turn-2".into(),
                task_id: Some("task-1".into()),
                work_source: "mcp_send_message".into(),
                backend: "claude".into(),
                model: Some("sonnet".into()),
                status: "completed".into(),
                input_tokens: None,
                output_tokens: None,
                cache_read_tokens: None,
                cache_write_tokens: None,
                attempt_tokens: None,
                thought_tokens: None,
                context_size: None,
                context_window: None,
                cost_usd: None,
                started_at: 2000,
                finished_at: 2500,
            },
            TeamTurnUsageRow {
                id: "u1".into(),
                team_id: "t1".into(),
                slot_id: "lead".into(),
                conversation_id: "conv-lead".into(),
                turn_id: "turn-1".into(),
                task_id: Some("task-1".into()),
                work_source: "user_message".into(),
                backend: "claude".into(),
                model: Some("opus".into()),
                status: "completed".into(),
                input_tokens: Some(1000),
                output_tokens: Some(250),
                cache_read_tokens: Some(8000),
                cache_write_tokens: Some(500),
                attempt_tokens: None,
                thought_tokens: Some(50),
                context_size: Some(9800),
                context_window: Some(200_000),
                cost_usd: Some(0.02),
                started_at: 1000,
                finished_at: 1500,
            },
        ];

        let summary = summarize_team_usage("t1", &agents, &rows, 50);
        assert_eq!(summary.totals.turns, 2);
        assert_eq!(
            summary.totals.known_tokens, 9750,
            "include both Claude cache buckets once"
        );
        assert_eq!(summary.totals.unknown_usage_turns, 1);
        assert_eq!(summary.totals.input_tokens, 1000);
        assert_eq!(summary.totals.cache_read_tokens, 8000);
        assert_eq!(summary.totals.avg_context_size, Some(9800));
        assert_eq!(summary.totals.wakes_by_source.get("user_message"), Some(&1));
        assert_eq!(summary.totals.wakes_by_source.get("mcp_send_message"), Some(&1));
        assert_eq!(summary.by_member.len(), 2);
        assert_eq!(summary.by_member[0].latest_context_size, Some(9800));
        assert_eq!(summary.by_member[1].totals.unknown_usage_turns, 1);
        assert_eq!(summary.by_task.len(), 1);
        assert_eq!(summary.by_task[0].task_id, "task-1");
        assert_eq!(summary.by_task[0].totals.turns, 2);

        let mut codex = rows[1].clone();
        codex.id = "u3".into();
        codex.backend = "codex".into();
        codex.cache_read_tokens = Some(900);
        codex.context_size = Some(610);
        codex.attempt_tokens = Some(1250);
        let mut legacy = codex.clone();
        legacy.id = "u4".into();
        legacy.attempt_tokens = None;
        let mut agy = legacy.clone();
        agy.id = "u5".into();
        agy.backend = "antigravity".into();
        assert_eq!(attempt_tokens(&agy), None, "historical snapshot");
        let mut verified = agy.clone();
        verified.attempt_tokens = Some(1250);
        assert_eq!(attempt_tokens(&verified), Some(1250));
        verified.attempt_tokens = Some(2150);
        assert_eq!(
            attempt_tokens(&verified),
            None,
            "cache does not balance the provider total"
        );
        let mut mixed = rows.clone();
        mixed.splice(0..0, [codex.clone(), legacy, agy]);
        let summary = summarize_team_usage("t1", &agents, &mixed, 1);
        assert_eq!(summary.totals.known_tokens, 11000);
        assert_eq!(summary.totals.unknown_usage_turns, 3);
        assert_eq!(summary.totals.input_tokens, 2000);
        assert_eq!(summary.totals.cache_read_tokens, 8900);
        assert_eq!(summary.by_member[0].totals.known_tokens, 11000);
        assert_eq!(summary.by_member[0].latest_context_size, Some(610));
        assert_eq!(summary.by_task[0].totals.known_tokens, 11000);
        assert_eq!(summary.recent_turns[0].attempt_tokens, Some(1250));
        codex.attempt_tokens = Some(2150);
        assert_eq!(attempt_tokens(&codex), None, "double-counted cache");
        codex.attempt_tokens = Some(1250);
        codex.cache_read_tokens = Some(-1);
        assert_eq!(attempt_tokens(&codex), None, "corrupt counter");
    }
}
