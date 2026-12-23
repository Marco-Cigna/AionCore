//! Aggregate over one explicit window, independently of the visible board and message pages.
use crate::{TeamError, session::worker_time, types::Team};
use aionui_db::{ITeamRepository, TeamTurnUsageQuery};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap};

fn stats(mut values: Vec<i64>) -> Value {
    values.retain(|&v| v >= 0);
    values.sort_unstable();
    let n = values.len();
    if n == 0 {
        return json!({"count":0});
    }
    let median = values[(n - 1) / 2] as f64 / 2.0 + values[n / 2] as f64 / 2.0;
    json!({"count":n,"mean":values.iter().map(|&x|x as f64).sum::<f64>()/n as f64,
        "median":median,"p95":values[(95*n).div_ceil(100)-1]})
}

#[derive(Default)]
struct Turns {
    durations: Vec<i64>,
    failed: usize,
    cancelled: usize,
}

// New fan-out records share an exact blocked_at. For older data only, merge
// matching provider, model and reset time within a bounded 5-second burst.
fn incidents(windows: &[(String, String, i64, i64)], enabled: i64) -> usize {
    let mut recent = HashMap::new();
    let mut exact = BTreeSet::new();
    let mut old = 0;
    for (backend, model, at, reset) in windows {
        if *at >= enabled {
            exact.insert((backend, model, at));
            continue;
        }
        let key = (backend, model, reset);
        if recent.get(&key).is_none_or(|first: &i64| at - first > 5000) {
            recent.insert(key, *at);
            old += 1;
        }
    }
    old + exact.len()
}

pub(crate) async fn report(
    repo: &dyn ITeamRepository,
    user: &str,
    team: &Team,
    hours: u32,
) -> Result<Value, TeamError> {
    if !matches!(hours, 1 | 6 | 24 | 168) {
        return Err(TeamError::InvalidRequest("Invalid performance window".into()));
    }
    let id = &team.id;
    repo.enable_performance(user, id).await?;
    let now = aionui_common::now_ms();
    let since = now - i64::from(hours) * 3_600_000;
    let data = repo.performance_rows(user, id, since, now).await?;
    let enabled = data.recording_since.unwrap_or(now);
    let tasks = repo.list_tasks(user, id).await?;
    let kinds = tasks
        .iter()
        .map(|t| (t.id.as_str(), t.kind.as_deref().unwrap_or("unknown")))
        .collect::<HashMap<_, _>>();
    let mut groups = BTreeMap::<(bool, String, String, &str), Turns>::new();
    let query = TeamTurnUsageQuery {
        slot_id: None,
        task_id: None,
        since_ms: Some(since),
        limit: None,
    };
    for row in repo.list_turn_usage(user, id, &query).await? {
        if row.started_at <= 0 || row.finished_at < row.started_at || row.finished_at > now {
            continue;
        }
        let lead = team.lead_agent_id.as_deref() == Some(row.slot_id.as_str());
        let kind = row
            .task_id
            .as_deref()
            .and_then(|id| kinds.get(id).copied())
            .unwrap_or("unknown");
        let group = groups
            .entry((lead, row.backend, row.model.unwrap_or_default(), kind))
            .or_default();
        group.durations.push(row.finished_at - row.started_at);
        group.failed += usize::from(row.status == "failed");
        group.cancelled += usize::from(row.status == "cancelled");
    }
    let harnesses = groups
        .into_iter()
        .map(|((lead, backend, model, kind), g)| {
            json!({
                "lead":lead,"backend":backend,"model":model,"kind":kind,"failed":g.failed,"cancelled":g.cancelled,
                "time":stats(g.durations)
            })
        })
        .collect::<Vec<_>>();

    let done = data
        .completed
        .iter()
        .filter(|(_, start, end, _)| *start > 0 && start <= end)
        .map(|(id, start, end, _)| (id.clone(), (*start, *end)))
        .collect::<BTreeMap<_, _>>();
    let intervals = repo.worker_intervals(user, id, since).await?;
    let (workers, measured) = worker_time::window(intervals, since, now, &done);
    let elapsed = stats(done.values().map(|(start, end)| end - start).collect());
    let mut phases = BTreeMap::<String, i64>::new();
    let mut active = Vec::new();
    let mut total = 0;
    for (id, (start, end)) in &done {
        let overlap = end - start.max(&since);
        total += overlap;
        if let Some(times) = measured.get(id) {
            for (key, ms) in times {
                *phases.entry(key.clone()).or_default() += ms;
            }
            active.push(times.get("work").copied().unwrap_or(0) + times.get("checks").copied().unwrap_or(0));
        }
    }
    let unobserved = total - phases.values().sum::<i64>();
    let mut waits = BTreeMap::<String, (BTreeSet<String>, Vec<i64>)>::new();
    for (resource, slot, start, end) in data.waits {
        let ms = end.min(now) - start.max(since);
        if ms <= 0 {
            continue;
        }
        let entry = waits.entry(resource).or_default();
        entry.0.insert(slot);
        entry.1.push(ms);
    }
    let resources = waits
        .into_iter()
        .map(|(name, (slots, durations))| {
            json!({
                "name":name,"slots":slots,"total":durations.iter().sum::<i64>(),"time":stats(durations)
            })
        })
        .collect::<Vec<_>>();
    let scheduling = stats(
        data.assignments
            .iter()
            .filter_map(|(at, start)| start.filter(|s| *s <= now).map(|s| s - at))
            .collect(),
    );
    let pickup = stats(data.lead.iter().map(|(at, start, _)| start - at).collect());
    let response = stats(
        data.lead
            .iter()
            .filter_map(|(at, _, reply)| reply.filter(|r| *r <= now).map(|r| r - at))
            .collect(),
    );
    Ok(json!({
        "hours":hours,"as_of":now,"recording_since":enabled,
        "completed":data.completed.len(),"estimated":data.completed.iter().filter(|x|x.3).count(),
        "cycle":elapsed,"active":stats(active),"phases":phases,"unobserved":unobserved,
        "worker_time":workers,"harnesses":harnesses,"resources":resources,
        "assignments":data.assignments.len(),"dispatch":scheduling,"pickup":pickup,"response":response,
        "incidents":incidents(&data.limits,enabled),"capacity_windows":data.limits.len(),
        "legacy_limits":data.limits.iter().any(|x|x.2<enabled),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn quantiles_and_shared_limits() {
        assert_eq!(stats(vec![])["count"], 0);
        assert_eq!(stats(vec![5, 1, 3, 2])["median"], 2.5);
        assert_eq!(stats((1..=100).collect())["p95"], 95);
        let rows = [10, 14, 200, 200, 201].map(|t| ("a".into(), "model".into(), t, 5000));
        assert_eq!(incidents(&rows, 100), 3);
    }
}
