use std::collections::{HashMap, HashSet};

use aionui_api_types::{TeamEfficiencySettings, TeamRoleTemplate, TeamTaskClass, TeamTaskKind};

use crate::types::{TaskStatus, TeamAgent, TeamTask, TeammateRole, TeammateStatus};

/// Planned dispatch assignment computed by the runtime DAG dispatcher (Phases 3.0–3.5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchAssignment {
    pub task_id: String,
    pub target_slot_id: String,
    /// Template model candidates for the target worker, best first. The
    /// runtime applies the first one the worker's backend actually offers.
    pub routed_models: Vec<RoutedModel>,
    pub routed_effort: Option<String>,
}

/// One template model candidate for a worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutedModel {
    pub model: String,
    /// True when the template entry is scoped to the worker's backend
    /// (`<backend>:<class>`). Generic class entries carry no provider, so they
    /// must only be applied when the backend is known to offer that model.
    pub provider_scoped: bool,
}

/// Picks the model to apply from `candidates`, given the models the worker's
/// backend offers (`None` when that list is unknown).
///
/// A Claude model name in a generic class entry must never be pushed onto a
/// Codex worker, so generic entries need confirmation from the offered list.
/// Provider-scoped entries are trusted when the list is unknown.
pub fn choose_routed_model<'a>(candidates: &'a [RoutedModel], offered: Option<&[String]>) -> Option<&'a str> {
    candidates
        .iter()
        .find(|candidate| match offered {
            Some(models) if !models.is_empty() => models.iter().any(|m| m == &candidate.model),
            _ => candidate.provider_scoped,
        })
        .map(|candidate| candidate.model.as_str())
}

/// Picks the effort value to apply, given the worker's thought-level choices.
/// Returns `None` when the backend does not offer that exact value.
pub fn choose_routed_effort<'a>(effort: Option<&str>, offered: &'a [String]) -> Option<&'a str> {
    let effort = effort?;
    offered
        .iter()
        .find(|value| value.eq_ignore_ascii_case(effort))
        .map(String::as_str)
}

/// Normalizes a workspace-relative path/glob into a canonical prefix for overlap checks.
fn normalize_owned_path(raw: &str) -> String {
    let mut p = raw.trim().replace('\\', "/");
    while let Some(stripped) = p.strip_prefix("./") {
        p = stripped.to_owned();
    }
    // Strip trailing glob wildcards (`/**`, `/*`, `*`) so directory prefixes compare cleanly.
    for suffix in ["/**", "/*", "*"] {
        if let Some(stripped) = p.strip_suffix(suffix) {
            p = stripped.to_owned();
        }
    }
    p.trim_end_matches('/').to_ascii_lowercase()
}

/// Returns true if two `owned_paths` lists overlap (Phase 3.5: no overlapping edits).
///
/// Empty `owned_paths` never conflicts (unscoped tasks fall back to manual coordination).
pub fn owned_paths_overlap(left: &[String], right: &[String]) -> bool {
    if left.is_empty() || right.is_empty() {
        return false;
    }
    for a in left {
        let na = normalize_owned_path(a);
        if na.is_empty() {
            continue;
        }
        for b in right {
            let nb = normalize_owned_path(b);
            if nb.is_empty() {
                continue;
            }
            if na == nb || na.starts_with(&format!("{nb}/")) || nb.starts_with(&format!("{na}/")) {
                return true;
            }
        }
    }
    false
}

/// Finds the role template matching `kind`, if configured on the team (Phase 3.0).
pub fn resolve_template_for_kind(
    settings: &TeamEfficiencySettings,
    kind: Option<TeamTaskKind>,
) -> Option<&TeamRoleTemplate> {
    let kind = kind?;
    settings.role_templates.iter().find(|t| t.kind == kind)
}

/// Resolves the model name for a `(template, backend, task_class)` triple (Phase 3.2).
///
/// Lookup order: `<backend>:<class>` → `<class>` → `standard`. Returns the
/// first non-empty entry without checking that the backend offers it; the
/// runtime should use [`model_candidates_for_task`] + [`choose_routed_model`].
pub fn resolve_model_for_task(
    template: &TeamRoleTemplate,
    backend: &str,
    task_class: Option<TeamTaskClass>,
) -> Option<String> {
    model_candidates_for_task(template, backend, task_class)
        .into_iter()
        .next()
        .map(|candidate| candidate.model)
}

/// All template model candidates for a worker, best first:
/// `<backend>:<class>` → `<backend>:standard` → `<class>` → `standard`.
pub fn model_candidates_for_task(
    template: &TeamRoleTemplate,
    backend: &str,
    task_class: Option<TeamTaskClass>,
) -> Vec<RoutedModel> {
    let class_key = task_class.unwrap_or_default().as_str();
    let backend = backend.trim().to_ascii_lowercase();
    let keys = [
        (format!("{backend}:{class_key}"), true),
        (format!("{backend}:standard"), true),
        (class_key.to_owned(), false),
        ("standard".to_owned(), false),
    ];
    let mut out: Vec<RoutedModel> = Vec::new();
    for (key, provider_scoped) in keys {
        let Some(model) = template.models_by_class.get(&key).map(|s| s.trim()) else {
            continue;
        };
        if model.is_empty() || out.iter().any(|c| c.model == model) {
            continue;
        }
        out.push(RoutedModel {
            model: model.to_owned(),
            provider_scoped,
        });
    }
    out
}

/// Worker backends a template prefers for a task, best first:
/// `agents_by_class[<class>]` → `agents_by_class["standard"]` → none.
pub fn preferred_agents_for_task(
    template: Option<&TeamRoleTemplate>,
    task_class: Option<TeamTaskClass>,
) -> Vec<String> {
    let Some(template) = template else {
        return Vec::new();
    };
    let class_key = task_class.unwrap_or_default().as_str();
    template
        .agents_by_class
        .get(class_key)
        .or_else(|| template.agents_by_class.get("standard"))
        .map(|list| {
            list.iter()
                .map(|backend| backend.trim().to_ascii_lowercase())
                .filter(|backend| !backend.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

/// Index of the free worker to use among those `eligible`: the first one whose
/// backend is earliest in `preferred`, else the first eligible one (slot order).
fn pick_worker(free: &[&TeamAgent], preferred: &[String], eligible: impl Fn(&TeamAgent) -> bool) -> Option<usize> {
    preferred
        .iter()
        .find_map(|backend| {
            free.iter()
                .position(|w| eligible(w) && w.backend.trim().eq_ignore_ascii_case(backend))
        })
        .or_else(|| free.iter().position(|w| eligible(w)))
}

/// Clamps reasoning effort from a template so workers never default to `max` (Phase 3.2).
pub fn resolve_effort_for_task(template: &TeamRoleTemplate) -> Option<String> {
    let raw = template.reasoning_effort.as_deref()?.trim().to_ascii_lowercase();
    match raw.as_str() {
        "low" | "medium" | "high" => Some(raw),
        "max" | "xhigh" => Some("high".to_owned()),
        _ => None,
    }
}

/// Filters MCP server names using a role template's allowlist (Phase 4.1).
///
/// Always retains `aionui-team`. When `mcp_allowlist` is empty, only `aionui-team`
/// is kept so lean workers do not load heavy browser/office MCP schemas.
pub fn filter_mcp_servers_for_template<'a>(template: &TeamRoleTemplate, server_names: &[&'a str]) -> Vec<&'a str> {
    let allow: HashSet<String> = template
        .mcp_allowlist
        .iter()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect();
    server_names
        .iter()
        .copied()
        .filter(|name| {
            let lower = name.to_ascii_lowercase();
            lower == "aionui-team" || allow.contains(&lower)
        })
        .collect()
}

/// Computes ready DAG tasks that can be dispatched right now (Phases 3.0–3.6).
///
/// Guarantees:
/// - Returns empty when `settings.paused` or `!settings.auto_dispatch`.
/// - Only dispatches `Pending` tasks whose `blocked_by` are all `Completed`.
/// - Respects `settings.max_workers` concurrent `InProgress` tasks.
/// - Refuses to start a task whose `exclusive_resource` is currently locked or
///   used by an `InProgress` task.
/// - Refuses to start two parallel tasks whose `contract.owned_paths` overlap.
/// - Routes `review` tasks away from the author slot when `metadata.author_slot_id` is set.
/// - Only considers *unowned* tasks. A task with an explicit `owner` is already
///   announced to that owner on create / reassign / unblock by the MCP task
///   tools, so dispatching it here as well would deliver the same task twice.
pub fn select_ready_dispatch_assignments(
    tasks: &[TeamTask],
    agents: &[TeamAgent],
    settings: &TeamEfficiencySettings,
    held_resources: &HashSet<String>,
) -> Vec<DispatchAssignment> {
    select_ready_dispatch_assignments_with_suspended_slots(tasks, agents, settings, held_resources, &HashSet::new())
}

pub(crate) fn select_ready_dispatch_assignments_with_suspended_slots(
    tasks: &[TeamTask],
    agents: &[TeamAgent],
    settings: &TeamEfficiencySettings,
    held_resources: &HashSet<String>,
    suspended_slots: &HashSet<String>,
) -> Vec<DispatchAssignment> {
    if settings.paused || !settings.auto_dispatch {
        return Vec::new();
    }

    let status_by_id: HashMap<&str, TaskStatus> = tasks.iter().map(|t| (t.id.as_str(), t.status)).collect();

    let active_in_progress: Vec<&TeamTask> = tasks.iter().filter(|t| t.status == TaskStatus::InProgress).collect();
    let max_workers = usize::try_from(settings.max_workers.max(1)).unwrap_or(2);
    // A suspended owner cannot execute a task but still holds its resource and path reservations.
    let occupied_slots = active_in_progress
        .iter()
        .filter(|task| {
            task.verification() != Some("verifying")
                && task.owner.as_ref().is_none_or(|owner| !suspended_slots.contains(owner))
        })
        .count();
    if occupied_slots >= max_workers {
        return Vec::new();
    }

    let mut busy_slots: HashSet<String> = active_in_progress.iter().filter_map(|t| t.owner.clone()).collect();
    busy_slots.extend(suspended_slots.iter().cloned());
    for agent in agents {
        if matches!(
            agent.status,
            Some(TeammateStatus::Working | TeammateStatus::Thinking | TeammateStatus::ToolUse)
        ) {
            busy_slots.insert(agent.slot_id.clone());
        }
    }

    let mut busy_resources: HashSet<String> = held_resources.iter().map(|r| r.to_ascii_lowercase()).collect();
    for task in &active_in_progress {
        if let Some(ref res) = task.exclusive_resource {
            let norm = res.trim().to_ascii_lowercase();
            if !norm.is_empty() {
                busy_resources.insert(norm);
            }
        }
    }

    let mut free_workers: Vec<&TeamAgent> = agents
        .iter()
        .filter(|a| a.role == TeammateRole::Teammate && !busy_slots.contains(&a.slot_id))
        .collect();
    // Rotate otherwise equivalent workers by most recent completion. Role
    // preferences, author exclusions and resource reservations still take precedence.
    let mut recent = HashMap::<&str, i64>::new();
    for task in tasks.iter().filter(|t| t.status == TaskStatus::Completed) {
        if let Some(owner) = task.owner.as_deref() {
            let last = recent.entry(owner).or_default();
            *last = (*last).max(task.updated_at);
        }
    }
    free_workers.sort_by_key(|a| (recent.get(a.slot_id.as_str()).copied().unwrap_or_default(), &a.slot_id));

    let mut assignments = Vec::new();
    let mut chosen_owned_paths: Vec<Vec<String>> = active_in_progress
        .iter()
        .filter_map(|t| t.contract.as_ref().map(|c| c.owned_paths.clone()))
        .collect();

    // Reverse topological traversal estimates the longest remaining path in
    // minutes (mechanical=0.5, standard=1, complex=2). Bound the boost so
    // ordinary work ages past new critical paths. Cycles remain ineligible.
    let mut remaining = HashMap::<&str, usize>::new();
    let mut cost = HashMap::<&str, i64>::new();
    let mut pending = Vec::new();
    for task in tasks.iter().filter(|task| task.status == TaskStatus::Pending) {
        if task.verification() == Some("escalated") {
            continue;
        }
        for dep in &task.blocked_by {
            *remaining.entry(dep).or_default() += 1;
        }
        if task.owner.as_deref().is_none_or(str::is_empty) {
            pending.push(task);
        }
    }
    let mut leaves = tasks
        .iter()
        .filter(|task| {
            task.status == TaskStatus::Pending
                && task.verification() != Some("escalated")
                && !remaining.contains_key(task.id.as_str())
        })
        .collect::<Vec<_>>();
    let by_id = tasks
        .iter()
        .map(|task| (task.id.as_str(), task))
        .collect::<HashMap<_, _>>();
    while let Some(leaf) = leaves.pop() {
        let weight = match leaf.task_class.unwrap_or_default() {
            TeamTaskClass::Mechanical => 30_000,
            TeamTaskClass::Standard => 60_000,
            TeamTaskClass::Complex => 120_000,
        };
        let downstream = cost.get(leaf.id.as_str()).copied().unwrap_or_default() + weight;
        for dep in &leaf.blocked_by {
            let path = cost.entry(dep).or_default();
            *path = (*path).max(downstream);
            if let Some(count) = remaining.get_mut(dep.as_str()) {
                *count -= 1;
                if *count == 0
                    && let Some(parent) = by_id.get(dep.as_str())
                    && parent.status == TaskStatus::Pending
                    && parent.verification() != Some("escalated")
                {
                    leaves.push(*parent);
                }
            }
        }
    }
    pending.sort_by_key(|task| {
        let boost = cost.get(task.id.as_str()).copied().unwrap_or_default()
            + if task.verification() == Some("repair") {
                60_000
            } else {
                0
            };
        task.created_at.saturating_sub(boost.min(300_000))
    });
    for task in pending {
        if occupied_slots + assignments.len() >= max_workers {
            break;
        }
        // Check all dependencies are Completed.
        let unblocked = task
            .blocked_by
            .iter()
            .all(|dep| status_by_id.get(dep.as_str()) == Some(&TaskStatus::Completed));
        if !unblocked {
            continue;
        }
        // Check exclusive resource availability (Phase 3.4).
        if let Some(ref res) = task.exclusive_resource {
            let norm = res.trim().to_ascii_lowercase();
            if !norm.is_empty() && busy_resources.contains(&norm) {
                continue;
            }
        }
        // Check owned_paths non-overlap (Phase 3.5).
        let task_paths = task.contract.as_ref().map(|c| c.owned_paths.as_slice()).unwrap_or(&[]);
        if chosen_owned_paths
            .iter()
            .any(|existing| owned_paths_overlap(existing, task_paths))
        {
            continue;
        }

        // Choose the next free generalist worker (owned tasks were filtered out above).
        let author_slot = task
            .metadata
            .as_ref()
            .and_then(|m| m.get("author_slot_id"))
            .and_then(serde_json::Value::as_str);

        let template = resolve_template_for_kind(settings, task.kind);
        let preferred = preferred_agents_for_task(template, task.task_class);
        let is_reviewer = |w: &TeamAgent| w.name.to_ascii_lowercase().contains("review");

        let target_agent = {
            let picked_idx = if task.kind == Some(TeamTaskKind::Review) {
                // Prefer an independent reviewer (never the author slot; prefer name containing "review").
                pick_worker(&free_workers, &preferred, |w| {
                    author_slot != Some(w.slot_id.as_str()) && is_reviewer(w)
                })
                .or_else(|| pick_worker(&free_workers, &preferred, |w| author_slot != Some(w.slot_id.as_str())))
            } else {
                // Prefer generalist workers over dedicated reviewer slots for non-review tasks.
                pick_worker(&free_workers, &preferred, |w| !is_reviewer(w))
                    .or_else(|| pick_worker(&free_workers, &preferred, |_| true))
            };
            let Some(idx) = picked_idx else {
                continue;
            };
            free_workers.remove(idx)
        };

        busy_slots.insert(target_agent.slot_id.clone());
        free_workers.retain(|w| w.slot_id != target_agent.slot_id);
        if let Some(ref res) = task.exclusive_resource {
            let norm = res.trim().to_ascii_lowercase();
            if !norm.is_empty() {
                busy_resources.insert(norm);
            }
        }
        if !task_paths.is_empty() {
            chosen_owned_paths.push(task_paths.to_vec());
        }

        let routed_models = template
            .map(|t| model_candidates_for_task(t, &target_agent.backend, task.task_class))
            .unwrap_or_default();
        let routed_effort = template.and_then(resolve_effort_for_task);

        assignments.push(DispatchAssignment {
            task_id: task.id.clone(),
            target_slot_id: target_agent.slot_id.clone(),
            routed_models,
            routed_effort,
        });
    }

    assignments
}

#[cfg(test)]
mod tests {
    use super::*;
    use aionui_api_types::TeamTaskContract;
    use std::collections::BTreeMap;

    fn worker(slot_id: &str, name: &str, status: TeammateStatus) -> TeamAgent {
        TeamAgent {
            slot_id: slot_id.into(),
            name: name.into(),
            role: TeammateRole::Teammate,
            conversation_id: format!("conv-{slot_id}"),
            backend: "claude".into(),
            model: "sonnet".into(),
            assistant_id: None,
            status: Some(status),
            conversation_type: None,
            cli_path: None,
        }
    }

    fn task(id: &str, status: TaskStatus) -> TeamTask {
        TeamTask {
            id: id.into(),
            team_id: "t1".into(),
            subject: id.into(),
            description: None,
            status,
            owner: None,
            blocked_by: vec![],
            blocks: vec![],
            metadata: None,
            kind: Some(TeamTaskKind::Implement),
            task_class: Some(TeamTaskClass::Standard),
            requires_review: false,
            exclusive_resource: None,
            contract: None,
            result_path: None,
            created_at: 1,
            updated_at: 1,
        }
    }

    #[test]
    fn equivalent_workers_rotate_after_a_completion() {
        let agents = vec![
            worker("a", "First", TeammateStatus::Idle),
            worker("b", "Second", TeammateStatus::Idle),
        ];
        let settings = TeamEfficiencySettings {
            auto_dispatch: true,
            max_workers: 1,
            ..Default::default()
        };
        let mut done = task("done", TaskStatus::Completed);
        done.owner = Some("a".into());
        let mut next = task("next", TaskStatus::Pending);
        next.blocked_by.push(done.id.clone());
        let planned = select_ready_dispatch_assignments(&[done, next], &agents, &settings, &HashSet::new());
        assert_eq!(planned.len(), 1);
        assert_eq!(planned[0].target_slot_id, "b");
    }

    #[test]
    fn longest_path_wins_and_detached_checks_keep_path_reservations() {
        let agents = vec![worker("w", "Worker", TeammateStatus::Idle)];
        let settings = TeamEfficiencySettings {
            auto_dispatch: true,
            max_workers: 1,
            ..Default::default()
        };
        let mut check = task("verify", TaskStatus::InProgress);
        check.metadata = Some(serde_json::json!({"verification":"verifying"}));
        check.contract = Some(aionui_api_types::TeamTaskContract {
            owned_paths: vec!["src/a".into()],
            ..Default::default()
        });
        let mut collision = task("collision", TaskStatus::Pending);
        collision.contract = check.contract.clone();
        collision.created_at = -200_000;
        let short = task("short", TaskStatus::Pending);
        let root = task("root", TaskStatus::Pending);
        let mut child = task("child", TaskStatus::Pending);
        child.blocked_by = vec!["root".into()];
        let mut last = task("last", TaskStatus::Pending);
        last.blocked_by = vec!["child".into()];
        let mut other = task("other", TaskStatus::Pending);
        other.blocked_by = vec!["short".into()];
        let chosen = select_ready_dispatch_assignments(
            &[check, collision, short, root, child, last, other],
            &agents,
            &settings,
            &HashSet::new(),
        );
        assert_eq!(chosen[0].task_id, "root");
    }

    #[test]
    fn blockers_get_a_bounded_priority_boost() {
        let agents = vec![worker("w", "Worker", TeammateStatus::Idle)];
        let settings = TeamEfficiencySettings {
            auto_dispatch: true,
            max_workers: 1,
            ..Default::default()
        };
        let mut older = task("older", TaskStatus::Pending);
        let mut root = task("root", TaskStatus::Pending);
        root.created_at = 40_000;
        let mut dependent = task("child", TaskStatus::Pending);
        dependent.blocked_by = vec!["root".into()];
        let pick = |older: TeamTask| {
            select_ready_dispatch_assignments(
                &[older, root.clone(), dependent.clone()],
                &agents,
                &settings,
                &HashSet::new(),
            )[0]
            .task_id
            .clone()
        };
        assert_eq!(pick(older.clone()), "root");
        older.created_at = -30_000;
        assert_eq!(pick(older), "older");
    }

    #[test]
    fn owned_paths_overlap_detects_nested_and_disjoint_paths() {
        assert!(owned_paths_overlap(
            &["crates/aionui-team/src/**".into()],
            &["crates/aionui-team/src/event_loop.rs".into()]
        ));
        assert!(owned_paths_overlap(&["./src/foo/bar.ts".into()], &["src\\foo".into()]));
        assert!(!owned_paths_overlap(
            &["crates/aionui-team/src/".into()],
            &["crates/aionui-db/src/".into()]
        ));
        assert!(!owned_paths_overlap(&[], &["src/a.rs".into()]));
    }

    #[test]
    fn dispatcher_respects_pause_dag_locks_and_owned_path_conflicts() {
        let agents = vec![
            worker("w1", "Worker 1", TeammateStatus::Idle),
            worker("w2", "Worker 2", TeammateStatus::Idle),
            worker("rev", "Reviewer", TeammateStatus::Idle),
        ];

        let mut t1 = task("t1", TaskStatus::Pending);
        t1.contract = Some(TeamTaskContract {
            owned_paths: vec!["src/team/".into()],
            ..Default::default()
        });
        let mut t2_overlap = task("t2", TaskStatus::Pending);
        t2_overlap.contract = Some(TeamTaskContract {
            owned_paths: vec!["src/team/scheduler.rs".into()],
            ..Default::default()
        });
        let mut t3_locked = task("t3", TaskStatus::Pending);
        t3_locked.exclusive_resource = Some("gradle".into());
        let mut t4_blocked = task("t4", TaskStatus::Pending);
        t4_blocked.blocked_by = vec!["t1".into()];
        let mut t5_review = task("t5", TaskStatus::Pending);
        t5_review.kind = Some(TeamTaskKind::Review);
        t5_review.metadata = Some(serde_json::json!({ "author_slot_id": "w1" }));

        let mut settings = TeamEfficiencySettings {
            max_workers: 3,
            ..Default::default()
        };
        let mut models = BTreeMap::new();
        models.insert("standard".into(), "claude-sonnet".into());
        settings.role_templates.push(TeamRoleTemplate {
            kind: TeamTaskKind::Implement,
            name: "Implementer".into(),
            prompt: String::new(),
            rules: String::new(),
            skills: vec![],
            mcp_allowlist: vec!["github".into()],
            models_by_class: models,
            reasoning_effort: Some("max".into()),
            agents_by_class: BTreeMap::new(),
        });

        let held: HashSet<String> = ["gradle".into()].into_iter().collect();
        let assignments = select_ready_dispatch_assignments(
            &[t1.clone(), t2_overlap, t3_locked, t4_blocked, t5_review],
            &agents,
            &settings,
            &held,
        );
        assert_eq!(assignments.len(), 2);
        assert_eq!(assignments[0].task_id, "t1");
        assert_eq!(
            assignments[0].routed_models,
            vec![RoutedModel {
                model: "claude-sonnet".into(),
                provider_scoped: false
            }]
        );
        assert_eq!(
            assignments[0].routed_effort.as_deref(),
            Some("high"),
            "max effort must be clamped to high"
        );
        assert_eq!(assignments[1].task_id, "t5");
        assert_eq!(assignments[1].target_slot_id, "rev");

        // When paused, nothing dispatches.
        settings.paused = true;
        assert!(select_ready_dispatch_assignments(&[t1], &agents, &settings, &held).is_empty());

        // MCP allowlist keeps only aionui-team + allowlisted servers.
        let kept = filter_mcp_servers_for_template(
            &settings.role_templates[0],
            &["aionui-team", "chrome-devtools", "github", "office"],
        );
        assert_eq!(kept, vec!["aionui-team", "github"]);
    }

    #[test]
    fn paused_owner_frees_a_worker_slot_but_keeps_its_resource_reservation() {
        let agents = vec![
            worker("w1", "Worker 1", TeammateStatus::Idle),
            worker("w2", "Worker 2", TeammateStatus::Idle),
        ];
        let mut suspended = task("suspended", TaskStatus::InProgress);
        suspended.owner = Some("w1".into());
        suspended.exclusive_resource = Some("build".into());
        let mut conflicting = task("conflict", TaskStatus::Pending);
        conflicting.exclusive_resource = Some("build".into());
        let settings = TeamEfficiencySettings {
            max_workers: 1,
            ..Default::default()
        };

        let assignments = select_ready_dispatch_assignments_with_suspended_slots(
            &[suspended, conflicting, task("ready", TaskStatus::Pending)],
            &agents,
            &settings,
            &HashSet::new(),
            &HashSet::from(["w1".to_owned()]),
        );
        assert_eq!(assignments.len(), 1);
        assert_eq!(assignments[0].task_id, "ready");
        assert_eq!(assignments[0].target_slot_id, "w2");
    }

    fn template_with_models(entries: &[(&str, &str)]) -> TeamRoleTemplate {
        TeamRoleTemplate {
            kind: TeamTaskKind::Implement,
            name: "Implementer".into(),
            prompt: String::new(),
            rules: String::new(),
            skills: vec![],
            mcp_allowlist: vec![],
            models_by_class: entries.iter().map(|(k, v)| ((*k).into(), (*v).into())).collect(),
            reasoning_effort: Some("medium".into()),
            agents_by_class: BTreeMap::new(),
        }
    }

    fn worker_on(slot_id: &str, name: &str, backend: &str) -> TeamAgent {
        TeamAgent {
            backend: backend.into(),
            ..worker(slot_id, name, TeammateStatus::Idle)
        }
    }

    #[test]
    fn dispatcher_prefers_template_agent_backends() {
        let agents = vec![
            worker_on("a1", "Worker-1", "claude"),
            worker_on("a2", "Worker-2", "claude"),
            worker_on("b1", "Codex-1", "codex"),
            worker_on("c1", "Gemini-1", "antigravity"),
            worker_on("r1", "Reviewer", "codex"),
        ];
        let mut implement = template_with_models(&[]);
        implement.agents_by_class = [
            ("complex".to_owned(), vec!["claude".to_owned()]),
            ("standard".to_owned(), vec!["codex".to_owned(), "claude".to_owned()]),
        ]
        .into_iter()
        .collect();
        let mut test_tpl = template_with_models(&[]);
        test_tpl.kind = TeamTaskKind::Test;
        test_tpl.agents_by_class = [("standard".to_owned(), vec!["Antigravity".to_owned()])]
            .into_iter()
            .collect();
        let settings = TeamEfficiencySettings {
            max_workers: 10,
            role_templates: vec![implement, test_tpl],
            ..Default::default()
        };

        let mut complex = task("t-complex", TaskStatus::Pending);
        complex.task_class = Some(TeamTaskClass::Complex);
        let mechanical = {
            let mut t = task("t-mech", TaskStatus::Pending);
            t.task_class = Some(TeamTaskClass::Mechanical);
            t
        };
        let mut testing = task("t-test", TaskStatus::Pending);
        testing.kind = Some(TeamTaskKind::Test);
        let standard2 = task("t-std2", TaskStatus::Pending);

        let assignments = select_ready_dispatch_assignments(
            &[complex, mechanical, testing, standard2],
            &agents,
            &settings,
            &HashSet::new(),
        );
        let by_task: HashMap<&str, &str> = assignments
            .iter()
            .map(|a| (a.task_id.as_str(), a.target_slot_id.as_str()))
            .collect();
        assert_eq!(by_task["t-complex"], "a1", "complex prefers claude");
        assert_eq!(
            by_task["t-mech"], "b1",
            "mechanical falls back to the standard list: codex first"
        );
        assert_eq!(by_task["t-test"], "c1", "test prefers antigravity (case-insensitive)");
        assert_eq!(
            by_task["t-std2"], "a2",
            "the only free codex generalist is taken, so the next preference (claude) wins, never the Reviewer"
        );
    }

    #[test]
    fn dispatcher_without_agent_preference_keeps_slot_order() {
        let agents = vec![
            worker_on("b1", "Codex-1", "codex"),
            worker_on("a1", "Worker-1", "claude"),
        ];
        let settings = TeamEfficiencySettings {
            max_workers: 10,
            role_templates: vec![template_with_models(&[])],
            ..Default::default()
        };
        let assignments =
            select_ready_dispatch_assignments(&[task("t1", TaskStatus::Pending)], &agents, &settings, &HashSet::new());
        assert_eq!(
            assignments[0].target_slot_id, "a1",
            "slot order (a1 < b1) when no preference is set"
        );
    }

    #[test]
    fn model_candidates_prefer_backend_scoped_entries() {
        let tpl = template_with_models(&[
            ("standard", "sonnet"),
            ("complex", "opus"),
            ("codex:complex", "gpt-6.2-sol"),
            ("codex:standard", "gpt-6-luna"),
        ]);
        let codex = model_candidates_for_task(&tpl, "Codex", Some(TeamTaskClass::Complex));
        let names: Vec<&str> = codex.iter().map(|c| c.model.as_str()).collect();
        assert_eq!(names, vec!["gpt-6.2-sol", "gpt-6-luna", "opus", "sonnet"]);
        assert!(codex[0].provider_scoped && codex[1].provider_scoped);
        assert!(!codex[2].provider_scoped && !codex[3].provider_scoped);

        let claude = model_candidates_for_task(&tpl, "claude", Some(TeamTaskClass::Complex));
        let names: Vec<&str> = claude.iter().map(|c| c.model.as_str()).collect();
        assert_eq!(names, vec!["opus", "sonnet"]);
    }

    #[test]
    fn generic_claude_model_is_never_applied_to_a_codex_worker() {
        let tpl = template_with_models(&[("standard", "sonnet"), ("mechanical", "haiku")]);
        let candidates = model_candidates_for_task(&tpl, "codex", Some(TeamTaskClass::Mechanical));
        let codex_models = vec!["gpt-6.2-sol".to_owned(), "gpt-6-luna".to_owned()];
        assert_eq!(choose_routed_model(&candidates, Some(&codex_models)), None);
        // Unknown model list: generic entries are not trusted either.
        assert_eq!(choose_routed_model(&candidates, None), None);

        let claude_models = vec!["default".to_owned(), "sonnet".to_owned(), "haiku".to_owned()];
        let candidates = model_candidates_for_task(&tpl, "claude", Some(TeamTaskClass::Mechanical));
        assert_eq!(choose_routed_model(&candidates, Some(&claude_models)), Some("haiku"));
    }

    #[test]
    fn provider_scoped_model_is_trusted_only_when_the_list_is_unknown_or_offers_it() {
        let tpl = template_with_models(&[("codex:standard", "gpt-6-luna")]);
        let candidates = model_candidates_for_task(&tpl, "codex", None);
        assert_eq!(choose_routed_model(&candidates, None), Some("gpt-6-luna"));
        let offered = vec!["gpt-6-luna".to_owned()];
        assert_eq!(choose_routed_model(&candidates, Some(&offered)), Some("gpt-6-luna"));
        let other = vec!["gpt-6.2-sol".to_owned()];
        assert_eq!(choose_routed_model(&candidates, Some(&other)), None);
    }

    #[test]
    fn routed_effort_requires_a_matching_thought_level_choice() {
        let offered = vec![
            "low".to_owned(),
            "medium".to_owned(),
            "high".to_owned(),
            "xhigh".to_owned(),
        ];
        assert_eq!(choose_routed_effort(Some("high"), &offered), Some("high"));
        assert_eq!(choose_routed_effort(Some("high"), &["minimal".to_owned()]), None);
        assert_eq!(choose_routed_effort(None, &offered), None);
    }

    #[test]
    fn dispatcher_skips_owned_tasks_already_announced_by_task_tools() {
        let agents = vec![
            worker("w1", "Worker 1", TeammateStatus::Idle),
            worker("w2", "Worker 2", TeammateStatus::Idle),
        ];
        let mut owned = task("owned", TaskStatus::Pending);
        owned.owner = Some("w1".into());
        let unowned = task("free", TaskStatus::Pending);
        let settings = TeamEfficiencySettings {
            max_workers: 4,
            ..Default::default()
        };

        let assignments = select_ready_dispatch_assignments(&[owned, unowned], &agents, &settings, &HashSet::new());
        assert_eq!(assignments.len(), 1, "owned task must not be dispatched a second time");
        assert_eq!(assignments[0].task_id, "free");
    }
}
