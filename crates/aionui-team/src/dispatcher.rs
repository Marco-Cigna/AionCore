use std::collections::{HashMap, HashSet};

use aionui_api_types::{TeamEfficiencySettings, TeamRoleTemplate, TeamTaskClass, TeamTaskKind};

use crate::types::{TaskStatus, TeamAgent, TeamTask, TeammateRole, TeammateStatus};

/// Planned dispatch assignment computed by the runtime DAG dispatcher (Phases 3.0–3.5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchAssignment {
    pub task_id: String,
    pub target_slot_id: String,
    pub routed_model: Option<String>,
    pub routed_effort: Option<String>,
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
/// Lookup order: `<backend>:<class>` → `<class>` → `standard`.
pub fn resolve_model_for_task(
    template: &TeamRoleTemplate,
    backend: &str,
    task_class: Option<TeamTaskClass>,
) -> Option<String> {
    let class_key = task_class.unwrap_or_default().as_str();
    let provider_scoped = format!("{}:{class_key}", backend.trim().to_ascii_lowercase());
    template
        .models_by_class
        .get(&provider_scoped)
        .or_else(|| template.models_by_class.get(class_key))
        .or_else(|| template.models_by_class.get("standard"))
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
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
    if settings.paused || !settings.auto_dispatch {
        return Vec::new();
    }

    let status_by_id: HashMap<&str, TaskStatus> = tasks.iter().map(|t| (t.id.as_str(), t.status)).collect();

    let mut active_in_progress: Vec<&TeamTask> = tasks.iter().filter(|t| t.status == TaskStatus::InProgress).collect();
    let max_workers = usize::try_from(settings.max_workers.max(1)).unwrap_or(2);
    if active_in_progress.len() >= max_workers {
        return Vec::new();
    }

    let mut busy_slots: HashSet<String> = active_in_progress.iter().filter_map(|t| t.owner.clone()).collect();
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
    free_workers.sort_by(|a, b| a.slot_id.cmp(&b.slot_id));

    let mut assignments = Vec::new();
    let mut chosen_owned_paths: Vec<Vec<String>> = active_in_progress
        .iter()
        .filter_map(|t| t.contract.as_ref().map(|c| c.owned_paths.clone()))
        .collect();

    for task in tasks
        .iter()
        .filter(|t| t.status == TaskStatus::Pending && t.owner.as_deref().is_none_or(str::is_empty))
    {
        if active_in_progress.len() + assignments.len() >= max_workers {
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

        let target_agent = {
            let picked_idx = if task.kind == Some(TeamTaskKind::Review) {
                // Prefer an independent reviewer (never the author slot; prefer name containing "review").
                free_workers
                    .iter()
                    .position(|w| {
                        author_slot != Some(w.slot_id.as_str()) && w.name.to_ascii_lowercase().contains("review")
                    })
                    .or_else(|| {
                        free_workers
                            .iter()
                            .position(|w| author_slot != Some(w.slot_id.as_str()))
                    })
            } else {
                // Prefer generalist workers over dedicated reviewer slots for non-review tasks.
                free_workers
                    .iter()
                    .position(|w| !w.name.to_ascii_lowercase().contains("review"))
                    .or_else(|| free_workers.iter().position(|_| true))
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
        active_in_progress.push(task);

        let template = resolve_template_for_kind(settings, task.kind);
        let routed_model = template.and_then(|t| resolve_model_for_task(t, &target_agent.backend, task.task_class));
        let routed_effort = template.and_then(resolve_effort_for_task);

        assignments.push(DispatchAssignment {
            task_id: task.id.clone(),
            target_slot_id: target_agent.slot_id.clone(),
            routed_model,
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
        assert_eq!(assignments[0].routed_model.as_deref(), Some("claude-sonnet"));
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
