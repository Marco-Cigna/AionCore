//! Durable milestone graphs. Each milestone is a normal task, so ownership,
//! resource exclusions, approvals and restart recovery use the existing board.
use super::*;
use serde::Deserialize;
use serde_json::json;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Workstream {
    pub subject: String,
    pub description: Option<String>,
    pub kind: Option<TeamTaskKind>,
    pub task_class: Option<TeamTaskClass>,
    pub contract: Option<TeamTaskContract>,
    pub exclusive_resource: Option<String>,
    #[serde(default)]
    pub after: Vec<usize>,
}

fn plan(team: &str, input: crate::mcp::tools::TaskCreateInput) -> Result<Vec<TeamTaskRow>, TeamError> {
    let steps = input.workstreams.unwrap_or_default();
    if !(1..=32).contains(&steps.len())
        || input.subject.trim().is_empty()
        || input.owner.is_some()
        || input.blocked_by.is_some_and(|v| !v.is_empty())
    {
        return Err(TeamError::InvalidRequest(
            "Supply 1-32 workstreams and a final subject without an owner or external dependencies".into(),
        ));
    }
    let count = steps.len();
    let mut rows: Vec<TeamTaskRow> = Vec::with_capacity(count + 1);
    let final_step = Workstream {
        subject: input.subject,
        description: input.description,
        kind: input.kind.or(Some(TeamTaskKind::Test)),
        task_class: input.task_class,
        contract: input.contract,
        exclusive_resource: input.exclusive_resource,
        after: (0..count).collect(),
    };
    let ids: Vec<_> = (0..=count).map(|_| generate_id()).collect();
    let mut edges = vec![Vec::new(); ids.len()];
    let now = now_ms();
    for (i, mut step) in steps.into_iter().chain([final_step]).enumerate() {
        step.after.sort_unstable();
        step.after.dedup();
        if step.subject.trim().is_empty() || step.after.iter().any(|&dep| dep >= i) {
            return Err(TeamError::InvalidRequest(
                "Each workstream needs a subject and may reference only earlier zero-based indices".into(),
            ));
        }
        for &dep in &step.after {
            edges[dep].push(&ids[i]);
        }
        let deps = step.after.iter().map(|&n| &ids[n]).collect::<Vec<_>>();
        let id = ids[i].clone();
        let notes = if i == count {
            format!(
                "{}\nFinal integration gate. Check every linked milestone and its result before accepting. Verify the combined change. Report any gaps to the Lead.",
                step.description.unwrap_or_default()
            )
        } else {
            format!(
                "{}\nFeature: {}. Publish the agreed handoff in result.md before completing this milestone.",
                step.description.unwrap_or_default(),
                &ids[count]
            )
        };
        let handoffs = deps
            .iter()
            .map(|id| crate::state_files::task_result_rel_path(team, id))
            .collect::<Vec<_>>();
        let description = if handoffs.is_empty() {
            notes
        } else {
            format!("{notes}\nRead prerequisite evidence: {}", handoffs.join(", "))
        };
        rows.push(TeamTaskRow {
            result_path: Some(crate::state_files::task_result_rel_path(team, &id)),
            id,
            team_id: team.into(),
            subject: step.subject,
            description: Some(description),
            status: "pending".into(),
            owner: None,
            blocked_by: serde_json::to_string(&deps)?,
            blocks: "[]".into(),
            metadata: Some(json!({"feature":ids[count],"milestone":i}).to_string()),
            kind: step.kind.map(|k| k.as_str().into()),
            task_class: step.task_class.map(|k| k.as_str().into()),
            requires_review: i == count && input.requires_review.unwrap_or(false),
            exclusive_resource: step.exclusive_resource,
            contract: step.contract.as_ref().map(serde_json::to_string).transpose()?,
            created_at: now,
            updated_at: now,
        });
    }
    for (row, children) in rows.iter_mut().zip(edges) {
        row.blocks = serde_json::to_string(&children)?;
    }
    Ok(rows)
}

impl TaskBoard {
    pub(crate) async fn create_plan(
        &self,
        team: &str,
        input: crate::mcp::tools::TaskCreateInput,
    ) -> Result<Vec<TeamTask>, TeamError> {
        let rows = plan(team, input)?;
        self.repo.create_plan(&self.user_id, &rows).await?;
        let mut tasks = Vec::new();
        for row in rows {
            let task = TeamTask::from_row(&row)?;
            if let Some(events) = &self.events {
                events.broadcast_task_changed(task_to_response(&task), TeamTaskChange::Created);
            }
            tasks.push(task);
        }
        Ok(tasks)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn graph_exposes_early_handoffs_but_gates_integration() {
        let steps = json!({"subject":"Integrate", "workstreams":[
            {"subject":"API"},{"subject":"Fixture"},{"subject":"Consumer","after":[0,0]}]});
        let p = plan("team", serde_json::from_value(steps).unwrap()).unwrap();
        assert_eq!(p.len(), 4);
        assert_eq!(p[1].blocked_by, "[]");
        assert_eq!(p[2].blocked_by, json!([p[0].id]).to_string());
        assert_eq!(p[0].blocks, json!([p[2].id, p[3].id]).to_string());
        assert_eq!(p[3].blocked_by, json!([p[0].id, p[1].id, p[2].id]).to_string());
        assert_eq!(p[3].kind.as_deref(), Some("test"));
    }
    #[test]
    fn cyclic_plans_are_rejected_before_writing() {
        let input = json!({"subject":"Final","workstreams":[{"subject":"One","after":[0]}]});
        assert!(plan("t", serde_json::from_value(input).unwrap()).is_err());
    }
}
