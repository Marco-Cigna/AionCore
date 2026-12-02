use std::sync::atomic::Ordering;

use aionui_api_types::IdleNotifyPolicy;
use tracing::debug;

use super::{TeammateManager, is_settled};
use crate::error::TeamError;
use crate::types::{MailboxMessageType, TeammateRole, TeammateStatus};

impl TeammateManager {
    pub async fn set_status(&self, slot_id: &str, status: TeammateStatus) -> Result<(), TeamError> {
        let is_non_lead_active = {
            let mut slots = self.slots.lock().await;
            let slot = slots
                .get_mut(slot_id)
                .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
            slot.status = status;
            slot.agent.status = Some(status);
            if status == TeammateStatus::Working {
                slot.messaged_lead_this_turn = false;
                slot.updated_task_this_turn = false;
            }
            slot.agent.role != TeammateRole::Lead
                && matches!(
                    status,
                    TeammateStatus::Working | TeammateStatus::Thinking | TeammateStatus::ToolUse
                )
        };
        if is_non_lead_active {
            self.reset_settled_wave();
        }
        self.events.broadcast_agent_status(slot_id, status);
        debug!(team_id = %self.team_id, slot_id, %status, "agent status changed");
        Ok(())
    }

    pub async fn record_messaged_lead(&self, slot_id: &str) {
        let mut slots = self.slots.lock().await;
        if let Some(slot) = slots.get_mut(slot_id) {
            slot.messaged_lead_this_turn = true;
        }
    }

    pub async fn record_task_updated(&self, slot_id: &str) {
        let mut slots = self.slots.lock().await;
        if let Some(slot) = slots.get_mut(slot_id) {
            slot.updated_task_this_turn = true;
        }
    }

    pub async fn get_status(&self, slot_id: &str) -> Result<TeammateStatus, TeamError> {
        let slots = self.slots.lock().await;
        let slot = slots
            .get(slot_id)
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
        Ok(slot.status)
    }

    pub async fn try_wake(&self, slot_id: &str) -> Result<Option<super::WakePayload>, TeamError> {
        let current = self.get_status(slot_id).await?;
        if current != TeammateStatus::Idle {
            debug!(
                team_id = %self.team_id,
                slot_id,
                current_status = %current,
                "skip wake: agent not idle"
            );
            return Ok(None);
        }
        self.set_status(slot_id, TeammateStatus::Working).await?;
        let payload = self.build_wake_payload(slot_id).await?;
        Ok(Some(payload))
    }

    pub async fn mark_idle(&self, slot_id: &str, summary: Option<&str>) -> Result<Option<String>, TeamError> {
        self.mark_idle_with_queue_state(slot_id, summary, false).await
    }

    /// Transitions `slot_id` to `Idle`, applies the configured [`IdleNotifyPolicy`],
    /// and returns `Some(lead_slot_id)` only when the Lead should be woken.
    ///
    /// `any_teammate_has_queued_work` is supplied by the session/event-loop layer
    /// so the "team settled" wake fires only when every teammate is settled *and*
    /// no teammate has pending queued work.
    pub async fn mark_idle_with_queue_state(
        &self,
        slot_id: &str,
        summary: Option<&str>,
        any_teammate_has_queued_work: bool,
    ) -> Result<Option<String>, TeamError> {
        self.set_status(slot_id, TeammateStatus::Idle).await?;

        let (is_lead, messaged_lead_this_turn, updated_task_this_turn) = {
            let mut slots = self.slots.lock().await;
            let slot = slots
                .get_mut(slot_id)
                .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
            let is_lead = slot.agent.role == TeammateRole::Lead;
            let messaged = std::mem::take(&mut slot.messaged_lead_this_turn);
            let updated_task = std::mem::take(&mut slot.updated_task_this_turn);
            (is_lead, messaged, updated_task)
        };

        if is_lead {
            return Ok(None);
        }

        let settings = self.efficiency_settings();
        let lead_slot_id = self.find_lead_slot_id().await;

        // Phase 1.1: when the teammate already messaged the Lead this turn, never
        // write a separate idle mail — the Lead already has the teammate's message.
        if !messaged_lead_this_turn
            && let Some(ref lead_id) = lead_slot_id
            && lead_id != slot_id
        {
            self.mailbox
                .write(
                    &self.team_id,
                    lead_id,
                    slot_id,
                    MailboxMessageType::IdleNotification,
                    summary.unwrap_or("idle"),
                    summary,
                )
                .await?;
        }

        match settings.idle_notify {
            IdleNotifyPolicy::Always => {
                if messaged_lead_this_turn {
                    return Ok(None);
                }
                self.maybe_wake_leader_when_all_idle().await
            }
            IdleNotifyPolicy::OnSilence => {
                if !messaged_lead_this_turn && !updated_task_this_turn {
                    if let Some(ref lead_id) = lead_slot_id
                        && lead_id != slot_id
                        && self.is_lead_idle(lead_id).await
                    {
                        debug!(
                            team_id = %self.team_id,
                            slot_id,
                            lead_slot_id = %lead_id,
                            "teammate ended turn silently — waking lead (idle_notify=on_silence)"
                        );
                        return Ok(Some(lead_id.clone()));
                    }
                    return Ok(None);
                }
                if settings.team_settled_wake && !messaged_lead_this_turn && !any_teammate_has_queued_work {
                    return self.maybe_wake_leader_once_when_settled().await;
                }
                Ok(None)
            }
            IdleNotifyPolicy::Passive => {
                // Phase 1.1 + 1.2: never wake the Lead for an individual turn's idle
                // mail; wake once only when the entire team settles and nothing is queued.
                if settings.team_settled_wake && !messaged_lead_this_turn && !any_teammate_has_queued_work {
                    return self.maybe_wake_leader_once_when_settled().await;
                }
                Ok(None)
            }
        }
    }

    async fn is_lead_idle(&self, lead_slot_id: &str) -> bool {
        let slots = self.slots.lock().await;
        slots
            .get(lead_slot_id)
            .map(|s| s.status == TeammateStatus::Idle)
            .unwrap_or(false)
    }

    async fn maybe_wake_leader_once_when_settled(&self) -> Result<Option<String>, TeamError> {
        let Some(lead_id) = self.maybe_wake_leader_when_all_idle().await? else {
            return Ok(None);
        };
        if self.settled_wave_notified.swap(true, Ordering::SeqCst) {
            debug!(
                team_id = %self.team_id,
                lead_slot_id = %lead_id,
                "team settled signal already delivered for this wave — skipping duplicate wake"
            );
            return Ok(None);
        }
        Ok(Some(lead_id))
    }

    pub async fn take_needs_role_prompt(&self, slot_id: &str) -> bool {
        let mut slots = self.slots.lock().await;
        if let Some(slot) = slots.get_mut(slot_id) {
            let needed = slot.needs_role_prompt;
            slot.needs_role_prompt = false;
            needed
        } else {
            false
        }
    }

    /// Ensure the next real wake re-injects Team Governance and the member's
    /// role prompt after its backend context was reset to a Fresh session.
    pub async fn require_role_prompt(&self, slot_id: &str) -> Result<(), TeamError> {
        let mut slots = self.slots.lock().await;
        let slot = slots
            .get_mut(slot_id)
            .ok_or_else(|| TeamError::AgentNotFound(slot_id.to_owned()))?;
        slot.needs_role_prompt = true;
        Ok(())
    }

    pub(crate) async fn maybe_wake_leader_when_all_idle(&self) -> Result<Option<String>, TeamError> {
        let slots = self.slots.lock().await;

        let mut lead_slot_id = None;
        let mut all_teammates_settled = true;
        let mut has_teammates = false;

        for slot in slots.values() {
            if slot.agent.role == TeammateRole::Lead {
                lead_slot_id = Some(slot.agent.slot_id.clone());
                continue;
            }
            has_teammates = true;
            if !is_settled(slot.status) {
                all_teammates_settled = false;
                break;
            }
        }

        let Some(lead_id) = lead_slot_id else {
            return Ok(None);
        };

        if !has_teammates {
            return Ok(None);
        }

        if !all_teammates_settled {
            return Ok(None);
        }

        let lead_is_idle = slots
            .get(&lead_id)
            .map(|s| s.status == TeammateStatus::Idle)
            .unwrap_or(false);

        if !lead_is_idle {
            return Ok(None);
        }

        drop(slots);

        debug!(
            team_id = %self.team_id,
            lead_slot_id = %lead_id,
            "all teammates settled — signaling to wake leader"
        );

        Ok(Some(lead_id))
    }
}
