use aionui_ai_agent::AgentSendError;
use aionui_common::{ErrorChain, now_ms};
use aionui_db::models::MessageRow;
use tracing::warn;

use crate::runtime_persistence::RuntimeWriteKind;
use crate::service::ConversationService;

use aionui_api_types::WebSocketMessage;
use aionui_db::IConversationRepository;
use aionui_realtime::EventBroadcaster;

pub(crate) async fn insert_and_broadcast(
    repo: &dyn IConversationRepository,
    broadcaster: &dyn EventBroadcaster,
    user_id: &str,
    row: &MessageRow,
) -> Result<(), crate::ConversationError> {
    repo.insert_message(user_id, row).await?;

    let msg_id = row.msg_id.clone().unwrap_or_else(|| row.id.clone());
    let content_value: serde_json::Value =
        serde_json::from_str(&row.content).unwrap_or_else(|_| serde_json::Value::String(row.content.clone()));
    let payload = serde_json::json!({
        "user_id": user_id,
        "conversation_id": row.conversation_id,
        "msg_id": msg_id,
        "type": row.r#type,
        "data": content_value,
        "position": row.position,
        "status": row.status,
        "hidden": row.hidden,
        "replace": true,
    });
    broadcaster.broadcast(WebSocketMessage::new("message.stream", payload));
    Ok(())
}

pub(crate) async fn record_model_change(
    repo: &dyn IConversationRepository,
    broadcaster: &dyn EventBroadcaster,
    user_id: &str,
    conversation_id: &str,
    model: &str,
    pending: bool,
) {
    let (code, content) = if pending {
        ("MODEL_NEXT_TURN", format!("Model for the next turn: {model}"))
    } else {
        ("MODEL_CHANGED", format!("Model switched to {model}"))
    };
    let id = ConversationService::mint_msg_id();
    let row = MessageRow {
        msg_id: Some(id.clone()),
        id,
        conversation_id: conversation_id.into(),
        r#type: "tips".into(),
        position: Some("center".into()),
        status: Some("finish".into()),
        content: serde_json::json!({"type":"info", "content":content, "code":code, "params":{"model":model}})
            .to_string(),
        hidden: false,
        created_at: now_ms(),
        backend_turn_id: None,
    };
    if let Err(error) = insert_and_broadcast(repo, broadcaster, user_id, &row).await {
        warn!(conversation_id, error = %ErrorChain(&error), "Could not record model switch in chat");
    }
}

impl ConversationService {
    pub(crate) async fn persist_send_failure_tip(
        &self,
        user_id: &str,
        conversation_id: &str,
        err: &AgentSendError,
        top_level_code: Option<&'static str>,
    ) -> Option<MessageRow> {
        if !self
            .runtime_persistence()
            .allows(conversation_id, RuntimeWriteKind::SendFailureTip)
        {
            return None;
        }

        let stream_error = err.stream_error();
        let code = top_level_code.map(str::to_owned).or_else(|| {
            stream_error
                .code
                .and_then(|code| serde_json::to_value(code).ok())
                .and_then(|value| value.as_str().map(str::to_owned))
        });
        let details = match stream_error.workspace_path.as_deref() {
            Some(workspace_path) => serde_json::json!({
                "detail": stream_error.detail,
                "workspace_path": workspace_path,
            }),
            None => serde_json::to_value(&stream_error.detail).unwrap_or(serde_json::Value::Null),
        };
        let row = MessageRow {
            id: Self::mint_msg_id(),
            conversation_id: conversation_id.to_owned(),
            msg_id: None,
            r#type: "tips".into(),
            content: serde_json::json!({
                "content": &stream_error.message,
                "type": "error",
                "source": "send_failed",
                "code": code,
                "details": details,
                "error": stream_error,
            })
            .to_string(),
            position: Some("center".into()),
            status: Some("error".into()),
            hidden: false,
            created_at: now_ms(),
            backend_turn_id: None,
        };

        if let Err(store_err) = self.conversation_repo().insert_message(user_id, &row).await {
            warn!(
                conversation_id,
                error = %ErrorChain(&store_err),
                "Failed to persist send failure error tip"
            );
            return None;
        }

        Some(row)
    }
}
