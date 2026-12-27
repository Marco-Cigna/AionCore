//! Compare the Axum conversation list with the former per-row identity lookups.
//! Only initialized, in-memory SQLite data. No agents are started.
use super::{EmptySkillResolver, NoopTaskManager, TestBroadcaster, USER_ID};
use std::sync::Arc;

use aionui_ai_agent::ActiveLeaseRegistry;
use aionui_api_types::{
    ApiResponse, ConversationAssistantIdentityResponse, ConversationListResponse,
    assistant_avatar_response_value_with_version,
};
use aionui_auth::CurrentUser;
use aionui_common::PaginatedResult;
use aionui_conversation::{
    ConversationRouterState, ConversationService, conversation_routes, row_to_response_with_extra,
};
use aionui_db::{
    ConversationFilters, Database, IAgentMetadataRepository, IAssistantDefinitionRepository, IConversationRepository,
    SqliteAcpSessionRepository, SqliteAgentMetadataRepository, SqliteAssistantDefinitionRepository,
    SqliteConversationRepository, init_database_memory, resolve_agent_binding_from_rows,
};
use axum::{Extension, Json, Router, body::Body, http::Request, routing::get};
use tower::ServiceExt;

async fn fixture() -> (Database, Router) {
    let db = init_database_memory().await.unwrap();
    let pool = db.pool();
    for i in 0..5 {
        sqlx::query(
            "INSERT INTO assistant_definitions
             (id, assistant_id, source, owner_type, name, agent_id, rule_resource_type,
              default_model_mode, default_permission_mode, default_skills_mode, default_mcps_mode,
              avatar_type, avatar_value, created_at, updated_at)
             VALUES (?, ?, 'builtin', 'system', ?, '2d23ff1c', 'none',
                     'auto', 'auto', 'auto', 'auto', 'emoji', 'A', 1, 2)",
        )
        .bind(format!("def-{i}"))
        .bind(format!("asst-{i}"))
        .bind(format!("Title {i}"))
        .execute(pool)
        .await
        .unwrap();
    }
    for i in 0..14 {
        let id = format!("conv-{i}");
        sqlx::query(
            "INSERT INTO conversations (id, user_id, name, type, extra, created_at, updated_at)
             VALUES (?, ?, 'conversation', 'acp', '{\"skills\":[]}', 0, ?)",
        )
        .bind(&id)
        .bind(USER_ID)
        .bind(i)
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO conversation_assistant_snapshots
             (conversation_id, assistant_definition_id, assistant_id, assistant_source, agent_id,
              rules_content, default_model_mode, default_permission_mode, default_skills_mode,
              default_mcps_mode, created_at, updated_at)
             VALUES (?, ?, ?, 'builtin', ?, ?, 'auto', 'auto', 'auto', 'auto', 1, 2)",
        )
        .bind(&id)
        .bind(format!("def-{}", i % 5))
        .bind(format!("asst-{}", i % 5))
        .bind(["2d23ff1c", "claude", "unknown"][i as usize % 3])
        .bind("x".repeat(4096))
        .execute(pool)
        .await
        .unwrap();
    }
    let service = ConversationService::new(
        std::env::temp_dir(),
        Arc::new(TestBroadcaster::new()),
        Arc::new(EmptySkillResolver),
        Arc::new(NoopTaskManager),
        Arc::new(SqliteConversationRepository::new(pool.clone())),
        Arc::new(SqliteAgentMetadataRepository::new(pool.clone())),
        Arc::new(SqliteAcpSessionRepository::new(pool.clone())),
    );
    service.with_assistant_definition_repo(Arc::new(SqliteAssistantDefinitionRepository::new(pool.clone())));
    let router = conversation_routes(ConversationRouterState {
        service,
        task_manager: Arc::new(NoopTaskManager),
        active_leases: Arc::new(ActiveLeaseRegistry::new()),
    })
    .layer(Extension(CurrentUser::local_default()));
    (db, router)
}

// All fixture rows are well formed with no pending backfills. Exercise the
// original SELECTs, binding resolution, avatar conversion and JSON response.
async fn per_row(Extension(pool): Extension<sqlx::SqlitePool>) -> Json<ApiResponse<ConversationListResponse>> {
    let conversations = SqliteConversationRepository::new(pool.clone());
    let metadata = SqliteAgentMetadataRepository::new(pool.clone());
    let definitions = SqliteAssistantDefinitionRepository::new(pool);
    let page = conversations
        .list_paginated(USER_ID, &ConversationFilters::default())
        .await
        .unwrap();
    let mut items = Vec::new();
    for row in page.items {
        let extra = serde_json::from_str(&row.extra).unwrap();
        let mut item = row_to_response_with_extra(row, extra, &std::env::temp_dir()).unwrap();
        if let Some(snapshot) = conversations.get_assistant_snapshot(USER_ID, &item.id).await.unwrap() {
            let agents = metadata.list_all_for_user(USER_ID).await.unwrap();
            let backend = resolve_agent_binding_from_rows(&agents, &snapshot.agent_id)
                .map(|binding| binding.runtime_backend)
                .unwrap_or(snapshot.agent_id);
            let current = definitions
                .get_by_assistant_id_for_user(USER_ID, &snapshot.assistant_id)
                .await
                .unwrap();
            let (source, name, avatar) = match current {
                Some(d) => (
                    d.source,
                    d.name,
                    assistant_avatar_response_value_with_version(
                        &d.avatar_type,
                        d.avatar_value.as_deref(),
                        &d.assistant_id,
                        d.updated_at,
                    )
                    .unwrap_or_default(),
                ),
                None => (snapshot.assistant_source, snapshot.assistant_id.clone(), String::new()),
            };
            item.assistant = Some(ConversationAssistantIdentityResponse {
                id: snapshot.assistant_id,
                source,
                name,
                avatar,
                backend,
            });
        }
        items.push(item);
    }
    Json(ApiResponse::ok(PaginatedResult {
        items,
        total: page.total,
        has_more: page.has_more,
    }))
}

fn legacy(db: &Database) -> Router {
    Router::new()
        .route("/api/conversations", get(per_row))
        .layer(Extension(db.pool().clone()))
}

async fn request(route: &Router) -> axum::body::Bytes {
    let req = Request::get("/api/conversations").body(Body::empty()).unwrap();
    let response = route.clone().oneshot(req).await.unwrap();
    assert_eq!(response.status(), 200);
    axum::body::to_bytes(response.into_body(), 1_000_000).await.unwrap()
}

#[tokio::test]
async fn assistant_identity_page_preserves_order_fallback_and_repairs() {
    let (db, app) = fixture().await;
    let before = legacy(&db);
    let repo = SqliteConversationRepository::new(db.pool().clone());
    let mut ids = vec!["missing"; 1100];
    ids.push("conv-0");
    assert!(
        repo.assistant_snapshot_identities("not-the-owner", &ids)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        repo.assistant_snapshot_identities(USER_ID, &ids).await.unwrap().len(),
        1
    );

    let update = sqlx::query("UPDATE agent_metadata SET config_options=CAST(x'FF' AS TEXT) WHERE agent_id='2d23ff1c'")
        .execute(db.pool())
        .await
        .unwrap();
    assert_eq!(update.rows_affected(), 1);
    let actual = request(&app).await;
    let repaired: bool =
        sqlx::query_scalar("SELECT config_options IS NULL FROM agent_metadata WHERE agent_id='2d23ff1c'")
            .fetch_one(db.pool())
            .await
            .unwrap();
    assert!(repaired);
    assert_eq!(actual, request(&before).await);
    let page: serde_json::Value = serde_json::from_slice(&actual).unwrap();
    let items = page["data"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 14);
    assert_eq!(items[0]["id"], "conv-13");
    assert_eq!(items[0]["assistant"]["name"], "Title 3");
    assert_eq!(items[0]["assistant"]["backend"], "claude");
    assert_eq!(items[2]["assistant"]["backend"], "unknown");

    sqlx::query("UPDATE assistant_definitions SET deleted_at = 3 WHERE id='def-3'")
        .execute(db.pool())
        .await
        .unwrap();
    sqlx::query("DELETE FROM conversation_assistant_snapshots WHERE conversation_id='conv-12'")
        .execute(db.pool())
        .await
        .unwrap();
    let changed = request(&app).await;
    assert_eq!(changed, request(&before).await);
    let page: serde_json::Value = serde_json::from_slice(&changed).unwrap();
    let items = page["data"]["items"].as_array().unwrap();
    assert_eq!(items[0]["assistant"]["name"], "asst-3");
    assert!(items[1]["assistant"].is_null());
}

#[tokio::test]
#[ignore = "manual paired Axum route benchmark"]
async fn benchmark_assistant_identity() {
    let (db, app) = fixture().await;
    let routes = [legacy(&db), app];
    let expected = request(&routes[0]).await;
    let mut timings = [Vec::new(), Vec::new()];
    for run in 0..23 {
        for arm in [run % 2, 1 - run % 2] {
            let start = std::time::Instant::now();
            let actual = request(&routes[arm]).await;
            let elapsed = start.elapsed().as_micros();
            assert_eq!(actual, expected);
            if run >= 2 {
                timings[arm].push(elapsed);
            }
        }
    }
    let quantiles = timings.map(|mut samples| {
        samples.sort_unstable();
        (samples[10], samples[19])
    });
    eprintln!("GET conversations, per-row fixture / batched route (p50,p95 us): {quantiles:?}");
}
