//! Exercise the real Codex reader with interleaved, abbreviated notifications.
//! Wire fields verified against Codex 0.180.0 app-server generate-json-schema
//! --experimental: ServerNotification.json, ServerRequest.json, ClientRequest.json,
//! v2/ThreadStartedNotification.json.

use aionui_session::testing::FakeAgentIo;
use aionui_session::{CancelTarget, CodexSessionBackend, Command, SessionBackend, SessionEvent, SubagentStatus};
use futures_util::StreamExt;
use std::time::Duration;

/// Subscribe before releasing the frames, then drain through EOF. A count of
/// one terminal alone would also pass when the child stole the parent's finish.
async fn replay(resume: Option<&str>, lines: &[&str]) -> Vec<String> {
    let io = FakeAgentIo::new(Vec::new(), None).with_gated_tail(format!("{}\n", lines.join("\n")).into_bytes());
    let release = io.stdout_releaser();
    io.release_exit();
    let backend = CodexSessionBackend::build_with_io("conversation", Box::new(io)).await;
    if let Some(id) = resume {
        backend.seed_thread_binding_for_test(id).await;
    }
    backend.mark_turn_in_flight_for_test();
    let mut events = backend.events();
    release();
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut trace = Vec::new();
        loop {
            match events.next().await.expect("reader event").event {
                SessionEvent::BackendBound {
                    backend_session_id: Some(id),
                } => trace.push(format!("thread {id}")),
                SessionEvent::BackendTurnBound { backend_turn_id } => trace.push(format!("turn {backend_turn_id}")),
                SessionEvent::MessageDelta { text, .. } => trace.push(text),
                SessionEvent::TurnResult { is_error: false, .. } => trace.push("finish".into()),
                SessionEvent::TurnResult { result_text, .. } => trace.push(format!("error {result_text}")),
                SessionEvent::SubagentUpdate {
                    r#ref: child,
                    parent_ref: Some(parent),
                    status: SubagentStatus::Completed,
                    ..
                } => trace.push(format!("roster {parent}/{child}")),
                SessionEvent::Permission { request_id, .. } => trace.push(format!("request {request_id}")),
                SessionEvent::PermissionResolved { request_id, .. } => trace.push(format!("resolved {request_id}")),
                SessionEvent::ToolOutputDelta { text, .. } => trace.push(format!("tool {text}")),
                SessionEvent::Detached { .. } => break trace,
                _ => {}
            }
        }
    })
    .await
    .expect("reader must drain through EOF")
}

#[tokio::test]
async fn child_completion_cannot_split_the_reply_or_steal_the_next_turn() {
    let trace = replay(None, &[
        r#"{"method":"thread/started","params":{"thread":{"id":"main","forkedFromId":"prior"}}}"#,
        r#"{"method":"turn/started","params":{"threadId":"main","turn":{"id":"one"}}}"#,
        r#"{"method":"item/agentMessage/delta","params":{"threadId":"main","turnId":"one","itemId":"m","delta":"before"}}"#,
        r#"{"method":"thread/started","params":{"thread":{"id":"worker","parentThreadId":"main"}}}"#,
        r#"{"method":"turn/started","params":{"threadId":"worker","turn":{"id":"child"}}}"#,
        r#"{"method":"item/agentMessage/delta","params":{"threadId":"worker","turnId":"child","itemId":"c","delta":"child reply"}}"#,
        r#"{"method":"item/commandExecution/outputDelta","params":{"threadId":"worker","turnId":"child","itemId":"cmd","delta":"child output"}}"#,
        r#"{"method":"thread/status/changed","params":{"threadId":"worker","status":{"type":"idle"}}}"#,
        r#"{"method":"turn/completed","params":{"threadId":"worker","turn":{"id":"child","status":"completed"}}}"#,
        r#"{"method":"item/completed","params":{"threadId":"main","turnId":"one","item":{"id":"spawn","type":"collabAgentToolCall","senderThreadId":"main","agentsStates":{"worker":{"status":"completed"}}}}}"#,
        r#"{"method":"item/agentMessage/delta","params":{"threadId":"main","turnId":"one","itemId":"m","delta":"after"}}"#,
        r#"{"method":"turn/completed","params":{"threadId":"main","turn":{"id":"one","status":"completed"}}}"#,
        r#"{"method":"turn/started","params":{"threadId":"main","turn":{"id":"two"}}}"#,
        r#"{"method":"turn/completed","params":{"threadId":"worker","turn":{"id":"child","status":"failed"}}}"#,
        r#"{"method":"item/agentMessage/delta","params":{"threadId":"main","turnId":"two","itemId":"n","delta":"next"}}"#,
        r#"{"method":"turn/completed","params":{"threadId":"main","turn":{"id":"two","status":"completed"}}}"#,
    ]).await;
    assert_eq!(
        trace,
        [
            "thread main",
            "turn one",
            "before",
            "roster main/worker",
            "after",
            "finish",
            "turn two",
            "next",
            "finish"
        ]
    );
}

#[tokio::test]
async fn resumed_parent_keeps_approvals_and_its_own_error() {
    let trace = replay(Some("main"), &[
        r#"{"method":"thread/started","params":{"thread":{"id":"other"}}}"#,
        r#"{"method":"turn/started","params":{"threadId":"main","turn":{"id":"one"}}}"#,
        r#"{"id":7,"method":"item/commandExecution/requestApproval","params":{"threadId":"other","turnId":"c","itemId":"cmd","command":"echo ok"}}"#,
        r#"{"method":"serverRequest/resolved","params":{"threadId":"other","requestId":7}}"#,
        r#"{"method":"error","params":{"threadId":"other","turnId":"c","willRetry":false,"error":{"message":"child failed"}}}"#,
        r#"{"method":"item/agentMessage/delta","params":{"threadId":"main","turnId":"one","itemId":"m","delta":"still working"}}"#,
        r#"{"method":"turn/completed","params":{"threadId":"main","turn":{"id":"one","status":"failed","error":{"message":"parent failed"}}}}"#,
    ]).await;
    assert_eq!(
        trace,
        [
            "thread main",
            "turn one",
            "request 7",
            "resolved 7",
            "still working",
            "error parent failed"
        ]
    );
}

#[tokio::test]
async fn early_child_cannot_claim_an_unbound_session() {
    let trace = replay(
        None,
        &[
            r#"{"method":"thread/started","params":{"thread":{"id":"review","source":{"subAgent":"review"}}}}"#,
            r#"{"method":"thread/started","params":{"thread":{"id":"child","parentThreadId":"main"}}}"#,
            r#"{"method":"turn/started","params":{"threadId":"child","turn":{"id":"c"}}}"#,
            r#"{"method":"thread/started","params":{"thread":{"id":"main"}}}"#,
            r#"{"method":"turn/started","params":{"threadId":"main","turn":{"id":"one"}}}"#,
            r#"{"method":"thread/status/changed","params":{"threadId":"child","status":{"type":"systemError"}}}"#,
        ],
    )
    .await;
    assert_eq!(
        trace,
        ["thread main", "turn one"],
        "a child status must not arm a parent error at EOF"
    );
}

#[tokio::test]
async fn cancel_still_targets_the_parent_after_a_burst_of_child_output() {
    let mut frames = vec![
        r#"{"method":"thread/started","params":{"thread":{"id":"main"}}}"#,
        r#"{"method":"turn/started","params":{"threadId":"main","turn":{"id":"one"}}}"#,
        r#"{"method":"thread/started","params":{"thread":{"id":"worker","parentThreadId":"main"}}}"#,
        r#"{"method":"turn/started","params":{"threadId":"worker","turn":{"id":"child"}}}"#,
    ];
    frames.extend(std::iter::repeat_n(
        r#"{"method":"item/commandExecution/outputDelta","params":{"threadId":"worker","turnId":"child","itemId":"cmd","delta":"output"}}"#,
        2048,
    ));
    frames.push(
        r#"{"method":"turn/completed","params":{"threadId":"worker","turn":{"id":"child","status":"completed"}}}"#,
    );
    frames.push(r#"{"method":"item/agentMessage/delta","params":{"threadId":"main","turnId":"one","itemId":"m","delta":"continuing"}}"#);
    // Hold EOF until after cancel so it cannot clear the in-flight turn.
    let io = FakeAgentIo::never_exits(Vec::new())
        .with_gated_segments(vec![format!("{}\n", frames.join("\n")).into_bytes(), Vec::new()]);
    let release = io.segment_releaser();
    let written = io.captured_stdin();
    let backend = CodexSessionBackend::build_with_io("conversation", Box::new(io)).await;
    backend.mark_turn_in_flight_for_test();
    let mut events = backend.events();
    release();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match events.next().await.unwrap().event {
                SessionEvent::MessageDelta { text, .. } if text == "continuing" => break,
                SessionEvent::TurnResult { .. } | SessionEvent::ToolOutputDelta { .. } => panic!("child leaked"),
                _ => {}
            }
        }
        backend
            .dispatch(Command::Cancel {
                target: CancelTarget::Turn,
            })
            .await
            .unwrap();
        loop {
            let bytes = written.lock().await.clone();
            if bytes.ends_with(b"\n") {
                let frame: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(frame["method"], "turn/interrupt");
                assert_eq!(frame["params"], serde_json::json!({"threadId":"main","turnId":"one"}));
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("parent must remain cancellable");
}
