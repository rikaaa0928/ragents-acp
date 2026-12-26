mod common;

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::schema as v1;
use agent_client_protocol::{on_receive_notification, Client};
use agent_client_protocol_http::HttpClient;
use common::{start_test_stack, start_test_stack_ex};
use ragents_acp::{
    build_http_router, build_v1_agent, BridgeConfig, HttpGatewayConfig, SchedulingStrategy,
};
use ragents_protocol::SessionId;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn test_acp_v1_http_sse_gateway_with_bearer_and_acp_authenticate() {
    let ws = tempfile::tempdir().unwrap();
    let ext_dir = tempfile::tempdir().unwrap();
    let ws_file = ws.path().join("http.txt");
    let outside_file = ext_dir.path().join("ext.txt");
    std::fs::write(&outside_file, "ext").unwrap();

    let (server_url, _raw_client, d_cancel, s_cancel, _stack_tmp) =
        start_test_stack(Some("ragents-secret"), ws_file, outside_file).await;

    let bridge_cfg = BridgeConfig {
        server_url,
        auth_token: None,
        require_auth: true,
        scheduling: SchedulingStrategy::Floating,
        ..BridgeConfig::default()
    };
    let http_cfg = HttpGatewayConfig {
        gateway_token: Some("gw-secret".to_string()),
        ..HttpGatewayConfig::default()
    };

    let router = build_http_router(bridge_cfg, http_cfg).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let http_cancel = CancellationToken::new();
    let http_cancel_clone = http_cancel.clone();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                http_cancel_clone.cancelled().await;
            })
            .await;
    });

    let raw_http = reqwest::Client::new();
    let health = raw_http
        .get(format!("http://{addr}/health"))
        .send()
        .await
        .unwrap();
    assert_eq!(health.status(), reqwest::StatusCode::OK);
    let unauth = raw_http
        .post(format!("http://{addr}/acp"))
        .json(&serde_json::json!({"jsonrpc":"2.0","id":1,"method":"initialize"}))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), reqwest::StatusCode::UNAUTHORIZED);

    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(
        reqwest::header::AUTHORIZATION,
        reqwest::header::HeaderValue::from_static("Bearer gw-secret"),
    );
    let transport = HttpClient::builder(format!("http://{addr}"))
        .configure_http(|b| b.default_headers(headers))
        .build()
        .unwrap();

    let chunks: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let chunks_store = chunks.clone();
    let chunks_rx = chunks.clone();

    Client
        .v1()
        .on_receive_notification(
            async move |notif: v1::SessionNotification, _cx| {
                if let v1::SessionUpdate::AgentMessageChunk(chunk) = notif.update {
                    if let v1::ContentBlock::Text(t) = chunk.content {
                        chunks_store.lock().unwrap().push(t.text);
                    }
                }
                Ok(())
            },
            on_receive_notification!(),
        )
        .connect_with(transport, async move |cx| {
            let init = cx
                .send_request(v1::InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            assert!(!init.auth_methods.is_empty());

            let err = cx
                .send_request(v1::NewSessionRequest::new(ws.path()))
                .block_task()
                .await
                .unwrap_err();
            assert_eq!(err.code, agent_client_protocol::ErrorCode::AUTH_REQUIRED);

            let mut meta = serde_json::Map::new();
            meta.insert(
                "token".to_string(),
                serde_json::Value::String("ragents-secret".to_string()),
            );
            cx.send_request(v1::AuthenticateRequest::new("bearer-token").meta(meta))
                .block_task()
                .await?;

            let st = cx
                .send_request(v1::AuthStatusRequest::new())
                .block_task()
                .await?;
            assert_eq!(st.state, v1::AuthState::Authenticated);

            let created = cx
                .send_request(v1::NewSessionRequest::new(ws.path()))
                .block_task()
                .await?;
            let resp = cx
                .send_request(v1::PromptRequest::new(
                    created.session_id,
                    vec![v1::ContentBlock::Text(v1::TextContent::new(
                        "hello over http acp",
                    ))],
                ))
                .block_task()
                .await?;
            assert_eq!(resp.stop_reason, v1::StopReason::EndTurn);
            assert!(chunks_rx
                .lock()
                .unwrap()
                .join("")
                .contains("ACP echo: hello over http acp"));
            Ok(())
        })
        .await
        .unwrap();

    http_cancel.cancel();
    d_cancel.cancel();
    s_cancel.cancel();
}

#[tokio::test]
async fn test_acp_v1_websocket_gateway() {
    let ws = tempfile::tempdir().unwrap();
    let ext_dir = tempfile::tempdir().unwrap();
    let (server_url, _raw_client, d_cancel, s_cancel, _stack_tmp) = start_test_stack(
        None,
        ws.path().join("ws.txt"),
        ext_dir.path().join("ext.txt"),
    )
    .await;

    let bridge_cfg = BridgeConfig {
        server_url,
        scheduling: SchedulingStrategy::Floating,
        ..BridgeConfig::default()
    };
    let router = build_http_router(bridge_cfg, HttpGatewayConfig::default()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let ws_cancel = CancellationToken::new();
    let ws_cancel_clone = ws_cancel.clone();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                ws_cancel_clone.cancelled().await;
            })
            .await;
    });

    let transport = HttpClient::new(format!("ws://{addr}")).unwrap();
    let chunks: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let chunks_store = chunks.clone();
    let chunks_rx = chunks.clone();

    Client
        .v1()
        .on_receive_notification(
            async move |notif: v1::SessionNotification, _cx| {
                if let v1::SessionUpdate::AgentMessageChunk(chunk) = notif.update {
                    if let v1::ContentBlock::Text(t) = chunk.content {
                        chunks_store.lock().unwrap().push(t.text);
                    }
                }
                Ok(())
            },
            on_receive_notification!(),
        )
        .connect_with(transport, async move |cx| {
            cx.send_request(v1::InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let created = cx
                .send_request(v1::NewSessionRequest::new(ws.path()))
                .block_task()
                .await?;
            let resp = cx
                .send_request(v1::PromptRequest::new(
                    created.session_id,
                    vec![v1::ContentBlock::Text(v1::TextContent::new(
                        "hello over websocket acp",
                    ))],
                ))
                .block_task()
                .await?;
            assert_eq!(resp.stop_reason, v1::StopReason::EndTurn);
            assert!(chunks_rx
                .lock()
                .unwrap()
                .join("")
                .contains("ACP echo: hello over websocket acp"));
            Ok(())
        })
        .await
        .unwrap();

    ws_cancel.cancel();
    d_cancel.cancel();
    s_cancel.cancel();
}

#[tokio::test]
async fn test_acp_v1_compaction_keeps_stable_external_session_id() {
    let ws = tempfile::tempdir().unwrap();
    let ext_dir = tempfile::tempdir().unwrap();
    let (server_url, raw_client, d_cancel, s_cancel, _stack_tmp) = start_test_stack_ex(
        None,
        ws.path().join("compact_out.txt"),
        ext_dir.path().join("ext.txt"),
        true,
    )
    .await;

    let bridge_cfg = BridgeConfig {
        server_url,
        scheduling: SchedulingStrategy::Pinned,
        node_id: Some("acp-node-1".to_string()),
        ..BridgeConfig::default()
    };

    let root_sid_cell: Arc<Mutex<Option<v1::SessionId>>> = Arc::new(Mutex::new(None));
    let root_sid_tx = root_sid_cell.clone();
    let compaction_updates: Arc<Mutex<Vec<v1::CompactionUpdate>>> =
        Arc::new(Mutex::new(Vec::new()));
    let comp_store = compaction_updates.clone();
    let cfg1 = bridge_cfg.clone();
    let ws_path1 = ws.path().to_path_buf();
    let ws_path2 = ws_path1.clone();

    Client
        .v1()
        .on_receive_notification(
            async move |notif: v1::SessionNotification, _cx| {
                if let v1::SessionUpdate::CompactionUpdate(cu) = notif.update {
                    comp_store.lock().unwrap().push(cu);
                }
                Ok(())
            },
            on_receive_notification!(),
        )
        .connect_with(build_v1_agent(cfg1), async move |cx| {
            cx.send_request(
                v1::InitializeRequest::new(ProtocolVersion::V1).client_capabilities(
                    v1::ClientCapabilities::new().session(
                        v1::ClientSessionCapabilities::new()
                            .compaction(v1::CompactionCapabilities::new()),
                    ),
                ),
            )
            .block_task()
            .await?;

            let created = cx
                .send_request(v1::NewSessionRequest::new(&ws_path1))
                .block_task()
                .await?;
            let sid = created.session_id;
            *root_sid_tx.lock().unwrap() = Some(sid.clone());

            cx.send_request(v1::SetSessionTitleRequest::new(
                sid.clone(),
                "Compacted Stable Session",
            ))
            .block_task()
            .await?;

            let resp = cx
                .send_request(v1::PromptRequest::new(
                    sid,
                    vec![v1::ContentBlock::Text(v1::TextContent::new(
                        "Please trigger compaction now",
                    ))],
                ))
                .block_task()
                .await?;
            assert_eq!(resp.stop_reason, v1::StopReason::EndTurn);
            Ok(())
        })
        .await
        .unwrap();

    assert!(
        !compaction_updates.lock().unwrap().is_empty(),
        "expected CompactionUpdate notification during prompt"
    );

    let root_sid = root_sid_cell.lock().unwrap().clone().unwrap();
    let root_backend = raw_client
        .get_session(&SessionId::new(root_sid.0.as_ref()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        root_backend.status.phase,
        ragents_protocol::SessionPhase::Closed
    );
    let tail_id = root_backend
        .status
        .compaction
        .continued_in_session_id
        .expect("compaction must set continued_in_session_id");
    assert_ne!(tail_id.as_str(), root_sid.0.as_ref());

    Client
        .v1()
        .connect_with(build_v1_agent(bridge_cfg), async move |cx| {
            cx.send_request(v1::InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;

            let list_resp = cx
                .send_request(v1::ListSessionsRequest::new().cwd(ws_path2.clone()))
                .block_task()
                .await?;
            assert_eq!(list_resp.sessions.len(), 1);
            assert_eq!(list_resp.sessions[0].session_id, root_sid);
            assert_eq!(
                list_resp.sessions[0].title.as_deref(),
                Some("Compacted Stable Session")
            );

            cx.send_request(v1::LoadSessionRequest::new(root_sid.clone(), &ws_path2))
                .block_task()
                .await?;

            let follow_up = cx
                .send_request(v1::PromptRequest::new(
                    root_sid.clone(),
                    vec![v1::ContentBlock::Text(v1::TextContent::new(
                        "follow-up after compaction",
                    ))],
                ))
                .block_task()
                .await?;
            assert_eq!(follow_up.stop_reason, v1::StopReason::EndTurn);

            let forked = cx
                .send_request(v1::ForkSessionRequest::new(root_sid.clone(), &ws_path2))
                .block_task()
                .await?;
            assert_ne!(forked.session_id, root_sid);
            assert_ne!(forked.session_id.0.as_ref(), tail_id.as_str());

            let list_after_fork = cx
                .send_request(v1::ListSessionsRequest::new().cwd(ws_path2))
                .block_task()
                .await?;
            assert_eq!(list_after_fork.sessions.len(), 2);
            assert!(list_after_fork
                .sessions
                .iter()
                .any(|s| s.session_id == root_sid));
            assert!(list_after_fork
                .sessions
                .iter()
                .any(|s| s.session_id == forked.session_id));
            Ok(())
        })
        .await
        .unwrap();

    d_cancel.cancel();
    s_cancel.cancel();
}
