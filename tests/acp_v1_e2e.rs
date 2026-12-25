mod common;

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::schema as v1;
use agent_client_protocol::{on_receive_notification, on_receive_request, Client, UntypedMessage};
use agent_client_protocol_http::HttpClient;
use common::start_test_stack;
use ragents_acp::{
    build_http_router, build_v1_agent, BridgeConfig, HttpGatewayConfig, SchedulingStrategy,
};
use ragents_protocol::{DefaultPermissionDecision, SessionId};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn test_acp_v1_full_lifecycle_streaming_tools_permissions_and_ext() {
    let ws = tempfile::tempdir().unwrap();
    let ext_dir = tempfile::tempdir().unwrap();
    let ws_file = ws.path().join("acp_out.txt");
    let outside_file = ext_dir.path().join("secret_note.txt");
    std::fs::write(&outside_file, "outside secret ok").unwrap();

    let (server_url, raw_client, d_cancel, s_cancel, _stack_tmp) =
        start_test_stack(None, ws_file.clone(), outside_file).await;

    let bridge_cfg = BridgeConfig {
        server_url,
        scheduling: SchedulingStrategy::Pinned,
        node_id: Some("acp-node-1".to_string()),
        ..BridgeConfig::default()
    };

    let updates: Arc<Mutex<Vec<v1::SessionNotification>>> = Arc::new(Mutex::new(Vec::new()));
    let perm_requests: Arc<Mutex<Vec<v1::RequestPermissionRequest>>> =
        Arc::new(Mutex::new(Vec::new()));

    let updates_store = updates.clone();
    let updates_rx = updates.clone();
    let perms_store = perm_requests.clone();
    let perms_rx = perm_requests.clone();

    Client
        .v1()
        .on_receive_notification(
            async move |notif: v1::SessionNotification, _cx| {
                updates_store.lock().unwrap().push(notif);
                Ok(())
            },
            on_receive_notification!(),
        )
        .on_receive_request(
            async move |perm_req: v1::RequestPermissionRequest, responder, _cx| {
                perms_store.lock().unwrap().push(perm_req.clone());
                let opt_id = perm_req
                    .options
                    .iter()
                    .find(|o| o.option_id.0.as_ref() == "allow_session")
                    .map(|o| o.option_id.clone())
                    .unwrap_or_else(|| perm_req.options[0].option_id.clone());
                responder.respond(v1::RequestPermissionResponse::new(
                    v1::RequestPermissionOutcome::Selected(v1::SelectedPermissionOutcome::new(
                        opt_id,
                    )),
                ))
            },
            on_receive_request!(),
        )
        .connect_with(build_v1_agent(bridge_cfg), async move |cx| {
            // 1. Initialize with full client capabilities
            let init = cx
                .send_request(
                    v1::InitializeRequest::new(ProtocolVersion::V1).client_capabilities(
                        v1::ClientCapabilities::new().session(
                            v1::ClientSessionCapabilities::new()
                                .compaction(v1::CompactionCapabilities::new())
                                .notices(v1::NoticeCapabilities::new())
                                .token_usage(v1::TokenUsageCapabilities::new()),
                        ),
                    ),
                )
                .block_task()
                .await?;
            assert_eq!(init.protocol_version, ProtocolVersion::V1);
            let caps = &init.agent_capabilities;
            assert!(caps.load_session);
            assert!(caps.prompt_capabilities.image);
            assert!(caps.session_capabilities.list.is_some());
            assert!(caps.session_capabilities.fork.is_some());
            assert!(caps.session_capabilities.archive.is_some());
            assert!(caps.session_capabilities.status.is_some());
            assert!(caps.session_capabilities.options.is_some());
            assert!(caps.session_capabilities.title.is_some());
            assert!(caps.session_capabilities.resume.is_some());
            assert!(caps.session_capabilities.close.is_some());

            // 2. session/options before creating a session
            let opts = cx
                .send_request(v1::SessionOptionsRequest::new(ws.path()))
                .block_task()
                .await?;
            assert!(opts.modes.is_some());
            let cfg_opts = opts.config_options.unwrap();
            assert!(cfg_opts.iter().any(|o| o.id.0.as_ref() == "model"));
            assert!(cfg_opts
                .iter()
                .any(|o| o.id.0.as_ref() == "reasoning_effort"));
            assert!(cfg_opts.iter().any(|o| o.id.0.as_ref() == "queue_mode"));
            assert!(cfg_opts.iter().any(|o| o.id.0.as_ref() == "deny_on_ask"));

            // 3. session/new with additionalDirectories + systemPrompt(Append)
            let new_resp = cx
                .send_request(
                    v1::NewSessionRequest::new(ws.path())
                        .additional_directories(vec![ws.path().to_path_buf()])
                        .system_prompt(v1::SystemPrompt::new(vec![v1::ContentBlock::Text(
                            v1::TextContent::new("Always reply concisely."),
                        )])),
                )
                .block_task()
                .await?;
            let sid = new_resp.session_id.clone();

            // 4. session/set_title + session/list + session/status
            let title_resp = cx
                .send_request(v1::SetSessionTitleRequest::new(
                    sid.clone(),
                    "  ACP Integration Session  ",
                ))
                .block_task()
                .await?;
            assert_eq!(title_resp.title, "ACP Integration Session");

            let list_resp = cx
                .send_request(v1::ListSessionsRequest::new().cwd(ws.path().to_path_buf()))
                .block_task()
                .await?;
            assert_eq!(list_resp.sessions.len(), 1);
            assert_eq!(
                list_resp.sessions[0].title.as_deref(),
                Some("ACP Integration Session")
            );
            assert_eq!(list_resp.sessions[0].archived, Some(false));

            let status_resp = cx
                .send_request(v1::SessionStatusRequest::new(sid.clone()))
                .block_task()
                .await?;
            assert_eq!(status_resp.status, v1::SessionStatus::Open);

            // 5. Mode switching (`plan` denies write/cmd; `code` restores) & ConfigOption updates
            cx.send_request(v1::SetSessionModeRequest::new(sid.clone(), "plan"))
                .block_task()
                .await?;
            let sess_in_plan = raw_client
                .get_session(&SessionId::new(sid.0.as_ref()))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                sess_in_plan
                    .mut_spec
                    .permissions
                    .file_write
                    .as_ref()
                    .and_then(|r| r.default),
                Some(DefaultPermissionDecision::Deny)
            );
            cx.send_request(v1::SetSessionModeRequest::new(sid.clone(), "code"))
                .block_task()
                .await?;

            let cfg_set = cx
                .send_request(v1::SetSessionConfigOptionRequest::new(
                    sid.clone(),
                    "model",
                    v1::SessionConfigValueId::new("gpt-4.1-mini"),
                ))
                .block_task()
                .await?;
            assert!(cfg_set
                .config_options
                .iter()
                .any(|o| o.id.0.as_ref() == "model"));

            // 5b. Multimodal prompt + config options (reasoning_effort, deny_on_ask)
            cx.send_request(v1::SetSessionConfigOptionRequest::new(
                sid.clone(),
                "reasoning_effort",
                v1::SessionConfigValueId::new("high"),
            ))
            .block_task()
            .await?;
            cx.send_request(v1::SetSessionConfigOptionRequest::new(
                sid.clone(),
                "deny_on_ask",
                v1::SessionConfigOptionValue::Boolean { value: false },
            ))
            .block_task()
            .await?;
            let mm_resp = cx
                .send_request(v1::PromptRequest::new(
                    sid.clone(),
                    vec![
                        v1::ContentBlock::Text(v1::TextContent::new("multimodal check")),
                        v1::ContentBlock::ResourceLink(v1::ResourceLink::new(
                            "note",
                            "file:///tmp/note.md",
                        )),
                    ],
                ))
                .block_task()
                .await?;
            assert_eq!(mm_resp.stop_reason, v1::StopReason::EndTurn);

            // 6. Full prompt turn with real WASM file_editor write + interactive external read permission
            let prompt_resp = cx
                .send_request(v1::PromptRequest::new(
                    sid.clone(),
                    vec![v1::ContentBlock::Text(v1::TextContent::new(
                        "Please write and read external file",
                    ))],
                ))
                .block_task()
                .await?;
            assert_eq!(prompt_resp.stop_reason, v1::StopReason::EndTurn);
            assert_eq!(
                std::fs::read_to_string(&ws_file).unwrap(),
                "hello from acp\n"
            );
            assert!(
                !perms_rx.lock().unwrap().is_empty(),
                "expected interactive ACP session/request_permission for external read"
            );

            {
                let upds = updates_rx.lock().unwrap();
                assert!(upds
                    .iter()
                    .any(|u| matches!(u.update, v1::SessionUpdate::AgentThoughtChunk(_))));
                assert!(upds.iter().any(|u| matches!(
                    u.update,
                    v1::SessionUpdate::ToolCall(ref tc) if tc.kind == v1::ToolKind::Edit
                )));
                assert!(upds.iter().any(|u| matches!(
                    u.update,
                    v1::SessionUpdate::ToolCallUpdate(ref tcu)
                        if tcu.fields.status == Some(v1::ToolCallStatus::Completed)
                )));
                assert!(upds
                    .iter()
                    .any(|u| matches!(u.update, v1::SessionUpdate::UsageUpdate(_))));
                assert!(upds
                    .iter()
                    .any(|u| matches!(u.update, v1::SessionUpdate::TokenUsage(_))));
            }

            // 7. Slash commands (/help, /nodes, /queues, /cluster)
            for slash in ["/help", "/nodes", "/queues", "/cluster"] {
                let slash_resp = cx
                    .send_request(v1::PromptRequest::new(
                        sid.clone(),
                        vec![v1::ContentBlock::Text(v1::TextContent::new(slash))],
                    ))
                    .block_task()
                    .await?;
                assert_eq!(slash_resp.stop_reason, v1::StopReason::EndTurn);
            }

            // 8. Custom _ragents/* extension methods
            let ext_cluster = cx
                .send_request(
                    UntypedMessage::new("_ragents/cluster/get", serde_json::json!({})).unwrap(),
                )
                .block_task()
                .await?;
            assert_eq!(ext_cluster["metadata"]["id"], "cluster");
            let ext_nodes = cx
                .send_request(
                    UntypedMessage::new("_ragents/nodes/list", serde_json::json!({})).unwrap(),
                )
                .block_task()
                .await?;
            assert_eq!(ext_nodes.as_array().unwrap().len(), 1);
            let ext_ctx = cx
                .send_request(
                    UntypedMessage::new(
                        "_ragents/session/context",
                        serde_json::json!({ "session_id": sid.0.as_ref() }),
                    )
                    .unwrap(),
                )
                .block_task()
                .await?;
            assert!(!ext_ctx["effective_items"].as_array().unwrap().is_empty());

            // 9. Fork & Resume & Load replay & Archive & Unarchive & Close
            let fork_resp = cx
                .send_request(v1::ForkSessionRequest::new(sid.clone(), ws.path()))
                .block_task()
                .await?;
            let fork_id = fork_resp.session_id;

            let resume_resp = cx
                .send_request(v1::ResumeSessionRequest::new(fork_id.clone(), ws.path()))
                .block_task()
                .await?;
            assert!(resume_resp.modes.is_some());

            updates_rx.lock().unwrap().clear();
            let _load_resp = cx
                .send_request(v1::LoadSessionRequest::new(fork_id.clone(), ws.path()))
                .block_task()
                .await?;
            {
                let replayed = updates_rx.lock().unwrap();
                assert!(replayed
                    .iter()
                    .any(|u| matches!(u.update, v1::SessionUpdate::UserMessageChunk(_))));
                assert!(replayed
                    .iter()
                    .any(|u| matches!(u.update, v1::SessionUpdate::ToolCall(_))));
                assert!(replayed
                    .iter()
                    .any(|u| matches!(u.update, v1::SessionUpdate::AgentMessageChunk(_))));
            }

            cx.send_request(v1::ArchiveSessionRequest::new(fork_id.clone()))
                .block_task()
                .await?;
            let archived_list = cx
                .send_request(
                    v1::ListSessionsRequest::new().archived(v1::SessionArchiveFilter::Only),
                )
                .block_task()
                .await?;
            assert!(archived_list
                .sessions
                .iter()
                .any(|s| s.session_id == fork_id && s.archived == Some(true)));

            cx.send_request(v1::UnarchiveSessionRequest::new(fork_id.clone()))
                .block_task()
                .await?;
            cx.send_request(v1::CloseSessionRequest::new(sid.clone()))
                .block_task()
                .await?;
            cx.send_request(v1::CloseSessionRequest::new(fork_id))
                .block_task()
                .await?;
            Ok(())
        })
        .await
        .unwrap();

    d_cancel.cancel();
    s_cancel.cancel();
}

#[tokio::test]
async fn test_acp_v1_prompt_cancellation_unblocks_permission_and_stops_turn() {
    let ws = tempfile::tempdir().unwrap();
    let ext_dir = tempfile::tempdir().unwrap();
    let ws_file = ws.path().join("unused.txt");
    let outside_file = ext_dir.path().join("blocked.txt");
    std::fs::write(&outside_file, "blocked").unwrap();

    let (server_url, _raw_client, d_cancel, s_cancel, _stack_tmp) =
        start_test_stack(None, ws_file, outside_file).await;

    let bridge_cfg = BridgeConfig {
        server_url,
        scheduling: SchedulingStrategy::Pinned,
        node_id: Some("acp-node-1".to_string()),
        ..BridgeConfig::default()
    };

    let (perm_seen_tx, perm_seen_rx) = tokio::sync::oneshot::channel::<()>();
    let perm_seen_tx = Arc::new(Mutex::new(Some(perm_seen_tx)));
    let held_responders: Arc<
        Mutex<Vec<agent_client_protocol::v1::Responder<v1::RequestPermissionResponse>>>,
    > = Arc::new(Mutex::new(Vec::new()));
    let held_store = held_responders.clone();
    let held_clone = held_responders.clone();

    Client
        .v1()
        .on_receive_request(
            async move |_perm_req: v1::RequestPermissionRequest, responder, _cx| {
                held_store.lock().unwrap().push(responder);
                if let Some(tx) = perm_seen_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                Ok(())
            },
            on_receive_request!(),
        )
        .connect_with(build_v1_agent(bridge_cfg), async move |cx| {
            cx.send_request(v1::InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let new_resp = cx
                .send_request(v1::NewSessionRequest::new(ws.path()))
                .block_task()
                .await?;
            let sid = new_resp.session_id;

            let prompt_fut = cx
                .send_request(v1::PromptRequest::new(
                    sid.clone(),
                    vec![v1::ContentBlock::Text(v1::TextContent::new(
                        "Please trigger external read",
                    ))],
                ))
                .block_task();

            let cx_cancel = cx.clone();
            let sid_cancel = sid.clone();
            tokio::spawn(async move {
                let _ = perm_seen_rx.await;
                let _ = cx_cancel.send_notification(v1::CancelNotification::new(sid_cancel));
            });

            let resp = prompt_fut.await?;
            assert_eq!(resp.stop_reason, v1::StopReason::Cancelled);

            for r in held_clone.lock().unwrap().drain(..) {
                let _ = r.respond(v1::RequestPermissionResponse::new(
                    v1::RequestPermissionOutcome::Cancelled,
                ));
            }
            Ok(())
        })
        .await
        .unwrap();

    d_cancel.cancel();
    s_cancel.cancel();
}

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
async fn test_acp_v1_plan_mode_persists_base_permissions_across_reconnect() {
    let ws = tempfile::tempdir().unwrap();
    let ext_dir = tempfile::tempdir().unwrap();
    let (server_url, raw_client, d_cancel, s_cancel, _stack_tmp) = start_test_stack(
        None,
        ws.path().join("plan_reconnect.txt"),
        ext_dir.path().join("ext.txt"),
    )
    .await;

    let bridge_cfg = BridgeConfig {
        server_url,
        scheduling: SchedulingStrategy::Pinned,
        node_id: Some("acp-node-1".to_string()),
        ..BridgeConfig::default()
    };

    let created_sid: Arc<Mutex<Option<v1::SessionId>>> = Arc::new(Mutex::new(None));
    let created_sid_tx = created_sid.clone();
    let cfg1 = bridge_cfg.clone();
    let ws_path1 = ws.path().to_path_buf();
    let ws_path2 = ws_path1.clone();

    // Connection 1 creates session and switches to `plan` mode, then disconnects.
    Client
        .v1()
        .connect_with(build_v1_agent(cfg1), async move |cx| {
            cx.send_request(v1::InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let new_resp = cx
                .send_request(v1::NewSessionRequest::new(&ws_path1))
                .block_task()
                .await?;
            cx.send_request(v1::SetSessionModeRequest::new(
                new_resp.session_id.clone(),
                "plan",
            ))
            .block_task()
            .await?;
            *created_sid_tx.lock().unwrap() = Some(new_resp.session_id);
            Ok(())
        })
        .await
        .unwrap();

    let sid = created_sid.lock().unwrap().clone().unwrap();
    let mid = raw_client
        .get_session(&SessionId::new(sid.0.as_ref()))
        .await
        .unwrap()
        .unwrap();
    assert!(mid
        .metadata
        .annotations
        .contains_key("acp.base_permissions"));

    // Connection 2 has a completely empty in-memory SessionSlot map; switches back to `code`.
    Client
        .v1()
        .connect_with(build_v1_agent(bridge_cfg), async move |cx| {
            cx.send_request(v1::InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let resumed = cx
                .send_request(v1::ResumeSessionRequest::new(sid.clone(), &ws_path2))
                .block_task()
                .await?;
            assert_eq!(resumed.modes.unwrap().current_mode_id.0.as_ref(), "plan");
            cx.send_request(v1::SetSessionModeRequest::new(sid, "code"))
                .block_task()
                .await?;
            Ok(())
        })
        .await
        .unwrap();

    let restored_sid = created_sid.lock().unwrap().as_ref().unwrap().0.to_string();
    let restored = raw_client
        .get_session(&SessionId::new(restored_sid))
        .await
        .unwrap()
        .unwrap();
    assert!(restored.mut_spec.permissions.file_write.is_none());
    assert!(restored.mut_spec.permissions.command_work_dir.is_none());
    assert!(!restored
        .metadata
        .annotations
        .contains_key("acp.base_permissions"));

    d_cancel.cancel();
    s_cancel.cancel();
}
