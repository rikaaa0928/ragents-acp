mod common;

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::schema as v1;
use agent_client_protocol::{on_receive_notification, on_receive_request, Client, Error};
use common::mcp_mock::{
    start_custom_stack, start_mock_streamable_http_mcp, write_strict_stdio_mcp_script,
    McpTestBackend,
};
use ragents_acp::{build_v1_agent, BridgeConfig, McpStdioPolicy, SchedulingStrategy};
use std::process::Command;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

#[tokio::test]
async fn test_mcp_streamable_http_json_sse_permission_and_404_recovery() {
    let seen_tools = Arc::new(Mutex::new(Vec::new()));
    let seen_tools_clone = Arc::clone(&seen_tools);
    let backend = Arc::new(McpTestBackend {
        seen_tools: Arc::clone(&seen_tools),
    });
    let (server_url, _client, d_cancel, s_cancel, stack_tmp) = start_custom_stack(backend).await;
    let (mcp_url, init_seq, mcp_cancel) = start_mock_streamable_http_mcp().await;

    let ws = stack_tmp.path().join("ws_http");
    std::fs::create_dir_all(&ws).unwrap();

    let bridge_cfg = BridgeConfig {
        server_url,
        scheduling: SchedulingStrategy::Pinned,
        node_id: Some("acp-mcp-node-1".to_string()),
        auto_allow_mcp_http: false,
        ..BridgeConfig::default()
    };

    let updates = Arc::new(Mutex::new(Vec::<v1::SessionNotification>::new()));
    let perms = Arc::new(Mutex::new(Vec::<v1::RequestPermissionRequest>::new()));
    let updates_store = Arc::clone(&updates);
    let perms_store = Arc::clone(&perms);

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
            let init = cx
                .send_request(v1::InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            assert!(init.agent_capabilities.mcp_capabilities.http);
            assert!(!init.agent_capabilities.mcp_capabilities.sse);

            let invalid_params_code = Error::invalid_params().code;
            let sse_srv = v1::McpServer::Sse(v1::McpServerSse::new(
                "legacy_sse",
                "http://127.0.0.1:9/sse",
            ));
            let sse_err = cx
                .send_request(v1::NewSessionRequest::new(&ws).mcp_servers(vec![sse_srv]))
                .block_task()
                .await
                .unwrap_err();
            assert_eq!(sse_err.code, invalid_params_code);

            let mcp_srv =
                v1::McpServer::Http(v1::McpServerHttp::new("http_mock", &mcp_url).headers(vec![
                    v1::HttpHeader::new("Authorization", "Bearer secret-mcp-tok"),
                ]));
            let new_resp = cx
                .send_request(v1::NewSessionRequest::new(&ws).mcp_servers(vec![mcp_srv.clone()]))
                .block_task()
                .await?;
            let sid = new_resp.session_id;

            let prompt_resp = cx
                .send_request(v1::PromptRequest::new(
                    sid.clone(),
                    vec![v1::ContentBlock::Text(v1::TextContent::new(
                        "test http mcp",
                    ))],
                ))
                .block_task()
                .await?;
            assert_eq!(prompt_resp.stop_reason, v1::StopReason::EndTurn);

            let turn1_tools = seen_tools_clone.lock().unwrap().clone();
            assert!(turn1_tools.contains(&"mcp__http_mock__echo_json".to_string()));
            assert!(turn1_tools.contains(&"mcp__http_mock__stream_sse".to_string()));
            assert!(turn1_tools.contains(&"mcp__http_mock__fail_tool".to_string()));

            // Verify fork + resume preserve/update mcpServers & clearing mcpServers disables acp:mcp_base
            let fork_resp = cx
                .send_request(
                    v1::ForkSessionRequest::new(sid.clone(), &ws).mcp_servers(vec![mcp_srv]),
                )
                .block_task()
                .await?;
            let _ = cx
                .send_request(v1::ResumeSessionRequest::new(
                    fork_resp.session_id.clone(),
                    &ws,
                ))
                .block_task()
                .await?;
            let plain_after_clear = cx
                .send_request(v1::PromptRequest::new(
                    fork_resp.session_id,
                    vec![v1::ContentBlock::Text(v1::TextContent::new("after clear"))],
                ))
                .block_task()
                .await?;
            assert_eq!(plain_after_clear.stop_reason, v1::StopReason::EndTurn);

            Ok::<(), Error>(())
        })
        .await
        .unwrap();

    assert!(seen_tools.lock().unwrap().is_empty());
    assert!(
        !perms.lock().unwrap().is_empty(),
        "expected interactive http_hosts permission prompt when auto_allow_mcp_http=false"
    );
    assert!(
        init_seq.load(Ordering::Relaxed) >= 2,
        "expected HTTP 404 to trigger MCP re-initialize"
    );
    let reply_text: String = updates
        .lock()
        .unwrap()
        .iter()
        .filter_map(|u| match &u.update {
            v1::SessionUpdate::AgentMessageChunk(c) => match &c.content {
                v1::ContentBlock::Text(t) => Some(t.text.clone()),
                _ => None,
            },
            _ => None,
        })
        .collect();
    assert!(
        reply_text.contains("JSON(ping-json)@http-sess-2")
            && reply_text.contains("SSE(ping-sse)@http-sess-2")
            && reply_text.contains("simulated mcp tool error"),
        "unexpected reply text: {reply_text}"
    );
    assert!(
        updates.lock().unwrap().iter().any(|u| matches!(
            &u.update,
            v1::SessionUpdate::ToolCallUpdate(tcu)
                if tcu.fields.status == Some(v1::ToolCallStatus::Failed)
        )),
        "expected isError=true MCP tool call to emit ToolCallStatus::Failed"
    );
    assert!(
        reply_text.contains("NO_MCP_TOOLS: []"),
        "expected clearing mcpServers on resume to remove MCP tools, got: {reply_text}"
    );
    assert!(
        !reply_text.contains("secret-mcp-tok"),
        "secret MCP Authorization header leaked into reply!"
    );

    mcp_cancel.cancel();
    d_cancel.cancel();
    s_cancel.cancel();
}

#[tokio::test]
async fn test_mcp_stdio_bridge_multi_turn_floating_rejection_and_close_cleanup() {
    let seen_tools = Arc::new(Mutex::new(Vec::new()));
    let backend = Arc::new(McpTestBackend {
        seen_tools: Arc::clone(&seen_tools),
    });
    let (server_url, _client, d_cancel, s_cancel, stack_tmp) = start_custom_stack(backend).await;

    let ws = stack_tmp.path().join("ws_stdio");
    std::fs::create_dir_all(&ws).unwrap();
    let (script, count_file, pid_file) = write_strict_stdio_mcp_script(&ws);

    let invalid_params_code = Error::invalid_params().code;
    let floating_cfg = BridgeConfig {
        server_url: server_url.clone(),
        scheduling: SchedulingStrategy::Floating,
        mcp_stdio_policy: McpStdioPolicy::Auto,
        ..BridgeConfig::default()
    };
    let script_clone = script.clone();
    let ws_clone = ws.clone();
    Client
        .v1()
        .connect_with(build_v1_agent(floating_cfg), async move |cx| {
            let _ = cx
                .send_request(v1::InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let stdio_srv =
                v1::McpServer::Stdio(v1::McpServerStdio::new("stdio_mock", "python3").args(vec![
                    "-u".into(),
                    script_clone.to_string_lossy().into_owned(),
                ]));
            let err = cx
                .send_request(v1::NewSessionRequest::new(&ws_clone).mcp_servers(vec![stdio_srv]))
                .block_task()
                .await
                .unwrap_err();
            assert_eq!(err.code, invalid_params_code);

            let loopback_http = v1::McpServer::Http(v1::McpServerHttp::new(
                "loopback",
                "http://127.0.0.1:9999/mcp",
            ));
            let err2 = cx
                .send_request(
                    v1::NewSessionRequest::new(&ws_clone).mcp_servers(vec![loopback_http]),
                )
                .block_task()
                .await
                .unwrap_err();
            assert_eq!(err2.code, invalid_params_code);
            Ok::<(), Error>(())
        })
        .await
        .unwrap();

    let pinned_cfg = BridgeConfig {
        server_url,
        scheduling: SchedulingStrategy::Pinned,
        node_id: Some("acp-mcp-node-1".to_string()),
        mcp_stdio_policy: McpStdioPolicy::Auto,
        auto_allow_mcp_http: true,
        ..BridgeConfig::default()
    };
    let updates = Arc::new(Mutex::new(Vec::<v1::SessionNotification>::new()));
    let updates_store = Arc::clone(&updates);

    Client
        .v1()
        .on_receive_notification(
            async move |notif: v1::SessionNotification, _cx| {
                updates_store.lock().unwrap().push(notif);
                Ok(())
            },
            on_receive_notification!(),
        )
        .connect_with(build_v1_agent(pinned_cfg), async move |cx| {
            let _ = cx
                .send_request(v1::InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let stdio_srv = v1::McpServer::Stdio(
                v1::McpServerStdio::new("stdio_mock", "python3")
                    .args(vec!["-u".into(), script.to_string_lossy().into_owned()]),
            );
            let new_resp = cx
                .send_request(v1::NewSessionRequest::new(&ws).mcp_servers(vec![stdio_srv]))
                .block_task()
                .await?;
            let sid = new_resp.session_id;

            let p1 = cx
                .send_request(v1::PromptRequest::new(
                    sid.clone(),
                    vec![v1::ContentBlock::Text(v1::TextContent::new("turn-one"))],
                ))
                .block_task()
                .await?;
            assert_eq!(p1.stop_reason, v1::StopReason::EndTurn);

            let p2 = cx
                .send_request(v1::PromptRequest::new(
                    sid.clone(),
                    vec![v1::ContentBlock::Text(v1::TextContent::new("turn-two"))],
                ))
                .block_task()
                .await?;
            assert_eq!(p2.stop_reason, v1::StopReason::EndTurn);

            let _ = cx
                .send_request(v1::CloseSessionRequest::new(sid))
                .block_task()
                .await?;
            Ok::<(), Error>(())
        })
        .await
        .unwrap();

    assert_eq!(std::fs::read_to_string(&count_file).unwrap().trim(), "1");
    let reply_text: String = updates
        .lock()
        .unwrap()
        .iter()
        .filter_map(|u| match &u.update {
            v1::SessionUpdate::AgentMessageChunk(c) => match &c.content {
                v1::ContentBlock::Text(t) => Some(t.text.clone()),
                _ => None,
            },
            _ => None,
        })
        .collect();
    assert!(reply_text.contains("STDIO_PONG:turn-one"));
    assert!(reply_text.contains("STDIO_PONG:turn-two"));

    let pid: i32 = std::fs::read_to_string(&pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let mut still_alive = true;
    for _ in 0..20 {
        let out = Command::new("kill")
            .args(["-0", &pid.to_string()])
            .output()
            .unwrap();
        if !out.status.success() {
            still_alive = false;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(
        !still_alive,
        "expected stdio MCP child {pid} to exit after session/close"
    );

    d_cancel.cancel();
    s_cancel.cancel();
}
