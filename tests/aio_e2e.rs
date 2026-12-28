mod common;

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::schema as v1;
use agent_client_protocol::{Client, UntypedMessage};
use agent_client_protocol_http::HttpClient;
use axum::routing::{get, post};
use axum::{Json, Router};
use common::{resolve_wasm_source, PINNED_FILE_EDITOR_WASM_SHA256, PINNED_FILE_EDITOR_WASM_URL};
use openresponses_rust::{Item, Usage};
use ragents_core::make_openresponses_resource;
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener as StdTcpListener;
use std::process::{Command, Stdio};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

async fn start_mock_openresponses_server(target_file: String) -> (String, CancellationToken) {
    let app = Router::new()
        .route(
            "/v1/models",
            get(|| async {
                Json(json!({
                    "object": "list",
                    "data": [{ "id": "mock-aio-model", "owned_by": "test" }]
                }))
            }),
        )
        .route(
            "/v1/responses",
            post({
                let target_file = target_file.clone();
                move |Json(req): Json<Value>| {
                    let target_file = target_file.clone();
                    async move {
                        let input_items = req
                            .get("input")
                            .and_then(|v| v.as_array())
                            .cloned()
                            .unwrap_or_default();
                        let read_output = input_items.iter().find_map(|item| {
                            if item.get("type").and_then(|t| t.as_str())
                                == Some("function_call_output")
                            {
                                item.get("output")
                                    .and_then(|o| o.as_str())
                                    .map(str::to_string)
                            } else {
                                None
                            }
                        });
                        let usage = Some(Usage {
                            input_tokens: 16,
                            output_tokens: 8,
                            total_tokens: 24,
                            input_tokens_details: openresponses_rust::InputTokensDetails {
                                cached_tokens: 0,
                            },
                            output_tokens_details: openresponses_rust::OutputTokensDetails {
                                reasoning_tokens: 0,
                            },
                        });
                        let resp = if let Some(out) = read_output {
                            make_openresponses_resource(
                                "resp_aio_2",
                                "mock-aio-model",
                                vec![Item::assistant_message(format!("READ_OK: {out}"))],
                                usage,
                            )
                        } else {
                            make_openresponses_resource(
                                "resp_aio_1",
                                "mock-aio-model",
                                vec![Item::FunctionCall {
                                    id: None,
                                    call_id: "call_aio_read".to_string(),
                                    name: "read".to_string(),
                                    arguments: json!({ "path": target_file }).to_string(),
                                    status: None,
                                }],
                                usage,
                            )
                        };
                        Json(serde_json::to_value(resp).unwrap())
                    }
                }
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cancel = CancellationToken::new();
    let cancel_bg = cancel.clone();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                cancel_bg.cancelled().await;
            })
            .await;
    });
    (format!("http://{addr}/v1"), cancel)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_aio_binary_stdio_startup_dir_whitelist_and_self_worker_tool_exec() {
    let ws = tempfile::tempdir().unwrap();
    let target_file = ws.path().join("greeting.txt");
    std::fs::write(&target_file, "hello-from-aio-startup-dir").unwrap();

    let (editor_wasm_url, editor_sha) = resolve_wasm_source(
        "RAGENTS_FILE_EDITOR_WASM",
        "../ragents/extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm",
        PINNED_FILE_EDITOR_WASM_URL,
        PINNED_FILE_EDITOR_WASM_SHA256,
    );

    let (mock_url, mock_cancel) =
        start_mock_openresponses_server(target_file.to_string_lossy().into_owned()).await;

    let ext_cache = tempfile::tempdir().unwrap();
    let cfg_path = ws.path().join("apiserver.toml");
    let apiserver_toml = format!(
        r#"auto_discover_models = true
default_model = "mock-aio-model"

[[extensions.install]]
id = "file_editor"
version = "0.1.0"
wasm_url = "{editor_wasm_url}"
sha256 = "{editor_sha}"
enabled = true
"#
    );
    std::fs::write(&cfg_path, apiserver_toml).unwrap();

    let aio_bin = env!("CARGO_BIN_EXE_ragents-acp-aio");
    let mut child = Command::new(aio_bin)
        .current_dir(ws.path())
        .args([
            "stdio",
            "--ephemeral",
            "--apiserver-config",
            cfg_path.to_str().unwrap(),
        ])
        .env("RAGENTS_BASE_URL", &mock_url)
        .env("RAGENTS_API_KEY", "sk-aio-test")
        .env("RAGENTS_MODEL", "mock-aio-model")
        .env("RAGENTS_EXTENSIONS_DIR", ext_cache.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn ragents-acp-aio stdio");

    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let mut lines = BufReader::new(stdout).lines();

    let send = |stdin: &mut std::process::ChildStdin, val: Value| {
        writeln!(stdin, "{}", serde_json::to_string(&val).unwrap()).unwrap();
        stdin.flush().unwrap();
    };
    let recv_for_id = |lines: &mut std::io::Lines<BufReader<std::process::ChildStdout>>,
                       id: i64| {
        let mut updates = Vec::new();
        for line_res in lines.by_ref() {
            let line = line_res.expect("read json-rpc stdout line");
            let msg: Value = serde_json::from_str(&line)
                .unwrap_or_else(|e| panic!("non-JSON output on stdout '{line}': {e}"));
            if msg.get("id").and_then(|v| v.as_i64()) == Some(id) {
                return (msg, updates);
            }
            updates.push(msg);
        }
        panic!("stdout closed before receiving response for id={id}");
    };

    send(
        &mut stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": 1, "clientCapabilities": {} }
        }),
    );
    let (init_resp, _) = recv_for_id(&mut lines, 1);
    assert_eq!(
        init_resp["result"]["agentInfo"]["name"].as_str(),
        Some("ragents-acp")
    );

    send(
        &mut stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "session/new",
            "params": {
                "cwd": ws.path(),
                "mcpServers": []
            }
        }),
    );
    let (new_resp, _) = recv_for_id(&mut lines, 2);
    let sid = new_resp["result"]["sessionId"]
        .as_str()
        .expect("session/new must succeed with startup dir whitelisted")
        .to_string();

    send(
        &mut stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/prompt",
            "params": {
                "sessionId": sid,
                "prompt": [{ "type": "text", "text": "read greeting" }]
            }
        }),
    );
    let (prompt_resp, updates) = recv_for_id(&mut lines, 3);
    assert_eq!(
        prompt_resp["result"]["stopReason"].as_str(),
        Some("end_turn")
    );

    let saw_read_tool = updates.iter().any(|u| {
        u["method"] == "session/update"
            && u["params"]["update"]["sessionUpdate"] == "tool_call"
            && u["params"]["update"]["title"] == "read"
    });
    assert!(
        saw_read_tool,
        "expected read tool_call in updates: {updates:?}"
    );

    let combined_text: String = updates
        .iter()
        .filter_map(|u| {
            if u["method"] == "session/update"
                && u["params"]["update"]["sessionUpdate"] == "agent_message_chunk"
            {
                u["params"]["update"]["content"]["text"]
                    .as_str()
                    .map(str::to_string)
            } else {
                None
            }
        })
        .collect();
    assert!(
        combined_text.contains("READ_OK:") && combined_text.contains("hello-from-aio-startup-dir"),
        "expected read output in reply, got '{combined_text}'"
    );

    drop(stdin);
    let status = child.wait().unwrap();
    assert!(
        status.success(),
        "ragents-acp-aio stdio exited with {status}"
    );
    mock_cancel.cancel();
}

#[tokio::test]
async fn test_aio_binary_serve_exposes_http_gateway_and_whitelists_startup_dir() {
    let ws = tempfile::tempdir().unwrap();
    let ext_cache = tempfile::tempdir().unwrap();
    let probe = StdTcpListener::bind("127.0.0.1:0").unwrap();
    let listen_addr = probe.local_addr().unwrap();
    drop(probe);

    let aio_bin = env!("CARGO_BIN_EXE_ragents-acp-aio");
    let mut child = Command::new(aio_bin)
        .current_dir(ws.path())
        .args([
            "serve",
            "--ephemeral",
            "--no-default-extensions",
            "--listen",
            &listen_addr.to_string(),
        ])
        .env("RAGENTS_AUTO_DISCOVER_MODELS", "false")
        .env("RAGENTS_EXTENSIONS_DIR", ext_cache.path())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn ragents-acp-aio serve");

    let http = reqwest::Client::new();
    let mut healthy = false;
    for _ in 0..80 {
        if let Ok(resp) = http
            .get(format!("http://{listen_addr}/health"))
            .send()
            .await
        {
            if resp.status().is_success() {
                healthy = true;
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(healthy, "ragents-acp-aio serve did not become healthy");

    let transport = HttpClient::builder(format!("http://{listen_addr}"))
        .build()
        .unwrap();
    let startup_expected = ragents_protocol::normalize_and_resolve_workspace_path(ws.path())
        .to_string_lossy()
        .into_owned();

    Client
        .v1()
        .connect_with(transport, async move |cx| {
            cx.send_request(v1::InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            let nodes_val: Value = cx
                .send_request(UntypedMessage::new("_ragents/nodes/list", json!({})).unwrap())
                .block_task()
                .await?;
            let nodes = nodes_val.as_array().expect("nodes array");
            assert_eq!(nodes.len(), 1);
            assert_eq!(nodes[0]["metadata"]["id"].as_str(), Some("node-aio"));
            assert_eq!(nodes[0]["status"]["phase"].as_str(), Some("ready"));
            let allowed = nodes[0]["status"]["allowed_workspace_dirs"]
                .as_array()
                .expect("allowed_workspace_dirs");
            assert!(
                allowed
                    .iter()
                    .any(|v| v.as_str() == Some(startup_expected.as_str())),
                "startup dir {startup_expected} missing from {allowed:?}"
            );
            Ok(())
        })
        .await
        .unwrap();

    let _ = child.kill();
    let _ = child.wait();
}
