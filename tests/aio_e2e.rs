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
use std::path::Path;
use std::process::{Child, Command, Stdio};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

struct ChildKillGuard(Option<Child>);
impl Drop for ChildKillGuard {
    fn drop(&mut self) {
        if let Some(mut c) = self.0.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

fn short_sock_dir() -> (std::path::PathBuf, ChildKillGuard) {
    let p = std::path::PathBuf::from(format!(
        "/tmp/rga-t-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..8]
    ));
    std::fs::create_dir_all(&p).unwrap();
    (p, ChildKillGuard(None))
}

struct TempPathGuard(std::path::PathBuf);
impl Drop for TempPathGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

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

fn send_json(stdin: &mut std::process::ChildStdin, val: Value) {
    writeln!(stdin, "{}", serde_json::to_string(&val).unwrap()).unwrap();
    stdin.flush().unwrap();
}

fn recv_for_id(
    lines: &mut std::io::Lines<BufReader<std::process::ChildStdout>>,
    id: i64,
) -> (Value, Vec<Value>) {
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
}

fn run_ps_json(aio_bin: &str, state_dir: &Path) -> Vec<Value> {
    let out = Command::new(aio_bin)
        .args(["ps", "--state-dir", state_dir.to_str().unwrap(), "--json"])
        .output()
        .expect("run ragents-acp-aio ps");
    assert!(
        out.status.success(),
        "ps failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).expect("parse ps json")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_aio_binary_stdio_startup_dir_whitelist_and_self_worker_tool_exec() {
    let ws = tempfile::tempdir().unwrap();
    let state_dir = tempfile::tempdir().unwrap();
    let sock_guard = TempPathGuard(short_sock_dir().0);
    std::fs::create_dir_all(&sock_guard.0).unwrap();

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
            "--state-dir",
            state_dir.path().to_str().unwrap(),
            "--apiserver-config",
            cfg_path.to_str().unwrap(),
        ])
        .env("RAGENTS_BASE_URL", &mock_url)
        .env("RAGENTS_API_KEY", "sk-aio-test")
        .env("RAGENTS_MODEL", "mock-aio-model")
        .env("RAGENTS_AIO_SOCKET_DIR", &sock_guard.0)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn ragents-acp-aio stdio");

    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let mut lines = BufReader::new(stdout).lines();

    send_json(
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

    // Confirm pure-UDS runtime descriptor is visible via `ps`
    let live = run_ps_json(aio_bin, state_dir.path());
    assert_eq!(live.len(), 1);
    assert!(live[0]["api_uds"].as_str().unwrap().ends_with(".sock"));

    send_json(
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

    send_json(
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

    let read_tc_idx = updates.iter().position(|u| {
        u["method"] == "session/update"
            && u["params"]["update"]["sessionUpdate"] == "tool_call"
            && u["params"]["update"]["toolCallId"] == "call_aio_read"
            && u["params"]["update"]["name"] == "read"
            && u["params"]["update"]["title"]
                .as_str()
                .is_some_and(|t| t.starts_with("read:"))
    });
    let read_upd_idx = updates.iter().position(|u| {
        u["method"] == "session/update"
            && u["params"]["update"]["sessionUpdate"] == "tool_call_update"
            && u["params"]["update"]["toolCallId"] == "call_aio_read"
    });
    assert!(
        matches!((read_tc_idx, read_upd_idx), (Some(tc), Some(upd)) if tc < upd),
        "expected read tool_call strictly before tool_call_update in updates: {updates:?}"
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

    // Shared blob seed pool should have captured the verified file_editor WASM blob
    let seeded_blob = state_dir
        .path()
        .join("blobs")
        .join(format!("{editor_sha}.wasm"));
    assert!(
        seeded_blob.is_file(),
        "expected shared blob seed at {}",
        seeded_blob.display()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_aio_concurrent_same_workspace_slots_uds_isolation_and_conflict_guards() {
    let ws = tempfile::tempdir().unwrap();
    let state_dir = tempfile::tempdir().unwrap();
    let sock_guard = TempPathGuard(short_sock_dir().0);
    std::fs::create_dir_all(&sock_guard.0).unwrap();

    let target_file = ws.path().join("concurrent.txt");
    std::fs::write(&target_file, "isolated-slot-content").unwrap();

    let (editor_wasm_url, editor_sha) = resolve_wasm_source(
        "RAGENTS_FILE_EDITOR_WASM",
        "../ragents/extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm",
        PINNED_FILE_EDITOR_WASM_URL,
        PINNED_FILE_EDITOR_WASM_SHA256,
    );
    let (mock_url, mock_cancel) =
        start_mock_openresponses_server(target_file.to_string_lossy().into_owned()).await;

    let cfg_path = ws.path().join("apiserver.toml");
    std::fs::write(
        &cfg_path,
        format!(
            r#"auto_discover_models = true
default_model = "mock-aio-model"

[[extensions.install]]
id = "file_editor"
version = "0.1.0"
wasm_url = "{editor_wasm_url}"
sha256 = "{editor_sha}"
enabled = true
"#
        ),
    )
    .unwrap();

    let aio_bin = env!("CARGO_BIN_EXE_ragents-acp-aio");
    let spawn_stdio = |extra_args: &[&str]| {
        Command::new(aio_bin)
            .current_dir(ws.path())
            .args([
                "stdio",
                "--state-dir",
                state_dir.path().to_str().unwrap(),
                "--apiserver-config",
                cfg_path.to_str().unwrap(),
            ])
            .args(extra_args)
            .env("RAGENTS_BASE_URL", &mock_url)
            .env("RAGENTS_API_KEY", "sk-aio-test")
            .env("RAGENTS_MODEL", "mock-aio-model")
            .env("RAGENTS_AIO_SOCKET_DIR", &sock_guard.0)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn stdio")
    };

    // Instance 1 acquires slot-0
    let mut c1 = spawn_stdio(&[]);
    let mut in1 = c1.stdin.take().unwrap();
    let mut out1 = BufReader::new(c1.stdout.take().unwrap()).lines();
    send_json(
        &mut in1,
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{}}}),
    );
    recv_for_id(&mut out1, 1);

    // Instance 2 in the SAME workspace automatically advances to slot-1
    let mut c2 = spawn_stdio(&[]);
    let mut in2 = c2.stdin.take().unwrap();
    let mut out2 = BufReader::new(c2.stdout.take().unwrap()).lines();
    send_json(
        &mut in2,
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{}}}),
    );
    recv_for_id(&mut out2, 1);

    let live = run_ps_json(aio_bin, state_dir.path());
    assert_eq!(live.len(), 2, "expected 2 live instances: {live:?}");
    let slots: Vec<&str> = live.iter().map(|v| v["slot"].as_str().unwrap()).collect();
    assert!(
        slots.contains(&"slot-0") && slots.contains(&"slot-1"),
        "{slots:?}"
    );
    assert_ne!(live[0]["db_path"], live[1]["db_path"]);
    assert_ne!(live[0]["extensions_dir"], live[1]["extensions_dir"]);
    assert_ne!(live[0]["temp_root_dir"], live[1]["temp_root_dir"]);
    assert_ne!(live[0]["api_uds"], live[1]["api_uds"]);

    // Both concurrent instances execute sessions & tools independently over pure UDS
    for (in_s, out_s) in [(&mut in1, &mut out1), (&mut in2, &mut out2)] {
        send_json(
            in_s,
            json!({"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":ws.path(),"mcpServers":[]}}),
        );
        let (new_resp, _) = recv_for_id(out_s, 2);
        let sid = new_resp["result"]["sessionId"]
            .as_str()
            .unwrap()
            .to_string();
        send_json(
            in_s,
            json!({"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":sid,"prompt":[{"type":"text","text":"read"}]}}),
        );
        let (p_resp, updates) = recv_for_id(out_s, 3);
        assert_eq!(p_resp["result"]["stopReason"].as_str(), Some("end_turn"));
        let text: String = updates
            .iter()
            .filter_map(|u| {
                if u["params"]["update"]["sessionUpdate"] == "agent_message_chunk" {
                    u["params"]["update"]["content"]["text"]
                        .as_str()
                        .map(str::to_string)
                } else {
                    None
                }
            })
            .collect();
        assert!(text.contains("isolated-slot-content"), "{text}");
    }

    // Named instance lock prevents duplicate concurrent run
    let mut named1 = spawn_stdio(&["--instance-id", "pair"]);
    let mut named1_in = named1.stdin.take().unwrap();
    let mut named1_out = BufReader::new(named1.stdout.take().unwrap()).lines();
    send_json(
        &mut named1_in,
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{}}}),
    );
    recv_for_id(&mut named1_out, 1);

    let named2_out = Command::new(aio_bin)
        .current_dir(ws.path())
        .args([
            "stdio",
            "--state-dir",
            state_dir.path().to_str().unwrap(),
            "--instance-id",
            "pair",
            "--apiserver-config",
            cfg_path.to_str().unwrap(),
        ])
        .env("RAGENTS_BASE_URL", &mock_url)
        .env("RAGENTS_API_KEY", "sk-aio-test")
        .env("RAGENTS_MODEL", "mock-aio-model")
        .env("RAGENTS_AIO_SOCKET_DIR", &sock_guard.0)
        .output()
        .unwrap();
    assert!(!named2_out.status.success());
    let stderr_txt = String::from_utf8_lossy(&named2_out.stderr);
    assert!(
        stderr_txt.contains("already running"),
        "expected named instance lock rejection, got: {stderr_txt}"
    );

    drop(named1_in);
    assert!(named1.wait().unwrap().success());
    drop(in1);
    assert!(c1.wait().unwrap().success());
    drop(in2);
    assert!(c2.wait().unwrap().success());

    // After slot-0 exits, a new instance reuses slot-0 cleanly
    let mut c3 = spawn_stdio(&[]);
    let mut in3 = c3.stdin.take().unwrap();
    let mut out3 = BufReader::new(c3.stdout.take().unwrap()).lines();
    send_json(
        &mut in3,
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{}}}),
    );
    recv_for_id(&mut out3, 1);
    let live_after = run_ps_json(aio_bin, state_dir.path());
    assert_eq!(live_after.len(), 1);
    assert_eq!(live_after[0]["slot"].as_str(), Some("slot-0"));
    drop(in3);
    assert!(c3.wait().unwrap().success());

    mock_cancel.cancel();
}

#[tokio::test]
async fn test_aio_binary_serve_dynamic_ports_uds_and_startup_dir_whitelist() {
    let ws = tempfile::tempdir().unwrap();
    let state_dir = tempfile::tempdir().unwrap();
    let sock_guard = TempPathGuard(short_sock_dir().0);
    std::fs::create_dir_all(&sock_guard.0).unwrap();

    let probe = StdTcpListener::bind("127.0.0.1:0").unwrap();
    let listen_addr = probe.local_addr().unwrap();
    drop(probe);

    let aio_bin = env!("CARGO_BIN_EXE_ragents-acp-aio");
    let mut g1 = ChildKillGuard(Some(
        Command::new(aio_bin)
            .current_dir(ws.path())
            .args([
                "serve",
                "--state-dir",
                state_dir.path().to_str().unwrap(),
                "--no-default-extensions",
                "--listen",
                &listen_addr.to_string(),
            ])
            .env("RAGENTS_AUTO_DISCOVER_MODELS", "false")
            .env("RAGENTS_AIO_SOCKET_DIR", &sock_guard.0)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn ragents-acp-aio serve #1"),
    ));

    let http = reqwest::Client::new();
    let mut healthy = false;
    let mut last_err = String::new();
    for _ in 0..240 {
        match http
            .get(format!("http://{listen_addr}/health"))
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => {
                healthy = true;
                break;
            }
            Ok(resp) => {
                last_err = format!("http status {}", resp.status());
            }
            Err(e) => {
                last_err = e.to_string();
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    if !healthy {
        if let Some(mut c) = g1.0.take() {
            let status = c.try_wait();
            let _ = c.kill();
            let out = c.wait_with_output().unwrap();
            panic!(
                "ragents-acp-aio serve #1 did not become healthy (last_err={last_err}, try_wait={status:?})\nstderr:\n{}\nstdout:\n{}",
                String::from_utf8_lossy(&out.stderr),
                String::from_utf8_lossy(&out.stdout),
            );
        }
    }

    // Second `serve` without --listen binds a distinct ephemeral port and gets slot-1
    let _g2 = ChildKillGuard(Some(
        Command::new(aio_bin)
            .current_dir(ws.path())
            .args([
                "serve",
                "--state-dir",
                state_dir.path().to_str().unwrap(),
                "--no-default-extensions",
            ])
            .env("RAGENTS_AUTO_DISCOVER_MODELS", "false")
            .env("RAGENTS_AIO_SOCKET_DIR", &sock_guard.0)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn ragents-acp-aio serve #2"),
    ));

    // Third `serve --uds` exposes ACP gateway directly over a Unix Domain Socket
    let acp_uds = sock_guard.0.join("acp-gw.sock");
    let _g3 = ChildKillGuard(Some(
        Command::new(aio_bin)
            .current_dir(ws.path())
            .args([
                "serve",
                "--ephemeral",
                "--state-dir",
                state_dir.path().to_str().unwrap(),
                "--no-default-extensions",
                "--uds",
                acp_uds.to_str().unwrap(),
            ])
            .env("RAGENTS_AUTO_DISCOVER_MODELS", "false")
            .env("RAGENTS_AIO_SOCKET_DIR", &sock_guard.0)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn ragents-acp-aio serve --uds"),
    ));

    let mut live = Vec::new();
    for _ in 0..240 {
        live = run_ps_json(aio_bin, state_dir.path());
        if live.len() == 3 && live.iter().all(|v| v["acp_endpoint"].is_string()) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(live.len(), 3, "expected 3 live serve instances: {live:?}");

    let uds_http = reqwest::Client::builder()
        .unix_socket(acp_uds.as_path())
        .build()
        .unwrap();
    let uds_health = uds_http
        .get("http://localhost/health")
        .send()
        .await
        .expect("query /health over serve --uds");
    assert!(uds_health.status().is_success());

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
            assert_eq!(nodes[0]["metadata"]["id"].as_str(), Some("node-aio-s0"));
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
}
