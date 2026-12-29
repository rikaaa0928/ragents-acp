#[cfg(feature = "embedded")]
mod common;

#[cfg(feature = "embedded")]
#[tokio::test]
async fn test_acp_collection_manifest_and_default_config() {
    use ragents_acp::embedded::{default_online_extensions_config, DEFAULT_ONLINE_COLLECTION_URL};
    use ragents_apiserver::ClusterExtensionCatalog;
    use std::path::PathBuf;

    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("extensions/collection.toml");
    let spec = ClusterExtensionCatalog::new()
        .fetch_collection(path.to_str().unwrap())
        .await
        .expect("parse and validate extensions/collection.toml");
    assert_eq!(spec.repositories.len(), 2);
    assert!(spec.repositories.iter().any(|r| r.name == "default"
        && r.index_url == "https://rikaaa0928.github.io/ragents/index.json"
        && r.enabled));
    assert!(spec.repositories.iter().any(|r| r.name == "acp"
        && r.index_url == "https://rikaaa0928.github.io/ragents-acp/index.json"
        && r.enabled));

    let cfg = default_online_extensions_config();
    assert_eq!(
        cfg.repo_collections,
        vec![DEFAULT_ONLINE_COLLECTION_URL.to_string()]
    );
    assert!(cfg.repositories.is_empty());
    let mcp = cfg
        .install
        .iter()
        .find(|e| e.id.canonical_full() == "acp:mcp_base")
        .expect("acp:mcp_base in default install list");
    assert_eq!(mcp.enabled, Some(false));
    for core_name in [
        "shell",
        "file_editor",
        "image_viewer",
        "agents_md",
        "skills",
        "compaction",
        "session_history",
        "permissions",
    ] {
        assert!(
            cfg.install.iter().any(|e| e.id.repo == "default"
                && e.id.name == core_name
                && e.enabled == Some(true)),
            "missing default core extension '{core_name}'"
        );
    }
}

#[cfg(feature = "embedded")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_aio_registry_collection_mcp_stdio_bridge_end_to_end() {
    use axum::extract::Path as AxumPath;
    use axum::http::StatusCode;
    use axum::response::{IntoResponse, Response};
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use common::mcp_mock::write_strict_stdio_mcp_script;
    use openresponses_rust::{Item, Usage};
    use ragents_core::make_openresponses_resource;
    use serde_json::{json, Value};
    use std::io::{BufRead, BufReader, Write};
    use std::path::PathBuf;
    use std::process::{Command, Stdio};
    use tokio::net::TcpListener;
    use tokio_util::sync::CancellationToken;

    let ws = tempfile::tempdir().unwrap();
    let state_dir = tempfile::tempdir().unwrap();
    let reg_dir = tempfile::tempdir().unwrap();
    let sock_dir = PathBuf::from(format!(
        "/tmp/rga-mcp-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..8]
    ));
    std::fs::create_dir_all(&sock_dir).unwrap();
    let (script, _, _) = write_strict_stdio_mcp_script(ws.path());

    // 1. Build a real 4-layer static registry (including collection.toml with `default` + `acp`)
    let reg_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let reg_addr = reg_listener.local_addr().unwrap();
    let reg_base_url = format!("http://{reg_addr}");
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let pub_out = Command::new("python3")
        .current_dir(&manifest_dir)
        .args([
            "scripts/publish-ext-registry.py",
            "--extensions-root",
            "extensions",
            "--collection-template",
            "extensions/collection.toml",
            "--out-dir",
            reg_dir.path().to_str().unwrap(),
            "--base-url",
            &reg_base_url,
        ])
        .output()
        .expect("run publish-ext-registry.py");
    assert!(
        pub_out.status.success(),
        "publish-ext-registry.py failed: {}",
        String::from_utf8_lossy(&pub_out.stderr)
    );

    let reg_root = reg_dir.path().to_path_buf();
    let reg_app =
        Router::new()
            .route(
                "/collection.toml",
                get({
                    let root = reg_root.clone();
                    move || async move {
                        serve_static_file(
                            &root.join("collection.toml"),
                            "text/plain; charset=utf-8",
                        )
                    }
                }),
            )
            .route(
                "/index.json",
                get({
                    let root = reg_root.clone();
                    move || async move {
                        serve_static_file(&root.join("index.json"), "application/json")
                    }
                }),
            )
            .route(
                "/packages/{name}",
                get({
                    let root = reg_root.clone();
                    move |AxumPath(name): AxumPath<String>| async move {
                        serve_static_file(&root.join("packages").join(name), "application/json")
                    }
                }),
            )
            .route(
                "/blobs/{name}",
                get({
                    let root = reg_root.clone();
                    move |AxumPath(name): AxumPath<String>| async move {
                        serve_static_file(&root.join("blobs").join(name), "application/wasm")
                    }
                }),
            );
    let reg_cancel = CancellationToken::new();
    let reg_cancel_bg = reg_cancel.clone();
    tokio::spawn(async move {
        let _ = axum::serve(reg_listener, reg_app)
            .with_graceful_shutdown(async move { reg_cancel_bg.cancelled().await })
            .await;
    });

    // 2. Start mock OpenResponses backend
    let app = Router::new()
        .route(
            "/v1/models",
            get(|| async {
                Json(json!({
                    "object": "list",
                    "data": [{ "id": "mock-aio-mcp", "owned_by": "test" }]
                }))
            }),
        )
        .route(
            "/v1/responses",
            post(|Json(req): Json<Value>| async move {
                let tool_name = req["tools"]
                    .as_array()
                    .and_then(|arr| {
                        arr.iter().find_map(|t| {
                            let n = t["name"].as_str()?;
                            n.ends_with("__ping_tool").then(|| n.to_string())
                        })
                    })
                    .expect("expected mcp__z3_sim__ping_tool in OpenResponses tools");
                let call_out = req["input"].as_array().and_then(|arr| {
                    arr.iter().find_map(|item| {
                        (item["type"].as_str() == Some("function_call_output"))
                            .then(|| item["output"].as_str().unwrap_or("").to_string())
                    })
                });
                let usage = Some(Usage {
                    input_tokens: 12,
                    output_tokens: 6,
                    total_tokens: 18,
                    input_tokens_details: openresponses_rust::InputTokensDetails {
                        cached_tokens: 0,
                    },
                    output_tokens_details: openresponses_rust::OutputTokensDetails {
                        reasoning_tokens: 0,
                    },
                });
                let resp = if let Some(out) = call_out {
                    make_openresponses_resource(
                        "resp_aio_mcp_2",
                        "mock-aio-mcp",
                        vec![Item::assistant_message(format!("AIO_MCP_DONE: {out}"))],
                        usage,
                    )
                } else {
                    make_openresponses_resource(
                        "resp_aio_mcp_1",
                        "mock-aio-mcp",
                        vec![Item::FunctionCall {
                            id: None,
                            call_id: "call_aio_mcp".to_string(),
                            name: tool_name,
                            arguments: json!({ "label": "from-aio" }).to_string(),
                            status: None,
                        }],
                        usage,
                    )
                };
                Json(serde_json::to_value(resp).unwrap())
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = listener.local_addr().unwrap();
    let mock_cancel = CancellationToken::new();
    let mock_cancel_bg = mock_cancel.clone();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move { mock_cancel_bg.cancelled().await })
            .await;
    });

    // 3. Configure ragents-acp-aio to pull `acp:mcp_base` from the collection.toml registry
    let cfg_path = ws.path().join("apiserver.toml");
    std::fs::write(
        &cfg_path,
        format!(
            "auto_discover_models = true\ndefault_model = \"mock-aio-mcp\"\n\n[extensions]\nrepo_collections = [\"{reg_base_url}/collection.toml\"]\n\n[[extensions.install]]\nid = \"acp:mcp_base\"\n"
        ),
    )
    .unwrap();

    let aio_bin = env!("CARGO_BIN_EXE_ragents-acp-aio");
    let mut child = Command::new(aio_bin)
        .current_dir(ws.path())
        .args([
            "stdio",
            "--ephemeral",
            "--auto-allow-mcp-http",
            "--state-dir",
            state_dir.path().to_str().unwrap(),
            "--apiserver-config",
            cfg_path.to_str().unwrap(),
        ])
        .env("RAGENTS_BASE_URL", format!("http://{mock_addr}/v1"))
        .env("RAGENTS_API_KEY", "sk-aio-test")
        .env("RAGENTS_MODEL", "mock-aio-mcp")
        .env("RAGENTS_AIO_SOCKET_DIR", &sock_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn ragents-acp-aio");

    let mut stdin = child.stdin.take().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();

    let send = |stdin: &mut std::process::ChildStdin, v: Value| {
        writeln!(stdin, "{}", serde_json::to_string(&v).unwrap()).unwrap();
        stdin.flush().unwrap();
    };
    let recv = |lines: &mut std::io::Lines<BufReader<std::process::ChildStdout>>, id: i64| {
        let mut updates = Vec::new();
        for l in lines.by_ref() {
            let line = l.unwrap();
            let msg: Value = serde_json::from_str(&line).unwrap();
            if msg.get("id").and_then(Value::as_i64) == Some(id) {
                return (msg, updates);
            }
            updates.push(msg);
        }
        panic!("EOF waiting for id={id}");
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
    let (init_resp, _) = recv(&mut lines, 1);
    assert_eq!(
        init_resp["result"]["agentCapabilities"]["mcpCapabilities"]["http"].as_bool(),
        Some(true)
    );

    send(
        &mut stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "_ragents/extensions/list",
            "params": {}
        }),
    );
    let (ext_list_resp, _) = recv(&mut lines, 2);
    let exts = ext_list_resp["result"]
        .as_array()
        .expect("extensions array");
    let mcp_ext = exts
        .iter()
        .find(|e| e["id"].as_str() == Some("acp:mcp_base"))
        .expect("acp:mcp_base installed from registry collection");
    assert_eq!(mcp_ext["enabled"].as_bool(), Some(false));

    send(
        &mut stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/new",
            "params": {
                "cwd": ws.path(),
                "mcpServers": [{
                    "name": "z3_sim",
                    "command": "python3",
                    "args": ["-u", script.to_string_lossy()],
                    "env": []
                }]
            }
        }),
    );
    let (new_resp, _) = recv(&mut lines, 3);
    let sid = new_resp["result"]["sessionId"]
        .as_str()
        .expect("sessionId")
        .to_string();

    send(
        &mut stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "session/prompt",
            "params": {
                "sessionId": sid,
                "prompt": [{ "type": "text", "text": "hello aio mcp" }]
            }
        }),
    );
    let (prompt_resp, updates) = recv(&mut lines, 4);
    assert_eq!(
        prompt_resp["result"]["stopReason"].as_str(),
        Some("end_turn")
    );

    let text: String = updates
        .iter()
        .filter_map(|u| u["params"]["update"]["content"]["text"].as_str())
        .collect();
    assert!(
        text.contains("AIO_MCP_DONE: STDIO_PONG:from-aio"),
        "expected AIO_MCP_DONE in updates, got: {text}"
    );

    drop(stdin);
    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&sock_dir);
    mock_cancel.cancel();
    reg_cancel.cancel();

    fn serve_static_file(path: &std::path::Path, content_type: &'static str) -> Response {
        match std::fs::read(path) {
            Ok(bytes) => Response::builder()
                .status(StatusCode::OK)
                .header("content-type", content_type)
                .body(axum::body::Body::from(bytes))
                .unwrap(),
            Err(_) => (StatusCode::NOT_FOUND, "not found").into_response(),
        }
    }
}
