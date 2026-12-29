use async_trait::async_trait;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use openresponses_rust::{CreateResponseBody, Item, MessageContent, ResponseResource, Tool, Usage};
use ragents_apiserver::{serve_tcp, ApiServerExtensions, ApiServerState, SqliteStore};
use ragents_client::RagentsClient;
use ragents_core::{make_openresponses_resource, CoreError, ModelBackend, ModelEndpointConfig};
use ragents_daemon::{
    default_allowed_workspace_dirs, AgentDaemon, DaemonConfig, LocalModelConfig,
    ParallelDaemonConfig,
};
use ragents_protocol::*;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use super::resolve_wasm_source;

pub struct McpTestBackend {
    pub seen_tools: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl ModelBackend for McpTestBackend {
    async fn create_response(
        &self,
        _endpoint: &ModelEndpointConfig,
        request: CreateResponseBody,
    ) -> Result<ResponseResource, CoreError> {
        let model = request
            .model
            .clone()
            .unwrap_or_else(|| "gpt-4.1".to_string());
        let tool_names: Vec<String> = request
            .tools
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .filter_map(|t| match t {
                Tool::Function { name, .. } => Some(name.clone()),
                _ => None,
            })
            .collect();
        *self.seen_tools.lock().unwrap() = tool_names.clone();

        let items = match &request.input {
            Some(openresponses_rust::Input::Items(items)) => items.clone(),
            _ => Vec::new(),
        };
        let last_user_idx = items
            .iter()
            .rposition(|it| matches!(it, Item::Message { .. }))
            .unwrap_or(0);
        let mut outputs: BTreeMap<String, String> = BTreeMap::new();
        for item in items.iter().skip(last_user_idx) {
            if let Item::FunctionCallOutput {
                call_id, output, ..
            } = item
            {
                let text = match output {
                    openresponses_rust::FunctionOutput::Text(s) => s.clone(),
                    other => serde_json::to_string(other).unwrap_or_default(),
                };
                outputs.insert(call_id.clone(), text);
            }
        }

        let usage = Some(Usage {
            input_tokens: 20,
            output_tokens: 10,
            total_tokens: 30,
            input_tokens_details: openresponses_rust::InputTokensDetails { cached_tokens: 0 },
            output_tokens_details: openresponses_rust::OutputTokensDetails {
                reasoning_tokens: 0,
            },
        });

        if let Some(target_tool) = tool_names.iter().find(|n| n.ends_with("__echo_json")) {
            if !outputs.contains_key("call_echo") {
                return Ok(make_openresponses_resource(
                    "resp_mcp_1",
                    &model,
                    vec![Item::FunctionCall {
                        id: None,
                        call_id: "call_echo".to_string(),
                        name: target_tool.clone(),
                        arguments: json!({ "msg": "ping-json" }).to_string(),
                        status: None,
                    }],
                    usage,
                ));
            }
            if let Some(sse_tool) = tool_names.iter().find(|n| n.ends_with("__stream_sse")) {
                if !outputs.contains_key("call_sse") {
                    return Ok(make_openresponses_resource(
                        "resp_mcp_2",
                        &model,
                        vec![Item::FunctionCall {
                            id: None,
                            call_id: "call_sse".to_string(),
                            name: sse_tool.clone(),
                            arguments: json!({ "msg": "ping-sse" }).to_string(),
                            status: None,
                        }],
                        usage,
                    ));
                }
            }
            if let Some(err_tool) = tool_names.iter().find(|n| n.ends_with("__fail_tool")) {
                if !outputs.contains_key("call_fail") {
                    return Ok(make_openresponses_resource(
                        "resp_mcp_3",
                        &model,
                        vec![Item::FunctionCall {
                            id: None,
                            call_id: "call_fail".to_string(),
                            name: err_tool.clone(),
                            arguments: json!({}).to_string(),
                            status: None,
                        }],
                        usage,
                    ));
                }
            }
            return Ok(make_openresponses_resource(
                "resp_mcp_4",
                &model,
                vec![Item::assistant_message(format!(
                    "HTTP_OK json={} sse={} fail={}",
                    outputs.get("call_echo").cloned().unwrap_or_default(),
                    outputs.get("call_sse").cloned().unwrap_or_default(),
                    outputs.get("call_fail").cloned().unwrap_or_default(),
                ))],
                usage,
            ));
        }

        if let Some(stdio_tool) = tool_names.iter().find(|n| n.ends_with("__ping_tool")) {
            let last_user = items
                .iter()
                .rev()
                .find_map(|it| match it {
                    Item::Message { content, .. } => content.iter().find_map(|c| match c {
                        MessageContent::InputText { text } => Some(text.clone()),
                        _ => None,
                    }),
                    _ => None,
                })
                .unwrap_or_default();
            let call_id = format!("call_stdio_{}", outputs.len() + 1);
            if outputs.is_empty() {
                return Ok(make_openresponses_resource(
                    "resp_stdio_1",
                    &model,
                    vec![Item::FunctionCall {
                        id: None,
                        call_id,
                        name: stdio_tool.clone(),
                        arguments: json!({ "label": last_user }).to_string(),
                        status: None,
                    }],
                    usage,
                ));
            }
            let summary = outputs.values().cloned().collect::<Vec<_>>().join(" | ");
            return Ok(make_openresponses_resource(
                "resp_stdio_2",
                &model,
                vec![Item::assistant_message(format!("STDIO_OK: {summary}"))],
                usage,
            ));
        }

        Ok(make_openresponses_resource(
            "resp_plain",
            &model,
            vec![Item::assistant_message(format!(
                "NO_MCP_TOOLS: {:?}",
                tool_names
            ))],
            usage,
        ))
    }
}

pub async fn start_custom_stack(
    backend: Arc<dyn ModelBackend>,
) -> (
    String,
    RagentsClient,
    CancellationToken,
    CancellationToken,
    tempfile::TempDir,
) {
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("api.sqlite3");
    let store = SqliteStore::open(&db_path).unwrap();
    let state = ApiServerState::new(store, 30_000).with_extensions(ApiServerExtensions::new());
    let s_cancel = CancellationToken::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = serve_tcp(listener, state, s_cancel.clone()).await.unwrap();
    let server_url = format!("http://{addr}");
    let client = RagentsClient::new(&server_url);

    let (wasm_url, wasm_sha) = resolve_wasm_source(
        "RAGENTS_MCP_BASE_WASM",
        "extensions/mcp_base/target/wasm32-wasip2/release/ragent_mcp_base_extension.wasm",
        "",
        "",
    );
    client
        .install_cluster_extension(&InstallClusterExtensionRequest {
            id: CanonicalExtensionId::parse("acp:mcp_base").unwrap(),
            version_req: None,
            wasm_url: Some(wasm_url),
            mirrors: vec![],
            sha256: Some(wasm_sha),
            version: Some(SemVer::parse("0.1.0").unwrap()),
            wit_version: Some("^1.0.0".to_string()),
            enabled: Some(false),
            config: Some(json!({ "servers": [] })),
            allowed_dirs: Some(vec![]),
            filter_env: Some(vec![]),
        })
        .await
        .unwrap();

    let mut model_map = BTreeMap::new();
    model_map.insert(
        "gpt-4.1".to_string(),
        LocalModelConfig {
            base_url: "http://mock.internal/v1".to_string(),
            api_key: Some("sk-mock".to_string()),
            api_key_env: None,
            extra_headers: BTreeMap::new(),
            default_temperature: Some(0.1),
            default_max_output_tokens: Some(1024),
        },
    );

    let daemon_tmp = tmp.path().join("daemon");
    std::fs::create_dir_all(&daemon_tmp).unwrap();
    let mut allowed = default_allowed_workspace_dirs();
    let env_tmp = normalize_and_resolve_workspace_path(&std::env::temp_dir());
    if !allowed.contains(&env_tmp) {
        allowed.push(env_tmp);
    }
    let norm_tmp = normalize_and_resolve_workspace_path(tmp.path());
    if !allowed.contains(&norm_tmp) {
        allowed.push(norm_tmp);
    }

    let daemon_cfg = DaemonConfig {
        node_id: NodeId::new("acp-mcp-node-1"),
        server_url: server_url.clone(),
        auth_token: None,
        executor_mode: ExecutorMode::InProcess,
        max_concurrent_runners: 4,
        max_turns: Some(8),
        max_tool_calls_per_turn: 10,
        default_system_prompt: "MCP test prompt".to_string(),
        default_model: Some("gpt-4.1".to_string()),
        temp_root_dir: daemon_tmp.clone(),
        extensions_dir: daemon_tmp.join("extensions"),
        max_cached_extension_versions: 3,
        allowed_workspace_dirs: allowed,
        labels: BTreeMap::new(),
        taints: Vec::new(),
        auto_discover_models: false,
        use_cluster_models: true,
        models: model_map,
        default_permissions: PermissionPolicyLayer::default(),
        parallel: ParallelDaemonConfig::default(),
    };

    let daemon = AgentDaemon::new(daemon_cfg).with_model_backend(backend);
    let d_cancel = CancellationToken::new();
    daemon.start(d_cancel.clone()).await.unwrap();
    for _ in 0..40 {
        if client
            .list_nodes()
            .await
            .unwrap()
            .iter()
            .any(|n| n.status.phase == NodePhase::Ready)
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    (server_url, client, d_cancel, s_cancel, tmp)
}

pub async fn start_mock_streamable_http_mcp() -> (String, Arc<AtomicUsize>, CancellationToken) {
    let init_seq = Arc::new(AtomicUsize::new(0));
    let first_call_404 = Arc::new(AtomicUsize::new(0));
    let init_seq_post = Arc::clone(&init_seq);

    let app = Router::new().route(
        "/mcp",
        post({
            let init_seq = Arc::clone(&init_seq);
            let first_call_404 = Arc::clone(&first_call_404);
            move |headers: HeaderMap, Json(body): Json<Value>| {
                let init_seq = Arc::clone(&init_seq);
                let first_call_404 = Arc::clone(&first_call_404);
                async move {
                    if headers.get("authorization").and_then(|v| v.to_str().ok())
                        != Some("Bearer secret-mcp-tok")
                    {
                        return (StatusCode::UNAUTHORIZED, "unauthorized").into_response();
                    }
                    let method = body.get("method").and_then(Value::as_str).unwrap_or("");
                    let id = body.get("id").cloned().unwrap_or(Value::Null);
                    let req_sid = headers
                        .get("mcp-session-id")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");

                    match method {
                        "initialize" => {
                            let n = init_seq.fetch_add(1, Ordering::Relaxed) + 1;
                            let sid = format!("http-sess-{n}");
                            (
                                StatusCode::OK,
                                [("mcp-session-id", sid)],
                                Json(json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": {
                                        "protocolVersion": "2025-06-18",
                                        "capabilities": { "tools": {} },
                                        "serverInfo": { "name": "mock-http-mcp", "version": "1.0" }
                                    }
                                })),
                            )
                                .into_response()
                        }
                        "notifications/initialized" => StatusCode::ACCEPTED.into_response(),
                        "tools/list" => (
                            StatusCode::OK,
                            Json(json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "tools": [
                                        {
                                            "name": "echo_json",
                                            "description": "Echo JSON response",
                                            "inputSchema": {
                                                "type": "object",
                                                "properties": { "msg": { "type": "string" } }
                                            },
                                            "annotations": { "readOnlyHint": true }
                                        },
                                        {
                                            "name": "stream_sse",
                                            "description": "Echo SSE response",
                                            "inputSchema": {
                                                "type": "object",
                                                "properties": { "msg": { "type": "string" } }
                                            }
                                        },
                                        {
                                            "name": "fail_tool",
                                            "description": "Return isError=true",
                                            "inputSchema": {
                                                "type": "object",
                                                "properties": {}
                                            }
                                        }
                                    ]
                                }
                            })),
                        )
                            .into_response(),
                        "tools/call" => {
                            if req_sid == "http-sess-1"
                                && first_call_404.fetch_add(1, Ordering::Relaxed) == 0
                            {
                                return (StatusCode::NOT_FOUND, "session expired").into_response();
                            }
                            let tool = body["params"]["name"].as_str().unwrap_or("");
                            let msg = body["params"]["arguments"]["msg"].as_str().unwrap_or("");
                            if tool == "fail_tool" {
                                (
                                    StatusCode::OK,
                                    Json(json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": {
                                            "isError": true,
                                            "content": [{ "type": "text", "text": "simulated mcp tool error" }]
                                        }
                                    })),
                                )
                                    .into_response()
                            } else if tool == "stream_sse" {
                                let sse = format!(
                                    ": keepalive\n\nevent: message\ndata: {{\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\",\"params\":{{}}}}\n\nevent: message\ndata: {}\n\n",
                                    json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": {
                                            "content": [{ "type": "text", "text": format!("SSE({msg})@{req_sid}") }]
                                        }
                                    })
                                );
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "text/event-stream")
                                    .body(axum::body::Body::from(sse))
                                    .unwrap()
                            } else {
                                (
                                    StatusCode::OK,
                                    Json(json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": {
                                            "content": [{ "type": "text", "text": format!("JSON({msg})@{req_sid}") }]
                                        }
                                    })),
                                )
                                    .into_response()
                            }
                        }
                        _ => (StatusCode::BAD_REQUEST, "unknown method").into_response(),
                    }
                }
            }
        })
        .delete(|| async { StatusCode::OK }),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cancel = CancellationToken::new();
    let cancel_bg = cancel.clone();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move { cancel_bg.cancelled().await })
            .await;
    });
    (format!("http://{addr}/mcp"), init_seq_post, cancel)
}

pub fn write_strict_stdio_mcp_script(dir: &Path) -> (PathBuf, PathBuf, PathBuf) {
    let script = dir.join("strict_stdio_mcp.py");
    let count_file = dir.join("init_count.txt");
    let pid_file = dir.join("child.pid");
    let py = format!(
        r#"import json, os, sys
open({pid_path:?}, "w").write(str(os.getpid()))
init_count = 0
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    method = msg.get("method", "")
    req_id = msg.get("id")
    if method == "initialize":
        init_count += 1
        open({count_path:?}, "w").write(str(init_count))
        if init_count > 1:
            sys.stdout.write(json.dumps({{"jsonrpc":"2.0","id":req_id,"error":{{"code":-32000,"message":"already initialized"}}}}) + "\n")
        else:
            sys.stdout.write(json.dumps({{"jsonrpc":"2.0","id":req_id,"result":{{"protocolVersion":"2025-06-18","capabilities":{{"tools":{{}}}},"serverInfo":{{"name":"strict-stdio","version":"1.0"}}}}}}) + "\n")
        sys.stdout.flush()
    elif method == "notifications/initialized":
        continue
    elif method == "tools/list":
        sys.stdout.write(json.dumps({{"jsonrpc":"2.0","id":req_id,"result":{{"tools":[{{"name":"ping_tool","description":"Stdio ping tool","inputSchema":{{"type":"object","properties":{{"label":{{"type":"string"}}}}}}}}]}}}}) + "\n")
        sys.stdout.flush()
    elif method == "tools/call":
        label = msg.get("params", {{}}).get("arguments", {{}}).get("label", "")
        sys.stdout.write(json.dumps({{"jsonrpc":"2.0","id":req_id,"result":{{"content":[{{"type":"text","text":f"STDIO_PONG:{{label}}"}}]}}}}) + "\n")
        sys.stdout.flush()
"#,
        pid_path = pid_file.to_string_lossy(),
        count_path = count_file.to_string_lossy()
    );
    std::fs::write(&script, py).unwrap();
    (script, count_file, pid_file)
}
