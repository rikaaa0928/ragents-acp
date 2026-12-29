use crate::config::{redact_url, McpServerConfig, DEFAULT_TIMEOUT_MS};
use crate::schema::McpToolInfo;
use crate::sse::{find_matching_jsonrpc_message, SseJsonRpcScanner};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};
use wasi::http::outgoing_handler;
use wasi::http::types::{
    Fields, IncomingBody, Method, OutgoingBody, OutgoingRequest, RequestOptions, Scheme,
};

const DEFAULT_PROTOCOL_VERSION: &str = "2025-06-18";
const MAX_TOOL_LIST_PAGES: usize = 64;
static NEXT_RPC_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone)]
pub struct McpHttpSession {
    pub protocol_version: String,
    pub session_id: Option<String>,
}

pub enum RpcError {
    SessionExpired,
    Other(String),
}

impl From<String> for RpcError {
    fn from(value: String) -> Self {
        Self::Other(value)
    }
}

fn next_id() -> Value {
    Value::from(NEXT_RPC_ID.fetch_add(1, Ordering::Relaxed))
}

fn parse_http_url(raw_url: &str) -> Result<(Scheme, String, String), String> {
    let trimmed = raw_url.trim();
    let (scheme, rest) = if let Some(r) = trimmed.strip_prefix("http://") {
        (Scheme::Http, r)
    } else if let Some(r) = trimmed.strip_prefix("https://") {
        (Scheme::Https, r)
    } else {
        return Err(format!("unsupported MCP URL scheme in '{trimmed}'"));
    };

    let (authority, path_and_query) = match rest.find('/') {
        Some(idx) => (rest[..idx].to_string(), rest[idx..].to_string()),
        None => (rest.to_string(), "/".to_string()),
    };
    if authority.is_empty() {
        return Err(format!("MCP URL missing host in '{trimmed}'"));
    }
    Ok((scheme, authority, path_and_query))
}

fn build_headers(
    server: &McpServerConfig,
    session: Option<&McpHttpSession>,
    is_post: bool,
) -> Result<Fields, String> {
    let fields = Fields::new();
    if is_post {
        fields
            .append("content-type", b"application/json")
            .map_err(|e| format!("failed to set content-type: {e:?}"))?;
        fields
            .append("accept", b"application/json, text/event-stream")
            .map_err(|e| format!("failed to set accept: {e:?}"))?;
    }
    if let Some(sess) = session {
        fields
            .append("mcp-protocol-version", sess.protocol_version.as_bytes())
            .map_err(|e| format!("failed to set mcp-protocol-version: {e:?}"))?;
        if let Some(ref sid) = sess.session_id {
            fields
                .append("mcp-session-id", sid.as_bytes())
                .map_err(|e| format!("failed to set mcp-session-id: {e:?}"))?;
        }
    }
    for (k, v) in &server.headers {
        let key_lower = k.trim().to_ascii_lowercase();
        if key_lower.is_empty()
            || key_lower == "content-type"
            || key_lower == "accept"
            || key_lower == "mcp-session-id"
            || key_lower == "mcp-protocol-version"
        {
            continue;
        }
        fields
            .append(&key_lower, v.as_bytes())
            .map_err(|e| format!("failed to set header '{k}': {e:?}"))?;
    }
    Ok(fields)
}

fn make_request_options(timeout_ms: Option<u64>) -> Option<RequestOptions> {
    let ms = timeout_ms
        .unwrap_or(DEFAULT_TIMEOUT_MS)
        .clamp(1_000, 600_000);
    let ns = ms.saturating_mul(1_000_000);
    let opts = RequestOptions::new();
    let _ = opts.set_connect_timeout(Some(ns.min(30_000_000_000)));
    let _ = opts.set_first_byte_timeout(Some(ns));
    let _ = opts.set_between_bytes_timeout(Some(ns));
    Some(opts)
}

fn await_response(
    future_resp: wasi::http::types::FutureIncomingResponse,
    url: &str,
) -> Result<wasi::http::types::IncomingResponse, String> {
    loop {
        if let Some(res) = future_resp.get() {
            let inner = res.map_err(|_| "future_resp already consumed".to_string())?;
            return inner
                .map_err(|e| format!("HTTP request to '{}' failed: {e:?}", redact_url(url)));
        }
        let pollable = future_resp.subscribe();
        pollable.block();
    }
}

fn header_value(entries: &[(String, Vec<u8>)], name: &str) -> Option<String> {
    entries.iter().find_map(|(k, v)| {
        if k.eq_ignore_ascii_case(name) {
            String::from_utf8(v.clone())
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        } else {
            None
        }
    })
}

fn read_all_body(incoming_body: IncomingBody) -> Result<Vec<u8>, String> {
    let stream = incoming_body
        .stream()
        .map_err(|_| "failed to open incoming HTTP stream".to_string())?;
    let mut out = Vec::new();
    loop {
        match stream.blocking_read(65536) {
            Ok(chunk) if chunk.is_empty() => break,
            Ok(chunk) => out.extend_from_slice(&chunk),
            Err(wasi::io::streams::StreamError::Closed) => break,
            Err(e) => return Err(format!("error reading HTTP response body: {e:?}")),
        }
    }
    drop(stream);
    let _ = IncomingBody::finish(incoming_body);
    Ok(out)
}

fn read_sse_response(incoming_body: IncomingBody, expected_id: &Value) -> Result<Value, String> {
    let stream = incoming_body
        .stream()
        .map_err(|_| "failed to open SSE response stream".to_string())?;
    let mut scanner = SseJsonRpcScanner::default();
    let mut found = None;
    loop {
        match stream.blocking_read(65536) {
            Ok(chunk) if chunk.is_empty() => break,
            Ok(chunk) => {
                scanner.push_bytes(&chunk);
                if let Some(msg) = scanner.next_matching_response(expected_id)? {
                    found = Some(msg);
                    break;
                }
            }
            Err(wasi::io::streams::StreamError::Closed) => break,
            Err(e) => return Err(format!("error reading SSE response stream: {e:?}")),
        }
    }
    drop(stream);
    let _ = IncomingBody::finish(incoming_body);
    if let Some(msg) = found {
        return Ok(msg);
    }
    scanner
        .finish_remaining(expected_id)?
        .ok_or_else(|| "SSE stream ended before returning a matching JSON-RPC response".to_string())
}

fn extract_jsonrpc_result(msg: Value, method: &str) -> Result<Value, String> {
    if let Some(err) = msg.get("error") {
        let code = err.get("code").and_then(Value::as_i64).unwrap_or(-32603);
        let text = err
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("unknown MCP error");
        return Err(format!("MCP '{method}' error ({code}): {text}"));
    }
    Ok(msg.get("result").cloned().unwrap_or(Value::Null))
}

fn post_json_rpc(
    server: &McpServerConfig,
    session: Option<&mut McpHttpSession>,
    method: &str,
    request_id: Option<Value>,
    params: Value,
) -> Result<(Option<Value>, Option<String>), RpcError> {
    let (scheme, authority, path_with_query) = parse_http_url(&server.url)?;
    let headers = build_headers(server, session.as_deref(), true)?;

    let req = OutgoingRequest::new(headers);
    req.set_method(&Method::Post)
        .map_err(|_| "failed to set POST method".to_string())?;
    req.set_scheme(Some(&scheme))
        .map_err(|_| "failed to set scheme".to_string())?;
    req.set_authority(Some(&authority))
        .map_err(|_| "failed to set authority".to_string())?;
    req.set_path_with_query(Some(&path_with_query))
        .map_err(|_| "failed to set path".to_string())?;

    let payload = match request_id {
        Some(ref id) => json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }),
        None => json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        }),
    };
    let body_bytes = serde_json::to_vec(&payload).map_err(|e| e.to_string())?;

    let outgoing_body = req
        .body()
        .map_err(|_| "failed to open outgoing HTTP body".to_string())?;
    let opts = make_request_options(server.timeout_ms);
    let future_resp = outgoing_handler::handle(req, opts)
        .map_err(|e| format!("outgoing_handler::handle error: {e:?}"))?;

    {
        let out_stream = outgoing_body
            .write()
            .map_err(|_| "failed to acquire outgoing body stream".to_string())?;
        for chunk in body_bytes.chunks(4096) {
            out_stream
                .blocking_write_and_flush(chunk)
                .map_err(|e| format!("failed writing request body: {e:?}"))?;
        }
    }
    OutgoingBody::finish(outgoing_body, None)
        .map_err(|e| format!("failed finishing outgoing body: {e:?}"))?;

    let incoming_resp = await_response(future_resp, &server.url)?;
    let status = incoming_resp.status();
    let resp_headers = incoming_resp.headers().entries();
    let new_session_id = header_value(&resp_headers, "mcp-session-id");
    let content_type = header_value(&resp_headers, "content-type")
        .unwrap_or_default()
        .to_ascii_lowercase();

    if let (Some(sess), Some(ref sid)) = (session, &new_session_id) {
        sess.session_id = Some(sid.clone());
    }

    if status == 404 {
        if let Ok(body) = incoming_resp.consume() {
            let _ = read_all_body(body);
        }
        return Err(RpcError::SessionExpired);
    }

    let incoming_body = incoming_resp
        .consume()
        .map_err(|_| "failed to consume incoming body".to_string())?;

    if !(200..300).contains(&status) {
        let raw = read_all_body(incoming_body).unwrap_or_default();
        let text = String::from_utf8_lossy(&raw);
        let snippet: String = text.chars().take(400).collect();
        return Err(RpcError::Other(format!(
            "MCP server '{}' HTTP {status} on '{method}': {snippet}",
            server.name
        )));
    }

    if request_id.is_none() || status == 202 || status == 204 {
        let _ = IncomingBody::finish(incoming_body);
        return Ok((None, new_session_id));
    }

    let expected_id = request_id.expect("checked Some");
    let msg = if content_type.starts_with("text/event-stream") {
        read_sse_response(incoming_body, &expected_id)?
    } else {
        let raw = read_all_body(incoming_body)?;
        if raw.is_empty() {
            return Err(RpcError::Other(format!(
                "MCP server '{}' returned empty body for '{method}'",
                server.name
            )));
        }
        let parsed: Value = serde_json::from_slice(&raw).map_err(|e| {
            format!(
                "MCP server '{}' returned invalid JSON for '{method}': {e}",
                server.name
            )
        })?;
        find_matching_jsonrpc_message(parsed, &expected_id).ok_or_else(|| {
            format!(
                "MCP server '{}' response missing matching JSON-RPC id for '{method}'",
                server.name
            )
        })?
    };

    let result = extract_jsonrpc_result(msg, method)?;
    Ok((Some(result), new_session_id))
}

pub fn initialize_session(server: &McpServerConfig) -> Result<McpHttpSession, String> {
    let init_params = json!({
        "protocolVersion": DEFAULT_PROTOCOL_VERSION,
        "capabilities": {},
        "clientInfo": {
            "name": "ragents-mcp-base",
            "version": env!("CARGO_PKG_VERSION"),
        }
    });
    let (res_opt, session_id) =
        post_json_rpc(server, None, "initialize", Some(next_id()), init_params).map_err(
            |e| match e {
                RpcError::SessionExpired => {
                    format!(
                        "MCP server '{}' returned HTTP 404 on initialize",
                        server.name
                    )
                }
                RpcError::Other(msg) => msg,
            },
        )?;

    let init_res = res_opt.unwrap_or(Value::Null);
    let negotiated = init_res
        .get("protocolVersion")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_PROTOCOL_VERSION)
        .to_string();

    let mut session = McpHttpSession {
        protocol_version: negotiated,
        session_id,
    };

    // Best-effort notifications/initialized per MCP Streamable HTTP spec.
    if let Err(RpcError::Other(err)) = post_json_rpc(
        server,
        Some(&mut session),
        "notifications/initialized",
        None,
        json!({}),
    ) {
        return Err(err);
    }

    Ok(session)
}

pub fn list_tools(
    server: &McpServerConfig,
    session: &mut McpHttpSession,
) -> Result<Vec<McpToolInfo>, String> {
    let mut out = Vec::new();
    let mut cursor: Option<String> = None;

    for _ in 0..MAX_TOOL_LIST_PAGES {
        let params = match cursor {
            Some(ref cur) => json!({ "cursor": cur }),
            None => json!({}),
        };
        let (res_opt, _) =
            post_json_rpc(server, Some(session), "tools/list", Some(next_id()), params).map_err(
                |e| match e {
                    RpcError::SessionExpired => {
                        format!(
                            "MCP server '{}' session expired during tools/list",
                            server.name
                        )
                    }
                    RpcError::Other(msg) => msg,
                },
            )?;

        let res = res_opt.unwrap_or(Value::Null);
        if let Some(tools) = res.get("tools").and_then(Value::as_array) {
            for t in tools {
                let Some(name) = t.get("name").and_then(Value::as_str) else {
                    continue;
                };
                let description = t
                    .get("description")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let input_schema = t
                    .get("inputSchema")
                    .cloned()
                    .unwrap_or_else(|| json!({ "type": "object", "properties": {} }));
                let read_only_hint = t
                    .get("annotations")
                    .and_then(|a| a.get("readOnlyHint"))
                    .and_then(Value::as_bool);
                out.push(McpToolInfo {
                    name: name.to_string(),
                    description,
                    input_schema,
                    read_only_hint,
                });
            }
        }

        cursor = res
            .get("nextCursor")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        if cursor.is_none() {
            break;
        }
    }

    Ok(out)
}

pub fn call_tool_once(
    server: &McpServerConfig,
    session: &mut McpHttpSession,
    raw_tool_name: &str,
    arguments: Value,
) -> Result<Value, RpcError> {
    let args = if arguments.is_object() {
        arguments
    } else {
        json!({})
    };
    let (res_opt, _) = post_json_rpc(
        server,
        Some(session),
        "tools/call",
        Some(next_id()),
        json!({
            "name": raw_tool_name,
            "arguments": args,
        }),
    )?;
    Ok(res_opt.unwrap_or(Value::Null))
}

pub fn delete_session(server: &McpServerConfig, session: &McpHttpSession) {
    if session.session_id.is_none() {
        return;
    }
    let Ok((scheme, authority, path_with_query)) = parse_http_url(&server.url) else {
        return;
    };
    let Ok(headers) = build_headers(server, Some(session), false) else {
        return;
    };
    let req = OutgoingRequest::new(headers);
    if req.set_method(&Method::Delete).is_err()
        || req.set_scheme(Some(&scheme)).is_err()
        || req.set_authority(Some(&authority)).is_err()
        || req.set_path_with_query(Some(&path_with_query)).is_err()
    {
        return;
    }
    let opts = make_request_options(Some(5_000));
    if let Ok(future_resp) = outgoing_handler::handle(req, opts) {
        let _ = await_response(future_resp, &server.url);
    }
}
