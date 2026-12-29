use axum::{http::StatusCode, response::IntoResponse, response::Response, Json};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use uuid::Uuid;

pub const DEFAULT_STDIO_TIMEOUT_MS: u64 = 60_000;
const BRIDGE_INIT_TIMEOUT_MS: u64 = 30_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StdioBridgeSpec {
    pub name: String,
    pub command: PathBuf,
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
    pub cwd: PathBuf,
    pub timeout_ms: u64,
}

struct LiveStdioProcess {
    child: tokio::sync::Mutex<Child>,
    stdin_tx: mpsc::UnboundedSender<String>,
    pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Value>>>>,
    next_wire_id: AtomicU64,
    cached_init_result: Value,
    initialized_notif_sent: AtomicBool,
    exited: Arc<AtomicBool>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl LiveStdioProcess {
    async fn shutdown(&self) {
        if let Ok(mut tasks) = self.tasks.lock() {
            for handle in tasks.drain(..) {
                handle.abort();
            }
        }
        if let Ok(mut guard) = self.child.try_lock() {
            let _ = guard.start_kill();
        } else {
            let mut guard = self.child.lock().await;
            let _ = guard.start_kill();
        }
        if let Ok(mut pend) = self.pending.lock() {
            pend.clear();
        }
    }
}

impl Drop for LiveStdioProcess {
    fn drop(&mut self) {
        if let Ok(mut tasks) = self.tasks.lock() {
            for handle in tasks.drain(..) {
                handle.abort();
            }
        }
        if let Ok(mut guard) = self.child.try_lock() {
            let _ = guard.start_kill();
        }
    }
}

pub(crate) struct StdioBridgeWorker {
    spec: StdioBridgeSpec,
    pub(crate) token: String,
    active_session_ids: Mutex<HashSet<String>>,
    lifecycle: tokio::sync::Mutex<Option<Arc<LiveStdioProcess>>>,
}

impl StdioBridgeWorker {
    pub(crate) fn new(spec: StdioBridgeSpec, token: String) -> Self {
        Self {
            spec,
            token,
            active_session_ids: Mutex::new(HashSet::new()),
            lifecycle: tokio::sync::Mutex::new(None),
        }
    }

    pub(crate) fn matches_spec(&self, other: &StdioBridgeSpec) -> bool {
        &self.spec == other
    }

    fn issue_http_session_id(&self) -> String {
        let sid = format!("br_{}", Uuid::new_v4().simple());
        if let Ok(mut set) = self.active_session_ids.lock() {
            set.insert(sid.clone());
        }
        sid
    }

    fn has_http_session_id(&self, sid: &str) -> bool {
        self.active_session_ids
            .lock()
            .map(|set| set.contains(sid))
            .unwrap_or(false)
    }

    pub(crate) fn drop_http_session_id(&self, sid: &str) {
        if let Ok(mut set) = self.active_session_ids.lock() {
            set.remove(sid);
        }
    }

    pub(crate) async fn shutdown(&self) {
        if let Ok(mut set) = self.active_session_ids.lock() {
            set.clear();
        }
        let prev = self.lifecycle.lock().await.take();
        if let Some(live) = prev {
            live.shutdown().await;
        }
    }

    async fn ensure_initialized(
        &self,
        init_params: Value,
    ) -> Result<(Arc<LiveStdioProcess>, Value, String), (StatusCode, String)> {
        let mut guard = self.lifecycle.lock().await;
        if let Some(existing) = guard.as_ref() {
            let still_running = !existing.exited.load(Ordering::Acquire)
                && matches!(existing.child.lock().await.try_wait(), Ok(None));
            if still_running {
                let sid = self.issue_http_session_id();
                let res = existing.cached_init_result.clone();
                return Ok((Arc::clone(existing), res, sid));
            }
            let old = guard.take();
            if let Some(live) = old {
                live.shutdown().await;
            }
        }

        let live = spawn_and_init_child(&self.spec, init_params)
            .await
            .map_err(|err| (StatusCode::BAD_GATEWAY, err))?;
        let res = live.cached_init_result.clone();
        *guard = Some(Arc::clone(&live));
        let sid = self.issue_http_session_id();
        Ok((live, res, sid))
    }

    pub(crate) async fn handle_post(&self, req_session_id: Option<&str>, body: Value) -> Response {
        let method = body.get("method").and_then(Value::as_str).unwrap_or("");
        let client_id = body.get("id").cloned();

        if method == "initialize" {
            let params = body.get("params").cloned().unwrap_or_else(|| json!({}));
            return match self.ensure_initialized(params).await {
                Ok((_, result, sid)) => (
                    StatusCode::OK,
                    [("mcp-session-id", sid)],
                    Json(json!({
                        "jsonrpc": "2.0",
                        "id": client_id.unwrap_or(Value::Null),
                        "result": result,
                    })),
                )
                    .into_response(),
                Err((status, msg)) => (status, msg).into_response(),
            };
        }

        if let Some(sid) = req_session_id {
            if !self.has_http_session_id(sid) {
                return (StatusCode::NOT_FOUND, "unknown mcp-session-id").into_response();
            }
        }

        let live = {
            let guard = self.lifecycle.lock().await;
            guard.clone()
        };
        let Some(live) = live else {
            return (
                StatusCode::BAD_REQUEST,
                "MCP stdio server not initialized yet",
            )
                .into_response();
        };
        if live.exited.load(Ordering::Acquire) {
            return (
                StatusCode::BAD_GATEWAY,
                format!("MCP stdio server '{}' exited", self.spec.name),
            )
                .into_response();
        }

        if client_id.is_none() {
            if method == "notifications/initialized"
                && live.initialized_notif_sent.swap(true, Ordering::AcqRel)
            {
                return StatusCode::ACCEPTED.into_response();
            }
            let Ok(line) = serde_json::to_string(&body) else {
                return (StatusCode::BAD_REQUEST, "invalid JSON-RPC notification").into_response();
            };
            if live.stdin_tx.send(line).is_err() {
                return (
                    StatusCode::BAD_GATEWAY,
                    format!("MCP stdio server '{}' stdin closed", self.spec.name),
                )
                    .into_response();
            }
            return StatusCode::ACCEPTED.into_response();
        }

        let Some(mut obj) = body.as_object().cloned() else {
            return (
                StatusCode::BAD_REQUEST,
                "JSON-RPC payload must be an object",
            )
                .into_response();
        };
        let original_id = client_id.expect("checked Some");
        let wire_id = live.next_wire_id.fetch_add(1, Ordering::Relaxed);
        obj.insert("id".to_string(), Value::from(wire_id));
        let Ok(line) = serde_json::to_string(&Value::Object(obj)) else {
            return (
                StatusCode::BAD_REQUEST,
                "failed to serialize JSON-RPC request",
            )
                .into_response();
        };

        let (tx, rx) = oneshot::channel();
        {
            let Ok(mut pend) = live.pending.lock() else {
                return (StatusCode::INTERNAL_SERVER_ERROR, "pending map poisoned").into_response();
            };
            pend.insert(wire_id, tx);
        }

        if live.stdin_tx.send(line).is_err() {
            if let Ok(mut pend) = live.pending.lock() {
                pend.remove(&wire_id);
            }
            return (
                StatusCode::BAD_GATEWAY,
                format!("MCP stdio server '{}' stdin closed", self.spec.name),
            )
                .into_response();
        }

        let timeout = Duration::from_millis(self.spec.timeout_ms);
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(mut resp)) => {
                if let Some(map) = resp.as_object_mut() {
                    map.insert("id".to_string(), original_id);
                }
                (StatusCode::OK, Json(resp)).into_response()
            }
            Ok(Err(_)) => (
                StatusCode::BAD_GATEWAY,
                format!(
                    "MCP stdio server '{}' terminated while handling '{method}'",
                    self.spec.name
                ),
            )
                .into_response(),
            Err(_) => {
                if let Ok(mut pend) = live.pending.lock() {
                    pend.remove(&wire_id);
                }
                (
                    StatusCode::GATEWAY_TIMEOUT,
                    format!(
                        "MCP stdio server '{}' timed out on '{method}' after {}ms",
                        self.spec.name, self.spec.timeout_ms
                    ),
                )
                    .into_response()
            }
        }
    }
}

async fn spawn_and_init_child(
    spec: &StdioBridgeSpec,
    init_params: Value,
) -> Result<Arc<LiveStdioProcess>, String> {
    let mut cmd = Command::new(&spec.command);
    cmd.args(&spec.args)
        .current_dir(&spec.cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    for (k, v) in &spec.env {
        cmd.env(k, v);
    }

    let mut child = cmd.spawn().map_err(|e| {
        format!(
            "failed to spawn stdio MCP '{}' ({}): {e}",
            spec.name,
            spec.command.display()
        )
    })?;
    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| format!("stdio MCP '{}' missing stdin pipe", spec.name))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| format!("stdio MCP '{}' missing stdout pipe", spec.name))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| format!("stdio MCP '{}' missing stderr pipe", spec.name))?;

    let (stdin_tx, stdin_rx) = mpsc::unbounded_channel::<String>();
    let pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Value>>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let exited = Arc::new(AtomicBool::new(false));

    let writer_task = spawn_stdin_writer(stdin, stdin_rx, spec.name.clone());
    let stdout_task = spawn_stdout_reader(
        stdout,
        Arc::clone(&pending),
        stdin_tx.clone(),
        Arc::clone(&exited),
        spec.name.clone(),
    );
    let stderr_task = spawn_stderr_drain(stderr, spec.name.clone());

    let wire_id = 1u64;
    let (tx, rx) = oneshot::channel();
    pending
        .lock()
        .map_err(|_| "pending lock poisoned".to_string())?
        .insert(wire_id, tx);

    let init_line = serde_json::to_string(&json!({
        "jsonrpc": "2.0",
        "id": wire_id,
        "method": "initialize",
        "params": init_params,
    }))
    .map_err(|e| e.to_string())?;

    if stdin_tx.send(init_line).is_err() {
        let _ = child.start_kill();
        return Err(format!(
            "stdio MCP '{}' closed stdin immediately",
            spec.name
        ));
    }

    let resp = match tokio::time::timeout(Duration::from_millis(BRIDGE_INIT_TIMEOUT_MS), rx).await {
        Ok(Ok(v)) => v,
        Ok(Err(_)) => {
            writer_task.abort();
            stdout_task.abort();
            stderr_task.abort();
            let _ = child.start_kill();
            return Err(format!(
                "stdio MCP '{}' exited before responding to initialize",
                spec.name
            ));
        }
        Err(_) => {
            writer_task.abort();
            stdout_task.abort();
            stderr_task.abort();
            let _ = child.start_kill();
            return Err(format!(
                "stdio MCP '{}' timed out during initialize",
                spec.name
            ));
        }
    };

    if let Some(err) = resp.get("error") {
        writer_task.abort();
        stdout_task.abort();
        stderr_task.abort();
        let _ = child.start_kill();
        return Err(format!(
            "stdio MCP '{}' initialize returned error: {err}",
            spec.name
        ));
    }

    let result = resp.get("result").cloned().unwrap_or(Value::Null);
    Ok(Arc::new(LiveStdioProcess {
        child: tokio::sync::Mutex::new(child),
        stdin_tx,
        pending,
        next_wire_id: AtomicU64::new(2),
        cached_init_result: result,
        initialized_notif_sent: AtomicBool::new(false),
        exited,
        tasks: Mutex::new(vec![writer_task, stdout_task, stderr_task]),
    }))
}

fn spawn_stdin_writer(
    mut stdin: ChildStdin,
    mut rx: mpsc::UnboundedReceiver<String>,
    server_name: String,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(line) = rx.recv().await {
            if let Err(err) = stdin.write_all(line.as_bytes()).await {
                tracing::debug!(%server_name, %err, "stdio MCP stdin write failed");
                break;
            }
            if let Err(err) = stdin.write_all(b"\n").await {
                tracing::debug!(%server_name, %err, "stdio MCP stdin newline failed");
                break;
            }
            if let Err(err) = stdin.flush().await {
                tracing::debug!(%server_name, %err, "stdio MCP stdin flush failed");
                break;
            }
        }
    })
}

fn spawn_stdout_reader(
    stdout: tokio::process::ChildStdout,
    pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Value>>>>,
    stdin_tx: mpsc::UnboundedSender<String>,
    exited: Arc<AtomicBool>,
    server_name: String,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut lines = BufReader::new(stdout).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
                tracing::debug!(%server_name, line = %trimmed, "ignoring non-JSON stdout from stdio MCP");
                continue;
            };
            if let (Some(req_id), Some(method)) =
                (val.get("id"), val.get("method").and_then(Value::as_str))
            {
                let reply = if method == "ping" {
                    json!({ "jsonrpc": "2.0", "id": req_id, "result": {} })
                } else {
                    json!({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": { "code": -32601, "message": format!("method '{method}' not supported by ACP bridge") }
                    })
                };
                if let Ok(raw) = serde_json::to_string(&reply) {
                    let _ = stdin_tx.send(raw);
                }
                continue;
            }
            if let Some(wire_id) = val.get("id").and_then(Value::as_u64) {
                if let Some(tx) = pending.lock().ok().and_then(|mut m| m.remove(&wire_id)) {
                    let _ = tx.send(val);
                }
            }
        }
        exited.store(true, Ordering::Release);
        if let Ok(mut pend) = pending.lock() {
            pend.clear();
        }
    })
}

fn spawn_stderr_drain(stderr: tokio::process::ChildStderr, server_name: String) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut lines = BufReader::new(stderr).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let trimmed = line.trim();
            if !trimmed.is_empty() {
                tracing::debug!(%server_name, stderr = %trimmed, "stdio MCP stderr");
            }
        }
    })
}
