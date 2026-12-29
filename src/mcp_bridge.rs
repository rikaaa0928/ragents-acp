use crate::mcp_stdio_worker::{StdioBridgeWorker, DEFAULT_STDIO_TIMEOUT_MS};
use axum::{
    extract::{Path as AxumPath, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub use crate::mcp_stdio_worker::StdioBridgeSpec;

#[derive(Debug, Clone)]
pub struct BridgedHttpEndpoint {
    pub url: String,
    pub bearer_token: String,
}

#[derive(Clone)]
struct HttpHostState {
    workers: Arc<Mutex<HashMap<String, Arc<StdioBridgeWorker>>>>,
}

struct BridgeHttpHost {
    base_url: String,
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl Drop for BridgeHttpHost {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.task.abort();
    }
}

pub struct McpBridgeManager {
    host: tokio::sync::Mutex<Option<BridgeHttpHost>>,
    workers: Arc<Mutex<HashMap<String, Arc<StdioBridgeWorker>>>>,
    session_tokens: Mutex<HashMap<String, Vec<(String, String)>>>,
}

impl Default for McpBridgeManager {
    fn default() -> Self {
        Self::new()
    }
}

impl McpBridgeManager {
    pub fn new() -> Self {
        Self {
            host: tokio::sync::Mutex::new(None),
            workers: Arc::new(Mutex::new(HashMap::new())),
            session_tokens: Mutex::new(HashMap::new()),
        }
    }

    async fn ensure_host(&self) -> Result<String, std::io::Error> {
        let mut guard = self.host.lock().await;
        if let Some(existing) = guard.as_ref() {
            return Ok(existing.base_url.clone());
        }
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let base_url = format!("http://{addr}");
        let cancel = CancellationToken::new();
        let cancel_bg = cancel.clone();
        let app_state = HttpHostState {
            workers: Arc::clone(&self.workers),
        };
        let router = Router::new()
            .route(
                "/mcp/{token}",
                post(handle_http_post).delete(handle_http_delete),
            )
            .with_state(app_state);
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    cancel_bg.cancelled().await;
                })
                .await;
        });
        *guard = Some(BridgeHttpHost {
            base_url: base_url.clone(),
            cancel,
            task,
        });
        Ok(base_url)
    }

    pub async fn replace_session_servers(
        &self,
        acp_session_id: &str,
        specs: Vec<StdioBridgeSpec>,
    ) -> Result<Vec<(String, BridgedHttpEndpoint)>, std::io::Error> {
        if specs.is_empty() {
            self.release_session(acp_session_id).await;
            return Ok(Vec::new());
        }

        let base_url = self.ensure_host().await?;
        let old_entries = self
            .session_tokens
            .lock()
            .expect("session_tokens lock poisoned")
            .get(acp_session_id)
            .cloned()
            .unwrap_or_default();

        let mut reused_tokens: HashSet<String> = HashSet::new();
        let mut new_session_list: Vec<(String, String)> = Vec::with_capacity(specs.len());
        let mut endpoints: Vec<(String, BridgedHttpEndpoint)> = Vec::with_capacity(specs.len());

        for spec in specs {
            let existing_match = old_entries.iter().find_map(|(name, tok)| {
                if name != &spec.name {
                    return None;
                }
                let worker = self
                    .workers
                    .lock()
                    .expect("workers lock poisoned")
                    .get(tok)
                    .cloned()?;
                if worker.matches_spec(&spec) {
                    Some((tok.clone(), worker))
                } else {
                    None
                }
            });

            let token = if let Some((tok, _)) = existing_match {
                reused_tokens.insert(tok.clone());
                tok
            } else {
                let tok = format!("mcpbr_{}", Uuid::new_v4().simple());
                let worker = Arc::new(StdioBridgeWorker::new(spec.clone(), tok.clone()));
                self.workers
                    .lock()
                    .expect("workers lock poisoned")
                    .insert(tok.clone(), worker);
                tok
            };

            new_session_list.push((spec.name.clone(), token.clone()));
            endpoints.push((
                spec.name,
                BridgedHttpEndpoint {
                    url: format!("{base_url}/mcp/{token}"),
                    bearer_token: token,
                },
            ));
        }

        self.session_tokens
            .lock()
            .expect("session_tokens lock poisoned")
            .insert(acp_session_id.to_string(), new_session_list);

        let obsolete: Vec<Arc<StdioBridgeWorker>> = {
            let mut workers = self.workers.lock().expect("workers lock poisoned");
            old_entries
                .into_iter()
                .filter_map(|(_, tok)| {
                    if reused_tokens.contains(&tok) {
                        None
                    } else {
                        workers.remove(&tok)
                    }
                })
                .collect()
        };
        for worker in obsolete {
            worker.shutdown().await;
        }

        Ok(endpoints)
    }

    pub async fn release_session(&self, acp_session_id: &str) {
        let removed = self
            .session_tokens
            .lock()
            .expect("session_tokens lock poisoned")
            .remove(acp_session_id)
            .unwrap_or_default();
        let workers_to_stop: Vec<Arc<StdioBridgeWorker>> = {
            let mut workers = self.workers.lock().expect("workers lock poisoned");
            removed
                .into_iter()
                .filter_map(|(_, tok)| workers.remove(&tok))
                .collect()
        };
        for worker in workers_to_stop {
            worker.shutdown().await;
        }
    }
}

pub fn default_stdio_timeout_ms() -> u64 {
    DEFAULT_STDIO_TIMEOUT_MS
}

fn check_bearer(headers: &HeaderMap, expected_token: &str) -> bool {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| {
            s.strip_prefix("Bearer ")
                .or_else(|| s.strip_prefix("bearer "))
        })
        .map(str::trim)
        == Some(expected_token)
}

async fn handle_http_post(
    State(state): State<HttpHostState>,
    AxumPath(token): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let worker = state
        .workers
        .lock()
        .ok()
        .and_then(|m| m.get(&token).cloned());
    let Some(worker) = worker else {
        return (StatusCode::NOT_FOUND, "unknown MCP bridge").into_response();
    };
    if !check_bearer(&headers, &worker.token) {
        return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
    }
    let req_sid = headers
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    worker.handle_post(req_sid, body).await
}

async fn handle_http_delete(
    State(state): State<HttpHostState>,
    AxumPath(token): AxumPath<String>,
    headers: HeaderMap,
) -> Response {
    let worker = state
        .workers
        .lock()
        .ok()
        .and_then(|m| m.get(&token).cloned());
    let Some(worker) = worker else {
        return (StatusCode::NOT_FOUND, "unknown MCP bridge").into_response();
    };
    if !check_bearer(&headers, &worker.token) {
        return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
    }
    if let Some(sid) = headers
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        worker.drop_http_session_id(sid);
    }
    StatusCode::OK.into_response()
}
