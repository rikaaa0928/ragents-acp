use crate::auth::AuthManager;
use crate::config::{
    BridgeConfig, ANNOTATION_CWD, ANNOTATION_QUEUE_MODE, ANNOTATION_ROOT_SESSION_ID,
    CFG_DENY_ON_ASK, CFG_MODEL, CFG_QUEUE_MODE, CFG_REASONING_EFFORT, MODE_CODE,
};
use crate::mcp_bridge::McpBridgeManager;
use agent_client_protocol::v1::schema as v1;
use agent_client_protocol::Error;
use openresponses_rust::ReasoningEffort;
use ragents_client::{ClientError, RagentsClient};
use ragents_protocol::{
    ActivationId, ClusterModelsResponse, QueueKind, SchedulingMode, Session, SessionId,
    SessionPhase, SessionRole,
};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use tokio_util::sync::CancellationToken;

static NEXT_TURN_SEQ: AtomicU64 = AtomicU64::new(1);

pub fn next_turn_seq() -> u64 {
    NEXT_TURN_SEQ.fetch_add(1, Ordering::Relaxed)
}

#[derive(Debug, Clone)]
pub struct ActiveTurnState {
    pub turn_seq: u64,
    pub activation_id: ActivationId,
    pub cancel_token: CancellationToken,
}

#[derive(Debug, Clone)]
pub struct SessionSlot {
    pub acp_session_id: String,
    pub ragents_session_id: SessionId,
    pub cwd: PathBuf,
    pub queue_mode: QueueKind,
    pub last_rv: u64,
    pub active_turn: Option<ActiveTurnState>,
}

#[derive(Clone)]
pub struct ConnectionState {
    pub config: BridgeConfig,
    pub auth: AuthManager,
    pub mcp_bridge: Arc<McpBridgeManager>,
    client_caps: Arc<RwLock<Option<v1::ClientCapabilities>>>,
    client_info: Arc<RwLock<Option<v1::Implementation>>>,
    sessions: Arc<Mutex<HashMap<String, Arc<tokio::sync::Mutex<SessionSlot>>>>>,
}

impl ConnectionState {
    pub fn new(config: BridgeConfig) -> Self {
        let auth = AuthManager::new(&config);
        Self {
            config,
            auth,
            mcp_bridge: Arc::new(McpBridgeManager::new()),
            client_caps: Arc::new(RwLock::new(None)),
            client_info: Arc::new(RwLock::new(None)),
            sessions: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn set_client_init(
        &self,
        caps: Option<v1::ClientCapabilities>,
        info: Option<v1::Implementation>,
    ) {
        *self.client_caps.write().expect("caps lock poisoned") = caps;
        *self.client_info.write().expect("info lock poisoned") = info;
    }

    pub fn client_caps(&self) -> v1::ClientCapabilities {
        self.client_caps
            .read()
            .expect("caps lock poisoned")
            .clone()
            .unwrap_or_default()
    }

    pub fn client_info(&self) -> Option<v1::Implementation> {
        self.client_info.read().expect("info lock poisoned").clone()
    }

    pub fn supports_notices(&self) -> bool {
        self.client_caps()
            .session
            .as_ref()
            .is_some_and(|s| s.notices.is_some())
    }

    pub fn supports_compaction(&self) -> bool {
        self.client_caps()
            .session
            .as_ref()
            .is_some_and(|s| s.compaction.is_some())
    }

    pub fn supports_token_usage(&self) -> bool {
        self.client_caps()
            .session
            .as_ref()
            .is_some_and(|s| s.token_usage.is_some())
    }

    pub fn supports_subagents(&self) -> bool {
        self.client_caps().subagents.is_some()
    }

    pub fn register_slot(&self, slot: SessionSlot) -> Arc<tokio::sync::Mutex<SessionSlot>> {
        let key = slot.acp_session_id.clone();
        let arc = Arc::new(tokio::sync::Mutex::new(slot));
        self.sessions
            .lock()
            .expect("sessions lock poisoned")
            .insert(key, arc.clone());
        arc
    }

    pub fn get_slot(&self, session_id: &str) -> Option<Arc<tokio::sync::Mutex<SessionSlot>>> {
        self.sessions
            .lock()
            .expect("sessions lock poisoned")
            .get(session_id)
            .cloned()
    }

    pub fn remove_slot(&self, session_id: &str) -> Option<Arc<tokio::sync::Mutex<SessionSlot>>> {
        self.sessions
            .lock()
            .expect("sessions lock poisoned")
            .remove(session_id)
    }

    pub async fn resolve_tail_session(
        &self,
        client: &RagentsClient,
        raw_sid: &SessionId,
    ) -> Result<Session, Error> {
        let mut cur_id = raw_sid.clone();
        let mut visited = HashSet::new();
        for _ in 0..128 {
            if !visited.insert(cur_id.as_str().to_string()) {
                break;
            }
            let session = client
                .get_session(&cur_id)
                .await
                .map_err(map_client_error)?
                .ok_or_else(|| {
                    Error::from(v1::Error::resource_not_found(Some(cur_id.to_string())))
                })?;
            if let Some(ref next_id) = session.status.compaction.continued_in_session_id {
                cur_id = next_id.clone();
                continue;
            }
            return Ok(session);
        }
        client
            .get_session(&cur_id)
            .await
            .map_err(map_client_error)?
            .ok_or_else(|| Error::from(v1::Error::resource_not_found(Some(cur_id.to_string()))))
    }

    pub async fn resolve_session_handle(
        &self,
        client: &RagentsClient,
        acp_session_id: &v1::SessionId,
    ) -> Result<(Arc<tokio::sync::Mutex<SessionSlot>>, Session), Error> {
        let acp_id = acp_session_id.0.as_ref();
        if let Some(slot_arc) = self.get_slot(acp_id) {
            let sid = {
                let g = slot_arc.lock().await;
                g.ragents_session_id.clone()
            };
            let session = self.resolve_tail_session(client, &sid).await?;
            let tail_sid = SessionId::new(&session.metadata.id);
            if tail_sid != sid {
                let mut g = slot_arc.lock().await;
                g.ragents_session_id = tail_sid;
            }
            return Ok((slot_arc, session));
        }

        let sid = SessionId::new(acp_id);
        let session = self.resolve_tail_session(client, &sid).await?;
        let cwd = session_cwd(&session);
        let queue_mode = session
            .metadata
            .annotations
            .get(ANNOTATION_QUEUE_MODE)
            .and_then(|s| match s.as_str() {
                "realtime" => Some(QueueKind::Realtime),
                "pending" => Some(QueueKind::Pending),
                _ => None,
            })
            .unwrap_or(self.config.default_queue_mode);
        let slot_arc = self.register_slot(SessionSlot {
            acp_session_id: acp_id.to_string(),
            ragents_session_id: SessionId::new(&session.metadata.id),
            cwd,
            queue_mode,
            last_rv: session.metadata.resource_version.value(),
            active_turn: None,
        });
        Ok((slot_arc, session))
    }

    pub fn build_mode_state(&self) -> v1::SessionModeState {
        v1::SessionModeState::new(
            v1::SessionModeId::new(MODE_CODE),
            vec![v1::SessionMode::new(MODE_CODE, "Code")
                .description("Standard ragents sandbox execution mode.")],
        )
    }

    pub fn build_config_options(
        &self,
        models: &ClusterModelsResponse,
        session: Option<&Session>,
        queue_mode: QueueKind,
    ) -> Vec<v1::SessionConfigOption> {
        let mut model_names: Vec<(String, Option<String>)> = models
            .models
            .iter()
            .map(|m| {
                let desc = if !m.available_on_nodes.is_empty() {
                    let names: Vec<&str> =
                        m.available_on_nodes.iter().map(|n| n.as_str()).collect();
                    Some(format!("Nodes: {}", names.join(", ")))
                } else {
                    Some("Cluster catalog".to_string())
                };
                (m.id.clone(), desc)
            })
            .collect();

        let current_model = session
            .and_then(|s| s.mut_spec.model.as_ref().map(|m| m.name.clone()))
            .or_else(|| self.config.default_model.clone())
            .or_else(|| models.default_model.clone())
            .or_else(|| model_names.first().map(|(id, _)| id.clone()))
            .unwrap_or_else(|| "default".to_string());

        if !model_names.iter().any(|(id, _)| id == &current_model) {
            model_names.insert(0, (current_model.clone(), Some("Active model".to_string())));
        }

        let model_opts: Vec<v1::SessionConfigSelectOption> = model_names
            .into_iter()
            .map(|(id, desc)| {
                let opt = v1::SessionConfigSelectOption::new(id.clone(), id);
                if let Some(d) = desc {
                    opt.description(d)
                } else {
                    opt
                }
            })
            .collect();

        let current_effort = session
            .and_then(|s| s.mut_spec.model.as_ref())
            .and_then(|m| m.reasoning.as_ref())
            .and_then(|r| r.effort.as_ref())
            .map(|e| match e {
                ReasoningEffort::None => "none",
                ReasoningEffort::Low => "low",
                ReasoningEffort::Medium => "medium",
                ReasoningEffort::High => "high",
                ReasoningEffort::Xhigh => "xhigh",
            })
            .unwrap_or("default");

        let effort_opts = vec![
            v1::SessionConfigSelectOption::new("default", "Default")
                .description("Use provider/model default reasoning budget"),
            v1::SessionConfigSelectOption::new("none", "None"),
            v1::SessionConfigSelectOption::new("low", "Low"),
            v1::SessionConfigSelectOption::new("medium", "Medium"),
            v1::SessionConfigSelectOption::new("high", "High"),
            v1::SessionConfigSelectOption::new("xhigh", "Extra High"),
        ];

        let queue_opts = vec![
            v1::SessionConfigSelectOption::new("pending", "Pending (FIFO)")
                .description("Queue messages cleanly into isolated activations"),
            v1::SessionConfigSelectOption::new("realtime", "Realtime (Mid-turn)")
                .description("Drain into active turn boundaries when busy"),
        ];

        let deny_on_ask = session
            .and_then(|s| s.mut_spec.permissions.deny_on_ask)
            .unwrap_or(false);

        vec![
            v1::SessionConfigOption::select(CFG_MODEL, "Model", current_model, model_opts)
                .category(v1::SessionConfigOptionCategory::Model)
                .description("LLM model executed by ragents-daemon"),
            v1::SessionConfigOption::select(
                CFG_REASONING_EFFORT,
                "Reasoning Effort",
                current_effort,
                effort_opts,
            )
            .category(v1::SessionConfigOptionCategory::ThoughtLevel)
            .description("OpenResponses reasoning effort level"),
            v1::SessionConfigOption::select(
                CFG_QUEUE_MODE,
                "Queue Mode",
                queue_mode.as_str(),
                queue_opts,
            )
            .category(v1::SessionConfigOptionCategory::Other("queue_mode".into()))
            .description("Enqueue prompts to Pending FIFO or Realtime turn injection"),
            v1::SessionConfigOption::boolean(CFG_DENY_ON_ASK, "Deny on Ask", deny_on_ask)
                .category(v1::SessionConfigOptionCategory::Other("permissions".into()))
                .description(
                    "Auto-deny unapproved capabilities instead of prompting interactively",
                ),
        ]
    }
}

pub fn session_cwd(session: &Session) -> PathBuf {
    match &session.spec.scheduling {
        SchedulingMode::Pinned { workspace_path, .. } => workspace_path.clone(),
        SchedulingMode::Floating { .. } => session
            .metadata
            .annotations
            .get(ANNOTATION_CWD)
            .map(PathBuf::from)
            .or_else(|| session.mut_spec.extra_tmp_dirs.first().cloned())
            .unwrap_or_else(|| PathBuf::from("/")),
    }
}

pub fn is_user_facing_session(session: &Session) -> bool {
    session.status.compaction.role == SessionRole::Working
        && session.status.compaction.continued_in_session_id.is_none()
        && session.status.phase != SessionPhase::Corrupted
}

pub fn stable_acp_session_id(session: &Session, by_id: &HashMap<&str, &Session>) -> String {
    if let Some(root) = session.metadata.annotations.get(ANNOTATION_ROOT_SESSION_ID) {
        let trimmed = root.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    let mut cur = session;
    let mut visited = HashSet::new();
    visited.insert(cur.metadata.id.as_str());
    for _ in 0..128 {
        let Some(ref prev_id) = cur.status.compaction.compacted_from_session_id else {
            break;
        };
        if !visited.insert(prev_id.as_str()) {
            break;
        }
        let Some(prev) = by_id.get(prev_id.as_str()).copied() else {
            break;
        };
        if prev.status.compaction.role != SessionRole::Working {
            break;
        }
        cur = prev;
    }
    cur.metadata.id.clone()
}

pub fn map_client_error(err: ClientError) -> Error {
    match err {
        ClientError::Api { status: 401, .. } => Error::auth_required(),
        ClientError::Api {
            status: 403,
            message,
        } => Error::auth_required().data(message),
        ClientError::Api {
            status: 404,
            message,
        } => Error::from(v1::Error::resource_not_found(Some(message))),
        ClientError::Api {
            status: 400,
            message,
        } => Error::invalid_params().data(message),
        ClientError::Api {
            status: 409,
            message,
        } => Error::invalid_request().data(message),
        ClientError::Api { status, message } => {
            Error::internal_error().data(format!("ragents API error ({status}): {message}"))
        }
        other => Error::internal_error().data(other.to_string()),
    }
}
