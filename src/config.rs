use crate::mcp_session::{McpStdioPolicy, DEFAULT_MCP_EXTENSION_ID};
use anyhow::{bail, Result};
use ragents_protocol::{QueueKind, TaintEffect, Toleration, TolerationOperator};
use std::collections::BTreeMap;
use std::str::FromStr;

pub const MODE_CODE: &str = "code";

pub const CFG_MODEL: &str = "model";
pub const CFG_REASONING_EFFORT: &str = "reasoning_effort";
pub const CFG_QUEUE_MODE: &str = "queue_mode";
pub const CFG_DENY_ON_ASK: &str = "deny_on_ask";

pub const ANNOTATION_CWD: &str = "acp.cwd";
pub const ANNOTATION_TITLE: &str = "acp.title";
pub const ANNOTATION_QUEUE_MODE: &str = "acp.queue_mode";
pub const ANNOTATION_ROOT_SESSION_ID: &str = "acp.root_session_id";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SchedulingStrategy {
    #[default]
    Auto,
    Pinned,
    Floating,
}

impl FromStr for SchedulingStrategy {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "pinned" => Ok(Self::Pinned),
            "floating" => Ok(Self::Floating),
            other => Err(format!(
                "invalid scheduling mode '{other}', expected auto, pinned, or floating"
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub struct BridgeConfig {
    pub server_url: String,
    pub auth_token: Option<String>,
    pub require_auth: bool,
    pub scheduling: SchedulingStrategy,
    pub node_id: Option<String>,
    pub node_selector: BTreeMap<String, String>,
    pub tolerations: Vec<Toleration>,
    pub default_model: Option<String>,
    pub default_queue_mode: QueueKind,
    pub default_labels: BTreeMap<String, String>,
    pub agent_name: String,
    pub agent_title: String,
    pub agent_version: String,
    pub mcp_extension_id: String,
    pub mcp_stdio_policy: McpStdioPolicy,
    pub auto_allow_mcp_http: bool,
}

impl Default for BridgeConfig {
    fn default() -> Self {
        Self {
            server_url: "http://127.0.0.1:8080".to_string(),
            auth_token: None,
            require_auth: false,
            scheduling: SchedulingStrategy::Auto,
            node_id: None,
            node_selector: BTreeMap::new(),
            tolerations: Vec::new(),
            default_model: None,
            default_queue_mode: QueueKind::Pending,
            default_labels: BTreeMap::new(),
            agent_name: "ragents-acp".to_string(),
            agent_title: "ragents ACP Agent".to_string(),
            agent_version: env!("CARGO_PKG_VERSION").to_string(),
            mcp_extension_id: DEFAULT_MCP_EXTENSION_ID.to_string(),
            mcp_stdio_policy: McpStdioPolicy::Auto,
            auto_allow_mcp_http: false,
        }
    }
}

pub fn parse_kv_pair(raw: &str) -> Result<(String, String)> {
    let Some((k, v)) = raw.split_once('=') else {
        bail!("expected key=value, got '{raw}'");
    };
    let key = k.trim();
    if key.is_empty() {
        bail!("empty key in '{raw}'");
    }
    Ok((key.to_string(), v.trim().to_string()))
}

pub fn parse_queue_kind(raw: &str) -> Result<QueueKind> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "pending" => Ok(QueueKind::Pending),
        "realtime" => Ok(QueueKind::Realtime),
        other => bail!("invalid queue mode '{other}', expected pending or realtime"),
    }
}

pub fn parse_toleration(raw: &str) -> Result<Toleration> {
    let (lhs, effect) = match raw.rsplit_once(':') {
        Some((left, eff_str)) => {
            let eff = match eff_str.trim() {
                "NoSchedule" | "no_schedule" => Some(TaintEffect::NoSchedule),
                "NoExecute" | "no_execute" => Some(TaintEffect::NoExecute),
                other => {
                    bail!("invalid toleration effect '{other}', expected NoSchedule or NoExecute")
                }
            };
            (left.trim(), eff)
        }
        None => (raw.trim(), None),
    };

    if lhs.is_empty() {
        bail!("empty toleration expression '{raw}'");
    }

    if let Some((key, value)) = lhs.split_once('=') {
        let key = key.trim();
        if key.is_empty() {
            bail!("empty toleration key in '{raw}'");
        }
        Ok(Toleration {
            key: Some(key.to_string()),
            operator: TolerationOperator::Equal,
            value: Some(value.trim().to_string()),
            effect,
        })
    } else {
        Ok(Toleration {
            key: Some(lhs.to_string()),
            operator: TolerationOperator::Exists,
            value: None,
            effect,
        })
    }
}
