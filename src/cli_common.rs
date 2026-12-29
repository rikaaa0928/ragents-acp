use crate::config::{parse_kv_pair, parse_queue_kind, parse_toleration};
use crate::mcp_session::DEFAULT_MCP_EXTENSION_ID;
use crate::{BridgeConfig, HttpGatewayConfig, McpStdioPolicy, SchedulingStrategy};
use anyhow::Result;
use clap::Args;
use std::collections::BTreeMap;

#[derive(Args, Debug, Clone)]
pub struct AcpSessionOptions {
    /// Optional Bearer auth token for ragents-apiserver
    #[arg(long, env = "RAGENTS_AUTH_TOKEN")]
    pub auth_token: Option<String>,
    /// Require explicit ACP `authenticate` when no static token is supplied
    #[arg(long, env = "RAGENTS_ACP_REQUIRE_AUTH", default_value_t = false)]
    pub require_auth: bool,
    /// Scheduling mode for new sessions: auto, pinned, or floating
    #[arg(long, env = "RAGENTS_ACP_MODE")]
    pub mode: Option<SchedulingStrategy>,
    /// Target node_id when using pinned scheduling
    #[arg(long, env = "RAGENTS_NODE_ID")]
    pub node: Option<String>,
    /// Node selector key=value pairs for floating scheduling (repeatable)
    #[arg(long = "node-selector")]
    pub node_selectors: Vec<String>,
    /// Tolerations (key=value:Effect or key:Effect) for floating scheduling (repeatable)
    #[arg(long = "toleration")]
    pub tolerations: Vec<String>,
    /// Default model override for newly created ACP sessions
    #[arg(long, env = "RAGENTS_MODEL")]
    pub model: Option<String>,
    /// Default queue mode for prompts: pending or realtime
    #[arg(long, env = "RAGENTS_ACP_QUEUE_MODE", default_value = "pending")]
    pub queue_mode: String,
    /// Additional session metadata labels (key=value, repeatable)
    #[arg(long = "label")]
    pub labels: Vec<String>,
    /// Canonical extension ID providing ACP Streamable HTTP MCP support
    #[arg(
        long,
        env = "RAGENTS_ACP_MCP_EXTENSION_ID",
        default_value = DEFAULT_MCP_EXTENSION_ID
    )]
    pub mcp_extension_id: String,
    /// Policy for client-supplied stdio mcpServers: auto, bridge, ignore, or reject
    #[arg(long, env = "RAGENTS_ACP_MCP_STDIO_POLICY", default_value = "auto")]
    pub mcp_stdio_policy: McpStdioPolicy,
    /// Pre-allow http_hosts for user-supplied ACP mcpServers instead of asking on first call
    #[arg(long, env = "RAGENTS_ACP_AUTO_ALLOW_MCP_HTTP", default_value_t = false)]
    pub auto_allow_mcp_http: bool,
}

#[derive(Args, Debug, Clone)]
pub struct AcpHttpOptions {
    /// Bind address for the ACP HTTP/SSE & WebSocket server
    #[arg(long, env = "RAGENTS_ACP_LISTEN", default_value = "127.0.0.1:8787")]
    pub listen: String,
    /// HTTP path for the ACP endpoint
    #[arg(long, env = "RAGENTS_ACP_PATH", default_value = "/acp")]
    pub path: String,
    /// Allowed browser CORS origin (repeatable, or comma-separated via env)
    #[arg(
        long = "cors-origin",
        env = "RAGENTS_ACP_CORS_ORIGINS",
        value_delimiter = ','
    )]
    pub cors_origins: Vec<String>,
    /// Allow any browser CORS origin
    #[arg(long, env = "RAGENTS_ACP_CORS_ALLOW_ANY", default_value_t = false)]
    pub cors_allow_any: bool,
    /// Optional Bearer token required on HTTP/WS /acp requests
    #[arg(long, env = "RAGENTS_ACP_GATEWAY_TOKEN")]
    pub gateway_token: Option<String>,
    /// Maximum incoming WebSocket message size in bytes
    #[arg(long)]
    pub ws_max_message_bytes: Option<usize>,
    /// Maximum incoming WebSocket frame size in bytes
    #[arg(long)]
    pub ws_max_frame_bytes: Option<usize>,
}

pub fn build_bridge_config(
    server_url: String,
    opts: &AcpSessionOptions,
    default_strategy: SchedulingStrategy,
) -> Result<BridgeConfig> {
    let mut node_selector = BTreeMap::new();
    for raw in &opts.node_selectors {
        let (k, v) = parse_kv_pair(raw)?;
        node_selector.insert(k, v);
    }
    let mut default_labels = BTreeMap::new();
    for raw in &opts.labels {
        let (k, v) = parse_kv_pair(raw)?;
        default_labels.insert(k, v);
    }
    let mut tolerations = Vec::new();
    for raw in &opts.tolerations {
        tolerations.push(parse_toleration(raw)?);
    }
    Ok(BridgeConfig {
        server_url,
        auth_token: opts.auth_token.clone(),
        require_auth: opts.require_auth,
        scheduling: opts.mode.unwrap_or(default_strategy),
        node_id: opts.node.clone(),
        node_selector,
        tolerations,
        default_model: opts.model.clone(),
        default_queue_mode: parse_queue_kind(&opts.queue_mode)?,
        default_labels,
        mcp_extension_id: opts.mcp_extension_id.clone(),
        mcp_stdio_policy: opts.mcp_stdio_policy,
        auto_allow_mcp_http: opts.auto_allow_mcp_http,
        ..BridgeConfig::default()
    })
}

pub fn build_http_gateway_config(opts: &AcpHttpOptions) -> HttpGatewayConfig {
    HttpGatewayConfig {
        path: opts.path.clone(),
        cors_origins: opts.cors_origins.clone(),
        cors_allow_any: opts.cors_allow_any,
        gateway_token: opts.gateway_token.clone(),
        max_ws_message_bytes: opts.ws_max_message_bytes,
        max_ws_frame_bytes: opts.ws_max_frame_bytes,
    }
}
