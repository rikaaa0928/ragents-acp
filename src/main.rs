use anyhow::Result;
use clap::{Args, Parser, Subcommand};
use ragents_acp::config::{parse_kv_pair, parse_queue_kind, parse_toleration};
use ragents_acp::{
    build_v1_agent, serve_http, BridgeConfig, HttpGatewayConfig, SchedulingStrategy,
};
use std::collections::BTreeMap;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "ragents-acp",
    version,
    about = "ACP v1 (Agent Client Protocol) stdio & HTTP/WS gateway for ragents"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Run an ACP v1 agent over stdio (for Zed, JetBrains, Neovim, etc.)
    Stdio(CommonArgs),
    /// Run an ACP v1 HTTP/SSE & WebSocket gateway server
    Serve(ServeArgs),
}

#[derive(Args, Debug, Clone)]
struct CommonArgs {
    /// ragents-apiserver base URL
    #[arg(
        long,
        env = "RAGENTS_SERVER_URL",
        default_value = "http://127.0.0.1:8080"
    )]
    server: String,
    /// Optional Bearer auth token for ragents-apiserver
    #[arg(long, env = "RAGENTS_AUTH_TOKEN")]
    auth_token: Option<String>,
    /// Require explicit ACP `authenticate` when no static token is supplied
    #[arg(long, env = "RAGENTS_ACP_REQUIRE_AUTH", default_value_t = false)]
    require_auth: bool,
    /// Scheduling mode for new sessions: auto, pinned, or floating
    #[arg(long, env = "RAGENTS_ACP_MODE")]
    mode: Option<SchedulingStrategy>,
    /// Target node_id when using pinned scheduling
    #[arg(long, env = "RAGENTS_NODE_ID")]
    node: Option<String>,
    /// Node selector key=value pairs for floating scheduling (repeatable)
    #[arg(long = "node-selector")]
    node_selectors: Vec<String>,
    /// Tolerations (key=value:Effect or key:Effect) for floating scheduling (repeatable)
    #[arg(long = "toleration")]
    tolerations: Vec<String>,
    /// Default model override for newly created ACP sessions
    #[arg(long, env = "RAGENTS_MODEL")]
    model: Option<String>,
    /// Default queue mode for prompts: pending or realtime
    #[arg(long, env = "RAGENTS_ACP_QUEUE_MODE", default_value = "pending")]
    queue_mode: String,
    /// Additional session metadata labels (key=value, repeatable)
    #[arg(long = "label")]
    labels: Vec<String>,
}

#[derive(Args, Debug, Clone)]
struct ServeArgs {
    #[command(flatten)]
    common: CommonArgs,
    /// Bind address for the ACP HTTP/SSE & WebSocket server
    #[arg(long, env = "RAGENTS_ACP_LISTEN", default_value = "127.0.0.1:8787")]
    listen: String,
    /// HTTP path for the ACP endpoint
    #[arg(long, env = "RAGENTS_ACP_PATH", default_value = "/acp")]
    path: String,
    /// Allowed browser CORS origin (repeatable, or comma-separated via env)
    #[arg(
        long = "cors-origin",
        env = "RAGENTS_ACP_CORS_ORIGINS",
        value_delimiter = ','
    )]
    cors_origins: Vec<String>,
    /// Allow any browser CORS origin
    #[arg(long, env = "RAGENTS_ACP_CORS_ALLOW_ANY", default_value_t = false)]
    cors_allow_any: bool,
    /// Optional Bearer token required on HTTP/WS /acp requests
    #[arg(long, env = "RAGENTS_ACP_GATEWAY_TOKEN")]
    gateway_token: Option<String>,
    /// Maximum incoming WebSocket message size in bytes
    #[arg(long)]
    ws_max_message_bytes: Option<usize>,
    /// Maximum incoming WebSocket frame size in bytes
    #[arg(long)]
    ws_max_frame_bytes: Option<usize>,
}

fn build_bridge_config(
    args: &CommonArgs,
    default_strategy: SchedulingStrategy,
) -> Result<BridgeConfig> {
    let mut node_selector = BTreeMap::new();
    for raw in &args.node_selectors {
        let (k, v) = parse_kv_pair(raw)?;
        node_selector.insert(k, v);
    }
    let mut default_labels = BTreeMap::new();
    for raw in &args.labels {
        let (k, v) = parse_kv_pair(raw)?;
        default_labels.insert(k, v);
    }
    let mut tolerations = Vec::new();
    for raw in &args.tolerations {
        tolerations.push(parse_toleration(raw)?);
    }
    Ok(BridgeConfig {
        server_url: args.server.clone(),
        auth_token: args.auth_token.clone(),
        require_auth: args.require_auth,
        scheduling: args.mode.unwrap_or(default_strategy),
        node_id: args.node.clone(),
        node_selector,
        tolerations,
        default_model: args.model.clone(),
        default_queue_mode: parse_queue_kind(&args.queue_mode)?,
        default_labels,
        ..BridgeConfig::default()
    })
}

#[tokio::main]
async fn main() -> Result<()> {
    // CRITICAL for ACP stdio: ALL logs MUST go to stderr so stdout remains pure JSON-RPC!
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    match cli.command {
        Commands::Stdio(common) => {
            let cfg = build_bridge_config(&common, SchedulingStrategy::Auto)?;
            agent_client_protocol::ConnectTo::connect_to(
                build_v1_agent(cfg),
                agent_client_protocol::Stdio::new(),
            )
            .await?;
        }
        Commands::Serve(serve) => {
            let cfg = build_bridge_config(&serve.common, SchedulingStrategy::Floating)?;
            let http_cfg = HttpGatewayConfig {
                path: serve.path,
                cors_origins: serve.cors_origins,
                cors_allow_any: serve.cors_allow_any,
                gateway_token: serve.gateway_token,
                max_ws_message_bytes: serve.ws_max_message_bytes,
                max_ws_frame_bytes: serve.ws_max_frame_bytes,
            };
            let listener = TcpListener::bind(&serve.listen).await?;
            let bound = listener.local_addr()?;
            tracing::info!(%bound, path = %http_cfg.path, "ragents-acp HTTP/WS server listening");
            let cancel = CancellationToken::new();
            let cancel_sig = cancel.clone();
            tokio::spawn(async move {
                let _ = tokio::signal::ctrl_c().await;
                cancel_sig.cancel();
            });
            serve_http(listener, cfg, http_cfg, cancel).await?;
        }
    }
    Ok(())
}
