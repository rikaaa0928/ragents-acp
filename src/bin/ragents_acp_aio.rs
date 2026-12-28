use anyhow::{anyhow, Result};
use clap::{Args, Parser, Subcommand};
use ragents_acp::aio_isolation::{default_aio_state_dir, list_live_instances};
use ragents_acp::cli_common::{build_bridge_config, build_http_gateway_config, AcpSessionOptions};
use ragents_acp::embedded::{start_embedded_stack, EmbeddedStackConfig};
use ragents_acp::{
    build_v1_agent, serve_http, serve_http_uds, HttpGatewayConfig, SchedulingStrategy,
};
use std::path::PathBuf;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "ragents-acp-aio",
    version,
    about = "All-in-one ragents CLI (embedded UDS apiserver + daemon + core-worker + ACP v1)"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Start embedded UDS ragents stack and serve ACP v1 over stdio
    Stdio(AioCommonArgs),
    /// Start embedded UDS ragents stack and serve ACP v1 HTTP/SSE & WebSocket gateway
    Serve(AioServeArgs),
    /// List currently running ragents-acp-aio instances on this host
    Ps(AioPsArgs),
}

#[derive(Args, Debug, Clone)]
struct AioCommonArgs {
    /// Root state directory for workspace slots, shared WASM seeds, and runtime metadata
    #[arg(long, env = "RAGENTS_AIO_STATE_DIR")]
    state_dir: Option<PathBuf>,
    /// Pin a named persistent instance slot under this workspace (errors if already running)
    #[arg(long, env = "RAGENTS_AIO_INSTANCE_ID")]
    instance_id: Option<String>,
    /// Explicit SQLite database path (acquires exclusive .lock; errors if locked)
    #[arg(long, env = "RAGENTS_AIO_DB")]
    db: Option<PathBuf>,
    /// Use an in-memory ephemeral SQLite database and isolated temporary runtime dir
    #[arg(long, default_value_t = false)]
    ephemeral: bool,
    /// Override per-instance WASM extension cache directory
    #[arg(long, env = "RAGENTS_AIO_EXTENSIONS_DIR")]
    extensions_dir: Option<PathBuf>,
    /// Path to apiserver.toml (auto-discovered from env when omitted)
    #[arg(long, env = "RAGENTS_APISERVER_CONFIG")]
    apiserver_config: Option<PathBuf>,
    /// Path to daemon.toml (auto-discovered when omitted)
    #[arg(long, env = "RAGENTS_DAEMON_CONFIG")]
    daemon_config: Option<PathBuf>,
    /// Additional workspace directory to whitelist (repeatable; startup dir is always whitelisted)
    #[arg(long = "workdir")]
    workdirs: Vec<PathBuf>,
    /// Comma-separated allowed parent directories for workspace_path (startup dir is always added)
    #[arg(long, env = "RAGENTS_ALLOWED_WORKSPACE_DIRS")]
    allowed_workspace_dirs: Option<String>,
    /// Override automatic `/v1/models` discovery
    #[arg(long, env = "RAGENTS_AUTO_DISCOVER_MODELS")]
    auto_discover_models: Option<bool>,
    /// Disable injecting default online core WASM extensions when config omits [extensions]
    #[arg(long, default_value_t = false)]
    no_default_extensions: bool,
    #[command(flatten)]
    session: AcpSessionOptions,
}

#[derive(Args, Debug, Clone)]
struct AioServeArgs {
    #[command(flatten)]
    common: AioCommonArgs,
    /// Bind address for the ACP HTTP/SSE & WebSocket server (defaults to ephemeral loopback port)
    #[arg(
        long,
        env = "RAGENTS_AIO_LISTEN",
        default_value = "127.0.0.1:0",
        conflicts_with = "uds"
    )]
    listen: String,
    /// Bind the ACP HTTP/WS gateway to a Unix Domain Socket path instead of TCP
    #[arg(long, env = "RAGENTS_AIO_ACP_UDS")]
    uds: Option<PathBuf>,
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

#[derive(Args, Debug, Clone)]
struct AioPsArgs {
    /// Root state directory to inspect
    #[arg(long, env = "RAGENTS_AIO_STATE_DIR")]
    state_dir: Option<PathBuf>,
    /// Print JSON instead of a human-readable table
    #[arg(long, default_value_t = false)]
    json: bool,
}

async fn run_internal_worker_if_requested() -> Option<Result<()>> {
    let mut args = std::env::args().skip(1);
    if args.next().as_deref() != Some("internal-core-worker") {
        return None;
    }
    let mut ipc_addr = None;
    let mut ipc_token = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--ipc-addr" => ipc_addr = args.next(),
            "--ipc-token" => ipc_token = args.next(),
            _ => {}
        }
    }
    Some(
        async move {
            ragents_core::ensure_rustls_crypto_provider();
            let addr = ipc_addr.ok_or_else(|| anyhow!("missing --ipc-addr"))?;
            if !addr.starts_with("unix:") {
                return Err(anyhow!(
                    "ragents-acp-aio worker only accepts unix: UDS IPC, got '{addr}'"
                ));
            }
            let token = ipc_token.ok_or_else(|| anyhow!("missing --ipc-token"))?;
            ragents_core::run_subprocess_worker(&addr, &token).await?;
            Ok(())
        }
        .await,
    )
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        if let Ok(mut sigterm) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = sigterm.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

fn to_embedded_config(
    mode: &str,
    args: &AioCommonArgs,
    startup_dir: PathBuf,
) -> EmbeddedStackConfig {
    EmbeddedStackConfig {
        mode: mode.to_string(),
        state_dir: args.state_dir.clone(),
        instance_id: args.instance_id.clone(),
        db_path: args.db.clone(),
        ephemeral: args.ephemeral,
        extensions_dir: args.extensions_dir.clone(),
        node_id: args.session.node.clone(),
        auth_token: args.session.auth_token.clone(),
        apiserver_config: args.apiserver_config.clone(),
        daemon_config: args.daemon_config.clone(),
        startup_dir,
        extra_workdirs: args.workdirs.clone(),
        allowed_workspace_dirs: args.allowed_workspace_dirs.clone(),
        auto_discover_models: args.auto_discover_models,
        default_extensions: !args.no_default_extensions,
    }
}

fn build_aio_http_config(serve: &AioServeArgs) -> HttpGatewayConfig {
    use ragents_acp::cli_common::AcpHttpOptions;
    let opts = AcpHttpOptions {
        listen: serve.listen.clone(),
        path: serve.path.clone(),
        cors_origins: serve.cors_origins.clone(),
        cors_allow_any: serve.cors_allow_any,
        gateway_token: serve.gateway_token.clone(),
        ws_max_message_bytes: serve.ws_max_message_bytes,
        ws_max_frame_bytes: serve.ws_max_frame_bytes,
    };
    build_http_gateway_config(&opts)
}

fn run_ps(args: AioPsArgs) -> Result<()> {
    let state_dir = args.state_dir.unwrap_or_else(default_aio_state_dir);
    let instances = list_live_instances(&state_dir);
    if args.json {
        println!("{}", serde_json::to_string_pretty(&instances)?);
        return Ok(());
    }
    if instances.is_empty() {
        println!("No running ragents-acp-aio instances.");
        return Ok(());
    }
    for inst in instances {
        println!(
            "pid={} mode={} slot={} node={} dir={} api_uds={} acp={}",
            inst.pid,
            inst.mode,
            inst.slot,
            inst.node_id,
            inst.startup_dir,
            inst.api_uds,
            inst.acp_endpoint.as_deref().unwrap_or("stdio"),
        );
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    if let Some(worker_res) = run_internal_worker_if_requested().await {
        return worker_res;
    }

    ragents_core::ensure_rustls_crypto_provider();

    // CRITICAL for ACP stdio: ALL logs MUST go to stderr so stdout remains pure JSON-RPC!
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    let startup_dir = std::env::current_dir()?;

    match cli.command {
        Commands::Ps(ps_args) => return run_ps(ps_args),
        Commands::Stdio(common) => {
            let stack =
                start_embedded_stack(to_embedded_config("stdio", &common, startup_dir)).await?;
            let mut session_opts = common.session.clone();
            if session_opts.node.is_none() {
                session_opts.node = Some(stack.node_id.to_string());
            }
            if !session_opts.require_auth && session_opts.auth_token.is_none() {
                session_opts.auth_token = Some(stack.auth_token.clone());
            }
            let cfg = build_bridge_config(
                stack.server_url.clone(),
                &session_opts,
                SchedulingStrategy::Auto,
            )?;
            let res = agent_client_protocol::ConnectTo::connect_to(
                build_v1_agent(cfg),
                agent_client_protocol::Stdio::new(),
            )
            .await;
            stack.shutdown_and_cleanup().await;
            res?;
        }
        Commands::Serve(serve) => {
            let mut stack =
                start_embedded_stack(to_embedded_config("serve", &serve.common, startup_dir))
                    .await?;
            let mut session_opts = serve.common.session.clone();
            if session_opts.node.is_none() {
                session_opts.node = Some(stack.node_id.to_string());
            }
            if !session_opts.require_auth && session_opts.auth_token.is_none() {
                session_opts.auth_token = Some(stack.auth_token.clone());
            }
            let cfg = build_bridge_config(
                stack.server_url.clone(),
                &session_opts,
                SchedulingStrategy::Auto,
            )?;
            let http_cfg = build_aio_http_config(&serve);
            let cancel = stack.cancel.clone();
            let cancel_sig = cancel.clone();
            tokio::spawn(async move {
                wait_for_shutdown_signal().await;
                cancel_sig.cancel();
            });

            if let Some(ref uds_path) = serve.uds {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    if let Some(parent) = uds_path.parent() {
                        if !parent.as_os_str().is_empty() {
                            std::fs::create_dir_all(parent)?;
                        }
                    }
                    let _ = std::fs::remove_file(uds_path);
                    let listener = tokio::net::UnixListener::bind(uds_path)?;
                    let _ =
                        std::fs::set_permissions(uds_path, std::fs::Permissions::from_mode(0o600));
                    let endpoint = format!("unix://{}", uds_path.display());
                    stack.set_acp_endpoint(endpoint.clone())?;
                    tracing::info!(
                        acp_uds = %endpoint,
                        path = %http_cfg.path,
                        slot = %stack.slot_label,
                        api = %stack.server_url,
                        node = %stack.node_id,
                        "ragents-acp-aio HTTP/WS UDS server listening"
                    );
                    let res = serve_http_uds(listener, cfg, http_cfg, cancel).await;
                    let _ = std::fs::remove_file(uds_path);
                    stack.shutdown_and_cleanup().await;
                    res?;
                }
                #[cfg(not(unix))]
                {
                    let _ = uds_path;
                    return Err(anyhow!("--uds is only supported on Unix platforms"));
                }
            } else {
                let listener = TcpListener::bind(&serve.listen).await?;
                let bound = listener.local_addr()?;
                let endpoint = format!("http://{bound}{}", http_cfg.path);
                stack.set_acp_endpoint(endpoint.clone())?;
                tracing::info!(
                    %bound,
                    path = %http_cfg.path,
                    slot = %stack.slot_label,
                    api = %stack.server_url,
                    node = %stack.node_id,
                    "ragents-acp-aio HTTP/WS server listening"
                );
                let res = serve_http(listener, cfg, http_cfg, cancel).await;
                stack.shutdown_and_cleanup().await;
                res?;
            }
        }
    }
    Ok(())
}
