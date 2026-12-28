use anyhow::{anyhow, Result};
use clap::{Args, Parser, Subcommand};
use ragents_acp::cli_common::{
    build_bridge_config, build_http_gateway_config, AcpHttpOptions, AcpSessionOptions,
};
use ragents_acp::embedded::{start_embedded_stack, EmbeddedStackConfig};
use ragents_acp::{build_v1_agent, serve_http, SchedulingStrategy};
use std::path::PathBuf;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "ragents-acp-aio",
    version,
    about = "All-in-one ragents CLI (embedded apiserver + daemon + core-worker + ACP v1)"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Start embedded ragents stack and serve ACP v1 over stdio
    Stdio(AioCommonArgs),
    /// Start embedded ragents stack and serve ACP v1 HTTP/SSE & WebSocket gateway
    Serve(AioServeArgs),
}

#[derive(Args, Debug, Clone)]
struct AioCommonArgs {
    /// SQLite database path (defaults to per-workspace path under XDG data dir)
    #[arg(long, env = "RAGENTS_DB")]
    db: Option<PathBuf>,
    /// Use an in-memory ephemeral SQLite database instead of persisting state
    #[arg(long, default_value_t = false)]
    ephemeral: bool,
    /// Bind address for the embedded ragents-apiserver
    #[arg(long, env = "RAGENTS_APISERVER_BIND", default_value = "127.0.0.1:0")]
    api_bind: String,
    /// Path to apiserver.toml (auto-discovered when omitted)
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
    #[command(flatten)]
    http: AcpHttpOptions,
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

fn to_embedded_config(args: &AioCommonArgs, startup_dir: PathBuf) -> EmbeddedStackConfig {
    let node_id = args
        .session
        .node
        .clone()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "node-aio".to_string());
    EmbeddedStackConfig {
        db_path: args.db.clone(),
        ephemeral: args.ephemeral,
        api_bind: args.api_bind.clone(),
        node_id,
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
        Commands::Stdio(common) => {
            let stack = start_embedded_stack(to_embedded_config(&common, startup_dir)).await?;
            let mut session_opts = common.session.clone();
            if session_opts.node.is_none() {
                session_opts.node = Some(stack.node_id.to_string());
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
            stack.shutdown();
            res?;
        }
        Commands::Serve(serve) => {
            let stack =
                start_embedded_stack(to_embedded_config(&serve.common, startup_dir)).await?;
            let mut session_opts = serve.common.session.clone();
            if session_opts.node.is_none() {
                session_opts.node = Some(stack.node_id.to_string());
            }
            let cfg = build_bridge_config(
                stack.server_url.clone(),
                &session_opts,
                SchedulingStrategy::Auto,
            )?;
            let http_cfg = build_http_gateway_config(&serve.http);
            let listener = TcpListener::bind(&serve.http.listen).await?;
            let bound = listener.local_addr()?;
            tracing::info!(
                %bound,
                path = %http_cfg.path,
                api = %stack.server_url,
                node = %stack.node_id,
                "ragents-acp-aio HTTP/WS server listening"
            );
            let cancel = stack.cancel.clone();
            let cancel_sig = cancel.clone();
            tokio::spawn(async move {
                wait_for_shutdown_signal().await;
                cancel_sig.cancel();
            });
            let res = serve_http(listener, cfg, http_cfg, cancel).await;
            stack.shutdown();
            res?;
        }
    }
    Ok(())
}
