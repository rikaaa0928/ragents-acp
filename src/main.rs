use anyhow::Result;
use clap::{Args, Parser, Subcommand};
use ragents_acp::cli_common::{
    build_bridge_config, build_http_gateway_config, AcpHttpOptions, AcpSessionOptions,
};
use ragents_acp::{build_v1_agent, serve_http, SchedulingStrategy};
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
    #[command(flatten)]
    session: AcpSessionOptions,
}

#[derive(Args, Debug, Clone)]
struct ServeArgs {
    #[command(flatten)]
    common: CommonArgs,
    #[command(flatten)]
    http: AcpHttpOptions,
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
            let cfg =
                build_bridge_config(common.server, &common.session, SchedulingStrategy::Auto)?;
            agent_client_protocol::ConnectTo::connect_to(
                build_v1_agent(cfg),
                agent_client_protocol::Stdio::new(),
            )
            .await?;
        }
        Commands::Serve(serve) => {
            let cfg = build_bridge_config(
                serve.common.server,
                &serve.common.session,
                SchedulingStrategy::Floating,
            )?;
            let http_cfg = build_http_gateway_config(&serve.http);
            let listener = TcpListener::bind(&serve.http.listen).await?;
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
