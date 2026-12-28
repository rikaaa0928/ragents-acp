use crate::agent::build_v1_agent;
use crate::config::BridgeConfig;
use agent_client_protocol_http::{AcpHttpServer, CorsOptions, ServerOptions};
use anyhow::Result;
use axum::{
    extract::{Request, State},
    http::{header, Method, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    Router,
};
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone)]
pub struct HttpGatewayConfig {
    pub path: String,
    pub cors_origins: Vec<String>,
    pub cors_allow_any: bool,
    pub gateway_token: Option<String>,
    pub max_ws_message_bytes: Option<usize>,
    pub max_ws_frame_bytes: Option<usize>,
}

impl Default for HttpGatewayConfig {
    fn default() -> Self {
        Self {
            path: "/acp".to_string(),
            cors_origins: Vec::new(),
            cors_allow_any: false,
            gateway_token: None,
            max_ws_message_bytes: None,
            max_ws_frame_bytes: None,
        }
    }
}

pub fn build_http_router(
    bridge_config: BridgeConfig,
    http_cfg: HttpGatewayConfig,
) -> Result<Router> {
    let cors = if http_cfg.cors_allow_any {
        CorsOptions::allow_any_origin()
    } else if !http_cfg.cors_origins.is_empty() {
        CorsOptions::allow_origins(http_cfg.cors_origins)?
    } else {
        CorsOptions::disabled()
    };

    let mut options = ServerOptions::default()
        .with_path(http_cfg.path.clone())
        .with_cors(cors)
        .with_health_endpoint(true);

    if let Some(limit) = http_cfg.max_ws_message_bytes.and_then(NonZeroUsize::new) {
        options = options.with_max_websocket_message_size(limit);
    }
    if let Some(limit) = http_cfg.max_ws_frame_bytes.and_then(NonZeroUsize::new) {
        options = options.with_max_websocket_frame_size(limit);
    }

    let router = AcpHttpServer::new(move || build_v1_agent(bridge_config.clone()))
        .with_options(options)
        .into_router();

    if let Some(expected) = http_cfg.gateway_token {
        let expected = Arc::new(expected);
        Ok(router.layer(middleware::from_fn_with_state(
            expected,
            require_gateway_bearer,
        )))
    } else {
        Ok(router)
    }
}

async fn require_gateway_bearer(
    State(expected): State<Arc<String>>,
    req: Request,
    next: Next,
) -> Response {
    if req.method() == Method::OPTIONS || req.uri().path() == "/health" {
        return next.run(req).await;
    }
    let auth_header = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    let authorized = auth_header
        .and_then(|s| {
            s.strip_prefix("Bearer ")
                .or_else(|| s.strip_prefix("bearer "))
        })
        .map(str::trim)
        == Some(expected.as_str());
    if !authorized {
        return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
    }
    next.run(req).await
}

pub async fn serve_http(
    listener: TcpListener,
    bridge_config: BridgeConfig,
    http_cfg: HttpGatewayConfig,
    cancel: CancellationToken,
) -> Result<SocketAddr> {
    let addr = listener.local_addr()?;
    let router = build_http_router(bridge_config, http_cfg)?;
    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            cancel.cancelled().await;
        })
        .await?;
    Ok(addr)
}

#[cfg(unix)]
pub async fn serve_http_uds(
    listener: tokio::net::UnixListener,
    bridge_config: BridgeConfig,
    http_cfg: HttpGatewayConfig,
    cancel: CancellationToken,
) -> Result<()> {
    let router = build_http_router(bridge_config, http_cfg)?;
    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            cancel.cancelled().await;
        })
        .await?;
    Ok(())
}
