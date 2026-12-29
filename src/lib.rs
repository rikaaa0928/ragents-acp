pub mod agent;
#[cfg(feature = "embedded")]
pub mod aio_isolation;
pub mod auth;
pub mod cli_common;
pub mod commands;
pub mod config;
#[cfg(feature = "embedded")]
pub mod embedded;
pub mod event_pump;
pub mod http_gateway;
pub mod mcp_bridge;
pub mod mcp_session;
mod mcp_stdio_worker;
pub mod session_control;
pub mod session_state;
pub mod sessions;
pub mod translate;

pub use agent::build_v1_agent;
pub use config::{BridgeConfig, SchedulingStrategy};
#[cfg(unix)]
pub use http_gateway::serve_http_uds;
pub use http_gateway::{build_http_router, serve_http, HttpGatewayConfig};
pub use mcp_session::McpStdioPolicy;
