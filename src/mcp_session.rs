use crate::mcp_bridge::{default_stdio_timeout_ms, StdioBridgeSpec};
use crate::session_state::{map_client_error, ConnectionState};
use agent_client_protocol::v1::schema as v1;
use agent_client_protocol::Error;
use ragents_client::RagentsClient;
use ragents_protocol::{
    CanonicalExtensionId, CapabilityRequest, PermissionPolicyLayer, SchedulingMode,
    SessionExtensionOverride,
};
use serde::Serialize;
use serde_json::json;
use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::str::FromStr;

pub const DEFAULT_MCP_EXTENSION_ID: &str = "acp:mcp_base";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum McpStdioPolicy {
    #[default]
    Auto,
    Bridge,
    Ignore,
    Reject,
}

impl FromStr for McpStdioPolicy {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "bridge" => Ok(Self::Bridge),
            "ignore" => Ok(Self::Ignore),
            "reject" => Ok(Self::Reject),
            other => Err(format!(
                "invalid --mcp-stdio-policy '{other}', expected auto, bridge, ignore, or reject"
            )),
        }
    }
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ResolvedMcpHttpServer {
    pub name: String,
    pub url: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
}

pub struct ResolvedSessionMcp {
    pub servers: Vec<ResolvedMcpHttpServer>,
    pub allowed_http_hosts: Vec<String>,
    pub extension_id: CanonicalExtensionId,
}

pub fn is_local_server_url(server_url: &str) -> bool {
    let trimmed = server_url.trim();
    if trimmed.starts_with("unix://") {
        return true;
    }
    parse_http_host_and_loopback(trimmed)
        .map(|(_, is_loopback)| is_loopback)
        .unwrap_or(false)
}

fn parse_http_host_and_loopback(raw_url: &str) -> Result<(String, bool), Error> {
    let trimmed = raw_url.trim();
    let rest = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"))
        .ok_or_else(|| {
            Error::invalid_params().data(format!(
                "HTTP MCP server URL must use http:// or https://, got '{trimmed}'"
            ))
        })?;
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let host_port = authority
        .rsplit_once('@')
        .map(|(_, hp)| hp)
        .unwrap_or(authority);
    let host = if let Some(inner) = host_port.strip_prefix('[') {
        inner
            .split(']')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase()
    } else {
        host_port
            .split(':')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase()
    };
    if host.is_empty() {
        return Err(
            Error::invalid_params().data(format!("HTTP MCP server URL missing host: '{trimmed}'"))
        );
    }
    let is_loopback = host == "127.0.0.1" || host == "localhost" || host == "::1";
    Ok((host, is_loopback))
}

enum StagedServer<'a> {
    Http {
        server: ResolvedMcpHttpServer,
        host: String,
    },
    Stdio {
        spec: StdioBridgeSpec,
        _phantom: std::marker::PhantomData<&'a ()>,
    },
}

pub async fn resolve_session_mcp(
    state: &ConnectionState,
    client: &RagentsClient,
    acp_session_id: &str,
    cwd: &Path,
    scheduling: &SchedulingMode,
    mcp_servers: &[v1::McpServer],
) -> Result<ResolvedSessionMcp, Error> {
    let ext_id = CanonicalExtensionId::parse(&state.config.mcp_extension_id).map_err(|e| {
        Error::invalid_params().data(format!("invalid mcp_extension_id config: {e}"))
    })?;

    if mcp_servers.is_empty() {
        state.mcp_bridge.release_session(acp_session_id).await;
        return Ok(ResolvedSessionMcp {
            servers: Vec::new(),
            allowed_http_hosts: Vec::new(),
            extension_id: ext_id,
        });
    }

    let mut seen_names = HashSet::new();
    let mut staged: Vec<StagedServer<'_>> = Vec::new();
    let mut stdio_specs: Vec<StdioBridgeSpec> = Vec::new();

    for entry in mcp_servers {
        match entry {
            v1::McpServer::Http(http) => {
                let name = http.name.trim();
                if name.is_empty() {
                    return Err(Error::invalid_params().data("MCP server name must not be empty"));
                }
                if !seen_names.insert(name.to_string()) {
                    return Err(
                        Error::invalid_params().data(format!("duplicate MCP server name '{name}'"))
                    );
                }
                let (host, is_loopback) = parse_http_host_and_loopback(&http.url)?;
                if !scheduling.is_pinned() && is_loopback {
                    return Err(Error::invalid_params().data(format!(
                        "loopback HTTP MCP server '{name}' ('{}') cannot be reached in Floating mode; use Pinned local mode or a reachable URL",
                        http.url
                    )));
                }
                let mut headers = BTreeMap::new();
                for h in &http.headers {
                    headers.insert(h.name.clone(), h.value.clone());
                }
                staged.push(StagedServer::Http {
                    server: ResolvedMcpHttpServer {
                        name: name.to_string(),
                        url: http.url.trim().to_string(),
                        headers,
                    },
                    host,
                });
            }
            v1::McpServer::Sse(sse) => {
                return Err(Error::invalid_params().data(format!(
                    "legacy SSE MCP server '{}' is not supported; use Streamable HTTP (`http`) or stdio",
                    sse.name
                )));
            }
            v1::McpServer::Stdio(stdio) => {
                let name = stdio.name.trim();
                if name.is_empty() {
                    return Err(Error::invalid_params().data("MCP server name must not be empty"));
                }
                if stdio.command.as_os_str().is_empty() {
                    return Err(Error::invalid_params().data(format!(
                        "stdio MCP server '{name}' command must not be empty"
                    )));
                }
                match state.config.mcp_stdio_policy {
                    McpStdioPolicy::Reject => {
                        return Err(Error::invalid_params().data(format!(
                            "stdio MCP server '{name}' is disabled by --mcp-stdio-policy=reject"
                        )));
                    }
                    McpStdioPolicy::Ignore => {
                        tracing::warn!(server = %name, "ignoring stdio MCP server per --mcp-stdio-policy=ignore");
                        continue;
                    }
                    McpStdioPolicy::Bridge => {
                        if !scheduling.is_pinned() {
                            return Err(Error::invalid_params().data(format!(
                                "stdio MCP server '{name}' cannot be bridged to Floating remote nodes; use Pinned local mode or Streamable HTTP"
                            )));
                        }
                    }
                    McpStdioPolicy::Auto => {
                        if !(scheduling.is_pinned()
                            && is_local_server_url(&state.config.server_url))
                        {
                            return Err(Error::invalid_params().data(format!(
                                "stdio MCP server '{name}' requires a local Pinned ragents-acp / ragents-acp-aio instance (or --mcp-stdio-policy ignore)"
                            )));
                        }
                    }
                }
                if !seen_names.insert(name.to_string()) {
                    return Err(
                        Error::invalid_params().data(format!("duplicate MCP server name '{name}'"))
                    );
                }
                let spec = StdioBridgeSpec {
                    name: name.to_string(),
                    command: stdio.command.clone(),
                    args: stdio.args.clone(),
                    env: stdio
                        .env
                        .iter()
                        .map(|e| (e.name.clone(), e.value.clone()))
                        .collect(),
                    cwd: cwd.to_path_buf(),
                    timeout_ms: default_stdio_timeout_ms(),
                };
                stdio_specs.push(spec.clone());
                staged.push(StagedServer::Stdio {
                    spec,
                    _phantom: std::marker::PhantomData,
                });
            }
            _ => {
                return Err(Error::invalid_params().data("unsupported MCP server transport"));
            }
        }
    }

    if staged.is_empty() {
        state.mcp_bridge.release_session(acp_session_id).await;
        return Ok(ResolvedSessionMcp {
            servers: Vec::new(),
            allowed_http_hosts: Vec::new(),
            extension_id: ext_id,
        });
    }

    let cluster_exts = client
        .list_public_extensions()
        .await
        .map_err(map_client_error)?;
    if !cluster_exts.iter().any(|e| e.id == ext_id) {
        return Err(Error::invalid_params().data(format!(
            "MCP extension '{}' is not installed on this ragents cluster; install it first or omit mcpServers",
            ext_id
        )));
    }

    let bridged = state
        .mcp_bridge
        .replace_session_servers(acp_session_id, stdio_specs)
        .await
        .map_err(|e| Error::internal_error().data(format!("failed to start MCP bridge: {e}")))?;

    let mut bridge_by_name: BTreeMap<String, _> = bridged.into_iter().collect();
    let mut servers = Vec::with_capacity(staged.len());
    let mut allowed_hosts = Vec::new();

    for item in staged {
        match item {
            StagedServer::Http { server, host } => {
                if !allowed_hosts.contains(&host) {
                    allowed_hosts.push(host);
                }
                servers.push(server);
            }
            StagedServer::Stdio { spec, .. } => {
                let endpoint = bridge_by_name.remove(&spec.name).ok_or_else(|| {
                    Error::internal_error().data("missing bridged endpoint for stdio MCP server")
                })?;
                let mut headers = BTreeMap::new();
                headers.insert(
                    "Authorization".to_string(),
                    format!("Bearer {}", endpoint.bearer_token),
                );
                if !allowed_hosts.iter().any(|h| h == "127.0.0.1") {
                    allowed_hosts.push("127.0.0.1".to_string());
                }
                servers.push(ResolvedMcpHttpServer {
                    name: spec.name,
                    url: endpoint.url,
                    headers,
                });
            }
        }
    }

    Ok(ResolvedSessionMcp {
        servers,
        allowed_http_hosts: allowed_hosts,
        extension_id: ext_id,
    })
}

pub fn apply_mcp_extension_override(
    mut extensions: Vec<SessionExtensionOverride>,
    mcp_ext_id: &CanonicalExtensionId,
    servers: &[ResolvedMcpHttpServer],
) -> (Vec<SessionExtensionOverride>, bool) {
    let existing_idx = extensions.iter().position(|e| &e.id == mcp_ext_id);
    if servers.is_empty() {
        let Some(idx) = existing_idx else {
            return (extensions, false);
        };
        let next = SessionExtensionOverride {
            id: mcp_ext_id.clone(),
            enabled: Some(false),
            config_patch: Some(json!({ "servers": [] })),
        };
        if extensions[idx] == next {
            return (extensions, false);
        }
        extensions[idx] = next;
        return (extensions, true);
    }

    let next = SessionExtensionOverride {
        id: mcp_ext_id.clone(),
        enabled: Some(true),
        config_patch: Some(json!({ "servers": servers })),
    };
    if let Some(idx) = existing_idx {
        if extensions[idx] == next {
            return (extensions, false);
        }
        extensions[idx] = next;
    } else {
        extensions.push(next);
    }
    (extensions, true)
}

pub fn apply_mcp_http_permissions(
    perms: &mut PermissionPolicyLayer,
    allowed_hosts: &[String],
) -> bool {
    let before = perms.http_hosts.clone();
    for host in allowed_hosts {
        perms.grant_capability(&CapabilityRequest::Http {
            scheme: "http".to_string(),
            host: host.clone(),
            port: None,
            method: "POST".to_string(),
        });
    }
    perms.http_hosts != before
}
