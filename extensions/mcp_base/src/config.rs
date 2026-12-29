use serde::Deserialize;
use std::collections::BTreeMap;

pub const DEFAULT_MAX_RESULT_CHARS: usize = 65_536;
pub const DEFAULT_TIMEOUT_MS: u64 = 30_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolNameStyle {
    #[default]
    Prefixed,
    Raw,
}

#[derive(Debug, Clone, Deserialize)]
pub struct McpServerConfig {
    pub name: String,
    pub url: String,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub tool_prefix: Option<String>,
    #[serde(default)]
    pub enabled_tools: Vec<String>,
    #[serde(default)]
    pub disabled_tools: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct McpBaseConfig {
    #[serde(default)]
    pub servers: Vec<McpServerConfig>,
    #[serde(default)]
    pub tool_name_style: ToolNameStyle,
    #[serde(default)]
    pub fail_on_server_error: bool,
    #[serde(default = "default_max_result_chars")]
    pub max_result_chars: usize,
}

impl Default for McpBaseConfig {
    fn default() -> Self {
        Self {
            servers: Vec::new(),
            tool_name_style: ToolNameStyle::Prefixed,
            fail_on_server_error: false,
            max_result_chars: DEFAULT_MAX_RESULT_CHARS,
        }
    }
}

fn default_max_result_chars() -> usize {
    DEFAULT_MAX_RESULT_CHARS
}

pub fn validate_http_url(raw: &str) -> Result<(), String> {
    let trimmed = raw.trim();
    let rest = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"))
        .ok_or_else(|| format!("MCP server URL must use http:// or https://, got '{trimmed}'"))?;
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if authority.is_empty() {
        return Err(format!("MCP server URL missing host: '{trimmed}'"));
    }
    Ok(())
}

pub fn validate_config(cfg: &McpBaseConfig) -> Result<(), String> {
    let mut seen_names = std::collections::BTreeSet::new();
    for server in &cfg.servers {
        let name = server.name.trim();
        if name.is_empty() {
            return Err("MCP server entry name must not be empty".to_string());
        }
        if !seen_names.insert(name.to_string()) {
            return Err(format!("duplicate MCP server name '{name}'"));
        }
        validate_http_url(&server.url)?;
    }
    Ok(())
}

pub fn tool_allowed(server: &McpServerConfig, raw_tool_name: &str) -> bool {
    if !server.enabled_tools.is_empty()
        && !server
            .enabled_tools
            .iter()
            .any(|allowed| allowed == raw_tool_name)
    {
        return false;
    }
    !server
        .disabled_tools
        .iter()
        .any(|denied| denied == raw_tool_name)
}

pub fn redact_url(raw: &str) -> String {
    match raw.split_once('?') {
        Some((base, _)) => format!("{base}?<redacted>"),
        None => raw.to_string(),
    }
}
