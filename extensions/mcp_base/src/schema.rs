use crate::config::{tool_allowed, McpServerConfig, ToolNameStyle};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::collections::HashSet;

const MAX_TOOL_NAME_LEN: usize = 64;

#[derive(Debug, Clone)]
pub struct McpToolInfo {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
    pub read_only_hint: Option<bool>,
}

#[derive(Debug, Clone)]
pub struct RegisteredMcpTool {
    pub exposed_name: String,
    pub server_name: String,
    pub raw_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolDefinition {
    pub name: String,
    pub description: String,
    pub parameters: Value,
    #[serde(default, skip_serializing_if = "is_false")]
    pub concurrency_safe: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolEntry {
    pub enabled: bool,
    #[serde(flatten)]
    pub definition: ToolDefinition,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type")]
pub enum MessageContentPart {
    #[serde(rename = "input_text")]
    InputText { text: String },
    #[serde(rename = "input_image")]
    InputImage { image_url: Option<String> },
}

#[derive(Debug, Clone, Serialize)]
#[serde(untagged)]
pub enum ToolOutputPayload {
    Text(String),
    Parts(Vec<MessageContentPart>),
}

#[derive(Debug, Clone, Serialize)]
pub struct ToolResultPayload {
    pub success: bool,
    pub output: ToolOutputPayload,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn sanitize_identifier(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' {
            out.push(ch);
        } else {
            out.push('_');
        }
    }
    let trimmed = out.trim_matches('_');
    if trimmed.is_empty() {
        "tool".to_string()
    } else {
        trimmed.to_string()
    }
}

fn short_hash(server_name: &str, raw_name: &str, salt: usize) -> String {
    let mut hasher = Sha256::new();
    hasher.update(server_name.as_bytes());
    hasher.update(b"\0");
    hasher.update(raw_name.as_bytes());
    if salt > 0 {
        hasher.update(format!("\0{salt}").as_bytes());
    }
    let digest = hasher.finalize();
    format!("{:02x}{:02x}{:02x}", digest[0], digest[1], digest[2])
}

fn allocate_exposed_name(
    server: &McpServerConfig,
    raw_name: &str,
    style: ToolNameStyle,
    used: &mut HashSet<String>,
) -> String {
    let base = match style {
        ToolNameStyle::Raw if server.tool_prefix.is_none() => sanitize_identifier(raw_name),
        _ => {
            let prefix = server
                .tool_prefix
                .as_deref()
                .map(sanitize_identifier)
                .unwrap_or_else(|| sanitize_identifier(&server.name));
            format!("mcp__{prefix}__{}", sanitize_identifier(raw_name))
        }
    };

    if base.len() <= MAX_TOOL_NAME_LEN && used.insert(base.clone()) {
        return base;
    }

    for salt in 0..1024 {
        let suffix = format!("_{}", short_hash(&server.name, raw_name, salt));
        let keep = MAX_TOOL_NAME_LEN.saturating_sub(suffix.len());
        let prefix: String = base.chars().take(keep).collect();
        let candidate = format!("{prefix}{suffix}");
        if used.insert(candidate.clone()) {
            return candidate;
        }
    }
    let fallback = format!("mcp_{}", used.len());
    used.insert(fallback.clone());
    fallback
}

pub fn normalize_input_schema(raw: Value) -> Value {
    match raw {
        Value::Object(mut obj) => {
            if !obj.contains_key("type")
                && !obj.contains_key("anyOf")
                && !obj.contains_key("oneOf")
                && !obj.contains_key("allOf")
            {
                obj.insert("type".to_string(), json!("object"));
            }
            if obj.get("type").and_then(Value::as_str) == Some("object")
                && !obj.contains_key("properties")
                && !obj.contains_key("anyOf")
                && !obj.contains_key("oneOf")
                && !obj.contains_key("allOf")
            {
                obj.insert("properties".to_string(), Value::Object(Map::new()));
            }
            Value::Object(obj)
        }
        _ => json!({ "type": "object", "properties": {} }),
    }
}

pub fn build_tool_entries(
    discovered: &[(&McpServerConfig, Vec<McpToolInfo>)],
    style: ToolNameStyle,
) -> (Vec<ToolEntry>, Vec<RegisteredMcpTool>) {
    let mut used = HashSet::new();
    let mut entries = Vec::new();
    let mut registry = Vec::new();

    for (server, tools) in discovered {
        for tool in tools {
            if !tool_allowed(server, &tool.name) {
                continue;
            }
            let exposed_name = allocate_exposed_name(server, &tool.name, style, &mut used);
            let description = if tool.description.trim().is_empty() {
                format!("MCP tool '{}' from server '{}'", tool.name, server.name)
            } else {
                tool.description.clone()
            };
            let parameters = normalize_input_schema(tool.input_schema.clone());
            let concurrency_safe = tool.read_only_hint.unwrap_or(false);

            entries.push(ToolEntry {
                enabled: true,
                definition: ToolDefinition {
                    name: exposed_name.clone(),
                    description,
                    parameters,
                    concurrency_safe,
                },
            });
            registry.push(RegisteredMcpTool {
                exposed_name,
                server_name: server.name.clone(),
                raw_name: tool.name.clone(),
            });
        }
    }

    (entries, registry)
}

pub fn build_prepare_prompt(connected: &[(String, usize)], warnings: &[String]) -> Option<String> {
    if connected.is_empty() && warnings.is_empty() {
        return None;
    }
    let mut lines = vec!["## Active ACP MCP Servers".to_string()];
    for (name, count) in connected {
        lines.push(format!(
            "- `{name}`: {count} tool(s) loaded via Streamable HTTP"
        ));
    }
    for warn in warnings {
        lines.push(format!("- [warning] {warn}"));
    }
    Some(lines.join("\n"))
}

pub fn truncate_chars(text: &str, max_chars: usize) -> String {
    if max_chars == 0 || text.chars().count() <= max_chars {
        return text.to_string();
    }
    let mut out: String = text.chars().take(max_chars).collect();
    out.push_str("\n...[truncated by mcp_base]");
    out
}

pub fn format_mcp_call_result(result: &Value, max_chars: usize) -> ToolResultPayload {
    let is_error = result
        .get("isError")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let mut text_segments: Vec<String> = Vec::new();
    let mut parts: Vec<MessageContentPart> = Vec::new();
    let mut has_images = false;

    if let Some(content) = result.get("content").and_then(Value::as_array) {
        for item in content {
            let kind = item.get("type").and_then(Value::as_str).unwrap_or("");
            match kind {
                "text" => {
                    if let Some(txt) = item.get("text").and_then(Value::as_str) {
                        text_segments.push(txt.to_string());
                        parts.push(MessageContentPart::InputText {
                            text: txt.to_string(),
                        });
                    }
                }
                "image" => {
                    if let Some(data) = item.get("data").and_then(Value::as_str) {
                        let mime = item
                            .get("mimeType")
                            .and_then(Value::as_str)
                            .unwrap_or("image/png");
                        has_images = true;
                        parts.push(MessageContentPart::InputImage {
                            image_url: Some(format!("data:{mime};base64,{data}")),
                        });
                    }
                }
                "resource" => {
                    if let Some(res) = item.get("resource") {
                        let uri = res.get("uri").and_then(Value::as_str).unwrap_or("resource");
                        if let Some(txt) = res.get("text").and_then(Value::as_str) {
                            let formatted = format!("[resource {uri}]\n{txt}");
                            text_segments.push(formatted.clone());
                            parts.push(MessageContentPart::InputText { text: formatted });
                        } else {
                            let formatted = format!("[binary resource {uri}]");
                            text_segments.push(formatted.clone());
                            parts.push(MessageContentPart::InputText { text: formatted });
                        }
                    }
                }
                "resource_link" => {
                    let uri = item.get("uri").and_then(Value::as_str).unwrap_or("");
                    let name = item.get("name").and_then(Value::as_str).unwrap_or(uri);
                    let desc = item
                        .get("description")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let formatted = if desc.is_empty() {
                        format!("[resource_link {name}] {uri}")
                    } else {
                        format!("[resource_link {name}] {uri} — {desc}")
                    };
                    text_segments.push(formatted.clone());
                    parts.push(MessageContentPart::InputText { text: formatted });
                }
                _ => {
                    let serialized = serde_json::to_string(item).unwrap_or_default();
                    text_segments.push(serialized.clone());
                    parts.push(MessageContentPart::InputText { text: serialized });
                }
            }
        }
    }

    if let Some(structured) = result.get("structuredContent") {
        if !structured.is_null() && text_segments.is_empty() {
            let serialized =
                serde_json::to_string_pretty(structured).unwrap_or_else(|_| structured.to_string());
            text_segments.push(serialized.clone());
            parts.push(MessageContentPart::InputText { text: serialized });
        }
    }

    if text_segments.is_empty() && !has_images {
        let fallback = serde_json::to_string(result).unwrap_or_default();
        text_segments.push(fallback);
    }

    let joined_text = truncate_chars(&text_segments.join("\n"), max_chars);
    let output = if has_images {
        let mut remaining = max_chars;
        let bounded_parts = parts
            .into_iter()
            .map(|part| match part {
                MessageContentPart::InputText { text } => {
                    if remaining == 0 {
                        MessageContentPart::InputText {
                            text: String::new(),
                        }
                    } else {
                        let clipped = truncate_chars(&text, remaining);
                        remaining = remaining.saturating_sub(text.chars().count());
                        MessageContentPart::InputText { text: clipped }
                    }
                }
                img @ MessageContentPart::InputImage { .. } => img,
            })
            .filter(|part| match part {
                MessageContentPart::InputText { text } => !text.is_empty(),
                _ => true,
            })
            .collect();
        ToolOutputPayload::Parts(bounded_parts)
    } else {
        ToolOutputPayload::Text(joined_text.clone())
    };

    ToolResultPayload {
        success: !is_error,
        output,
        error: if is_error { Some(joined_text) } else { None },
    }
}
