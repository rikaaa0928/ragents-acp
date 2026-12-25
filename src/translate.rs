use agent_client_protocol::v1::schema as v1;
use agent_client_protocol::Error;
use openresponses_rust::{
    FunctionCallOutputStatus, FunctionOutput, ImageDetail, Item, MessageContent, MessageRole, Usage,
};
use ragents_protocol::{CapabilityRequest, PermissionDecision, PermissionRequest};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

pub fn extract_prompt_text(blocks: &[v1::ContentBlock]) -> Option<String> {
    if blocks.len() == 1 {
        if let v1::ContentBlock::Text(ref t) = blocks[0] {
            return Some(t.text.trim().to_string());
        }
    }
    None
}

pub fn prompt_blocks_to_message_contents(
    blocks: &[v1::ContentBlock],
) -> Result<Vec<MessageContent>, Error> {
    if blocks.is_empty() {
        return Err(Error::invalid_params().data("prompt content blocks cannot be empty"));
    }
    let mut out = Vec::with_capacity(blocks.len());
    for block in blocks {
        match block {
            v1::ContentBlock::Text(t) => {
                out.push(MessageContent::input_text(t.text.clone()));
            }
            v1::ContentBlock::Image(img) => {
                let url = if img.data.starts_with("data:") {
                    img.data.clone()
                } else {
                    format!("data:{};base64,{}", img.mime_type, img.data)
                };
                out.push(MessageContent::InputImage {
                    image_url: Some(url),
                    detail: ImageDetail::Auto,
                });
            }
            v1::ContentBlock::Resource(emb) => match &emb.resource {
                v1::EmbeddedResourceResource::TextResourceContents(tr) => {
                    let text = format!("<resource uri=\"{}\">\n{}\n</resource>", tr.uri, tr.text);
                    out.push(MessageContent::input_text(text));
                }
                v1::EmbeddedResourceResource::BlobResourceContents(br) => {
                    let mime = br
                        .mime_type
                        .as_deref()
                        .unwrap_or("application/octet-stream");
                    if mime.starts_with("image/") {
                        let url = if br.blob.starts_with("data:") {
                            br.blob.clone()
                        } else {
                            format!("data:{mime};base64,{}", br.blob)
                        };
                        out.push(MessageContent::InputImage {
                            image_url: Some(url),
                            detail: ImageDetail::Auto,
                        });
                    } else {
                        let text = format!(
                            "<resource uri=\"{}\" mime=\"{}\" encoding=\"base64\" bytes=\"{}\"/>",
                            br.uri,
                            mime,
                            br.blob.len()
                        );
                        out.push(MessageContent::input_text(text));
                    }
                }
                _ => {
                    return Err(Error::invalid_params().data("unsupported embedded resource type"));
                }
            },
            v1::ContentBlock::ResourceLink(link) => {
                let desc = link
                    .description
                    .as_deref()
                    .map(|d| format!(" — {d}"))
                    .unwrap_or_default();
                let mime = link
                    .mime_type
                    .as_deref()
                    .map(|m| format!(" ({m})"))
                    .unwrap_or_default();
                out.push(MessageContent::input_text(format!(
                    "[Resource: {}{}{} -> {}]",
                    link.name, mime, desc, link.uri
                )));
            }
            v1::ContentBlock::Audio(_) => {
                return Err(Error::invalid_params()
                    .data("audio content blocks are not supported by ragents"));
            }
            _ => {
                return Err(Error::invalid_params().data("unsupported content block variant"));
            }
        }
    }
    Ok(out)
}

pub fn system_prompt_to_string(sp: &v1::SystemPrompt) -> Result<String, Error> {
    match &sp.mode {
        v1::SystemPromptMode::Append => {}
        v1::SystemPromptMode::Override => {
            return Err(Error::invalid_params().data(
                "systemPrompt.mode 'override' is not supported; only 'append' is supported",
            ));
        }
        v1::SystemPromptMode::Other(other) => {
            return Err(
                Error::invalid_params().data(format!("unsupported systemPrompt.mode '{other}'"))
            );
        }
        _ => {
            return Err(Error::invalid_params().data("unsupported systemPrompt.mode"));
        }
    }
    if sp.content.is_empty() {
        return Err(Error::invalid_params().data("systemPrompt.content cannot be empty"));
    }
    let mut parts = Vec::with_capacity(sp.content.len());
    for block in &sp.content {
        match block {
            v1::ContentBlock::Text(t) => parts.push(t.text.clone()),
            _ => {
                return Err(Error::invalid_params()
                    .data("systemPrompt.content only supports 'text' blocks"));
            }
        }
    }
    Ok(parts.join("\n"))
}

pub fn base_tool_name(name: &str) -> &str {
    name.rsplit(':').next().unwrap_or(name)
}

pub fn tool_kind_for_name(name: &str) -> v1::ToolKind {
    let base = base_tool_name(name).to_ascii_lowercase();
    if base.contains("read") || base.contains("view_image") || base == "load_skill" {
        v1::ToolKind::Read
    } else if base.contains("search")
        || base.contains("find")
        || base.contains("grep")
        || base.contains("list")
    {
        v1::ToolKind::Search
    } else if base.contains("write")
        || base.contains("edit")
        || base.contains("patch")
        || base.contains("replace")
    {
        v1::ToolKind::Edit
    } else if base.contains("delete") || base.contains("remove") {
        v1::ToolKind::Delete
    } else if base.contains("move") || base.contains("rename") {
        v1::ToolKind::Move
    } else if base == "shell" || base.contains("exec") || base.contains("bash") {
        v1::ToolKind::Execute
    } else if base.contains("fetch")
        || base.contains("http")
        || base.contains("browser")
        || base.contains("web")
    {
        v1::ToolKind::Fetch
    } else if base.contains("think") || base.contains("reason") {
        v1::ToolKind::Think
    } else {
        v1::ToolKind::Other
    }
}

pub fn tool_title(name: &str, args: Option<&serde_json::Value>) -> String {
    let base = base_tool_name(name);
    if let Some(obj) = args.and_then(|v| v.as_object()) {
        if let Some(cmd) = obj.get("command").and_then(|v| v.as_str()) {
            let single = cmd.lines().next().unwrap_or(cmd).trim();
            let preview: String = single.chars().take(60).collect();
            return format!("{base}: {preview}");
        }
        if let Some(path) = obj
            .get("path")
            .or_else(|| obj.get("file_path"))
            .and_then(|v| v.as_str())
        {
            return format!("{base}: {path}");
        }
        if let Some(url) = obj.get("url").and_then(|v| v.as_str()) {
            return format!("{base}: {url}");
        }
    }
    name.to_string()
}

pub fn extract_tool_locations(args: Option<&serde_json::Value>) -> Vec<v1::ToolCallLocation> {
    let Some(obj) = args.and_then(|v| v.as_object()) else {
        return vec![];
    };
    let Some(path) = obj
        .get("path")
        .or_else(|| obj.get("file_path"))
        .or_else(|| obj.get("target"))
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
    else {
        return vec![];
    };
    let mut loc = v1::ToolCallLocation::new(PathBuf::from(path));
    if let Some(line) = obj
        .get("offset")
        .or_else(|| obj.get("line"))
        .and_then(|v| v.as_u64())
        .and_then(|n| u32::try_from(n).ok())
    {
        loc = loc.line(line);
    }
    vec![loc]
}

pub fn extract_tool_diff_contents(
    name: &str,
    args: Option<&serde_json::Value>,
) -> Vec<v1::ToolCallContent> {
    let Some(obj) = args.and_then(|v| v.as_object()) else {
        return vec![];
    };
    let Some(path) = obj
        .get("path")
        .or_else(|| obj.get("file_path"))
        .and_then(|v| v.as_str())
    else {
        return vec![];
    };
    let base = base_tool_name(name).to_ascii_lowercase();
    if base.contains("write") {
        if let Some(content) = obj.get("content").and_then(|v| v.as_str()) {
            return vec![v1::ToolCallContent::Diff(v1::Diff::new(
                PathBuf::from(path),
                content,
            ))];
        }
    }
    if base.contains("edit") {
        if let Some(edits) = obj.get("edits").and_then(|v| v.as_array()) {
            let diffs: Vec<v1::ToolCallContent> = edits
                .iter()
                .filter_map(|e| {
                    let old = e.get("old_text").and_then(|v| v.as_str());
                    let new = e.get("new_text").and_then(|v| v.as_str())?;
                    Some(v1::ToolCallContent::Diff(
                        v1::Diff::new(PathBuf::from(path), new).old_text(old.map(str::to_string)),
                    ))
                })
                .collect();
            if !diffs.is_empty() {
                return diffs;
            }
        }
        if let Some(new) = obj.get("new_text").and_then(|v| v.as_str()) {
            let old = obj
                .get("old_text")
                .and_then(|v| v.as_str())
                .map(str::to_string);
            return vec![v1::ToolCallContent::Diff(
                v1::Diff::new(PathBuf::from(path), new).old_text(old),
            )];
        }
    }
    vec![]
}

pub fn function_output_to_contents_and_json(
    output: &FunctionOutput,
) -> (Vec<v1::ToolCallContent>, serde_json::Value) {
    match output {
        FunctionOutput::Text(text) => (
            vec![v1::ToolCallContent::from(v1::ContentBlock::Text(
                v1::TextContent::new(text.clone()),
            ))],
            serde_json::json!({ "text": text }),
        ),
        FunctionOutput::Content(parts) => {
            let mut blocks = Vec::new();
            for part in parts {
                for cb in message_contents_to_acp(std::slice::from_ref(part)) {
                    blocks.push(v1::ToolCallContent::from(cb));
                }
            }
            let raw = serde_json::to_value(parts).unwrap_or_else(|_| serde_json::json!(null));
            (blocks, raw)
        }
    }
}

pub fn message_contents_to_acp(contents: &[MessageContent]) -> Vec<v1::ContentBlock> {
    let mut out = Vec::new();
    for part in contents {
        match part {
            MessageContent::InputText { text }
            | MessageContent::PlainText { text }
            | MessageContent::OutputText { text, .. }
            | MessageContent::SummaryText { text }
            | MessageContent::ReasoningText { text } => {
                if !text.is_empty() {
                    out.push(v1::ContentBlock::Text(v1::TextContent::new(text.clone())));
                }
            }
            MessageContent::Refusal { refusal } => {
                if !refusal.is_empty() {
                    out.push(v1::ContentBlock::Text(v1::TextContent::new(
                        refusal.clone(),
                    )));
                }
            }
            MessageContent::InputImage {
                image_url: Some(url),
                ..
            } => {
                if let Some((mime, data)) = parse_data_url(url) {
                    out.push(v1::ContentBlock::Image(v1::ImageContent::new(data, mime)));
                } else {
                    out.push(v1::ContentBlock::ResourceLink(v1::ResourceLink::new(
                        "image",
                        url.clone(),
                    )));
                }
            }
            MessageContent::InputFile {
                filename,
                file_url: Some(url),
                ..
            } => {
                out.push(v1::ContentBlock::ResourceLink(v1::ResourceLink::new(
                    filename.clone().unwrap_or_else(|| "file".to_string()),
                    url.clone(),
                )));
            }
            _ => {}
        }
    }
    out
}

fn parse_data_url(url: &str) -> Option<(String, String)> {
    let rest = url.strip_prefix("data:")?;
    let (meta, data) = rest.split_once(',')?;
    let mime = meta.strip_suffix(";base64").unwrap_or(meta);
    if mime.is_empty() {
        return None;
    }
    Some((mime.to_string(), data.to_string()))
}

pub fn item_to_replay_updates(
    item: &Item,
    tool_calls: &mut HashMap<String, (String, Option<serde_json::Value>)>,
    include_compaction: bool,
) -> Vec<v1::SessionUpdate> {
    match item {
        Item::Message { role, content, .. } => {
            let blocks = message_contents_to_acp(content);
            blocks
                .into_iter()
                .map(|cb| match role {
                    MessageRole::User => {
                        v1::SessionUpdate::UserMessageChunk(v1::ContentChunk::new(cb))
                    }
                    _ => v1::SessionUpdate::AgentMessageChunk(v1::ContentChunk::new(cb)),
                })
                .collect()
        }
        Item::Reasoning {
            content, summary, ..
        } => {
            let mut updates = Vec::new();
            let blocks = if !summary.is_empty() {
                message_contents_to_acp(summary)
            } else if let Some(c) = content {
                message_contents_to_acp(c)
            } else {
                vec![]
            };
            for cb in blocks {
                updates.push(v1::SessionUpdate::AgentThoughtChunk(v1::ContentChunk::new(
                    cb,
                )));
            }
            updates
        }
        Item::FunctionCall {
            call_id,
            name,
            arguments,
            ..
        } => {
            let parsed_args = serde_json::from_str::<serde_json::Value>(arguments).ok();
            tool_calls.insert(call_id.clone(), (name.clone(), parsed_args.clone()));
            let mut tc = v1::ToolCall::new(call_id.clone(), tool_title(name, parsed_args.as_ref()))
                .name(name.clone())
                .kind(tool_kind_for_name(name))
                .status(v1::ToolCallStatus::InProgress)
                .locations(extract_tool_locations(parsed_args.as_ref()));
            if let Some(ref val) = parsed_args {
                tc = tc.raw_input(val.clone());
            } else if !arguments.is_empty() {
                tc = tc.raw_input(serde_json::Value::String(arguments.clone()));
            }
            let diffs = extract_tool_diff_contents(name, parsed_args.as_ref());
            if !diffs.is_empty() {
                tc = tc.content(diffs);
            }
            vec![v1::SessionUpdate::ToolCall(tc)]
        }
        Item::FunctionCallOutput {
            call_id,
            output,
            status,
            ..
        } => {
            let (mut contents, raw_out) = function_output_to_contents_and_json(output);
            if let Some((name, args)) = tool_calls.get(call_id) {
                let mut diffs = extract_tool_diff_contents(name, args.as_ref());
                if !diffs.is_empty() {
                    diffs.extend(contents);
                    contents = diffs;
                }
            }
            let st = match status {
                Some(FunctionCallOutputStatus::Incomplete) => v1::ToolCallStatus::Failed,
                _ => v1::ToolCallStatus::Completed,
            };
            let fields = v1::ToolCallUpdateFields::new()
                .status(st)
                .content(contents)
                .raw_output(raw_out);
            vec![v1::SessionUpdate::ToolCallUpdate(v1::ToolCallUpdate::new(
                call_id.clone(),
                fields,
            ))]
        }
        Item::Compaction { id, created_by, .. } if include_compaction => {
            let cid = id.clone().unwrap_or_else(|| "compaction".to_string());
            let note = created_by
                .as_deref()
                .map(|c| format!("Compacted context ({c})"))
                .unwrap_or_else(|| "Compacted context".to_string());
            vec![v1::SessionUpdate::CompactionUpdate(
                v1::CompactionUpdate::new(cid, v1::CompactionStatus::Completed)
                    .summary(vec![v1::ContentBlock::Text(v1::TextContent::new(note))]),
            )]
        }
        _ => vec![],
    }
}

pub fn build_permission_options(
    request: &PermissionRequest,
) -> Vec<(v1::PermissionOption, PermissionDecision)> {
    let mut opts = Vec::new();
    let disallow_allow_once = request.extension_id.as_deref() == Some("permissions");
    if !disallow_allow_once {
        opts.push((
            v1::PermissionOption::new(
                "allow_once",
                "Allow once",
                v1::PermissionOptionKind::AllowOnce,
            ),
            PermissionDecision::AllowOnce,
        ));
    }
    opts.push((
        v1::PermissionOption::new(
            "allow_activation",
            "Allow for this turn",
            v1::PermissionOptionKind::AllowOnce,
        ),
        PermissionDecision::AllowActivation,
    ));
    opts.push((
        v1::PermissionOption::new(
            "allow_session",
            "Allow for this session",
            v1::PermissionOptionKind::AllowAlways,
        ),
        PermissionDecision::AllowSession,
    ));
    opts.push((
        v1::PermissionOption::new(
            "allow_workspace",
            "Allow for this workspace",
            v1::PermissionOptionKind::AllowAlways,
        ),
        PermissionDecision::AllowWorkspace,
    ));
    opts.push((
        v1::PermissionOption::new("deny", "Deny", v1::PermissionOptionKind::RejectOnce),
        PermissionDecision::Deny,
    ));
    opts
}

pub fn capability_summary(
    cap: &CapabilityRequest,
    original_path: Option<&Path>,
) -> (
    String,
    v1::ToolKind,
    Vec<v1::ToolCallLocation>,
    serde_json::Value,
) {
    match cap {
        CapabilityRequest::FileRead { path } => (
            format!("Allow reading path: {}", path.display()),
            v1::ToolKind::Read,
            vec![v1::ToolCallLocation::new(path.clone())],
            serde_json::json!({
                "capability": "file_read",
                "path": path,
                "original_path": original_path,
            }),
        ),
        CapabilityRequest::FileWrite { path } => (
            format!("Allow writing path: {}", path.display()),
            v1::ToolKind::Edit,
            vec![v1::ToolCallLocation::new(path.clone())],
            serde_json::json!({
                "capability": "file_write",
                "path": path,
                "original_path": original_path,
            }),
        ),
        CapabilityRequest::CommandWorkDir { work_dir } => (
            format!("Allow command working dir: {}", work_dir.display()),
            v1::ToolKind::Execute,
            vec![v1::ToolCallLocation::new(work_dir.clone())],
            serde_json::json!({
                "capability": "command_work_dir",
                "work_dir": work_dir,
                "original_path": original_path,
            }),
        ),
        CapabilityRequest::Http {
            scheme,
            host,
            port,
            method,
        } => {
            let port_suffix = port.map(|p| format!(":{p}")).unwrap_or_default();
            (
                format!("Allow {method} {scheme}://{host}{port_suffix}"),
                v1::ToolKind::Fetch,
                vec![],
                serde_json::json!({
                    "capability": "http",
                    "scheme": scheme,
                    "host": host,
                    "port": port,
                    "method": method,
                }),
            )
        }
    }
}

pub fn usage_to_acp(usage: &Usage, model: Option<&str>) -> (v1::UsageUpdate, v1::TokenUsage) {
    let input = u64::try_from(usage.input_tokens.max(0)).unwrap_or(0);
    let output = u64::try_from(usage.output_tokens.max(0)).unwrap_or(0);
    let sum_total = input.saturating_add(output);
    let cached = u64::try_from(usage.input_tokens_details.cached_tokens.max(0)).unwrap_or(0);
    let thought = u64::try_from(usage.output_tokens_details.reasoning_tokens.max(0)).unwrap_or(0);

    let acp_usage = v1::Usage::new(sum_total)
        .input_tokens(input)
        .output_tokens(output)
        .cached_read_tokens((cached > 0).then_some(cached))
        .thought_tokens((thought > 0).then_some(thought));

    // Context window is model-dependent; keep UsageUpdate conservative & accurate on used tokens.
    let window_guess = (input.saturating_add(output)).max(128_000);
    let usage_update = v1::UsageUpdate::new(input.saturating_add(output), window_guess)
        .cumulative_usage(v1::CumulativeUsage::new(acp_usage.clone()));

    let mut token_usage = v1::TokenUsage::new(acp_usage);
    if let Some(m) = model {
        token_usage = token_usage.model(m.to_string());
    }
    (usage_update, token_usage)
}
