use crate::config::{validate_config, McpBaseConfig, McpServerConfig, ToolNameStyle};
use crate::schema::{
    build_prepare_prompt, build_tool_entries, format_mcp_call_result, normalize_input_schema,
    McpToolInfo, ToolOutputPayload,
};
use crate::sse::SseJsonRpcScanner;
use serde_json::json;
use std::collections::BTreeMap;

fn sample_server(name: &str) -> McpServerConfig {
    McpServerConfig {
        name: name.to_string(),
        url: "http://127.0.0.1:3773/mcp".to_string(),
        headers: BTreeMap::new(),
        timeout_ms: None,
        tool_prefix: None,
        enabled_tools: Vec::new(),
        disabled_tools: Vec::new(),
    }
}

#[test]
fn test_config_validation_rejects_bad_urls_and_duplicates() {
    let mut cfg = McpBaseConfig {
        servers: vec![sample_server("z3")],
        ..Default::default()
    };
    assert!(validate_config(&cfg).is_ok());

    cfg.servers.push(sample_server("z3"));
    assert!(validate_config(&cfg).is_err());

    cfg.servers[1].name = "other".to_string();
    cfg.servers[1].url = "ftp://example.com".to_string();
    assert!(validate_config(&cfg).is_err());
}

#[test]
fn test_sse_scanner_handles_chunk_splits_crlf_and_notifications() {
    let mut scanner = SseJsonRpcScanner::default();
    let expected = json!(42);
    let stream = concat!(
        ": ping\r\n\r\n",
        "event: message\r\n",
        "data: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\",\"params\":{}}\r\n\r\n",
        "event: message\r\n",
        "data: {\"jsonrpc\":\"2.0\",\r\n",
        "data: \"id\":42,\"result\":{\"tools\":[]}}\r\n\r\n"
    );

    let mut matched = None;
    for chunk in stream.as_bytes().chunks(7) {
        scanner.push_bytes(chunk);
        if let Some(msg) = scanner.next_matching_response(&expected).unwrap() {
            matched = Some(msg);
            break;
        }
    }
    let msg = matched.expect("should match id 42");
    assert_eq!(msg["id"], json!(42));
    assert!(msg["result"]["tools"].is_array());
}

#[test]
fn test_tool_entries_sanitize_truncate_and_avoid_collisions() {
    let mut s1 = sample_server("z3-code");
    s1.disabled_tools = vec!["secret_tool".to_string()];
    let long_a = "very_long_tool_name_that_definitely_exceeds_sixty_four_characters_alpha";
    let long_b = "very_long_tool_name_that_definitely_exceeds_sixty_four_characters_beta";

    let tools = vec![
        McpToolInfo {
            name: "tool.search".to_string(),
            description: String::new(),
            input_schema: json!({}),
            read_only_hint: Some(true),
        },
        McpToolInfo {
            name: "secret_tool".to_string(),
            description: "skip".to_string(),
            input_schema: json!({ "type": "object" }),
            read_only_hint: None,
        },
        McpToolInfo {
            name: long_a.to_string(),
            description: "A".to_string(),
            input_schema: json!({ "type": "object", "properties": { "x": { "type": "string" } } }),
            read_only_hint: None,
        },
        McpToolInfo {
            name: long_b.to_string(),
            description: "B".to_string(),
            input_schema: json!(null),
            read_only_hint: Some(false),
        },
    ];

    let (entries, reg) = build_tool_entries(&[(&s1, tools)], ToolNameStyle::Prefixed);
    assert_eq!(entries.len(), 3);
    assert_eq!(reg.len(), 3);
    assert_eq!(entries[0].definition.name, "mcp__z3-code__tool_search");
    assert!(entries[0].definition.concurrency_safe);
    assert_eq!(
        entries[0].definition.parameters,
        json!({ "type": "object", "properties": {} })
    );
    assert!(entries[1].definition.name.len() <= 64);
    assert!(entries[2].definition.name.len() <= 64);
    assert_ne!(entries[1].definition.name, entries[2].definition.name);
}

#[test]
fn test_normalize_schema_and_format_results() {
    assert_eq!(
        normalize_input_schema(json!("not_an_object")),
        json!({ "type": "object", "properties": {} })
    );

    let text_res = format_mcp_call_result(
        &json!({
            "content": [{ "type": "text", "text": "hello world" }],
            "isError": false
        }),
        5,
    );
    assert!(text_res.success);
    match text_res.output {
        ToolOutputPayload::Text(s) => assert!(s.starts_with("hello")),
        _ => panic!("expected text"),
    }

    let img_res = format_mcp_call_result(
        &json!({
            "content": [
                { "type": "text", "text": "see screenshot" },
                { "type": "image", "data": "QUJD", "mimeType": "image/png" }
            ],
            "isError": true
        }),
        1024,
    );
    assert!(!img_res.success);
    match img_res.output {
        ToolOutputPayload::Parts(parts) => assert_eq!(parts.len(), 2),
        _ => panic!("expected multimodal parts"),
    }

    let prompt = build_prepare_prompt(
        &[("z3-code".to_string(), 5)],
        &["MCP server 'opt' unavailable: timeout".to_string()],
    )
    .unwrap();
    assert!(prompt.contains("`z3-code`: 5 tool(s)"));
    assert!(prompt.contains("[warning]"));
}
