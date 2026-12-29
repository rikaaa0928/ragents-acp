pub mod config;
#[cfg(target_arch = "wasm32")]
mod mcp_http;
pub mod schema;
pub mod sse;
#[cfg(test)]
mod tests;

#[cfg(target_arch = "wasm32")]
mod plugin_entry {
    use crate::config::{validate_config, McpBaseConfig, McpServerConfig};
    use crate::mcp_http::{
        call_tool_once, delete_session, initialize_session, list_tools, McpHttpSession, RpcError,
    };
    use crate::schema::{
        build_prepare_prompt, build_tool_entries, format_mcp_call_result, McpToolInfo,
        RegisteredMcpTool, ToolOutputPayload, ToolResultPayload,
    };
    use serde::{Deserialize, Serialize};
    use serde_json::{json, Value};
    use std::collections::HashMap;
    use std::sync::Mutex;

    wit_bindgen::generate!({
        path: "../../wit",
        world: "plugin",
    });

    use exports::ragent::extension::lifecycle::Guest;

    const AGENT_PREPARE_HOOK: &str = "agent.prepare";
    const TOOLS_CALL_HOOK: &str = "tools.call";

    #[derive(Default)]
    struct RuntimeState {
        config: McpBaseConfig,
        sessions: HashMap<String, McpHttpSession>,
        tools: HashMap<String, RegisteredMcpTool>,
    }

    static STATE: Mutex<Option<RuntimeState>> = Mutex::new(None);

    #[derive(Serialize)]
    struct Metadata<'a> {
        id: &'a str,
        version: &'a str,
        subscriptions: Vec<Subscription<'a>>,
    }

    #[derive(Serialize)]
    struct Subscription<'a> {
        hook: &'a str,
        kind: &'a str,
        priority: i32,
        failure: &'a str,
    }

    #[derive(Deserialize)]
    struct HookRequest {
        hook: String,
        payload: Value,
    }

    #[derive(Deserialize)]
    struct ToolCallRequest {
        name: String,
        #[serde(default)]
        arguments: Value,
    }

    struct McpBasePlugin;

    fn err_tool_result(message: String) -> String {
        serde_json::to_string(&json!({
            "action": "continue",
            "payload": ToolResultPayload {
                success: false,
                output: ToolOutputPayload::Text(message.clone()),
                error: Some(message),
            }
        }))
        .unwrap_or_default()
    }

    fn handle_agent_prepare() -> Result<String, String> {
        let cfg = {
            let guard = STATE
                .lock()
                .map_err(|_| "state lock poisoned".to_string())?;
            guard.as_ref().map(|s| s.config.clone()).unwrap_or_default()
        };

        if cfg.servers.is_empty() {
            return serde_json::to_string(&json!({ "action": "unchanged" }))
                .map_err(|e| e.to_string());
        }

        let mut sessions: HashMap<String, McpHttpSession> = HashMap::new();
        let mut discovered: Vec<(&McpServerConfig, Vec<McpToolInfo>)> = Vec::new();
        let mut connected_summary: Vec<(String, usize)> = Vec::new();
        let mut warnings: Vec<String> = Vec::new();

        for server in &cfg.servers {
            let res = (|| -> Result<(McpHttpSession, Vec<McpToolInfo>), String> {
                let mut sess = initialize_session(server)?;
                let tools = list_tools(server, &mut sess)?;
                Ok((sess, tools))
            })();
            match res {
                Ok((sess, tools)) => {
                    connected_summary.push((server.name.clone(), tools.len()));
                    sessions.insert(server.name.clone(), sess);
                    discovered.push((server, tools));
                }
                Err(err) => {
                    if cfg.fail_on_server_error {
                        for (name, sess) in &sessions {
                            if let Some(srv) = cfg.servers.iter().find(|s| &s.name == name) {
                                delete_session(srv, sess);
                            }
                        }
                        return serde_json::to_string(&json!({
                            "action": "reject",
                            "reason": format!("MCP server '{}' failed: {err}", server.name),
                        }))
                        .map_err(|e| e.to_string());
                    }
                    warnings.push(format!("MCP server '{}' unavailable: {err}", server.name));
                }
            }
        }

        let (tool_entries, registry) = build_tool_entries(&discovered, cfg.tool_name_style);
        let prompt = build_prepare_prompt(&connected_summary, &warnings);

        {
            let mut guard = STATE
                .lock()
                .map_err(|_| "state lock poisoned".to_string())?;
            let state = guard.get_or_insert_with(RuntimeState::default);
            state.sessions = sessions;
            state.tools = registry
                .into_iter()
                .map(|r| (r.exposed_name.clone(), r))
                .collect();
        }

        serde_json::to_string(&json!({
            "action": "continue",
            "payload": {
                "append_system_prompt": prompt,
                "tools": tool_entries,
            }
        }))
        .map_err(|e| e.to_string())
    }

    fn handle_tools_call(payload: Value) -> Result<String, String> {
        let req: ToolCallRequest =
            serde_json::from_value(payload).map_err(|e| format!("invalid tools.call: {e}"))?;

        let (server, reg, existing_session, max_chars) = {
            let guard = STATE
                .lock()
                .map_err(|_| "state lock poisoned".to_string())?;
            let Some(state) = guard.as_ref() else {
                return Ok(err_tool_result("mcp_base is not initialized".to_string()));
            };
            let Some(reg) = state.tools.get(&req.name).cloned() else {
                return Ok(err_tool_result(format!("unknown MCP tool '{}'", req.name)));
            };
            let Some(server) = state
                .config
                .servers
                .iter()
                .find(|s| s.name == reg.server_name)
                .cloned()
            else {
                return Ok(err_tool_result(format!(
                    "MCP server '{}' no longer configured",
                    reg.server_name
                )));
            };
            let sess = state.sessions.get(&reg.server_name).cloned();
            (server, reg, sess, state.config.max_result_chars)
        };

        let mut sess = match existing_session {
            Some(s) => s,
            None => match initialize_session(&server) {
                Ok(s) => s,
                Err(e) => return Ok(err_tool_result(e)),
            },
        };

        let call_outcome = call_tool_once(&server, &mut sess, &reg.raw_name, req.arguments.clone());
        let result_val = match call_outcome {
            Ok(val) => val,
            Err(RpcError::SessionExpired) => {
                let mut refreshed = match initialize_session(&server) {
                    Ok(s) => s,
                    Err(e) => return Ok(err_tool_result(e)),
                };
                match call_tool_once(&server, &mut refreshed, &reg.raw_name, req.arguments) {
                    Ok(val) => {
                        sess = refreshed;
                        val
                    }
                    Err(RpcError::SessionExpired) => {
                        return Ok(err_tool_result(format!(
                            "MCP server '{}' session expired after re-initialize",
                            server.name
                        )));
                    }
                    Err(RpcError::Other(e)) => return Ok(err_tool_result(e)),
                }
            }
            Err(RpcError::Other(e)) => return Ok(err_tool_result(e)),
        };

        if let Ok(mut guard) = STATE.lock() {
            if let Some(state) = guard.as_mut() {
                state.sessions.insert(reg.server_name.clone(), sess);
            }
        }

        let formatted = format_mcp_call_result(&result_val, max_chars);
        serde_json::to_string(&json!({
            "action": "continue",
            "payload": formatted,
        }))
        .map_err(|e| e.to_string())
    }

    impl Guest for McpBasePlugin {
        fn metadata() -> String {
            let meta = Metadata {
                id: "mcp_base",
                version: env!("CARGO_PKG_VERSION"),
                subscriptions: vec![
                    Subscription {
                        hook: AGENT_PREPARE_HOOK,
                        kind: "transform",
                        priority: 200,
                        failure: "abort",
                    },
                    Subscription {
                        hook: TOOLS_CALL_HOOK,
                        kind: "action",
                        priority: 100,
                        failure: "abort",
                    },
                ],
            };
            serde_json::to_string(&meta).unwrap_or_default()
        }

        fn initialize(config: String) -> Result<(), String> {
            let parsed: McpBaseConfig = if config.trim().is_empty() {
                McpBaseConfig::default()
            } else {
                serde_json::from_str(&config)
                    .map_err(|e| format!("invalid mcp_base config: {e}"))?
            };
            validate_config(&parsed)?;
            let mut guard = STATE
                .lock()
                .map_err(|_| "state lock poisoned".to_string())?;
            *guard = Some(RuntimeState {
                config: parsed,
                sessions: HashMap::new(),
                tools: HashMap::new(),
            });
            Ok(())
        }

        fn invoke(request: String) -> Result<String, String> {
            let req: HookRequest = serde_json::from_str(&request)
                .map_err(|e| format!("invalid hook request JSON: {e}"))?;
            match req.hook.as_str() {
                AGENT_PREPARE_HOOK => handle_agent_prepare(),
                TOOLS_CALL_HOOK => handle_tools_call(req.payload),
                _ => serde_json::to_string(&json!({ "action": "unchanged" }))
                    .map_err(|e| e.to_string()),
            }
        }

        fn shutdown() {
            let prev = STATE.lock().ok().and_then(|mut g| g.take());
            if let Some(state) = prev {
                for (name, sess) in &state.sessions {
                    if let Some(srv) = state.config.servers.iter().find(|s| &s.name == name) {
                        delete_session(srv, sess);
                    }
                }
            }
        }
    }

    export!(McpBasePlugin);
}
