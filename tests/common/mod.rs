use async_trait::async_trait;
use openresponses_rust::{CreateResponseBody, Item, MessageContent, ResponseResource, Usage};
use ragents_apiserver::{
    serve_tcp, ApiServerExtensions, ApiServerState, SqliteStore, StaticTokenAuthnPlugin,
};
use ragents_client::RagentsClient;
use ragents_core::{make_openresponses_resource, CoreError, ModelBackend, ModelEndpointConfig};
use ragents_daemon::{
    default_allowed_workspace_dirs, AgentDaemon, DaemonConfig, LocalModelConfig,
    ParallelDaemonConfig,
};
use ragents_protocol::*;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

pub struct ScriptedBackend {
    pub workspace_file: PathBuf,
    pub outside_file: PathBuf,
    pub call_count: Arc<Mutex<usize>>,
}

#[async_trait]
impl ModelBackend for ScriptedBackend {
    async fn create_response(
        &self,
        _endpoint: &ModelEndpointConfig,
        request: CreateResponseBody,
    ) -> Result<ResponseResource, CoreError> {
        let mut guard = self.call_count.lock().unwrap();
        *guard += 1;
        let idx = *guard;
        drop(guard);

        let model = request
            .model
            .clone()
            .unwrap_or_else(|| "gpt-4.1".to_string());
        let usage = Some(Usage {
            input_tokens: 40,
            output_tokens: 15,
            total_tokens: 55,
            input_tokens_details: openresponses_rust::InputTokensDetails { cached_tokens: 0 },
            output_tokens_details: openresponses_rust::OutputTokensDetails {
                reasoning_tokens: 5,
            },
        });

        let last_user_text = match &request.input {
            Some(openresponses_rust::Input::Items(items)) => items
                .iter()
                .rev()
                .find_map(|it| match it {
                    Item::Message { content, .. } => content.iter().find_map(|c| match c {
                        MessageContent::InputText { text } => Some(text.clone()),
                        _ => None,
                    }),
                    _ => None,
                })
                .unwrap_or_default(),
            _ => String::new(),
        };

        if last_user_text.contains("write and read external") {
            let has_write_out = match &request.input {
                Some(openresponses_rust::Input::Items(items)) => items.iter().any(|it| {
                    matches!(it, Item::FunctionCallOutput { call_id, .. } if call_id == "call_write_1")
                }),
                _ => false,
            };
            let has_read_out = match &request.input {
                Some(openresponses_rust::Input::Items(items)) => items.iter().any(|it| {
                    matches!(it, Item::FunctionCallOutput { call_id, .. } if call_id == "call_read_ext")
                }),
                _ => false,
            };

            if !has_write_out {
                return Ok(make_openresponses_resource(
                    &format!("resp_{idx}"),
                    &model,
                    vec![
                        Item::Reasoning {
                            id: None,
                            status: None,
                            content: None,
                            summary: vec![MessageContent::SummaryText {
                                text: "Planning to write workspace file first.".to_string(),
                            }],
                            encrypted_content: None,
                        },
                        Item::FunctionCall {
                            id: None,
                            call_id: "call_write_1".to_string(),
                            name: "write".to_string(),
                            arguments: serde_json::json!({
                                "path": self.workspace_file.to_string_lossy(),
                                "content": "hello from acp\n"
                            })
                            .to_string(),
                            status: None,
                        },
                    ],
                    usage,
                ));
            }
            if !has_read_out {
                return Ok(make_openresponses_resource(
                    &format!("resp_{idx}"),
                    &model,
                    vec![Item::FunctionCall {
                        id: None,
                        call_id: "call_read_ext".to_string(),
                        name: "read".to_string(),
                        arguments: serde_json::json!({
                            "path": self.outside_file.to_string_lossy()
                        })
                        .to_string(),
                        status: None,
                    }],
                    usage,
                ));
            }
            return Ok(make_openresponses_resource(
                &format!("resp_{idx}"),
                &model,
                vec![Item::assistant_message("ACP multi-step tools completed.")],
                usage,
            ));
        }

        if last_user_text.contains("trigger external read") {
            let has_read_out = match &request.input {
                Some(openresponses_rust::Input::Items(items)) => items.iter().any(|it| {
                    matches!(it, Item::FunctionCallOutput { call_id, .. } if call_id == "call_cancel_perm")
                }),
                _ => false,
            };
            if !has_read_out {
                return Ok(make_openresponses_resource(
                    &format!("resp_{idx}"),
                    &model,
                    vec![Item::FunctionCall {
                        id: None,
                        call_id: "call_cancel_perm".to_string(),
                        name: "read".to_string(),
                        arguments: serde_json::json!({
                            "path": self.outside_file.to_string_lossy()
                        })
                        .to_string(),
                        status: None,
                    }],
                    usage,
                ));
            }
        }

        Ok(make_openresponses_resource(
            &format!("resp_{idx}"),
            &model,
            vec![Item::assistant_message(format!(
                "ACP echo: {last_user_text}"
            ))],
            usage,
        ))
    }
}

fn sha256_file(path: &Path) -> String {
    let bytes = std::fs::read(path).expect("read wasm");
    let mut hasher = Sha256::new();
    hasher.update(&bytes);
    format!("{:x}", hasher.finalize())
}

const PINNED_FILE_EDITOR_WASM_URL: &str =
    "https://github.com/rikaaa0928/ragents/releases/download/ext%2Fall-r3/file_editor-0.1.0.wasm";
const PINNED_FILE_EDITOR_WASM_SHA256: &str =
    "d1aa21944dfc78091d1b85e022d6dceb70f80398c46d0bb82afd8234fd85bc64";

fn resolve_file_editor_wasm_source() -> (String, String) {
    if let Ok(env_path) = std::env::var("RAGENTS_FILE_EDITOR_WASM") {
        let p = PathBuf::from(&env_path);
        assert!(
            p.exists(),
            "RAGENTS_FILE_EDITOR_WASM points to nonexistent file: {}",
            p.display()
        );
        return (format!("file://{}", p.display()), sha256_file(&p));
    }

    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let local_repo = manifest_dir.join(
        "../ragents/extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm",
    );
    if local_repo.exists() {
        return (
            format!("file://{}", local_repo.display()),
            sha256_file(&local_repo),
        );
    }

    (
        PINNED_FILE_EDITOR_WASM_URL.to_string(),
        PINNED_FILE_EDITOR_WASM_SHA256.to_string(),
    )
}

pub async fn start_test_stack(
    auth_token: Option<&str>,
    workspace_file: PathBuf,
    outside_file: PathBuf,
) -> (
    String,
    RagentsClient,
    CancellationToken,
    CancellationToken,
    tempfile::TempDir,
) {
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("api.sqlite3");
    let store = SqliteStore::open(&db_path).unwrap();

    let mut exts = ApiServerExtensions::new();
    if let Some(tok) = auth_token {
        exts.add_authn(Arc::new(StaticTokenAuthnPlugin::new(tok)));
    }
    let state = ApiServerState::new(store, 30_000).with_extensions(exts);
    let s_cancel = CancellationToken::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = serve_tcp(listener, state, s_cancel.clone()).await.unwrap();
    let server_url = format!("http://{addr}");

    let client = RagentsClient::new(&server_url).with_auth_token(auth_token.map(str::to_string));

    let (wasm_url, wasm_sha256) = resolve_file_editor_wasm_source();
    client
        .install_cluster_extension(&InstallClusterExtensionRequest {
            id: CanonicalExtensionId::parse("file_editor").unwrap(),
            version_req: None,
            wasm_url: Some(wasm_url),
            mirrors: vec![],
            sha256: Some(wasm_sha256),
            version: Some(SemVer::parse("1.0.0").unwrap()),
            wit_version: Some("^1.0.0".to_string()),
            enabled: Some(true),
            config: Some(serde_json::json!({})),
            allowed_dirs: Some(vec![]),
            filter_env: Some(vec![]),
        })
        .await
        .unwrap();

    let mut model_map = BTreeMap::new();
    for m in ["gpt-4.1", "gpt-4.1-mini"] {
        model_map.insert(
            m.to_string(),
            LocalModelConfig {
                base_url: "http://mock.internal/v1".to_string(),
                api_key: Some("sk-mock".to_string()),
                api_key_env: None,
                extra_headers: BTreeMap::new(),
                default_temperature: Some(0.1),
                default_max_output_tokens: Some(1024),
            },
        );
    }

    let daemon_tmp = tmp.path().join("daemon");
    std::fs::create_dir_all(&daemon_tmp).unwrap();
    let mut allowed = default_allowed_workspace_dirs();
    let env_tmp = normalize_and_resolve_workspace_path(&std::env::temp_dir());
    if !allowed.contains(&env_tmp) {
        allowed.push(env_tmp);
    }
    let norm_tmp = normalize_and_resolve_workspace_path(tmp.path());
    if !allowed.contains(&norm_tmp) {
        allowed.push(norm_tmp);
    }

    let daemon_cfg = DaemonConfig {
        node_id: NodeId::new("acp-node-1"),
        server_url: server_url.clone(),
        auth_token: auth_token.map(str::to_string),
        executor_mode: ExecutorMode::InProcess,
        max_concurrent_runners: 4,
        max_turns: Some(8),
        max_tool_calls_per_turn: 10,
        default_system_prompt: "Daemon test prompt".to_string(),
        default_model: Some("gpt-4.1".to_string()),
        temp_root_dir: daemon_tmp.clone(),
        extensions_dir: daemon_tmp.join("extensions"),
        max_cached_extension_versions: 3,
        allowed_workspace_dirs: allowed,
        labels: BTreeMap::new(),
        taints: Vec::new(),
        auto_discover_models: false,
        use_cluster_models: true,
        models: model_map,
        default_permissions: PermissionPolicyLayer::default(),
        parallel: ParallelDaemonConfig::default(),
    };

    let backend = Arc::new(ScriptedBackend {
        workspace_file,
        outside_file,
        call_count: Arc::new(Mutex::new(0)),
    });
    let daemon = AgentDaemon::new(daemon_cfg).with_model_backend(backend);
    let d_cancel = CancellationToken::new();
    daemon.start(d_cancel.clone()).await.unwrap();

    for _ in 0..40 {
        let nodes = client.list_nodes().await.unwrap();
        if nodes.iter().any(|n| n.status.phase == NodePhase::Ready) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    (server_url, client, d_cancel, s_cancel, tmp)
}
