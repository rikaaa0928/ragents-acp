use anyhow::{anyhow, Result};
use ragents_apiserver::{
    serve_tcp, ApiServerExtensions, ApiServerState, ApiserverConfig, ApiserverExtensionsConfig,
    ApiserverInstallExtensionConfig, ClusterModelCatalog, SqliteStore, StaticTokenAuthnPlugin,
    DEFAULT_LEASE_TTL_MS,
};
use ragents_client::RagentsClient;
use ragents_core::SubprocessExecutor;
use ragents_daemon::{
    expand_tilde, parse_workspace_dirs_csv, resolve_default_daemon_config_path, AgentDaemon,
    DaemonConfig,
};
use ragents_protocol::{
    normalize_and_resolve_workspace_path, CanonicalExtensionId, ExtensionRepoEntry, NodeId,
    NodePhase,
};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

pub const DEFAULT_ONLINE_REGISTRY_INDEX: &str = "https://rikaaa0928.github.io/ragents/index.json";

#[derive(Debug, Clone)]
pub struct EmbeddedStackConfig {
    pub db_path: Option<PathBuf>,
    pub ephemeral: bool,
    pub api_bind: String,
    pub node_id: String,
    pub auth_token: Option<String>,
    pub apiserver_config: Option<PathBuf>,
    pub daemon_config: Option<PathBuf>,
    pub startup_dir: PathBuf,
    pub extra_workdirs: Vec<PathBuf>,
    pub allowed_workspace_dirs: Option<String>,
    pub auto_discover_models: Option<bool>,
    pub default_extensions: bool,
}

pub struct EmbeddedStackHandle {
    pub server_url: String,
    pub node_id: NodeId,
    pub cancel: CancellationToken,
}

impl EmbeddedStackHandle {
    pub fn shutdown(&self) {
        self.cancel.cancel();
    }
}

pub fn default_online_extensions_config() -> ApiserverExtensionsConfig {
    let ext = |id: &str, config: Option<serde_json::Value>| ApiserverInstallExtensionConfig {
        id: CanonicalExtensionId::parse(id).expect("valid core extension id"),
        version: Some("latest".to_string()),
        wasm_url: None,
        mirrors: Vec::new(),
        sha256: None,
        wit_version: None,
        enabled: Some(true),
        config,
        allowed_dirs: None,
        filter_env: None,
    };

    ApiserverExtensionsConfig {
        repo_collections: Vec::new(),
        repositories: vec![ExtensionRepoEntry {
            name: "default".to_string(),
            index_url: DEFAULT_ONLINE_REGISTRY_INDEX.to_string(),
            enabled: true,
            allow: Vec::new(),
            deny: Vec::new(),
        }],
        install: vec![
            ext(
                "shell",
                Some(serde_json::json!({
                    "default_timeout_seconds": 600,
                    "max_output_lines": 2000,
                    "max_output_bytes": 51200
                })),
            ),
            ext("file_editor", None),
            ext("image_viewer", None),
            ext("agents_md", None),
            ext(
                "skills",
                Some(serde_json::json!({
                    "include_workspace": true,
                    "include_global": false
                })),
            ),
            ext(
                "compaction",
                Some(serde_json::json!({
                    "enabled": true,
                    "trigger_tokens": 510000,
                    "keep_recent_tokens": 64000
                })),
            ),
            ext("session_history", None),
            ext("permissions", None),
        ],
        interceptors: Vec::new(),
    }
}

pub fn default_db_path_for_startup_dir(startup_dir: &Path) -> PathBuf {
    let base_dir = dirs::data_local_dir()
        .or_else(dirs::config_dir)
        .unwrap_or_else(std::env::temp_dir)
        .join("ragents")
        .join("aio");
    let canonical = normalize_and_resolve_workspace_path(startup_dir);
    let mut hasher = Sha256::new();
    hasher.update(canonical.to_string_lossy().as_bytes());
    let digest = format!("{:x}", hasher.finalize());
    base_dir.join(format!("{}.sqlite3", &digest[..16]))
}

pub fn push_allowed_dir_unique(dirs: &mut Vec<PathBuf>, dir: &Path) {
    let abs = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(dir))
            .unwrap_or_else(|_| dir.to_path_buf())
    };
    if !dirs.contains(&abs) {
        dirs.push(abs.clone());
    }
    let resolved = normalize_and_resolve_workspace_path(&abs);
    if !dirs.contains(&resolved) {
        dirs.push(resolved);
    }
}

fn build_apiserver_extensions(auth_token: &Option<String>) -> ApiServerExtensions {
    let mut exts = ApiServerExtensions::new();
    if let Some(ref tok) = auth_token {
        let trimmed = tok.trim();
        if !trimmed.is_empty() {
            exts.add_authn(Arc::new(StaticTokenAuthnPlugin::new(trimmed.to_string())));
        }
    }
    exts
}

fn load_daemon_config(cfg: &EmbeddedStackConfig, local_server_url: &str) -> Result<DaemonConfig> {
    let mut loaded_from_file = false;
    let mut d_cfg = if let Some(ref path) = cfg.daemon_config {
        loaded_from_file = true;
        DaemonConfig::load_from_file(expand_tilde(path))?
    } else if let Some(default_path) = resolve_default_daemon_config_path() {
        loaded_from_file = true;
        DaemonConfig::load_from_file(default_path)?
    } else {
        DaemonConfig::default_cluster(NodeId::new(&cfg.node_id), local_server_url)
    };

    if !loaded_from_file {
        if let Ok(ext_dir) = std::env::var("RAGENTS_EXTENSIONS_DIR") {
            let trimmed = ext_dir.trim();
            if !trimmed.is_empty() {
                d_cfg.extensions_dir = expand_tilde(Path::new(trimmed));
            }
        }
    }

    d_cfg.server_url = local_server_url.to_string();
    // Always keep embedded daemon isolated from host ParallelSupervisor sockets & remote node tokens.
    d_cfg.parallel.enabled = false;
    d_cfg.auth_token = cfg.auth_token.clone().filter(|tok| !tok.trim().is_empty());
    if !cfg.node_id.trim().is_empty() {
        d_cfg.node_id = NodeId::new(&cfg.node_id);
    }
    if let Some(adm) = cfg.auto_discover_models {
        d_cfg.auto_discover_models = adm;
    }
    if let Some(ref raw_dirs) = cfg.allowed_workspace_dirs {
        d_cfg.allowed_workspace_dirs = parse_workspace_dirs_csv(raw_dirs);
    }

    // Always include startup directory and explicit --workdir entries in the workspace whitelist.
    push_allowed_dir_unique(&mut d_cfg.allowed_workspace_dirs, &cfg.startup_dir);
    for w in &cfg.extra_workdirs {
        push_allowed_dir_unique(&mut d_cfg.allowed_workspace_dirs, w);
    }

    Ok(d_cfg)
}

async fn wait_for_node_ready(
    client: &RagentsClient,
    node_id: &NodeId,
    cancel: &CancellationToken,
) -> Result<()> {
    for _ in 0..100 {
        if cancel.is_cancelled() {
            return Err(anyhow!("embedded stack cancelled during node registration"));
        }
        if let Ok(nodes) = client.list_nodes().await {
            if nodes
                .iter()
                .any(|n| n.metadata.id == node_id.as_str() && n.status.phase == NodePhase::Ready)
            {
                return Ok(());
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Err(anyhow!(
        "timed out waiting for embedded daemon node '{}' to become Ready",
        node_id
    ))
}

pub async fn start_embedded_stack(cfg: EmbeddedStackConfig) -> Result<EmbeddedStackHandle> {
    let store = if cfg.ephemeral {
        SqliteStore::open_in_memory()?
    } else {
        let db_path = cfg
            .db_path
            .clone()
            .unwrap_or_else(|| default_db_path_for_startup_dir(&cfg.startup_dir));
        SqliteStore::open(&db_path)?
    };

    let mut apiserver_cfg = match cfg.apiserver_config {
        Some(ref path) => ApiserverConfig::load_from_file(expand_tilde(path))?,
        None => ApiserverConfig::load_from_env(),
    };
    if let Some(adm) = cfg.auto_discover_models {
        apiserver_cfg.auto_discover_models = adm;
    }
    if cfg.default_extensions && apiserver_cfg.extensions.is_empty() {
        apiserver_cfg.extensions = default_online_extensions_config();
    }

    let catalog = Arc::new(ClusterModelCatalog::from_config(apiserver_cfg));
    let exts = build_apiserver_extensions(&cfg.auth_token);
    let state = ApiServerState::new_with_catalog(store, DEFAULT_LEASE_TTL_MS, catalog.clone())
        .with_extensions(exts);

    if let Err(err) = catalog.refresh(Some(&state.store)).await {
        tracing::warn!("initial cluster model discovery warning: {err}");
    }
    if let Err(err) = state.seed_extensions_from_config().await {
        tracing::warn!("initial online extension seeding warning: {err}");
    }

    let cancel = CancellationToken::new();
    let listener = TcpListener::bind(&cfg.api_bind).await?;
    let addr = serve_tcp(listener, state, cancel.clone()).await?;
    let local_server_url = format!("http://{addr}");

    let d_cfg = load_daemon_config(&cfg, &local_server_url)?;
    let registered_node_id = d_cfg.node_id.clone();
    let current_exe = std::env::current_exe()?;
    let executor = Arc::new(SubprocessExecutor::new().with_worker_binary(current_exe));
    let daemon = AgentDaemon::new(d_cfg).with_executor(executor);
    daemon.start(cancel.clone()).await?;

    let client = RagentsClient::new(&local_server_url).with_auth_token(cfg.auth_token.clone());
    wait_for_node_ready(&client, &registered_node_id, &cancel).await?;

    Ok(EmbeddedStackHandle {
        server_url: local_server_url,
        node_id: registered_node_id,
        cancel,
    })
}
