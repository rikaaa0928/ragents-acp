use crate::aio_isolation::{
    acquire_instance_layout, backfill_shared_blobs, seed_instance_blobs, AcquiredInstanceLayout,
    InstanceDescriptor, LayoutRequest,
};
use anyhow::{anyhow, Result};
use chrono::Utc;
use ragents_apiserver::{
    serve_uds, ApiServerExtensions, ApiServerState, ApiserverConfig, ApiserverExtensionsConfig,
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
    normalize_and_resolve_workspace_path, CanonicalExtensionId, NodeId, NodePhase,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub const DEFAULT_ONLINE_COLLECTION_URL: &str =
    "https://rikaaa0928.github.io/ragents-acp/collection.toml";

#[derive(Debug, Clone)]
pub struct EmbeddedStackConfig {
    pub mode: String,
    pub state_dir: Option<PathBuf>,
    pub instance_id: Option<String>,
    pub db_path: Option<PathBuf>,
    pub ephemeral: bool,
    pub extensions_dir: Option<PathBuf>,
    pub node_id: Option<String>,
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
    pub auth_token: String,
    pub slot_label: String,
    pub db_path: Option<PathBuf>,
    pub api_socket_path: PathBuf,
    pub cancel: CancellationToken,
    layout: Option<AcquiredInstanceLayout>,
    descriptor: InstanceDescriptor,
}

impl EmbeddedStackHandle {
    pub fn descriptor(&self) -> &InstanceDescriptor {
        &self.descriptor
    }

    pub fn set_acp_endpoint(&mut self, endpoint: String) -> Result<()> {
        self.descriptor.acp_endpoint = Some(endpoint);
        if let Some(ref layout) = self.layout {
            layout.write_descriptor(&self.descriptor)?;
        }
        Ok(())
    }

    pub async fn shutdown_and_cleanup(mut self) {
        self.cancel.cancel();
        tokio::time::sleep(Duration::from_millis(80)).await;
        self.cleanup_inner();
    }

    fn cleanup_inner(&mut self) {
        self.cancel.cancel();
        if let Some(mut layout) = self.layout.take() {
            backfill_shared_blobs(
                &layout.extensions_dir.join("blobs"),
                &layout.shared_blobs_dir,
            );
            layout.cleanup_on_exit();
        }
    }
}

impl Drop for EmbeddedStackHandle {
    fn drop(&mut self) {
        self.cleanup_inner();
    }
}

pub fn default_online_extensions_config() -> ApiserverExtensionsConfig {
    let ext = |id: &str, enabled: Option<bool>, config: Option<serde_json::Value>| {
        ApiserverInstallExtensionConfig {
            id: CanonicalExtensionId::parse(id).expect("valid extension id"),
            version: Some("latest".to_string()),
            wasm_url: None,
            mirrors: Vec::new(),
            sha256: None,
            wit_version: None,
            enabled,
            config,
            allowed_dirs: None,
            filter_env: None,
        }
    };

    let collection_url = std::env::var("RAGENTS_ACP_COLLECTION_URL")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| DEFAULT_ONLINE_COLLECTION_URL.to_string());

    ApiserverExtensionsConfig {
        repo_collections: vec![collection_url],
        repositories: Vec::new(),
        install: vec![
            ext(
                "shell",
                Some(true),
                Some(serde_json::json!({
                    "default_timeout_seconds": 600,
                    "max_output_lines": 2000,
                    "max_output_bytes": 51200
                })),
            ),
            ext("file_editor", Some(true), None),
            ext("image_viewer", Some(true), None),
            ext("agents_md", Some(true), None),
            ext(
                "skills",
                Some(true),
                Some(serde_json::json!({
                    "include_workspace": true,
                    "include_global": false
                })),
            ),
            ext(
                "compaction",
                Some(true),
                Some(serde_json::json!({
                    "enabled": true,
                    "trigger_tokens": 510000,
                    "keep_recent_tokens": 64000
                })),
            ),
            ext("session_history", Some(true), None),
            ext("permissions", Some(true), None),
            ext(
                crate::mcp_session::DEFAULT_MCP_EXTENSION_ID,
                Some(false),
                None,
            ),
        ],
        interceptors: Vec::new(),
    }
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

fn build_apiserver_extensions(auth_token: &str) -> ApiServerExtensions {
    let mut exts = ApiServerExtensions::new();
    exts.add_authn(Arc::new(StaticTokenAuthnPlugin::new(
        auth_token.to_string(),
    )));
    exts
}

fn load_daemon_config(
    cfg: &EmbeddedStackConfig,
    layout: &AcquiredInstanceLayout,
    local_server_url: &str,
    effective_token: &str,
) -> Result<DaemonConfig> {
    let target_node_id = cfg
        .node_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&layout.default_node_id);

    let mut d_cfg = if let Some(ref path) = cfg.daemon_config {
        DaemonConfig::load_from_file(expand_tilde(path))?
    } else if let Some(default_path) = resolve_default_daemon_config_path() {
        DaemonConfig::load_from_file(default_path)?
    } else {
        DaemonConfig::default_cluster(NodeId::new(target_node_id), local_server_url)
    };

    d_cfg.server_url = local_server_url.to_string();
    // Always keep each embedded AIO daemon isolated on data paths, IPC, supervisor & auth.
    d_cfg.parallel.enabled = false;
    d_cfg.auth_token = Some(effective_token.to_string());
    d_cfg.node_id = NodeId::new(target_node_id);
    d_cfg.temp_root_dir = layout.temp_root_dir.clone();
    d_cfg.extensions_dir = layout.extensions_dir.clone();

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
    #[cfg(not(unix))]
    {
        let _ = cfg;
        return Err(anyhow!(
            "ragents-acp-aio requires Unix Domain Sockets (Linux/macOS); TCP fallback is disabled"
        ));
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let layout = acquire_instance_layout(LayoutRequest {
            state_dir: cfg.state_dir.as_deref(),
            startup_dir: &cfg.startup_dir,
            instance_id: cfg.instance_id.as_deref(),
            explicit_db: cfg.db_path.as_deref(),
            ephemeral: cfg.ephemeral,
            explicit_extensions_dir: cfg.extensions_dir.as_deref(),
        })?;

        seed_instance_blobs(
            &layout.shared_blobs_dir,
            &layout.extensions_dir.join("blobs"),
        );

        let effective_token = cfg
            .auth_token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("aio_{}", Uuid::new_v4().simple()));

        let store = match layout.db_path {
            Some(ref db_path) => SqliteStore::open(db_path)?,
            None => SqliteStore::open_in_memory()?,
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
        let exts = build_apiserver_extensions(&effective_token);
        let state = ApiServerState::new_with_catalog(store, DEFAULT_LEASE_TTL_MS, catalog.clone())
            .with_extensions(exts);

        if let Err(err) = catalog.refresh(Some(&state.store)).await {
            tracing::warn!("initial cluster model discovery warning: {err}");
        }
        if let Err(err) = state.seed_extensions_from_config().await {
            tracing::warn!("initial online extension seeding warning: {err}");
        }

        let cancel = CancellationToken::new();
        let uds_listener = tokio::net::UnixListener::bind(&layout.api_socket_path)?;
        let _ = std::fs::set_permissions(
            &layout.api_socket_path,
            std::fs::Permissions::from_mode(0o600),
        );
        serve_uds(uds_listener, state, cancel.clone()).await?;
        let local_server_url = format!("unix://{}", layout.api_socket_path.display());
        let client =
            RagentsClient::new(&local_server_url).with_auth_token(Some(effective_token.clone()));

        let d_cfg = load_daemon_config(&cfg, &layout, &local_server_url, &effective_token)?;
        let registered_node_id = d_cfg.node_id.clone();
        let current_exe = std::env::current_exe()?;
        let executor = Arc::new(
            SubprocessExecutor::new()
                .with_worker_binary(current_exe)
                .with_ipc_dir(&layout.socket_dir)
                .with_require_uds(true),
        );
        let daemon = AgentDaemon::new(d_cfg).with_executor(executor);
        daemon.start(cancel.clone()).await?;

        wait_for_node_ready(&client, &registered_node_id, &cancel).await?;
        backfill_shared_blobs(
            &layout.extensions_dir.join("blobs"),
            &layout.shared_blobs_dir,
        );

        let descriptor = InstanceDescriptor {
            pid: std::process::id(),
            mode: cfg.mode,
            startup_dir: normalize_and_resolve_workspace_path(&cfg.startup_dir)
                .to_string_lossy()
                .into_owned(),
            slot: layout.slot_label.clone(),
            node_id: registered_node_id.to_string(),
            db_path: layout
                .db_path
                .as_ref()
                .map(|p| p.to_string_lossy().into_owned()),
            extensions_dir: layout.extensions_dir.to_string_lossy().into_owned(),
            temp_root_dir: layout.temp_root_dir.to_string_lossy().into_owned(),
            api_uds: layout.api_socket_path.to_string_lossy().into_owned(),
            acp_endpoint: None,
            started_at: Utc::now(),
        };
        layout.write_descriptor(&descriptor)?;

        Ok(EmbeddedStackHandle {
            server_url: local_server_url,
            node_id: registered_node_id,
            auth_token: effective_token,
            slot_label: layout.slot_label.clone(),
            db_path: layout.db_path.clone(),
            api_socket_path: layout.api_socket_path.clone(),
            cancel,
            layout: Some(layout),
            descriptor,
        })
    }
}
