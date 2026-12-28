use anyhow::{anyhow, Result};
use chrono::{DateTime, Utc};
use ragents_protocol::normalize_and_resolve_workspace_path;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstanceDescriptor {
    pub pid: u32,
    pub mode: String,
    pub startup_dir: String,
    pub slot: String,
    pub node_id: String,
    pub db_path: Option<String>,
    pub extensions_dir: String,
    pub temp_root_dir: String,
    pub api_uds: String,
    pub acp_endpoint: Option<String>,
    pub started_at: DateTime<Utc>,
}

pub struct AcquiredInstanceLayout {
    pub state_dir: PathBuf,
    pub shared_blobs_dir: PathBuf,
    pub socket_dir: PathBuf,
    pub api_socket_path: PathBuf,
    pub slot_label: String,
    pub default_node_id: String,
    pub db_path: Option<PathBuf>,
    pub extensions_dir: PathBuf,
    pub temp_root_dir: PathBuf,
    pub instance_json_path: PathBuf,
    pub cleanup_dirs: Vec<PathBuf>,
    pub lock_files: Vec<File>,
}

impl AcquiredInstanceLayout {
    pub fn write_descriptor(&self, desc: &InstanceDescriptor) -> Result<()> {
        if let Some(parent) = self.instance_json_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp = self
            .instance_json_path
            .with_extension(format!("json.tmp.{}", std::process::id()));
        let json = serde_json::to_vec_pretty(desc)?;
        std::fs::write(&tmp, json)?;
        std::fs::rename(&tmp, &self.instance_json_path)?;
        Ok(())
    }

    pub fn cleanup_on_exit(&mut self) {
        let _ = std::fs::remove_file(&self.api_socket_path);
        let _ = std::fs::remove_file(&self.instance_json_path);
        for dir in &self.cleanup_dirs {
            let _ = std::fs::remove_dir_all(dir);
        }
        self.lock_files.clear();
    }
}

pub fn default_aio_state_dir() -> PathBuf {
    dirs::data_local_dir()
        .or_else(dirs::config_dir)
        .unwrap_or_else(std::env::temp_dir)
        .join("ragents")
        .join("aio")
}

pub fn default_aio_socket_dir() -> PathBuf {
    if let Ok(env_dir) = std::env::var("RAGENTS_AIO_SOCKET_DIR") {
        let trimmed = env_dir.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed);
        }
    }
    let seed = dirs::home_dir()
        .map(|p| p.to_string_lossy().into_owned())
        .or_else(|| std::env::var("USER").ok())
        .unwrap_or_else(|| "default".to_string());
    let digest = sha256_hex_str(&seed);
    PathBuf::from(format!("/tmp/rga-{}", &digest[..6]))
}

pub fn sha256_hex_str(raw: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(raw.as_bytes());
    format!("{:x}", hasher.finalize())
}

pub fn sanitize_instance_slug(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 48
        || !trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
        || trimmed.starts_with('.')
    {
        return Err(anyhow!(
            "invalid --instance-id '{raw}': must be 1..=48 chars of [A-Za-z0-9._-] and not start with '.'"
        ));
    }
    Ok(trimmed.to_string())
}

fn try_acquire_exclusive_lock(lock_path: &Path) -> Result<Option<File>> {
    if let Some(parent) = lock_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(lock_path)?;
    match file.try_lock() {
        Ok(()) => {
            file.set_len(0)?;
            file.seek(SeekFrom::Start(0))?;
            let meta = format!("pid={}\nstarted_at={}\n", std::process::id(), Utc::now());
            file.write_all(meta.as_bytes())?;
            file.flush()?;
            Ok(Some(file))
        }
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(err)) => Err(err.into()),
    }
}

fn ensure_private_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder.create(dir)?;
        let _ = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700));
    }
    #[cfg(not(unix))]
    {
        std::fs::create_dir_all(dir)?;
    }
    Ok(())
}

fn verify_uds_path_budget(socket_dir: &Path) -> Result<()> {
    let sample = socket_dir.join(format!("w_{}_9999.sock", std::process::id()));
    let len = sample.to_string_lossy().len();
    if len > 100 {
        return Err(anyhow!(
            "UDS socket path '{}' ({len} bytes) exceeds 100-byte sun_path limit (macOS 104B / Linux 108B); set RAGENTS_AIO_SOCKET_DIR to a shorter directory",
            sample.display()
        ));
    }
    Ok(())
}

fn sweep_stale_temp_dirs(temp_base: &Path) {
    let Ok(entries) = std::fs::read_dir(temp_base) else {
        return;
    };
    let now = SystemTime::now();
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let lock_path = path.join("inst.lock");
        if !lock_path.is_file() {
            continue;
        }
        if let Ok(meta) = entry.metadata() {
            if let Ok(mtime) = meta.modified() {
                if now.duration_since(mtime).unwrap_or_default() < Duration::from_secs(10) {
                    continue;
                }
            }
        }
        if let Ok(file) = OpenOptions::new().read(true).write(true).open(&lock_path) {
            if file.try_lock().is_ok() {
                drop(file);
                let _ = std::fs::remove_dir_all(&path);
            }
        }
    }
}

pub struct LayoutRequest<'a> {
    pub state_dir: Option<&'a Path>,
    pub startup_dir: &'a Path,
    pub instance_id: Option<&'a str>,
    pub explicit_db: Option<&'a Path>,
    pub ephemeral: bool,
    pub explicit_extensions_dir: Option<&'a Path>,
}

pub fn acquire_instance_layout(req: LayoutRequest<'_>) -> Result<AcquiredInstanceLayout> {
    #[cfg(not(unix))]
    {
        let _ = req;
        return Err(anyhow!(
            "ragents-acp-aio requires Unix Domain Sockets (Linux/macOS)"
        ));
    }

    let state_dir = req
        .state_dir
        .map(PathBuf::from)
        .unwrap_or_else(default_aio_state_dir);
    std::fs::create_dir_all(&state_dir)?;
    let shared_blobs_dir = state_dir.join("blobs");
    std::fs::create_dir_all(&shared_blobs_dir)?;

    let socket_dir = default_aio_socket_dir();
    ensure_private_dir(&socket_dir)?;
    verify_uds_path_budget(&socket_dir)?;

    let short_id = Uuid::new_v4().simple().to_string();
    let short8 = &short_id[..8];
    let api_socket_path = socket_dir.join(format!("a_{}_{}.sock", std::process::id(), short8));
    let _ = std::fs::remove_file(&api_socket_path);

    let temp_base = std::env::temp_dir().join("ragents-aio");
    std::fs::create_dir_all(&temp_base)?;
    sweep_stale_temp_dirs(&temp_base);

    let mut lock_files = Vec::new();
    let mut cleanup_dirs = Vec::new();

    let inst_dir = temp_base.join(format!("inst-{}-{}", std::process::id(), short8));
    ensure_private_dir(&inst_dir)?;
    let inst_lock = try_acquire_exclusive_lock(&inst_dir.join("inst.lock"))?
        .ok_or_else(|| anyhow!("failed to lock temp instance dir '{}'", inst_dir.display()))?;
    lock_files.push(inst_lock);
    let temp_root_dir = inst_dir.join("tmp");
    ensure_private_dir(&temp_root_dir)?;
    cleanup_dirs.push(inst_dir.clone());

    if req.ephemeral {
        let runtime_dir =
            state_dir
                .join("runtime")
                .join(format!("eph-{}-{}", std::process::id(), short8));
        ensure_private_dir(&runtime_dir)?;
        let rt_lock =
            try_acquire_exclusive_lock(&runtime_dir.join("inst.lock"))?.ok_or_else(|| {
                anyhow!(
                    "failed to lock runtime dir '{}'",
                    runtime_dir.to_string_lossy()
                )
            })?;
        lock_files.push(rt_lock);
        cleanup_dirs.push(runtime_dir.clone());

        let extensions_dir = req
            .explicit_extensions_dir
            .map(PathBuf::from)
            .unwrap_or_else(|| inst_dir.join("extensions"));
        return Ok(AcquiredInstanceLayout {
            state_dir,
            shared_blobs_dir,
            socket_dir,
            api_socket_path,
            slot_label: format!("ephemeral-{short8}"),
            default_node_id: format!("node-aio-eph-{}", std::process::id()),
            db_path: None,
            extensions_dir,
            temp_root_dir,
            instance_json_path: runtime_dir.join("instance.json"),
            cleanup_dirs,
            lock_files,
        });
    }

    if let Some(explicit_db) = req.explicit_db {
        let lock_path = PathBuf::from(format!("{}.lock", explicit_db.display()));
        let db_lock = try_acquire_exclusive_lock(&lock_path)?.ok_or_else(|| {
            anyhow!(
                "database '{}' is already locked by another running ragents-acp-aio instance",
                explicit_db.display()
            )
        })?;
        lock_files.push(db_lock);

        let runtime_dir =
            state_dir
                .join("runtime")
                .join(format!("db-{}-{}", std::process::id(), short8));
        ensure_private_dir(&runtime_dir)?;
        let rt_lock = try_acquire_exclusive_lock(&runtime_dir.join("inst.lock"))?
            .ok_or_else(|| anyhow!("failed to lock runtime dir '{}'", runtime_dir.display()))?;
        lock_files.push(rt_lock);
        cleanup_dirs.push(runtime_dir.clone());

        let extensions_dir = req
            .explicit_extensions_dir
            .map(PathBuf::from)
            .unwrap_or_else(|| runtime_dir.join("extensions"));
        return Ok(AcquiredInstanceLayout {
            state_dir,
            shared_blobs_dir,
            socket_dir,
            api_socket_path,
            slot_label: format!("custom-db-{short8}"),
            default_node_id: format!("node-aio-{}", std::process::id()),
            db_path: Some(explicit_db.to_path_buf()),
            extensions_dir,
            temp_root_dir,
            instance_json_path: runtime_dir.join("instance.json"),
            cleanup_dirs,
            lock_files,
        });
    }

    let canonical_ws = normalize_and_resolve_workspace_path(req.startup_dir);
    let ws_hash = sha256_hex_str(&canonical_ws.to_string_lossy());
    let ws_dir = state_dir.join("workspaces").join(&ws_hash[..16]);
    std::fs::create_dir_all(&ws_dir)?;
    let _ = std::fs::write(
        ws_dir.join("workspace.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "startup_dir": canonical_ws.to_string_lossy(),
        }))
        .unwrap_or_default(),
    );

    if let Some(raw_id) = req.instance_id {
        let slug = sanitize_instance_slug(raw_id)?;
        let slot_dir = ws_dir.join(format!("named-{slug}"));
        std::fs::create_dir_all(&slot_dir)?;
        let lock = try_acquire_exclusive_lock(&slot_dir.join("slot.lock"))?.ok_or_else(|| {
            anyhow!(
                "named instance '{slug}' for workspace '{}' is already running",
                canonical_ws.display()
            )
        })?;
        lock_files.push(lock);
        let extensions_dir = req
            .explicit_extensions_dir
            .map(PathBuf::from)
            .unwrap_or_else(|| slot_dir.join("extensions"));
        return Ok(AcquiredInstanceLayout {
            state_dir,
            shared_blobs_dir,
            socket_dir,
            api_socket_path,
            slot_label: format!("named-{slug}"),
            default_node_id: format!("node-aio-{slug}"),
            db_path: Some(slot_dir.join("db.sqlite3")),
            extensions_dir,
            temp_root_dir,
            instance_json_path: slot_dir.join("instance.json"),
            cleanup_dirs,
            lock_files,
        });
    }

    for idx in 0..1024usize {
        let slot_name = format!("slot-{idx}");
        let slot_dir = ws_dir.join(&slot_name);
        std::fs::create_dir_all(&slot_dir)?;
        if let Some(lock) = try_acquire_exclusive_lock(&slot_dir.join("slot.lock"))? {
            lock_files.push(lock);
            let extensions_dir = req
                .explicit_extensions_dir
                .map(PathBuf::from)
                .unwrap_or_else(|| slot_dir.join("extensions"));
            return Ok(AcquiredInstanceLayout {
                state_dir,
                shared_blobs_dir,
                socket_dir,
                api_socket_path,
                slot_label: slot_name,
                default_node_id: format!("node-aio-s{idx}"),
                db_path: Some(slot_dir.join("db.sqlite3")),
                extensions_dir,
                temp_root_dir,
                instance_json_path: slot_dir.join("instance.json"),
                cleanup_dirs,
                lock_files,
            });
        }
    }

    Err(anyhow!(
        "no free instance slot available under '{}'",
        ws_dir.display()
    ))
}

pub fn seed_instance_blobs(shared_blobs_dir: &Path, instance_blobs_dir: &Path) {
    let Ok(entries) = std::fs::read_dir(shared_blobs_dir) else {
        return;
    };
    if std::fs::create_dir_all(instance_blobs_dir).is_err() {
        return;
    }
    for entry in entries.flatten() {
        let src = entry.path();
        if !src.is_file() {
            continue;
        }
        let Some(fname) = src.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !fname.ends_with(".wasm") {
            continue;
        }
        let dst = instance_blobs_dir.join(fname);
        if dst.exists() {
            continue;
        }
        if std::fs::hard_link(&src, &dst).is_err() {
            let tmp = instance_blobs_dir.join(format!("{fname}.seed.{}", Uuid::new_v4().simple()));
            if std::fs::copy(&src, &tmp).is_ok() {
                if std::fs::rename(&tmp, &dst).is_err() {
                    let _ = std::fs::remove_file(&tmp);
                }
            } else {
                let _ = std::fs::remove_file(&tmp);
            }
        }
    }
}

pub fn backfill_shared_blobs(instance_blobs_dir: &Path, shared_blobs_dir: &Path) {
    let Ok(entries) = std::fs::read_dir(instance_blobs_dir) else {
        return;
    };
    if std::fs::create_dir_all(shared_blobs_dir).is_err() {
        return;
    }
    for entry in entries.flatten() {
        let src = entry.path();
        if !src.is_file() {
            continue;
        }
        let Some(fname) = src.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !fname.ends_with(".wasm") || fname.len() != 69 {
            continue;
        }
        let dst = shared_blobs_dir.join(fname);
        if dst.exists() {
            continue;
        }
        if std::fs::hard_link(&src, &dst).is_err() {
            let tmp = shared_blobs_dir.join(format!("{fname}.seed.{}", Uuid::new_v4().simple()));
            if std::fs::copy(&src, &tmp).is_ok() {
                if std::fs::rename(&tmp, &dst).is_err() {
                    let _ = std::fs::remove_file(&tmp);
                }
            } else {
                let _ = std::fs::remove_file(&tmp);
            }
        }
    }
}

fn check_lock_is_live(lock_path: &Path) -> bool {
    let Ok(file) = OpenOptions::new().read(true).write(true).open(lock_path) else {
        return false;
    };
    match file.try_lock() {
        Ok(()) => {
            drop(file);
            false
        }
        Err(TryLockError::WouldBlock) => true,
        Err(_) => false,
    }
}

pub fn list_live_instances(state_dir: &Path) -> Vec<InstanceDescriptor> {
    let mut out = Vec::new();

    let inspect_dir = |dir: &Path, lock_name: &str, out: &mut Vec<InstanceDescriptor>| {
        let inst_path = dir.join("instance.json");
        if !inst_path.is_file() {
            return;
        }
        let lock_path = dir.join(lock_name);
        if check_lock_is_live(&lock_path) {
            if let Ok(raw) = std::fs::read(&inst_path) {
                if let Ok(desc) = serde_json::from_slice::<InstanceDescriptor>(&raw) {
                    out.push(desc);
                }
            }
        } else {
            if let Ok(raw) = std::fs::read(&inst_path) {
                if let Ok(desc) = serde_json::from_slice::<InstanceDescriptor>(&raw) {
                    let _ = std::fs::remove_file(&desc.api_uds);
                }
            }
            let _ = std::fs::remove_file(&inst_path);
        }
    };

    if let Ok(workspaces) = std::fs::read_dir(state_dir.join("workspaces")) {
        for ws in workspaces.flatten() {
            if !ws.path().is_dir() {
                continue;
            }
            if let Ok(slots) = std::fs::read_dir(ws.path()) {
                for slot in slots.flatten() {
                    if slot.path().is_dir() {
                        inspect_dir(&slot.path(), "slot.lock", &mut out);
                    }
                }
            }
        }
    }

    if let Ok(runtimes) = std::fs::read_dir(state_dir.join("runtime")) {
        for rt in runtimes.flatten() {
            let p = rt.path();
            if p.is_dir() {
                let before = out.len();
                inspect_dir(&p, "inst.lock", &mut out);
                if out.len() == before && !check_lock_is_live(&p.join("inst.lock")) {
                    if let Ok(meta) = rt.metadata() {
                        if let Ok(mtime) = meta.modified() {
                            if SystemTime::now().duration_since(mtime).unwrap_or_default()
                                >= Duration::from_secs(10)
                            {
                                let _ = std::fs::remove_dir_all(&p);
                            }
                        }
                    }
                }
            }
        }
    }

    out.sort_by_key(|d| d.started_at);
    out
}
