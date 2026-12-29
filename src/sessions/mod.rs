mod list_and_fork;

pub use list_and_fork::{handle_fork_session, handle_list_sessions};

use crate::commands::available_commands;
use crate::config::{
    SchedulingStrategy, ANNOTATION_CWD, ANNOTATION_QUEUE_MODE, ANNOTATION_ROOT_SESSION_ID,
};
use crate::event_pump::replay_session_history;
use crate::mcp_session::{
    apply_mcp_extension_override, apply_mcp_http_permissions, resolve_session_mcp,
};
use crate::session_control::apply_config_option;
use crate::session_state::{map_client_error, session_cwd, ConnectionState, SessionSlot};
use crate::translate::system_prompt_to_string;
use agent_client_protocol::v1::schema as v1;
use agent_client_protocol::{Client, Error};
use ragents_client::RagentsClient;
use ragents_protocol::{
    CreateMetadata, CreateSessionRequest, DesiredSessionPhase, MetadataPatch, ModelRequestSpec,
    NodeId, NodePhase, PatchSessionRequest, PermissionPolicyLayer, SchedulingMode, Session,
    SessionId, SessionMutSpec, SessionMutSpecPatch, SessionPhase, SessionSpec,
};
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub fn validate_abs_paths(cwd: &Path, additional: &[PathBuf]) -> Result<(), Error> {
    if !cwd.is_absolute() {
        return Err(Error::invalid_params().data(format!(
            "cwd must be an absolute path, got '{}'",
            cwd.display()
        )));
    }
    for dir in additional {
        if !dir.is_absolute() {
            return Err(Error::invalid_params().data(format!(
                "additionalDirectories entry must be an absolute path, got '{}'",
                dir.display()
            )));
        }
    }
    Ok(())
}

fn validate_initial_config_options(
    entries: &[v1::InitialSessionConfigOption],
) -> Result<(), Error> {
    let mut seen = HashSet::new();
    for entry in entries {
        if !seen.insert(entry.config_id.0.as_ref().to_string()) {
            return Err(Error::invalid_params().data(format!(
                "duplicate configId '{}' in initial configOptions",
                entry.config_id.0
            )));
        }
    }
    Ok(())
}

async fn resolve_scheduling(
    state: &ConnectionState,
    client: &RagentsClient,
    cwd: &Path,
) -> Result<SchedulingMode, Error> {
    let use_pinned = match state.config.scheduling {
        SchedulingStrategy::Pinned => true,
        SchedulingStrategy::Floating => false,
        SchedulingStrategy::Auto => {
            if state.config.node_id.is_some() {
                true
            } else {
                let nodes = client.list_nodes().await.map_err(map_client_error)?;
                let ready_count = nodes
                    .iter()
                    .filter(|n| n.status.phase == NodePhase::Ready)
                    .count();
                ready_count == 1
            }
        }
    };

    if use_pinned {
        let node_id = if let Some(ref explicit) = state.config.node_id {
            NodeId::new(explicit.clone())
        } else {
            let nodes = client.list_nodes().await.map_err(map_client_error)?;
            let ready: Vec<_> = nodes
                .into_iter()
                .filter(|n| n.status.phase == NodePhase::Ready)
                .collect();
            if ready.len() == 1 {
                NodeId::new(&ready[0].metadata.id)
            } else if ready.is_empty() {
                return Err(Error::invalid_request()
                    .data("no Ready ragents-daemon node found for pinned ACP session"));
            } else {
                return Err(Error::invalid_params()
                    .data("multiple Ready nodes present; specify --node <id> or --mode floating"));
            }
        };
        Ok(SchedulingMode::Pinned {
            node_id,
            workspace_path: cwd.to_path_buf(),
        })
    } else {
        Ok(SchedulingMode::Floating {
            node_selector: state.config.node_selector.clone(),
        })
    }
}

pub async fn emit_available_commands(
    cx: &agent_client_protocol::v1::ConnectionTo<Client>,
    acp_session_id: &v1::SessionId,
) {
    let _ = cx.send_notification(v1::SessionNotification::new(
        acp_session_id.clone(),
        v1::SessionUpdate::AvailableCommandsUpdate(v1::AvailableCommandsUpdate::new(
            available_commands(),
        )),
    ));
}

pub async fn handle_new_session(
    state: &ConnectionState,
    req: v1::NewSessionRequest,
) -> Result<v1::NewSessionResponse, Error> {
    validate_abs_paths(&req.cwd, &req.additional_directories)?;
    validate_initial_config_options(&req.config_options)?;
    let system_prompt = req
        .system_prompt
        .as_ref()
        .map(system_prompt_to_string)
        .transpose()?;

    let client = state.auth.require_client()?;
    let scheduling = resolve_scheduling(state, &client, &req.cwd).await?;
    let models = client.list_models().await.map_err(map_client_error)?;

    let root_sid = SessionId::generate();
    let resolved_mcp = resolve_session_mcp(
        state,
        &client,
        root_sid.as_str(),
        &req.cwd,
        &scheduling,
        &req.mcp_servers,
    )
    .await?;
    let (extensions, _) = apply_mcp_extension_override(
        Vec::new(),
        &resolved_mcp.extension_id,
        &resolved_mcp.servers,
    );
    let mut permissions = PermissionPolicyLayer::default();
    if state.config.auto_allow_mcp_http {
        apply_mcp_http_permissions(&mut permissions, &resolved_mcp.allowed_http_hosts);
    }

    let mut annotations = BTreeMap::new();
    annotations.insert(
        ANNOTATION_CWD.to_string(),
        req.cwd.to_string_lossy().into_owned(),
    );
    annotations.insert(
        ANNOTATION_QUEUE_MODE.to_string(),
        state.config.default_queue_mode.as_str().to_string(),
    );
    annotations.insert(
        ANNOTATION_ROOT_SESSION_ID.to_string(),
        root_sid.as_str().to_string(),
    );

    let mut labels = state.config.default_labels.clone();
    labels.insert("acp.bridge".to_string(), "v1".to_string());
    if let Some(info) = state.client_info() {
        labels.insert("acp.client".to_string(), info.name);
    }

    let initial_model = state
        .config
        .default_model
        .clone()
        .or_else(|| models.default_model.clone())
        .map(ModelRequestSpec::new);

    let root_sid_str = root_sid.as_str().to_string();
    let create_req = CreateSessionRequest {
        session_id: Some(root_sid),
        metadata: CreateMetadata {
            labels,
            annotations,
        },
        spec: SessionSpec {
            scheduling,
            sources: vec![],
            producer: None,
        },
        mut_spec: SessionMutSpec {
            desired_phase: DesiredSessionPhase::Open,
            system_prompt,
            model: initial_model,
            extensions,
            permissions,
            extra_tmp_dirs: req.additional_directories.clone(),
            tolerations: state.config.tolerations.clone(),
            bound_node_id: None,
        },
        initial_message: None,
    };

    let created = match client.create_session(create_req).await {
        Ok(resp) => resp,
        Err(err) => {
            state.mcp_bridge.release_session(&root_sid_str).await;
            return Err(map_client_error(err));
        }
    };
    let mut session = created.session;
    let acp_sid = session.metadata.id.as_str().to_string();
    let slot_arc = state.register_slot(SessionSlot {
        acp_session_id: acp_sid.clone(),
        ragents_session_id: SessionId::new(&session.metadata.id),
        cwd: req.cwd,
        queue_mode: state.config.default_queue_mode,
        last_rv: session.metadata.resource_version.value(),
        active_turn: None,
    });

    for entry in &req.config_options {
        let _ = apply_config_option(
            state,
            &client,
            &slot_arc,
            &mut session,
            &entry.config_id,
            &entry.value,
        )
        .await;
    }

    let queue_mode = slot_arc.lock().await.queue_mode;
    let models = client.list_models().await.map_err(map_client_error)?;
    Ok(v1::NewSessionResponse::new(acp_sid)
        .modes(state.build_mode_state())
        .config_options(state.build_config_options(&models, Some(&session), queue_mode)))
}

struct ExistingSessionParams<'a> {
    session_id: &'a v1::SessionId,
    cwd: &'a Path,
    additional_directories: &'a [PathBuf],
    mcp_servers: &'a [v1::McpServer],
    system_prompt: Option<&'a v1::SystemPrompt>,
    config_options: &'a [v1::InitialSessionConfigOption],
}

async fn setup_existing_session(
    state: &ConnectionState,
    client: &RagentsClient,
    params: ExistingSessionParams<'_>,
) -> Result<(Arc<tokio::sync::Mutex<SessionSlot>>, Session), Error> {
    let session_id = params.session_id;
    let cwd = params.cwd;
    let additional_directories = params.additional_directories;
    let mcp_servers = params.mcp_servers;
    let system_prompt = params.system_prompt;
    let config_options = params.config_options;
    validate_abs_paths(cwd, additional_directories)?;
    validate_initial_config_options(config_options)?;
    let parsed_prompt = system_prompt.map(system_prompt_to_string).transpose()?;

    let (slot_arc, mut session) = state.resolve_session_handle(client, session_id).await?;
    let stored_cwd = session_cwd(&session);
    if session.spec.scheduling.is_pinned() && stored_cwd != cwd {
        return Err(Error::invalid_params().data(format!(
            "pinned session cwd mismatch: expected '{}', got '{}'",
            stored_cwd.display(),
            cwd.display()
        )));
    }

    let resolved_mcp = resolve_session_mcp(
        state,
        client,
        session_id.0.as_ref(),
        cwd,
        &session.spec.scheduling,
        mcp_servers,
    )
    .await?;

    let mut ms_patch = SessionMutSpecPatch::default();
    let mut needs_patch = false;
    let (next_exts, exts_changed) = apply_mcp_extension_override(
        session.mut_spec.extensions.clone(),
        &resolved_mcp.extension_id,
        &resolved_mcp.servers,
    );
    if exts_changed {
        ms_patch.extensions = Some(next_exts);
        needs_patch = true;
    }
    if state.config.auto_allow_mcp_http && !resolved_mcp.allowed_http_hosts.is_empty() {
        let mut next_perms = session.mut_spec.permissions.clone();
        if apply_mcp_http_permissions(&mut next_perms, &resolved_mcp.allowed_http_hosts) {
            ms_patch.permissions = Some(next_perms);
            needs_patch = true;
        }
    }
    if session.status.phase != SessionPhase::Open {
        ms_patch.desired_phase = Some(DesiredSessionPhase::Open);
        needs_patch = true;
    }
    if let Some(prompt_text) = parsed_prompt {
        ms_patch.system_prompt = Some(Some(prompt_text));
        needs_patch = true;
    }
    if !additional_directories.is_empty() || !session.mut_spec.extra_tmp_dirs.is_empty() {
        ms_patch.extra_tmp_dirs = Some(additional_directories.to_vec());
        needs_patch = true;
    }

    let mut meta_patch = None;
    if session
        .metadata
        .annotations
        .get(ANNOTATION_CWD)
        .map(PathBuf::from)
        .as_deref()
        != Some(cwd)
    {
        let mut anns = session.metadata.annotations.clone();
        anns.insert(
            ANNOTATION_CWD.to_string(),
            cwd.to_string_lossy().into_owned(),
        );
        meta_patch = Some(MetadataPatch {
            labels: None,
            annotations: Some(anns),
        });
        needs_patch = true;
    }

    if needs_patch {
        session = client
            .patch_session(
                &SessionId::new(&session.metadata.id),
                PatchSessionRequest {
                    metadata: meta_patch,
                    mut_spec: Some(ms_patch),
                },
            )
            .await
            .map_err(map_client_error)?;
    }

    {
        let mut g = slot_arc.lock().await;
        g.cwd = cwd.to_path_buf();
        g.last_rv = session.metadata.resource_version.value();
    }

    for entry in config_options {
        let _ = apply_config_option(
            state,
            client,
            &slot_arc,
            &mut session,
            &entry.config_id,
            &entry.value,
        )
        .await;
    }

    Ok((slot_arc, session))
}

pub async fn handle_load_session(
    state: &ConnectionState,
    req: v1::LoadSessionRequest,
    cx: &agent_client_protocol::v1::ConnectionTo<Client>,
) -> Result<v1::LoadSessionResponse, Error> {
    let client = state.auth.require_client()?;
    let (slot_arc, session) = setup_existing_session(
        state,
        &client,
        ExistingSessionParams {
            session_id: &req.session_id,
            cwd: &req.cwd,
            additional_directories: &req.additional_directories,
            mcp_servers: &req.mcp_servers,
            system_prompt: req.system_prompt.as_ref(),
            config_options: &req.config_options,
        },
    )
    .await?;

    let rv = replay_session_history(
        state,
        &client,
        &SessionId::new(&session.metadata.id),
        &req.session_id,
        cx,
    )
    .await?;
    let queue_mode = {
        let mut g = slot_arc.lock().await;
        g.last_rv = rv;
        g.queue_mode
    };
    let models = client.list_models().await.map_err(map_client_error)?;
    Ok(v1::LoadSessionResponse::new()
        .modes(state.build_mode_state())
        .config_options(state.build_config_options(&models, Some(&session), queue_mode)))
}

pub async fn handle_resume_session(
    state: &ConnectionState,
    req: v1::ResumeSessionRequest,
) -> Result<v1::ResumeSessionResponse, Error> {
    let client = state.auth.require_client()?;
    let (slot_arc, session) = setup_existing_session(
        state,
        &client,
        ExistingSessionParams {
            session_id: &req.session_id,
            cwd: &req.cwd,
            additional_directories: &req.additional_directories,
            mcp_servers: &req.mcp_servers,
            system_prompt: req.system_prompt.as_ref(),
            config_options: &req.config_options,
        },
    )
    .await?;
    let queue_mode = slot_arc.lock().await.queue_mode;
    let models = client.list_models().await.map_err(map_client_error)?;
    Ok(v1::ResumeSessionResponse::new()
        .modes(state.build_mode_state())
        .config_options(state.build_config_options(&models, Some(&session), queue_mode)))
}
