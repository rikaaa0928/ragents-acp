use crate::commands::available_commands;
use crate::config::{
    SchedulingStrategy, ANNOTATION_CWD, ANNOTATION_QUEUE_MODE, ANNOTATION_ROOT_SESSION_ID,
    ANNOTATION_TITLE,
};
use crate::event_pump::replay_session_history;
use crate::session_control::apply_config_option;
use crate::session_state::{
    is_user_facing_session, map_client_error, session_cwd, stable_acp_session_id, ConnectionState,
    SessionSlot,
};
use crate::translate::system_prompt_to_string;
use agent_client_protocol::v1::schema as v1;
use agent_client_protocol::{Client, Error};
use ragents_client::RagentsClient;
use ragents_protocol::{
    ContextPos, CreateMetadata, CreateSessionRequest, DesiredSessionPhase, MetadataPatch,
    ModelRequestSpec, NodeId, NodePhase, PatchSessionRequest, PermissionPolicyLayer,
    SchedulingMode, Session, SessionId, SessionMutSpec, SessionMutSpecPatch, SessionPhase,
    SessionSource, SessionSourceKind, SessionSpec,
};
use std::collections::{BTreeMap, HashMap, HashSet};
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

fn reject_unsupported_mcp(mcp_servers: &[v1::McpServer]) -> Result<(), Error> {
    if !mcp_servers.is_empty() {
        return Err(Error::invalid_params().data(
            "client-supplied mcpServers are not enabled by ragents sandbox; configure extensions on Cluster/Node instead",
        ));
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
    reject_unsupported_mcp(&req.mcp_servers)?;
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
            extensions: vec![],
            permissions: PermissionPolicyLayer::default(),
            extra_tmp_dirs: req.additional_directories.clone(),
            tolerations: state.config.tolerations.clone(),
            bound_node_id: None,
        },
        initial_message: None,
    };

    let created = client
        .create_session(create_req)
        .await
        .map_err(map_client_error)?;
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
    reject_unsupported_mcp(mcp_servers)?;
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

    let mut ms_patch = SessionMutSpecPatch::default();
    let mut needs_patch = false;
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

pub async fn handle_list_sessions(
    state: &ConnectionState,
    req: v1::ListSessionsRequest,
) -> Result<v1::ListSessionsResponse, Error> {
    if let Some(ref cwd) = req.cwd {
        if !cwd.is_absolute() {
            return Err(Error::invalid_params().data("list cwd filter must be an absolute path"));
        }
    }
    let archive_filter = match req.archived {
        None | Some(v1::SessionArchiveFilter::Exclude) => v1::SessionArchiveFilter::Exclude,
        Some(v1::SessionArchiveFilter::Include) => v1::SessionArchiveFilter::Include,
        Some(v1::SessionArchiveFilter::Only) => v1::SessionArchiveFilter::Only,
        Some(v1::SessionArchiveFilter::Other(other)) => {
            return Err(
                Error::invalid_params().data(format!("unsupported archived filter '{other}'"))
            );
        }
        Some(_) => return Err(Error::invalid_params().data("unsupported archived filter")),
    };

    let client = state.auth.require_client()?;
    let all_sessions = client.list_sessions().await.map_err(map_client_error)?;
    let by_id: HashMap<&str, &Session> = all_sessions
        .iter()
        .map(|s| (s.metadata.id.as_str(), s))
        .collect();
    let mut sessions: Vec<&Session> = all_sessions
        .iter()
        .filter(|s| is_user_facing_session(s))
        .filter(|s| match archive_filter {
            v1::SessionArchiveFilter::Exclude => s.status.phase != SessionPhase::Archived,
            v1::SessionArchiveFilter::Only => s.status.phase == SessionPhase::Archived,
            v1::SessionArchiveFilter::Include | _ => true,
        })
        .filter(|s| req.cwd.as_ref().is_none_or(|cwd| &session_cwd(s) == cwd))
        .collect();
    sessions.sort_by_key(|s| std::cmp::Reverse(s.metadata.updated_at));

    let offset: usize = match req.cursor.as_deref() {
        None => 0,
        Some(c) => c
            .parse::<usize>()
            .map_err(|_| Error::invalid_params().data("invalid pagination cursor"))?,
    };
    const PAGE_SIZE: usize = 50;
    let total = sessions.len();
    let infos: Vec<v1::SessionInfo> = sessions
        .into_iter()
        .skip(offset)
        .take(PAGE_SIZE)
        .map(|s| {
            let cwd = session_cwd(s);
            let stable_id = stable_acp_session_id(s, &by_id);
            let mut info = v1::SessionInfo::new(stable_id, cwd)
                .additional_directories(s.mut_spec.extra_tmp_dirs.clone())
                .updated_at(s.metadata.updated_at.to_rfc3339())
                .archived(s.status.phase == SessionPhase::Archived);
            if let Some(title) = s.metadata.annotations.get(ANNOTATION_TITLE) {
                info = info.title(title.clone());
            }
            info
        })
        .collect();

    let mut resp = v1::ListSessionsResponse::new(infos);
    if offset + PAGE_SIZE < total {
        resp = resp.next_cursor((offset + PAGE_SIZE).to_string());
    }
    Ok(resp)
}

pub async fn handle_fork_session(
    state: &ConnectionState,
    req: v1::ForkSessionRequest,
) -> Result<v1::ForkSessionResponse, Error> {
    validate_abs_paths(&req.cwd, &req.additional_directories)?;
    reject_unsupported_mcp(&req.mcp_servers)?;
    validate_initial_config_options(&req.config_options)?;
    let parsed_prompt = req
        .system_prompt
        .as_ref()
        .map(system_prompt_to_string)
        .transpose()?;

    let client = state.auth.require_client()?;
    let (_, source_sess) = state
        .resolve_session_handle(&client, &req.session_id)
        .await?;
    let scheduling = resolve_scheduling(state, &client, &req.cwd).await?;

    let fork_sid = SessionId::generate();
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
        fork_sid.as_str().to_string(),
    );
    if let Some(title) = source_sess.metadata.annotations.get(ANNOTATION_TITLE) {
        annotations.insert(ANNOTATION_TITLE.to_string(), format!("{title} (fork)"));
    }

    let source_item_count = source_sess.status.effective_context_item_count;
    let sources = if source_item_count > 0 {
        vec![SessionSource {
            kind: SessionSourceKind::ForkedFrom,
            session_id: SessionId::new(&source_sess.metadata.id),
            from_context_pos: ContextPos::new(0),
            through_context_pos: ContextPos::new(source_item_count - 1),
        }]
    } else {
        vec![]
    };
    let create_req = CreateSessionRequest {
        session_id: Some(fork_sid),
        metadata: CreateMetadata {
            labels: source_sess.metadata.labels.clone(),
            annotations,
        },
        spec: SessionSpec {
            scheduling,
            sources,
            producer: None,
        },
        mut_spec: SessionMutSpec {
            desired_phase: DesiredSessionPhase::Open,
            system_prompt: parsed_prompt.or(source_sess.mut_spec.system_prompt.clone()),
            model: source_sess.mut_spec.model.clone(),
            extensions: source_sess.mut_spec.extensions.clone(),
            permissions: source_sess.mut_spec.permissions.clone(),
            extra_tmp_dirs: req.additional_directories.clone(),
            tolerations: source_sess.mut_spec.tolerations.clone(),
            bound_node_id: source_sess.mut_spec.bound_node_id.clone(),
        },
        initial_message: None,
    };

    let created = client
        .create_session(create_req)
        .await
        .map_err(map_client_error)?;
    let mut session = created.session;
    let new_acp_id = session.metadata.id.as_str().to_string();
    let slot_arc = state.register_slot(SessionSlot {
        acp_session_id: new_acp_id.clone(),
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
    Ok(v1::ForkSessionResponse::new(new_acp_id)
        .modes(state.build_mode_state())
        .config_options(state.build_config_options(&models, Some(&session), queue_mode)))
}
