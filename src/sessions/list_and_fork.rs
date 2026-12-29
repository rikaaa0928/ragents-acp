use super::{resolve_scheduling, validate_abs_paths, validate_initial_config_options};
use crate::config::{
    ANNOTATION_CWD, ANNOTATION_QUEUE_MODE, ANNOTATION_ROOT_SESSION_ID, ANNOTATION_TITLE,
};
use crate::mcp_session::{
    apply_mcp_extension_override, apply_mcp_http_permissions, resolve_session_mcp,
};
use crate::session_control::apply_config_option;
use crate::session_state::{
    is_user_facing_session, map_client_error, session_cwd, stable_acp_session_id, ConnectionState,
    SessionSlot,
};
use crate::translate::system_prompt_to_string;
use agent_client_protocol::v1::schema as v1;
use agent_client_protocol::Error;
use ragents_protocol::{
    ContextPos, CreateMetadata, CreateSessionRequest, DesiredSessionPhase, Session, SessionId,
    SessionMutSpec, SessionPhase, SessionSource, SessionSourceKind, SessionSpec,
};
use std::collections::{BTreeMap, HashMap};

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
    let resolved_mcp = resolve_session_mcp(
        state,
        &client,
        fork_sid.as_str(),
        &req.cwd,
        &scheduling,
        &req.mcp_servers,
    )
    .await?;
    let (extensions, _) = apply_mcp_extension_override(
        source_sess.mut_spec.extensions.clone(),
        &resolved_mcp.extension_id,
        &resolved_mcp.servers,
    );
    let mut permissions = source_sess.mut_spec.permissions.clone();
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
    let fork_sid_str = fork_sid.as_str().to_string();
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
            extensions,
            permissions,
            extra_tmp_dirs: req.additional_directories.clone(),
            tolerations: source_sess.mut_spec.tolerations.clone(),
            bound_node_id: source_sess.mut_spec.bound_node_id.clone(),
        },
        initial_message: None,
    };

    let created = match client.create_session(create_req).await {
        Ok(resp) => resp,
        Err(err) => {
            state.mcp_bridge.release_session(&fork_sid_str).await;
            return Err(map_client_error(err));
        }
    };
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
