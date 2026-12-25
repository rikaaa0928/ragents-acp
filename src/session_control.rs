use crate::config::{
    ANNOTATION_BASE_PERMISSIONS, ANNOTATION_MODE, ANNOTATION_QUEUE_MODE, ANNOTATION_TITLE,
    CFG_DENY_ON_ASK, CFG_MODEL, CFG_QUEUE_MODE, CFG_REASONING_EFFORT, MODE_CODE, MODE_PLAN,
    MODE_UNATTENDED,
};
use crate::session_state::{map_client_error, session_cwd, ConnectionState, SessionSlot};
use crate::sessions::validate_abs_paths;
use agent_client_protocol::v1::schema as v1;
use agent_client_protocol::{Client, Error};
use openresponses_rust::{ReasoningConfig, ReasoningEffort};
use ragents_client::RagentsClient;
use ragents_protocol::{
    ActivationMutSpecPatch, DefaultPermissionDecision, DesiredActivationPhase, DesiredSessionPhase,
    MetadataPatch, ModelRequestSpec, PatchActivationRequest, PatchSessionRequest, QueueKind,
    RuleSet, Session, SessionId, SessionMutSpecPatch,
};
use std::collections::BTreeMap;
use std::sync::Arc;

pub async fn handle_session_options(
    state: &ConnectionState,
    req: v1::SessionOptionsRequest,
) -> Result<v1::SessionOptionsResponse, Error> {
    validate_abs_paths(&req.cwd, &req.additional_directories)?;
    let client = state.auth.require_client()?;
    let models = client.list_models().await.map_err(map_client_error)?;

    if let Some(ref acp_sid) = req.session_id {
        let sid = SessionId::new(acp_sid.0.as_ref());
        let session = state.resolve_tail_session(&client, &sid).await?;
        let stored_cwd = session_cwd(&session);
        if session.spec.scheduling.is_pinned() && stored_cwd != req.cwd {
            return Err(Error::invalid_params().data("cwd does not match pinned session"));
        }
        let mode = session
            .metadata
            .annotations
            .get(ANNOTATION_MODE)
            .cloned()
            .unwrap_or_else(|| MODE_CODE.to_string());
        let queue_mode = session
            .metadata
            .annotations
            .get(ANNOTATION_QUEUE_MODE)
            .and_then(|s| match s.as_str() {
                "realtime" => Some(QueueKind::Realtime),
                "pending" => Some(QueueKind::Pending),
                _ => None,
            })
            .unwrap_or(state.config.default_queue_mode);
        Ok(v1::SessionOptionsResponse::new()
            .modes(state.build_mode_state(&mode))
            .config_options(state.build_config_options(&models, Some(&session), queue_mode)))
    } else {
        Ok(v1::SessionOptionsResponse::new()
            .modes(state.build_mode_state(MODE_CODE))
            .config_options(state.build_config_options(
                &models,
                None,
                state.config.default_queue_mode,
            )))
    }
}

pub async fn handle_archive_session(
    state: &ConnectionState,
    session_id: &v1::SessionId,
    archive: bool,
) -> Result<(), Error> {
    let client = state.auth.require_client()?;
    let (slot_arc, session) = state.resolve_session_handle(&client, session_id).await?;
    if archive {
        let active = slot_arc.lock().await.active_turn.take();
        if let Some(turn) = active {
            turn.cancel_token.cancel();
            let _ = client
                .patch_activation(
                    &turn.activation_id,
                    PatchActivationRequest {
                        metadata: None,
                        mut_spec: Some(ActivationMutSpecPatch {
                            desired_phase: Some(DesiredActivationPhase::Cancelled),
                            interaction_responses: BTreeMap::new(),
                        }),
                    },
                )
                .await;
        }
    }
    let desired_phase = if archive {
        DesiredSessionPhase::Archived
    } else {
        DesiredSessionPhase::Open
    };
    client
        .patch_session(
            &SessionId::new(&session.metadata.id),
            PatchSessionRequest {
                metadata: None,
                mut_spec: Some(SessionMutSpecPatch {
                    desired_phase: Some(desired_phase),
                    ..Default::default()
                }),
            },
        )
        .await
        .map_err(map_client_error)?;
    Ok(())
}

pub async fn handle_close_session(
    state: &ConnectionState,
    req: v1::CloseSessionRequest,
) -> Result<v1::CloseSessionResponse, Error> {
    let client = state.auth.require_client()?;
    let (_, session) = state
        .resolve_session_handle(&client, &req.session_id)
        .await?;
    if let Some(slot_arc) = state.remove_slot(req.session_id.0.as_ref()) {
        if let Some(turn) = slot_arc.lock().await.active_turn.take() {
            turn.cancel_token.cancel();
            let _ = client.cancel_activation(&turn.activation_id).await;
        }
    }
    client
        .patch_session(
            &SessionId::new(&session.metadata.id),
            PatchSessionRequest {
                metadata: None,
                mut_spec: Some(SessionMutSpecPatch {
                    desired_phase: Some(DesiredSessionPhase::Closed),
                    ..Default::default()
                }),
            },
        )
        .await
        .map_err(map_client_error)?;
    Ok(v1::CloseSessionResponse::new())
}

pub async fn handle_session_status(
    state: &ConnectionState,
    req: v1::SessionStatusRequest,
) -> Result<v1::SessionStatusResponse, Error> {
    if state.get_slot(req.session_id.0.as_ref()).is_some() {
        return Ok(v1::SessionStatusResponse::new(v1::SessionStatus::Open));
    }
    let client = state.auth.require_client()?;
    let sid = SessionId::new(req.session_id.0.as_ref());
    let session = state.resolve_tail_session(&client, &sid).await?;
    let st = if session.status.active_activation_id.is_some() {
        v1::SessionStatus::Open
    } else {
        v1::SessionStatus::Saved
    };
    Ok(v1::SessionStatusResponse::new(st))
}

pub async fn handle_set_session_title(
    state: &ConnectionState,
    req: v1::SetSessionTitleRequest,
    cx: &agent_client_protocol::v1::ConnectionTo<Client>,
) -> Result<v1::SetSessionTitleResponse, Error> {
    let trimmed = req.title.trim();
    if trimmed.is_empty() {
        return Err(Error::invalid_params().data("session title cannot be empty"));
    }
    let title: String = trimmed.chars().take(120).collect();
    let client = state.auth.require_client()?;
    let (_, session) = state
        .resolve_session_handle(&client, &req.session_id)
        .await?;
    let mut anns = session.metadata.annotations.clone();
    anns.insert(ANNOTATION_TITLE.to_string(), title.clone());
    let updated = client
        .patch_session(
            &SessionId::new(&session.metadata.id),
            PatchSessionRequest {
                metadata: Some(MetadataPatch {
                    labels: None,
                    annotations: Some(anns),
                }),
                mut_spec: None,
            },
        )
        .await
        .map_err(map_client_error)?;
    let _ = cx.send_notification(v1::SessionNotification::new(
        req.session_id,
        v1::SessionUpdate::SessionInfoUpdate(
            v1::SessionInfoUpdate::new()
                .title(Some(title.clone()))
                .updated_at(Some(updated.metadata.updated_at.to_rfc3339())),
        ),
    ));
    Ok(v1::SetSessionTitleResponse::new(title))
}

pub async fn handle_set_mode(
    state: &ConnectionState,
    req: v1::SetSessionModeRequest,
    cx: &agent_client_protocol::v1::ConnectionTo<Client>,
) -> Result<v1::SetSessionModeResponse, Error> {
    let mode_str = req.mode_id.0.as_ref();
    if !matches!(mode_str, MODE_CODE | MODE_PLAN | MODE_UNATTENDED) {
        return Err(Error::invalid_params().data(format!("unknown mode '{mode_str}'")));
    }
    let client = state.auth.require_client()?;
    let (slot_arc, session) = state
        .resolve_session_handle(&client, &req.session_id)
        .await?;

    let (base_perms, qm) = {
        let mut g = slot_arc.lock().await;
        if g.mode != MODE_PLAN {
            g.base_permissions = session.mut_spec.permissions.clone();
        }
        (g.base_permissions.clone(), g.queue_mode)
    };

    let mut anns = session.metadata.annotations.clone();
    let next_perms = match mode_str {
        MODE_PLAN => {
            let serialized = serde_json::to_string(&base_perms)
                .map_err(|e| Error::internal_error().data(e.to_string()))?;
            anns.insert(ANNOTATION_BASE_PERMISSIONS.to_string(), serialized);
            let mut p = base_perms;
            p.deny_on_ask = Some(false);
            p.file_write = Some(RuleSet {
                deny: None,
                allow: None,
                default: Some(DefaultPermissionDecision::Deny),
            });
            p.command_work_dir = Some(RuleSet {
                deny: None,
                allow: None,
                default: Some(DefaultPermissionDecision::Deny),
            });
            p
        }
        MODE_UNATTENDED => {
            anns.remove(ANNOTATION_BASE_PERMISSIONS);
            let mut p = base_perms;
            p.deny_on_ask = Some(true);
            p
        }
        _ => {
            anns.remove(ANNOTATION_BASE_PERMISSIONS);
            let mut p = base_perms;
            p.deny_on_ask = Some(false);
            p
        }
    };

    anns.insert(ANNOTATION_MODE.to_string(), mode_str.to_string());
    let updated = client
        .patch_session(
            &SessionId::new(&session.metadata.id),
            PatchSessionRequest {
                metadata: Some(MetadataPatch {
                    labels: None,
                    annotations: Some(anns),
                }),
                mut_spec: Some(SessionMutSpecPatch {
                    permissions: Some(next_perms),
                    ..Default::default()
                }),
            },
        )
        .await
        .map_err(map_client_error)?;

    slot_arc.lock().await.mode = mode_str.to_string();
    let _ = cx.send_notification(v1::SessionNotification::new(
        req.session_id.clone(),
        v1::SessionUpdate::CurrentModeUpdate(v1::CurrentModeUpdate::new(req.mode_id)),
    ));
    let models = client.list_models().await.map_err(map_client_error)?;
    let _ = cx.send_notification(v1::SessionNotification::new(
        req.session_id,
        v1::SessionUpdate::ConfigOptionUpdate(v1::ConfigOptionUpdate::new(
            state.build_config_options(&models, Some(&updated), qm),
        )),
    ));
    Ok(v1::SetSessionModeResponse::new())
}

pub async fn handle_set_config_option(
    state: &ConnectionState,
    req: v1::SetSessionConfigOptionRequest,
    cx: &agent_client_protocol::v1::ConnectionTo<Client>,
) -> Result<v1::SetSessionConfigOptionResponse, Error> {
    let client = state.auth.require_client()?;
    let (slot_arc, mut session) = state
        .resolve_session_handle(&client, &req.session_id)
        .await?;
    apply_config_option(
        state,
        &client,
        &slot_arc,
        &mut session,
        &req.config_id,
        &req.value,
    )
    .await?;
    let qm = slot_arc.lock().await.queue_mode;
    let models = client.list_models().await.map_err(map_client_error)?;
    let opts = state.build_config_options(&models, Some(&session), qm);
    let _ = cx.send_notification(v1::SessionNotification::new(
        req.session_id,
        v1::SessionUpdate::ConfigOptionUpdate(v1::ConfigOptionUpdate::new(opts.clone())),
    ));
    Ok(v1::SetSessionConfigOptionResponse::new(opts))
}

pub async fn apply_config_option(
    state: &ConnectionState,
    client: &RagentsClient,
    slot_arc: &Arc<tokio::sync::Mutex<SessionSlot>>,
    session: &mut Session,
    config_id: &v1::SessionConfigId,
    value: &v1::SessionConfigOptionValue,
) -> Result<(), Error> {
    match config_id.0.as_ref() {
        CFG_MODEL => {
            let v1::SessionConfigOptionValue::ValueId { value: val_id } = value else {
                return Err(Error::invalid_params().data("model expects string valueId"));
            };
            let mut next_model = session
                .mut_spec
                .model
                .clone()
                .unwrap_or_else(|| ModelRequestSpec::new(val_id.0.as_ref()));
            next_model.name = val_id.0.as_ref().to_string();
            *session = client
                .patch_session(
                    &SessionId::new(&session.metadata.id),
                    PatchSessionRequest {
                        metadata: None,
                        mut_spec: Some(SessionMutSpecPatch {
                            model: Some(Some(next_model)),
                            ..Default::default()
                        }),
                    },
                )
                .await
                .map_err(map_client_error)?;
        }
        CFG_REASONING_EFFORT => {
            let v1::SessionConfigOptionValue::ValueId { value: val_id } = value else {
                return Err(Error::invalid_params().data("reasoning_effort expects string valueId"));
            };
            let effort = match val_id.0.as_ref() {
                "default" => None,
                "none" => Some(ReasoningEffort::None),
                "low" => Some(ReasoningEffort::Low),
                "medium" => Some(ReasoningEffort::Medium),
                "high" => Some(ReasoningEffort::High),
                "xhigh" => Some(ReasoningEffort::Xhigh),
                other => {
                    return Err(
                        Error::invalid_params().data(format!("invalid reasoning_effort '{other}'"))
                    );
                }
            };
            let models = client.list_models().await.map_err(map_client_error)?;
            let fallback_model = state
                .config
                .default_model
                .clone()
                .or(models.default_model)
                .or_else(|| models.models.first().map(|m| m.id.clone()))
                .ok_or_else(|| Error::invalid_request().data("no model available in cluster"))?;
            let mut next_model = session
                .mut_spec
                .model
                .clone()
                .unwrap_or_else(|| ModelRequestSpec::new(fallback_model));
            next_model.reasoning = effort.map(|e| ReasoningConfig {
                effort: Some(e),
                summary: None,
            });
            *session = client
                .patch_session(
                    &SessionId::new(&session.metadata.id),
                    PatchSessionRequest {
                        metadata: None,
                        mut_spec: Some(SessionMutSpecPatch {
                            model: Some(Some(next_model)),
                            ..Default::default()
                        }),
                    },
                )
                .await
                .map_err(map_client_error)?;
        }
        CFG_QUEUE_MODE => {
            let v1::SessionConfigOptionValue::ValueId { value: val_id } = value else {
                return Err(Error::invalid_params().data("queue_mode expects string valueId"));
            };
            let qm = match val_id.0.as_ref() {
                "pending" => QueueKind::Pending,
                "realtime" => QueueKind::Realtime,
                other => {
                    return Err(
                        Error::invalid_params().data(format!("invalid queue_mode '{other}'"))
                    );
                }
            };
            let mut anns = session.metadata.annotations.clone();
            anns.insert(ANNOTATION_QUEUE_MODE.to_string(), qm.as_str().to_string());
            *session = client
                .patch_session(
                    &SessionId::new(&session.metadata.id),
                    PatchSessionRequest {
                        metadata: Some(MetadataPatch {
                            labels: None,
                            annotations: Some(anns),
                        }),
                        mut_spec: None,
                    },
                )
                .await
                .map_err(map_client_error)?;
            slot_arc.lock().await.queue_mode = qm;
        }
        CFG_DENY_ON_ASK => {
            let v1::SessionConfigOptionValue::Boolean { value: b } = value else {
                return Err(Error::invalid_params().data("deny_on_ask expects boolean value"));
            };
            let mut perms = session.mut_spec.permissions.clone();
            perms.deny_on_ask = Some(*b);
            let mut meta_patch = None;
            {
                let mut g = slot_arc.lock().await;
                g.base_permissions.deny_on_ask = Some(*b);
                if g.mode == MODE_PLAN {
                    if let Ok(serialized) = serde_json::to_string(&g.base_permissions) {
                        let mut anns = session.metadata.annotations.clone();
                        anns.insert(ANNOTATION_BASE_PERMISSIONS.to_string(), serialized);
                        meta_patch = Some(MetadataPatch {
                            labels: None,
                            annotations: Some(anns),
                        });
                    }
                } else {
                    g.base_permissions = perms.clone();
                }
            }
            *session = client
                .patch_session(
                    &SessionId::new(&session.metadata.id),
                    PatchSessionRequest {
                        metadata: meta_patch,
                        mut_spec: Some(SessionMutSpecPatch {
                            permissions: Some(perms),
                            ..Default::default()
                        }),
                    },
                )
                .await
                .map_err(map_client_error)?;
        }
        _ => {}
    }
    Ok(())
}
