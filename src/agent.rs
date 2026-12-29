use crate::commands::{handle_ext_method, try_handle_slash_command, SlashCommandResult};
use crate::config::BridgeConfig;
use crate::event_pump::{pump_activation_events, PumpTarget};
use crate::session_control::{
    handle_archive_session, handle_close_session, handle_session_options, handle_session_status,
    handle_set_config_option, handle_set_mode, handle_set_session_title,
};
use crate::session_state::{map_client_error, next_turn_seq, ActiveTurnState, ConnectionState};
use crate::sessions::{
    emit_available_commands, handle_fork_session, handle_list_sessions, handle_load_session,
    handle_new_session, handle_resume_session,
};
use crate::translate::{extract_prompt_text, prompt_blocks_to_message_contents};
use agent_client_protocol::v1::schema as v1;
use agent_client_protocol::{
    on_receive_notification, on_receive_request, Agent, Client, ConnectTo, Error,
};
use ragents_protocol::{EnqueueSessionMessageRequest, QueueKind, QueueToolPolicy, SessionId};
use std::collections::BTreeMap;
use tokio_util::sync::CancellationToken;

pub fn build_v1_agent(config: BridgeConfig) -> impl ConnectTo<Client> {
    let state = ConnectionState::new(config.clone());
    let req_state = state.clone();
    let notif_state = state;

    Agent
        .v1()
        .name(config.agent_name)
        .on_receive_request(
            async move |req: v1::ClientRequest,
                        responder: agent_client_protocol::v1::Responder<serde_json::Value>,
                        cx: agent_client_protocol::v1::ConnectionTo<Client>| {
                let st = req_state.clone();
                let cx_bg = cx.clone();
                cx.spawn(async move {
                    let result = dispatch_request(st, req, &cx_bg).await;
                    let json_result = result.and_then(|resp| {
                        serde_json::to_value(resp)
                            .map_err(|e| Error::internal_error().data(e.to_string()))
                    });
                    let _ = responder.respond_with_result(json_result);
                    Ok(())
                })
            },
            on_receive_request!(),
        )
        .on_receive_notification(
            async move |notif: v1::ClientNotification,
                        cx: agent_client_protocol::v1::ConnectionTo<Client>| {
                if let v1::ClientNotification::CancelNotification(cancel) = notif {
                    let st = notif_state.clone();
                    cx.spawn(async move {
                        handle_cancel(st, cancel).await;
                        Ok(())
                    })?;
                }
                Ok(())
            },
            on_receive_notification!(),
        )
}

async fn dispatch_request(
    state: ConnectionState,
    req: v1::ClientRequest,
    cx: &agent_client_protocol::v1::ConnectionTo<Client>,
) -> Result<v1::AgentResponse, Error> {
    match req {
        v1::ClientRequest::InitializeRequest(init) => Ok(v1::AgentResponse::InitializeResponse(
            handle_initialize(&state, init),
        )),
        v1::ClientRequest::AuthenticateRequest(auth) => Ok(
            v1::AgentResponse::AuthenticateResponse(state.auth.authenticate(auth).await?),
        ),
        v1::ClientRequest::AuthStatusRequest(_) => {
            Ok(v1::AgentResponse::AuthStatusResponse(state.auth.status()))
        }
        v1::ClientRequest::LogoutRequest(_) => {
            Ok(v1::AgentResponse::LogoutResponse(state.auth.logout()))
        }
        v1::ClientRequest::NewSessionRequest(new_req) => {
            let resp = handle_new_session(&state, new_req).await?;
            let sid = resp.session_id.clone();
            let cx_clone = cx.clone();
            let _ = cx.spawn(async move {
                tokio::task::yield_now().await;
                emit_available_commands(&cx_clone, &sid).await;
                Ok(())
            });
            Ok(v1::AgentResponse::NewSessionResponse(resp))
        }
        v1::ClientRequest::LoadSessionRequest(load_req) => {
            let sid = load_req.session_id.clone();
            let resp = handle_load_session(&state, load_req, cx).await?;
            let cx_clone = cx.clone();
            let _ = cx.spawn(async move {
                tokio::task::yield_now().await;
                emit_available_commands(&cx_clone, &sid).await;
                Ok(())
            });
            Ok(v1::AgentResponse::LoadSessionResponse(resp))
        }
        v1::ClientRequest::ResumeSessionRequest(res_req) => {
            let sid = res_req.session_id.clone();
            let resp = handle_resume_session(&state, res_req).await?;
            let cx_clone = cx.clone();
            let _ = cx.spawn(async move {
                tokio::task::yield_now().await;
                emit_available_commands(&cx_clone, &sid).await;
                Ok(())
            });
            Ok(v1::AgentResponse::ResumeSessionResponse(resp))
        }
        v1::ClientRequest::ListSessionsRequest(list_req) => Ok(
            v1::AgentResponse::ListSessionsResponse(handle_list_sessions(&state, list_req).await?),
        ),
        v1::ClientRequest::SessionOptionsRequest(opt_req) => {
            Ok(v1::AgentResponse::SessionOptionsResponse(
                handle_session_options(&state, opt_req).await?,
            ))
        }
        v1::ClientRequest::ForkSessionRequest(fork_req) => {
            let resp = handle_fork_session(&state, fork_req).await?;
            let sid = resp.session_id.clone();
            let cx_clone = cx.clone();
            let _ = cx.spawn(async move {
                tokio::task::yield_now().await;
                emit_available_commands(&cx_clone, &sid).await;
                Ok(())
            });
            Ok(v1::AgentResponse::ForkSessionResponse(resp))
        }
        v1::ClientRequest::ArchiveSessionRequest(arch_req) => {
            handle_archive_session(&state, &arch_req.session_id, true).await?;
            Ok(v1::AgentResponse::ArchiveSessionResponse(
                v1::ArchiveSessionResponse::new(),
            ))
        }
        v1::ClientRequest::UnarchiveSessionRequest(unarch_req) => {
            handle_archive_session(&state, &unarch_req.session_id, false).await?;
            Ok(v1::AgentResponse::UnarchiveSessionResponse(
                v1::UnarchiveSessionResponse::new(),
            ))
        }
        v1::ClientRequest::CloseSessionRequest(close_req) => Ok(
            v1::AgentResponse::CloseSessionResponse(handle_close_session(&state, close_req).await?),
        ),
        v1::ClientRequest::SessionStatusRequest(status_req) => {
            Ok(v1::AgentResponse::SessionStatusResponse(
                handle_session_status(&state, status_req).await?,
            ))
        }
        v1::ClientRequest::SetSessionTitleRequest(title_req) => {
            Ok(v1::AgentResponse::SetSessionTitleResponse(
                handle_set_session_title(&state, title_req, cx).await?,
            ))
        }
        v1::ClientRequest::SetSessionModeRequest(mode_req) => Ok(
            v1::AgentResponse::SetSessionModeResponse(handle_set_mode(&state, mode_req, cx).await?),
        ),
        v1::ClientRequest::SetSessionConfigOptionRequest(cfg_req) => {
            Ok(v1::AgentResponse::SetSessionConfigOptionResponse(
                handle_set_config_option(&state, cfg_req, cx).await?,
            ))
        }
        v1::ClientRequest::PromptRequest(prompt_req) => Ok(v1::AgentResponse::PromptResponse(
            handle_prompt(&state, prompt_req, cx).await?,
        )),
        v1::ClientRequest::ExtMethodRequest(ext_req) => Ok(v1::AgentResponse::ExtMethodResponse(
            handle_ext_method(&state, ext_req).await?,
        )),
        _ => Err(Error::method_not_found()),
    }
}

fn handle_initialize(
    state: &ConnectionState,
    init: v1::InitializeRequest,
) -> v1::InitializeResponse {
    state.set_client_init(Some(init.client_capabilities), init.client_info);

    let session_caps = v1::SessionCapabilities::new()
        .list(v1::SessionListCapabilities::new())
        .additional_directories(v1::SessionAdditionalDirectoriesCapabilities::new())
        .system_prompt(v1::SessionSystemPromptCapabilities::new())
        .fork(v1::SessionForkCapabilities::new())
        .archive(v1::SessionArchiveCapabilities::new())
        .status(v1::SessionStatusCapabilities::new())
        .options(v1::SessionOptionsCapabilities::new())
        .title(v1::SessionTitleCapabilities::new())
        .resume(v1::SessionResumeCapabilities::new())
        .close(v1::SessionCloseCapabilities::new());

    let auth_caps = v1::AgentAuthCapabilities::new()
        .status(v1::AuthStatusCapabilities::new())
        .logout(v1::LogoutCapabilities::new());

    let agent_caps = v1::AgentCapabilities::new()
        .load_session(true)
        .prompt_capabilities(
            v1::PromptCapabilities::new()
                .image(true)
                .embedded_context(true),
        )
        .mcp_capabilities(v1::McpCapabilities::new().http(true))
        .session_capabilities(session_caps)
        .auth(auth_caps);

    let agent_info = v1::Implementation::new(
        state.config.agent_name.clone(),
        state.config.agent_version.clone(),
    )
    .title(state.config.agent_title.clone());

    v1::InitializeResponse::new(init.protocol_version)
        .agent_capabilities(agent_caps)
        .auth_methods(state.auth.auth_methods())
        .agent_info(agent_info)
}

async fn handle_prompt(
    state: &ConnectionState,
    req: v1::PromptRequest,
    cx: &agent_client_protocol::v1::ConnectionTo<Client>,
) -> Result<v1::PromptResponse, Error> {
    let client = state.auth.require_client()?;
    let (slot_arc, session) = state
        .resolve_session_handle(&client, &req.session_id)
        .await?;

    if let Some(trimmed) = extract_prompt_text(&req.prompt) {
        if let Some(res) =
            try_handle_slash_command(state, &client, &slot_arc, &req.session_id, cx, &trimmed).await
        {
            match res? {
                SlashCommandResult::Done => {
                    return Ok(v1::PromptResponse::new(v1::StopReason::EndTurn));
                }
                SlashCommandResult::FollowActivation {
                    activation_id,
                    ragents_session_id,
                    after_rv,
                } => {
                    let cancel_token = CancellationToken::new();
                    let turn_seq = next_turn_seq();
                    slot_arc.lock().await.active_turn = Some(ActiveTurnState {
                        turn_seq,
                        activation_id: activation_id.clone(),
                        cancel_token: cancel_token.clone(),
                    });
                    let stop = pump_activation_events(
                        state,
                        &client,
                        &slot_arc,
                        cx,
                        PumpTarget {
                            acp_session_id: req.session_id.clone(),
                            ragents_session_id,
                            activation_id: activation_id.clone(),
                            after_rv,
                            cancel_token,
                        },
                    )
                    .await;
                    let mut g = slot_arc.lock().await;
                    if g.active_turn
                        .as_ref()
                        .is_some_and(|t| t.turn_seq == turn_seq)
                    {
                        g.active_turn = None;
                    }
                    return stop.map(v1::PromptResponse::new);
                }
            }
        }
    }

    let contents = prompt_blocks_to_message_contents(&req.prompt)?;
    let (ragents_sid, queue_mode, after_rv) = {
        let g = slot_arc.lock().await;
        (
            SessionId::new(&session.metadata.id),
            g.queue_mode,
            session.metadata.resource_version.value(),
        )
    };

    let enq = client
        .enqueue_session_message(
            &ragents_sid,
            queue_mode,
            EnqueueSessionMessageRequest {
                content: contents,
                tool_policy: QueueToolPolicy::default(),
                metadata: BTreeMap::new(),
                model_override: None,
            },
        )
        .await
        .map_err(map_client_error)?;

    let Some(activation_id) = enq.spawned_activation_id else {
        // Realtime queue injected mid-turn while another PromptRequest is actively streaming.
        if queue_mode == QueueKind::Realtime && state.supports_notices() {
            let _ = cx.send_notification(v1::SessionNotification::new(
                req.session_id,
                v1::SessionUpdate::Notice(v1::Notice::new(
                    v1::NoticeSeverity::Info,
                    format!("Injected realtime steering message #{}", enq.message.id),
                )),
            ));
        }
        return Ok(v1::PromptResponse::new(v1::StopReason::EndTurn));
    };

    let cancel_token = CancellationToken::new();
    let turn_seq = next_turn_seq();
    slot_arc.lock().await.active_turn = Some(ActiveTurnState {
        turn_seq,
        activation_id: activation_id.clone(),
        cancel_token: cancel_token.clone(),
    });

    let stop = pump_activation_events(
        state,
        &client,
        &slot_arc,
        cx,
        PumpTarget {
            acp_session_id: req.session_id.clone(),
            ragents_session_id: ragents_sid,
            activation_id: activation_id.clone(),
            after_rv,
            cancel_token,
        },
    )
    .await;

    let mut g = slot_arc.lock().await;
    if g.active_turn
        .as_ref()
        .is_some_and(|t| t.turn_seq == turn_seq)
    {
        g.active_turn = None;
    }

    stop.map(v1::PromptResponse::new)
}

async fn handle_cancel(state: ConnectionState, cancel: v1::CancelNotification) {
    let Ok(client) = state.auth.require_client() else {
        return;
    };
    if let Some(slot_arc) = state.get_slot(cancel.session_id.0.as_ref()) {
        let turn_opt = slot_arc.lock().await.active_turn.clone();
        if let Some(turn) = turn_opt {
            turn.cancel_token.cancel();
            if let Err(err) = client.cancel_activation(&turn.activation_id).await {
                tracing::warn!(%err, "cancel_activation failed");
            }
            return;
        }
        let sid = slot_arc.lock().await.ragents_session_id.clone();
        if let Ok(Some(sess)) = client.get_session(&sid).await {
            if let Some(act_id) = sess.status.active_activation_id {
                let _ = client.cancel_activation(&act_id).await;
            }
        }
    }
}
