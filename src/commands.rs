use crate::session_state::{map_client_error, ConnectionState, SessionSlot};
use agent_client_protocol::v1::schema as v1;
use agent_client_protocol::{Client, Error};
use ragents_client::RagentsClient;
use ragents_protocol::{
    ActivationId, EnqueueSessionMessageRequest, ModelRequestSpec, PatchSessionRequest, QueueKind,
    SessionHistoryQueryRequest, SessionId, SessionMutSpecPatch,
};
use serde::Deserialize;
use serde_json::value::to_raw_value;
use std::sync::Arc;

pub enum SlashCommandResult {
    Done,
    FollowActivation {
        activation_id: ActivationId,
        ragents_session_id: SessionId,
        after_rv: u64,
    },
}

pub fn available_commands() -> Vec<v1::AvailableCommand> {
    vec![
        v1::AvailableCommand::new("help", "Show ragents ACP slash commands and shortcuts"),
        v1::AvailableCommand::new(
            "resume",
            "Resume an interrupted or failed activation on this session",
        ),
        v1::AvailableCommand::new(
            "steer",
            "Inject a realtime mid-turn steering message (or run immediately if idle)",
        )
        .input(v1::AvailableCommandInput::Unstructured(
            v1::UnstructuredCommandInput::new("message to inject into the active turn"),
        )),
        v1::AvailableCommand::new("queues", "Show pending and realtime queue items"),
        v1::AvailableCommand::new("processes", "List background processes in this session"),
        v1::AvailableCommand::new("stop-process", "Stop a session background process by ID").input(
            v1::AvailableCommandInput::Unstructured(v1::UnstructuredCommandInput::new(
                "process_id",
            )),
        ),
        v1::AvailableCommand::new("nodes", "List cluster nodes, phases, and available models"),
        v1::AvailableCommand::new("cluster", "Show sanitized Cluster configuration and status"),
        v1::AvailableCommand::new("model", "Switch the session's model for future turns").input(
            v1::AvailableCommandInput::Unstructured(v1::UnstructuredCommandInput::new("model_id")),
        ),
    ]
}

async fn emit_text(
    cx: &agent_client_protocol::v1::ConnectionTo<Client>,
    acp_session_id: &v1::SessionId,
    text: impl Into<String>,
) -> Result<(), Error> {
    cx.send_notification(v1::SessionNotification::new(
        acp_session_id.clone(),
        v1::SessionUpdate::AgentMessageChunk(v1::ContentChunk::new(v1::ContentBlock::Text(
            v1::TextContent::new(text),
        ))),
    ))
}

pub async fn try_handle_slash_command(
    state: &ConnectionState,
    client: &RagentsClient,
    slot_arc: &Arc<tokio::sync::Mutex<SessionSlot>>,
    acp_session_id: &v1::SessionId,
    cx: &agent_client_protocol::v1::ConnectionTo<Client>,
    trimmed: &str,
) -> Option<Result<SlashCommandResult, Error>> {
    if !trimmed.starts_with('/') {
        return None;
    }
    let mut parts = trimmed[1..].splitn(2, char::is_whitespace);
    let cmd = parts.next().unwrap_or("").trim();
    let arg = parts.next().unwrap_or("").trim();

    let res = match cmd {
        "help" => {
            let text = [
                "**ragents ACP Slash Commands**",
                "- `/resume` — resume an interrupted/failed activation",
                "- `/steer <text>` — inject a realtime mid-turn instruction",
                "- `/queues` — show pending/realtime queues",
                "- `/processes` — list session background processes",
                "- `/stop-process <process_id>` — stop a background process",
                "- `/nodes` — list cluster nodes & active models",
                "- `/cluster` — show effective cluster configuration",
                "- `/model <model_id>` — switch model for subsequent turns",
            ]
            .join("\n");
            emit_text(cx, acp_session_id, text)
                .await
                .map(|_| SlashCommandResult::Done)
        }
        "resume" => handle_resume_cmd(client, slot_arc, acp_session_id, cx).await,
        "steer" => handle_steer_cmd(client, slot_arc, acp_session_id, cx, arg).await,
        "queues" => handle_queues_cmd(client, slot_arc, acp_session_id, cx).await,
        "processes" => handle_processes_cmd(client, slot_arc, acp_session_id, cx).await,
        "stop-process" => handle_stop_process_cmd(client, slot_arc, acp_session_id, cx, arg).await,
        "nodes" => handle_nodes_cmd(client, acp_session_id, cx).await,
        "cluster" => handle_cluster_cmd(client, acp_session_id, cx).await,
        "model" => handle_model_cmd(state, client, slot_arc, acp_session_id, cx, arg).await,
        _ => return None,
    };
    Some(res)
}

async fn handle_resume_cmd(
    client: &RagentsClient,
    slot_arc: &Arc<tokio::sync::Mutex<SessionSlot>>,
    acp_session_id: &v1::SessionId,
    cx: &agent_client_protocol::v1::ConnectionTo<Client>,
) -> Result<SlashCommandResult, Error> {
    let sid = slot_arc.lock().await.ragents_session_id.clone();
    let before = client
        .get_session(&sid)
        .await
        .map_err(map_client_error)?
        .ok_or_else(|| Error::from(v1::Error::resource_not_found(Some(sid.to_string()))))?;
    let after_rv = before.metadata.resource_version.value();
    let resp = client
        .resume_session(&sid)
        .await
        .map_err(map_client_error)?;
    let act_id = ActivationId::new(&resp.activation.metadata.id);
    emit_text(
        cx,
        acp_session_id,
        format!("Resuming activation `{act_id}`...\n"),
    )
    .await?;
    Ok(SlashCommandResult::FollowActivation {
        activation_id: act_id,
        ragents_session_id: sid,
        after_rv,
    })
}

async fn handle_steer_cmd(
    client: &RagentsClient,
    slot_arc: &Arc<tokio::sync::Mutex<SessionSlot>>,
    acp_session_id: &v1::SessionId,
    cx: &agent_client_protocol::v1::ConnectionTo<Client>,
    arg: &str,
) -> Result<SlashCommandResult, Error> {
    if arg.is_empty() {
        return Err(Error::invalid_params().data("usage: /steer <message>"));
    }
    let sid = slot_arc.lock().await.ragents_session_id.clone();
    let before = client
        .get_session(&sid)
        .await
        .map_err(map_client_error)?
        .ok_or_else(|| Error::from(v1::Error::resource_not_found(Some(sid.to_string()))))?;
    let after_rv = before.metadata.resource_version.value();
    let resp = client
        .enqueue_session_message(
            &sid,
            QueueKind::Realtime,
            EnqueueSessionMessageRequest::from_text(arg),
        )
        .await
        .map_err(map_client_error)?;
    if let Some(act_id) = resp.spawned_activation_id {
        Ok(SlashCommandResult::FollowActivation {
            activation_id: act_id,
            ragents_session_id: sid,
            after_rv,
        })
    } else {
        emit_text(
            cx,
            acp_session_id,
            format!(
                "Enqueued realtime steering message #{} into active activation.",
                resp.message.id
            ),
        )
        .await?;
        Ok(SlashCommandResult::Done)
    }
}

async fn handle_queues_cmd(
    client: &RagentsClient,
    slot_arc: &Arc<tokio::sync::Mutex<SessionSlot>>,
    acp_session_id: &v1::SessionId,
    cx: &agent_client_protocol::v1::ConnectionTo<Client>,
) -> Result<SlashCommandResult, Error> {
    let sid = slot_arc.lock().await.ragents_session_id.clone();
    let queues = client
        .list_session_queues(&sid)
        .await
        .map_err(map_client_error)?;
    let text = format!(
        "Queues for `{sid}`: realtime={}, pending={}",
        queues.realtime.len(),
        queues.pending.len()
    );
    emit_text(cx, acp_session_id, text).await?;
    Ok(SlashCommandResult::Done)
}

async fn handle_processes_cmd(
    client: &RagentsClient,
    slot_arc: &Arc<tokio::sync::Mutex<SessionSlot>>,
    acp_session_id: &v1::SessionId,
    cx: &agent_client_protocol::v1::ConnectionTo<Client>,
) -> Result<SlashCommandResult, Error> {
    let sid = slot_arc.lock().await.ragents_session_id.clone();
    let procs = client
        .list_session_processes(&sid)
        .await
        .map_err(map_client_error)?;
    if procs.processes.is_empty() {
        emit_text(
            cx,
            acp_session_id,
            "No active or tracked background processes.",
        )
        .await?;
    } else {
        let lines: Vec<String> = procs
            .processes
            .iter()
            .map(|p| {
                format!(
                    "- `{}` (pid={:?}, phase={:?}): `{}`",
                    p.process_id, p.pid, p.phase, p.command
                )
            })
            .collect();
        emit_text(cx, acp_session_id, lines.join("\n")).await?;
    }
    Ok(SlashCommandResult::Done)
}

async fn handle_stop_process_cmd(
    client: &RagentsClient,
    slot_arc: &Arc<tokio::sync::Mutex<SessionSlot>>,
    acp_session_id: &v1::SessionId,
    cx: &agent_client_protocol::v1::ConnectionTo<Client>,
    pid: &str,
) -> Result<SlashCommandResult, Error> {
    if pid.is_empty() {
        return Err(Error::invalid_params().data("usage: /stop-process <process_id>"));
    }
    let sid = slot_arc.lock().await.ragents_session_id.clone();
    let resp = client
        .stop_session_process(&sid, pid)
        .await
        .map_err(map_client_error)?;
    emit_text(
        cx,
        acp_session_id,
        format!("Process `{pid}` stop requested: {:?}", resp.process),
    )
    .await?;
    Ok(SlashCommandResult::Done)
}

async fn handle_nodes_cmd(
    client: &RagentsClient,
    acp_session_id: &v1::SessionId,
    cx: &agent_client_protocol::v1::ConnectionTo<Client>,
) -> Result<SlashCommandResult, Error> {
    let nodes = client.list_nodes().await.map_err(map_client_error)?;
    if nodes.is_empty() {
        emit_text(cx, acp_session_id, "No nodes registered in cluster.").await?;
    } else {
        let lines: Vec<String> = nodes
            .iter()
            .map(|n| {
                format!(
                    "- `{}` ({}/{}) phase={:?} active={}/{} models={:?}",
                    n.metadata.id,
                    n.status.hostname,
                    n.status.os,
                    n.status.phase,
                    n.status.active_runners,
                    n.status.max_concurrent_runners,
                    n.status.supported_models
                )
            })
            .collect();
        emit_text(cx, acp_session_id, lines.join("\n")).await?;
    }
    Ok(SlashCommandResult::Done)
}

async fn handle_cluster_cmd(
    client: &RagentsClient,
    acp_session_id: &v1::SessionId,
    cx: &agent_client_protocol::v1::ConnectionTo<Client>,
) -> Result<SlashCommandResult, Error> {
    let cluster = client.get_cluster().await.map_err(map_client_error)?;
    let models: Vec<String> = cluster.status.effective_models.keys().cloned().collect();
    let text = format!(
        "Cluster `{}` (gen={}): default_model={:?}, models={:?}, extensions={}, interceptors={}, auto_discover={}",
        cluster.metadata.id,
        cluster.metadata.generation,
        cluster.status.effective_default_model,
        models,
        cluster.status.effective_extensions.len(),
        cluster.status.effective_interceptors.len(),
        cluster.status.effective_auto_discover_models
    );
    emit_text(cx, acp_session_id, text).await?;
    Ok(SlashCommandResult::Done)
}

async fn handle_model_cmd(
    state: &ConnectionState,
    client: &RagentsClient,
    slot_arc: &Arc<tokio::sync::Mutex<SessionSlot>>,
    acp_session_id: &v1::SessionId,
    cx: &agent_client_protocol::v1::ConnectionTo<Client>,
    model_name: &str,
) -> Result<SlashCommandResult, Error> {
    if model_name.is_empty() {
        return Err(Error::invalid_params().data("usage: /model <model_id>"));
    }
    let (sid, qm) = {
        let g = slot_arc.lock().await;
        (g.ragents_session_id.clone(), g.queue_mode)
    };
    let session = client
        .get_session(&sid)
        .await
        .map_err(map_client_error)?
        .ok_or_else(|| Error::from(v1::Error::resource_not_found(Some(sid.to_string()))))?;
    let mut next_model = session
        .mut_spec
        .model
        .clone()
        .unwrap_or_else(|| ModelRequestSpec::new(model_name));
    next_model.name = model_name.to_string();
    let updated = client
        .patch_session(
            &sid,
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
    let models = client.list_models().await.map_err(map_client_error)?;
    let opts = state.build_config_options(&models, Some(&updated), qm);
    cx.send_notification(v1::SessionNotification::new(
        acp_session_id.clone(),
        v1::SessionUpdate::ConfigOptionUpdate(v1::ConfigOptionUpdate::new(opts)),
    ))?;
    emit_text(
        cx,
        acp_session_id,
        format!("Updated session model to `{model_name}`."),
    )
    .await?;
    Ok(SlashCommandResult::Done)
}

#[derive(Deserialize)]
struct SessionArg {
    session_id: String,
    #[serde(default)]
    mode: Option<String>,
}

#[derive(Deserialize)]
struct WithdrawArg {
    session_id: String,
    message_id: i64,
}

#[derive(Deserialize)]
struct StopProcessArg {
    session_id: String,
    process_id: String,
}

#[derive(Deserialize)]
struct HistoryArg {
    session_id: String,
    query: SessionHistoryQueryRequest,
}

fn ok_ext_response(val: impl serde::Serialize) -> Result<v1::ExtResponse, Error> {
    let raw = to_raw_value(&val).map_err(|e| Error::internal_error().data(e.to_string()))?;
    Ok(v1::ExtResponse::new(Arc::from(raw)))
}

fn parse_ext<T: for<'de> Deserialize<'de>>(ext: &v1::ExtRequest) -> Result<T, Error> {
    serde_json::from_str::<T>(ext.params.get())
        .map_err(|e| Error::invalid_params().data(e.to_string()))
}

pub async fn handle_ext_method(
    state: &ConnectionState,
    ext: v1::ExtRequest,
) -> Result<v1::ExtResponse, Error> {
    let client = state.auth.require_client()?;
    match ext.method.as_ref() {
        "_ragents/cluster/get" => {
            ok_ext_response(client.get_cluster().await.map_err(map_client_error)?)
        }
        "_ragents/nodes/list" => {
            ok_ext_response(client.list_nodes().await.map_err(map_client_error)?)
        }
        "_ragents/models/list" => {
            ok_ext_response(client.list_models().await.map_err(map_client_error)?)
        }
        "_ragents/models/refresh" => {
            ok_ext_response(client.refresh_models().await.map_err(map_client_error)?)
        }
        "_ragents/extensions/list" => ok_ext_response(
            client
                .list_public_extensions()
                .await
                .map_err(map_client_error)?,
        ),
        "_ragents/session/get" => {
            let arg: SessionArg = parse_ext(&ext)?;
            let (_, session) = state
                .resolve_session_handle(&client, &v1::SessionId::new(arg.session_id))
                .await?;
            ok_ext_response(session)
        }
        "_ragents/session/context" => {
            let arg: SessionArg = parse_ext(&ext)?;
            let (_, session) = state
                .resolve_session_handle(&client, &v1::SessionId::new(arg.session_id))
                .await?;
            let mode = match arg.mode.as_deref() {
                Some("view") => ragents_protocol::ContentFetchMode::View,
                _ => ragents_protocol::ContentFetchMode::Full,
            };
            let ctx = client
                .get_session_context_with_options(&SessionId::new(&session.metadata.id), mode, true)
                .await
                .map_err(map_client_error)?;
            ok_ext_response(ctx)
        }
        "_ragents/session/queues" => {
            let arg: SessionArg = parse_ext(&ext)?;
            let (_, session) = state
                .resolve_session_handle(&client, &v1::SessionId::new(arg.session_id))
                .await?;
            ok_ext_response(
                client
                    .list_session_queues(&SessionId::new(&session.metadata.id))
                    .await
                    .map_err(map_client_error)?,
            )
        }
        "_ragents/session/queues/withdraw" => {
            let arg: WithdrawArg = parse_ext(&ext)?;
            let (_, session) = state
                .resolve_session_handle(&client, &v1::SessionId::new(arg.session_id))
                .await?;
            ok_ext_response(
                client
                    .withdraw_session_queue_message(
                        &SessionId::new(&session.metadata.id),
                        arg.message_id,
                    )
                    .await
                    .map_err(map_client_error)?,
            )
        }
        "_ragents/session/processes/list" => {
            let arg: SessionArg = parse_ext(&ext)?;
            let (_, session) = state
                .resolve_session_handle(&client, &v1::SessionId::new(arg.session_id))
                .await?;
            ok_ext_response(
                client
                    .list_session_processes(&SessionId::new(&session.metadata.id))
                    .await
                    .map_err(map_client_error)?,
            )
        }
        "_ragents/session/processes/stop" => {
            let arg: StopProcessArg = parse_ext(&ext)?;
            let (_, session) = state
                .resolve_session_handle(&client, &v1::SessionId::new(arg.session_id))
                .await?;
            ok_ext_response(
                client
                    .stop_session_process(&SessionId::new(&session.metadata.id), &arg.process_id)
                    .await
                    .map_err(map_client_error)?,
            )
        }
        "_ragents/session/history" => {
            let arg: HistoryArg = parse_ext(&ext)?;
            let (_, session) = state
                .resolve_session_handle(&client, &v1::SessionId::new(arg.session_id))
                .await?;
            ok_ext_response(
                client
                    .query_workspace_session_history(
                        &SessionId::new(&session.metadata.id),
                        arg.query,
                    )
                    .await
                    .map_err(map_client_error)?,
            )
        }
        _ => Err(Error::method_not_found()),
    }
}
