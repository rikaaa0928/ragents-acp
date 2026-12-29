use crate::session_state::{map_client_error, ConnectionState, SessionSlot};
use crate::translate::{
    build_permission_options, capability_summary, extract_tool_diff_contents,
    extract_tool_locations, function_output_to_contents_and_json, item_to_replay_updates,
    tool_kind_for_name, tool_title, usage_to_acp,
};
use agent_client_protocol::v1::schema as v1;
use agent_client_protocol::{Client, Error};
use futures::StreamExt;
use openresponses_rust::Item;
use ragents_client::RagentsClient;
use ragents_protocol::{
    ActivationId, ContentFetchMode, PermissionDecision, PermissionRequest, SessionEvent,
    SessionEventEnvelope, SessionId,
};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub async fn replay_session_history(
    state: &ConnectionState,
    client: &RagentsClient,
    ragents_sid: &SessionId,
    acp_session_id: &v1::SessionId,
    cx: &agent_client_protocol::v1::ConnectionTo<Client>,
) -> Result<u64, Error> {
    let ctx = client
        .get_session_context_with_options(ragents_sid, ContentFetchMode::Full, false)
        .await
        .map_err(map_client_error)?;
    let include_compaction = state.supports_compaction();
    let mut tool_calls = HashMap::new();
    for item in &ctx.effective_items {
        for update in item_to_replay_updates(item, &mut tool_calls, include_compaction) {
            cx.send_notification(v1::SessionNotification::new(acp_session_id.clone(), update))?;
        }
    }
    Ok(ctx.resource_version.value())
}

pub struct PumpTarget {
    pub acp_session_id: v1::SessionId,
    pub ragents_session_id: SessionId,
    pub activation_id: ActivationId,
    pub after_rv: u64,
    pub cancel_token: CancellationToken,
}

pub async fn pump_activation_events(
    state: &ConnectionState,
    client: &RagentsClient,
    slot_arc: &Arc<tokio::sync::Mutex<SessionSlot>>,
    cx: &agent_client_protocol::v1::ConnectionTo<Client>,
    target: PumpTarget,
) -> Result<v1::StopReason, Error> {
    let acp_session_id = &target.acp_session_id;
    let mut current_session_id = target.ragents_session_id;
    let mut current_activation_id = target.activation_id;
    let mut after_rv = target.after_rv;
    let cancel_token = target.cancel_token;
    let mut tool_cache: HashMap<String, (String, Option<serde_json::Value>)> = HashMap::new();
    let mut announced_tool_calls: HashSet<String> = HashSet::new();
    let mut active_model: Option<String> = client
        .get_session(&current_session_id)
        .await
        .ok()
        .flatten()
        .and_then(|s| s.mut_spec.model.map(|m| m.name));

    loop {
        let mut stream = client
            .watch_events_with_mode(Some(&current_session_id), after_rv, ContentFetchMode::Full)
            .await
            .map_err(map_client_error)?;

        let mut reconnect_needed = false;
        while let Some(item) = stream.next().await {
            let env: SessionEventEnvelope = match item {
                Ok(e) => e,
                Err(err) => {
                    tracing::warn!(%err, "SSE stream error, reconnecting from rv={after_rv}");
                    reconnect_needed = true;
                    break;
                }
            };

            let rv = env.resource_version.value();
            if rv > after_rv {
                after_rv = rv;
                slot_arc.lock().await.last_rv = rv;
            }

            if let Some(ref ev_act_id) = env.activation_id {
                if ev_act_id != &current_activation_id {
                    continue;
                }
            }

            match env.event {
                SessionEvent::ModelTextDelta { delta } => {
                    if !delta.is_empty() {
                        cx.send_notification(v1::SessionNotification::new(
                            acp_session_id.clone(),
                            v1::SessionUpdate::AgentMessageChunk(v1::ContentChunk::new(
                                v1::ContentBlock::Text(v1::TextContent::new(delta)),
                            )),
                        ))?;
                    }
                }
                SessionEvent::ModelReasoningDelta { delta } => {
                    if !delta.is_empty() {
                        cx.send_notification(v1::SessionNotification::new(
                            acp_session_id.clone(),
                            v1::SessionUpdate::AgentThoughtChunk(v1::ContentChunk::new(
                                v1::ContentBlock::Text(v1::TextContent::new(delta)),
                            )),
                        ))?;
                    }
                }
                SessionEvent::ToolCallStarted { call_id, name } => {
                    tool_cache
                        .entry(call_id.clone())
                        .or_insert_with(|| (name.clone(), None));
                    if announced_tool_calls.insert(call_id.clone()) {
                        let tc = v1::ToolCall::new(call_id, name.clone())
                            .name(name.clone())
                            .kind(tool_kind_for_name(&name))
                            .status(v1::ToolCallStatus::InProgress);
                        cx.send_notification(v1::SessionNotification::new(
                            acp_session_id.clone(),
                            v1::SessionUpdate::ToolCall(tc),
                        ))?;
                    }
                }
                SessionEvent::TurnCompleted { items, usage, .. } => {
                    for item in &items {
                        if let Item::FunctionCall {
                            call_id,
                            name,
                            arguments,
                            ..
                        } = item
                        {
                            let parsed = serde_json::from_str::<serde_json::Value>(arguments).ok();
                            let title = tool_title(name, parsed.as_ref());
                            let locs = extract_tool_locations(parsed.as_ref());
                            let diffs = extract_tool_diff_contents(name, parsed.as_ref());
                            tool_cache.insert(call_id.clone(), (name.clone(), parsed.clone()));
                            if announced_tool_calls.insert(call_id.clone()) {
                                let mut tc = v1::ToolCall::new(call_id.clone(), title)
                                    .name(name.clone())
                                    .kind(tool_kind_for_name(name))
                                    .status(v1::ToolCallStatus::InProgress)
                                    .locations(locs);
                                if let Some(ref val) = parsed {
                                    tc = tc.raw_input(val.clone());
                                }
                                if !diffs.is_empty() {
                                    tc = tc.content(diffs);
                                }
                                cx.send_notification(v1::SessionNotification::new(
                                    acp_session_id.clone(),
                                    v1::SessionUpdate::ToolCall(tc),
                                ))?;
                            } else {
                                let mut fields = v1::ToolCallUpdateFields::new()
                                    .title(title)
                                    .name(name.clone())
                                    .kind(tool_kind_for_name(name))
                                    .locations(locs);
                                if let Some(ref val) = parsed {
                                    fields = fields.raw_input(val.clone());
                                }
                                if !diffs.is_empty() {
                                    fields = fields.content(diffs);
                                }
                                cx.send_notification(v1::SessionNotification::new(
                                    acp_session_id.clone(),
                                    v1::SessionUpdate::ToolCallUpdate(v1::ToolCallUpdate::new(
                                        call_id.clone(),
                                        fields,
                                    )),
                                ))?;
                            }
                        }
                    }
                    if let Some(ref u) = usage {
                        let (usage_upd, token_upd) = usage_to_acp(u, active_model.as_deref());
                        cx.send_notification(v1::SessionNotification::new(
                            acp_session_id.clone(),
                            v1::SessionUpdate::UsageUpdate(usage_upd),
                        ))?;
                        if state.supports_token_usage() {
                            cx.send_notification(v1::SessionNotification::new(
                                acp_session_id.clone(),
                                v1::SessionUpdate::TokenUsage(token_upd),
                            ))?;
                        }
                    }
                }
                SessionEvent::ToolCallFinished {
                    call_id,
                    name,
                    success,
                    items,
                    ..
                } => {
                    let cached_args = tool_cache.get(&call_id).and_then(|(_, a)| a.clone());
                    let mut contents = extract_tool_diff_contents(&name, cached_args.as_ref());
                    let mut raw_output = None;
                    for it in &items {
                        if let Item::FunctionCallOutput { output, .. } = it {
                            let (out_blocks, raw_val) =
                                function_output_to_contents_and_json(output);
                            contents.extend(out_blocks);
                            raw_output = Some(raw_val);
                        }
                    }
                    let status = if success {
                        v1::ToolCallStatus::Completed
                    } else {
                        v1::ToolCallStatus::Failed
                    };
                    let mut fields = v1::ToolCallUpdateFields::new()
                        .status(status)
                        .kind(tool_kind_for_name(&name))
                        .content(contents);
                    if let Some(raw) = raw_output {
                        fields = fields.raw_output(raw);
                    }
                    cx.send_notification(v1::SessionNotification::new(
                        acp_session_id.clone(),
                        v1::SessionUpdate::ToolCallUpdate(v1::ToolCallUpdate::new(call_id, fields)),
                    ))?;
                }
                SessionEvent::PermissionRequested { request } => {
                    spawn_permission_bridge(
                        client.clone(),
                        cx.clone(),
                        acp_session_id.clone(),
                        current_activation_id.clone(),
                        request,
                        cancel_token.clone(),
                    );
                }
                SessionEvent::SessionSpawned {
                    child_session_id, ..
                } => {
                    if state.supports_subagents() {
                        cx.send_notification(v1::SessionNotification::new(
                            acp_session_id.clone(),
                            v1::SessionUpdate::SubagentUpdate(v1::SubagentUpdate::new(
                                child_session_id.to_string(),
                            )),
                        ))?;
                    }
                }
                SessionEvent::SessionCompacted {
                    compaction_session_id,
                    continued_session_id,
                    continued_activation_id,
                    compaction_generation,
                    ..
                } => {
                    if state.supports_compaction() {
                        cx.send_notification(v1::SessionNotification::new(
                            acp_session_id.clone(),
                            v1::SessionUpdate::CompactionUpdate(
                                v1::CompactionUpdate::new(
                                    compaction_session_id.to_string(),
                                    v1::CompactionStatus::Completed,
                                )
                                .summary(vec![v1::ContentBlock::Text(
                                    v1::TextContent::new(format!(
                                        "Context compacted (generation {compaction_generation}); continuing in {continued_session_id}"
                                    )),
                                )]),
                            ),
                        ))?;
                    }
                    current_session_id = continued_session_id.clone();
                    current_activation_id = continued_activation_id.clone();
                    after_rv = 0;
                    {
                        let mut g = slot_arc.lock().await;
                        g.ragents_session_id = continued_session_id;
                        g.last_rv = 0;
                        if let Some(ref mut turn) = g.active_turn {
                            turn.activation_id = continued_activation_id;
                        }
                    }
                    active_model = client
                        .get_session(&current_session_id)
                        .await
                        .ok()
                        .flatten()
                        .and_then(|s| s.mut_spec.model.map(|m| m.name));
                    reconnect_needed = true;
                    break;
                }
                SessionEvent::BackgroundProcessStarted { process } => {
                    if state.supports_notices() {
                        cx.send_notification(v1::SessionNotification::new(
                            acp_session_id.clone(),
                            v1::SessionUpdate::Notice(
                                v1::Notice::new(
                                    v1::NoticeSeverity::Info,
                                    format!("Background process started: {}", process.process_id),
                                )
                                .description(process.command),
                            ),
                        ))?;
                    }
                }
                SessionEvent::BackgroundProcessExited { process } => {
                    if state.supports_notices() {
                        cx.send_notification(v1::SessionNotification::new(
                            acp_session_id.clone(),
                            v1::SessionUpdate::Notice(
                                v1::Notice::new(
                                    v1::NoticeSeverity::Info,
                                    format!("Background process exited: {}", process.process_id),
                                )
                                .description(format!("exit_code={:?}", process.exit_code)),
                            ),
                        ))?;
                    }
                }
                SessionEvent::RealtimeMessagesDrained { count, .. } => {
                    if state.supports_notices() {
                        cx.send_notification(v1::SessionNotification::new(
                            acp_session_id.clone(),
                            v1::SessionUpdate::Notice(v1::Notice::new(
                                v1::NoticeSeverity::Info,
                                format!("Drained {count} realtime message(s) into turn"),
                            )),
                        ))?;
                    }
                }
                SessionEvent::ActivationRescheduled {
                    from_node,
                    to_node,
                    reason,
                    ..
                } => {
                    if state.supports_notices() {
                        cx.send_notification(v1::SessionNotification::new(
                            acp_session_id.clone(),
                            v1::SessionUpdate::Notice(
                                v1::Notice::new(
                                    v1::NoticeSeverity::Warning,
                                    format!("Activation rescheduled: {from_node} -> {to_node}"),
                                )
                                .description(reason),
                            ),
                        ))?;
                    }
                }
                SessionEvent::ActivationCompleted { .. } => {
                    return Ok(v1::StopReason::EndTurn);
                }
                SessionEvent::ActivationCancelled => {
                    return Ok(v1::StopReason::Cancelled);
                }
                SessionEvent::ActivationFailed { error } => {
                    if state.supports_notices() {
                        let _ = cx.send_notification(v1::SessionNotification::new(
                            acp_session_id.clone(),
                            v1::SessionUpdate::Notice(
                                v1::Notice::new(v1::NoticeSeverity::Error, "Activation failed")
                                    .description(error.clone()),
                            ),
                        ));
                    }
                    return Err(Error::internal_error().data(error));
                }
                SessionEvent::ActivationInterrupted { reason } => {
                    if state.supports_notices() {
                        let _ = cx.send_notification(v1::SessionNotification::new(
                            acp_session_id.clone(),
                            v1::SessionUpdate::Notice(
                                v1::Notice::new(
                                    v1::NoticeSeverity::Warning,
                                    "Activation interrupted (use /resume to continue)",
                                )
                                .description(reason.clone()),
                            ),
                        ));
                    }
                    return Err(Error::internal_error().data(reason));
                }
                _ => {}
            }
        }

        if !reconnect_needed {
            // Check activation state in case SSE closed cleanly on shutdown or race
            if let Some(act) = client
                .get_activation(&current_activation_id)
                .await
                .map_err(map_client_error)?
            {
                use ragents_protocol::ActivationPhase;
                match act.status.phase {
                    ActivationPhase::Succeeded => return Ok(v1::StopReason::EndTurn),
                    ActivationPhase::Cancelled => return Ok(v1::StopReason::Cancelled),
                    ActivationPhase::Failed => {
                        return Err(Error::internal_error().data(
                            act.status
                                .error
                                .unwrap_or_else(|| "activation failed".to_string()),
                        ));
                    }
                    ActivationPhase::Interrupted => {
                        return Err(Error::internal_error().data(
                            act.status
                                .error
                                .unwrap_or_else(|| "activation interrupted".to_string()),
                        ));
                    }
                    _ => {}
                }
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

fn spawn_permission_bridge(
    client: RagentsClient,
    cx: agent_client_protocol::v1::ConnectionTo<Client>,
    acp_session_id: v1::SessionId,
    activation_id: ActivationId,
    request: PermissionRequest,
    cancel_token: CancellationToken,
) {
    tokio::spawn(async move {
        let option_pairs = build_permission_options(&request);
        let options: Vec<v1::PermissionOption> =
            option_pairs.iter().map(|(o, _)| o.clone()).collect();
        let (title, kind, locs, raw_in) =
            capability_summary(&request.capability, request.original_path.as_deref());
        let mut fields = v1::ToolCallUpdateFields::new()
            .title(title)
            .kind(kind)
            .status(v1::ToolCallStatus::Pending)
            .locations(locs)
            .raw_input(raw_in);
        if let Some(ref r) = request.reason {
            fields = fields.content(vec![v1::ToolCallContent::from(v1::ContentBlock::Text(
                v1::TextContent::new(r.clone()),
            ))]);
        }
        let tc_update = v1::ToolCallUpdate::new(format!("perm_{}", request.id), fields);

        let acp_req = v1::RequestPermissionRequest::new(acp_session_id, tc_update, options);
        let req_fut = cx.send_request(acp_req).block_task();

        let (decision, msg) = tokio::select! {
            _ = cancel_token.cancelled() => {
                (PermissionDecision::Deny, Some("Cancelled by ACP client".to_string()))
            }
            res = req_fut => match res {
                Ok(resp) => match resp.outcome {
                    v1::RequestPermissionOutcome::Selected(sel) => {
                        let chosen = option_pairs
                            .iter()
                            .find(|(o, _)| o.option_id == sel.option_id)
                            .map(|(_, d)| *d)
                            .unwrap_or(PermissionDecision::Deny);
                        (chosen, None)
                    }
                    v1::RequestPermissionOutcome::Cancelled | _ => {
                        (PermissionDecision::Deny, Some("Cancelled by ACP user".to_string()))
                    }
                }
                Err(err) => {
                    tracing::warn!(%err, "ACP permission request failed; denying capability");
                    (PermissionDecision::Deny, Some(format!("ACP permission error: {err}")))
                }
            }
        };

        if let Err(err) = client
            .respond_permission_with_options(&activation_id, request.id, decision, None, msg)
            .await
        {
            tracing::warn!(%err, "failed to submit permission resolution to ragents-apiserver");
        }
    });
}
