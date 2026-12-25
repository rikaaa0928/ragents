use super::model_and_compaction::{
    apply_context_projection_hook, execute_compaction_plan,
    execute_turn_model_call_with_tool_limit, partition_tool_call_batches, rebuild_effective_tools,
    ContextProjectionOutcome, ToolCallBatch, MAX_CONCURRENT_TOOL_CALLS,
};
use super::tool_exec::{add_usage, execute_prepared_tool_call, prepare_tool_call};
use super::AgentCore;
use crate::context::ContextProjection;
use crate::error::CoreError;
use crate::hooks::*;
use crate::host::{CoreHost, CoreRunSpec, CoreRunSummary};
use crate::model::ModelBackend;
use openresponses_rust::{Item, Usage};
use ragents_protocol::{SessionEvent, TurnId};
use std::time::Instant;
use tokio_util::sync::CancellationToken;

pub(super) async fn run_react_loop(
    run_spec: &CoreRunSpec,
    hook_manager: &HookManager,
    host: &dyn CoreHost,
    model_backend: &dyn ModelBackend,
    cancellation: &CancellationToken,
) -> Result<CoreRunSummary, CoreError> {
    let cfg = &run_spec.effective_config;
    let initial_draft = AgentDraft {
        system_prompt: cfg.system_prompt.clone(),
        model: ModelDraft {
            name: cfg.model.name.clone(),
            temperature: cfg.model.temperature,
            max_output_tokens: cfg.model.max_output_tokens,
            reasoning: cfg.model.reasoning.clone(),
        },
        tools: vec![],
        context: None,
    };

    let (mut draft, extension_prompts, _) = tokio::select! {
        res = hook_manager.prepare_extensions(HOOK_AGENT_PREPARE, None, initial_draft) => res?,
        _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
    };

    let mut prompt_parts = cfg.prompt_parts.clone();
    if prompt_parts.system_prompt.is_empty()
        && prompt_parts.node_prompt.is_empty()
        && prompt_parts.client_prompt.is_empty()
    {
        prompt_parts.client_prompt = cfg.system_prompt.clone();
    }
    prompt_parts.extension_prompts = extension_prompts.clone();
    draft.system_prompt = prompt_parts.assemble();

    let mut disabled_tools_set = std::collections::BTreeSet::new();
    run_spec.tool_policy.apply_to(&mut disabled_tools_set);

    let (mut active_tools, mut request_tools, active_tool_names) =
        rebuild_effective_tools(&draft.tools, &cfg.model.built_in_tools, &disabled_tools_set);

    host.report_prepared_config(extension_prompts.clone(), active_tool_names)
        .await?;

    let mut iteration = 0usize;
    let mut final_text = String::new();
    let mut accumulated_usage: Option<Usage> = None;
    let mut last_turn_id: Option<TurnId> = None;
    let mut cached_effective_items: Option<Vec<Item>> = None;

    loop {
        if cancellation.is_cancelled() {
            return Err(CoreError::Cancelled);
        }
        if let Some(max_turns) = run_spec.max_turns {
            if iteration >= max_turns {
                break;
            }
        }
        iteration += 1;

        let turn_started_at = Instant::now();
        let turn_id = TurnId::generate();
        last_turn_id = Some(turn_id.clone());

        let include_context = cached_effective_items.is_none();
        let begin_out = host.begin_turn(&turn_id, include_context).await?;
        let mut tools_changed = false;
        for pol in &begin_out.drained_realtime.tool_policies {
            if pol.apply_to(&mut disabled_tools_set) {
                tools_changed = true;
            }
        }
        if tools_changed {
            let (next_active, next_req, next_names) = rebuild_effective_tools(
                &draft.tools,
                &cfg.model.built_in_tools,
                &disabled_tools_set,
            );
            active_tools = next_active;
            request_tools = next_req;
            host.report_prepared_config(extension_prompts.clone(), next_names)
                .await?;
        }
        let raw_items = if let Some(initial_items) = begin_out.effective_items {
            cached_effective_items = Some(initial_items.clone());
            initial_items
        } else {
            let cached = cached_effective_items.get_or_insert_with(Vec::new);
            if !begin_out.drained_realtime.items.is_empty() {
                cached.extend(begin_out.drained_realtime.items);
            }
            cached.clone()
        };

        if include_context {
            if let Some(ref anchor) = begin_out.latest_usage {
                hook_manager
                    .observe(
                        HOOK_MODEL_RESPONSE_OBSERVE,
                        Some(0),
                        serde_json::json!({
                            "session_id": run_spec.session_id,
                            "activation_id": run_spec.activation_id,
                            "seed": true,
                            "input_item_count": anchor.anchor_item_count,
                            "usage": {
                                "input_tokens": anchor.input_tokens,
                                "output_tokens": anchor.output_tokens,
                                "total_tokens": anchor.total_tokens,
                            },
                        }),
                    )
                    .await?;
            }
        }

        let projected_items =
            match apply_context_projection_hook(hook_manager, iteration, raw_items).await? {
                ContextProjectionOutcome::Projected(items) => items,
                ContextProjectionOutcome::CompactionRequested(plan) => {
                    let (compaction_prompt, summary_text, compaction_usage) =
                        execute_compaction_plan(
                            &plan,
                            run_spec,
                            &draft,
                            model_backend,
                            &turn_id,
                            cancellation,
                        )
                        .await?;
                    if let Some(ref u) = compaction_usage {
                        accumulated_usage = Some(match accumulated_usage {
                            Some(ref acc) => add_usage(acc, u),
                            None => u.clone(),
                        });
                    }
                    let continued_session_id = host
                        .rollover_compacted_session(
                            Some(turn_id.clone()),
                            plan,
                            compaction_prompt,
                            summary_text,
                            accumulated_usage.clone(),
                        )
                        .await?;
                    return Ok(CoreRunSummary {
                        activation_id: run_spec.activation_id.clone(),
                        final_text,
                        total_usage: accumulated_usage,
                        turns_executed: iteration.saturating_sub(1),
                        last_turn_id,
                        compacted_into_session_id: Some(continued_session_id),
                    });
                }
            };

        let request_input_item_count = projected_items.len();
        let projection = ContextProjection::new(projected_items);

        let mut turn_metadata = std::collections::HashMap::new();
        turn_metadata.insert(
            "ragents.session_id".to_string(),
            run_spec.session_id.to_string(),
        );
        turn_metadata.insert(
            "ragents.activation_id".to_string(),
            run_spec.activation_id.to_string(),
        );
        turn_metadata.insert("ragents.turn_id".to_string(), turn_id.to_string());

        let prepared_request = AgentCore::build_request(
            &draft.system_prompt,
            &projection,
            &draft.model.name,
            draft.model.temperature,
            draft.model.max_output_tokens,
            draft.model.reasoning.clone(),
            request_tools.clone(),
            Some(turn_metadata),
        );

        let (step, model_duration_ms) = execute_turn_model_call_with_tool_limit(
            run_spec,
            prepared_request,
            model_backend,
            host,
            &turn_id,
            cancellation,
            &mut accumulated_usage,
        )
        .await?;

        hook_manager
            .observe(
                HOOK_MODEL_RESPONSE_OBSERVE,
                Some(iteration),
                serde_json::json!({
                    "session_id": run_spec.session_id,
                    "activation_id": run_spec.activation_id,
                    "turn_id": turn_id,
                    "iteration": iteration,
                    "input_item_count": request_input_item_count,
                    "response_id": step.response_id,
                    "usage": step.usage,
                    "accumulated_usage": accumulated_usage,
                    "output_items": step.output_items,
                }),
            )
            .await?;

        if !step.text.is_empty() {
            final_text = step.text.clone();
        }

        let drain_realtime_on_commit = step.function_calls.is_empty();
        let commit_res = host
            .commit_model_output_with_drain_timed(
                &turn_id,
                step.response_id.clone(),
                step.output_items.clone(),
                step.usage.clone(),
                drain_realtime_on_commit,
                Some(model_duration_ms),
            )
            .await?;

        if let Some(ref mut cached) = cached_effective_items {
            cached.extend(step.output_items.clone());
        }

        if !step.function_calls.is_empty() {
            let mut prepared_calls = Vec::with_capacity(step.function_calls.len());
            for call in &step.function_calls {
                if cancellation.is_cancelled() {
                    return Err(CoreError::Cancelled);
                }
                let prepared = tokio::select! {
                    res = prepare_tool_call(
                        call,
                        &active_tools,
                        hook_manager,
                        iteration,
                    ) => res?,
                    _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
                };
                prepared_calls.push(prepared);
            }

            let safety_flags: Vec<bool> =
                prepared_calls.iter().map(|p| p.concurrency_safe).collect();
            let batches = partition_tool_call_batches(&safety_flags, MAX_CONCURRENT_TOOL_CALLS);

            for batch in batches {
                if cancellation.is_cancelled() {
                    return Err(CoreError::Cancelled);
                }

                match batch {
                    ToolCallBatch::Sequential(idx) => {
                        let prepared = &prepared_calls[idx];
                        host.emit_event(
                            Some(turn_id.clone()),
                            SessionEvent::ToolCallStarted {
                                call_id: prepared.call.call_id.clone(),
                                name: prepared.call.name.clone(),
                            },
                        )
                        .await?;

                        let started_at = Instant::now();
                        let (tool_output_item, success, view_mode_placeholder) = tokio::select! {
                            res = execute_prepared_tool_call(
                                prepared,
                                hook_manager,
                                host,
                                iteration,
                            ) => res?,
                            _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
                        };

                        let duration_ms = started_at.elapsed().as_millis() as u64;
                        host.commit_tool_output_with_placeholder(
                            &turn_id,
                            &prepared.call.call_id,
                            &prepared.call.name,
                            success,
                            duration_ms,
                            view_mode_placeholder,
                            vec![tool_output_item.clone()],
                        )
                        .await?;

                        if let Some(ref mut cached) = cached_effective_items {
                            cached.push(tool_output_item);
                        }
                    }
                    ToolCallBatch::Concurrent(indices) if indices.len() == 1 => {
                        let prepared = &prepared_calls[indices[0]];
                        host.emit_event(
                            Some(turn_id.clone()),
                            SessionEvent::ToolCallStarted {
                                call_id: prepared.call.call_id.clone(),
                                name: prepared.call.name.clone(),
                            },
                        )
                        .await?;

                        let started_at = Instant::now();
                        let (tool_output_item, success, view_mode_placeholder) = tokio::select! {
                            res = execute_prepared_tool_call(
                                prepared,
                                hook_manager,
                                host,
                                iteration,
                            ) => res?,
                            _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
                        };

                        let duration_ms = started_at.elapsed().as_millis() as u64;
                        host.commit_tool_output_with_placeholder(
                            &turn_id,
                            &prepared.call.call_id,
                            &prepared.call.name,
                            success,
                            duration_ms,
                            view_mode_placeholder,
                            vec![tool_output_item.clone()],
                        )
                        .await?;

                        if let Some(ref mut cached) = cached_effective_items {
                            cached.push(tool_output_item);
                        }
                    }
                    ToolCallBatch::Concurrent(indices) => {
                        for &idx in &indices {
                            let prepared = &prepared_calls[idx];
                            host.emit_event(
                                Some(turn_id.clone()),
                                SessionEvent::ToolCallStarted {
                                    call_id: prepared.call.call_id.clone(),
                                    name: prepared.call.name.clone(),
                                },
                            )
                            .await?;
                        }

                        let futs = indices.iter().map(|&idx| {
                            let prepared = &prepared_calls[idx];
                            async move {
                                let started_at = Instant::now();
                                let (tool_output_item, success, view_mode_placeholder) = tokio::select! {
                                    res = execute_prepared_tool_call(
                                        prepared,
                                        hook_manager,
                                        host,
                                        iteration,
                                    ) => res?,
                                    _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
                                };
                                let duration_ms = started_at.elapsed().as_millis() as u64;
                                Ok::<_, CoreError>((
                                    tool_output_item,
                                    success,
                                    duration_ms,
                                    view_mode_placeholder,
                                ))
                            }
                        });
                        let batch_results = futures::future::join_all(futs).await;

                        if cancellation.is_cancelled() {
                            return Err(CoreError::Cancelled);
                        }

                        let mut completed = Vec::with_capacity(batch_results.len());
                        for res in batch_results {
                            completed.push(res?);
                        }

                        for (
                            idx,
                            (tool_output_item, success, duration_ms, view_mode_placeholder),
                        ) in indices.into_iter().zip(completed)
                        {
                            let prepared = &prepared_calls[idx];
                            host.commit_tool_output_with_placeholder(
                                &turn_id,
                                &prepared.call.call_id,
                                &prepared.call.name,
                                success,
                                duration_ms,
                                view_mode_placeholder,
                                vec![tool_output_item.clone()],
                            )
                            .await?;

                            if let Some(ref mut cached) = cached_effective_items {
                                cached.push(tool_output_item);
                            }
                        }
                    }
                }
            }

            hook_manager
                .observe(
                    HOOK_TURN_COMPLETE,
                    Some(iteration),
                    serde_json::json!({
                        "session_id": run_spec.session_id,
                        "activation_id": run_spec.activation_id,
                        "turn_id": turn_id,
                        "iteration": iteration,
                        "response_id": step.response_id,
                        "usage": step.usage,
                        "accumulated_usage": accumulated_usage,
                        "function_calls_count": step.function_calls.len(),
                        "model_duration_ms": model_duration_ms,
                        "duration_ms": turn_started_at.elapsed().as_millis() as u64,
                    }),
                )
                .await?;
        } else {
            hook_manager
                .observe(
                    HOOK_TURN_COMPLETE,
                    Some(iteration),
                    serde_json::json!({
                        "session_id": run_spec.session_id,
                        "activation_id": run_spec.activation_id,
                        "turn_id": turn_id,
                        "iteration": iteration,
                        "response_id": step.response_id,
                        "usage": step.usage,
                        "accumulated_usage": accumulated_usage,
                        "function_calls_count": 0,
                        "model_duration_ms": model_duration_ms,
                        "duration_ms": turn_started_at.elapsed().as_millis() as u64,
                    }),
                )
                .await?;

            // If any real-time messages arrived during the final turn, they were atomically drained
            // inside `commit_model_output_with_drain`; append them to local cache and continue into another Turn.
            if commit_res.drained_realtime.items.is_empty() {
                break;
            }
            let mut tools_changed = false;
            for pol in &commit_res.drained_realtime.tool_policies {
                if pol.apply_to(&mut disabled_tools_set) {
                    tools_changed = true;
                }
            }
            if tools_changed {
                let (next_active, next_req, next_names) = rebuild_effective_tools(
                    &draft.tools,
                    &cfg.model.built_in_tools,
                    &disabled_tools_set,
                );
                active_tools = next_active;
                request_tools = next_req;
                host.report_prepared_config(extension_prompts.clone(), next_names)
                    .await?;
            }
            if let Some(ref mut cached) = cached_effective_items {
                cached.extend(commit_res.drained_realtime.items);
            }
        }
    }

    Ok(CoreRunSummary {
        activation_id: run_spec.activation_id.clone(),
        final_text,
        total_usage: accumulated_usage,
        turns_executed: iteration,
        last_turn_id,
        compacted_into_session_id: None,
    })
}
