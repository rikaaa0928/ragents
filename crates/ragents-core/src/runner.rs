use crate::context::ContextProjection;
use crate::error::CoreError;
use crate::hooks::*;
use crate::host::{
    CoreExecutor, CoreHost, CoreRunSpec, CoreRunSummary, ModelEndpointConfig, PermissionOutcome,
};
use crate::model::{ModelBackend, ModelStreamCallback, ModelStreamDelta};
use crate::sandbox::SandboxState;
use async_trait::async_trait;
use openresponses_rust::{
    CreateResponseBody, Input, InputTokensDetails, Item, MessageContent, OutputTokensDetails,
    ReasoningConfig, ResponseResource, ResponseStatus, Tool, ToolChoiceParam, Usage,
};
use ragents_protocol::{CapabilityRequest, CompactionPlan, SessionEvent, TurnId};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, PartialEq)]
pub struct AgentFunctionCall {
    pub call_id: String,
    pub name: String,
    pub arguments: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AgentCoreStepResult {
    pub output_items: Vec<Item>,
    pub function_calls: Vec<AgentFunctionCall>,
    pub response_id: Option<String>,
    pub usage: Option<Usage>,
    pub text: String,
    pub reasoning_text: String,
}

pub struct AgentCore;

impl AgentCore {
    #[allow(clippy::too_many_arguments)]
    pub fn build_request(
        instructions: &str,
        projection: &ContextProjection,
        model_name: &str,
        temperature: Option<f64>,
        max_output_tokens: Option<i32>,
        reasoning: Option<ReasoningConfig>,
        tools: Vec<Tool>,
        metadata: Option<std::collections::HashMap<String, String>>,
    ) -> CreateResponseBody {
        let input = projection.to_openresponses_input();
        let has_tools = !tools.is_empty();

        CreateResponseBody {
            input: Some(input),
            model: Some(model_name.to_string()),
            instructions: Some(instructions.to_string()),
            tools: if has_tools { Some(tools) } else { None },
            tool_choice: if has_tools {
                Some(ToolChoiceParam::default())
            } else {
                None
            },
            temperature,
            max_output_tokens,
            reasoning,
            metadata,
            stream: Some(true),
            ..Default::default()
        }
    }

    pub fn parse_output_items(
        output_items: Vec<Item>,
        response_id: Option<String>,
        usage: Option<Usage>,
    ) -> AgentCoreStepResult {
        let mut function_calls = Vec::new();
        let mut text = String::new();
        let mut reasoning_text = String::new();

        for item in &output_items {
            match item {
                Item::Message { content, .. } => {
                    for part in content {
                        match part {
                            MessageContent::OutputText {
                                text: part_text, ..
                            }
                            | MessageContent::PlainText { text: part_text } => {
                                text.push_str(part_text);
                            }
                            MessageContent::Refusal { refusal } => {
                                text.push_str(refusal);
                            }
                            _ => {}
                        }
                    }
                }
                Item::Reasoning {
                    summary, content, ..
                } => {
                    for part in summary {
                        match part {
                            MessageContent::SummaryText { text: part_text }
                            | MessageContent::OutputText {
                                text: part_text, ..
                            }
                            | MessageContent::PlainText { text: part_text } => {
                                reasoning_text.push_str(part_text);
                            }
                            _ => {}
                        }
                    }
                    if reasoning_text.is_empty() {
                        if let Some(content_parts) = content {
                            for part in content_parts {
                                match part {
                                    MessageContent::SummaryText { text: part_text }
                                    | MessageContent::OutputText {
                                        text: part_text, ..
                                    }
                                    | MessageContent::PlainText { text: part_text } => {
                                        reasoning_text.push_str(part_text);
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                }
                Item::FunctionCall {
                    call_id,
                    name,
                    arguments,
                    ..
                } => {
                    function_calls.push(AgentFunctionCall {
                        call_id: call_id.clone(),
                        name: name.clone(),
                        arguments: arguments.clone(),
                    });
                }
                _ => {}
            }
        }

        AgentCoreStepResult {
            output_items,
            function_calls,
            response_id,
            usage,
            text,
            reasoning_text,
        }
    }

    pub async fn execute_request_streaming(
        request: CreateResponseBody,
        endpoint: &ModelEndpointConfig,
        model_backend: &dyn ModelBackend,
        host: &dyn CoreHost,
        turn_id: &TurnId,
    ) -> Result<AgentCoreStepResult, CoreError> {
        let (delta_tx, delta_rx) = tokio::sync::mpsc::unbounded_channel::<ModelStreamDelta>();
        let cb: ModelStreamCallback = Arc::new(move |delta| {
            let _ = delta_tx.send(delta);
        });

        let model_fut = async {
            model_backend
                .create_response_streaming(endpoint, request, Some(cb))
                .await
        };
        let forward_fut = forward_coalesced_stream_deltas(delta_rx, Some(turn_id.clone()), host);
        let (res, ()) = tokio::join!(model_fut, forward_fut);
        let response: ResponseResource = res?;

        if let Some(err) = response.error {
            return Err(CoreError::ResponseFailed(err.message));
        }
        if response.status == ResponseStatus::Failed {
            return Err(CoreError::ResponseFailed(
                "Response status is failed".into(),
            ));
        }

        Ok(Self::parse_output_items(
            response.output,
            Some(response.id),
            response.usage,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn step(
        instructions: &str,
        projection: &ContextProjection,
        model_name: &str,
        temperature: Option<f64>,
        max_output_tokens: Option<i32>,
        reasoning: Option<ReasoningConfig>,
        tools: Vec<Tool>,
        metadata: Option<std::collections::HashMap<String, String>>,
        endpoint: &ModelEndpointConfig,
        model_backend: &dyn ModelBackend,
    ) -> Result<AgentCoreStepResult, CoreError> {
        let request = Self::build_request(
            instructions,
            projection,
            model_name,
            temperature,
            max_output_tokens,
            reasoning,
            tools,
            metadata,
        );
        let response: ResponseResource = model_backend.create_response(endpoint, request).await?;
        if let Some(err) = response.error {
            return Err(CoreError::ResponseFailed(err.message));
        }
        if response.status == ResponseStatus::Failed {
            return Err(CoreError::ResponseFailed(
                "Response status is failed".into(),
            ));
        }
        Ok(Self::parse_output_items(
            response.output,
            Some(response.id),
            response.usage,
        ))
    }
}

/// First-edition in-process coroutine executor for `ragents-core`.
/// Strictly isolates workspace paths per activation without mutating process-global `cwd`.
#[derive(Debug, Clone, Default)]
pub struct InProcessExecutor;

#[async_trait]
impl CoreExecutor for InProcessExecutor {
    async fn execute(
        &self,
        run_spec: CoreRunSpec,
        host: Arc<dyn CoreHost>,
        model_backend: Arc<dyn ModelBackend>,
        cancellation: CancellationToken,
    ) -> Result<CoreRunSummary, CoreError> {
        let _ = std::fs::create_dir_all(&run_spec.workspace_root);
        let _ = std::fs::create_dir_all(&run_spec.session_tmp_dir);
        for extra_dir in &run_spec.extra_tmp_dirs {
            let _ = std::fs::create_dir_all(extra_dir);
        }

        let mut hook_manager = HookManager::empty();
        let sandbox_state = Arc::new(SandboxState::from_run_spec(&run_spec));
        let mut base_preopen_dirs = vec![
            run_spec.workspace_root.clone(),
            run_spec.session_tmp_dir.clone(),
        ];
        for extra_dir in &run_spec.extra_tmp_dirs {
            if !base_preopen_dirs.contains(extra_dir) {
                base_preopen_dirs.push(extra_dir.clone());
            }
        }
        for anc_dir in &run_spec.ancestor_tmp_dirs {
            if anc_dir.is_dir() && !base_preopen_dirs.contains(anc_dir) {
                base_preopen_dirs.push(anc_dir.clone());
            }
        }
        let (w_dirs, r_dirs) = sandbox_state.wasi_preopen_dirs();
        for dir in w_dirs.into_iter().chain(r_dirs.into_iter()) {
            if !base_preopen_dirs.contains(&dir) {
                base_preopen_dirs.push(dir);
            }
        }

        for ext in &run_spec.effective_config.extensions {
            if ext.enabled {
                let p = Path::new(&ext.path);
                let full_path = if p.is_absolute() {
                    p.to_path_buf()
                } else {
                    run_spec.workspace_root.join(p)
                };
                if !full_path.exists() {
                    let _ = hook_manager.shutdown().await;
                    return Err(CoreError::ToolError(format!(
                        "Configured extension '{}' does not exist at {:?}",
                        ext.name, full_path
                    )));
                }
                let mut ext_preopen_dirs = base_preopen_dirs.clone();
                for dir_str in &ext.allowed_dirs {
                    let expanded = expand_tilde_path(dir_str, &run_spec.workspace_root);
                    if !ext_preopen_dirs.contains(&expanded) {
                        ext_preopen_dirs.push(expanded.clone());
                    }
                    sandbox_state.allow_readable_path(expanded);
                }
                let plugin = WasmPlugin::load_from_file_with_host(
                    &ext.name,
                    &full_path,
                    &run_spec.workspace_root,
                    &ext_preopen_dirs,
                    Some(host.clone()),
                    sandbox_state.clone(),
                )
                .await?;
                if !plugin.metadata().filter_env.is_empty() {
                    sandbox_state.add_filtered_env(&plugin.metadata().filter_env);
                }
                hook_manager.add_plugin_with_config(plugin, ext.config.clone())?;
            }
        }

        hook_manager.validate_subscriptions()?;
        tokio::select! {
            res = hook_manager.initialize() => res?,
            _ = cancellation.cancelled() => {
                let _ = hook_manager.shutdown().await;
                return Err(CoreError::Cancelled);
            }
        };

        let result = run_react_loop(
            &run_spec,
            &hook_manager,
            host.as_ref(),
            model_backend.as_ref(),
            &cancellation,
        )
        .await;

        if let Err(ref err) = result {
            let _ = hook_manager
                .observe(
                    HOOK_AGENT_ERROR,
                    None,
                    serde_json::json!({
                        "session_id": run_spec.session_id,
                        "activation_id": run_spec.activation_id,
                        "error": err.to_string(),
                    }),
                )
                .await;
        }

        let _ = hook_manager
            .observe(
                HOOK_AGENT_SHUTDOWN,
                None,
                serde_json::json!({
                    "session_id": run_spec.session_id,
                    "activation_id": run_spec.activation_id,
                    "ok": result.is_ok(),
                }),
            )
            .await;

        let _ = hook_manager.shutdown().await;
        result
    }
}

async fn run_react_loop(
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

const MAX_CONSECUTIVE_TOOL_CALL_LIMIT_FAILURES: usize = 3;

fn append_tool_call_limit_reminder(request: &mut CreateResponseBody, max_tool_calls: usize) {
    let reminder_text = format!(
        "单次不允许超过 {max_tool_calls} 次工具使用。当前回复中最多只能调用 {max_tool_calls} 个工具；如需继续执行更多操作，请先筛选不超过 {max_tool_calls} 个最必要的工具调用，待返回结果后再分批进行。"
    );
    let reminder_item = Item::developer_message(reminder_text);
    match request.input {
        Some(Input::Items(ref mut items)) => items.push(reminder_item),
        Some(Input::Single(ref text)) => {
            request.input = Some(Input::Items(vec![
                Item::user_message(text.clone()),
                reminder_item,
            ]));
        }
        None => {
            request.input = Some(Input::Items(vec![reminder_item]));
        }
    }
}

async fn execute_turn_model_call_with_tool_limit(
    run_spec: &CoreRunSpec,
    prepared_request: CreateResponseBody,
    model_backend: &dyn ModelBackend,
    host: &dyn CoreHost,
    turn_id: &TurnId,
    cancellation: &CancellationToken,
    accumulated_usage: &mut Option<Usage>,
) -> Result<(AgentCoreStepResult, u64), CoreError> {
    let max_tool_calls_limit = run_spec.max_tool_calls_per_turn.filter(|&n| n > 0);
    let Some(limit) = max_tool_calls_limit else {
        let model_started_at = Instant::now();
        let step = tokio::select! {
            res = AgentCore::execute_request_streaming(
                prepared_request,
                &run_spec.model_endpoint,
                model_backend,
                host,
                turn_id,
            ) => res?,
            _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
        };
        if let Some(ref usage) = step.usage {
            *accumulated_usage = Some(match accumulated_usage {
                Some(ref acc) => add_usage(acc, usage),
                None => usage.clone(),
            });
        }
        return Ok((step, model_started_at.elapsed().as_millis() as u64));
    };

    let mut consecutive_excess = 0usize;
    let mut reminder_injected = false;

    loop {
        if cancellation.is_cancelled() {
            return Err(CoreError::Cancelled);
        }

        let mut attempt_request = prepared_request.clone();
        if reminder_injected {
            append_tool_call_limit_reminder(&mut attempt_request, limit);
        }

        let model_started_at = Instant::now();
        let step = tokio::select! {
            res = AgentCore::execute_request_streaming(
                attempt_request,
                &run_spec.model_endpoint,
                model_backend,
                host,
                turn_id,
            ) => res?,
            _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
        };
        let duration_ms = model_started_at.elapsed().as_millis() as u64;

        if let Some(ref usage) = step.usage {
            *accumulated_usage = Some(match accumulated_usage {
                Some(ref acc) => add_usage(acc, usage),
                None => usage.clone(),
            });
        }

        let tool_call_count = step.function_calls.len();
        if tool_call_count <= limit {
            return Ok((step, duration_ms));
        }

        consecutive_excess += 1;
        eprintln!(
            "[ragents-core] session={} activation={} turn={} model requested {} tool calls (max_tool_calls_per_turn={}); consecutive_excess={}/{} reminder_injected={}",
            run_spec.session_id,
            run_spec.activation_id,
            turn_id,
            tool_call_count,
            limit,
            consecutive_excess,
            MAX_CONSECUTIVE_TOOL_CALL_LIMIT_FAILURES,
            reminder_injected
        );

        if reminder_injected {
            return Err(CoreError::ResponseFailed(format!(
                "单次工具调用数量超过限制（模型单次请求 {tool_call_count} 个工具，上限 {limit} 个）：连续 {MAX_CONSECUTIVE_TOOL_CALL_LIMIT_FAILURES} 次打回重调并在补充“单次不允许超过 {limit} 次工具使用”提示重试后仍超限，请人工检查上下文或手动干预"
            )));
        }

        if consecutive_excess >= MAX_CONSECUTIVE_TOOL_CALL_LIMIT_FAILURES {
            reminder_injected = true;
        }

        let _ = host
            .emit_event(Some(turn_id.clone()), SessionEvent::TurnStarted)
            .await;
    }
}

fn rebuild_effective_tools(
    draft_tools: &[ToolEntry],
    built_in_tools: &[String],
    disabled_tools_set: &std::collections::BTreeSet<String>,
) -> (Vec<ToolEntry>, Vec<Tool>, Vec<String>) {
    let active_tools = draft_tools
        .iter()
        .filter(|t| t.enabled && !disabled_tools_set.contains(&t.definition.name))
        .cloned()
        .collect::<Vec<_>>();

    let active_built_in_tools = built_in_tools
        .iter()
        .map(|s| s.trim().to_string())
        .filter(|name| !name.is_empty() && !disabled_tools_set.contains(name))
        .collect::<Vec<_>>();

    let mut active_tool_names = active_tools
        .iter()
        .map(|t| t.definition.name.clone())
        .collect::<Vec<_>>();
    for bt in &active_built_in_tools {
        if !active_tool_names.contains(bt) {
            active_tool_names.push(bt.clone());
        }
    }

    let mut request_tools = active_tools
        .iter()
        .map(|t| {
            Tool::function(t.definition.name.clone())
                .with_description(t.definition.description.clone())
                .with_parameters(t.definition.parameters.clone())
        })
        .collect::<Vec<_>>();

    for bt in &active_built_in_tools {
        request_tools.push(Tool::Extension {
            tool_type: bt.clone(),
            extra: serde_json::Map::new(),
        });
    }

    (active_tools, request_tools, active_tool_names)
}

pub(crate) enum ContextProjectionOutcome {
    Projected(Vec<Item>),
    CompactionRequested(CompactionPlan),
}

pub(crate) fn validate_context_projection_payload(val: &serde_json::Value) -> Result<(), String> {
    serde_json::from_value::<Vec<Item>>(val.clone())
        .map(|_| ())
        .map_err(|e| format!("context.project.prepare continue payload must be Vec<Item>: {e}"))
}

pub(crate) fn resolve_context_projection_outcome(
    original_items: Vec<Item>,
    transformed: crate::hooks::protocol::TransformResult,
) -> Result<ContextProjectionOutcome, CoreError> {
    if transformed.control == FlowControl::Stop {
        if let Ok(plan) = serde_json::from_value::<CompactionPlan>(transformed.payload.clone()) {
            return Ok(ContextProjectionOutcome::CompactionRequested(plan));
        }
    }
    if transformed.control == FlowControl::Continue {
        let projected: Vec<Item> = serde_json::from_value(transformed.payload)?;
        return Ok(ContextProjectionOutcome::Projected(projected));
    }
    Ok(ContextProjectionOutcome::Projected(original_items))
}

pub(crate) async fn forward_coalesced_stream_deltas(
    mut delta_rx: tokio::sync::mpsc::UnboundedReceiver<ModelStreamDelta>,
    turn_id: Option<TurnId>,
    host: &dyn CoreHost,
) {
    while let Some(first) = delta_rx.recv().await {
        tokio::task::yield_now().await;

        let mut cur_is_text = matches!(first, ModelStreamDelta::TextDelta { .. });
        let mut buf = match first {
            ModelStreamDelta::TextDelta { delta } | ModelStreamDelta::ReasoningDelta { delta } => {
                delta
            }
        };

        while let Ok(next) = delta_rx.try_recv() {
            match next {
                ModelStreamDelta::TextDelta { delta } if cur_is_text => {
                    buf.push_str(&delta);
                }
                ModelStreamDelta::ReasoningDelta { delta } if !cur_is_text => {
                    buf.push_str(&delta);
                }
                ModelStreamDelta::TextDelta { delta } => {
                    if !buf.is_empty() {
                        let ev = SessionEvent::ModelReasoningDelta {
                            delta: std::mem::take(&mut buf),
                        };
                        let _ = host.emit_event(turn_id.clone(), ev).await;
                    }
                    cur_is_text = true;
                    buf = delta;
                }
                ModelStreamDelta::ReasoningDelta { delta } => {
                    if !buf.is_empty() {
                        let ev = SessionEvent::ModelTextDelta {
                            delta: std::mem::take(&mut buf),
                        };
                        let _ = host.emit_event(turn_id.clone(), ev).await;
                    }
                    cur_is_text = false;
                    buf = delta;
                }
            }
        }

        if !buf.is_empty() {
            let ev = if cur_is_text {
                SessionEvent::ModelTextDelta { delta: buf }
            } else {
                SessionEvent::ModelReasoningDelta { delta: buf }
            };
            let _ = host.emit_event(turn_id.clone(), ev).await;
        }
    }
}

async fn apply_context_projection_hook(
    hook_manager: &HookManager,
    iteration: usize,
    items: Vec<Item>,
) -> Result<ContextProjectionOutcome, CoreError> {
    let payload = serde_json::to_value(&items)?;
    let transformed = hook_manager
        .transform_validated(
            HOOK_CONTEXT_PROJECT_PREPARE,
            Some(iteration),
            payload,
            validate_context_projection_payload,
        )
        .await?;
    resolve_context_projection_outcome(items, transformed)
}

async fn execute_compaction_plan(
    plan: &CompactionPlan,
    run_spec: &CoreRunSpec,
    draft: &AgentDraft,
    model_backend: &dyn ModelBackend,
    turn_id: &TurnId,
    cancellation: &CancellationToken,
) -> Result<(String, String, Option<Usage>), CoreError> {
    let mut metadata = std::collections::HashMap::new();
    metadata.insert(
        "ragents.session_id".to_string(),
        run_spec.session_id.to_string(),
    );
    metadata.insert(
        "ragents.activation_id".to_string(),
        run_spec.activation_id.to_string(),
    );
    metadata.insert("ragents.turn_id".to_string(), turn_id.to_string());
    metadata.insert("ragents.role".to_string(), "compaction_worker".to_string());

    let mut combined_prompt = String::new();
    let mut history_summary: Option<String> = None;
    let mut turn_prefix_summary: Option<String> = None;
    let mut total_usage: Option<Usage> = None;

    if let Some(ref hp) = plan.history_prompt {
        combined_prompt.push_str(hp);
        let proj = ContextProjection::new(vec![Item::user_message(hp.clone())]);
        let step = tokio::select! {
            res = AgentCore::step(
                &plan.system_prompt,
                &proj,
                &draft.model.name,
                Some(0.0),
                draft.model.max_output_tokens,
                None,
                vec![],
                Some(metadata.clone()),
                &run_spec.model_endpoint,
                model_backend,
            ) => res?,
            _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
        };
        if let Some(ref u) = step.usage {
            total_usage = Some(match total_usage {
                Some(ref acc) => add_usage(acc, u),
                None => u.clone(),
            });
        }
        history_summary = Some(step.text.trim().to_string());
    }

    if let Some(ref tpp) = plan.turn_prefix_prompt {
        if !combined_prompt.is_empty() {
            combined_prompt.push_str("\n\n---\n\n");
        }
        combined_prompt.push_str(tpp);
        let proj = ContextProjection::new(vec![Item::user_message(tpp.clone())]);
        let step = tokio::select! {
            res = AgentCore::step(
                &plan.system_prompt,
                &proj,
                &draft.model.name,
                Some(0.0),
                draft.model.max_output_tokens,
                None,
                vec![],
                Some(metadata),
                &run_spec.model_endpoint,
                model_backend,
            ) => res?,
            _ = cancellation.cancelled() => return Err(CoreError::Cancelled),
        };
        if let Some(ref u) = step.usage {
            total_usage = Some(match total_usage {
                Some(ref acc) => add_usage(acc, u),
                None => u.clone(),
            });
        }
        turn_prefix_summary = Some(step.text.trim().to_string());
    }

    let body = match (history_summary, turn_prefix_summary) {
        (Some(h), Some(t)) => format!("{h}\n\n---\n\n**Turn Context (split turn):**\n\n{t}"),
        (Some(h), None) => h,
        (None, Some(t)) => {
            if let Some(ref prev) = plan.previous_summary {
                format!("{prev}\n\n---\n\n**Turn Context (split turn):**\n\n{t}")
            } else {
                format!("**Turn Context (split turn):**\n\n{t}")
            }
        }
        (None, None) => plan.previous_summary.clone().unwrap_or_default(),
    };

    let mut formatted = format!("[Compaction Summary]\n\n{}", body.trim());
    if !plan.read_files.is_empty() {
        formatted.push_str(&format!(
            "\n\n<read-files>\n{}\n</read-files>",
            plan.read_files.join("\n")
        ));
    }
    if !plan.modified_files.is_empty() {
        formatted.push_str(&format!(
            "\n\n<modified-files>\n{}\n</modified-files>",
            plan.modified_files.join("\n")
        ));
    }

    Ok((combined_prompt, formatted, total_usage))
}

pub(crate) const MAX_CONCURRENT_TOOL_CALLS: usize = 10;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ToolCallBatch {
    Concurrent(Vec<usize>),
    Sequential(usize),
}

pub(crate) fn partition_tool_call_batches(
    concurrency_safe_flags: &[bool],
    max_concurrent: usize,
) -> Vec<ToolCallBatch> {
    let cap = max_concurrent.max(1);
    let mut batches = Vec::new();
    let mut current_concurrent: Vec<usize> = Vec::new();

    for (idx, &is_safe) in concurrency_safe_flags.iter().enumerate() {
        if is_safe {
            current_concurrent.push(idx);
            if current_concurrent.len() >= cap {
                batches.push(ToolCallBatch::Concurrent(std::mem::take(
                    &mut current_concurrent,
                )));
            }
        } else {
            if !current_concurrent.is_empty() {
                batches.push(ToolCallBatch::Concurrent(std::mem::take(
                    &mut current_concurrent,
                )));
            }
            batches.push(ToolCallBatch::Sequential(idx));
        }
    }

    if !current_concurrent.is_empty() {
        batches.push(ToolCallBatch::Concurrent(current_concurrent));
    }
    batches
}

enum PreparedToolCallKind {
    MissingTool,
    Ready {
        owner: String,
        call_req: ToolCallRequest,
        view_mode_placeholder: Option<String>,
    },
}

struct PreparedToolCall<'a> {
    call: &'a AgentFunctionCall,
    concurrency_safe: bool,
    kind: PreparedToolCallKind,
}

async fn prepare_tool_call<'a>(
    call: &'a AgentFunctionCall,
    active_tools: &[ToolEntry],
    hook_manager: &HookManager,
    iteration: usize,
) -> Result<PreparedToolCall<'a>, CoreError> {
    let Some(tool) = active_tools.iter().find(|t| t.definition.name == call.name) else {
        return Ok(PreparedToolCall {
            call,
            concurrency_safe: false,
            kind: PreparedToolCallKind::MissingTool,
        });
    };

    let view_mode_placeholder = tool.definition.view_mode_placeholder.clone();
    let owner = tool
        .owner
        .clone()
        .ok_or_else(|| CoreError::ToolError("Tool has no owner".into()))?;

    let arguments_val: serde_json::Value = serde_json::from_str(&call.arguments)
        .unwrap_or(serde_json::Value::Object(serde_json::Map::new()));

    let initial_req = ToolCallRequest {
        call_id: call.call_id.clone(),
        tool_id: tool.id.clone().unwrap_or_default(),
        name: call.name.clone(),
        arguments: arguments_val,
        concurrency_safe: Some(tool.definition.concurrency_safe),
    };

    let transformed = hook_manager
        .transform_validated(
            HOOK_TOOL_CALL_PREPARE,
            Some(iteration),
            serde_json::to_value(&initial_req)?,
            |_| Ok(()),
        )
        .await?;

    let call_req: ToolCallRequest =
        serde_json::from_value(transformed.payload).unwrap_or(initial_req);
    let concurrency_safe = call_req
        .concurrency_safe
        .unwrap_or(tool.definition.concurrency_safe);

    Ok(PreparedToolCall {
        call,
        concurrency_safe,
        kind: PreparedToolCallKind::Ready {
            owner,
            call_req,
            view_mode_placeholder,
        },
    })
}

async fn execute_prepared_tool_call(
    prepared: &PreparedToolCall<'_>,
    hook_manager: &HookManager,
    host: &dyn CoreHost,
    iteration: usize,
) -> Result<(Item, bool, Option<String>), CoreError> {
    let call = prepared.call;
    let (owner, call_req, view_mode_placeholder) = match &prepared.kind {
        PreparedToolCallKind::MissingTool => {
            let err_item = Item::FunctionCallOutput {
                id: None,
                call_id: call.call_id.clone(),
                output: ToolResult::err(format!("Tool not found: {}", call.name))
                    .output
                    .to_function_output(),
                status: None,
            };
            return Ok((err_item, false, None));
        }
        PreparedToolCallKind::Ready {
            owner,
            call_req,
            view_mode_placeholder,
        } => (
            owner.as_str(),
            call_req.clone(),
            view_mode_placeholder.clone(),
        ),
    };

    let perm_req_transformed = hook_manager
        .transform_validated(
            HOOK_PERMISSION_REQUIREMENTS,
            Some(iteration),
            serde_json::json!({
                "call_id": call_req.call_id,
                "tool_id": call_req.tool_id,
                "name": call_req.name,
                "arguments": call_req.arguments,
                "requirements": [],
            }),
            |_| Ok(()),
        )
        .await?;
    if let Some(reqs) = perm_req_transformed
        .payload
        .get("requirements")
        .and_then(|v| v.as_array())
    {
        for req_val in reqs {
            if let Ok(cap) = serde_json::from_value::<CapabilityRequest>(req_val.clone()) {
                if let PermissionOutcome::Denied { reason } =
                    host.check_permission(Some(owner), cap, None).await?
                {
                    let err_item = Item::FunctionCallOutput {
                        id: None,
                        call_id: call.call_id.clone(),
                        output: ToolResult::err(format!("Permission denied: {reason}"))
                            .output
                            .to_function_output(),
                        status: None,
                    };
                    return Ok((err_item, false, view_mode_placeholder));
                }
            }
        }
    }

    let action_result = hook_manager
        .action(
            HOOK_TOOLS_CALL,
            owner,
            Some(iteration),
            serde_json::to_value(call_req)?,
        )
        .await;

    let tool_result: ToolResult = match action_result {
        Ok(val) => serde_json::from_value(val).unwrap_or_else(|e| ToolResult::err(e.to_string())),
        Err(e) => ToolResult::err(e.to_string()),
    };

    let success = tool_result.success;

    let res_transformed = hook_manager
        .transform_validated(
            HOOK_TOOL_RESULT_PREPARE,
            Some(iteration),
            serde_json::to_value(&tool_result)?,
            |_| Ok(()),
        )
        .await?;

    let final_tool_res: ToolResult =
        serde_json::from_value(res_transformed.payload).unwrap_or(tool_result);

    let output_item = Item::FunctionCallOutput {
        id: None,
        call_id: call.call_id.clone(),
        output: final_tool_res.output.to_function_output(),
        status: None,
    };

    Ok((output_item, success, view_mode_placeholder))
}

pub fn add_usage(a: &Usage, b: &Usage) -> Usage {
    Usage {
        input_tokens: a.input_tokens + b.input_tokens,
        output_tokens: a.output_tokens + b.output_tokens,
        total_tokens: a.total_tokens + b.total_tokens,
        input_tokens_details: InputTokensDetails {
            cached_tokens: a.input_tokens_details.cached_tokens
                + b.input_tokens_details.cached_tokens,
        },
        output_tokens_details: OutputTokensDetails {
            reasoning_tokens: a.output_tokens_details.reasoning_tokens
                + b.output_tokens_details.reasoning_tokens,
        },
    }
}

fn expand_tilde_path(raw: &str, workspace_root: &Path) -> std::path::PathBuf {
    let trimmed = raw.trim();
    if trimmed == "~" || trimmed.starts_with("~/") {
        if let Ok(home) = std::env::var("HOME").or_else(|_| std::env::var("USERPROFILE")) {
            let tail = trimmed.strip_prefix("~/").unwrap_or("");
            if tail.is_empty() {
                return std::path::PathBuf::from(home);
            }
            return Path::new(&home).join(tail);
        }
    }
    let p = Path::new(trimmed);
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        workspace_root.join(p)
    }
}
