mod model_and_compaction;
mod react_loop;
mod tool_exec;

pub(crate) use model_and_compaction::forward_coalesced_stream_deltas;
#[cfg(test)]
pub(crate) use model_and_compaction::{
    partition_tool_call_batches, resolve_context_projection_outcome,
    validate_context_projection_payload, ContextProjectionOutcome, ToolCallBatch,
};
pub use tool_exec::add_usage;

use crate::context::ContextProjection;
use crate::error::CoreError;
use crate::hooks::*;
use crate::host::{CoreExecutor, CoreHost, CoreRunSpec, CoreRunSummary, ModelEndpointConfig};
use crate::model::{ModelBackend, ModelStreamCallback, ModelStreamDelta};
use crate::sandbox::SandboxState;
use async_trait::async_trait;
use openresponses_rust::{
    CreateResponseBody, Item, MessageContent, ReasoningConfig, ResponseResource, ResponseStatus,
    Tool, ToolChoiceParam, Usage,
};
use ragents_protocol::TurnId;
use react_loop::run_react_loop;
use std::path::Path;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use tool_exec::expand_tilde_path;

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
