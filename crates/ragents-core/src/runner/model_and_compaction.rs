use super::tool_exec::add_usage;
use super::{AgentCore, AgentCoreStepResult};
use crate::context::ContextProjection;
use crate::error::CoreError;
use crate::hooks::*;
use crate::host::{CoreHost, CoreRunSpec};
use crate::model::{ModelBackend, ModelStreamDelta};
use openresponses_rust::{CreateResponseBody, Input, Item, Tool, Usage};
use ragents_protocol::{CompactionPlan, SessionEvent, TurnId};
use std::time::Instant;
use tokio_util::sync::CancellationToken;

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

pub(super) async fn execute_turn_model_call_with_tool_limit(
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

pub(super) fn rebuild_effective_tools(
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

pub(super) async fn apply_context_projection_hook(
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

pub(super) async fn execute_compaction_plan(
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

pub(super) const MAX_CONCURRENT_TOOL_CALLS: usize = 10;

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
