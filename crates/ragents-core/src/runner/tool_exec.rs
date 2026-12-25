use super::AgentFunctionCall;
use crate::error::CoreError;
use crate::hooks::*;
use crate::host::{CoreHost, PermissionOutcome};
use openresponses_rust::{InputTokensDetails, Item, OutputTokensDetails, Usage};
use ragents_protocol::CapabilityRequest;
use std::path::Path;

pub(super) enum PreparedToolCallKind {
    MissingTool,
    Ready {
        owner: String,
        call_req: ToolCallRequest,
        view_mode_placeholder: Option<String>,
    },
}

pub(super) struct PreparedToolCall<'a> {
    pub(super) call: &'a AgentFunctionCall,
    pub(super) concurrency_safe: bool,
    pub(super) kind: PreparedToolCallKind,
}

pub(super) async fn prepare_tool_call<'a>(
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

pub(super) async fn execute_prepared_tool_call(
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

pub(super) fn expand_tilde_path(raw: &str, workspace_root: &Path) -> std::path::PathBuf {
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
