mod helpers;
#[cfg(test)]
mod tests;

use helpers::{
    build_history_prompt, build_turn_prefix_prompt, compute_file_lists, estimate_json_value_bytes,
    extract_file_ops_from_items, find_cut_point, parse_previous_compaction_summary,
};
pub use helpers::{estimate_image_tokens_from_dimensions, estimate_item_tokens};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::Mutex;

wit_bindgen::generate!({
    path: "../../wit",
    world: "plugin",
});

const COMPACTION_SUMMARY_PREFIX: &str = "[Compaction Summary]";
const TOOL_RESULT_MAX_CHARS: usize = 2000;
const MAX_TRACKED_FILES_PER_LIST: usize = 60;
pub(crate) const DEFAULT_UNKNOWN_IMAGE_TOKENS: u64 = 1_600;

const SUMMARIZATION_SYSTEM_PROMPT: &str = "You are a context summarization assistant. Your task is to read a conversation between a user and an AI coding assistant, then produce a structured summary following the exact format specified. Do NOT continue the conversation. Do NOT respond to any questions in the conversation. ONLY output the structured summary.";

const SUMMARIZATION_PROMPT: &str = "The messages above are a conversation to summarize. Create a structured context checkpoint summary that another LLM will use to continue the work.\n\nUse this exact structure:\n\n## Goal\n[What is the user trying to accomplish? Can be multiple items if the session covers different tasks.]\n\n## Constraints & Preferences\n- [Any constraints, preferences, or requirements mentioned by user]\n- [Or \"(none)\" if none were mentioned]\n\n## Progress\n### Done\n- [x] [Completed tasks/changes]\n\n### In Progress\n- [ ] [Current work]\n\n### Blocked\n- [Issues preventing progress, if any]\n\n## Key Decisions\n- **[Decision]**: [Brief rationale]\n\n## Next Steps\n1. [Ordered list of what should happen next]\n\n## Critical Context\n- [Any data, examples, or references needed to continue]\n- [Or \"(none)\" if not applicable]\n\nKeep each section concise (total summary under ~2,000 words). Preserve exact file paths, function names, and error messages.";

const UPDATE_SUMMARIZATION_PROMPT: &str = "The messages above are NEW conversation messages to incorporate into the existing summary provided in <previous-summary> tags.\n\nUpdate the existing structured summary with new information. RULES:\n- PRESERVE active goals, constraints, key architectural decisions, and critical context from the previous summary\n- ADD new progress, decisions, and context from the new messages\n- UPDATE the Progress section: move items from \"In Progress\" to \"Done\" when completed\n- CONSOLIDATE older \"Done\" items into concise high-level milestones and PRUNE obsolete/superseded details so the summary stays compact (under ~2,000 words total) and does NOT grow unboundedly across multiple compactions\n- UPDATE \"Next Steps\" based on what was accomplished\n- PRESERVE exact file paths, function names, and error messages relevant to ongoing work\n\nUse this exact structure:\n\n## Goal\n[Preserve active goals, add new ones if the task expanded]\n\n## Constraints & Preferences\n- [Preserve existing, add new ones discovered]\n\n## Progress\n### Done\n- [x] [Consolidated completed milestones and newly completed items]\n\n### In Progress\n- [ ] [Current work - update based on progress]\n\n### Blocked\n- [Current blockers - remove if resolved]\n\n## Key Decisions\n- **[Decision]**: [Brief rationale] (keep active decisions, prune superseded ones)\n\n## Next Steps\n1. [Update based on current state]\n\n## Critical Context\n- [Preserve important context, add new if needed]\n\nKeep each section concise (under ~2,000 words total). Preserve exact file paths, function names, and error messages.";

pub(crate) const TURN_PREFIX_SUMMARIZATION_PROMPT: &str = "This is the early part of a turn that was too large to keep. The (more recent)Suffix of this turn is retained in the conversation.\n\nSummarize this prefix to provide context for the retained suffix:\n\n## Original Request\n[What did the user ask for in this turn?]\n\n## Early Progress\n- [Key decisions and work done in the prefix]\n\n## Context for Suffix\n- [Information needed to understand the retained recent messages]\n\nBe concise. Preserve exact file paths, function names, and error messages.";

#[derive(Debug, Clone, Deserialize)]
struct CompactionConfig {
    #[serde(default = "default_true")]
    enabled: bool,
    #[serde(default = "default_trigger_tokens")]
    trigger_tokens: u64,
    #[serde(default = "default_keep_recent_tokens")]
    keep_recent_tokens: u64,
    #[serde(default = "default_trigger_bytes")]
    trigger_bytes: u64,
    #[serde(default = "default_keep_recent_bytes")]
    keep_recent_bytes: u64,
    #[serde(default = "default_reserve_tokens")]
    #[allow(dead_code)]
    reserve_tokens: u64,
    #[serde(default)]
    custom_instructions: Option<String>,
}

fn default_true() -> bool {
    true
}

fn default_trigger_tokens() -> u64 {
    64_000
}

fn default_keep_recent_tokens() -> u64 {
    20_000
}

fn default_trigger_bytes() -> u64 {
    64 * 1024 * 1024
}

fn default_keep_recent_bytes() -> u64 {
    16 * 1024 * 1024
}

fn default_reserve_tokens() -> u64 {
    8_192
}

impl Default for CompactionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            trigger_tokens: default_trigger_tokens(),
            keep_recent_tokens: default_keep_recent_tokens(),
            trigger_bytes: default_trigger_bytes(),
            keep_recent_bytes: default_keep_recent_bytes(),
            reserve_tokens: default_reserve_tokens(),
            custom_instructions: None,
        }
    }
}

#[derive(Debug, Default)]
struct CompactionRuntimeState {
    config: CompactionConfig,
    last_observed_input_tokens: Option<u64>,
    last_observed_item_count: usize,
    last_prepared_item_count: usize,
}

static STATE: Mutex<Option<CompactionRuntimeState>> = Mutex::new(None);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CompactionPlan {
    summarized_through_pos: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    kept_from_pos: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    kept_through_pos: Option<u64>,
    tokens_before: u64,
    system_prompt: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    history_prompt: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    turn_prefix_prompt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    previous_summary: Option<String>,
    #[serde(default)]
    read_files: Vec<String>,
    #[serde(default)]
    modified_files: Vec<String>,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct FileOps {
    read: BTreeSet<String>,
    written: BTreeSet<String>,
    edited: BTreeSet<String>,
}

pub(crate) struct CutPointResult {
    first_kept_index: usize,
    turn_start_index: Option<usize>,
    is_split_turn: bool,
}

pub(crate) struct CompactionExtension;

#[derive(Serialize)]
struct Metadata<'a> {
    id: &'a str,
    version: &'a str,
    subscriptions: Vec<Subscription<'a>>,
}

#[derive(Serialize)]
struct Subscription<'a> {
    hook: &'a str,
    kind: &'a str,
    priority: i32,
    failure: &'a str,
}

#[derive(Deserialize)]
struct HookRequest {
    hook: String,
    payload: Value,
}

impl exports::ragent::extension::lifecycle::Guest for CompactionExtension {
    fn metadata() -> String {
        serde_json::to_string(&Metadata {
            id: "compaction",
            version: env!("CARGO_PKG_VERSION"),
            subscriptions: vec![
                Subscription {
                    hook: "model.response.observe",
                    kind: "observer",
                    priority: 50,
                    failure: "ignore",
                },
                Subscription {
                    hook: "context.project.prepare",
                    kind: "transform",
                    priority: 10,
                    failure: "abort",
                },
            ],
        })
        .unwrap_or_default()
    }

    fn initialize(config_json: String) -> Result<(), String> {
        let cfg = if config_json.trim().is_empty() || config_json.trim() == "null" {
            CompactionConfig::default()
        } else {
            serde_json::from_str::<CompactionConfig>(&config_json).unwrap_or_default()
        };
        let mut guard = STATE.lock().map_err(|e| e.to_string())?;
        *guard = Some(CompactionRuntimeState {
            config: cfg,
            last_observed_input_tokens: None,
            last_observed_item_count: 0,
            last_prepared_item_count: 0,
        });
        Ok(())
    }

    fn invoke(request_json: String) -> Result<String, String> {
        let invocation: HookRequest =
            serde_json::from_str(&request_json).map_err(|e| e.to_string())?;
        match invocation.hook.as_str() {
            "model.response.observe" => {
                let usage_val = invocation.payload.get("usage");
                let observed_tokens = usage_val
                    .and_then(|u| u.get("input_tokens"))
                    .and_then(Value::as_u64)
                    .or_else(|| {
                        usage_val
                            .and_then(|u| u.get("total_tokens"))
                            .and_then(Value::as_u64)
                    });
                if let Some(tokens) = observed_tokens {
                    if let Ok(mut guard) = STATE.lock() {
                        if let Some(ref mut st) = *guard {
                            let observed_count = invocation
                                .payload
                                .get("input_item_count")
                                .and_then(Value::as_u64)
                                .map(|n| n as usize)
                                .unwrap_or(st.last_prepared_item_count);
                            st.last_observed_input_tokens = Some(tokens);
                            st.last_observed_item_count = observed_count;
                        }
                    }
                }
                Ok(json!({ "action": "unchanged" }).to_string())
            }
            "context.project.prepare" => {
                let items: Vec<Value> = match serde_json::from_value(invocation.payload) {
                    Ok(v) => v,
                    Err(_) => return Ok(json!({ "action": "unchanged" }).to_string()),
                };

                let mut guard = match STATE.lock() {
                    Ok(g) => g,
                    Err(_) => return Ok(json!({ "action": "unchanged" }).to_string()),
                };
                let Some(ref mut st) = *guard else {
                    return Ok(json!({ "action": "unchanged" }).to_string());
                };

                if !st.config.enabled || items.len() < 3 {
                    return Ok(json!({ "action": "unchanged" }).to_string());
                }

                st.last_prepared_item_count = items.len();
                let estimated_all: u64 = items.iter().map(estimate_item_tokens).sum();
                let tokens_before = match st.last_observed_input_tokens {
                    Some(obs) if items.len() >= st.last_observed_item_count => {
                        let trailing: u64 = items[st.last_observed_item_count..]
                            .iter()
                            .map(estimate_item_tokens)
                            .sum();
                        (obs + trailing).max(estimated_all)
                    }
                    _ => estimated_all,
                };
                let bytes_before: u64 = items.iter().map(estimate_json_value_bytes).sum();

                let token_triggered =
                    st.config.trigger_tokens > 0 && tokens_before >= st.config.trigger_tokens;
                let byte_triggered =
                    st.config.trigger_bytes > 0 && bytes_before >= st.config.trigger_bytes;
                if !token_triggered && !byte_triggered {
                    return Ok(json!({ "action": "unchanged" }).to_string());
                }

                // Detect if `items[0]` is a previous compaction summary from an earlier generation
                let (start_index, previous_summary, mut file_ops) =
                    match parse_previous_compaction_summary(&items[0]) {
                        Some((prev_sum, prev_ops)) => (1usize, Some(prev_sum), prev_ops),
                        None => (0usize, None, FileOps::default()),
                    };

                if items.len() <= start_index + 1 {
                    return Ok(json!({ "action": "unchanged" }).to_string());
                }

                // Ensure `keep_recent_*` is strictly less than `trigger_*` so custom small thresholds work seamlessly
                let effective_keep_recent = if st.config.trigger_tokens > 0 {
                    st.config
                        .keep_recent_tokens
                        .min((st.config.trigger_tokens / 2).max(1))
                } else {
                    st.config.keep_recent_tokens
                };
                let effective_keep_recent_bytes = if st.config.trigger_bytes > 0 {
                    st.config
                        .keep_recent_bytes
                        .min((st.config.trigger_bytes / 2).max(1))
                } else {
                    st.config.keep_recent_bytes
                };

                let cut_point = find_cut_point(
                    &items,
                    start_index,
                    items.len(),
                    effective_keep_recent,
                    effective_keep_recent_bytes,
                );

                // If `first_kept_index <= start_index` and not a split turn, there are no older items to summarize
                if cut_point.first_kept_index <= start_index && !cut_point.is_split_turn {
                    return Ok(json!({ "action": "unchanged" }).to_string());
                }

                let history_end = if cut_point.is_split_turn {
                    cut_point
                        .turn_start_index
                        .unwrap_or(cut_point.first_kept_index)
                } else {
                    cut_point.first_kept_index
                };

                let messages_to_summarize = &items[start_index..history_end];
                let turn_prefix_messages = if cut_point.is_split_turn {
                    &items[history_end..cut_point.first_kept_index]
                } else {
                    &[][..]
                };

                if messages_to_summarize.is_empty() && turn_prefix_messages.is_empty() {
                    return Ok(json!({ "action": "unchanged" }).to_string());
                }

                extract_file_ops_from_items(
                    &items[start_index..cut_point.first_kept_index],
                    &mut file_ops,
                );
                let (read_files, modified_files) = compute_file_lists(&file_ops);

                let history_prompt = build_history_prompt(
                    messages_to_summarize,
                    previous_summary.as_deref(),
                    st.config.custom_instructions.as_deref(),
                );
                let turn_prefix_prompt = build_turn_prefix_prompt(turn_prefix_messages);

                if history_prompt.is_none() && turn_prefix_prompt.is_none() {
                    return Ok(json!({ "action": "unchanged" }).to_string());
                }

                let summarized_through_pos = (cut_point.first_kept_index.saturating_sub(1)) as u64;
                let (kept_from_pos, kept_through_pos) = if cut_point.first_kept_index < items.len()
                {
                    (
                        Some(cut_point.first_kept_index as u64),
                        Some((items.len() - 1) as u64),
                    )
                } else {
                    (None, None)
                };

                let plan = CompactionPlan {
                    summarized_through_pos,
                    kept_from_pos,
                    kept_through_pos,
                    tokens_before,
                    system_prompt: SUMMARIZATION_SYSTEM_PROMPT.to_string(),
                    history_prompt,
                    turn_prefix_prompt,
                    previous_summary,
                    read_files,
                    modified_files,
                };

                Ok(json!({
                    "action": "stop",
                    "payload": plan,
                    "reason": "context_compaction_triggered"
                })
                .to_string())
            }
            _ => Ok(json!({ "action": "unchanged" }).to_string()),
        }
    }

    fn shutdown() {}
}

export!(CompactionExtension);
