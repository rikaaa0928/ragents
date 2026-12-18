use base64::Engine;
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
const DEFAULT_UNKNOWN_IMAGE_TOKENS: u64 = 1_600;

const SUMMARIZATION_SYSTEM_PROMPT: &str = "You are a context summarization assistant. Your task is to read a conversation between a user and an AI coding assistant, then produce a structured summary following the exact format specified. Do NOT continue the conversation. Do NOT respond to any questions in the conversation. ONLY output the structured summary.";

const SUMMARIZATION_PROMPT: &str = "The messages above are a conversation to summarize. Create a structured context checkpoint summary that another LLM will use to continue the work.\n\nUse this exact structure:\n\n## Goal\n[What is the user trying to accomplish? Can be multiple items if the session covers different tasks.]\n\n## Constraints & Preferences\n- [Any constraints, preferences, or requirements mentioned by user]\n- [Or \"(none)\" if none were mentioned]\n\n## Progress\n### Done\n- [x] [Completed tasks/changes]\n\n### In Progress\n- [ ] [Current work]\n\n### Blocked\n- [Issues preventing progress, if any]\n\n## Key Decisions\n- **[Decision]**: [Brief rationale]\n\n## Next Steps\n1. [Ordered list of what should happen next]\n\n## Critical Context\n- [Any data, examples, or references needed to continue]\n- [Or \"(none)\" if not applicable]\n\nKeep each section concise (total summary under ~2,000 words). Preserve exact file paths, function names, and error messages.";

const UPDATE_SUMMARIZATION_PROMPT: &str = "The messages above are NEW conversation messages to incorporate into the existing summary provided in <previous-summary> tags.\n\nUpdate the existing structured summary with new information. RULES:\n- PRESERVE active goals, constraints, key architectural decisions, and critical context from the previous summary\n- ADD new progress, decisions, and context from the new messages\n- UPDATE the Progress section: move items from \"In Progress\" to \"Done\" when completed\n- CONSOLIDATE older \"Done\" items into concise high-level milestones and PRUNE obsolete/superseded details so the summary stays compact (under ~2,000 words total) and does NOT grow unboundedly across multiple compactions\n- UPDATE \"Next Steps\" based on what was accomplished\n- PRESERVE exact file paths, function names, and error messages relevant to ongoing work\n\nUse this exact structure:\n\n## Goal\n[Preserve active goals, add new ones if the task expanded]\n\n## Constraints & Preferences\n- [Preserve existing, add new ones discovered]\n\n## Progress\n### Done\n- [x] [Consolidated completed milestones and newly completed items]\n\n### In Progress\n- [ ] [Current work - update based on progress]\n\n### Blocked\n- [Current blockers - remove if resolved]\n\n## Key Decisions\n- **[Decision]**: [Brief rationale] (keep active decisions, prune superseded ones)\n\n## Next Steps\n1. [Update based on current state]\n\n## Critical Context\n- [Preserve important context, add new if needed]\n\nKeep each section concise (under ~2,000 words total). Preserve exact file paths, function names, and error messages.";

const TURN_PREFIX_SUMMARIZATION_PROMPT: &str = "This is the early part of a turn that was too large to keep. The (more recent)Suffix of this turn is retained in the conversation.\n\nSummarize this prefix to provide context for the retained suffix:\n\n## Original Request\n[What did the user ask for in this turn?]\n\n## Early Progress\n- [Key decisions and work done in the prefix]\n\n## Context for Suffix\n- [Information needed to understand the retained recent messages]\n\nBe concise. Preserve exact file paths, function names, and error messages.";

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
struct FileOps {
    read: BTreeSet<String>,
    written: BTreeSet<String>,
    edited: BTreeSet<String>,
}

struct CutPointResult {
    first_kept_index: usize,
    turn_start_index: Option<usize>,
    is_split_turn: bool,
}

pub fn estimate_image_tokens_from_dimensions(width: u32, height: u32) -> u64 {
    if width == 0 || height == 0 {
        return DEFAULT_UNKNOWN_IMAGE_TOKENS;
    }

    // 1. OpenAI High-Detail tile model: fit 2048x2048, scale shortest side <= 768, 512x512 tiles
    let (mut ow, mut oh) = (width as f64, height as f64);
    let max_side = ow.max(oh);
    if max_side > 2048.0 {
        let scale = 2048.0 / max_side;
        ow *= scale;
        oh *= scale;
    }
    let min_side = ow.min(oh);
    if min_side > 768.0 {
        let scale = 768.0 / min_side;
        ow *= scale;
        oh *= scale;
    }
    let tiles_x = (ow / 512.0).ceil().max(1.0) as u64;
    let tiles_y = (oh / 512.0).ceil().max(1.0) as u64;
    let openai_tokens = 85 + 170 * tiles_x * tiles_y;

    // 2. Anthropic Claude 28px patch model (capped at 4784 high-res ceiling)
    let patch_x = (width as u64).div_ceil(28).max(1);
    let patch_y = (height as u64).div_ceil(28).max(1);
    let claude_tokens = (patch_x * patch_y).min(4_784);

    // 3. Google Gemini 768x768 tile model (<=384px both sides -> 258; else 258 per 768x768 tile)
    let gemini_tokens = if width <= 384 && height <= 384 {
        258
    } else {
        let gx = (width as u64).div_ceil(768).max(1);
        let gy = (height as u64).div_ceil(768).max(1);
        258 * gx * gy
    };

    openai_tokens.max(claude_tokens).max(gemini_tokens)
}

fn estimate_json_value_bytes(val: &Value) -> u64 {
    match val {
        Value::Null => 4,
        Value::Bool(b) => {
            if *b {
                4
            } else {
                5
            }
        }
        Value::Number(_) => 8,
        Value::String(s) => s.len() as u64 + 2,
        Value::Array(arr) => {
            2 + arr.iter().map(estimate_json_value_bytes).sum::<u64>()
                + arr.len().saturating_sub(1) as u64
        }
        Value::Object(map) => {
            2 + map
                .iter()
                .map(|(k, v)| k.len() as u64 + 3 + estimate_json_value_bytes(v))
                .sum::<u64>()
                + map.len().saturating_sub(1) as u64
        }
    }
}

fn estimate_image_block_tokens(block: &Value) -> u64 {
    const HEADER_PREFIX_B64_CHARS: usize = 87_384; // 65,538 decoded bytes (multiple of 4)
    if let Some(url) = block.get("image_url").and_then(Value::as_str) {
        if let Some((_header, b64)) = url
            .strip_prefix("data:")
            .and_then(|rest| rest.split_once(";base64,"))
        {
            let trimmed = b64.trim();
            if trimmed.len() > HEADER_PREFIX_B64_CHARS && trimmed.is_ascii() {
                if let Ok(prefix) = base64::engine::general_purpose::STANDARD
                    .decode(&trimmed[..HEADER_PREFIX_B64_CHARS])
                {
                    if let Ok(dim) = imagesize::blob_size(&prefix) {
                        return estimate_image_tokens_from_dimensions(
                            dim.width as u32,
                            dim.height as u32,
                        );
                    }
                }
            }
            if let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(trimmed) {
                if let Ok(dim) = imagesize::blob_size(&bytes) {
                    return estimate_image_tokens_from_dimensions(
                        dim.width as u32,
                        dim.height as u32,
                    );
                }
            }
        }
    }
    DEFAULT_UNKNOWN_IMAGE_TOKENS
}

pub fn estimate_item_tokens(item: &Value) -> u64 {
    let mut chars: usize = 0;
    let mut image_tokens: u64 = 0;
    match item.get("type").and_then(Value::as_str).unwrap_or("") {
        "message" => {
            if let Some(arr) = item.get("content").and_then(Value::as_array) {
                for block in arr {
                    match block.get("type").and_then(Value::as_str).unwrap_or("") {
                        "input_text" | "output_text" | "plain_text" | "summary_text" => {
                            if let Some(t) = block.get("text").and_then(Value::as_str) {
                                chars += t.len();
                            }
                        }
                        "refusal" => {
                            if let Some(r) = block.get("refusal").and_then(Value::as_str) {
                                chars += r.len();
                            }
                        }
                        "input_image" => {
                            image_tokens += estimate_image_block_tokens(block);
                        }
                        _ => {}
                    }
                }
            }
        }
        "reasoning" => {
            for field in ["summary", "content"] {
                if let Some(arr) = item.get(field).and_then(Value::as_array) {
                    for block in arr {
                        if let Some(t) = block.get("text").and_then(Value::as_str) {
                            chars += t.len();
                        }
                    }
                }
            }
        }
        "function_call" => {
            chars += item
                .get("name")
                .and_then(Value::as_str)
                .map(str::len)
                .unwrap_or(0);
            chars += item
                .get("arguments")
                .and_then(Value::as_str)
                .map(str::len)
                .unwrap_or(0);
        }
        "function_call_output" => match item.get("output") {
            Some(Value::String(s)) => chars += s.len(),
            Some(Value::Array(arr)) => {
                for block in arr {
                    match block.get("type").and_then(Value::as_str).unwrap_or("") {
                        "input_image" => {
                            image_tokens += estimate_image_block_tokens(block);
                        }
                        _ => {
                            if let Some(t) = block.get("text").and_then(Value::as_str) {
                                chars += t.len();
                            }
                        }
                    }
                }
            }
            _ => {}
        },
        _ => {}
    }
    (chars as u64).div_ceil(4) + image_tokens
}

fn extract_message_text(item: &Value) -> String {
    let mut out = String::new();
    if let Some(arr) = item.get("content").and_then(Value::as_array) {
        for block in arr {
            if let Some(t) = block.get("text").and_then(Value::as_str) {
                out.push_str(t);
            } else if let Some(r) = block.get("refusal").and_then(Value::as_str) {
                out.push_str(r);
            }
        }
    }
    out
}

fn is_user_message(item: &Value) -> bool {
    item.get("type").and_then(Value::as_str) == Some("message")
        && item.get("role").and_then(Value::as_str) == Some("user")
}

fn is_valid_cut_point(items: &[Value], index: usize, start_index: usize) -> bool {
    let item = &items[index];
    let item_type = item.get("type").and_then(Value::as_str).unwrap_or("");
    match item_type {
        "message" => {
            let role = item.get("role").and_then(Value::as_str).unwrap_or("");
            if role == "user" || role == "system" || role == "developer" {
                return true;
            }
            // Assistant message is a valid cut point if it starts a new assistant step
            if index <= start_index {
                return true;
            }
            let prev = &items[index - 1];
            let prev_type = prev.get("type").and_then(Value::as_str).unwrap_or("");
            prev_type == "function_call_output" || is_user_message(prev)
        }
        "reasoning" | "function_call" => {
            // Valid cut point only at the start of an assistant step (never in the middle of parallel function_calls)
            if index <= start_index {
                return true;
            }
            let prev = &items[index - 1];
            let prev_type = prev.get("type").and_then(Value::as_str).unwrap_or("");
            prev_type == "function_call_output" || is_user_message(prev)
        }
        _ => false,
    }
}

fn parse_previous_compaction_summary(item: &Value) -> Option<(String, FileOps)> {
    if item.get("type").and_then(Value::as_str) != Some("message") {
        return None;
    }
    let raw = extract_message_text(item);
    let trimmed = raw.trim();
    if !trimmed.starts_with(COMPACTION_SUMMARY_PREFIX) {
        return None;
    }

    let mut body = trimmed[COMPACTION_SUMMARY_PREFIX.len()..]
        .trim()
        .to_string();
    let mut ops = FileOps::default();

    if let Some((before, after)) = extract_xml_tag(&body, "modified-files") {
        for line in after.lines().map(str::trim).filter(|l| !l.is_empty()) {
            ops.edited.insert(line.to_string());
        }
        body = before;
    }
    if let Some((before, after)) = extract_xml_tag(&body, "read-files") {
        for line in after.lines().map(str::trim).filter(|l| !l.is_empty()) {
            ops.read.insert(line.to_string());
        }
        body = before;
    }

    Some((body.trim().to_string(), ops))
}

fn extract_xml_tag(text: &str, tag: &str) -> Option<(String, String)> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = text.rfind(&open)?;
    let end = text[start..].find(&close)? + start;
    let inner = text[start + open.len()..end].trim().to_string();
    let mut remaining = String::new();
    remaining.push_str(text[..start].trim_end());
    let tail = text[end + close.len()..].trim();
    if !tail.is_empty() {
        remaining.push('\n');
        remaining.push_str(tail);
    }
    Some((remaining, inner))
}

fn find_turn_start_index(items: &[Value], entry_index: usize, start_index: usize) -> Option<usize> {
    (start_index..=entry_index)
        .rev()
        .find(|&i| is_user_message(&items[i]))
}

fn find_cut_point(
    items: &[Value],
    start_index: usize,
    end_index: usize,
    keep_recent_tokens: u64,
    keep_recent_bytes: u64,
) -> CutPointResult {
    let mut cut_points = Vec::new();
    for i in start_index..end_index {
        if is_valid_cut_point(items, i, start_index) {
            cut_points.push(i);
        }
    }
    if cut_points.is_empty() {
        return CutPointResult {
            first_kept_index: start_index,
            turn_start_index: None,
            is_split_turn: false,
        };
    }

    let mut accumulated_tokens = 0u64;
    let mut accumulated_bytes = 0u64;
    let mut cut_index = cut_points[0];

    for i in (start_index..end_index).rev() {
        accumulated_tokens += estimate_item_tokens(&items[i]);
        accumulated_bytes += estimate_json_value_bytes(&items[i]);
        if let Some(&cp) = cut_points.iter().rev().find(|&&idx| idx <= i) {
            cut_index = cp;
        }
        if (keep_recent_tokens > 0 && accumulated_tokens >= keep_recent_tokens)
            || (keep_recent_bytes > 0 && accumulated_bytes >= keep_recent_bytes)
        {
            break;
        }
    }

    let is_user = is_user_message(&items[cut_index]);
    let turn_start_index = if is_user {
        None
    } else {
        find_turn_start_index(items, cut_index, start_index)
    };

    CutPointResult {
        first_kept_index: cut_index,
        turn_start_index,
        is_split_turn: !is_user && turn_start_index.is_some(),
    }
}

fn extract_file_ops_from_items(items: &[Value], ops: &mut FileOps) {
    for item in items {
        if item.get("type").and_then(Value::as_str) == Some("function_call") {
            let name = item.get("name").and_then(Value::as_str).unwrap_or("");
            let args_str = item
                .get("arguments")
                .and_then(Value::as_str)
                .unwrap_or("{}");
            if let Ok(args) = serde_json::from_str::<Value>(args_str) {
                if let Some(path) = args.get("path").and_then(Value::as_str) {
                    match name {
                        "read" => {
                            ops.read.insert(path.to_string());
                        }
                        "write" => {
                            ops.written.insert(path.to_string());
                        }
                        "edit" => {
                            ops.edited.insert(path.to_string());
                        }
                        _ => {}
                    }
                }
            }
        }
    }
}

fn compute_file_lists(ops: &FileOps) -> (Vec<String>, Vec<String>) {
    let modified_set: BTreeSet<String> = ops.edited.union(&ops.written).cloned().collect();
    let read_only: Vec<String> = ops
        .read
        .iter()
        .filter(|p| !modified_set.contains(*p))
        .take(MAX_TRACKED_FILES_PER_LIST)
        .cloned()
        .collect();
    let modified: Vec<String> = modified_set
        .into_iter()
        .take(MAX_TRACKED_FILES_PER_LIST)
        .collect();
    (read_only, modified)
}

fn truncate_for_summary(text: &str, max_chars: usize) -> String {
    if text.len() <= max_chars {
        return text.to_string();
    }
    let truncated = &text[..text.floor_char_boundary(max_chars)];
    let remaining = text.len().saturating_sub(truncated.len());
    format!("{truncated}\n... [{remaining} more chars truncated]")
}

fn serialize_conversation(items: &[Value]) -> String {
    let mut parts = Vec::new();
    for item in items {
        match item.get("type").and_then(Value::as_str).unwrap_or("") {
            "message" => {
                let role = item.get("role").and_then(Value::as_str).unwrap_or("user");
                let mut text = extract_message_text(item);
                let img_count = item
                    .get("content")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter(|b| {
                                b.get("type").and_then(Value::as_str) == Some("input_image")
                            })
                            .count()
                    })
                    .unwrap_or(0);
                if img_count > 0 {
                    if !text.is_empty() {
                        text.push('\n');
                    }
                    text.push_str(&format!("[{img_count} image attachment(s)]"));
                }
                if !text.is_empty() {
                    let label = match role {
                        "user" => "[User]",
                        "assistant" => "[Assistant]",
                        "system" | "developer" => "[System]",
                        _ => "[Message]",
                    };
                    parts.push(format!("{label}: {text}"));
                }
            }
            "reasoning" => {
                let mut thinking = String::new();
                for field in ["summary", "content"] {
                    if let Some(arr) = item.get(field).and_then(Value::as_array) {
                        for block in arr {
                            if let Some(t) = block.get("text").and_then(Value::as_str) {
                                thinking.push_str(t);
                            }
                        }
                    }
                }
                if !thinking.is_empty() {
                    parts.push(format!("[Assistant thinking]: {thinking}"));
                }
            }
            "function_call" => {
                let name = item.get("name").and_then(Value::as_str).unwrap_or("tool");
                let args = item
                    .get("arguments")
                    .and_then(Value::as_str)
                    .unwrap_or("{}");
                parts.push(format!("[Assistant tool calls]: {name}({args})"));
            }
            "function_call_output" => {
                let raw = match item.get("output") {
                    Some(Value::String(s)) => s.clone(),
                    Some(Value::Array(arr)) => {
                        let mut text = arr
                            .iter()
                            .filter_map(|b| b.get("text").and_then(Value::as_str))
                            .collect::<Vec<_>>()
                            .join("\n");
                        let img_count = arr
                            .iter()
                            .filter(|b| {
                                b.get("type").and_then(Value::as_str) == Some("input_image")
                            })
                            .count();
                        if img_count > 0 {
                            if !text.is_empty() {
                                text.push('\n');
                            }
                            text.push_str(&format!("[{img_count} image attachment(s)]"));
                        }
                        text
                    }
                    _ => String::new(),
                };
                if !raw.is_empty() {
                    parts.push(format!(
                        "[Tool result]: {}",
                        truncate_for_summary(&raw, TOOL_RESULT_MAX_CHARS)
                    ));
                }
            }
            _ => {}
        }
    }
    parts.join("\n\n")
}

fn build_history_prompt(
    messages: &[Value],
    previous_summary: Option<&str>,
    custom_instructions: Option<&str>,
) -> Option<String> {
    if messages.is_empty() {
        return None;
    }
    let conversation_text = serialize_conversation(messages);
    if conversation_text.trim().is_empty() {
        return None;
    }
    let mut base_prompt = if previous_summary.is_some() {
        UPDATE_SUMMARIZATION_PROMPT.to_string()
    } else {
        SUMMARIZATION_PROMPT.to_string()
    };
    if let Some(custom) = custom_instructions.filter(|s| !s.trim().is_empty()) {
        base_prompt.push_str(&format!("\n\nAdditional focus: {custom}"));
    }

    let mut prompt = format!("<conversation>\n{conversation_text}\n</conversation>\n\n");
    if let Some(prev) = previous_summary.filter(|s| !s.trim().is_empty()) {
        prompt.push_str(&format!(
            "<previous-summary>\n{prev}\n</previous-summary>\n\n"
        ));
    }
    prompt.push_str(&base_prompt);
    Some(prompt)
}

fn build_turn_prefix_prompt(messages: &[Value]) -> Option<String> {
    if messages.is_empty() {
        return None;
    }
    let conversation_text = serialize_conversation(messages);
    if conversation_text.trim().is_empty() {
        return None;
    }
    Some(format!(
        "<conversation>\n{conversation_text}\n</conversation>\n\n{TURN_PREFIX_SUMMARIZATION_PROMPT}"
    ))
}

struct CompactionExtension;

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

#[cfg(test)]
mod tests {
    use super::*;
    use exports::ragent::extension::lifecycle::Guest;

    fn fake_png_with_dimensions(w: u32, h: u32) -> String {
        // Minimal PNG signature + IHDR chunk (enough for imagesize::blob_size)
        let mut bytes = Vec::with_capacity(24);
        bytes.extend_from_slice(b"\x89PNG\r\n\x1a\n");
        bytes.extend_from_slice(&13u32.to_be_bytes());
        bytes.extend_from_slice(b"IHDR");
        bytes.extend_from_slice(&w.to_be_bytes());
        bytes.extend_from_slice(&h.to_be_bytes());
        bytes.extend_from_slice(&[8, 2, 0, 0, 0, 0, 0, 0, 0]);
        format!(
            "data:image/png;base64,{}",
            base64::engine::general_purpose::STANDARD.encode(&bytes)
        )
    }

    #[test]
    fn test_image_token_estimation_and_serialization() {
        assert_eq!(estimate_image_tokens_from_dimensions(0, 0), 1600);
        assert_eq!(estimate_image_tokens_from_dimensions(384, 384), 258);
        assert_eq!(estimate_image_tokens_from_dimensions(1280, 720), 1196);
        assert_eq!(estimate_image_tokens_from_dimensions(2048, 2048), 4784);
        assert_eq!(estimate_image_tokens_from_dimensions(4000, 3000), 6192);

        let url_1280 = fake_png_with_dimensions(1280, 720);
        let msg_item = json!({
            "type": "message",
            "role": "user",
            "content": [
                { "type": "input_text", "text": "inspect this" },
                { "type": "input_image", "image_url": url_1280 }
            ]
        });
        assert_eq!(estimate_item_tokens(&msg_item), 3 + 1196);

        let tool_out_item = json!({
            "type": "function_call_output",
            "call_id": "call_v1",
            "output": [
                { "type": "input_text", "text": "Image Metadata: 1280x720" },
                { "type": "input_image", "image_url": url_1280 }
            ]
        });
        assert_eq!(estimate_item_tokens(&tool_out_item), 6 + 1196);

        let serialized = serialize_conversation(&[msg_item, tool_out_item]);
        assert!(serialized.contains("[User]: inspect this\n[1 image attachment(s)]"));
        assert!(
            serialized.contains("[Tool result]: Image Metadata: 1280x720\n[1 image attachment(s)]")
        );

        let mut ops = FileOps::default();
        extract_file_ops_from_items(
            &[
                json!({"type": "function_call", "name": "read", "arguments": "{\"path\":\"a.rs\"}"}),
                json!({"type": "function_call", "name": "write", "arguments": "{\"path\":\"b.rs\"}"}),
                json!({"type": "function_call", "name": "edit", "arguments": "{\"path\":\"c.rs\"}"}),
            ],
            &mut ops,
        );
        let (reads, mods) = compute_file_lists(&ops);
        assert_eq!(reads, vec!["a.rs".to_string()]);
        assert_eq!(mods, vec!["b.rs".to_string(), "c.rs".to_string()]);
    }

    #[test]
    fn test_compaction_usage_anchor_and_trailing_delta() {
        CompactionExtension::initialize(
            json!({
                "enabled": true,
                "trigger_tokens": 500,
                "keep_recent_tokens": 10
            })
            .to_string(),
        )
        .unwrap();

        // Seed from previous activation: 2 items produced 480 real API input_tokens
        CompactionExtension::invoke(
            json!({
                "hook": "model.response.observe",
                "payload": {
                    "seed": true,
                    "input_item_count": 2,
                    "usage": { "input_tokens": 480, "output_tokens": 10, "total_tokens": 490 }
                }
            })
            .to_string(),
        )
        .unwrap();

        // Now 3 items exist (2 anchored items + 1 user message of 100 chars = 25 tokens) -> 480 + 25 = 505 >= 500 triggers!
        let items = vec![
            json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": "hi"}]}),
            json!({"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "ok"}]}),
            json!({
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "Please summarize everything in this session now! Padding text to reach exactly 100 chars total.."}]
            }),
        ];
        let out_raw = CompactionExtension::invoke(
            json!({
                "hook": "context.project.prepare",
                "payload": items
            })
            .to_string(),
        )
        .unwrap();
        let out: Value = serde_json::from_str(&out_raw).unwrap();
        assert_eq!(out["action"], "stop");
        assert!(out["payload"]["tokens_before"].as_u64().unwrap() >= 500);
    }

    fn large_fake_png_with_dimensions(w: u32, h: u32, payload_bytes: usize) -> String {
        let mut bytes = Vec::with_capacity(24 + payload_bytes);
        bytes.extend_from_slice(b"\x89PNG\r\n\x1a\n");
        bytes.extend_from_slice(&13u32.to_be_bytes());
        bytes.extend_from_slice(b"IHDR");
        bytes.extend_from_slice(&w.to_be_bytes());
        bytes.extend_from_slice(&h.to_be_bytes());
        bytes.extend_from_slice(&[8, 2, 0, 0, 0, 0, 0, 0, 0]);
        bytes.resize(24 + payload_bytes, 0xAB);
        format!(
            "data:image/png;base64,{}",
            base64::engine::general_purpose::STANDARD.encode(&bytes)
        )
    }

    #[test]
    fn test_compaction_byte_trigger_and_prefix_image_header_decode() {
        // Large (> 80KB base64) PNG decodes via header prefix fast-path without scanning entire blob
        let huge_png = large_fake_png_with_dimensions(1280, 720, 120_000);
        let img_block = json!({ "type": "input_image", "image_url": huge_png });
        assert_eq!(estimate_image_block_tokens(&img_block), 1196);

        // Configure high trigger_tokens (400,000) so ONLY trigger_bytes (200,000) can trigger
        CompactionExtension::initialize(
            json!({
                "enabled": true,
                "trigger_tokens": 400_000,
                "keep_recent_tokens": 64_000,
                "trigger_bytes": 200_000,
                "keep_recent_bytes": 80_000
            })
            .to_string(),
        )
        .unwrap();

        let items = vec![
            json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": "step 1"}]}),
            json!({"type": "function_call", "call_id": "c1", "name": "view_image", "arguments": "{\"path\":\"a.png\"}"}),
            json!({"type": "function_call_output", "call_id": "c1", "output": [img_block.clone()]}),
            json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": "step 2"}]}),
            json!({"type": "function_call", "call_id": "c2", "name": "view_image", "arguments": "{\"path\":\"b.png\"}"}),
            json!({"type": "function_call_output", "call_id": "c2", "output": [img_block]}),
            json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": "final question"}]}),
        ];

        let out_raw = CompactionExtension::invoke(
            json!({
                "hook": "context.project.prepare",
                "payload": items
            })
            .to_string(),
        )
        .unwrap();
        let out: Value = serde_json::from_str(&out_raw).unwrap();
        assert_eq!(out["action"], "stop", "expected byte-triggered compaction");
        assert!(out["payload"]["tokens_before"].as_u64().unwrap() < 10_000);
        // keep_recent_bytes=80_000 stops at c2 output (idx 5, ~160KB); largest valid cut point <= 5 is idx 4 (c2 function_call)
        assert_eq!(out["payload"]["kept_from_pos"].as_u64().unwrap(), 4);
        assert_eq!(out["payload"]["kept_through_pos"].as_u64().unwrap(), 6);

        // Disabling trigger_bytes (= 0) returns unchanged when tokens < trigger_tokens
        CompactionExtension::initialize(
            json!({
                "enabled": true,
                "trigger_tokens": 400_000,
                "keep_recent_tokens": 64_000,
                "trigger_bytes": 0,
                "keep_recent_bytes": 0
            })
            .to_string(),
        )
        .unwrap();
        let disabled_raw = CompactionExtension::invoke(
            json!({
                "hook": "context.project.prepare",
                "payload": items
            })
            .to_string(),
        )
        .unwrap();
        let disabled: Value = serde_json::from_str(&disabled_raw).unwrap();
        assert_eq!(disabled["action"], "unchanged");
    }
}
