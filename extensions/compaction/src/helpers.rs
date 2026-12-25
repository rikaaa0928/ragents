use super::{
    CutPointResult, FileOps, COMPACTION_SUMMARY_PREFIX, DEFAULT_UNKNOWN_IMAGE_TOKENS,
    MAX_TRACKED_FILES_PER_LIST, SUMMARIZATION_PROMPT, TOOL_RESULT_MAX_CHARS,
    TURN_PREFIX_SUMMARIZATION_PROMPT, UPDATE_SUMMARIZATION_PROMPT,
};
use base64::Engine;
use serde_json::Value;
use std::collections::BTreeSet;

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

pub(crate) fn estimate_json_value_bytes(val: &Value) -> u64 {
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

pub(crate) fn estimate_image_block_tokens(block: &Value) -> u64 {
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

pub(super) fn extract_message_text(item: &Value) -> String {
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

pub(super) fn parse_previous_compaction_summary(item: &Value) -> Option<(String, FileOps)> {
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

pub(super) fn find_cut_point(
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

pub(super) fn extract_file_ops_from_items(items: &[Value], ops: &mut FileOps) {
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

pub(super) fn compute_file_lists(ops: &FileOps) -> (Vec<String>, Vec<String>) {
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

pub(crate) fn serialize_conversation(items: &[Value]) -> String {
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

pub(super) fn build_history_prompt(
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

pub(super) fn build_turn_prefix_prompt(messages: &[Value]) -> Option<String> {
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
