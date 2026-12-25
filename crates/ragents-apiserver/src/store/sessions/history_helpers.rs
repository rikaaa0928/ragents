use openresponses_rust::Item;
use ragents_protocol::*;

pub(super) fn normalize_path_key(path: &std::path::Path) -> String {
    let raw = path.to_string_lossy();
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        "/".to_string()
    } else {
        trimmed.to_string()
    }
}

pub(super) fn compute_scoped_workspace_sessions(
    caller: &Session,
    all_sessions: &[Session],
) -> (String, Vec<(Session, WorkspaceSessionRelation)>) {
    use std::collections::{HashMap, HashSet};

    let by_id: HashMap<&str, &Session> = all_sessions
        .iter()
        .map(|s| (s.metadata.id.as_str(), s))
        .collect();

    // 1. Transitive closure of compaction/source lineage from `caller`
    let mut lineage_ids: HashSet<String> = HashSet::new();
    let mut stack = vec![caller.metadata.id.clone()];
    while let Some(curr_id) = stack.pop() {
        if !lineage_ids.insert(curr_id.clone()) {
            continue;
        }
        if let Some(curr) = by_id.get(curr_id.as_str()) {
            if let Some(ref prev) = curr.status.compaction.compacted_from_session_id {
                stack.push(prev.to_string());
            }
            if let Some(ref next) = curr.status.compaction.continued_in_session_id {
                stack.push(next.to_string());
            }
            for src in &curr.spec.sources {
                stack.push(src.session_id.to_string());
            }
        }
        for s in all_sessions {
            if s.status
                .compaction
                .compacted_from_session_id
                .as_ref()
                .is_some_and(|id| id.as_str() == curr_id)
                || s.status
                    .compaction
                    .continued_in_session_id
                    .as_ref()
                    .is_some_and(|id| id.as_str() == curr_id)
                || s.spec
                    .sources
                    .iter()
                    .any(|src| src.session_id.as_str() == curr_id)
            {
                stack.push(s.metadata.id.clone());
            }
        }
    }

    let caller_agent_id = caller
        .metadata
        .labels
        .get("ragents.chat.agent_id")
        .filter(|v| !v.trim().is_empty());
    let caller_room_id = caller
        .metadata
        .labels
        .get("ragents.chat.room_id")
        .filter(|v| !v.trim().is_empty());

    let workspace_scope = match &caller.spec.scheduling {
        SchedulingMode::Pinned {
            node_id,
            workspace_path,
        } => format!("{}:{}", node_id, normalize_path_key(workspace_path)),
        SchedulingMode::Floating { .. } => {
            if let Some(first_dir) = caller.spec.extra_tmp_dirs.first() {
                format!("floating:{}", normalize_path_key(first_dir))
            } else if let Some(room_id) = caller_room_id {
                format!("room:{room_id}")
            } else {
                format!("lineage:{}", caller.metadata.id)
            }
        }
    };

    let mut matched: Vec<(Session, WorkspaceSessionRelation)> = Vec::new();
    for cand in all_sessions {
        if cand.status.compaction.role == SessionRole::CompactionWorker {
            continue;
        }
        let is_self_current = cand.metadata.id == caller.metadata.id;
        let is_lineage = lineage_ids.contains(&cand.metadata.id);
        let is_same_agent = caller_agent_id.is_some_and(|aid| {
            cand.metadata
                .labels
                .get("ragents.chat.agent_id")
                .is_some_and(|cid| cid == aid)
        });
        let is_same_room = caller_room_id.is_some_and(|rid| {
            cand.metadata
                .labels
                .get("ragents.chat.room_id")
                .is_some_and(|crid| crid == rid)
        });

        let is_same_workspace = match (&caller.spec.scheduling, &cand.spec.scheduling) {
            (
                SchedulingMode::Pinned {
                    node_id: n1,
                    workspace_path: p1,
                },
                SchedulingMode::Pinned {
                    node_id: n2,
                    workspace_path: p2,
                },
            ) => n1 == n2 && normalize_path_key(p1) == normalize_path_key(p2),
            (SchedulingMode::Floating { .. }, SchedulingMode::Floating { .. }) => {
                match (
                    caller.spec.extra_tmp_dirs.first(),
                    cand.spec.extra_tmp_dirs.first(),
                ) {
                    (Some(d1), Some(d2)) => normalize_path_key(d1) == normalize_path_key(d2),
                    _ => false,
                }
            }
            _ => false,
        };

        if !(is_self_current || is_lineage || is_same_workspace || is_same_room) {
            continue;
        }

        let relation = if is_self_current {
            WorkspaceSessionRelation::SelfCurrent
        } else if is_lineage || is_same_agent {
            WorkspaceSessionRelation::SelfHistory
        } else {
            WorkspaceSessionRelation::SiblingSession
        };

        matched.push((cand.clone(), relation));
    }

    matched.sort_by(|(a, _), (b, _)| {
        b.metadata
            .updated_at
            .cmp(&a.metadata.updated_at)
            .then_with(|| {
                b.status
                    .compaction
                    .generation
                    .cmp(&a.status.compaction.generation)
            })
            .then_with(|| b.metadata.created_at.cmp(&a.metadata.created_at))
    });

    (workspace_scope, matched)
}

pub(super) struct InspectedItem {
    pub(super) item_type: String,
    pub(super) role: Option<String>,
    pub(super) tool_name: Option<String>,
    pub(super) call_id: Option<String>,
    pub(super) content: String,
}

pub(super) fn build_call_id_tool_map(items: &[Item]) -> std::collections::HashMap<String, String> {
    let mut map = std::collections::HashMap::new();
    for item in items {
        if let Item::FunctionCall { call_id, name, .. } = item {
            map.insert(call_id.clone(), name.clone());
        }
    }
    map
}

fn extract_message_contents(parts: &[openresponses_rust::MessageContent]) -> String {
    let mut out = Vec::new();
    for part in parts {
        match part {
            openresponses_rust::MessageContent::InputText { text }
            | openresponses_rust::MessageContent::OutputText { text, .. }
            | openresponses_rust::MessageContent::PlainText { text }
            | openresponses_rust::MessageContent::SummaryText { text } => {
                if !text.trim().is_empty() {
                    out.push(text.as_str());
                }
            }
            openresponses_rust::MessageContent::Refusal { refusal } => {
                if !refusal.trim().is_empty() {
                    out.push(refusal.as_str());
                }
            }
            _ => {}
        }
    }
    out.join("\n")
}

pub(super) fn inspect_item(
    item: &Item,
    call_tools: &std::collections::HashMap<String, String>,
) -> InspectedItem {
    match item {
        Item::Message { role, content, .. } => {
            let role_str = match role {
                openresponses_rust::MessageRole::User => "user",
                openresponses_rust::MessageRole::Assistant => "assistant",
                openresponses_rust::MessageRole::System => "system",
                openresponses_rust::MessageRole::Developer => "developer",
            };
            InspectedItem {
                item_type: format!("{role_str}_message"),
                role: Some(role_str.to_string()),
                tool_name: None,
                call_id: None,
                content: extract_message_contents(content),
            }
        }
        Item::Reasoning {
            summary, content, ..
        } => {
            let mut text = extract_message_contents(summary);
            if text.trim().is_empty() {
                if let Some(c) = content {
                    text = extract_message_contents(c);
                }
            }
            InspectedItem {
                item_type: "reasoning".to_string(),
                role: Some("assistant".to_string()),
                tool_name: None,
                call_id: None,
                content: text,
            }
        }
        Item::FunctionCall {
            call_id,
            name,
            arguments,
            ..
        } => InspectedItem {
            item_type: "function_call".to_string(),
            role: Some("assistant".to_string()),
            tool_name: Some(name.clone()),
            call_id: Some(call_id.clone()),
            content: arguments.clone(),
        },
        Item::FunctionCallOutput {
            call_id, output, ..
        } => {
            let text = match output {
                openresponses_rust::FunctionOutput::Text(s) => s.clone(),
                openresponses_rust::FunctionOutput::Content(parts) => {
                    extract_message_contents(parts)
                }
            };
            InspectedItem {
                item_type: "function_call_output".to_string(),
                role: Some("tool".to_string()),
                tool_name: call_tools.get(call_id).cloned(),
                call_id: Some(call_id.clone()),
                content: text,
            }
        }
        other => InspectedItem {
            item_type: "extension_item".to_string(),
            role: None,
            tool_name: None,
            call_id: None,
            content: serde_json::to_string(other).unwrap_or_default(),
        },
    }
}

fn single_line_preview(text: &str, max_chars: usize) -> String {
    let collapsed: String = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let (s, truncated) = truncate_chars(&collapsed, max_chars);
    if truncated {
        format!("{s}...")
    } else {
        s
    }
}

pub(super) fn extract_session_previews(items: &[Item]) -> (Option<String>, Option<String>) {
    let call_tools = build_call_id_tool_map(items);
    let mut first_user = None;
    let mut fallback_first_user = None;
    for item in items {
        let parsed = inspect_item(item, &call_tools);
        if parsed.item_type == "user_message" && !parsed.content.trim().is_empty() {
            let trimmed = parsed.content.trim();
            if trimmed.starts_with("<context_compaction_summary>")
                || trimmed.starts_with("[Context Compaction Summary]")
            {
                if fallback_first_user.is_none() {
                    fallback_first_user = Some(single_line_preview(trimmed, 140));
                }
                continue;
            }
            first_user = Some(single_line_preview(trimmed, 140));
            break;
        }
    }
    let first_user = first_user.or(fallback_first_user);

    let mut latest = None;
    for item in items.iter().rev() {
        let parsed = inspect_item(item, &call_tools);
        if parsed.item_type == "reasoning" || parsed.content.trim().is_empty() {
            continue;
        }
        let prefix = match parsed.item_type.as_str() {
            "user_message" => "[user] ".to_string(),
            "assistant_message" => "[assistant] ".to_string(),
            "function_call" => format!("[call:{}] ", parsed.tool_name.as_deref().unwrap_or("tool")),
            "function_call_output" => {
                format!("[out:{}] ", parsed.tool_name.as_deref().unwrap_or("tool"))
            }
            _ => String::new(),
        };
        latest = Some(format!(
            "{prefix}{}",
            single_line_preview(parsed.content.trim(), 130)
        ));
        break;
    }

    (first_user, latest)
}

pub(super) fn truncate_chars(text: &str, max_chars: usize) -> (String, bool) {
    let mut chars = text.chars();
    let collected: String = chars.by_ref().take(max_chars).collect();
    let has_more = chars.next().is_some();
    (collected, has_more)
}

pub(super) fn build_search_snippet(
    content: &str,
    query_lower: &str,
    tokens: &[String],
    window_chars: usize,
) -> String {
    let content_chars: Vec<char> = content.chars().collect();
    if content_chars.len() <= window_chars {
        return content.to_string();
    }
    let lower_chars: Vec<char> = content
        .chars()
        .map(|c| c.to_lowercase().next().unwrap_or(c))
        .collect();

    let find_subslice = |needle: &str| -> Option<usize> {
        let n_chars: Vec<char> = needle.chars().collect();
        if n_chars.is_empty() || n_chars.len() > lower_chars.len() {
            return None;
        }
        lower_chars
            .windows(n_chars.len())
            .position(|w| w == n_chars.as_slice())
    };

    let match_pos = find_subslice(query_lower)
        .or_else(|| tokens.iter().find_map(|t| find_subslice(t)))
        .unwrap_or(0);

    let half = window_chars / 2;
    let start = match_pos.saturating_sub(half);
    let end = (start + window_chars).min(content_chars.len());
    let start = end.saturating_sub(window_chars);

    let mut out = String::new();
    if start > 0 {
        out.push_str("...");
    }
    let slice: String = content_chars[start..end].iter().collect();
    out.push_str(&slice);
    if end < content_chars.len() {
        out.push_str("...");
    }
    out
}
