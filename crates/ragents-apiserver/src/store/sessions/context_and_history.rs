use super::history_helpers::{
    build_call_id_tool_map, build_search_snippet, compute_scoped_workspace_sessions,
    extract_session_previews, inspect_item, truncate_chars,
};
use crate::store::{SqliteStore, StoreError};
use openresponses_rust::Item;
use ragents_protocol::*;
use rusqlite::{params, Connection};

impl SqliteStore {
    pub fn read_effective_context(
        &self,
        session_id: &SessionId,
    ) -> Result<SessionContextResponse, StoreError> {
        self.read_effective_context_with_options(session_id, ContentFetchMode::Full, true)
    }

    pub fn read_effective_context_with_options(
        &self,
        session_id: &SessionId,
        mode: ContentFetchMode,
        include_batches: bool,
    ) -> Result<SessionContextResponse, StoreError> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let session = Self::load_session_from_conn(&conn, session_id)?
            .ok_or_else(|| StoreError::NotFound(format!("session {session_id}")))?;
        let effective_items = Self::resolve_effective_items_with_mode(&conn, session_id, mode)?;
        let local_batches = if include_batches {
            Self::read_local_batches_with_mode(&conn, session_id, mode)?
        } else {
            Vec::new()
        };
        Ok(SessionContextResponse {
            session_id: session_id.clone(),
            resource_version: session.metadata.resource_version,
            effective_items,
            local_batches,
        })
    }

    pub(crate) fn resolve_effective_items_from_conn(
        conn: &Connection,
        session_id: &SessionId,
    ) -> Result<Vec<Item>, StoreError> {
        Self::resolve_effective_items_with_mode(conn, session_id, ContentFetchMode::Full)
    }

    pub(crate) fn resolve_effective_items_with_mode(
        conn: &Connection,
        session_id: &SessionId,
        mode: ContentFetchMode,
    ) -> Result<Vec<Item>, StoreError> {
        let session = Self::load_session_from_conn(conn, session_id)?
            .ok_or_else(|| StoreError::NotFound(format!("session {session_id}")))?;
        let mut effective = Vec::new();
        for src in &session.spec.sources {
            let parent_items =
                Self::resolve_effective_items_with_mode(conn, &src.session_id, mode)?;
            let from = src.from_context_pos.value() as usize;
            let through = src.through_context_pos.value() as usize;
            if through >= parent_items.len() || from > through {
                return Err(StoreError::Conflict(format!(
                    "corrupted source slice [{}..={}] for parent {}",
                    from, through, src.session_id
                )));
            }
            effective.extend_from_slice(&parent_items[from..=through]);
        }
        let local_batches = Self::read_local_batches_with_mode(conn, session_id, mode)?;
        for batch in local_batches {
            effective.extend(batch.items);
        }
        Ok(effective)
    }

    pub(crate) fn read_local_batches_from_conn(
        conn: &Connection,
        session_id: &SessionId,
    ) -> Result<Vec<ItemBatch>, StoreError> {
        Self::read_local_batches_with_mode(conn, session_id, ContentFetchMode::Full)
    }

    pub(crate) fn read_local_batches_with_mode(
        conn: &Connection,
        session_id: &SessionId,
        mode: ContentFetchMode,
    ) -> Result<Vec<ItemBatch>, StoreError> {
        let mut stmt = conn.prepare(
            "SELECT payload_json FROM batches WHERE session_id = ?1 ORDER BY batch_seq ASC",
        )?;
        let rows = stmt.query_map(params![session_id.as_str()], |r| r.get::<_, String>(0))?;
        let mut batches = Vec::new();
        for r in rows {
            let payload_json = r?;
            let mut batch: ItemBatch = serde_json::from_str(&payload_json)?;
            if mode == ContentFetchMode::View {
                batch.apply_view_mode();
            }
            batches.push(batch);
        }
        Ok(batches)
    }

    pub fn query_workspace_session_history(
        &self,
        caller_session_id: &SessionId,
        req: SessionHistoryQueryRequest,
    ) -> Result<SessionHistoryQueryResponse, StoreError> {
        let conn = self.conn.lock().expect("store mutex poisoned");
        let caller = Self::load_session_from_conn(&conn, caller_session_id)?
            .ok_or_else(|| StoreError::NotFound(format!("session {caller_session_id}")))?;
        let all_sessions = Self::list_sessions_from_conn(&conn)?;

        let (workspace_scope, scoped_sessions) =
            compute_scoped_workspace_sessions(&caller, &all_sessions);

        match req {
            SessionHistoryQueryRequest::List {
                include_current_session,
                include_same_lineage_only,
                limit,
            } => {
                let clamped_limit = limit.clamp(1, 100);
                let mut summaries = Vec::new();
                for (sess, relation) in scoped_sessions {
                    if !include_current_session && relation == WorkspaceSessionRelation::SelfCurrent
                    {
                        continue;
                    }
                    if include_same_lineage_only
                        && relation == WorkspaceSessionRelation::SiblingSession
                    {
                        continue;
                    }
                    let sid = SessionId::new(sess.metadata.id.clone());
                    let items = Self::resolve_effective_items_with_mode(
                        &conn,
                        &sid,
                        ContentFetchMode::View,
                    )
                    .unwrap_or_default();
                    let (first_user_preview, latest_activity_preview) =
                        extract_session_previews(&items);
                    summaries.push(WorkspaceSessionSummary {
                        session_id: sid,
                        relation,
                        phase: sess.status.phase,
                        model: sess.mut_spec.model.as_ref().map(|m| m.name.clone()),
                        generation: sess.status.compaction.generation,
                        compacted_from_session_id: sess
                            .status
                            .compaction
                            .compacted_from_session_id
                            .clone(),
                        continued_in_session_id: sess
                            .status
                            .compaction
                            .continued_in_session_id
                            .clone(),
                        created_at: sess.metadata.created_at,
                        updated_at: sess.metadata.updated_at,
                        effective_item_count: items.len() as u64,
                        labels: sess.metadata.labels.clone(),
                        first_user_preview,
                        latest_activity_preview,
                    });
                    if summaries.len() >= clamped_limit {
                        break;
                    }
                }
                Ok(SessionHistoryQueryResponse {
                    ok: true,
                    error: None,
                    workspace_scope: Some(workspace_scope),
                    sessions: summaries,
                    matches: Vec::new(),
                    slice: None,
                })
            }
            SessionHistoryQueryRequest::Search {
                query,
                session_id,
                item_types,
                tool_name,
                include_current_session,
                limit,
            } => {
                let trimmed_query = query.trim();
                if trimmed_query.is_empty() {
                    return Ok(SessionHistoryQueryResponse {
                        ok: false,
                        error: Some("search query must not be empty".into()),
                        workspace_scope: Some(workspace_scope),
                        ..Default::default()
                    });
                }
                let query_lower = trimmed_query.to_lowercase();
                let tokens: Vec<String> = query_lower
                    .split_whitespace()
                    .map(|s| s.to_string())
                    .collect();
                let allowed_types: Vec<String> =
                    item_types.iter().map(|t| t.trim().to_lowercase()).collect();
                let filter_tool_lower = tool_name
                    .as_ref()
                    .map(|t| t.trim().to_lowercase())
                    .filter(|t| !t.is_empty());
                let clamped_limit = limit.clamp(1, 50);

                if let Some(ref target_sid) = session_id {
                    if !scoped_sessions
                        .iter()
                        .any(|(s, _)| s.metadata.id == target_sid.as_str())
                    {
                        return Ok(SessionHistoryQueryResponse {
                            ok: false,
                            error: Some(format!(
                                "session {target_sid} does not exist or is outside the current workspace scope ({workspace_scope})"
                            )),
                            workspace_scope: Some(workspace_scope),
                            ..Default::default()
                        });
                    }
                }

                let mut matches = Vec::new();
                'sess_loop: for (sess, relation) in scoped_sessions {
                    let sid = SessionId::new(sess.metadata.id.clone());
                    if let Some(ref target_sid) = session_id {
                        if &sid != target_sid {
                            continue;
                        }
                    } else if !include_current_session
                        && relation == WorkspaceSessionRelation::SelfCurrent
                    {
                        continue;
                    }

                    let items = Self::resolve_effective_items_with_mode(
                        &conn,
                        &sid,
                        ContentFetchMode::View,
                    )
                    .unwrap_or_default();
                    let call_tools = build_call_id_tool_map(&items);

                    for (idx, item) in items.iter().enumerate() {
                        let parsed = inspect_item(item, &call_tools);
                        if !allowed_types.is_empty()
                            && !allowed_types.iter().any(|t| {
                                t == &parsed.item_type
                                    || parsed.role.as_ref().is_some_and(|r| t == r)
                            })
                        {
                            continue;
                        }
                        if let Some(ref want_tool) = filter_tool_lower {
                            let matches_tool = parsed
                                .tool_name
                                .as_ref()
                                .is_some_and(|tn| tn.to_lowercase().contains(want_tool));
                            if !matches_tool {
                                continue;
                            }
                        }

                        let combined_lower = match &parsed.tool_name {
                            Some(tn) => {
                                format!("{} {}", tn.to_lowercase(), parsed.content.to_lowercase())
                            }
                            None => parsed.content.to_lowercase(),
                        };

                        if !tokens.iter().all(|tok| combined_lower.contains(tok)) {
                            continue;
                        }

                        let total_chars = parsed.content.chars().count();
                        let snippet =
                            build_search_snippet(&parsed.content, &query_lower, &tokens, 240);
                        matches.push(WorkspaceSessionSearchMatch {
                            session_id: sid.clone(),
                            relation,
                            generation: sess.status.compaction.generation,
                            labels: sess.metadata.labels.clone(),
                            item_index: idx,
                            item_type: parsed.item_type,
                            role: parsed.role,
                            tool_name: parsed.tool_name,
                            call_id: parsed.call_id,
                            snippet,
                            total_chars,
                        });
                        if matches.len() >= clamped_limit {
                            break 'sess_loop;
                        }
                    }
                }

                Ok(SessionHistoryQueryResponse {
                    ok: true,
                    error: None,
                    workspace_scope: Some(workspace_scope),
                    sessions: Vec::new(),
                    matches,
                    slice: None,
                })
            }
            SessionHistoryQueryRequest::Read {
                session_id,
                from_index,
                around_index,
                context_window,
                limit,
                max_chars_per_item,
                include_reasoning,
            } => {
                let Some((sess, relation)) = scoped_sessions
                    .into_iter()
                    .find(|(s, _)| s.metadata.id == session_id.as_str())
                else {
                    return Ok(SessionHistoryQueryResponse {
                        ok: false,
                        error: Some(format!(
                            "session {session_id} does not exist or is outside the current workspace scope ({workspace_scope})"
                        )),
                        workspace_scope: Some(workspace_scope),
                        ..Default::default()
                    });
                };

                let items = Self::resolve_effective_items_with_mode(
                    &conn,
                    &session_id,
                    ContentFetchMode::View,
                )?;
                let total_items = items.len();
                let call_tools = build_call_id_tool_map(&items);
                let clamped_limit = limit.clamp(1, 50);
                let clamped_max_chars = max_chars_per_item.clamp(200, 30_000);

                if total_items == 0 {
                    return Ok(SessionHistoryQueryResponse {
                        ok: true,
                        error: None,
                        workspace_scope: Some(workspace_scope),
                        sessions: Vec::new(),
                        matches: Vec::new(),
                        slice: Some(WorkspaceSessionSlice {
                            session_id,
                            relation,
                            phase: sess.status.phase,
                            generation: sess.status.compaction.generation,
                            compacted_from_session_id: sess
                                .status
                                .compaction
                                .compacted_from_session_id,
                            continued_in_session_id: sess.status.compaction.continued_in_session_id,
                            labels: sess.metadata.labels,
                            total_items: 0,
                            start_index: 0,
                            end_index: 0,
                            items: Vec::new(),
                        }),
                    });
                }

                let (start_index, end_index) = if let Some(center) = around_index {
                    let center = center.min(total_items - 1);
                    let win = context_window.min(25);
                    let start = center.saturating_sub(win);
                    let end = (center + win).min(total_items - 1);
                    (start, end)
                } else if let Some(from) = from_index {
                    let start = from.min(total_items - 1);
                    let end = (start + clamped_limit - 1).min(total_items - 1);
                    (start, end)
                } else {
                    let end = total_items - 1;
                    let start = total_items.saturating_sub(clamped_limit);
                    (start, end)
                };

                let mut slice_items = Vec::new();
                for (idx, item) in items
                    .iter()
                    .enumerate()
                    .take(end_index + 1)
                    .skip(start_index)
                {
                    let parsed = inspect_item(item, &call_tools);
                    if parsed.item_type == "reasoning"
                        && !include_reasoning
                        && around_index != Some(idx)
                        && !(from_index == Some(idx) && clamped_limit == 1)
                    {
                        continue;
                    }
                    let total_chars = parsed.content.chars().count();
                    let (content, truncated) = truncate_chars(&parsed.content, clamped_max_chars);
                    slice_items.push(WorkspaceSessionSliceItem {
                        item_index: idx,
                        item_type: parsed.item_type,
                        role: parsed.role,
                        tool_name: parsed.tool_name,
                        call_id: parsed.call_id,
                        content,
                        total_chars,
                        truncated,
                    });
                }

                Ok(SessionHistoryQueryResponse {
                    ok: true,
                    error: None,
                    workspace_scope: Some(workspace_scope),
                    sessions: Vec::new(),
                    matches: Vec::new(),
                    slice: Some(WorkspaceSessionSlice {
                        session_id,
                        relation,
                        phase: sess.status.phase,
                        generation: sess.status.compaction.generation,
                        compacted_from_session_id: sess.status.compaction.compacted_from_session_id,
                        continued_in_session_id: sess.status.compaction.continued_in_session_id,
                        labels: sess.metadata.labels,
                        total_items,
                        start_index,
                        end_index,
                        items: slice_items,
                    }),
                })
            }
        }
    }

    pub fn record_session_process_exited(
        &self,
        session_id: &SessionId,
        expected_node_id: Option<&NodeId>,
        process: ManagedProcessInfo,
    ) -> Result<Option<SessionEventEnvelope>, StoreError> {
        let mut events_to_publish = Vec::new();
        let envelope = {
            let mut conn = self.conn.lock().expect("store mutex poisoned");
            let tx = conn.transaction()?;

            let mut session = Self::load_session_in_tx(&tx, session_id)?
                .ok_or_else(|| StoreError::NotFound(format!("session {session_id}")))?;

            if let Some(node_id) = expected_node_id {
                let owner_matches = session
                    .status
                    .bound_node_id
                    .as_ref()
                    .is_some_and(|bound| bound == node_id);
                if !owner_matches {
                    return Err(StoreError::Conflict(format!(
                        "node '{node_id}' does not own session {session_id}"
                    )));
                }
            }

            // Idempotency guard: never emit duplicate BackgroundProcessExited for the same process_id
            let already_recorded = {
                let mut stmt = tx.prepare(
                    "SELECT payload_json FROM events
                     WHERE session_id = ?1 AND kind = 'background_process_exited'",
                )?;
                let rows =
                    stmt.query_map(params![session_id.as_str()], |r| r.get::<_, String>(0))?;
                let mut found = false;
                for row in rows {
                    if let Ok(env) = serde_json::from_str::<SessionEventEnvelope>(&row?) {
                        if let SessionEvent::BackgroundProcessExited { process: existing } =
                            env.event
                        {
                            if existing.process_id == process.process_id {
                                found = true;
                                break;
                            }
                        }
                    }
                }
                found
            };
            if already_recorded {
                return Ok(None);
            }

            let activation_id = Some(process.activation_id.clone());
            let ev = Self::append_event_in_tx(
                &tx,
                session_id,
                activation_id,
                None,
                None,
                SessionEvent::BackgroundProcessExited { process },
            )?;
            session.status.event_count = ev.event_seq.value() + 1;
            Self::save_session_in_tx(&tx, &mut session)?;
            events_to_publish.push(ev.clone());
            tx.commit()?;
            Some(ev)
        };

        if !events_to_publish.is_empty() {
            self.publish_events(events_to_publish);
        }
        Ok(envelope)
    }
}
