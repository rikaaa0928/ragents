use openresponses_rust::Item;
use ragents_apiserver::{serve_tcp, ApiServerState, SqliteStore, DEFAULT_LEASE_TTL_MS};
use ragents_client::{connect_daemon_tunnel, DaemonPushEvent, RagentsClient};
use ragents_protocol::*;
use std::collections::BTreeMap;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn list_and_stop_session_background_processes_roundtrip() {
    let store = SqliteStore::open_in_memory().expect("store");
    let state = ApiServerState::new(store, 30_000);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let cancel = CancellationToken::new();
    let addr = serve_tcp(listener, state.clone(), cancel.clone())
        .await
        .expect("serve");

    let base_url = format!("http://{addr}");
    let ws_url = format!("ws://{addr}/api/v1/daemon/tunnel");
    let client = RagentsClient::new(&base_url);

    let (tunnel, mut push_rx) = connect_daemon_tunnel(&ws_url).await.expect("connect");
    tunnel
        .register_node_with_running_activations(
            NodeId::new("node_proc_1"),
            "proc-host".to_string(),
            "linux".to_string(),
            "x86_64".to_string(),
            BTreeMap::new(),
            vec!["gpt-4.1".to_string()],
            Some("gpt-4.1".to_string()),
            None,
            PermissionPolicyLayer::default(),
            vec![],
            vec!["/tmp".to_string()],
            2,
            Some(Vec::new()),
        )
        .await
        .expect("register");

    client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_proc_1")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_proc_1"),
                    workspace_path: std::path::PathBuf::from("/tmp"),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: Some("System".to_string()),
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text("run proc")),
        })
        .await
        .expect("create session");

    let (sess_id, act_id, epoch) = match push_rx.recv().await.expect("dispatch") {
        DaemonPushEvent::DispatchActivation {
            session,
            activation,
            lease_epoch,
            ..
        } => (
            SessionId::new(session.metadata.id),
            ActivationId::new(activation.metadata.id),
            lease_epoch,
        ),
        other => panic!("expected DispatchActivation, got {other:?}"),
    };
    let cfg = ConfigRevision::new_merged(
        "System".to_string(),
        ModelRequestSpec::new("gpt-4.1"),
        vec![],
    );
    let perm = PermissionSnapshot::from_effective_policy(PermissionPolicyLayer::default());
    tunnel
        .accept_activation(sess_id.clone(), act_id.clone(), epoch, cfg, perm)
        .await
        .expect("accept");
    tunnel
        .complete_activation(
            sess_id.clone(),
            act_id.clone(),
            epoch,
            None,
            ActivationTerminalOutcome::Succeeded { usage: None },
        )
        .await
        .expect("complete activation");

    // Simulate a `lifecycle = session` process continuing after activation completion
    let started_at = chrono::Utc::now() - chrono::Duration::seconds(12);
    let running_proc = ManagedProcessInfo {
        process_id: ProcessId::new("proc_live_1"),
        pid: Some(42424),
        session_id: sess_id.clone(),
        activation_id: act_id.clone(),
        command: "python train.py --epochs 10".to_string(),
        lifecycle: ProcessLifecycle::Session,
        phase: ManagedProcessPhase::Running,
        exit_code: None,
        started_at,
        finished_at: None,
        duration_ms: 12_000,
    };
    let stopped_proc = ManagedProcessInfo {
        phase: ManagedProcessPhase::Killed,
        exit_code: Some(-1),
        finished_at: Some(chrono::Utc::now()),
        duration_ms: 12_500,
        ..running_proc.clone()
    };

    // Daemon push handler task replying to ListSessionProcesses / StopSessionProcess
    let tunnel_responder = tunnel.clone();
    let running_clone = running_proc.clone();
    let stopped_clone = stopped_proc.clone();
    let responder_handle = tokio::spawn(async move {
        let mut is_killed = false;
        while let Some(ev) = push_rx.recv().await {
            match ev {
                DaemonPushEvent::ListSessionProcesses {
                    request_id,
                    session_id,
                } => {
                    let proc_item = if is_killed {
                        stopped_clone.clone()
                    } else {
                        running_clone.clone()
                    };
                    tunnel_responder.send_list_session_processes_reply(
                        request_id,
                        ListSessionProcessesResponse {
                            session_id,
                            node_id: Some(NodeId::new("node_proc_1")),
                            node_online: true,
                            processes: vec![proc_item],
                            error: None,
                        },
                    );
                }
                DaemonPushEvent::StopSessionProcess {
                    request_id,
                    process_id,
                    ..
                } => {
                    is_killed = true;
                    assert_eq!(process_id, "proc_live_1");
                    tunnel_responder.send_stop_session_process_reply(
                        request_id,
                        StopSessionProcessResponse {
                            ok: true,
                            process: Some(stopped_clone.clone()),
                            error: None,
                        },
                    );
                }
                _ => {}
            }
        }
    });

    let listed = client
        .list_session_processes(&sess_id)
        .await
        .expect("list processes");
    assert!(listed.node_online);
    assert_eq!(listed.processes.len(), 1);
    assert_eq!(listed.processes[0].phase, ManagedProcessPhase::Running);
    assert_eq!(listed.processes[0].duration_ms, 12_000);

    let stop_resp = client
        .stop_session_process(&sess_id, "proc_live_1")
        .await
        .expect("stop process");
    assert!(stop_resp.ok);
    assert_eq!(
        stop_resp.process.as_ref().map(|p| p.phase),
        Some(ManagedProcessPhase::Killed)
    );

    // Calling stop again is idempotent and must not duplicate BackgroundProcessExited events
    let stop_again = client
        .stop_session_process(&sess_id, "proc_live_1")
        .await
        .expect("stop process again");
    assert!(stop_again.ok);

    let events = client
        .read_events(Some(&sess_id), 0)
        .await
        .expect("read events");
    let exit_events: Vec<_> = events
        .iter()
        .filter(|e| matches!(e.event, SessionEvent::BackgroundProcessExited { .. }))
        .collect();
    assert_eq!(exit_events.len(), 1);

    // Also test natural exit fallback via ReportSessionProcessExited for another process
    let natural_proc = ManagedProcessInfo {
        process_id: ProcessId::new("proc_natural_2"),
        pid: Some(43434),
        session_id: sess_id.clone(),
        activation_id: act_id,
        command: "sleep 1".to_string(),
        lifecycle: ProcessLifecycle::Session,
        phase: ManagedProcessPhase::Exited,
        exit_code: Some(0),
        started_at,
        finished_at: Some(chrono::Utc::now()),
        duration_ms: 1_000,
    };
    tunnel.report_session_process_exited(sess_id.clone(), natural_proc);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let events2 = client
        .read_events(Some(&sess_id), 0)
        .await
        .expect("read events after natural exit");
    let exit_events2: Vec<_> = events2
        .iter()
        .filter(|e| matches!(e.event, SessionEvent::BackgroundProcessExited { .. }))
        .collect();
    assert_eq!(exit_events2.len(), 2);

    responder_handle.abort();
    cancel.cancel();
}

#[tokio::test]
async fn test_daemon_tunnel_supports_large_frames_above_default_64mib() {
    let store = SqliteStore::open_in_memory().expect("open store");
    let state = ApiServerState::new(store, DEFAULT_LEASE_TTL_MS);
    let cancel = CancellationToken::new();

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = serve_tcp(listener, state, cancel.clone())
        .await
        .expect("serve");
    let client = RagentsClient::new(format!("http://{addr}"));
    let (tunnel, mut push_rx) = connect_daemon_tunnel(&client.ws_tunnel_url())
        .await
        .expect("connect daemon tunnel");

    tunnel
        .register_node(
            NodeId::new("node_large_ws"),
            "large-ws-host".to_string(),
            "linux".to_string(),
            "x86_64".to_string(),
            BTreeMap::new(),
            vec!["gpt-4.1".to_string()],
            Some("gpt-4.1".to_string()),
            vec![],
            2,
        )
        .await
        .expect("register node");

    let created = client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_large_ws")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_large_ws"),
                    workspace_path: std::path::PathBuf::from("/tmp"),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: None,
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text("hello")),
        })
        .await
        .expect("create session");

    let (sess, act, lease_epoch) = loop {
        match tokio::time::timeout(std::time::Duration::from_secs(5), push_rx.recv())
            .await
            .expect("dispatch timeout")
            .expect("dispatch channel")
        {
            DaemonPushEvent::DispatchActivation {
                session,
                activation,
                lease_epoch,
                ..
            } => break (session, activation, lease_epoch),
            _ => continue,
        }
    };

    tunnel
        .accept_activation(
            SessionId::new(sess.metadata.id.clone()),
            ActivationId::new(act.metadata.id.clone()),
            lease_epoch,
            ConfigRevision::new_merged(
                "system".to_string(),
                ModelRequestSpec::new("gpt-4.1"),
                vec![],
            ),
            PermissionSnapshot::from_effective_policy(PermissionPolicyLayer::default()),
        )
        .await
        .expect("accept");

    // 70 MiB payload exceeds default tungstenite/axum 64 MiB message and 16 MiB frame caps
    let big_text = "A".repeat(70 * 1024 * 1024);
    let batch_seq = tunnel
        .commit_batch(
            SessionId::new(sess.metadata.id.clone()),
            ActivationId::new(act.metadata.id.clone()),
            lease_epoch,
            ItemBatchKind::ToolOutput,
            Some(TurnId::new("turn_big_1")),
            None,
            vec![Item::assistant_message(&big_text)],
            BatchCompanionEvent::TurnCompleted {
                response_id: None,
                usage: None,
                duration_ms: None,
            },
        )
        .await
        .expect("commit 70 MiB batch over ws tunnel");
    assert_eq!(batch_seq.value(), 1);

    let _ = created;
    let (_drained, effective_items, _usage) = tunnel
        .begin_turn(
            SessionId::new(sess.metadata.id),
            ActivationId::new(act.metadata.id),
            lease_epoch,
            TurnId::new("turn_big_2"),
            true,
        )
        .await
        .expect("begin_turn receives >70 MiB BeginTurnReply over ws tunnel");
    let items = effective_items.expect("effective items");
    assert_eq!(items.len(), 2);

    cancel.cancel();
}

#[tokio::test]
async fn test_apiserver_http_compression_and_lightweight_begin_turn() {
    let store = SqliteStore::open_in_memory().expect("open store");
    let state = ApiServerState::new(store, DEFAULT_LEASE_TTL_MS);
    let cancel = CancellationToken::new();

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = serve_tcp(listener, state, cancel.clone())
        .await
        .expect("serve");
    let base_url = format!("http://{addr}");
    let client = RagentsClient::new(&base_url);

    let (tunnel, mut push_rx) = connect_daemon_tunnel(&client.ws_tunnel_url())
        .await
        .expect("connect tunnel");

    tunnel
        .register_node(
            NodeId::new("node_http_ctx"),
            "host".to_string(),
            "linux".to_string(),
            "x86_64".to_string(),
            BTreeMap::new(),
            vec!["gpt-4.1".to_string()],
            Some("gpt-4.1".to_string()),
            vec![],
            2,
        )
        .await
        .expect("register node");

    let created = client
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_http_ctx")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_http_ctx"),
                    workspace_path: std::path::PathBuf::from("/tmp"),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: None,
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text("hello")),
        })
        .await
        .expect("create session");

    let (sess, act, lease_epoch) = loop {
        match tokio::time::timeout(std::time::Duration::from_secs(5), push_rx.recv())
            .await
            .expect("dispatch timeout")
            .expect("dispatch channel")
        {
            DaemonPushEvent::DispatchActivation {
                session,
                activation,
                lease_epoch,
                ..
            } => break (session, activation, lease_epoch),
            _ => continue,
        }
    };

    tunnel
        .accept_activation(
            SessionId::new(sess.metadata.id.clone()),
            ActivationId::new(act.metadata.id.clone()),
            lease_epoch,
            ConfigRevision::new_merged(
                "system".to_string(),
                ModelRequestSpec::new("gpt-4.1"),
                vec![],
            ),
            PermissionSnapshot::from_effective_policy(PermissionPolicyLayer::default()),
        )
        .await
        .expect("accept");

    let repeated_text = "CompressedPayload-".repeat(4096);
    tunnel
        .commit_batch(
            SessionId::new(sess.metadata.id.clone()),
            ActivationId::new(act.metadata.id.clone()),
            lease_epoch,
            ItemBatchKind::ModelOutput,
            Some(TurnId::new("turn_ctx_1")),
            Some("resp_ctx_1".to_string()),
            vec![Item::assistant_message(&repeated_text)],
            BatchCompanionEvent::TurnCompleted {
                response_id: Some("resp_ctx_1".to_string()),
                usage: Some(openresponses_rust::Usage {
                    input_tokens: 777,
                    output_tokens: 88,
                    total_tokens: 865,
                    input_tokens_details: openresponses_rust::InputTokensDetails {
                        cached_tokens: 0,
                    },
                    output_tokens_details: openresponses_rust::OutputTokensDetails {
                        reasoning_tokens: 0,
                    },
                }),
                duration_ms: Some(10),
            },
        )
        .await
        .expect("commit batch");

    // Lightweight BeginTurn (include_context = false) still returns latest_usage while keeping WS tiny
    let (_drained, effective_none, usage) = tunnel
        .begin_turn(
            SessionId::new(sess.metadata.id.clone()),
            ActivationId::new(act.metadata.id.clone()),
            lease_epoch,
            TurnId::new("turn_ctx_2"),
            false,
        )
        .await
        .expect("lightweight begin_turn");
    assert!(effective_none.is_none());
    let anchor = usage.expect("latest_usage must still be returned");
    assert_eq!(anchor.input_tokens, 777);

    // Daemon-dedicated HTTP context endpoint fetches full items transparently (with gzip/zstd)
    let daemon_ctx = client
        .get_daemon_session_context(&SessionId::new(created.session.metadata.id.clone()))
        .await
        .expect("http get_daemon_session_context");
    assert_eq!(daemon_ctx.effective_items.len(), 2);
    assert!(daemon_ctx.local_batches.is_empty());

    // Raw HTTP check: /sessions/{id}/context and /daemon/sessions/{id}/context honor Accept-Encoding: gzip,
    // while /watch SSE stays uncompressed
    let raw_http = reqwest::Client::builder()
        .no_gzip()
        .no_zstd()
        .build()
        .expect("raw reqwest");
    for path in [
        format!(
            "{base_url}/api/v1/sessions/{}/context?mode=full&include_batches=false",
            sess.metadata.id
        ),
        format!(
            "{base_url}/api/v1/daemon/sessions/{}/context?mode=full&include_batches=false",
            sess.metadata.id
        ),
    ] {
        let ctx_resp = raw_http
            .get(&path)
            .header("Accept-Encoding", "gzip")
            .send()
            .await
            .expect("raw context resp");
        assert_eq!(ctx_resp.status().as_u16(), 200, "path={path}");
        assert_eq!(
            ctx_resp
                .headers()
                .get("content-encoding")
                .and_then(|v| v.to_str().ok()),
            Some("gzip"),
            "path={path}"
        );
        let gz_bytes = ctx_resp.bytes().await.expect("gz bytes");
        assert!(
            gz_bytes.len() < 4_000,
            "gzipped 73KB text on {path} should be <4KB, got {}",
            gz_bytes.len()
        );
    }

    let sse_resp = raw_http
        .get(format!("{base_url}/api/v1/watch"))
        .header("Accept-Encoding", "gzip")
        .send()
        .await
        .expect("raw watch sse");
    assert_eq!(sse_resp.status().as_u16(), 200);
    assert!(sse_resp.headers().get("content-encoding").is_none());

    cancel.cancel();
}

#[tokio::test]
async fn test_daemon_context_endpoint_enforces_daemon_scope_and_isolation() {
    use ragents_apiserver::{ApiServerExtensions, AuthnPlugin};
    use ragents_client::connect_daemon_tunnel_with_token;
    use std::sync::Arc;

    struct ScopedAuthnPlugin;
    #[async_trait::async_trait]
    impl AuthnPlugin for ScopedAuthnPlugin {
        fn id(&self) -> &str {
            "scoped-test-authn"
        }

        async fn authenticate(&self, req: &AuthnRequest) -> Result<AuthnResponse, String> {
            let tok = req
                .headers
                .get("authorization")
                .and_then(|v| v.strip_prefix("Bearer "))
                .map(str::trim);
            match (req.scope, tok) {
                (AuthScope::ClientHttp, Some("tok-client-only")) => {
                    Ok(AuthnResponse::Authenticated {
                        principal: Principal {
                            kind: PrincipalKind::ClientUser,
                            subject: "client".into(),
                            tenant_id: "default".into(),
                            roles: vec!["admin".into()],
                            claims: BTreeMap::new(),
                        },
                    })
                }
                (AuthScope::DaemonTunnel, Some("tok-daemon-only")) => {
                    Ok(AuthnResponse::Authenticated {
                        principal: Principal {
                            kind: PrincipalKind::DaemonNode,
                            subject: "daemon".into(),
                            tenant_id: "default".into(),
                            roles: vec!["admin".into()],
                            claims: BTreeMap::new(),
                        },
                    })
                }
                _ => Ok(AuthnResponse::Unauthenticated {
                    message: "scope mismatch".into(),
                }),
            }
        }
    }

    let store = SqliteStore::open_in_memory().unwrap();
    let mut exts = ApiServerExtensions::new();
    exts.add_authn(Arc::new(ScopedAuthnPlugin));
    let state = ApiServerState::new(store, 5000).with_extensions(exts);
    let cancel = CancellationToken::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = serve_tcp(listener, state, cancel.clone()).await.unwrap();
    let base_url = format!("http://{addr}");

    let client_sdk = RagentsClient::new(&base_url).with_auth_token(Some("tok-client-only".into()));
    let daemon_sdk = RagentsClient::new(&base_url).with_auth_token(Some("tok-daemon-only".into()));

    let (tunnel, _rx) =
        connect_daemon_tunnel_with_token(&daemon_sdk.ws_tunnel_url(), Some("tok-daemon-only"))
            .await
            .expect("daemon token connects tunnel");
    tunnel
        .register_node(
            NodeId::new("node_scoped"),
            "host".into(),
            "linux".into(),
            "x86_64".into(),
            BTreeMap::new(),
            vec!["gpt-4.1".into()],
            Some("gpt-4.1".into()),
            vec![],
            2,
        )
        .await
        .unwrap();

    let created = client_sdk
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_scoped")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: NodeId::new("node_scoped"),
                    workspace_path: std::path::PathBuf::from("/tmp"),
                },
                sources: vec![],
                producer: None,
                desired_phase: DesiredSessionPhase::Open,
                system_prompt: None,
                model: Some(ModelRequestSpec::new("gpt-4.1")),
                extensions: vec![],
                permissions: PermissionPolicyLayer::default(),
                extra_tmp_dirs: vec![],
                tolerations: vec![],
                local_dev_extensions: vec![],
            },
            initial_message: Some(EnqueueSessionMessageRequest::from_text("hello scoped")),
        })
        .await
        .unwrap();
    let sid = SessionId::new(created.session.metadata.id);

    // ClientHttp token works on /api/v1/sessions/{id}/context, rejected on /api/v1/daemon/sessions/{id}/context
    assert_eq!(
        client_sdk
            .get_session_context(&sid)
            .await
            .expect("client context")
            .effective_items
            .len(),
        1
    );
    assert!(matches!(
        client_sdk.get_daemon_session_context(&sid).await,
        Err(ragents_client::ClientError::Api { status: 401, .. })
    ));

    // DaemonTunnel token works on /api/v1/daemon/sessions/{id}/context, rejected on /api/v1/sessions/{id}/context
    assert_eq!(
        daemon_sdk
            .get_daemon_session_context(&sid)
            .await
            .expect("daemon context")
            .effective_items
            .len(),
        1
    );
    assert!(matches!(
        daemon_sdk.get_session_context(&sid).await,
        Err(ragents_client::ClientError::Api { status: 401, .. })
    ));

    cancel.cancel();
}
