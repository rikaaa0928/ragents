use super::*;
use crate::server::tunnel::handle_daemon_message;
use crate::store::SqliteStore;
use std::collections::BTreeMap;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn test_handle_daemon_message_rejects_stale_conn_heartbeat() {
    let store = SqliteStore::open_in_memory().expect("open store");
    let state = ApiServerState::new(store, 30_000);
    let node_id = NodeId::new("node_fenced");

    let (tx1, mut rx1) = mpsc::unbounded_channel();
    let cancel1 = CancellationToken::new();
    let mut reg1 = None;

    // 1. conn_id = 1 registers node_fenced
    handle_daemon_message(
        &state,
        1,
        &cancel1,
        &tx1,
        &mut reg1,
        DaemonToServerMessage::RegisterNode {
            request_id: "reg_1".into(),
            node_id: node_id.clone(),
            hostname: "h".into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            labels: BTreeMap::new(),
            taints: vec![],
            local_models: vec!["gpt-4.1".into()],
            use_cluster_models: true,
            default_model: Some("gpt-4.1".into()),
            default_system_prompt: None,
            default_permissions: PermissionPolicyLayer::default(),
            installed_extensions: vec![],
            allowed_workspace_dirs: vec!["/tmp".into()],
            max_concurrent_runners: 4,
            running_activation_ids: Some(vec![]),
        },
    );
    let _ = rx1.recv().await.expect("reg 1 reply");

    // 2. conn_id = 2 re-registers node_fenced -> supersedes and cancels conn_id = 1
    let (tx2, mut rx2) = mpsc::unbounded_channel();
    let cancel2 = CancellationToken::new();
    let mut reg2 = None;
    handle_daemon_message(
        &state,
        2,
        &cancel2,
        &tx2,
        &mut reg2,
        DaemonToServerMessage::RegisterNode {
            request_id: "reg_2".into(),
            node_id: node_id.clone(),
            hostname: "h".into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            labels: BTreeMap::new(),
            taints: vec![],
            local_models: vec!["gpt-4.1".into()],
            use_cluster_models: true,
            default_model: Some("gpt-4.1".into()),
            default_system_prompt: None,
            default_permissions: PermissionPolicyLayer::default(),
            installed_extensions: vec![],
            allowed_workspace_dirs: vec!["/tmp".into()],
            max_concurrent_runners: 4,
            running_activation_ids: Some(vec![]),
        },
    );
    let _ = rx2.recv().await.expect("reg 2 reply");
    assert!(cancel1.is_cancelled());

    // 3. Create session & accept activation on conn_id = 2
    let (created, _) = state
        .store
        .create_session(CreateSessionRequest {
            session_id: Some(SessionId::new("sess_fenced")),
            labels: BTreeMap::new(),
            spec: SessionSpec {
                scheduling: SchedulingMode::Pinned {
                    node_id: node_id.clone(),
                    workspace_path: "/tmp".into(),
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
            initial_message: Some(EnqueueSessionMessageRequest::from_text("go")),
        })
        .expect("create sess");
    let act_id = created.spawned_activation_id.expect("spawned act");
    let act = state.store.get_activation(&act_id).unwrap().unwrap();
    state
        .store
        .accept_activation(
            &SessionId::new("sess_fenced"),
            &act_id,
            act.status.lease_epoch,
            ConfigRevision::new_merged("sys".into(), ModelRequestSpec::new("gpt-4.1"), vec![]),
            PermissionSnapshot::from_effective_policy(PermissionPolicyLayer::default()),
        )
        .expect("accept act");

    // 4. Even if conn_id = 1 still delivers an already-buffered stale Heartbeat with empty running_activation_ids,
    //    it MUST be rejected and MUST NOT interrupt `act_id`!
    handle_daemon_message(
        &state,
        1,
        &cancel1,
        &tx1,
        &mut reg1,
        DaemonToServerMessage::Heartbeat {
            request_id: "hb_stale_1".into(),
            node_id: node_id.clone(),
            active_runners: 0,
            running_activation_ids: Some(vec![]),
            installed_extensions: None,
        },
    );
    match rx1.recv().await.expect("stale hb reply") {
        ServerToDaemonMessage::Ack { ok, error, .. } => {
            assert!(!ok);
            assert!(error
                .unwrap_or_default()
                .contains("stale tunnel connection"));
        }
        other => panic!("expected Ack error, got {other:?}"),
    }

    let act_after = state.store.get_activation(&act_id).unwrap().unwrap();
    assert_eq!(act_after.status.phase, ActivationPhase::Running);
}
