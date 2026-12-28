#[cfg(unix)]
#[tokio::test]
async fn test_serve_uds_and_daemon_tunnel_over_unix_socket() {
    use ragents_apiserver::{
        serve_uds, ApiServerExtensions, ApiServerState, SqliteStore, StaticTokenAuthnPlugin,
    };
    use ragents_client::{connect_daemon_tunnel_with_token, RagentsClient};
    use ragents_protocol::{NodeId, NodePhase, NodeSpec};
    use std::sync::Arc;
    use tokio_util::sync::CancellationToken;

    struct TempDirGuard(std::path::PathBuf);
    impl Drop for TempDirGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    let dir = TempDirGuard(std::path::PathBuf::from(format!(
        "/tmp/rga-test-{}",
        uuid::Uuid::now_v7().simple()
    )));
    std::fs::create_dir_all(&dir.0).expect("mkdir");
    let sock_path = dir.0.join("api.sock");
    let listener = tokio::net::UnixListener::bind(&sock_path).expect("bind uds");

    let store = SqliteStore::open_in_memory().expect("open store");
    let mut exts = ApiServerExtensions::new();
    exts.add_authn(Arc::new(StaticTokenAuthnPlugin::new("uds-tok".to_string())));
    let state = ApiServerState::new(store, 30_000).with_extensions(exts);
    let cancel = CancellationToken::new();
    serve_uds(listener, state, cancel.clone())
        .await
        .expect("serve_uds");

    let client = RagentsClient::new(format!("unix://{}", sock_path.display()))
        .with_auth_token(Some("uds-tok".to_string()));
    assert_eq!(client.unix_socket_path(), Some(sock_path.as_path()));
    let (tunnel, _rx) = connect_daemon_tunnel_with_token(&client.ws_tunnel_url(), Some("uds-tok"))
        .await
        .expect("connect uds tunnel");

    let reply = tunnel
        .register_node_with_spec(
            NodeId::new("node-uds-test"),
            "h".into(),
            "linux".into(),
            "x86_64".into(),
            NodeSpec {
                local_models: vec!["gpt-4.1".into()],
                local_default_model: Some("gpt-4.1".into()),
                allowed_workspace_dirs: vec!["/tmp".into()],
                ..Default::default()
            },
            vec![],
            Some(vec![]),
        )
        .await
        .expect("register node over uds");
    assert_eq!(reply.node.status.phase, NodePhase::Ready);

    let nodes = client.list_nodes().await.expect("list nodes over uds");
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].metadata.id, "node-uds-test");

    cancel.cancel();
}
