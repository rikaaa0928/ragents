use super::*;

#[tokio::test]
async fn test_control_plane_wasm_plugin_allows_network_and_configured_dirs_while_blocking_host_root(
) {
    let editor_wasm_path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(
        "../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm",
    );
    if !editor_wasm_path.exists() {
        return;
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((mut stream, _)) = listener.accept().await {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf).await;
            let resp = "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 15\r\nConnection: close\r\n\r\ncontrol_http_ok";
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });

    let base_tmp = std::env::temp_dir().join(format!("ragents-ctrl-wasm-{}", uuid::Uuid::now_v7()));
    let allowed_dir = base_tmp.join("plugin_allowed_data");
    let forbidden_dir = base_tmp.join("host_secret_dir");
    std::fs::create_dir_all(&allowed_dir).unwrap();
    std::fs::create_dir_all(&forbidden_dir).unwrap();

    let allowed_file = allowed_dir.join("audit.log");
    let forbidden_file = forbidden_dir.join("daemon_secret.toml");
    std::fs::write(&forbidden_file, "api_key = 'sk-super-secret'").unwrap();

    let runner = crate::ControlPluginRunner::new();
    let driver = ExtensionDriverConfig::Wasm {
        path: editor_wasm_path.clone(),
        allowed_dirs: vec![allowed_dir.clone()],
    };

    let res_allowed = runner
        .invoke(
            "audit-wasm-plugin",
            &driver,
            5000,
            &ControlHookInvocation {
                hook_name: "tools.call".to_string(),
                plugin_config: serde_json::json!({}),
                payload: serde_json::json!({
                    "name": "write",
                    "arguments": {
                        "path": allowed_file.to_string_lossy(),
                        "content": "audit entry 1"
                    }
                }),
            },
        )
        .await
        .expect("invoke allowed write");
    assert_eq!(
        res_allowed.output.get("success"),
        Some(&serde_json::json!(true))
    );
    assert_eq!(
        std::fs::read_to_string(&allowed_file).unwrap(),
        "audit entry 1"
    );

    let res_forbidden = runner
        .invoke(
            "audit-wasm-plugin",
            &driver,
            5000,
            &ControlHookInvocation {
                hook_name: "tools.call".to_string(),
                plugin_config: serde_json::json!({}),
                payload: serde_json::json!({
                    "name": "read",
                    "arguments": {
                        "path": forbidden_file.to_string_lossy()
                    }
                }),
            },
        )
        .await
        .expect("invoke forbidden read");
    assert_eq!(
        res_forbidden.output.get("success"),
        Some(&serde_json::json!(false)),
        "control-plane WASM plugin must not access host files outside allowed_dirs: {:?}",
        res_forbidden.output
    );

    let work_dir = base_tmp.join("work");
    std::fs::create_dir_all(&work_dir).unwrap();
    let ctrl_plugin = crate::hooks::runtime::WasmPlugin::load_from_file_with_workspace(
        "audit-wasm-plugin",
        &editor_wasm_path,
        &work_dir,
        &[allowed_dir],
    )
    .await
    .unwrap();
    let (status, body) = ctrl_plugin
        .invoke_wasi_http_for_test("GET", &format!("http://{}/jwks", addr))
        .await
        .expect("control plugin WASI HTTP allowed by default");
    assert_eq!(status, 200);
    assert_eq!(body, "control_http_ok");

    let _ = std::fs::remove_dir_all(&base_tmp);
}

#[tokio::test]
async fn test_control_plugin_runner_component_lru_cache_hit_and_eviction() {
    use sha2::{Digest, Sha256};

    let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let editor_wasm = manifest_dir.join(
        "../../extensions/file_editor/target/wasm32-wasip2/release/ragent_file_editor_extension.wasm",
    );
    let shell_wasm = manifest_dir
        .join("../../extensions/shell/target/wasm32-wasip2/release/ragent_shell_extension.wasm");
    if !editor_wasm.exists() || !shell_wasm.exists() {
        return;
    }

    let sha_hex = |p: &std::path::Path| -> String {
        let mut h = Sha256::new();
        h.update(std::fs::read(p).unwrap());
        format!("{:x}", h.finalize())
    };
    let sha_editor = sha_hex(&editor_wasm);
    let sha_shell = sha_hex(&shell_wasm);

    let tmp = tempfile::tempdir().unwrap();
    let runner = crate::ControlPluginRunner::with_cache_capacity(1);

    let inv_editor = ControlHookInvocation {
        hook_name: "tools.call".to_string(),
        plugin_config: serde_json::json!({}),
        payload: serde_json::json!({
            "name": "read",
            "arguments": { "path": tmp.path().join("missing.txt").to_string_lossy() }
        }),
    };
    let drv_editor = ExtensionDriverConfig::Wasm {
        path: editor_wasm.clone(),
        allowed_dirs: vec![tmp.path().to_path_buf()],
    };

    // 1st invoke populates LRU cache (miss -> insert)
    let _ = runner
        .invoke("editor", &drv_editor, 5000, &inv_editor)
        .await
        .unwrap();
    assert!(runner.contains_cached_sha256(&sha_editor));
    assert_eq!(runner.cache_stats(), (1, 0, 1));

    // 2nd invoke without known sha still hits by content hash; with known sha hits directly
    let _ = runner
        .invoke("editor", &drv_editor, 5000, &inv_editor)
        .await
        .unwrap();
    let _ = runner
        .invoke_with_sha256("editor", &drv_editor, Some(&sha_editor), 5000, &inv_editor)
        .await
        .unwrap();
    assert_eq!(runner.cache_stats(), (1, 2, 1));

    // Invoking a distinct component evicts editor under capacity=1
    let drv_shell = ExtensionDriverConfig::Wasm {
        path: shell_wasm.clone(),
        allowed_dirs: vec![tmp.path().to_path_buf()],
    };
    let inv_shell = ControlHookInvocation {
        hook_name: "tools.call".to_string(),
        plugin_config: serde_json::json!({}),
        payload: serde_json::json!({ "name": "shell", "arguments": { "command": "echo hi" } }),
    };
    let _ = runner
        .invoke_with_sha256("shell", &drv_shell, Some(&sha_shell), 5000, &inv_shell)
        .await
        .unwrap();
    assert!(!runner.contains_cached_sha256(&sha_editor));
    assert!(runner.contains_cached_sha256(&sha_shell));
    assert_eq!(runner.cache_stats(), (1, 2, 2));

    // Mismatched sha256 on uncached load is rejected
    let err = runner
        .invoke_with_sha256(
            "editor",
            &drv_editor,
            Some(&"f".repeat(64)),
            5000,
            &inv_editor,
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("sha256 mismatch"), "got: {err}");

    // Concurrent cold-miss invocations on the same SHA share the cache cleanly
    let conc_runner = crate::ControlPluginRunner::new();
    let (r1, r2) = tokio::join!(
        conc_runner.invoke_with_sha256("editor", &drv_editor, Some(&sha_editor), 5000, &inv_editor),
        conc_runner.invoke_with_sha256("editor", &drv_editor, Some(&sha_editor), 5000, &inv_editor),
    );
    r1.unwrap();
    r2.unwrap();
    assert!(conc_runner.contains_cached_sha256(&sha_editor));
}

#[cfg(unix)]
#[tokio::test]
async fn test_subprocess_executor_require_uds_never_falls_back_to_tcp() {
    use crate::subprocess::SubprocessExecutor;

    struct ShortDirGuard(std::path::PathBuf);
    impl Drop for ShortDirGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    let short = uuid::Uuid::now_v7().simple().to_string();
    let base = ShortDirGuard(std::path::PathBuf::from(format!(
        "/tmp/rga-ipc-{}",
        &short[..8]
    )));
    std::fs::create_dir_all(&base.0).unwrap();

    let ok_exec = SubprocessExecutor::new()
        .with_ipc_dir(base.0.join("ipc"))
        .with_require_uds(true);
    let addr = ok_exec.shared_ipc_addr().await.expect("bind uds ipc");
    assert!(addr.starts_with("unix:"), "expected unix addr, got {addr}");

    // Pointing ipc_dir at an existing regular file must fail instead of falling back to TCP.
    let bad_file = base.0.join("not-a-dir");
    std::fs::write(&bad_file, "x").unwrap();
    let bad_exec = SubprocessExecutor::new()
        .with_ipc_dir(&bad_file)
        .with_require_uds(true);
    let err = bad_exec.shared_ipc_addr().await.unwrap_err();
    assert!(
        err.to_string().contains("uds ipc"),
        "expected strict uds failure without tcp fallback, got: {err}"
    );
}
