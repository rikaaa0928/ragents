use super::*;

#[test]
fn test_ext_repo_init_scaffold_and_build_registry_roundtrip() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("my-repo");
    let repo_manifest_path = init_extension_repo(
        &root,
        "acme",
        "ACME extensions",
        Some("https://example.com/acme".to_string()),
        false,
    )
    .unwrap();
    assert!(repo_manifest_path.is_file());
    assert!(init_extension_repo(&root, "local", "", None, false).is_err());

    let tool_dir = scaffold_new_extension(
        &root,
        "hello_tool",
        ExtensionKind::SessionWasm,
        "0.1.0",
        "Hello scaffold tool",
    )
    .unwrap();
    assert!(tool_dir.join("Cargo.toml").is_file());
    assert!(tool_dir.join("ragent-ext.toml").is_file());
    assert!(tool_dir.join("wit/ragent-extension.wit").is_file());
    assert!(tool_dir.join("src/lib.rs").is_file());

    let tool_src = std::fs::read_to_string(tool_dir.join("src/lib.rs")).unwrap();
    assert!(tool_src.contains("exports::ragent::extension::lifecycle::Guest"));
    assert!(tool_src.contains("agent.prepare"));
    assert!(tool_src.contains("tools.call"));
    assert!(
        tool_src.contains("\"kind\": \"transform\"") || tool_src.contains("kind: \"transform\"")
    );

    let ic_dir = scaffold_new_extension(
        &root,
        "audit_guard",
        ExtensionKind::DaemonInterceptor,
        "0.2.0",
        "Audit interceptor",
    )
    .unwrap();
    let ic_src = std::fs::read_to_string(ic_dir.join("src/lib.rs")).unwrap();
    assert!(ic_src.contains("exports::ragent::extension::lifecycle::Guest"));
    assert!(ic_src.contains("EVALUATE_PERMISSION_HOOK: &str = \"evaluate_permission\""));
    assert!(ic_src.contains("\"decision\": \"abstain\""));

    // Verify metadata / hook payloads against real ragents-core & ragents-protocol types
    let tool_meta: ragents_core::hooks::protocol::ExtensionMetadata = serde_json::from_value(
        serde_json::json!({
            "id": "hello_tool",
            "version": "0.1.0",
            "subscriptions": [
                { "hook": "agent.prepare", "kind": "transform", "priority": 100, "failure": "abort" },
                { "hook": "tools.call", "kind": "action", "priority": 100, "failure": "abort" }
            ]
        }),
    )
    .unwrap();
    assert_eq!(tool_meta.subscriptions.len(), 2);

    let prep_res: ragents_core::hooks::protocol::HookResult = serde_json::from_value(
        serde_json::json!({
            "action": "continue",
            "payload": {
                "tools": [{
                    "enabled": true,
                    "concurrency_safe": true,
                    "name": "hello_tool_echo",
                    "description": "Echo",
                    "parameters": { "type": "object", "properties": { "text": { "type": "string" } }, "required": ["text"] }
                }]
            }
        }),
    )
    .unwrap();
    let prep_out: ragents_core::hooks::protocol::ExtensionPrepareOutput =
        serde_json::from_value(prep_res.payload.unwrap()).unwrap();
    assert_eq!(prep_out.tools.len(), 1);
    assert_eq!(prep_out.tools[0].definition.name, "hello_tool_echo");

    let ic_meta: ragents_core::hooks::protocol::ExtensionMetadata = serde_json::from_value(
        serde_json::json!({
            "id": "audit_guard",
            "version": "0.2.0",
            "subscriptions": [
                { "hook": "evaluate_permission", "kind": "action", "priority": 100, "failure": "abort" }
            ]
        }),
    )
    .unwrap();
    assert_eq!(ic_meta.subscriptions[0].hook, "evaluate_permission");

    let ic_outcome: PermissionInterceptOutcome =
        serde_json::from_value(serde_json::json!({ "decision": "abstain" })).unwrap();
    assert!(matches!(ic_outcome, PermissionInterceptOutcome::Abstain));

    // Place mock compiled wasm files at manifest wasm_file paths and build 4-layer registry
    let tool_wasm = tool_dir.join("target/wasm32-wasip2/release/ragent_hello_tool_extension.wasm");
    let ic_wasm = ic_dir.join("target/wasm32-wasip2/release/ragent_audit_guard_extension.wasm");
    std::fs::create_dir_all(tool_wasm.parent().unwrap()).unwrap();
    std::fs::create_dir_all(ic_wasm.parent().unwrap()).unwrap();
    std::fs::write(&tool_wasm, b"mock-wasm-tool").unwrap();
    std::fs::write(&ic_wasm, b"mock-wasm-ic").unwrap();

    let dist = tmp.path().join("dist");
    let index = build_and_publish_registry(&BuildRegistryOptions {
        extensions_root: root,
        out_dir: dist.clone(),
        base_url: "https://acme.example.com/exts".to_string(),
        relative_urls: true,
        only: None,
        version_override: None,
        skip_cargo: true,
    })
    .unwrap();

    assert_eq!(index.repo.name, "acme");
    assert_eq!(index.extensions.len(), 2);
    assert_eq!(
        index.extensions["hello_tool"].latest,
        SemVer::parse("0.1.0").unwrap()
    );
    assert_eq!(
        index.extensions["audit_guard"].kind,
        ExtensionKind::DaemonInterceptor
    );
    assert!(dist.join("blobs/hello_tool-0.1.0.wasm.sha256").is_file());
    assert!(dist.join("collection.toml").is_file());

    let pkg_raw = std::fs::read_to_string(dist.join("packages/hello_tool.json")).unwrap();
    let pkg: RegistryPackageJson = serde_json::from_str(&pkg_raw).unwrap();
    assert_eq!(
        pkg.versions["0.1.0"].wasm_url,
        "blobs/hello_tool-0.1.0.wasm"
    );
}

#[tokio::test]
async fn test_ext_scaffold_real_wasm_compile_and_runtime_invoke_if_target_installed() {
    let has_wasm_target = Command::new("rustup")
        .args(["target", "list", "--installed"])
        .output()
        .ok()
        .is_some_and(|o| {
            o.status.success()
                && String::from_utf8_lossy(&o.stdout)
                    .lines()
                    .any(|l| l.trim() == "wasm32-wasip2")
        });
    if !has_wasm_target {
        eprintln!("skipping real wasm32-wasip2 scaffold compile test (target not installed)");
        return;
    }

    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("real-repo");
    init_extension_repo(
        &root,
        "acme",
        "Real WASM scaffold test",
        Some("https://example.com/acme".to_string()),
        false,
    )
    .unwrap();
    scaffold_new_extension(
        &root,
        "hello_tool",
        ExtensionKind::SessionWasm,
        "0.1.0",
        "Hello tool",
    )
    .unwrap();
    scaffold_new_extension(
        &root,
        "audit_guard",
        ExtensionKind::DaemonInterceptor,
        "0.2.0",
        "Audit guard",
    )
    .unwrap();

    let dist = tmp.path().join("dist");
    let index = build_and_publish_registry(&BuildRegistryOptions {
        extensions_root: root,
        out_dir: dist.clone(),
        base_url: "https://example.com/acme".to_string(),
        relative_urls: true,
        only: None,
        version_override: None,
        skip_cargo: false,
    })
    .unwrap();
    assert_eq!(index.extensions.len(), 2);

    // Load and execute the compiled SessionWasm component via ragents-core WasmPlugin
    let work_dir = tmp.path().join("work");
    std::fs::create_dir_all(&work_dir).unwrap();
    let plugin = ragents_core::hooks::runtime::WasmPlugin::load_from_file_with_workspace(
        "hello_tool",
        &dist.join("blobs/hello_tool-0.1.0.wasm"),
        &work_dir,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(plugin.metadata().id, "hello_tool");
    assert_eq!(plugin.metadata().subscriptions.len(), 2);
    plugin.initialize(&serde_json::json!({})).await.unwrap();

    let prep_raw = plugin
        .invoke(&ragents_core::hooks::protocol::HookRequest {
            hook: ragents_core::hooks::protocol::HOOK_AGENT_PREPARE.to_string(),
            protocol_version: 1,
            invocation_id: 1,
            iteration: None,
            payload: serde_json::json!({}),
        })
        .await
        .unwrap();
    let prep_res: ragents_core::hooks::protocol::HookResult =
        serde_json::from_value(prep_raw).unwrap();
    assert_eq!(
        prep_res.action,
        ragents_core::hooks::protocol::HookAction::Continue
    );
    let prep_out: ragents_core::hooks::protocol::ExtensionPrepareOutput =
        serde_json::from_value(prep_res.payload.unwrap()).unwrap();
    assert_eq!(prep_out.tools.len(), 1);
    assert_eq!(prep_out.tools[0].definition.name, "hello_tool_echo");

    let call_raw = plugin
        .invoke(&ragents_core::hooks::protocol::HookRequest {
            hook: ragents_core::hooks::protocol::HOOK_TOOLS_CALL.to_string(),
            protocol_version: 1,
            invocation_id: 2,
            iteration: None,
            payload: serde_json::json!({
                "call_id": "call_1",
                "tool_id": "hello_tool_echo",
                "name": "hello_tool_echo",
                "arguments": { "text": "hello-scaffold" }
            }),
        })
        .await
        .unwrap();
    let call_res: ragents_core::hooks::protocol::HookResult =
        serde_json::from_value(call_raw).unwrap();
    let call_payload = call_res.payload.unwrap();
    assert_eq!(call_payload["success"], serde_json::json!(true));
    assert_eq!(call_payload["output"], serde_json::json!("hello-scaffold"));
    assert!(call_payload["error"].is_null());
    plugin.shutdown().await.unwrap();

    // Load and execute the compiled DaemonInterceptor component via ControlPluginRunner
    let runner = ragents_core::control_plugin::ControlPluginRunner::new();
    let ic_res = runner
        .invoke(
            "audit_guard",
            &ragents_protocol::ExtensionDriverConfig::Wasm {
                path: dist.join("blobs/audit_guard-0.2.0.wasm"),
                allowed_dirs: vec![],
            },
            5_000,
            &ragents_protocol::ControlHookInvocation {
                hook_name: "evaluate_permission".to_string(),
                plugin_config: serde_json::json!({}),
                payload: serde_json::json!({
                    "node_id": "node-1",
                    "session_id": "sess-1",
                    "activation_id": "act-1",
                    "extension_id": "shell",
                    "capability": { "type": "file_read", "path": "/tmp/foo" }
                }),
            },
        )
        .await
        .unwrap();
    assert!(ic_res.ok);
    let outcome: PermissionInterceptOutcome = serde_json::from_value(ic_res.output).unwrap();
    assert!(matches!(outcome, PermissionInterceptOutcome::Abstain));
}
