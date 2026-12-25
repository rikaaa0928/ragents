use super::*;
use exports::ragent::extension::lifecycle::Guest;

#[test]
fn test_default_sync_and_async_timeouts_and_schema() {
    ShellExtension::initialize("{}".to_string()).unwrap();
    assert_eq!(FALLBACK_TIMEOUT_SECONDS, 600);
    assert_eq!(
        resolve_timeout_ms(&serde_json::json!({}), true).unwrap(),
        600_000
    );
    assert_eq!(
        resolve_timeout_ms(&serde_json::json!({}), false).unwrap(),
        0
    );
    assert_eq!(
        resolve_timeout_ms(&serde_json::json!({"timeout": 0}), true).unwrap(),
        0
    );
    assert_eq!(
        resolve_timeout_ms(&serde_json::json!({"timeout_seconds": 15}), false).unwrap(),
        15_000
    );
    assert!(resolve_timeout_ms(&serde_json::json!({"timeout": -1}), true).is_err());

    let prep_raw = ShellExtension::invoke(
        serde_json::json!({ "hook": "agent.prepare", "payload": {} }).to_string(),
    )
    .unwrap();
    let prep: serde_json::Value = serde_json::from_str(&prep_raw).unwrap();
    let shell_tool = prep["payload"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "shell")
        .unwrap();
    let desc = shell_tool["description"].as_str().unwrap();
    assert!(desc.contains("600s"), "desc: {desc}");
    assert!(desc.contains("no default timeout"), "desc: {desc}");
}
