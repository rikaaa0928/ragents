use ragents_protocol::{ExtensionKind, SemVer};

pub(super) const WIT_EXTENSION_CONTRACT: &str = include_str!("../../../wit/ragent-extension.wit");

pub(super) fn render_extension_cargo_toml(pkg_name: &str, version: SemVer) -> String {
    format!(
        r#"[package]
name = "{pkg_name}"
version = "{version}"
edition = "2021"

[lib]
crate-type = ["cdylib"]

[dependencies]
serde = {{ version = "1.0", features = ["derive"] }}
serde_json = "1.0"
wit-bindgen = "0.46.0"
"#
    )
}

pub(super) fn render_extension_lib_rs(name: &str, _version: &str, kind: ExtensionKind) -> String {
    match kind {
        ExtensionKind::SessionWasm => format!(
            r#"use serde::{{Deserialize, Serialize}};

wit_bindgen::generate!({{
    path: "wit",
    world: "plugin",
}});

const AGENT_PREPARE_HOOK: &str = "agent.prepare";
const TOOLS_CALL_HOOK: &str = "tools.call";

struct ScaffoldExtension;

#[derive(Serialize)]
struct Metadata<'a> {{
    id: &'a str,
    version: &'a str,
    subscriptions: Vec<Subscription<'a>>,
}}

#[derive(Serialize)]
struct Subscription<'a> {{
    hook: &'a str,
    kind: &'a str,
    priority: i32,
    failure: &'a str,
}}

#[derive(Deserialize)]
struct HookRequest {{
    hook: String,
    payload: serde_json::Value,
}}

#[derive(Deserialize)]
struct ToolCallRequest {{
    name: String,
    arguments: serde_json::Value,
}}

#[derive(Serialize)]
struct ToolResult {{
    success: bool,
    output: String,
    error: Option<String>,
}}

impl exports::ragent::extension::lifecycle::Guest for ScaffoldExtension {{
    fn metadata() -> String {{
        serde_json::to_string(&Metadata {{
            id: "{name}",
            version: env!("CARGO_PKG_VERSION"),
            subscriptions: vec![
                Subscription {{
                    hook: AGENT_PREPARE_HOOK,
                    kind: "transform",
                    priority: 100,
                    failure: "abort",
                }},
                Subscription {{
                    hook: TOOLS_CALL_HOOK,
                    kind: "action",
                    priority: 100,
                    failure: "abort",
                }},
            ],
        }})
        .unwrap_or_default()
    }}

    fn initialize(_config: String) -> Result<(), String> {{
        Ok(())
    }}

    fn invoke(request: String) -> Result<String, String> {{
        let req: HookRequest =
            serde_json::from_str(&request).map_err(|e| format!("invalid hook request: {{e}}"))?;
        match req.hook.as_str() {{
            AGENT_PREPARE_HOOK => {{
                let tools = vec![serde_json::json!({{
                    "enabled": true,
                    "concurrency_safe": true,
                    "name": "{name}_echo",
                    "description": "Echo input payload from {name} extension",
                    "parameters": {{
                        "type": "object",
                        "properties": {{
                            "text": {{ "type": "string" }}
                        }},
                        "required": ["text"]
                    }}
                }})];
                Ok(serde_json::json!({{
                    "action": "continue",
                    "payload": {{ "tools": tools }}
                }})
                .to_string())
            }}
            TOOLS_CALL_HOOK => {{
                let call: ToolCallRequest = serde_json::from_value(req.payload)
                    .map_err(|e| format!("invalid tool payload: {{e}}"))?;
                if call.name != "{name}_echo" {{
                    return Err(format!("unknown tool '{{}}'", call.name));
                }}
                let text = call
                    .arguments
                    .get("text")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .to_string();
                let res = ToolResult {{
                    success: true,
                    output: text,
                    error: None,
                }};
                Ok(serde_json::json!({{
                    "action": "continue",
                    "payload": res
                }})
                .to_string())
            }}
            other => Err(format!("unsupported hook: {{other}}")),
        }}
    }}

    fn shutdown() {{}}
}}

export!(ScaffoldExtension);
"#
        ),
        ExtensionKind::DaemonInterceptor => format!(
            r#"use serde::{{Deserialize, Serialize}};

wit_bindgen::generate!({{
    path: "wit",
    world: "plugin",
}});

const EVALUATE_PERMISSION_HOOK: &str = "evaluate_permission";

struct ScaffoldInterceptor;

#[derive(Serialize)]
struct Metadata<'a> {{
    id: &'a str,
    version: &'a str,
    subscriptions: Vec<Subscription<'a>>,
}}

#[derive(Serialize)]
struct Subscription<'a> {{
    hook: &'a str,
    kind: &'a str,
    priority: i32,
    failure: &'a str,
}}

#[derive(Deserialize)]
struct HookRequest {{
    hook: String,
    #[allow(dead_code)]
    payload: serde_json::Value,
}}

impl exports::ragent::extension::lifecycle::Guest for ScaffoldInterceptor {{
    fn metadata() -> String {{
        serde_json::to_string(&Metadata {{
            id: "{name}",
            version: env!("CARGO_PKG_VERSION"),
            subscriptions: vec![Subscription {{
                hook: EVALUATE_PERMISSION_HOOK,
                kind: "action",
                priority: 100,
                failure: "abort",
            }}],
        }})
        .unwrap_or_default()
    }}

    fn initialize(_config: String) -> Result<(), String> {{
        Ok(())
    }}

    fn invoke(request: String) -> Result<String, String> {{
        let req: HookRequest =
            serde_json::from_str(&request).map_err(|e| format!("invalid hook request: {{e}}"))?;
        let _ = req.hook.as_str();
        Ok(serde_json::json!({{
            "action": "continue",
            "payload": {{ "decision": "abstain" }}
        }})
        .to_string())
    }}

    fn shutdown() {{}}
}}

export!(ScaffoldInterceptor);
"#
        ),
    }
}
