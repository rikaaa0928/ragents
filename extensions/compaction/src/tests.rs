use super::*;
use crate::exports::ragent::extension::lifecycle::Guest;
use base64::Engine;

fn fake_png_with_dimensions(w: u32, h: u32) -> String {
    // Minimal PNG signature + IHDR chunk (enough for imagesize::blob_size)
    let mut bytes = Vec::with_capacity(24);
    bytes.extend_from_slice(b"\x89PNG\r\n\x1a\n");
    bytes.extend_from_slice(&13u32.to_be_bytes());
    bytes.extend_from_slice(b"IHDR");
    bytes.extend_from_slice(&w.to_be_bytes());
    bytes.extend_from_slice(&h.to_be_bytes());
    bytes.extend_from_slice(&[8, 2, 0, 0, 0, 0, 0, 0, 0]);
    format!(
        "data:image/png;base64,{}",
        base64::engine::general_purpose::STANDARD.encode(&bytes)
    )
}

#[test]
fn test_image_token_estimation_and_serialization() {
    assert_eq!(estimate_image_tokens_from_dimensions(0, 0), 1600);
    assert_eq!(estimate_image_tokens_from_dimensions(384, 384), 258);
    assert_eq!(estimate_image_tokens_from_dimensions(1280, 720), 1196);
    assert_eq!(estimate_image_tokens_from_dimensions(2048, 2048), 4784);
    assert_eq!(estimate_image_tokens_from_dimensions(4000, 3000), 6192);

    let url_1280 = fake_png_with_dimensions(1280, 720);
    let msg_item = json!({
        "type": "message",
        "role": "user",
        "content": [
            { "type": "input_text", "text": "inspect this" },
            { "type": "input_image", "image_url": url_1280 }
        ]
    });
    assert_eq!(estimate_item_tokens(&msg_item), 3 + 1196);

    let tool_out_item = json!({
        "type": "function_call_output",
        "call_id": "call_v1",
        "output": [
            { "type": "input_text", "text": "Image Metadata: 1280x720" },
            { "type": "input_image", "image_url": url_1280 }
        ]
    });
    assert_eq!(estimate_item_tokens(&tool_out_item), 6 + 1196);

    let serialized = helpers::serialize_conversation(&[msg_item, tool_out_item]);
    assert!(serialized.contains("[User]: inspect this\n[1 image attachment(s)]"));
    assert!(serialized.contains("[Tool result]: Image Metadata: 1280x720\n[1 image attachment(s)]"));

    let mut ops = FileOps::default();
    extract_file_ops_from_items(
        &[
            json!({"type": "function_call", "name": "read", "arguments": "{\"path\":\"a.rs\"}"}),
            json!({"type": "function_call", "name": "write", "arguments": "{\"path\":\"b.rs\"}"}),
            json!({"type": "function_call", "name": "edit", "arguments": "{\"path\":\"c.rs\"}"}),
        ],
        &mut ops,
    );
    let (reads, mods) = compute_file_lists(&ops);
    assert_eq!(reads, vec!["a.rs".to_string()]);
    assert_eq!(mods, vec!["b.rs".to_string(), "c.rs".to_string()]);
}

#[test]
fn test_compaction_usage_anchor_and_trailing_delta() {
    CompactionExtension::initialize(
        json!({
            "enabled": true,
            "trigger_tokens": 500,
            "keep_recent_tokens": 10
        })
        .to_string(),
    )
    .unwrap();

    // Seed from previous activation: 2 items produced 480 real API input_tokens
    CompactionExtension::invoke(
        json!({
            "hook": "model.response.observe",
            "payload": {
                "seed": true,
                "input_item_count": 2,
                "usage": { "input_tokens": 480, "output_tokens": 10, "total_tokens": 490 }
            }
        })
        .to_string(),
    )
    .unwrap();

    // Now 3 items exist (2 anchored items + 1 user message of 100 chars = 25 tokens) -> 480 + 25 = 505 >= 500 triggers!
    let items = vec![
        json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": "hi"}]}),
        json!({"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "ok"}]}),
        json!({
            "type": "message",
            "role": "user",
            "content": [{"type": "input_text", "text": "Please summarize everything in this session now! Padding text to reach exactly 100 chars total.."}]
        }),
    ];
    let out_raw = CompactionExtension::invoke(
        json!({
            "hook": "context.project.prepare",
            "payload": items
        })
        .to_string(),
    )
    .unwrap();
    let out: Value = serde_json::from_str(&out_raw).unwrap();
    assert_eq!(out["action"], "stop");
    assert!(out["payload"]["tokens_before"].as_u64().unwrap() >= 500);
}

fn large_fake_png_with_dimensions(w: u32, h: u32, payload_bytes: usize) -> String {
    let mut bytes = Vec::with_capacity(24 + payload_bytes);
    bytes.extend_from_slice(b"\x89PNG\r\n\x1a\n");
    bytes.extend_from_slice(&13u32.to_be_bytes());
    bytes.extend_from_slice(b"IHDR");
    bytes.extend_from_slice(&w.to_be_bytes());
    bytes.extend_from_slice(&h.to_be_bytes());
    bytes.extend_from_slice(&[8, 2, 0, 0, 0, 0, 0, 0, 0]);
    bytes.resize(24 + payload_bytes, 0xAB);
    format!(
        "data:image/png;base64,{}",
        base64::engine::general_purpose::STANDARD.encode(&bytes)
    )
}

#[test]
fn test_compaction_byte_trigger_and_prefix_image_header_decode() {
    // Large (> 80KB base64) PNG decodes via header prefix fast-path without scanning entire blob
    let huge_png = large_fake_png_with_dimensions(1280, 720, 120_000);
    let img_block = json!({ "type": "input_image", "image_url": huge_png });
    assert_eq!(helpers::estimate_image_block_tokens(&img_block), 1196);

    // Configure high trigger_tokens (400,000) so ONLY trigger_bytes (200,000) can trigger
    CompactionExtension::initialize(
        json!({
            "enabled": true,
            "trigger_tokens": 400_000,
            "keep_recent_tokens": 64_000,
            "trigger_bytes": 200_000,
            "keep_recent_bytes": 80_000
        })
        .to_string(),
    )
    .unwrap();

    let items = vec![
        json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": "step 1"}]}),
        json!({"type": "function_call", "call_id": "c1", "name": "view_image", "arguments": "{\"path\":\"a.png\"}"}),
        json!({"type": "function_call_output", "call_id": "c1", "output": [img_block.clone()]}),
        json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": "step 2"}]}),
        json!({"type": "function_call", "call_id": "c2", "name": "view_image", "arguments": "{\"path\":\"b.png\"}"}),
        json!({"type": "function_call_output", "call_id": "c2", "output": [img_block]}),
        json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": "final question"}]}),
    ];

    let out_raw = CompactionExtension::invoke(
        json!({
            "hook": "context.project.prepare",
            "payload": items
        })
        .to_string(),
    )
    .unwrap();
    let out: Value = serde_json::from_str(&out_raw).unwrap();
    assert_eq!(out["action"], "stop", "expected byte-triggered compaction");
    assert!(out["payload"]["tokens_before"].as_u64().unwrap() < 10_000);
    // keep_recent_bytes=80_000 stops at c2 output (idx 5, ~160KB); largest valid cut point <= 5 is idx 4 (c2 function_call)
    assert_eq!(out["payload"]["kept_from_pos"].as_u64().unwrap(), 4);
    assert_eq!(out["payload"]["kept_through_pos"].as_u64().unwrap(), 6);

    // Disabling trigger_bytes (= 0) returns unchanged when tokens < trigger_tokens
    CompactionExtension::initialize(
        json!({
            "enabled": true,
            "trigger_tokens": 400_000,
            "keep_recent_tokens": 64_000,
            "trigger_bytes": 0,
            "keep_recent_bytes": 0
        })
        .to_string(),
    )
    .unwrap();
    let disabled_raw = CompactionExtension::invoke(
        json!({
            "hook": "context.project.prepare",
            "payload": items
        })
        .to_string(),
    )
    .unwrap();
    let disabled: Value = serde_json::from_str(&disabled_raw).unwrap();
    assert_eq!(disabled["action"], "unchanged");
}
