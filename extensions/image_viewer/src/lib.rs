mod compress;
#[cfg(test)]
mod tests;

use base64::Engine;
use compress::{detect_supported_format, format_file_size, prepare_compressed_image};
use image::ImageFormat;
use serde::{Deserialize, Serialize};
use std::cell::Cell;
use std::fs;
use std::path::Path;

wit_bindgen::generate!({
    path: "../../wit",
    world: "plugin",
});

const AGENT_PREPARE_HOOK: &str = "agent.prepare";
const TOOL_CALL_PREPARE_HOOK: &str = "tool.call.prepare";
const TOOLS_CALL_HOOK: &str = "tools.call";

const DEFAULT_MAX_FILE_SIZE_BYTES: u64 = 20 * 1024 * 1024; // 20 MB input limit
const DEFAULT_MAX_DECODE_PIXELS: u64 = 64_000_000; // 64 MP OOM guard
const DEFAULT_MAX_OUTPUT_BYTES: usize = 5 * 1024 * 1024; // 5 MB delivered image ceiling
const DEFAULT_MAX_IMAGES_PER_TURN: usize = 16;

const TURN_LIMIT_MARKER_KEY: &str = "__ragents_view_image_turn_limit_exceeded";

thread_local! {
    static MAX_FILE_SIZE_BYTES: Cell<u64> = const { Cell::new(DEFAULT_MAX_FILE_SIZE_BYTES) };
    static MAX_DECODE_PIXELS: Cell<u64> = const { Cell::new(DEFAULT_MAX_DECODE_PIXELS) };
    static MAX_OUTPUT_BYTES: Cell<usize> = const { Cell::new(DEFAULT_MAX_OUTPUT_BYTES) };
    static MAX_IMAGES_PER_TURN: Cell<usize> = const { Cell::new(DEFAULT_MAX_IMAGES_PER_TURN) };
    static LAST_PREPARE_ITERATION: Cell<u64> = const { Cell::new(u64::MAX) };
    static TURN_IMAGE_CALLS: Cell<usize> = const { Cell::new(0) };
}

struct ImageViewerExtension;

#[derive(Serialize)]
struct Metadata<'a> {
    id: &'a str,
    version: &'a str,
    subscriptions: Vec<Subscription<'a>>,
}

#[derive(Serialize)]
struct Subscription<'a> {
    hook: &'a str,
    kind: &'a str,
    priority: i32,
    failure: &'a str,
}

#[derive(Deserialize)]
struct HookRequest {
    hook: String,
    #[serde(default)]
    iteration: Option<u64>,
    payload: serde_json::Value,
}

#[derive(Deserialize, Serialize)]
struct ToolCallRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tool_id: Option<String>,
    name: String,
    arguments: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    concurrency_safe: Option<bool>,
}

#[derive(Serialize)]
#[serde(tag = "type")]
enum MessageContentPart {
    #[serde(rename = "input_text")]
    InputText { text: String },
    #[serde(rename = "input_image")]
    InputImage { image_url: Option<String> },
}

#[derive(Serialize)]
#[serde(untagged)]
enum ToolOutputPayload {
    Text(String),
    Parts(Vec<MessageContentPart>),
}

#[derive(Serialize)]
struct ToolResult {
    success: bool,
    output: ToolOutputPayload,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[derive(Default, Deserialize)]
struct ImageViewerConfig {
    max_file_size_bytes: Option<u64>,
    max_decode_pixels: Option<u64>,
    max_output_bytes: Option<usize>,
    max_images_per_turn: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ImageDetailTier {
    Thumbnail,
    #[default]
    Preview,
    Detailed,
    Original,
}

impl ImageDetailTier {
    fn as_str(self) -> &'static str {
        match self {
            Self::Thumbnail => "thumbnail",
            Self::Preview => "preview",
            Self::Detailed => "detailed",
            Self::Original => "original",
        }
    }

    fn compression_params(self) -> Option<(u32, u8)> {
        match self {
            Self::Thumbnail => Some((512, 65)),
            Self::Preview => Some((1280, 78)),
            Self::Detailed => Some((2048, 90)),
            Self::Original => None,
        }
    }
}

#[derive(Deserialize)]
struct ViewImageArgs {
    path: String,
    #[serde(default)]
    detail: ImageDetailTier,
    #[serde(default = "default_include_base64")]
    include_base64: bool,
    #[serde(rename = "__ragents_view_image_turn_limit_exceeded", default)]
    turn_limit_exceeded: Option<String>,
}

fn default_include_base64() -> bool {
    true
}

impl exports::ragent::extension::lifecycle::Guest for ImageViewerExtension {
    fn metadata() -> String {
        serde_json::to_string(&Metadata {
            id: "image_viewer",
            version: env!("CARGO_PKG_VERSION"),
            subscriptions: vec![
                Subscription {
                    hook: AGENT_PREPARE_HOOK,
                    kind: "transform",
                    priority: 100,
                    failure: "abort",
                },
                Subscription {
                    hook: TOOL_CALL_PREPARE_HOOK,
                    kind: "transform",
                    priority: 100,
                    failure: "abort",
                },
                Subscription {
                    hook: TOOLS_CALL_HOOK,
                    kind: "action",
                    priority: 100,
                    failure: "abort",
                },
            ],
        })
        .unwrap_or_default()
    }

    fn initialize(config: String) -> Result<(), String> {
        let value: serde_json::Value = serde_json::from_str(&config).map_err(|e| e.to_string())?;
        let config = if value.is_null() {
            ImageViewerConfig::default()
        } else {
            serde_json::from_value(value).map_err(|e| e.to_string())?
        };
        MAX_FILE_SIZE_BYTES.with(|c| {
            c.set(
                config
                    .max_file_size_bytes
                    .unwrap_or(DEFAULT_MAX_FILE_SIZE_BYTES),
            )
        });
        MAX_DECODE_PIXELS.with(|c| {
            c.set(
                config
                    .max_decode_pixels
                    .unwrap_or(DEFAULT_MAX_DECODE_PIXELS),
            )
        });
        MAX_OUTPUT_BYTES
            .with(|c| c.set(config.max_output_bytes.unwrap_or(DEFAULT_MAX_OUTPUT_BYTES)));
        MAX_IMAGES_PER_TURN.with(|c| {
            c.set(
                config
                    .max_images_per_turn
                    .unwrap_or(DEFAULT_MAX_IMAGES_PER_TURN),
            )
        });
        LAST_PREPARE_ITERATION.with(|c| c.set(u64::MAX));
        TURN_IMAGE_CALLS.with(|c| c.set(0));
        Ok(())
    }

    fn invoke(request: String) -> Result<String, String> {
        let request: HookRequest = serde_json::from_str(&request).map_err(|e| e.to_string())?;
        match request.hook.as_str() {
            AGENT_PREPARE_HOOK => {
                let max_per_turn = max_images_per_turn();
                let mut tools = Vec::new();

                tools.push(serde_json::json!({
                    "enabled": true,
                    "concurrency_safe": true,
                    "name": "view_image",
                    "description": format!(
                        "查看本地图片信息并读取图片内容（支持 PNG, JPEG, WEBP；自动按 detail 档位降采样并压缩为 WebP（保留透明通道）以节省上下文）。单轮最多同时读取 {max_per_turn} 张带图数据，批量查看请优先使用 detail='thumbnail' 或分批调用。"
                    ),
                    "view_mode_placeholder": "[图片数据已在视图模式中省略 (view_image)]",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "path": {
                                "type": "string",
                                "description": "本地图片文件路径（支持 png, jpeg, jpg, webp 格式）"
                            },
                            "detail": {
                                "type": "string",
                                "enum": ["thumbnail", "preview", "detailed", "original"],
                                "default": "preview",
                                "description": "图片精细度与自动压缩档位：thumbnail（最长边<=512px WebP，适合批量初筛）、preview（默认，最长边<=1280px WebP，兼顾清晰度与体积）、detailed（最长边<=2048px 高清 WebP，适合密集文字/代码/图纸）、original（原图无损直出，受单图体积上限约束）。"
                            },
                            "include_base64": {
                                "type": "boolean",
                                "default": true,
                                "description": "是否在输出中附带 base64 图片数据以供多模态模型查看。默认为 true；若只需要获取图片尺寸/大小等元数据可设为 false"
                            }
                        },
                        "required": ["path"]
                    }
                }));

                Ok(
                    serde_json::json!({"action": "continue", "payload": {"tools": tools}})
                        .to_string(),
                )
            }
            TOOL_CALL_PREPARE_HOOK => prepare_tool_call(request.iteration, request.payload),
            TOOLS_CALL_HOOK => call_tool(request.payload),
            hook => Err(format!("unsupported hook: {hook}")),
        }
    }

    fn shutdown() {}
}

fn max_file_size_bytes() -> u64 {
    MAX_FILE_SIZE_BYTES.with(Cell::get)
}

pub(crate) fn max_decode_pixels() -> u64 {
    MAX_DECODE_PIXELS.with(Cell::get)
}

fn max_output_bytes() -> usize {
    MAX_OUTPUT_BYTES.with(Cell::get)
}

fn max_images_per_turn() -> usize {
    MAX_IMAGES_PER_TURN.with(Cell::get)
}

fn prepare_tool_call(iteration: Option<u64>, payload: serde_json::Value) -> Result<String, String> {
    let mut call: ToolCallRequest = serde_json::from_value(payload).map_err(|e| e.to_string())?;
    if call.name != "view_image" {
        return Ok(serde_json::json!({ "action": "unchanged" }).to_string());
    }

    if let Some(obj) = call.arguments.as_object_mut() {
        obj.remove(TURN_LIMIT_MARKER_KEY);
    }

    let include_base64 = call
        .arguments
        .get("include_base64")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(true);

    if include_base64 {
        let iter = iteration.unwrap_or(0);
        let limit = max_images_per_turn();
        let count = TURN_IMAGE_CALLS.with(|c| {
            let prev_iter = LAST_PREPARE_ITERATION.with(Cell::get);
            let next = if prev_iter != iter {
                LAST_PREPARE_ITERATION.with(|i| i.set(iter));
                1
            } else {
                c.get().saturating_add(1)
            };
            c.set(next);
            next
        });
        if limit > 0 && count > limit {
            if let Some(obj) = call.arguments.as_object_mut() {
                obj.insert(
                    TURN_LIMIT_MARKER_KEY.to_string(),
                    serde_json::Value::String(format!(
                        "too many view_image calls in a single turn ({count} > max {limit} with include_base64=true); inspect images in smaller batches (<= {limit} per turn) or set include_base64=false for metadata-only checks"
                    )),
                );
            }
        }
    }

    serde_json::to_string(&serde_json::json!({ "action": "continue", "payload": call }))
        .map_err(|e| e.to_string())
}

fn call_tool(payload: serde_json::Value) -> Result<String, String> {
    let call: ToolCallRequest = serde_json::from_value(payload).map_err(|e| e.to_string())?;
    let result = match call.name.as_str() {
        "view_image" => match serde_json::from_value::<ViewImageArgs>(call.arguments) {
            Ok(args) => {
                if let Some(limit_msg) = args.turn_limit_exceeded {
                    ToolResult {
                        success: false,
                        output: ToolOutputPayload::Text(limit_msg.clone()),
                        error: Some(limit_msg),
                    }
                } else {
                    handle_view_image(&args.path, args.detail, args.include_base64)
                }
            }
            Err(e) => ToolResult {
                success: false,
                output: ToolOutputPayload::Text(format!("invalid arguments for view_image: {e}")),
                error: Some(e.to_string()),
            },
        },
        unknown => return Err(format!("unknown tool: {unknown}")),
    };

    serde_json::to_string(&serde_json::json!({"action": "continue", "payload": result}))
        .map_err(|e| e.to_string())
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum SupportedImageFormat {
    Png,
    Jpeg,
    Webp,
}

impl SupportedImageFormat {
    fn mime_type(self) -> &'static str {
        match self {
            Self::Png => "image/png",
            Self::Jpeg => "image/jpeg",
            Self::Webp => "image/webp",
        }
    }

    fn image_crate_format(self) -> ImageFormat {
        match self {
            Self::Png => ImageFormat::Png,
            Self::Jpeg => ImageFormat::Jpeg,
            Self::Webp => ImageFormat::WebP,
        }
    }
}

fn handle_view_image(path_str: &str, detail: ImageDetailTier, include_base64: bool) -> ToolResult {
    let path = Path::new(path_str);
    let metadata = match fs::metadata(path) {
        Ok(m) => m,
        Err(e) => {
            return ToolResult {
                success: false,
                output: ToolOutputPayload::Text(format!(
                    "failed to read image file metadata for '{path_str}': {e}"
                )),
                error: Some(e.to_string()),
            };
        }
    };

    if metadata.is_dir() {
        return ToolResult {
            success: false,
            output: ToolOutputPayload::Text(format!(
                "target path '{path_str}' is a directory, not an image file"
            )),
            error: Some("target is a directory".to_string()),
        };
    }

    let file_len = metadata.len();
    let max_allowed = max_file_size_bytes();
    if file_len > max_allowed {
        return ToolResult {
            success: false,
            output: ToolOutputPayload::Text(format!(
                "image file '{path_str}' is too large ({file_len} bytes, exceeds limit of {max_allowed} bytes)"
            )),
            error: Some("file too large".to_string()),
        };
    }

    let bytes = match fs::read(path) {
        Ok(b) => b,
        Err(e) => {
            return ToolResult {
                success: false,
                output: ToolOutputPayload::Text(format!(
                    "failed to read image file '{path_str}': {e}"
                )),
                error: Some(e.to_string()),
            };
        }
    };

    let orig_format = match detect_supported_format(&bytes) {
        Ok(f) => f,
        Err(e) => {
            return ToolResult {
                success: false,
                output: ToolOutputPayload::Text(format!(
                    "invalid or unsupported image in '{path_str}': {e}"
                )),
                error: Some(e),
            };
        }
    };

    let (orig_w, orig_h) = match imagesize::blob_size(&bytes) {
        Ok(size) => (size.width as u32, size.height as u32),
        Err(e) => {
            return ToolResult {
                success: false,
                output: ToolOutputPayload::Text(format!(
                    "failed to decode image dimensions for '{path_str}': {e}"
                )),
                error: Some(format!("image decode error: {e}")),
            };
        }
    };

    let orig_mime = orig_format.mime_type();
    let orig_size_len = bytes.len();
    let orig_size_info = format_file_size(orig_size_len);

    if !include_base64 {
        let summary_text = format!(
            "[{path_str}] orig={orig_mime} {orig_w}x{orig_h} ({orig_size_info}), detail={} (metadata only)",
            detail.as_str()
        );
        return ToolResult {
            success: true,
            output: ToolOutputPayload::Text(summary_text),
            error: None,
        };
    }

    let prepared = match prepare_compressed_image(bytes, orig_format, orig_w, orig_h, detail) {
        Ok(p) => p,
        Err(e) => {
            return ToolResult {
                success: false,
                output: ToolOutputPayload::Text(format!(
                    "failed to process image '{path_str}' at detail '{}': {e}",
                    detail.as_str()
                )),
                error: Some(e),
            };
        }
    };

    let max_out = max_output_bytes();
    if max_out > 0 && prepared.bytes.len() > max_out {
        let delivered_len = prepared.bytes.len();
        let hint = if detail == ImageDetailTier::Original {
            " Retry with detail='detailed' or detail='preview'."
        } else {
            " Retry with detail='thumbnail' or detail='preview'."
        };
        let msg = format!(
            "processed image '{path_str}' at detail '{}' is {} ({} bytes), exceeding max_output_bytes limit of {} bytes.{hint}",
            detail.as_str(),
            format_file_size(delivered_len),
            delivered_len,
            max_out
        );
        return ToolResult {
            success: false,
            output: ToolOutputPayload::Text(msg.clone()),
            error: Some(msg),
        };
    }

    let alpha_note = match prepared.has_alpha {
        Some(a) => format!(", alpha={a}"),
        None => String::new(),
    };
    let delivered_size_info = format_file_size(prepared.bytes.len());
    let summary_text = format!(
        "[{path_str}] orig={orig_mime} {orig_w}x{orig_h} ({orig_size_info}), delivered={} {}x{} ({delivered_size_info}, detail={}{alpha_note})",
        prepared.mime_type,
        prepared.width,
        prepared.height,
        detail.as_str(),
    );

    let b64 = base64::engine::general_purpose::STANDARD.encode(&prepared.bytes);
    let data_url = format!("data:{};base64,{}", prepared.mime_type, b64);

    ToolResult {
        success: true,
        output: ToolOutputPayload::Parts(vec![
            MessageContentPart::InputText { text: summary_text },
            MessageContentPart::InputImage {
                image_url: Some(data_url),
            },
        ]),
        error: None,
    }
}

export!(ImageViewerExtension);
