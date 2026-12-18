use base64::Engine;
use image::imageops::FilterType;
use image::metadata::Orientation;
use image::{DynamicImage, ImageDecoder, ImageFormat, ImageReader};
use serde::{Deserialize, Serialize};
use std::cell::Cell;
use std::fs;
use std::io::Cursor;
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

fn max_decode_pixels() -> u64 {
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
enum SupportedImageFormat {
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

fn detect_supported_format(bytes: &[u8]) -> Result<SupportedImageFormat, String> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return Ok(SupportedImageFormat::Png);
    }
    if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return Ok(SupportedImageFormat::Jpeg);
    }
    if bytes.starts_with(b"RIFF") && bytes.len() >= 12 && &bytes[8..12] == b"WEBP" {
        return Ok(SupportedImageFormat::Webp);
    }

    // 针对其他常见但在 Responses 图像输入中不被支持的格式给出明确提示
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return Err(
            "GIF format is not supported for model image input. Only PNG, JPEG, and WEBP are supported."
                .into(),
        );
    }
    if bytes.starts_with(b"BM") {
        return Err(
            "BMP format is not supported for model image input. Only PNG, JPEG, and WEBP are supported."
                .into(),
        );
    }
    if bytes.starts_with(b"II\x2A\x00") || bytes.starts_with(b"MM\x00\x2A") {
        return Err(
            "TIFF format is not supported for model image input. Only PNG, JPEG, and WEBP are supported."
                .into(),
        );
    }
    if bytes.starts_with(&[0x00, 0x00, 0x01, 0x00]) {
        return Err(
            "ICO format is not supported for model image input. Only PNG, JPEG, and WEBP are supported."
                .into(),
        );
    }
    if let Ok(s) = std::str::from_utf8(bytes) {
        if s.to_ascii_lowercase().contains("<svg") {
            return Err(
                "SVG format is not supported for model image input. Only PNG, JPEG, and WEBP are supported."
                    .into(),
            );
        }
    }

    Err("unrecognized or unsupported image format. Supported formats: PNG, JPEG, WEBP.".into())
}

fn format_file_size(bytes: usize) -> String {
    if bytes < 1024 {
        format!("{bytes} B")
    } else if bytes < 1024 * 1024 {
        format!("{:.2} KB ({bytes} bytes)", bytes as f64 / 1024.0)
    } else {
        format!("{:.2} MB ({bytes} bytes)", bytes as f64 / (1024.0 * 1024.0))
    }
}

struct PreparedImageOutput {
    bytes: Vec<u8>,
    mime_type: &'static str,
    width: u32,
    height: u32,
    has_alpha: Option<bool>,
}

fn encode_webp_with_alpha_awareness(
    img: &DynamicImage,
    quality: u8,
) -> Result<(Vec<u8>, bool), String> {
    let rgba = img.to_rgba8();
    let width = rgba.width();
    let height = rgba.height();
    let has_alpha = rgba.pixels().any(|p| p[3] < 255);

    let mut out_buf = Vec::new();
    let mut encoder = image_webp::WebPEncoder::new(&mut out_buf);
    let mut params = image_webp::EncoderParams::default();
    params.use_lossy = true;
    params.lossy_quality = quality;
    encoder.set_params(params);

    if has_alpha {
        encoder
            .encode(rgba.as_raw(), width, height, image_webp::ColorType::Rgba8)
            .map_err(|e| format!("failed to encode RGBA WebP: {e}"))?;
    } else {
        let rgb = img.to_rgb8();
        encoder
            .encode(rgb.as_raw(), width, height, image_webp::ColorType::Rgb8)
            .map_err(|e| format!("failed to encode RGB WebP: {e}"))?;
    }

    Ok((out_buf, has_alpha))
}

fn prepare_compressed_image(
    orig_bytes: Vec<u8>,
    orig_format: SupportedImageFormat,
    orig_w: u32,
    orig_h: u32,
    detail: ImageDetailTier,
) -> Result<PreparedImageOutput, String> {
    let Some((max_edge, quality)) = detail.compression_params() else {
        return Ok(PreparedImageOutput {
            bytes: orig_bytes,
            mime_type: orig_format.mime_type(),
            width: orig_w,
            height: orig_h,
            has_alpha: None,
        });
    };

    let pixel_limit = max_decode_pixels();
    let orig_pixels = (orig_w as u64).saturating_mul(orig_h as u64);
    if pixel_limit > 0 && orig_pixels > pixel_limit {
        return Err(format!(
            "image dimensions {orig_w}x{orig_h} ({orig_pixels} pixels) exceed max_decode_pixels limit of {pixel_limit}"
        ));
    }

    let mut decoder =
        ImageReader::with_format(Cursor::new(&orig_bytes), orig_format.image_crate_format())
            .into_decoder()
            .map_err(|e| format!("failed to create image decoder: {e}"))?;
    let orientation = decoder.orientation().unwrap_or(Orientation::NoTransforms);
    let mut img = DynamicImage::from_decoder(decoder)
        .map_err(|e| format!("failed to decode image pixels: {e}"))?;
    img.apply_orientation(orientation);

    let oriented_w = img.width();
    let oriented_h = img.height();
    let oriented_max_edge = oriented_w.max(oriented_h);
    let did_resize = oriented_max_edge > max_edge;

    if did_resize {
        img = img.resize(max_edge, max_edge, FilterType::CatmullRom);
    }

    let out_w = img.width();
    let out_h = img.height();
    let (webp_bytes, has_alpha) = encode_webp_with_alpha_awareness(&img, quality)?;

    // Anti-bloat guard: if we neither resized nor rotated and the original bytes are already smaller,
    // return the original encoded bytes directly.
    if !did_resize
        && orientation == Orientation::NoTransforms
        && webp_bytes.len() >= orig_bytes.len()
    {
        return Ok(PreparedImageOutput {
            bytes: orig_bytes,
            mime_type: orig_format.mime_type(),
            width: oriented_w,
            height: oriented_h,
            has_alpha: Some(has_alpha),
        });
    }

    Ok(PreparedImageOutput {
        bytes: webp_bytes,
        mime_type: "image/webp",
        width: out_w,
        height: out_h,
        has_alpha: Some(has_alpha),
    })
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

#[cfg(test)]
mod tests {
    use super::*;
    use exports::ragent::extension::lifecycle::Guest;
    use image::{ImageBuffer, Rgba};
    use std::path::PathBuf;

    struct TestTempDir(PathBuf);
    impl TestTempDir {
        fn new() -> Self {
            let dir = std::env::temp_dir()
                .join(format!("ragents-image-viewer-test-{}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }
        fn path(&self) -> &Path {
            &self.0
        }
    }
    impl Drop for TestTempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    fn tempdir() -> Result<TestTempDir, std::io::Error> {
        Ok(TestTempDir::new())
    }

    fn write_test_png(path: &Path, w: u32, h: u32, with_alpha: bool) {
        let img: ImageBuffer<Rgba<u8>, Vec<u8>> = ImageBuffer::from_fn(w, h, |x, y| {
            let r = ((x * 37 + y * 13) % 255) as u8;
            let g = ((x * 17 + y * 53) % 255) as u8;
            let b = ((x * 71 + y * 29) % 255) as u8;
            let a = if with_alpha && x < w / 2 { 128 } else { 255 };
            Rgba([r, g, b, a])
        });
        img.save_with_format(path, ImageFormat::Png).unwrap();
    }

    fn write_jpeg_with_exif_orientation_6(path: &Path, w: u32, h: u32) {
        let img: ImageBuffer<image::Rgb<u8>, Vec<u8>> = ImageBuffer::from_fn(w, h, |x, y| {
            let r = ((x * 41 + y * 11) % 255) as u8;
            let g = ((x * 19 + y * 61) % 255) as u8;
            let b = ((x * 83 + y * 7) % 255) as u8;
            image::Rgb([r, g, b])
        });
        let mut raw = Vec::new();
        DynamicImage::ImageRgb8(img)
            .write_to(&mut Cursor::new(&mut raw), ImageFormat::Jpeg)
            .unwrap();
        assert_eq!(&raw[0..2], &[0xFF, 0xD8]);

        // Construct minimal big-endian TIFF EXIF APP1 segment with Orientation = 6 (Rotate 90 CW)
        let tiff: Vec<u8> = vec![
            b'E', b'x', b'i', b'f', 0x00, 0x00, // Exif\0\0
            b'M', b'M', 0x00, 0x2A, // Big endian TIFF
            0x00, 0x00, 0x00, 0x08, // IFD0 offset = 8
            0x00, 0x01, // 1 IFD entry
            0x01, 0x12, // Tag 0x0112 (Orientation)
            0x00, 0x03, // Type SHORT
            0x00, 0x00, 0x00, 0x01, // Count = 1
            0x00, 0x06, 0x00, 0x00, // Value = 6 (left-aligned in 4 bytes)
            0x00, 0x00, 0x00, 0x00, // Next IFD = 0
        ];
        let seg_len = (tiff.len() + 2) as u16;
        let mut with_exif = Vec::with_capacity(raw.len() + tiff.len() + 4);
        with_exif.extend_from_slice(&raw[0..2]); // SOI
        with_exif.extend_from_slice(&[0xFF, 0xE1]); // APP1
        with_exif.extend_from_slice(&seg_len.to_be_bytes());
        with_exif.extend_from_slice(&tiff);
        with_exif.extend_from_slice(&raw[2..]);
        fs::write(path, with_exif).unwrap();
    }

    #[test]
    fn test_view_image_detail_tiers_alpha_exif_and_limits() {
        let dir = tempdir().unwrap();
        ImageViewerExtension::initialize("{}".to_string()).unwrap();

        // 1. Oversized opaque PNG -> preview compresses to <=1280px WebP, thumbnail <=512px, detailed <=2048px, original keeps PNG
        let big_png = dir.path().join("big.png");
        write_test_png(&big_png, 2400, 1600, false);

        let res_preview =
            handle_view_image(big_png.to_str().unwrap(), ImageDetailTier::Preview, true);
        assert!(res_preview.success);
        let ToolOutputPayload::Parts(parts) = res_preview.output else {
            panic!("expected parts");
        };
        let MessageContentPart::InputText { text: meta } = &parts[0] else {
            panic!("expected text");
        };
        assert!(!meta.contains('\n'), "expected 1-line meta: {meta}");
        assert!(meta.contains("delivered=image/webp 1280x"), "meta: {meta}");
        assert!(meta.contains("detail=preview, alpha=false"), "meta: {meta}");
        let MessageContentPart::InputImage {
            image_url: Some(data_url),
        } = &parts[1]
        else {
            panic!("expected image");
        };
        let b64 = data_url.strip_prefix("data:image/webp;base64,").unwrap();
        let webp_bytes = base64::engine::general_purpose::STANDARD
            .decode(b64)
            .unwrap();
        assert_eq!(&webp_bytes[0..4], b"RIFF");
        assert_eq!(&webp_bytes[8..12], b"WEBP");

        let res_thumb =
            handle_view_image(big_png.to_str().unwrap(), ImageDetailTier::Thumbnail, true);
        assert!(res_thumb.success);
        if let ToolOutputPayload::Parts(p) = res_thumb.output {
            if let MessageContentPart::InputText { text } = &p[0] {
                assert!(!text.contains('\n'), "text: {text}");
                assert!(text.contains("delivered=image/webp 512x"), "text: {text}");
            }
        }

        let res_det = handle_view_image(big_png.to_str().unwrap(), ImageDetailTier::Detailed, true);
        assert!(res_det.success);
        if let ToolOutputPayload::Parts(p) = res_det.output {
            if let MessageContentPart::InputText { text } = &p[0] {
                assert!(text.contains("delivered=image/webp 2048x"), "text: {text}");
            }
        }

        // Huge noisy 2400x1600 PNG exceeds 5MB output cap under 'original' and emits actionable fallback hint
        let res_orig_big =
            handle_view_image(big_png.to_str().unwrap(), ImageDetailTier::Original, true);
        assert!(!res_orig_big.success);
        let orig_err = res_orig_big.error.unwrap();
        assert!(orig_err.contains("max_output_bytes"), "err: {orig_err}");
        assert!(
            orig_err.contains("Retry with detail='detailed' or detail='preview'"),
            "err: {orig_err}"
        );

        // Smaller PNG within 5MB succeeds unmodified under 'original'
        let orig_ok_png = dir.path().join("orig_ok.png");
        write_test_png(&orig_ok_png, 800, 600, false);
        let res_orig = handle_view_image(
            orig_ok_png.to_str().unwrap(),
            ImageDetailTier::Original,
            true,
        );
        assert!(res_orig.success, "err: {:?}", res_orig.error);
        if let ToolOutputPayload::Parts(p) = res_orig.output {
            if let MessageContentPart::InputText { text } = &p[0] {
                assert!(text.contains("delivered=image/png 800x600"), "text: {text}");
            }
        }

        // 2. Translucent PNG -> preserves alpha=true in output WebP
        let alpha_png = dir.path().join("alpha.png");
        write_test_png(&alpha_png, 300, 200, true);
        let res_alpha =
            handle_view_image(alpha_png.to_str().unwrap(), ImageDetailTier::Preview, true);
        assert!(res_alpha.success);
        let ToolOutputPayload::Parts(parts) = res_alpha.output else {
            panic!("expected parts");
        };
        let MessageContentPart::InputText { text: alpha_meta } = &parts[0] else {
            panic!("expected text");
        };
        assert!(
            alpha_meta.contains("image/webp 300x200"),
            "alpha_meta: {alpha_meta}"
        );
        assert!(
            alpha_meta.contains("alpha=true"),
            "alpha_meta: {alpha_meta}"
        );
        let MessageContentPart::InputImage {
            image_url: Some(alpha_url),
        } = &parts[1]
        else {
            panic!("expected image");
        };
        let decoded_alpha = image::load_from_memory(
            &base64::engine::general_purpose::STANDARD
                .decode(alpha_url.strip_prefix("data:image/webp;base64,").unwrap())
                .unwrap(),
        )
        .unwrap()
        .to_rgba8();
        assert!(decoded_alpha.get_pixel(10, 10)[3] < 200);

        // 3. EXIF Orientation=6 (400x200 rotated 90 deg -> 200x400)
        let exif_jpg = dir.path().join("exif_rot6.jpg");
        write_jpeg_with_exif_orientation_6(&exif_jpg, 400, 200);
        let res_exif =
            handle_view_image(exif_jpg.to_str().unwrap(), ImageDetailTier::Preview, true);
        assert!(res_exif.success);
        if let ToolOutputPayload::Parts(p) = res_exif.output {
            if let MessageContentPart::InputText { text } = &p[0] {
                assert!(text.contains("orig=image/jpeg 400x200"), "text: {text}");
                assert!(
                    text.contains("delivered=image/webp 200x400"),
                    "text: {text}"
                );
            }
        }

        // 4. Tiny 1x1 PNG anti-bloat guard keeps PNG when WebP would be >= original (while 8x8 PNG still shrinks)
        let tiny_1x1 = dir.path().join("tiny_1x1.png");
        fs::write(
            &tiny_1x1,
            base64::engine::general_purpose::STANDARD
                .decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==")
                .unwrap(),
        )
        .unwrap();
        let res_tiny_1x1 =
            handle_view_image(tiny_1x1.to_str().unwrap(), ImageDetailTier::Preview, true);
        assert!(res_tiny_1x1.success);
        if let ToolOutputPayload::Parts(p) = res_tiny_1x1.output {
            if let MessageContentPart::InputText { text } = &p[0] {
                assert!(text.contains("delivered=image/png 1x1"), "text: {text}");
            }
        }

        let tiny_png = dir.path().join("tiny.png");
        let tiny_img: ImageBuffer<image::Rgb<u8>, Vec<u8>> =
            ImageBuffer::from_pixel(8, 8, image::Rgb([12, 34, 56]));
        tiny_img
            .save_with_format(&tiny_png, ImageFormat::Png)
            .unwrap();
        let res_tiny =
            handle_view_image(tiny_png.to_str().unwrap(), ImageDetailTier::Preview, true);
        assert!(res_tiny.success);
        if let ToolOutputPayload::Parts(p) = res_tiny.output {
            if let MessageContentPart::InputText { text } = &p[0] {
                assert!(text.contains("delivered=image/webp 8x8"), "text: {text}");
            }
        }

        // Metadata-only check (include_base64=false) also returns 1-line summary
        let res_meta_only =
            handle_view_image(tiny_png.to_str().unwrap(), ImageDetailTier::Preview, false);
        assert!(res_meta_only.success);
        let ToolOutputPayload::Text(meta_only_text) = res_meta_only.output else {
            panic!("expected text");
        };
        assert!(
            !meta_only_text.contains('\n'),
            "meta_only: {meta_only_text}"
        );
        assert!(
            meta_only_text.contains("orig=image/png 8x8"),
            "meta_only: {meta_only_text}"
        );
        assert!(
            meta_only_text.contains("metadata only"),
            "meta_only: {meta_only_text}"
        );

        // 5. include_base64=false + max_images_per_turn limit & turn reset
        ImageViewerExtension::initialize(
            serde_json::json!({
                "max_images_per_turn": 2,
                "max_decode_pixels": 100
            })
            .to_string(),
        )
        .unwrap();

        let res_oom =
            handle_view_image(alpha_png.to_str().unwrap(), ImageDetailTier::Preview, true);
        assert!(!res_oom.success);
        assert!(res_oom.error.unwrap().contains("max_decode_pixels"));

        let call_b64 = serde_json::json!({
            "name": "view_image",
            "arguments": { "path": tiny_png.to_str().unwrap(), "include_base64": true }
        });
        let call_meta = serde_json::json!({
            "name": "view_image",
            "arguments": { "path": tiny_png.to_str().unwrap(), "include_base64": false }
        });

        for idx in 1..=3 {
            let out_raw = ImageViewerExtension::invoke(
                serde_json::json!({
                    "hook": "tool.call.prepare",
                    "iteration": 1,
                    "payload": call_b64,
                })
                .to_string(),
            )
            .unwrap();
            let out: serde_json::Value = serde_json::from_str(&out_raw).unwrap();
            let marker = out["payload"]["arguments"].get(TURN_LIMIT_MARKER_KEY);
            if idx <= 2 {
                assert!(marker.is_none(), "call {idx} should pass");
            } else {
                assert!(
                    marker.is_some(),
                    "call 3 should exceed max_images_per_turn=2"
                );
            }
        }
        // include_base64=false is exempt from quota even after exceeding 2
        let meta_raw = ImageViewerExtension::invoke(
            serde_json::json!({
                "hook": "tool.call.prepare",
                "iteration": 1,
                "payload": call_meta,
            })
            .to_string(),
        )
        .unwrap();
        let meta_val: serde_json::Value = serde_json::from_str(&meta_raw).unwrap();
        assert!(meta_val["payload"]["arguments"]
            .get(TURN_LIMIT_MARKER_KEY)
            .is_none());

        // Turn 2 resets counter
        let turn2_raw = ImageViewerExtension::invoke(
            serde_json::json!({
                "hook": "tool.call.prepare",
                "iteration": 2,
                "payload": call_b64,
            })
            .to_string(),
        )
        .unwrap();
        let turn2_val: serde_json::Value = serde_json::from_str(&turn2_raw).unwrap();
        assert!(turn2_val["payload"]["arguments"]
            .get(TURN_LIMIT_MARKER_KEY)
            .is_none());
    }
}
