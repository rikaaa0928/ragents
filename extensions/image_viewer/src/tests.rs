use super::*;
use exports::ragent::extension::lifecycle::Guest;
use image::DynamicImage;
use image::{ImageBuffer, Rgba};
use std::io::Cursor;
use std::path::PathBuf;

struct TestTempDir(PathBuf);
impl TestTempDir {
    fn new() -> Self {
        let dir =
            std::env::temp_dir().join(format!("ragents-image-viewer-test-{}", std::process::id()));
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

    let res_preview = handle_view_image(big_png.to_str().unwrap(), ImageDetailTier::Preview, true);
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

    let res_thumb = handle_view_image(big_png.to_str().unwrap(), ImageDetailTier::Thumbnail, true);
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
    let res_alpha = handle_view_image(alpha_png.to_str().unwrap(), ImageDetailTier::Preview, true);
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
    let res_exif = handle_view_image(exif_jpg.to_str().unwrap(), ImageDetailTier::Preview, true);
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
    let res_tiny = handle_view_image(tiny_png.to_str().unwrap(), ImageDetailTier::Preview, true);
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

    let res_oom = handle_view_image(alpha_png.to_str().unwrap(), ImageDetailTier::Preview, true);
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
