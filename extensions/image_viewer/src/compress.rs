use super::{max_decode_pixels, ImageDetailTier, SupportedImageFormat};
use image::imageops::FilterType;
use image::metadata::Orientation;
use image::{DynamicImage, ImageDecoder, ImageReader};
use std::io::Cursor;

pub(super) fn detect_supported_format(bytes: &[u8]) -> Result<SupportedImageFormat, String> {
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

pub(super) fn format_file_size(bytes: usize) -> String {
    if bytes < 1024 {
        format!("{bytes} B")
    } else if bytes < 1024 * 1024 {
        format!("{:.2} KB ({bytes} bytes)", bytes as f64 / 1024.0)
    } else {
        format!("{:.2} MB ({bytes} bytes)", bytes as f64 / (1024.0 * 1024.0))
    }
}

pub(crate) struct PreparedImageOutput {
    pub(crate) bytes: Vec<u8>,
    pub(crate) mime_type: &'static str,
    pub(crate) width: u32,
    pub(crate) height: u32,
    pub(crate) has_alpha: Option<bool>,
}

pub(super) fn encode_webp_with_alpha_awareness(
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

pub(super) fn prepare_compressed_image(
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
