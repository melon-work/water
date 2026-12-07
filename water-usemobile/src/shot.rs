// ── 截图编码管线（设计 §3.2 mobile_screenshot / D16：沿 usecomputer 参数）──
// exec-out screencap -p 的 PNG 字节 → 魔数校验 → image 解码 → 最长边 ≤1920
// CatmullRom 缩放 → 坐标参照叠加（dims 不变铁律）→ jpeg q85 / png 无损。
// scale = 物理像素/图像像素（物理取 wm size，缺失回落截图像素——screencap 本就
// 输出物理分辨率帧，语义等价）。纯函数 + 文件字节，无 adb 依赖可全平台测试。

use image::codecs::jpeg::JpegEncoder;

use crate::overlay;
use crate::parse::{capture_scale, scaled_size};

/// 截图最长边上限（D16 沿 usecomputer）
pub const MAX_LONG_SIDE: u32 = 1920;
/// JPEG 质量
pub const JPEG_QUALITY: u8 = 85;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShotFormat {
    Jpeg,
    Png,
}

impl ShotFormat {
    pub fn parse(v: Option<&str>) -> Option<Self> {
        match v {
            None | Some("jpeg") => Some(ShotFormat::Jpeg),
            Some("png") => Some(ShotFormat::Png),
            Some(_) => None,
        }
    }
    pub fn ext(self) -> &'static str {
        match self {
            ShotFormat::Jpeg => "jpg",
            ShotFormat::Png => "png",
        }
    }
    pub fn media_type(self) -> &'static str {
        match self {
            ShotFormat::Jpeg => "image/jpeg",
            ShotFormat::Png => "image/png",
        }
    }
}

#[derive(Debug)]
pub enum ShotError {
    /// 非 PNG 输出（error 文本混入 stdout）→ -32196
    NotPng,
    /// 解码/编码失败 → -32196
    Decode(String),
}

/// 编码产物（img dims 即模型看到的坐标系；phys 为设备物理分辨率）
pub struct ShotBytes {
    pub bytes: Vec<u8>,
    pub format: ShotFormat,
    pub width: u32,
    pub height: u32,
    pub phys_w: u32,
    pub phys_h: u32,
    /// 物理像素 / 图像像素（D4 回映射依据，元数据透出）
    pub scale: f64,
}

/// screencap PNG 字节 → 编码管线。phys=None 时以解码帧 dims 作物理分辨率。
/// 黑帧（FLAG_SECURE/锁屏）是合法 PNG——照传不报错（识别归模型）。
pub fn encode_png_frame(
    png: &[u8],
    phys: Option<(u32, u32)>,
    format: ShotFormat,
    with_overlay: bool,
) -> Result<ShotBytes, ShotError> {
    if !crate::parse::is_png(png) {
        return Err(ShotError::NotPng);
    }
    let decoded = image::load_from_memory(png).map_err(|e| ShotError::Decode(format!("PNG 解码失败: {e}")))?;
    let frame = decoded.to_rgb8();
    let (pw, ph) = frame.dimensions();
    if pw == 0 || ph == 0 {
        return Err(ShotError::Decode("空帧".into()));
    }
    let (tw, th) = scaled_size(pw, ph, MAX_LONG_SIDE);
    let mut img = if (tw, th) == (pw, ph) {
        frame
    } else {
        // CatmullRom：质量/速度均衡（VLM grounding 需要锐利边缘）
        image::imageops::resize(&frame, tw, th, image::imageops::FilterType::CatmullRom)
    };
    if with_overlay {
        overlay::apply_overlay(&mut img);
    }
    let (w, h) = img.dimensions();
    let mut bytes: Vec<u8> = Vec::new();
    match format {
        ShotFormat::Jpeg => {
            let enc = JpegEncoder::new_with_quality(&mut bytes, JPEG_QUALITY);
            img.write_with_encoder(enc)
                .map_err(|e| ShotError::Decode(format!("jpeg 编码失败: {e}")))?;
        }
        ShotFormat::Png => {
            use image::ImageEncoder as _;
            image::codecs::png::PngEncoder::new(&mut bytes)
                .write_image(img.as_raw(), w, h, image::ExtendedColorType::Rgb8)
                .map_err(|e| ShotError::Decode(format!("png 编码失败: {e}")))?;
        }
    }
    let (phys_w, phys_h) = phys.unwrap_or((pw, ph));
    Ok(ShotBytes {
        bytes,
        format,
        width: w,
        height: h,
        phys_w,
        phys_h,
        scale: capture_scale(phys_w, w),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use image::{GenericImageView, ImageEncoder, RgbImage};

    fn png_bytes(w: u32, h: u32) -> Vec<u8> {
        let img = RgbImage::from_fn(w, h, |x, y| image::Rgb([(x % 256) as u8, (y % 256) as u8, 64]));
        let mut buf = Vec::new();
        image::codecs::png::PngEncoder::new(&mut buf)
            .write_image(img.as_raw(), w, h, image::ExtendedColorType::Rgb8)
            .unwrap();
        buf
    }

    /// ShotFormat 解析矩阵
    #[test]
    fn format_parse() {
        assert_eq!(ShotFormat::parse(None), Some(ShotFormat::Jpeg));
        assert_eq!(ShotFormat::parse(Some("jpeg")), Some(ShotFormat::Jpeg));
        assert_eq!(ShotFormat::parse(Some("png")), Some(ShotFormat::Png));
        assert_eq!(ShotFormat::parse(Some("webp")), None);
        assert_eq!(ShotFormat::Jpeg.media_type(), "image/jpeg");
        assert_eq!(ShotFormat::Png.media_type(), "image/png");
    }

    /// 非 PNG 输出拒绝（error 文本混入 stdout 路径，§6 ③ 关联）
    #[test]
    fn rejects_non_png() {
        assert!(matches!(encode_png_frame(b"error: closed\n", None, ShotFormat::Jpeg, true), Err(ShotError::NotPng)));
        assert!(matches!(encode_png_frame(b"", None, ShotFormat::Jpeg, true), Err(ShotError::NotPng)));
    }

    /// 编码管线：不缩（1080x1920 恰上限）+ wm 物理一致 → scale=1；可解码往返
    #[test]
    fn encode_identity_scale() {
        let png = png_bytes(1080, 1920); // Mi 5 实形：最长边恰 1920 → 恒等缩放
        let shot = encode_png_frame(&png, Some((1080, 1920)), ShotFormat::Jpeg, false).unwrap();
        assert_eq!((shot.width, shot.height), (1080, 1920));
        assert_eq!(shot.scale, 1.0);
        let decoded = image::load_from_memory(&shot.bytes).unwrap();
        assert_eq!(decoded.dimensions(), (1080, 1920));
    }

    /// 编码管线：1080x2400 → 864x1920（scale=1.25）；物理取 wm size
    #[test]
    fn encode_scaled_with_wm_phys() {
        let png = png_bytes(1080, 2400);
        let shot = encode_png_frame(&png, Some((1080, 2400)), ShotFormat::Jpeg, true).unwrap();
        assert_eq!((shot.width, shot.height), (864, 1920));
        assert_eq!((shot.phys_w, shot.phys_h), (1080, 2400));
        assert_eq!(shot.scale, 1.25);
    }

    /// wm 缺失回落帧 dims 作物理分辨率（screencap 本就物理分辨率帧）
    #[test]
    fn encode_fallback_phys() {
        let png = png_bytes(1080, 1920);
        let shot = encode_png_frame(&png, None, ShotFormat::Png, true).unwrap();
        assert_eq!((shot.phys_w, shot.phys_h), (1080, 1920));
        assert_eq!(shot.scale, 1.0);
        assert_eq!(shot.format.media_type(), "image/png");
    }

    /// 黑帧（FLAG_SECURE/锁屏）合法 PNG 照传（不报错——识别归模型）
    #[test]
    fn black_frame_passes() {
        let black = RgbImage::from_pixel(1080, 1920, image::Rgb([0, 0, 0]));
        let mut png = Vec::new();
        image::codecs::png::PngEncoder::new(&mut png)
            .write_image(black.as_raw(), 1080, 1920, image::ExtendedColorType::Rgb8)
            .unwrap();
        let shot = encode_png_frame(&png, Some((1080, 1920)), ShotFormat::Jpeg, true).unwrap();
        assert_eq!((shot.width, shot.height), (1080, 1920));
        assert!(!shot.bytes.is_empty());
    }
}
