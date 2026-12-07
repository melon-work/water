// ── MCP image 块落盘缓存（water-usecomputer 设计 §2.6）：base64 → 缓存文件 + ImageRef ──
// 引用式表示（不内联）：多轮截图不撑爆账本，wire 序列化时才由 water-llm 读盘。
// 缓存目录沿用族内既有 WATER_DATA_DIR env + data/water 回落机制（main.rs 定值），
// 落点 <data>/water/mcp/images/；TTL 清理（M8 堵漏）：启动扫描删除超期文件。

use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::protocol::{ImageRef, RawImage};

/// 图片缓存保留期（超期文件启动时清理；与 usecomputer 截图缓存 24h 同口径）
pub const IMAGE_TTL: Duration = Duration::from_secs(24 * 60 * 60);

/// 图片缓存目录：<data>/water/mcp/images/
pub fn image_cache_dir(data_dir: &Path) -> PathBuf {
    data_dir.join("mcp").join("images")
}

/// 落盘：RawImage → 缓存文件 + ImageRef（宽高经嗅探取真实值）。
/// 宽高嗅探失败/写盘失败 → 跳过该图 + 日志，不失败整个结果（§2.6：
/// 单图降级不没收整个工具调用的其余内容）。
pub fn persist_images(cache_dir: &Path, raws: Vec<RawImage>) -> Vec<ImageRef> {
    let mut out = Vec::with_capacity(raws.len());
    if raws.is_empty() {
        return out;
    }
    if let Err(e) = std::fs::create_dir_all(cache_dir) {
        tracing::warn!("[mcp] 图片缓存目录创建失败（本结果图片全部跳过）: {e}");
        return out;
    }
    for raw in raws {
        // 宽高嗅探失败（损坏流/非 png/jpeg 字节）：ImageRef 宽高无真值可填，跳过
        let Some((width, height)) = sniff_dimensions(&raw.data) else {
            tracing::warn!("[mcp] 跳过图片（宽高嗅探失败，非合法 PNG/JPEG 字节流）");
            continue;
        };
        let ext = if raw.media_type == "image/png" { "png" } else { "jpg" };
        let file = cache_dir.join(format!("{}.{}", uuid::Uuid::new_v4(), ext));
        match std::fs::write(&file, &raw.data) {
            Ok(()) => out.push(ImageRef {
                // ImageRef 契约要求绝对路径（设计 §2.1）——cwd 相对落盘时统一 absolutize
                path: if file.is_absolute() {
                    file.to_string_lossy().into_owned()
                } else {
                    std::env::current_dir()
                        .map(|cwd| cwd.join(&file).to_string_lossy().into_owned())
                        .unwrap_or_else(|_| file.to_string_lossy().into_owned())
                },
                media_type: raw.media_type,
                width,
                height,
            }),
            Err(e) => tracing::warn!("[mcp] 跳过图片（写盘失败 {}）: {e}", file.display()),
        }
    }
    out
}

/// 宽高嗅探：PNG IHDR / JPEG SOF 标记最小解析器（不引依赖——仅取宽高，不验证
/// 完整编码；校验定位为健壮性而非安全边界，完整解码归 wire 转换层）
pub fn sniff_dimensions(data: &[u8]) -> Option<(u32, u32)> {
    if data.starts_with(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]) {
        png_dimensions(data)
    } else if data.starts_with(&[0xFF, 0xD8]) {
        jpeg_dimensions(data)
    } else {
        None
    }
}

/// PNG：签名(8) + 段长(4) + "IHDR"(4) 后即宽(4)、高(4)——字节 16-24，均 BE
fn png_dimensions(data: &[u8]) -> Option<(u32, u32)> {
    if data.len() < 24 || &data[12..16] != b"IHDR" {
        return None;
    }
    let w = u32::from_be_bytes([data[16], data[17], data[18], data[19]]);
    let h = u32::from_be_bytes([data[20], data[21], data[22], data[23]]);
    Some((w, h))
}

/// JPEG：SOI 后按段长逐段跳过，首个 SOF 段（C0-CF，剔除 C4=DHT/C8=JPG/CC=DAC）
/// 内 precision(1) 后即高(2)、宽(2)——均 BE
fn jpeg_dimensions(data: &[u8]) -> Option<(u32, u32)> {
    let mut i = 2usize; // 跳过 SOI（FF D8）
    while i + 4 <= data.len() {
        if data[i] != 0xFF {
            return None; // 标记序列损坏——放弃嗅探
        }
        let marker = data[i + 1];
        // 无段长的独立标记：TEM/SOI/RSTn
        if marker == 0x01 || marker == 0xD8 || (0xD0..=0xD7).contains(&marker) {
            i += 2;
            continue;
        }
        // SOS（扫描数据起点）/EOI：先于 SOF 出现——无尺寸可嗅
        if marker == 0xDA || marker == 0xD9 {
            return None;
        }
        let seg_len = u16::from_be_bytes([data[i + 2], data[i + 3]]) as usize;
        if (0xC0..=0xCF).contains(&marker) && !matches!(marker, 0xC4 | 0xC8 | 0xCC) {
            if i + 9 > data.len() {
                return None; // SOF 段截断
            }
            let h = u16::from_be_bytes([data[i + 5], data[i + 6]]) as u32;
            let w = u16::from_be_bytes([data[i + 7], data[i + 8]]) as u32;
            return Some((w, h));
        }
        if seg_len < 2 {
            return None; // 段长含自身 2 字节，小于 2 即流损坏
        }
        i += 2 + seg_len; // 段长不含标记 2 字节
    }
    None
}

/// TTL 清理（M8）：扫描缓存目录删除 mtime 超期的图片文件（仅 png/jpg/jpeg 后缀
/// ——只动本插件产物）；目录不存在静默返回 0。返回删除数。
pub fn cleanup_expired(cache_dir: &Path, ttl: Duration) -> usize {
    let entries = match std::fs::read_dir(cache_dir) {
        Ok(e) => e,
        Err(_) => return 0, // 目录不存在=无缓存
    };
    let cutoff = std::time::SystemTime::now()
        .checked_sub(ttl)
        .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
    let mut removed = 0usize;
    for entry in entries.flatten() {
        let path = entry.path();
        let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("").to_ascii_lowercase();
        if ext != "png" && ext != "jpg" && ext != "jpeg" {
            continue;
        }
        let expired = entry.metadata().ok()
            .and_then(|m| m.modified().ok())
            .map(|mtime| mtime < cutoff)
            .unwrap_or(false);
        if expired {
            match std::fs::remove_file(&path) {
                Ok(()) => removed += 1,
                Err(e) => tracing::warn!("[mcp] 图片缓存清理失败（{}）: {e}", path.display()),
            }
        }
    }
    removed
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::RawImage;

    /// 最小 PNG 头载体（签名 + IHDR 段，宽高由参数定）
    fn tiny_png(w: u32, h: u32) -> Vec<u8> {
        let mut b = vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A];
        b.extend_from_slice(&13u32.to_be_bytes()); // IHDR 段长
        b.extend_from_slice(b"IHDR");
        b.extend_from_slice(&w.to_be_bytes());
        b.extend_from_slice(&h.to_be_bytes());
        b.extend_from_slice(&[8, 6, 0, 0, 0]); // depth/color/压缩/滤波/隔行
        b
    }

    /// 最小 JPEG 载体（SOI + APP0 段 + SOF 段 + EOI；sof 取 C0 基线/C2 渐进）
    fn tiny_jpeg(sof: u8, w: u16, h: u16) -> Vec<u8> {
        let mut b = vec![0xFF, 0xD8];
        b.extend_from_slice(&[0xFF, 0xE0]); // APP0
        b.extend_from_slice(&16u16.to_be_bytes());
        b.extend_from_slice(&[0u8; 14]);
        b.extend_from_slice(&[0xFF, sof]); // SOF
        b.extend_from_slice(&17u16.to_be_bytes());
        b.push(8); // precision
        b.extend_from_slice(&h.to_be_bytes());
        b.extend_from_slice(&w.to_be_bytes());
        b.extend_from_slice(&[3, 0, 0, 0, 0, 0, 0, 0, 0, 0]); // 分量数 + 分量描述
        b.extend_from_slice(&[0xFF, 0xD9]); // EOI
        b
    }

    #[test]
    fn sniff_dimensions_variants() {
        // PNG（字节 16-24 BE）
        assert_eq!(sniff_dimensions(&tiny_png(3, 2)), Some((3, 2)));
        assert_eq!(sniff_dimensions(&tiny_png(1920, 1080)), Some((1920, 1080)));
        // JPEG 基线（C0）与渐进（C2）——APP0 前置段被按段长跳过
        assert_eq!(sniff_dimensions(&tiny_jpeg(0xC0, 640, 480)), Some((640, 480)));
        assert_eq!(sniff_dimensions(&tiny_jpeg(0xC2, 1920, 1080)), Some((1920, 1080)));
        // 垃圾字节/空/截断 → None（跳过语义）
        assert_eq!(sniff_dimensions(b"not an image"), None);
        assert_eq!(sniff_dimensions(&[]), None);
        assert_eq!(sniff_dimensions(&tiny_png(3, 2)[..20]), None); // IHDR 截断
        assert_eq!(sniff_dimensions(&tiny_jpeg(0xC4, 1, 1)), None); // DHT 非尺寸段无 SOF
    }

    #[test]
    fn persist_images_writes_files_and_refs() {
        let tmp = tempfile::tempdir().unwrap();
        let cache = tmp.path().join("images");
        let png = tiny_png(3, 2);
        let jpg = tiny_jpeg(0xC0, 320, 240);
        let refs = persist_images(&cache, vec![
            RawImage { data: png.clone(), media_type: "image/png".into() },
            RawImage { data: jpg.clone(), media_type: "image/jpeg".into() },
        ]);
        assert_eq!(refs.len(), 2);
        // 引用字段：mediaType 归一值 + 嗅探宽高；文件内容逐字节一致
        assert_eq!((refs[0].width, refs[0].height), (3, 2));
        assert_eq!(refs[0].media_type, "image/png");
        assert!(refs[0].path.ends_with(".png"));
        assert_eq!(std::fs::read(&refs[0].path).unwrap(), png);
        assert_eq!((refs[1].width, refs[1].height), (320, 240));
        assert!(refs[1].path.ends_with(".jpg"));
        assert_eq!(std::fs::read(&refs[1].path).unwrap(), jpg);
        // 空输入零副作用（不建目录）
        assert!(persist_images(&cache, Vec::new()).is_empty());
    }

    #[test]
    fn persist_images_skips_garbage_bytes() {
        let tmp = tempfile::tempdir().unwrap();
        let cache = tmp.path().join("images");
        let refs = persist_images(&cache, vec![
            RawImage { data: b"garbage".to_vec(), media_type: "image/png".into() },
            RawImage { data: tiny_png(1, 1), media_type: "image/png".into() },
        ]);
        // 嗅探失败那图被跳过（无文件无引用），合法图保留——不失败整个结果
        assert_eq!(refs.len(), 1);
        assert_eq!(refs[0].width, 1);
    }

    #[test]
    fn ttl_cleanup_removes_expired_only() {
        let tmp = tempfile::tempdir().unwrap();
        let cache = tmp.path().join("images");
        std::fs::create_dir_all(&cache).unwrap();
        let old = cache.join("old.png");
        let fresh = cache.join("fresh.jpg");
        let note = cache.join("note.txt"); // 非图片后缀不动
        std::fs::write(&old, b"x").unwrap();
        std::fs::write(&fresh, b"x").unwrap();
        std::fs::write(&note, b"x").unwrap();
        // mtime 拨回 25h 前（TTL 24h 之外）
        let past = std::time::SystemTime::now() - Duration::from_secs(25 * 60 * 60);
        std::fs::File::options().write(true).open(&old).unwrap()
            .set_modified(past).unwrap();
        assert_eq!(cleanup_expired(&cache, IMAGE_TTL), 1);
        assert!(!old.exists());
        assert!(fresh.exists());
        assert!(note.exists());
        // 目录不存在静默 0
        assert_eq!(cleanup_expired(&tmp.path().join("nope"), IMAGE_TTL), 0);
    }
}
