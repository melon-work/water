// ── wire 图片装载（设计 未公开的设计文档 §2.1/§2.2，L4/L5/G7）──
// 发请求前把 ImageRef 读盘转 base64：中间层（账本/上下文）零文件 IO，转换归本层。
// - 真实宽高：image crate 解码头覆盖自报值（L4，消除伪造小尺寸→预算穿透向量）；
//   mediaType 以实测格式为准（png/jpeg 白名单外按不可解码降级）。
// - 降级语义：文件缺失/损坏/解码失败 → 该图降级为文本占位 [image missing: <path>]，
//   不失败整个请求（G7）；缺失 debug 级、损坏 warn 级日志。
// - 读盘+解码（数百 KB）放 spawn_blocking，不阻塞 tokio worker（L5）。

use std::collections::HashMap;
use std::io::Cursor;

use base64::Engine as _;

use crate::model::{ChatRequest, ContentBlock, ImageRef};

/// 装载成功的 wire 图：base64 就绪，宽高为 image crate 实测真实值（覆盖自报）
pub(crate) struct WireImage {
    pub media_type: String,
    pub data: String, // base64（原始文件字节，不重编码）
    pub width: u32,
    pub height: u32,
}

/// path → 装载成功表。表内缺失（未装载/装载失败）一律按占位降级处理。
pub(crate) struct LoadedImages(HashMap<String, WireImage>);

impl LoadedImages {
    pub(crate) fn empty() -> Self { LoadedImages(HashMap::new()) }

    pub(crate) fn get(&self, path: &str) -> Option<&WireImage> {
        self.0.get(path)
    }

    /// 测试装配用（生产路径经 load_images）
    #[cfg(test)]
    pub(crate) fn insert(&mut self, path: String, img: WireImage) {
        self.0.insert(path, img);
    }
}

/// 降级占位文本（G7）：缺失与损坏共用，不失败整个请求
pub(crate) fn image_placeholder(path: &str) -> String {
    format!("[image missing: {path}]")
}

/// 请求是否含图片面：任一消息含 Image 块或 ToolResult.images 非空。
/// llm/chat 的 vision 门（-32086）与 openai-responses 防御性拒绝共用。
pub(crate) fn request_has_images(req: &ChatRequest) -> bool {
    req.messages.iter().any(|m| m.content.iter().any(|b| match b {
        ContentBlock::Image { .. } => true,
        ContentBlock::ToolResult { images, .. } => !images.is_empty(),
        _ => false,
    }))
}

/// 收集请求内全部 ImageRef（按 path 去重，同文件只装载一次）
fn collect_image_refs(req: &ChatRequest) -> Vec<ImageRef> {
    let mut seen: HashMap<String, ImageRef> = HashMap::new();
    for m in &req.messages {
        for b in &m.content {
            match b {
                ContentBlock::Image { image } => { seen.entry(image.path.clone()).or_insert_with(|| image.clone()); }
                ContentBlock::ToolResult { images, .. } => {
                    for img in images {
                        seen.entry(img.path.clone()).or_insert_with(|| img.clone());
                    }
                }
                _ => {}
            }
        }
    }
    seen.into_values().collect()
}

/// 装载请求内全部图片（spawn_blocking 内同步执行；join 失败按全缺降级，请求照发）
pub(crate) async fn load_images(req: &ChatRequest) -> LoadedImages {
    let refs = collect_image_refs(req);
    if refs.is_empty() { return LoadedImages::empty(); }
    let loaded = tokio::task::spawn_blocking(move || {
        refs.into_iter()
            .filter_map(|r| load_one(&r).map(|w| (r.path.clone(), w)))
            .collect::<HashMap<_, _>>()
    })
    .await
    .unwrap_or_else(|e| {
        tracing::warn!("image load task join failed (all degraded): {e}");
        HashMap::new()
    });
    LoadedImages(loaded)
}

/// 单图装载：读盘 → 探测格式（png/jpeg 白名单）→ 实测宽高 → base64 原始字节
fn load_one(img: &ImageRef) -> Option<WireImage> {
    let bytes = match std::fs::read(&img.path) {
        Ok(b) => b,
        Err(e) => {
            tracing::debug!("image file missing (degraded to placeholder): {} ({e})", img.path);
            return None;
        }
    };
    let reader = image::ImageReader::new(Cursor::new(&bytes))
        .with_guessed_format()
        .ok()
        .and_then(|r| {
            let fmt = r.format()?; // 探测失败（无法判断格式）→ 降级
            Some((r, fmt))
        });
    let (reader, fmt) = match reader {
        Some(v) => v,
        None => {
            tracing::warn!("image format undetectable (degraded): {}", img.path);
            return None;
        }
    };
    let media_type = match fmt {
        image::ImageFormat::Png => "image/png",
        image::ImageFormat::Jpeg => "image/jpeg",
        other => {
            tracing::warn!("image format outside png/jpeg whitelist (degraded): {} ({other:?})", img.path);
            return None;
        }
    };
    if media_type != img.media_type {
        tracing::debug!("image mediaType mismatch, real format wins: {} declared={} real={}",
            img.path, img.media_type, media_type);
    }
    // 真实宽高覆盖自报值（L4）：解析失败（文件损坏）→ 降级，不失败整个请求
    let (width, height) = match reader.into_dimensions() {
        Ok(d) => d,
        Err(e) => {
            tracing::warn!("image dimension decode failed (degraded): {} ({e})", img.path);
            return None;
        }
    };
    if width != img.width || height != img.height {
        tracing::debug!("image self-reported dims overridden: {} declared={}x{} real={width}x{height}",
            img.path, img.width, img.height);
    }
    let data = base64::engine::general_purpose::STANDARD.encode(&bytes);
    Some(WireImage { media_type: media_type.to_string(), data, width, height })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{ChatKind, ChatParams, Message, Role};

    /// 1x1 RGBA PNG（pngsuite 等价最小样本）
    const TINY_PNG: &[u8] = &[
        0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D,
        0x49, 0x48, 0x44, 0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
        0x08, 0x06, 0x00, 0x00, 0x00, 0x1F, 0x15, 0xC4, 0x89, 0x00, 0x00, 0x00,
        0x0A, 0x49, 0x44, 0x41, 0x54, 0x78, 0x9C, 0x63, 0x00, 0x01, 0x00, 0x00,
        0x05, 0x00, 0x01, 0x0D, 0x0A, 0x2D, 0xB4, 0x00, 0x00, 0x00, 0x00, 0x49,
        0x45, 0x4E, 0x44, 0xAE, 0x42, 0x60, 0x82,
    ];

    fn req_with_images(imgs: Vec<ImageRef>) -> ChatRequest {
        ChatRequest {
            stream_id: "s1".into(), model: "m".into(), system: None,
            messages: vec![Message {
                role: Role::User,
                content: imgs.into_iter().map(|image| ContentBlock::Image { image }).collect(),
            }],
            tools: vec![], params: ChatParams::default(), caller: String::new(),
            session_ref: None, kind: ChatKind::Main, extra: serde_json::Map::new(),
        }
    }

    #[test]
    fn request_has_images_detection() {
        assert!(!request_has_images(&req_with_images(vec![])));
        let img = ImageRef { path: "p".into(), media_type: "image/png".into(), width: 1, height: 1 };
        assert!(request_has_images(&req_with_images(vec![img.clone()])));
        // ToolResult.images 非空也算含图
        let mut req = req_with_images(vec![]);
        req.messages[0].content = vec![ContentBlock::ToolResult {
            tool_use_id: "t1".into(), content: "ok".into(), images: vec![img], is_error: false }];
        assert!(request_has_images(&req));
        // 空.images 的旧格式不算
        req.messages[0].content = vec![ContentBlock::ToolResult {
            tool_use_id: "t1".into(), content: "ok".into(), images: vec![], is_error: false }];
        assert!(!request_has_images(&req));
    }

    #[tokio::test]
    async fn load_images_real_dims_override_and_degrade() {
        let dir = tempfile::tempdir().unwrap();
        // 真实 PNG：自报 9999x9999，实测 1x1 覆盖（L4）
        let ok_path = dir.path().join("ok.png");
        std::fs::write(&ok_path, TINY_PNG).unwrap();
        // 损坏文件：png 魔数截断，探测/解码失败
        let corrupt_path = dir.path().join("corrupt.png");
        std::fs::write(&corrupt_path, &TINY_PNG[..20]).unwrap();
        let missing_path = dir.path().join("missing.png");

        let req = req_with_images(vec![
            ImageRef { path: ok_path.to_string_lossy().into(), media_type: "image/png".into(), width: 9999, height: 9999 },
            ImageRef { path: corrupt_path.to_string_lossy().into(), media_type: "image/png".into(), width: 1, height: 1 },
            ImageRef { path: missing_path.to_string_lossy().into(), media_type: "image/png".into(), width: 1, height: 1 },
        ]);
        let loaded = load_images(&req).await;
        let w = loaded.get(ok_path.to_string_lossy().as_ref()).expect("real png loaded");
        assert_eq!((w.width, w.height), (1, 1), "真实宽高覆盖自报值");
        assert_eq!(w.media_type, "image/png");
        assert_eq!(w.data, base64::engine::general_purpose::STANDARD.encode(TINY_PNG));
        assert!(loaded.get(corrupt_path.to_string_lossy().as_ref()).is_none(), "损坏降级");
        assert!(loaded.get(missing_path.to_string_lossy().as_ref()).is_none(), "缺失降级");
    }

    #[test]
    fn placeholder_format() {
        assert_eq!(image_placeholder("C:\\x\\a.jpg"), "[image missing: C:\\x\\a.jpg]");
    }

    #[test]
    fn collect_dedups_by_path() {
        let img = ImageRef { path: "same.png".into(), media_type: "image/png".into(), width: 1, height: 1 };
        let mut req = req_with_images(vec![img.clone()]);
        req.messages[0].content.push(ContentBlock::ToolResult {
            tool_use_id: "t1".into(), content: "ok".into(), images: vec![img], is_error: false });
        assert_eq!(collect_image_refs(&req).len(), 1);
    }

    #[test]
    fn loaded_images_test_construction() {
        // 装配便利：LoadedImages 测试插入路径可用（供 adapter golden 测试构造）
        let mut loaded = LoadedImages::empty();
        loaded.insert("a.png".into(), WireImage {
            media_type: "image/png".into(), data: "QQ==".into(), width: 1, height: 1 });
        assert!(loaded.get("a.png").is_some());
        assert!(loaded.get("ghost.png").is_none());
    }
}
