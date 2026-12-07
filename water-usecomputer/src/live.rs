// ── P2 live view：前端面板/审批卡的只读预览与截图读取面（非工具链，无审批）──
// computer/displays   显示器枚举（与工具面同源数据，直出 JSON）
// computer/liveFrame  内存帧预览（采集→缩放→JPEG→base64，不落盘不占缓存配额）
// computer/lastShot   会话最近截图引用（审批卡坐标映射用 width/height/path）
// computer/readShot   截图文件受限读取（仅 usecomputer screenshots 与 mcp images 子树——防任意文件读）

use std::path::{Path, PathBuf};
use std::sync::Arc;

use base64::Engine as _;
use serde_json::{json, Value};

use crate::capture::{self};
use crate::protocol::ImageRef;
use crate::exec::{State, UcError};

/// liveFrame 缩放宽上限（观察用途，省带宽）
const LIVE_MAX_WIDTH: u32 = 960;
/// readShot 单文件上限（截图 q85 ≤1920 边 JPEG 实测 <1MB，10MB 余量充足）
const READ_SHOT_MAX_BYTES: u64 = 10 * 1024 * 1024;

pub async fn displays(_params: Value) -> Result<Value, UcError> {
    #[cfg(any(windows, target_os = "linux"))]
    {
        let list = tokio::task::spawn_blocking(capture::enumerate_displays)
            .await
            .map_err(|e| UcError(format!("blocking 任务失败: {e}")))?
            .map_err(|e| UcError(format!("显示器枚举失败: {e:?}")))?;
        let arr: Vec<Value> = list
            .iter()
            .map(|d| {
                json!({
                    "index": d.index,
                    "origin": { "x": d.origin_x, "y": d.origin_y },
                    "width": d.width, "height": d.height,
                    "scale": d.scale, "primary": d.primary,
                })
            })
            .collect();
        Ok(json!({ "displays": arr }))
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        let _ = _params;
        Err(UcError("unsupported platform: 仅支持 Windows / Linux(X11) 交互会话".into()))
    }
}

pub async fn live_frame(params: Value) -> Result<Value, UcError> {
    #[cfg(any(windows, target_os = "linux"))]
    {
        let display = params["display"].as_u64().unwrap_or(0) as usize;
        let max_w = params["maxWidth"].as_u64().unwrap_or(LIVE_MAX_WIDTH as u64).clamp(320, 1920) as u32;
        let with_overlay = params["overlay"].as_bool().unwrap_or(false);
        let out = tokio::task::spawn_blocking(move || -> Result<Value, String> {
            let list = capture::enumerate_displays().map_err(|e| format!("{e:?}"))?;
            let info = list
                .iter()
                .find(|d| d.index == display)
                .ok_or_else(|| format!("显示器 {display} 不存在"))?;
            let frame = capture::capture_display(info).map_err(|e| format!("{e:?}"))?;
            // 观览帧：按宽上限等比缩放（不做 ≤1920 全尺寸管线——省带宽），overlay 可选
            let (pw, ph) = frame.dimensions();
            let tw = max_w.min(pw);
            let th = (ph as u64 * tw as u64 / pw.max(1) as u64).min(u32::MAX as u64) as u32;
            let mut img = if (tw, th) == (pw, ph) {
                frame
            } else {
                image::imageops::resize(&frame, tw, th, image::imageops::FilterType::Triangle)
            };
            if with_overlay {
                crate::overlay::apply_overlay(&mut img);
            }
            let mut bytes: Vec<u8> = Vec::new();
            let enc = image::codecs::jpeg::JpegEncoder::new_with_quality(&mut bytes, 70);
            img.write_with_encoder(enc).map_err(|e| e.to_string())?;
            let (w, h) = img.dimensions();
            Ok(json!({
                "display": display, "width": w, "height": h,
                "mediaType": "image/jpeg",
                "image": base64::engine::general_purpose::STANDARD.encode(bytes),
            }))
        })
        .await
        .map_err(|e| UcError(format!("blocking 任务失败: {e}")))?
        .map_err(UcError)?;
        Ok(out)
    }
    #[cfg(not(any(windows, target_os = "linux")))]
    {
        let _ = params;
        Err(UcError("unsupported platform: 仅支持 Windows / Linux(X11) 交互会话".into()))
    }
}

pub fn last_shot(state: &Arc<State>, params: Value) -> Result<Value, UcError> {
    let session = params["sessionId"].as_str().unwrap_or("nosession");
    let g = state.sessions.lock().unwrap();
    let shots = g
        .get(session)
        .ok_or_else(|| UcError(format!("会话 {session} 无截图上下文")))?;
    let ctx = shots
        .per_display
        .get(&shots.last_display)
        .ok_or_else(|| UcError(format!("会话 {session} 无截图上下文")))?;
    Ok(json!({
        "display": shots.last_display,
        "width": ctx.img_w, "height": ctx.img_h,
        "path": ctx.path,
    }))
}

/// 截图缓存根（usecomputer screenshots + mcp images——readShot 白名单两处）
fn shot_roots(data_dir: &Path) -> Vec<PathBuf> {
    vec![
        data_dir.join("usecomputer").join("screenshots"),
        data_dir.join("mcp").join("images"),
    ]
}

/// 路径白名单校验：canonicalize 后必须落在任一截图根之下（防任意文件读）
fn path_allowed(data_dir: &Path, path: &Path) -> bool {
    let Ok(canonical) = path.canonicalize() else {
        return false;
    };
    shot_roots(data_dir)
        .iter()
        .filter_map(|r| r.canonicalize().ok())
        .any(|root| canonical.starts_with(&root))
}

fn media_type_of(path: &Path) -> Option<&'static str> {
    match path.extension()?.to_str()?.to_ascii_lowercase().as_str() {
        "jpg" | "jpeg" => Some("image/jpeg"),
        "png" => Some("image/png"),
        _ => None,
    }
}

pub fn read_shot(state: &Arc<State>, params: Value) -> Result<Value, UcError> {
    let raw = params["path"].as_str().unwrap_or("");
    if raw.is_empty() {
        return Err(UcError("缺少 path 参数".into()));
    }
    let path = Path::new(raw);
    if !path_allowed(&state.data_dir, path) {
        return Err(UcError(format!("路径不在截图缓存白名单内: {raw}")));
    }
    let Some(media) = media_type_of(path) else {
        return Err(UcError("仅支持 jpg/png".into()));
    };
    let meta = std::fs::metadata(path).map_err(|e| UcError(format!("读取失败: {e}")))?;
    if meta.len() > READ_SHOT_MAX_BYTES {
        return Err(UcError("文件过大（>10MB）".into()));
    }
    let bytes = std::fs::read(path).map_err(|e| UcError(format!("读取失败: {e}")))?;
    Ok(json!({
        "mediaType": media,
        "data": base64::engine::general_purpose::STANDARD.encode(bytes),
    }))
}

/// 兼容层：ImageRef（exec 内部构造）供 lastShot 未来扩展直接回图引用
#[allow(dead_code)]
fn _image_ref_shape(r: &ImageRef) -> Value {
    json!({ "path": r.path, "mediaType": r.media_type, "width": r.width, "height": r.height })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state_with_root(tmp: &Path) -> Arc<State> {
        State {
            tx: tokio::sync::mpsc::channel(1).0,
            data_dir: tmp.to_path_buf(),
            sessions: std::sync::Mutex::new(std::collections::HashMap::new()),
            latch: crate::latch::InputLatch::new(),
        }
        .into()
    }

    #[test]
    fn read_shot_whitelist_allows_only_shot_roots() {
        let tmp = std::env::temp_dir().join(format!("uc-livetest-{}", std::process::id()));
        let shot_dir = tmp.join("usecomputer").join("screenshots").join("s1");
        std::fs::create_dir_all(&shot_dir).unwrap();
        let inside = shot_dir.join("0001.jpg");
        std::fs::write(&inside, b"x").unwrap();
        let outside = std::env::temp_dir().join("evil.jpg");
        std::fs::write(&outside, b"x").unwrap();
        // Windows 上 canonicalize 需要 \\?\ 前缀可比：starts_with 对 canonical 双方一致
        let st = state_with_root(&tmp);
        assert!(path_allowed(&st.data_dir, &inside));
        assert!(!path_allowed(&st.data_dir, &outside));
        assert!(read_shot(&st, json!({"path": inside.to_string_lossy()})).is_ok());
        assert!(read_shot(&st, json!({"path": outside.to_string_lossy()})).is_err());
        std::fs::remove_dir_all(&tmp).ok();
    }

    #[test]
    fn last_shot_reports_session_ctx() {
        let tmp = std::env::temp_dir().join(format!("uc-lastshot-{}", std::process::id()));
        std::fs::create_dir_all(&tmp).unwrap();
        let st = state_with_root(&tmp);
        let mut m = st.sessions.lock().unwrap();
        m.insert(
            "s1".into(),
            crate::exec::SessionShots {
                last_display: 0,
                per_display: [(
                    0usize,
                    crate::exec::ShotCtx {
                        phys: crate::coords::DisplayRect {
                            origin_x: 0, origin_y: 0, width: 1366, height: 768,
                        },
                        img_w: 1366,
                        img_h: 768,
                        path: "Z:/shot.jpg".into(),
                    },
                )]
                .into_iter()
                .collect(),
            },
        );
        drop(m);
        let v = last_shot(&st, json!({"sessionId": "s1"})).unwrap();
        assert_eq!(v["width"], 1366);
        assert_eq!(v["path"], "Z:/shot.jpg");
        assert!(last_shot(&st, json!({"sessionId": "nope"})).is_err());
        std::fs::remove_dir_all(&tmp).ok();
    }
}
