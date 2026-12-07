// ── P2 live view：前端面板/审批卡的只读预览与截图读取面（非工具链，无审批）──
// mobile/devices   设备枚举（与工具面同源数据，直出 JSON）
// mobile/liveFrame 内存帧预览（screencap→按宽上限缩放→JPEG→base64，不落盘不占缓存配额）
// mobile/lastShot  会话最近截图引用（审批卡坐标映射用 serial/width/height）
// mobile/readShot  截图文件受限读取（仅 usemobile screenshots 与 mcp images 子树——防任意文件读）

use std::path::{Path, PathBuf};
use std::sync::Arc;

use base64::Engine as _;
use serde_json::{json, Value};

use crate::adb::{self, AdbError};
use crate::exec::{State, UmError};
use crate::parse;

/// liveFrame 缩放宽上限默认（竖屏手机观览，省带宽；schema 侧 clamp 240..1080）
const LIVE_MAX_WIDTH: u32 = 480;
const READ_SHOT_MAX_BYTES: u64 = 10 * 1024 * 1024;

pub async fn devices(adb_path: &Path) -> Result<Value, UmError> {
    let out = adb::run(adb_path, &["devices", "-l"], adb::T_DEVICES)
        .await
        .map_err(|e| UmError(format!("adb devices 失败：{}", e)))?;
    let list = parse::parse_devices_l(&out.stdout_str());
    let mut arr = Vec::new();
    for d in &list {
        let mut v = json!({ "serial": d.serial, "state": d.state });
        if let Some(m) = &d.model { v["model"] = json!(m); }
        if let Some(p) = &d.product { v["product"] = json!(p); }
        // 分辨率：仅 connected 台补查（unauthorized 查不到——缺省）
        if d.state == "device" {
            if let Ok(sz) = adb::run(adb_path, &["-s", &d.serial, "shell", "wm size"], adb::T_WM_SIZE).await {
                let (w, h) = parse::parse_wm_size(&sz.stdout_str()).unwrap_or((0, 0));
                v["width"] = json!(w);
                v["height"] = json!(h);
            }
        }
        arr.push(v);
    }
    Ok(json!({ "devices": arr }))
}

pub async fn live_frame(state: &Arc<State>, params: Value) -> Result<Value, UmError> {
    // serial 解析：显式 > 唯一 connected 台自动（面板选择器的语义；无会话绑定参与）
    let adb_path = crate::adb::resolve_adb()
        .ok_or_else(|| UmError("adb 不可用（-32190 同义：安装 platform-tools 或设 WATER_USEMOBILE_ADB）".into()))?;
    let serial = match params["serial"].as_str().filter(|s| !s.is_empty()) {
        Some(s) => s.to_string(),
        None => {
            let out = adb::run(&adb_path, &["devices", "-l"], adb::T_DEVICES)
                .await
                .map_err(|e| UmError(format!("adb devices 失败：{e}")))?;
            let connected: Vec<_> = parse::parse_devices_l(&out.stdout_str())
                .into_iter()
                .filter(|d| d.state == "device")
                .collect();
            match connected.len() {
                1 => connected[0].serial.clone(),
                0 => return Err(UmError("无已连接设备".into())),
                _ => return Err(UmError("多台设备且未指定 serial".into())),
            }
        }
    };
    let max_w = params["maxWidth"].as_u64().unwrap_or(LIVE_MAX_WIDTH as u64).clamp(240, 1080) as u32;
    let with_overlay = params["overlay"].as_bool().unwrap_or(false);

    let out = adb::run(&adb_path, &["-s", &serial, "exec-out", "screencap", "-p"], adb::T_SCREENCAP)
        .await
        .map_err(map_capture_err)?;
    if !parse::is_png(&out.stdout) {
        return Err(UmError("screencap 输出非 PNG（设备拒绝或非图像数据）".into()));
    }
    // 观览帧：按宽上限等比缩放（不走 ≤1920 全尺寸管线与缓存——省带宽不落盘）；
    // 全程 RgbImage（overlay 与编码同域）
    let img = image::load_from_memory(&out.stdout)
        .map_err(|e| UmError(format!("PNG 解码失败：{e}")))?;
    let mut rgb = img.into_rgb8();
    let (pw, ph) = rgb.dimensions();
    let tw = max_w.min(pw);
    let th = ((ph as u64 * tw as u64) / pw.max(1) as u64).min(u32::MAX as u64) as u32;
    if (tw, th) != (pw, ph) {
        rgb = image::imageops::resize(&rgb, tw, th, image::imageops::FilterType::Triangle);
    }
    if with_overlay {
        crate::overlay::apply_overlay(&mut rgb);
    }
    let mut bytes: Vec<u8> = Vec::new();
    let mut enc = image::codecs::jpeg::JpegEncoder::new_with_quality(&mut bytes, 70);
    enc.encode_image(&rgb).map_err(|e| UmError(format!("编码失败：{e}")))?;
    let (w, h) = rgb.dimensions();
    let _ = state; // 预留（与 usecomputer 形参对齐；无会话态参与）
    Ok(json!({
        "serial": serial, "width": w, "height": h,
        "mediaType": "image/jpeg",
        "image": base64::engine::general_purpose::STANDARD.encode(bytes),
    }))
}

fn map_capture_err(e: AdbError) -> UmError {
    UmError(format!("screencap 失败：{e}"))
}

pub fn last_shot(state: &Arc<State>, params: Value) -> Result<Value, UmError> {
    let session = params["sessionId"].as_str().unwrap_or("nosession");
    let g = state.sessions.lock().unwrap();
    let ms = g
        .get(session)
        .ok_or_else(|| UmError(format!("会话 {session} 无截图上下文")))?;
    let serial = ms
        .last_serial
        .as_ref()
        .ok_or_else(|| UmError(format!("会话 {session} 无截图上下文")))?;
    let ctx = ms
        .per_serial
        .get(serial)
        .ok_or_else(|| UmError(format!("会话 {session} 无截图上下文")))?;
    Ok(json!({
        "serial": serial,
        "width": ctx.img_w, "height": ctx.img_h,
    }))
}

/// 截图缓存根（usemobile screenshots + mcp images——readShot 白名单两处，沿 usecomputer 同款）
fn shot_roots(data_dir: &Path) -> Vec<PathBuf> {
    vec![
        data_dir.join("usemobile").join("screenshots"),
        data_dir.join("mcp").join("images"),
    ]
}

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

pub fn read_shot(state: &Arc<State>, params: Value) -> Result<Value, UmError> {
    let raw = params["path"].as_str().unwrap_or("");
    if raw.is_empty() {
        return Err(UmError("缺少 path 参数".into()));
    }
    let path = Path::new(raw);
    if !path_allowed(&state.data_dir, path) {
        return Err(UmError(format!("路径不在截图缓存白名单内: {raw}")));
    }
    let Some(media) = media_type_of(path) else {
        return Err(UmError("仅支持 jpg/png".into()));
    };
    let meta = std::fs::metadata(path).map_err(|e| UmError(format!("读取失败：{e}")))?;
    if meta.len() > READ_SHOT_MAX_BYTES {
        return Err(UmError("文件过大（>10MB）".into()));
    }
    let bytes = std::fs::read(path).map_err(|e| UmError(format!("读取失败：{e}")))?;
    Ok(json!({
        "mediaType": media,
        "data": base64::engine::general_purpose::STANDARD.encode(bytes),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::{MobileSession, State};
    use crate::parse::ShotCtx;
    use std::collections::HashMap;

    fn state_with_root(tmp: &Path) -> Arc<State> {
        State {
            tx: tokio::sync::mpsc::channel(1).0,
            data_dir: tmp.to_path_buf(),
            sessions: std::sync::Mutex::new(HashMap::new()),
            latch: crate::latch::InputLatch::new(),
            scrcpy: crate::scrcpy::ScrcpyHub::default(),
            unlock: crate::unlock::UnlockHub::default(),
        }
        .into()
    }

    #[test]
    fn read_shot_whitelist_allows_only_shot_roots() {
        let tmp = std::env::temp_dir().join(format!("um-livetest-{}", std::process::id()));
        let shot_dir = tmp.join("usemobile").join("screenshots").join("s1");
        std::fs::create_dir_all(&shot_dir).unwrap();
        let inside = shot_dir.join("0001.jpg");
        std::fs::write(&inside, b"x").unwrap();
        let outside = std::env::temp_dir().join(format!("um-evil-{}.jpg", std::process::id()));
        std::fs::write(&outside, b"x").unwrap();
        let st = state_with_root(&tmp);
        assert!(read_shot(&st, json!({"path": inside.to_string_lossy()})).is_ok());
        assert!(read_shot(&st, json!({"path": outside.to_string_lossy()})).is_err());
        std::fs::remove_dir_all(&tmp).ok();
        std::fs::remove_file(&outside).ok();
    }

    #[test]
    fn last_shot_reports_session_ctx() {
        let tmp = std::env::temp_dir().join(format!("um-lastshot-{}", std::process::id()));
        std::fs::create_dir_all(&tmp).unwrap();
        let st = state_with_root(&tmp);
        let ctx = ShotCtx { img_w: 1080, img_h: 1920, scale: 1.0, phys_w: 1080, phys_h: 1920 };
        let mut ms = MobileSession::default();
        ms.last_serial = Some("49ec52f0".into());
        ms.per_serial.insert("49ec52f0".into(), ctx);
        st.sessions.lock().unwrap().insert("s1".into(), ms);
        let v = last_shot(&st, json!({"sessionId": "s1"})).unwrap();
        assert_eq!(v["width"], 1080);
        assert_eq!(v["height"], 1920);
        assert_eq!(v["serial"], "49ec52f0");
        assert!(last_shot(&st, json!({"sessionId": "nope"})).is_err());
        std::fs::remove_dir_all(&tmp).ok();
    }
}
