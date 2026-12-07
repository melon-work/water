// ── #water-usemobile 应用层协议类型与错误码表（设计 §3.1/§3.2）──
// 零 IO 纯数据。ImageRef 与 water-tools/water-mcp/water-usecomputer 逐字一致
//（跨 crate 统一契约，D7 手工镜像 + 契约测试门禁）；错误码段 -32190..-32199
//（未公开的设计文档 §9 族错误码表）。

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

// ── 图片引用（跨 crate 统一契约，water-usecomputer 设计 §2.1）──

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageRef {
    pub path: String,
    /// "image/png" | "image/jpeg"
    pub media_type: String,
    pub width: u32,
    pub height: u32,
}

// ── 错误码表（工具失败 = content=JSON{code,error,message,retryable}，isError=true）──
// 段位 -32190..-32199 全表（设计 §3.1 D12）。
pub mod err {
    /// -32190：adb 二进制三级解析全不中（D14；WATER_USEMOBILE_ADB 指向不存在路径同此码）
    pub const ADB_UNAVAILABLE: i64 = -32190;
    /// -32191：设备列表为空 / 显式 serial 已失联 / offline
    pub const DEVICE_NOT_CONNECTED: i64 = -32191;
    /// -32192：设备 unauthorized（手机上确认 USB 调试授权弹窗）
    pub const DEVICE_UNAUTHORIZED: i64 = -32192;
    /// -32193：serial 省略 + 多台连接设备 + 无会话绑定（先 mobile_devices 选 serial）
    pub const DEVICE_AMBIGUOUS: i64 = -32193;
    /// -32194：per-serial 输入闩被他会话占用（D11，retryable=true）
    pub const SESSION_BUSY: i64 = -32194;
    /// -32195：无最近截图可依 / 坐标超出最近截图 dims（含旋转失配）
    pub const COORDINATE_CONTEXT_INVALID: i64 = -32195;
    /// -32196：screencap 失败 / 非 PNG 输出 / 解码失败（uiDump 采集失败同段）
    pub const CAPTURE_FAILED: i64 = -32196;
    /// -32197：input 命令非零退出/超时；含未知键名
    pub const INJECTION_FAILED: i64 = -32197;
    /// -32198：text 支持子集外（非 ASCII / 含 % / 超长 / 控制字符 / 空文本）
    pub const TEXT_UNSUPPORTED: i64 = -32198;
    /// -32199：插件内部错误（参数缺失/反序列化失败等兜底）
    pub const INTERNAL: i64 = -32199;
}

/// 工具失败响应（provider 回调 wire 形状——字段名与 water-tools chain.rs
/// parse_provider_output 完全对齐：content/isError/summary）。
/// content 为 JSON 字符串：{"code":-3219x,"error":"snake_name","message":"...","retryable":bool}
pub fn tool_failure(code: i64, error: &str, message: impl Into<String>, retryable: bool) -> Value {
    json!({
        "content": json!({
            "code": code,
            "error": error,
            "message": message.into(),
            "retryable": retryable,
        }).to_string(),
        "isError": true,
        "summary": format!("error({error})"),
    })
}

/// 工具成功响应；images 非空才出字段（与 water-tools 输入侧 serde default 对称，
/// 无图结果 wire 形状零漂移）。
pub fn tool_ok(content: impl Into<String>, summary: impl Into<String>, images: &[ImageRef]) -> Value {
    let mut v = json!({
        "content": content.into(),
        "isError": false,
        "summary": summary.into(),
    });
    if !images.is_empty() {
        v["images"] = serde_json::to_value(images).unwrap_or_else(|_| json!([]));
    }
    v
}

/// 从 executeTool 回调参数取会话标识（chain.rs:584-592 携带 sessionId，可为 null）；
/// 缺失/null/空 → "nosession"（闩/缓存均视作同一切面）。
pub fn session_of(params: &Value) -> String {
    match params["sessionId"].as_str() {
        Some(s) if !s.trim().is_empty() => s.trim().to_string(),
        _ => "nosession".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// ImageRef wire 契约（跨 crate 统一金样本）
    #[test]
    fn image_ref_wire_contract() {
        let r = ImageRef {
            path: "C:\\x\\a.jpg".into(),
            media_type: "image/jpeg".into(),
            width: 864,
            height: 1920,
        };
        let v = serde_json::to_value(&r).unwrap();
        assert_eq!(v, json!({
            "path": "C:\\x\\a.jpg", "mediaType": "image/jpeg",
            "width": 864, "height": 1920,
        }));
        let back: ImageRef = serde_json::from_value(v).unwrap();
        assert_eq!(back, r);
    }

    /// 错误响应形状快照 + 全码表连续占段 -32190..-32199
    #[test]
    fn tool_failure_shape_and_code_table() {
        let v = tool_failure(err::SESSION_BUSY, "session_busy", "另一会话占用输入", true);
        assert_eq!(v["isError"], json!(true));
        assert_eq!(v["summary"], json!("error(session_busy)"));
        let c: Value = serde_json::from_str(v["content"].as_str().unwrap()).unwrap();
        assert_eq!(c["code"], json!(-32194));
        assert_eq!(c["error"], json!("session_busy"));
        assert_eq!(c["retryable"], json!(true));
        assert!(c["message"].is_string());
        // 全码表 code 与 error 名对齐（-32190..-32199 段内连续）
        let table: &[(i64, &str)] = &[
            (err::ADB_UNAVAILABLE, "adb_unavailable"),
            (err::DEVICE_NOT_CONNECTED, "device_not_connected"),
            (err::DEVICE_UNAUTHORIZED, "device_unauthorized"),
            (err::DEVICE_AMBIGUOUS, "device_ambiguous"),
            (err::SESSION_BUSY, "session_busy"),
            (err::COORDINATE_CONTEXT_INVALID, "coordinate_context_invalid"),
            (err::CAPTURE_FAILED, "capture_failed"),
            (err::INJECTION_FAILED, "injection_failed"),
            (err::TEXT_UNSUPPORTED, "text_unsupported"),
            (err::INTERNAL, "internal_error"),
        ];
        for (i, (code, _)) in table.iter().enumerate() {
            assert_eq!(*code, -32190 - i as i64, "码表连续占段 -32190..-32199");
        }
    }

    /// 成功响应：空 images 不出字段；带图出 camelCase 数组
    #[test]
    fn tool_ok_images_omitted_when_empty() {
        let v = tool_ok("ok", "s", &[]);
        assert!(v.get("images").is_none());
        let imgs = [ImageRef {
            path: "p".into(), media_type: "image/png".into(), width: 1, height: 2,
        }];
        let v = tool_ok("ok", "s", &imgs);
        assert_eq!(v["images"][0]["mediaType"], json!("image/png"));
        assert_eq!(v["isError"], json!(false));
    }

    /// sessionId 解析：缺失/null/空白 → nosession；正常透传（trim）
    #[test]
    fn session_of_variants() {
        assert_eq!(session_of(&json!({})), "nosession");
        assert_eq!(session_of(&json!({"sessionId": null})), "nosession");
        assert_eq!(session_of(&json!({"sessionId": ""})), "nosession");
        assert_eq!(session_of(&json!({"sessionId": " s1 "})), "s1");
    }
}
