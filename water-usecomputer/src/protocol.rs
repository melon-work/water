// ── #water-usecomputer 应用层协议类型与错误码表（设计 §3.1/§3.2）──
// 零 IO 纯数据。ImageRef 与 water-tools/water-mcp 逐字一致（跨 crate 统一契约，
// D7 手工镜像 + 契约测试门禁）；错误码段 -32180..-32189（未公开的设计文档 §9 族错误码表）。

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

// ── 图片引用（跨 crate 统一契约，water-usecomputer 设计 §2.1）──
// 四个镜像 crate（llm/agent/tools/mcp）逐字一致，防漂移靠契约测试门禁（D7）。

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
// 段位 -32180..-32189；-32180..-32188 为设计 §3 码表，-32189 internal_error 兜底。
pub mod err {
    /// -32180：采集初始化失败 / 无交互桌面（D18 始终上架显式报错，不隐藏功能）
    pub const NO_INTERACTIVE_DISPLAY: i64 = -32180;
    /// -32181：active-session 闩被其他会话持有（D19，retryable=true）
    pub const SESSION_BUSY: i64 = -32181;
    /// -32182：动作执行时显示器几何与最近截图时不一致（热拔插/改分辨率，绝不静默点错）
    pub const DISPLAY_GEOMETRY_CHANGED: i64 = -32182;
    /// -32183：坐标越界（图外）
    pub const COORDINATE_OUT_OF_RANGE: i64 = -32183;
    /// -32184：采集失败（DXGI/GDI 均失败）
    pub const CAPTURE_FAILED: i64 = -32184;
    /// -32185：输入注入失败（enigo）
    pub const INJECTION_FAILED: i64 = -32185;
    /// -32186：未知键名（附支持清单）
    pub const UNKNOWN_KEY: i64 = -32186;
    /// -32187：非 Windows 平台（v1 平台范围声明 D18；crate 可在 Linux 编译但运行时显式报错）
    pub const UNSUPPORTED_PLATFORM: i64 = -32187;
    /// -32188：display 省略且该会话无截图绑定（首轮须先 computer_screenshot，D6）
    pub const NO_SCREENSHOT_CONTEXT: i64 = -32188;
    /// -32189：插件内部错误（参数缺失/反序列化失败等兜底）
    pub const INTERNAL: i64 = -32189;
}

/// 工具失败响应（provider 回调 wire 形状——字段名与 water-tools chain.rs
/// parse_provider_output 完全对齐：content/isError/summary）。
/// content 为 JSON 字符串：{"code":-3218x,"error":"snake_name","message":"...","retryable":bool}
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
/// 缺失/null/空 → "nosession"（D19：视作同一切面）。
pub fn session_of(params: &Value) -> String {
    match params["sessionId"].as_str() {
        Some(s) if !s.trim().is_empty() => s.trim().to_string(),
        _ => "nosession".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// ImageRef wire 契约（跨 crate 统一金样本，与 water-tools protocol.rs 同款断言）
    #[test]
    fn image_ref_wire_contract() {
        let r = ImageRef {
            path: "C:\\x\\a.jpg".into(),
            media_type: "image/jpeg".into(),
            width: 1920,
            height: 1080,
        };
        let v = serde_json::to_value(&r).unwrap();
        assert_eq!(v, json!({
            "path": "C:\\x\\a.jpg", "mediaType": "image/jpeg",
            "width": 1920, "height": 1080,
        }));
        let back: ImageRef = serde_json::from_value(v).unwrap();
        assert_eq!(back, r);
    }

    /// 错误响应形状快照：content 为 JSON 字符串 + isError/summary
    #[test]
    fn tool_failure_shape() {
        let v = tool_failure(err::SESSION_BUSY, "session_busy", "另一会话占用输入", true);
        assert_eq!(v["isError"], json!(true));
        assert_eq!(v["summary"], json!("error(session_busy)"));
        let c: Value = serde_json::from_str(v["content"].as_str().unwrap()).unwrap();
        assert_eq!(c["code"], json!(-32181));
        assert_eq!(c["error"], json!("session_busy"));
        assert_eq!(c["retryable"], json!(true));
        assert!(c["message"].is_string());
        // 全码表 code 与 error 名对齐（-32180..-32189 段内）
        let table: &[(i64, &str)] = &[
            (err::NO_INTERACTIVE_DISPLAY, "no_interactive_display"),
            (err::SESSION_BUSY, "session_busy"),
            (err::DISPLAY_GEOMETRY_CHANGED, "display_geometry_changed"),
            (err::COORDINATE_OUT_OF_RANGE, "coordinate_out_of_range"),
            (err::CAPTURE_FAILED, "capture_failed"),
            (err::INJECTION_FAILED, "injection_failed"),
            (err::UNKNOWN_KEY, "unknown_key"),
            (err::UNSUPPORTED_PLATFORM, "unsupported_platform"),
            (err::NO_SCREENSHOT_CONTEXT, "no_screenshot_context"),
            (err::INTERNAL, "internal_error"),
        ];
        for (i, (code, _)) in table.iter().enumerate() {
            assert_eq!(*code, -32180 - i as i64, "码表连续占段 -32180..-32189");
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
