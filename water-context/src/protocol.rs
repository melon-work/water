// ── #water-context 应用层协议类型（零 IO 纯数据；camelCase）──
// Message/ContentBlock 与 water-llm/agent wire 兼容（llm/chat 消息载荷）。

use serde::{Deserialize, Serialize};
use serde_json::Value;

// ── 块式内容（与 water-llm wire 兼容）──

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role { User, Assistant }

/// 图片引用（引用式而非内联 base64——water-usecomputer 未公开的设计文档 §2.1 全链路统一表示；
/// wire 转换（读盘转 base64）归 water-llm，中间层零文件 IO）。
/// 跨 crate 统一类型契约（D7：镜像面共 llm/agent/context/session 四处，须逐字一致）
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageRef {
    pub path: String,
    pub media_type: String, // "image/png" | "image/jpeg"
    pub width: u32,
    pub height: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum ContentBlock {
    Text { text: String },
    Thinking { thinking: String },
    ToolUse { id: String, name: String, input: Value },
    ToolResult {
        tool_use_id: String,
        content: String,
        // 截图等工具产图引用（serde default：旧账本/旧 wire 无此字段回放不破）
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<ImageRef>,
        #[serde(default)]
        is_error: bool,
        /// 与 water-agent/session 对齐的结果元数据；OpenAI 适配只留 content 时，
        /// context 还会把这些字段渲染进 content 前缀。
        #[serde(default, skip_serializing_if = "Option::is_none")]
        outcome: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error_class: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_policy: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        effect: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reconcile_required: Option<bool>,
    },
    /// user 角色附图（wire type:"image"）——账本投影只产 ToolResult.images 内联引用；
    /// 独立 Image 块为 water-agent 转述/降级链路（D12）对齐的协议面
    Image { image: ImageRef },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Message {
    pub role: Role,
    pub content: Vec<ContentBlock>,
}

// ── 账本消息轨行（session/getEntries 返回的行格式；与 session/agent wire 兼容）──

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum MessageLine {
    User { ts: i64, text: String, #[serde(default, skip_serializing_if = "Option::is_none")] turn_id: Option<String> },
    Assistant { ts: i64, turn_id: String, content: Vec<ContentBlock> },
    ToolResult {
        ts: i64,
        tool_use_id: String,
        content: String,
        // 工具产图引用（serde default 兼容旧账本行；空不出字段保持旧 wire 字节一致）
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<ImageRef>,
        is_error: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        outcome: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error_class: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_policy: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        effect: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reconcile_required: Option<bool>,
    },
}

// ── llm/chat 请求类型（与 water-llm wire 兼容；Compact 摘要调用用）──

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChatParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ChatKind { Main, Compact }

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChatRequest {
    pub stream_id: String,
    pub model: String,
    #[serde(default)]
    pub system: Option<String>,
    #[serde(default)]
    pub tools: Vec<Value>,
    #[serde(default)]
    pub messages: Vec<Message>,
    #[serde(default)]
    pub params: ChatParams,
    #[serde(default)]
    pub caller: String,
    #[serde(default)]
    pub session_ref: Option<String>,
    #[serde(default = "default_kind")]
    pub kind: ChatKind,
}

fn default_kind() -> ChatKind { ChatKind::Main }

// ── llm 流事件（llm/onDelta|onFinal|onError → mpsc）──

#[derive(Debug)]
pub enum LlmStreamEvent {
    Delta { seq: u64, event: Value },
    Final { message: Value, usage: Value, stop_reason: String },
    Error { code: i64, message: String },
}

// ── 策略（决策 13 三元组之一）──

/// 策略标识（回投 strategyName/strategyVersion 标注用；无绑定模型——
/// M2.5 registerStrategy 已删，装配在 build 显式二选一，preset 归贡献点）
pub const STRATEGY_NAME: &str = "code";
// 批1 起 v2（未公开的设计文档 §5）：worldState 迁消息尾 + <memory> 索引化无条件渲染 + 身份段瘦身
pub const STRATEGY_VERSION: &str = "code-v2";

// ── 错误（-32130..-32139）──

#[derive(Debug)]
pub enum ContextError {
    LedgerRead(String),      // -32130 账本读取失败（session/getEntries 不可达或错误）
    BuildNotFound(String),   // -32131 buildId 不存在/已终结
    StrategyInvalid(String), // -32132 策略未注册/非法
    AssemblyInvalid(String), // -32133 装配二选一校验失败（未公开的设计文档 §6 规则 6）
    Internal(String),        // -32139
}

impl ContextError {
    pub fn code(&self) -> i64 {
        match self {
            ContextError::LedgerRead(_) => -32130,
            ContextError::BuildNotFound(_) => -32131,
            ContextError::StrategyInvalid(_) => -32132,
            ContextError::AssemblyInvalid(_) => -32133,
            ContextError::Internal(_) => -32139,
        }
    }
}

impl std::fmt::Display for ContextError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ContextError::LedgerRead(m) => write!(f, "ledger read failed: {m}"),
            ContextError::BuildNotFound(m) => write!(f, "build not found: {m}"),
            ContextError::StrategyInvalid(m) => write!(f, "strategy invalid: {m}"),
            ContextError::AssemblyInvalid(m) => write!(f, "assembly invalid: {m}"),
            ContextError::Internal(m) => write!(f, "internal: {m}"),
        }
    }
}

impl std::error::Error for ContextError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_wire_compatible() {
        let m = Message {
            role: Role::User,
            content: vec![ContentBlock::ToolResult {
                tool_use_id: "t1".into(), content: "ok".into(), images: vec![], is_error: false, outcome: None, error_class: None, retry_policy: None, effect: None, reconcile_required: None }],
        };
        let v = serde_json::to_value(&m).unwrap();
        assert_eq!(v["content"][0]["type"], "toolResult");
        assert_eq!(v["content"][0]["toolUseId"], "t1");
    }

    /// 图片引用 wire 契约（未公开的设计文档 §2.1 跨 crate 统一形状，D7）：
    /// ToolResult.images camelCase 键、空不出字段；Image 变体 type:"image"；
    /// 旧格式（无 images）反序列化不破
    #[test]
    fn image_ref_and_tool_result_images_wire_contract() {
        let img = ImageRef {
            path: "C:\\x\\a.jpg".into(), media_type: "image/jpeg".into(),
            width: 1_920, height: 1_080,
        };
        // ToolResult 带 images：字段键 camelCase（本 crate 既有字段风格）
        let b = ContentBlock::ToolResult {
            tool_use_id: "t1".into(), content: "ok".into(),
            images: vec![img.clone()], is_error: false, outcome: None, error_class: None, retry_policy: None, effect: None, reconcile_required: None,
        };
        let v = serde_json::to_value(&b).unwrap();
        assert_eq!(v, serde_json::json!({
            "type": "toolResult", "toolUseId": "t1", "content": "ok",
            "images": [{ "path": "C:\\x\\a.jpg", "mediaType": "image/jpeg",
                          "width": 1_920, "height": 1_080 }],
            "isError": false
        }));
        // 空 images 不出字段（旧 wire 字节一致）
        let b0 = ContentBlock::ToolResult {
            tool_use_id: "t1".into(), content: "ok".into(), images: vec![], is_error: false, outcome: None, error_class: None, retry_policy: None, effect: None, reconcile_required: None };
        let v0 = serde_json::to_value(&b0).unwrap();
        assert!(v0.as_object().unwrap().get("images").is_none());
        // 旧格式（无 images 键）回放：serde default 补空
        let old = serde_json::json!({
            "type": "toolResult", "toolUseId": "t9", "content": "legacy", "isError": false });
        let b9: ContentBlock = serde_json::from_value(old).unwrap();
        match b9 {
            ContentBlock::ToolResult { images, .. } => assert!(images.is_empty()),
            other => panic!("expected toolResult, got {other:?}"),
        }
        // Image 变体：wire type:"image" + 嵌套引用 camelCase
        let iv = serde_json::to_value(ContentBlock::Image { image: img }).unwrap();
        assert_eq!(iv["type"], "image");
        assert_eq!(iv["image"]["path"], "C:\\x\\a.jpg");
        assert_eq!(iv["image"]["mediaType"], "image/jpeg");
        assert_eq!(iv["image"]["width"], 1_920);
        assert_eq!(iv["image"]["height"], 1_080);
    }

    #[test]
    fn tool_result_outcome_metadata_is_optional_and_camel_case() {
        let block: ContentBlock = serde_json::from_value(serde_json::json!({
            "type": "toolResult", "toolUseId": "t1", "content": "unknown", "isError": true,
            "outcome": "outcomeUnknown", "errorClass": "timeout",
            "retryPolicy": {
                "mode": "reconcileRequired", "reason": "先只读对账", "retryAfterMs": 500,
            },
            "effect": "mutating", "reconcileRequired": true,
        })).unwrap();
        let wire = serde_json::to_value(&block).unwrap();
        assert_eq!(wire["outcome"], "outcomeUnknown");
        assert_eq!(wire["errorClass"], "timeout");
        assert_eq!(wire["retryPolicy"]["mode"], "reconcileRequired");
        assert_eq!(wire["retryPolicy"]["reason"], "先只读对账");
        assert_eq!(wire["retryPolicy"]["retryAfterMs"], 500);
        assert_eq!(wire["effect"], "mutating");
        assert_eq!(wire["reconcileRequired"], true);

        let legacy_string: ContentBlock = serde_json::from_value(serde_json::json!({
            "type": "toolResult", "toolUseId": "old-string", "content": "ok",
            "isError": false, "retryPolicy": "allowAfterFix",
        })).unwrap();
        assert!(matches!(&legacy_string, ContentBlock::ToolResult {
            retry_policy: Some(Value::String(mode)), ..
        } if mode == "allowAfterFix"));
        assert_eq!(serde_json::to_value(legacy_string).unwrap()["retryPolicy"], "allowAfterFix");

        let legacy: ContentBlock = serde_json::from_value(serde_json::json!({
            "type": "toolResult", "toolUseId": "old", "content": "ok", "isError": false,
        })).unwrap();
        assert!(matches!(&legacy, ContentBlock::ToolResult {
            outcome: None, error_class: None, retry_policy: None, effect: None,
            reconcile_required: None, ..
        }));
        let wire = serde_json::to_value(legacy).unwrap();
        for key in ["outcome", "errorClass", "retryPolicy", "effect", "reconcileRequired"] {
            assert!(wire.get(key).is_none());
        }
    }

    #[test]
    fn chat_request_shape() {
        let r = ChatRequest {
            stream_id: "s1".into(), model: "mock/m".into(), system: None,
            tools: vec![serde_json::json!({"name": "read"})],
            messages: vec![], params: ChatParams::default(),
            caller: "#water-context".into(), session_ref: None, kind: ChatKind::Compact,
        };
        let v = serde_json::to_value(&r).unwrap();
        assert_eq!(v["streamId"], "s1");
        assert_eq!(v["kind"], "compact");
        assert_eq!(v["tools"][0]["name"], "read"); // 批3：tools 前缀透传
    }

    #[test]
    fn error_codes() {
        assert_eq!(ContextError::LedgerRead("x".into()).code(), -32130);
        assert_eq!(ContextError::BuildNotFound("x".into()).code(), -32131);
        assert_eq!(ContextError::StrategyInvalid("x".into()).code(), -32132);
        assert_eq!(ContextError::AssemblyInvalid("x".into()).code(), -32133);
        assert_eq!(ContextError::Internal("x".into()).code(), -32139);
    }
}
