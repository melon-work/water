// ── 协议数据模型：Message 块式（Anthropic 风格超集）、ChatRequest、StreamEvent ──
// melon 协议面一律 camelCase；provider wire 格式由 adapter 内部结构转换。

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

// ── 消息 ──

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    User,
    Assistant,
}

/// 引用式图片表示（跨插件统一契约，设计 未公开的设计文档 §2.1）：
/// 中间层零文件 IO，wire 序列化时才由 adapter 读盘转 base64。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageRef {
    pub path: String,
    pub media_type: String, // "image/png" | "image/jpeg"
    pub width: u32,
    pub height: u32,
}

/// Anthropic 风格块式内容：是无损投影到 OpenAI 扁平格式的超集
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum ContentBlock {
    Text { text: String },
    Thinking { thinking: String },
    ToolUse { id: String, name: String, input: Value },
    ToolResult {
        tool_use_id: String,
        content: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<ImageRef>,
        #[serde(default)]
        is_error: bool,
    },
    /// user 角色附图（wire 上 type:"image"）
    Image { image: ImageRef },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Message {
    pub role: Role,
    pub content: Vec<ContentBlock>,
}

// ── 工具定义（agent 侧生成 JSON schema）──

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolDefinition {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
}

// ── 请求 ──

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChatParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub top_p: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub top_k: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stop: Option<Vec<String>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ChatKind {
    Main,
    Compact,
    Title,
    Risk,
}

impl ChatKind {
    pub fn is_auxiliary(&self) -> bool { !matches!(self, ChatKind::Main) }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChatRequest {
    pub stream_id: String,
    /// "provider/model" 格式；省略 provider 前缀时按 defaultModel/唯一匹配解析
    pub model: String,
    #[serde(default)]
    pub system: Option<String>,
    #[serde(default)]
    pub messages: Vec<Message>,
    #[serde(default)]
    pub tools: Vec<ToolDefinition>,
    #[serde(default)]
    pub params: ChatParams,
    /// 调用方 Source（冗余自文档；权威 = 帧 header.source）
    #[serde(default)]
    pub caller: String,
    #[serde(default)]
    pub session_ref: Option<String>,
    #[serde(default = "default_kind")]
    pub kind: ChatKind,
    /// provider 专有参数逃生舱（cache_control、网关透传等），adapter 识别子集
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

fn default_kind() -> ChatKind { ChatKind::Main }

// ── 流事件（统一归一面）──

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum StopReason {
    EndTurn,
    ToolUse,
    MaxTokens,
    StopSequence,
    Cancelled,
    Error,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum StreamEvent {
    TextDelta { text: String },
    ThinkingDelta { text: String },
    ToolUseStart { id: String, name: String },
    ToolUseDelta { id: String, args_json_fragment: String },
    ToolUseEnd { id: String },
    UsageUpdate { input_tokens: u64, output_tokens: u64 },
    /// 权威终态：final_message 携带完整消息（QoS-0 容忍，delta 仅供参考）
    Stop { reason: StopReason, final_message: Message },
}

// ── 模型信息 / 能力 ──

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelInfo {
    pub id: String,
    pub provider: String,
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default)]
    pub context_window: Option<u64>,
    /// 建议值来源（OpenRouter 型 /models 的 max_completion_tokens / top_provider.max_completion_tokens；
    /// 标准 OpenAI/Anthropic 接口无此字段 → None）
    #[serde(default)]
    pub max_output_tokens: Option<u64>,
}

// ── 错误（-32080..-32089）──

#[derive(Debug)]
pub enum LlmError {
    ProviderNotConfigured(String), // -32080
    ModelNotFound(String),         // -32081
    InvalidCredential(String),     // -32082
    /// -32083 retryable；retry_after_ms 来自 429 响应的 Retry-After / retry-after-ms 头
    /// （调用方退避下限提示；无头或不可解析为 None，调用方用默认退避）
    RateLimited { message: String, retry_after_ms: Option<u64> },
    Timeout(String),               // -32084 retryable
    StreamInterrupted(String),     // -32085 retryable
    CapabilityUnsupported(String), // -32086
    RequestTooLarge(String),       // -32087
    Internal(String),              // -32088
}

impl LlmError {
    pub fn code(&self) -> i64 {
        match self {
            LlmError::ProviderNotConfigured(_) => -32080,
            LlmError::ModelNotFound(_) => -32081,
            LlmError::InvalidCredential(_) => -32082,
            LlmError::RateLimited { .. } => -32083,
            LlmError::Timeout(_) => -32084,
            LlmError::StreamInterrupted(_) => -32085,
            LlmError::CapabilityUnsupported(_) => -32086,
            LlmError::RequestTooLarge(_) => -32087,
            LlmError::Internal(_) => -32088,
        }
    }

    pub fn retryable(&self) -> bool {
        matches!(self, LlmError::RateLimited { .. } | LlmError::Timeout(_) | LlmError::StreamInterrupted(_))
    }

    /// 限流错误携带的服务端退避提示（毫秒）；非 RateLimited 或无头 → None
    pub fn retry_after_ms(&self) -> Option<u64> {
        match self {
            LlmError::RateLimited { retry_after_ms, .. } => *retry_after_ms,
            _ => None,
        }
    }

    /// 为 RateLimited 附加服务端退避提示（其他变体原样返回——Retry-After 只对限流有意义）
    pub fn with_retry_after(self, ms: Option<u64>) -> Self {
        match self {
            LlmError::RateLimited { message, retry_after_ms } =>
                LlmError::RateLimited { message, retry_after_ms: ms.or(retry_after_ms) },
            other => other,
        }
    }
}

impl std::fmt::Display for LlmError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LlmError::ProviderNotConfigured(m) => write!(f, "provider not configured: {m}"),
            LlmError::ModelNotFound(m) => write!(f, "model not found: {m}"),
            LlmError::InvalidCredential(m) => write!(f, "invalid credential: {m}"),
            LlmError::RateLimited { message, .. } => write!(f, "rate limited: {message}"),
            LlmError::Timeout(m) => write!(f, "timeout: {m}"),
            LlmError::StreamInterrupted(m) => write!(f, "stream interrupted: {m}"),
            LlmError::CapabilityUnsupported(m) => write!(f, "capability unsupported: {m}"),
            LlmError::RequestTooLarge(m) => write!(f, "request too large: {m}"),
            LlmError::Internal(m) => write!(f, "internal: {m}"),
        }
    }
}

impl std::error::Error for LlmError {}

impl From<serde_json::Error> for LlmError {
    fn from(e: serde_json::Error) -> Self { LlmError::Internal(e.to_string()) }
}

/// reqwest 错误归类：timeout → Timeout；连接/请求发送/响应体中途（reset、提前 EOF、
/// 解码失败）→ StreamInterrupted（瞬态网络故障，retryable）；其余（builder/redirect/
/// status——运行期几乎不可达）→ Internal。此前 body/request 类落 Internal 被判不可重试，
/// 流中途断连因此无法重试——是「网络抖动一击必杀整轮」的分类缺口之一
impl From<reqwest::Error> for LlmError {
    fn from(e: reqwest::Error) -> Self {
        if e.is_timeout() { LlmError::Timeout(e.to_string()) }
        else if e.is_connect() || e.is_request() || e.is_body() || e.is_decode() {
            LlmError::StreamInterrupted(e.to_string())
        }
        else { LlmError::Internal(e.to_string()) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn content_block_camel_case() {
        let b = ContentBlock::ToolResult {
            tool_use_id: "t1".into(), content: "ok".into(),
            images: vec![], is_error: false,
        };
        let v = serde_json::to_value(&b).unwrap();
        assert_eq!(v, json!({"type":"toolResult","toolUseId":"t1","content":"ok","isError":false}));
    }

    #[test]
    fn tool_result_images_wire_and_old_format_compat() {
        // 含图 wire：images 数组 camelCase（跨插件统一契约）
        let b = ContentBlock::ToolResult {
            tool_use_id: "t1".into(), content: "ok".into(),
            images: vec![ImageRef {
                path: "C:\\x\\a.jpg".into(), media_type: "image/jpeg".into(),
                width: 1920, height: 1080,
            }],
            is_error: false,
        };
        let v = serde_json::to_value(&b).unwrap();
        assert_eq!(v, json!({
            "type":"toolResult","toolUseId":"t1","content":"ok",
            "images":[{"path":"C:\\x\\a.jpg","mediaType":"image/jpeg","width":1920,"height":1080}],
            "isError":false
        }));
        // 旧格式（无 images 字段）反序列化兼容：serde default → 空 vec
        let old: ContentBlock = serde_json::from_value(json!({
            "type":"toolResult","toolUseId":"t2","content":"legacy","isError":true
        })).unwrap();
        match old {
            ContentBlock::ToolResult { tool_use_id, content, images, is_error } => {
                assert_eq!(tool_use_id, "t2");
                assert_eq!(content, "legacy");
                assert!(images.is_empty());
                assert!(is_error);
            }
            other => panic!("expected ToolResult, got {other:?}"),
        }
    }

    #[test]
    fn image_block_wire_roundtrip() {
        let b = ContentBlock::Image { image: ImageRef {
            path: "E:\\shots\\0007.jpg".into(), media_type: "image/jpeg".into(),
            width: 1920, height: 1080,
        }};
        let v = serde_json::to_value(&b).unwrap();
        assert_eq!(v, json!({
            "type":"image",
            "image":{"path":"E:\\shots\\0007.jpg","mediaType":"image/jpeg","width":1920,"height":1080}
        }));
        let back: ContentBlock = serde_json::from_value(v).unwrap();
        assert_eq!(back, b);
    }

    #[test]
    fn stream_event_tool_use_delta() {
        let e = StreamEvent::ToolUseDelta { id: "t1".into(), args_json_fragment: "{\"a\":".into() };
        let v = serde_json::to_value(&e).unwrap();
        assert_eq!(v, json!({"type":"toolUseDelta","id":"t1","argsJsonFragment":"{\"a\":"}));
    }

    #[test]
    fn chat_request_full_roundtrip() {
        let raw = json!({
            "streamId": "s1", "model": "anthropic/claude-sonnet-4.5",
            "system": "sys", "messages": [{"role":"user","content":[{"type":"text","text":"hi"}]}],
            "tools": [{"name":"read","description":"r","inputSchema":{"type":"object"}}],
            "params": {"maxTokens": 1024, "topK": 40},
            "caller": "#water-agent", "sessionRef": "sess-1", "kind": "main",
            "cacheControl": {"type":"ephemeral"}
        });
        let req: ChatRequest = serde_json::from_value(raw).unwrap();
        assert_eq!(req.stream_id, "s1");
        assert_eq!(req.params.top_k, Some(40));
        assert_eq!(req.kind, ChatKind::Main);
        assert_eq!(req.extra.get("cacheControl").unwrap()["type"], "ephemeral");
    }

    #[test]
    fn error_codes() {
        assert_eq!(LlmError::ProviderNotConfigured("x".into()).code(), -32080);
        assert_eq!(LlmError::RateLimited { message: "x".into(), retry_after_ms: None }.code(), -32083);
        assert!(LlmError::Timeout("x".into()).retryable());
        assert!(!LlmError::InvalidCredential("x".into()).retryable());
    }

    // Retry-After 只对限流有意义：RateLimited 附加/读取；其他变体 with_retry_after 原样返回
    #[test]
    fn retry_after_only_on_rate_limited() {
        let rl = LlmError::RateLimited { message: "HTTP 429".into(), retry_after_ms: None };
        assert_eq!(rl.retry_after_ms(), None);
        let rl = rl.with_retry_after(Some(2500));
        assert_eq!(rl.retry_after_ms(), Some(2500));
        assert!(rl.retryable());
        assert_eq!(rl.to_string(), "rate limited: HTTP 429");
        // 已有值不被 None 覆盖
        assert_eq!(rl.with_retry_after(None).retry_after_ms(), Some(2500));
        // 非限流变体忽略
        let t = LlmError::Timeout("x".into()).with_retry_after(Some(9));
        assert!(matches!(t, LlmError::Timeout(_)));
        assert_eq!(t.retry_after_ms(), None);
    }

    // reqwest 归类缺口修复：连接类错误（端口拒绝）→ StreamInterrupted（retryable），
    // 不再落 Internal。真实 reqwest::Error 无法手工构造——用本机关闭端口制造
    #[tokio::test]
    async fn reqwest_connect_error_maps_to_stream_interrupted() {
        // 先 bind 再 drop 取得一个此刻未监听的端口
        let port = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let e = reqwest::Client::new()
            .get(format!("http://127.0.0.1:{port}/"))
            .send().await.expect_err("连接应被拒绝");
        let mapped = LlmError::from(e);
        assert!(matches!(mapped, LlmError::StreamInterrupted(_)), "got {mapped:?}");
        assert!(mapped.retryable());
        assert_eq!(mapped.code(), -32085);
    }

    // 响应体中途断连（content-length 未满即关连接——网关/代理 reset 的典型形态）：
    // 此前 reqwest body 错误落 Internal（-32088，不可重试），整轮因此一击必杀；
    // 现在 → StreamInterrupted（retryable）
    #[tokio::test]
    async fn reqwest_mid_body_error_maps_to_stream_interrupted() {
        use futures::StreamExt;
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            if let Ok((mut s, _)) = listener.accept() {
                let mut buf = vec![0u8; 4096];
                let _ = s.read(&mut buf);
                // 声明 1000 字节只发 5 字节后关连接
                let _ = s.write_all(b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: 1000\r\n\r\nhello");
                let _ = s.flush();
                drop(s);
            }
        });
        let resp = reqwest::Client::new().get(format!("http://{addr}/")).send().await.unwrap();
        let mut stream = resp.bytes_stream();
        let mut body_err = None;
        while let Some(item) = stream.next().await {
            if let Err(e) = item { body_err = Some(e); break; }
        }
        let e = body_err.expect("提前关连接应产生 body 错误");
        let mapped = LlmError::from(e);
        assert!(matches!(mapped, LlmError::StreamInterrupted(_)), "got {mapped:?}");
        assert!(mapped.retryable());
    }
}
