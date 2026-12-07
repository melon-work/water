// ── 应用层协议类型（零 IO 纯数据；camelCase；与 water-llm/guard wire 兼容）──

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

// ── 角色与块式内容（与 water-llm wire 兼容）──

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    User,
    Assistant,
}

/// 引用式图片表示（usecomputer 未公开的设计文档 §2.1：全链路统一，跨 crate 逐字一致契约）。
/// 引用而非内联 base64：wire 序列化时才由 water-llm 读盘转 base64，中间层零文件 IO。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageRef {
    pub path: String,
    /// "image/png" | "image/jpeg"（water-tools 装载校验白名单）
    pub media_type: String,
    pub width: u32,
    pub height: u32,
}

/// ToolResult 可选兼容元数据（批次3）。flatten 后 wire 字段直接位于 toolResult
/// 对象上；全部可缺省，旧账本/旧 session 形状不受影响。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RetryMode {
    Allow,
    #[serde(alias = "task")]
    AllowAfterFix,
    #[serde(alias = "reconcileFirst", alias = "timeout")]
    ReconcileRequired,
    Forbid,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RetryPolicy {
    pub mode: RetryMode,
    #[serde(default)]
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
}

impl RetryPolicy {
    pub fn task(reason: impl Into<String>) -> Self {
        Self {
            mode: RetryMode::AllowAfterFix,
            reason: reason.into(),
            retry_after_ms: None,
        }
    }

    pub fn reconcile(reason: impl Into<String>) -> Self {
        Self {
            mode: RetryMode::ReconcileRequired,
            reason: reason.into(),
            retry_after_ms: None,
        }
    }
}

/// 旧账本曾使用字符串 retryPolicy；读取兼容，写出始终统一为对象。
impl<'de> Deserialize<'de> for RetryPolicy {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Wire {
            Object {
                #[serde(default = "default_retry_mode")]
                mode: RetryMode,
                #[serde(default)]
                reason: String,
                #[serde(default)]
                retry_after_ms: Option<u64>,
            },
            Legacy(String),
        }
        fn default_retry_mode() -> RetryMode {
            RetryMode::AllowAfterFix
        }
        Ok(match Wire::deserialize(deserializer)? {
            Wire::Object {
                mode,
                reason,
                retry_after_ms,
            } => Self {
                mode,
                reason,
                retry_after_ms,
            },
            Wire::Legacy(mode) => match mode.as_str() {
                "reconcileFirst" | "reconcileRequired" => Self::reconcile("legacyReconcileFirst"),
                "allow" => Self {
                    mode: RetryMode::Allow,
                    reason: "legacyAllow".into(),
                    retry_after_ms: None,
                },
                "timeout" => Self::reconcile("legacyTimeout"),
                "allowAfterFix" | "task" => Self::task("legacyAllowAfterFix"),
                "forbid" | "never" => Self {
                    mode: RetryMode::Forbid,
                    reason: "legacyForbid".into(),
                    retry_after_ms: None,
                },
                other => Self::reconcile(format!("legacyUnknown:{other}")),
            },
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolResultMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_class: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_policy: Option<RetryPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effect: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconcile_required: Option<bool>,
}

impl ToolResultMetadata {
    pub fn from_output(output: &crate::tools::ToolOutput) -> Self {
        Self {
            outcome: Some(output.outcome.clone()),
            error_class: output.error_class.clone(),
            retry_policy: Some(output.retry_policy.clone()),
            effect: Some(output.effect.clone()),
            reconcile_required: Some(output.reconcile_required),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ContentBlock {
    Text {
        text: String,
    },
    Thinking {
        thinking: String,
    },
    ToolUse {
        id: String,
        name: String,
        input: Value,
    },
    ToolResult {
        tool_use_id: String,
        content: String,
        /// 工具结果附图引用（截图类工具产出）；serde default 保证旧账本回放兼容
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<ImageRef>,
        #[serde(default)]
        is_error: bool,
        #[serde(flatten)]
        metadata: ToolResultMetadata,
    },
    /// user 角色附图（视觉管线；wire `type:"image"`）
    Image {
        image: ImageRef,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Message {
    pub role: Role,
    pub content: Vec<ContentBlock>,
}

// ── llm/chat 请求类型（与 water-llm wire 兼容）──

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChatParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolDefinition {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChatRequest {
    pub stream_id: String,
    pub model: String,
    #[serde(default)]
    pub system: Option<String>,
    #[serde(default)]
    pub messages: Vec<Message>,
    #[serde(default)]
    pub tools: Vec<ToolDefinition>,
    #[serde(default)]
    pub params: ChatParams,
    #[serde(default)]
    pub caller: String,
    #[serde(default)]
    pub session_ref: Option<String>,
    #[serde(default = "default_kind")]
    pub kind: ChatKind,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

fn default_kind() -> ChatKind {
    ChatKind::Main
}

// ── 风险/姿态（与 water-guard wire 兼容）──

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Risk {
    #[serde(rename = "a")]
    A,
    #[serde(rename = "b")]
    B,
    #[serde(rename = "c")]
    C,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Posture {
    Ask,
    Agent,
    EditAll,
    FullAccess,
}

// ── 消息轨行（sessions/<root>/<sid>.jsonl 每行一条）──

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum MessageLine {
    User {
        ts: i64,
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turn_id: Option<String>,
    },
    Assistant {
        ts: i64,
        turn_id: String,
        content: Vec<ContentBlock>,
    },
    ToolResult {
        ts: i64,
        tool_use_id: String,
        content: String,
        /// 工具结果附图引用（usecomputer 未公开的设计文档 §2.3：emit_tool_result 落账本；
        /// serde default 兼容存量 jsonl，空时不出字段保持旧行形状）
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<ImageRef>,
        is_error: bool,
        #[serde(flatten)]
        metadata: ToolResultMetadata,
    },
}

// ── 会话 meta ──
//（B+ T2 起 Item 三段式退役：前端时间线统一 TimelineEvent（#water-session 侧），
//  agent 经 timeline_client 生产；此处不再保留 agent 侧 Item/itemId 形状）

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionMeta {
    pub session_id: String,
    /// 会话主目录：空串 = 无目录会话（工作会话模式，对话型 agent）
    pub root_path: String,
    /// 附加目录（相对路径基准仍是 root_path；identity 段以绝对路径列出）
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub additional_roots: Vec<String>,
    pub title: String,
    pub posture: Posture,
    pub model: String,
    pub created_at: i64,
    pub last_active_at: i64,
    pub state: String, // active|suspended|archived|deleted
    #[serde(default)]
    pub is_subagent: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    /// M1（未公开的设计文档 §5）：会话绑定的 agent 定义 id（"water:code" 缺省）
    #[serde(default)]
    pub agent_target: String,
}

// ── 错误（-32090..-32099 自有段；-32200..-32209 子代理协议段，见 未公开的设计文档 §9）──

#[derive(Debug)]
pub enum AgentError {
    SessionNotFound(String),    // -32090
    SessionBusy(String),        // -32091
    NoWorkspace(String),        // -32092
    CheckpointFailed(String),   // -32093
    CheckpointNotFound(String), // -32094
    ToolInternal(String),       // -32095
    LlmStream(String),          // -32096
    InvalidConfig(String),      // -32097
    InvalidBoundary(String),    // -32098
    Internal(String),           // -32099
    // 子代理协议错误段（-32200..-32209，#water-agent 子代理协议，内部计划 §4.8）。
    // Display 不加英文前缀、直接透出中文原文：调度层（task_exec）收到 RPC 错误字符串后
    // 剥「{code}: 」前缀即还原原文——task/task_resume 回流给模型的失败文案必须与进程内
    // 直调时代逐字节一致，任何前缀都会混进模型语料
    SubagentNotFound(String),     // -32200 子会话不存在或已删除
    SubagentAccessDenied(String), // -32201 非子会话 / 父会话不符 / 任务归属不符
    SubagentBusy(String),         // -32202 目标子会话正在执行（占用失败）
    SubagentNotResumable(String), // -32203 定义不在册 / 无派生记录 / kind:plugin 等不可续作
}

impl AgentError {
    pub fn code(&self) -> i64 {
        match self {
            AgentError::SessionNotFound(_) => -32090,
            AgentError::SessionBusy(_) => -32091,
            AgentError::NoWorkspace(_) => -32092,
            AgentError::CheckpointFailed(_) => -32093,
            AgentError::CheckpointNotFound(_) => -32094,
            AgentError::ToolInternal(_) => -32095,
            AgentError::LlmStream(_) => -32096,
            AgentError::InvalidConfig(_) => -32097,
            AgentError::InvalidBoundary(_) => -32098,
            AgentError::Internal(_) => -32099,
            AgentError::SubagentNotFound(_) => -32200,
            AgentError::SubagentAccessDenied(_) => -32201,
            AgentError::SubagentBusy(_) => -32202,
            AgentError::SubagentNotResumable(_) => -32203,
        }
    }
}

impl std::fmt::Display for AgentError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AgentError::SessionNotFound(m) => write!(f, "session not found: {m}"),
            AgentError::SessionBusy(m) => write!(f, "session busy: {m}"),
            AgentError::NoWorkspace(m) => write!(f, "no workspace: {m}"),
            AgentError::CheckpointFailed(m) => write!(f, "checkpoint failed: {m}"),
            AgentError::CheckpointNotFound(m) => write!(f, "checkpoint not found: {m}"),
            AgentError::ToolInternal(m) => write!(f, "tool internal: {m}"),
            AgentError::LlmStream(m) => write!(f, "llm stream: {m}"),
            AgentError::InvalidConfig(m) => write!(f, "invalid config: {m}"),
            AgentError::InvalidBoundary(m) => write!(f, "invalid boundary: {m}"),
            AgentError::Internal(m) => write!(f, "internal: {m}"),
            // 子代理协议段透出原文（见枚举处注释）：这些中文文案是模型可见的
            // 失败回流，调度层按码前缀还原时不容任何附加词
            AgentError::SubagentNotFound(m) => write!(f, "{m}"),
            AgentError::SubagentAccessDenied(m) => write!(f, "{m}"),
            AgentError::SubagentBusy(m) => write!(f, "{m}"),
            AgentError::SubagentNotResumable(m) => write!(f, "{m}"),
        }
    }
}

impl std::error::Error for AgentError {}

impl From<serde_json::Error> for AgentError {
    fn from(e: serde_json::Error) -> Self {
        AgentError::Internal(e.to_string())
    }
}

// ── 插件间 pending 事件（Task 1 已定义，保持不动）──

#[derive(Debug)]
pub enum LlmStreamEvent {
    Delta {
        seq: u64,
        event: Value,
    },
    Final {
        message: Value,
        usage: Value,
        stop_reason: String,
    },
    /// retryable：water-llm 瞬态分类（-32083 限流/-32084 超时/-32085 流中断）——
    /// loop 据此有界重试；retry_after_ms：429 服务端退避提示（退避下限）
    Error {
        code: i64,
        message: String,
        retryable: bool,
        retry_after_ms: Option<u64>,
    },
}

#[derive(Debug)]
pub enum TermEvent {
    Data(Vec<u8>),
    Exit(i32),
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn content_block_camel_case() {
        let b = ContentBlock::ToolUse {
            id: "t1".into(),
            name: "write".into(),
            input: json!({"path":"a.rs"}),
        };
        let v = serde_json::to_value(&b).unwrap();
        assert_eq!(
            v,
            json!({"type":"toolUse","id":"t1","name":"write","input":{"path":"a.rs"}})
        );
    }

    #[test]
    fn message_line_tagged() {
        let line = MessageLine::ToolResult {
            ts: 1,
            tool_use_id: "t1".into(),
            content: "ok".into(),
            images: Vec::new(),
            is_error: false,
            metadata: ToolResultMetadata::default(),
        };
        let v = serde_json::to_value(&line).unwrap();
        assert_eq!(v["type"], "toolResult");
        assert_eq!(v["toolUseId"], "t1");
        assert_eq!(v["isError"], false);
        // roundtrip
        let back: MessageLine = serde_json::from_value(v).unwrap();
        assert!(matches!(back, MessageLine::ToolResult { .. }));
    }

    // usecomputer 未公开的设计文档 §2.3：镜像协议 wire 契约（与 water-llm/session 逐字一致）
    #[test]
    fn content_block_image_variant_wire() {
        let img = ImageRef {
            path: "C:\\x\\a.jpg".into(),
            media_type: "image/jpeg".into(),
            width: 1920,
            height: 1080,
        };
        let b = ContentBlock::Image { image: img.clone() };
        let v = serde_json::to_value(&b).unwrap();
        assert_eq!(
            v,
            json!({
                "type": "image",
                "image": { "path": "C:\\x\\a.jpg", "mediaType": "image/jpeg", "width": 1920, "height": 1080 }
            })
        );
        let back: ContentBlock = serde_json::from_value(v).unwrap();
        assert_eq!(back, ContentBlock::Image { image: img });
    }

    // 账本行含 images 的 serde 往返 + 旧格式（无 images）兼容
    #[test]
    fn tool_result_images_roundtrip_and_legacy() {
        let img = ImageRef {
            path: "C:\\x\\a.jpg".into(),
            media_type: "image/jpeg".into(),
            width: 1920,
            height: 1080,
        };
        let line = MessageLine::ToolResult {
            ts: 1,
            tool_use_id: "t1".into(),
            content: "ok".into(),
            images: vec![img.clone()],
            is_error: false,
            metadata: ToolResultMetadata::default(),
        };
        let v = serde_json::to_value(&line).unwrap();
        assert_eq!(v["images"][0]["path"], json!("C:\\x\\a.jpg"));
        assert_eq!(v["images"][0]["mediaType"], json!("image/jpeg"));
        let back: MessageLine = serde_json::from_value(v).unwrap();
        assert_eq!(back, line);
        // 旧格式（无 images 字段）→ 空 vec；空 vec 序列化不出字段（旧行形状不变）
        let legacy = json!({ "type": "toolResult", "ts": 1, "toolUseId": "t1", "content": "ok", "isError": false });
        let l: MessageLine = serde_json::from_value(legacy).unwrap();
        assert!(matches!(&l, MessageLine::ToolResult { images, .. } if images.is_empty()));
        assert!(serde_json::to_value(&l).unwrap().get("images").is_none());
        // ContentBlock::ToolResult 同款兼容（llm 消息面）
        let cb: ContentBlock = serde_json::from_value(json!({
            "type": "toolResult", "toolUseId": "t1", "content": "ok", "isError": false
        }))
        .unwrap();
        assert!(matches!(&cb, ContentBlock::ToolResult { images, .. } if images.is_empty()));
    }

    #[test]
    fn legacy_forbid_retry_policy_never_becomes_allow_after_fix() {
        let forbid: RetryPolicy = serde_json::from_value(json!("forbid")).unwrap();
        assert_eq!(forbid.mode, RetryMode::Forbid);
        let unknown: RetryPolicy = serde_json::from_value(json!("unrecognized-old-mode")).unwrap();
        assert_eq!(unknown.mode, RetryMode::ReconcileRequired);
    }

    #[test]
    fn tool_result_optional_metadata_wire_and_legacy_default() {
        let line = MessageLine::ToolResult {
            ts: 1,
            tool_use_id: "w1".into(),
            content: "unknown".into(),
            images: vec![],
            is_error: true,
            metadata: ToolResultMetadata {
                outcome: Some("outcomeUnknown".into()),
                error_class: Some("unavailable".into()),
                retry_policy: Some(RetryPolicy::reconcile("mutatingOutcomeUnknown")),
                effect: Some("mutating".into()),
                reconcile_required: Some(true),
            },
        };
        let wire = serde_json::to_value(&line).unwrap();
        assert_eq!(wire["outcome"], "outcomeUnknown");
        assert_eq!(wire["errorClass"], "unavailable");
        assert_eq!(wire["retryPolicy"]["mode"], "reconcileRequired");
        assert_eq!(wire["retryPolicy"]["reason"], "mutatingOutcomeUnknown");
        assert_eq!(wire["effect"], "mutating");
        assert_eq!(wire["reconcileRequired"], true);
        assert!(
            wire.get("metadata").is_none(),
            "元数据须 flatten 在 ToolResult 上"
        );
        let back: MessageLine = serde_json::from_value(wire).unwrap();
        assert_eq!(back, line);

        let legacy: MessageLine = serde_json::from_value(json!({
            "type":"toolResult", "ts":1, "toolUseId":"old", "content":"ok", "isError":false
        }))
        .unwrap();
        assert!(
            matches!(legacy, MessageLine::ToolResult { ref metadata, .. } if *metadata == ToolResultMetadata::default())
        );

        let legacy_policy: RetryPolicy = serde_json::from_value(json!("reconcileFirst")).unwrap();
        assert_eq!(legacy_policy.mode, RetryMode::ReconcileRequired);
        assert_eq!(
            serde_json::to_value(legacy_policy).unwrap()["mode"],
            "reconcileRequired"
        );
    }

    #[test]
    fn chat_request_llm_wire_compatible() {
        // 与 water-llm 的 ChatRequest wire 兼容（camelCase + extra flatten）
        let req = ChatRequest {
            stream_id: "s1".into(),
            model: "mock/mock-model".into(),
            system: Some("sys".into()),
            messages: vec![Message {
                role: Role::User,
                content: vec![ContentBlock::Text { text: "hi".into() }],
            }],
            tools: vec![ToolDefinition {
                name: "read".into(),
                description: "r".into(),
                input_schema: json!({"type":"object"}),
            }],
            params: ChatParams::default(),
            caller: "#water-agent".into(),
            session_ref: Some("sess1".into()),
            kind: ChatKind::Main,
            extra: serde_json::Map::new(),
        };
        let v = serde_json::to_value(&req).unwrap();
        assert_eq!(v["streamId"], "s1");
        assert_eq!(v["caller"], "#water-agent");
        assert_eq!(v["kind"], "main");
        assert_eq!(v["messages"][0]["content"][0]["type"], "text");
    }

    #[test]
    fn risk_posture_wire() {
        assert_eq!(serde_json::to_value(Risk::C).unwrap(), json!("c"));
        assert_eq!(
            serde_json::to_value(Posture::EditAll).unwrap(),
            json!("editAll")
        );
        assert_eq!(
            serde_json::to_value(Posture::FullAccess).unwrap(),
            json!("fullAccess")
        );
        assert_eq!(
            serde_json::from_str::<Posture>("\"agent\"").unwrap(),
            Posture::Agent
        );
        assert_eq!(
            serde_json::from_str::<Posture>("\"fullAccess\"").unwrap(),
            Posture::FullAccess
        );
    }

    #[test]
    fn error_codes() {
        assert_eq!(AgentError::SessionNotFound("x".into()).code(), -32090);
        assert_eq!(AgentError::SessionBusy("x".into()).code(), -32091);
        assert_eq!(AgentError::NoWorkspace("x".into()).code(), -32092);
        assert_eq!(AgentError::CheckpointFailed("x".into()).code(), -32093);
        assert_eq!(AgentError::CheckpointNotFound("x".into()).code(), -32094);
        assert_eq!(AgentError::ToolInternal("x".into()).code(), -32095);
        assert_eq!(AgentError::LlmStream("x".into()).code(), -32096);
        assert_eq!(AgentError::InvalidConfig("x".into()).code(), -32097);
        assert_eq!(AgentError::InvalidBoundary("x".into()).code(), -32098);
        assert_eq!(AgentError::Internal("x".into()).code(), -32099);
        // 子代理协议段（-32200..-32209）：逐码锚点（内部计划 §4.8）
        assert_eq!(AgentError::SubagentNotFound("x".into()).code(), -32200);
        assert_eq!(AgentError::SubagentAccessDenied("x".into()).code(), -32201);
        assert_eq!(AgentError::SubagentBusy("x".into()).code(), -32202);
        assert_eq!(AgentError::SubagentNotResumable("x".into()).code(), -32203);
        // 调度层按「{code}: 」前缀还原原文 → Display 必须是消息原文（逐字节契约）
        assert_eq!(AgentError::SubagentNotFound("子会话不存在".into()).to_string(), "子会话不存在");
    }
}
