// ── #water-session 应用层协议类型（零 IO 纯数据；camelCase）──
// 迁自 water-agent protocol.rs 的会话域子集；SessionMeta 增拆分期字段
// （agentTarget/approvalMode/capabilityPin，serde default 兼容存量 sessions.json）。

use serde::{Deserialize, Serialize};
use serde_json::Value;

// ── 引用式图片表示（usecomputer 未公开的设计文档 §2.1：全链路统一，跨 crate 逐字一致契约）──
// 引用而非内联 base64：多轮截图不撑爆账本 jsonl；wire 序列化时才由 water-llm
// 读盘转 base64，本层零文件 IO。mediaType 白名单 "image/png" | "image/jpeg"。

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageRef {
    pub path: String,
    pub media_type: String,
    pub width: u32,
    pub height: u32,
}

// ── 块式内容（与 water-agent/llm wire 兼容，账本 assistant 行载荷）──

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum ContentBlock {
    Text { text: String },
    Thinking { thinking: String },
    ToolUse { id: String, name: String, input: serde_json::Value },
    ToolResult {
        tool_use_id: String,
        content: String,
        /// 工具结果附图（截图类工具产出）；serde default 保证旧账本行回放兼容
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<ImageRef>,
        #[serde(default)]
        is_error: bool,
        /// 工具执行结果语义（success/failure/outcomeUnknown）；缺省为旧协议行为。
        #[serde(default, skip_serializing_if = "Option::is_none")]
        outcome: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error_class: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_policy: Option<Value>,
        /// readOnly/mutating；unknown + mutating 是 context 安全段的事实源。
        #[serde(default, skip_serializing_if = "Option::is_none")]
        effect: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reconcile_required: Option<bool>,
    },
    /// user 角色附图（视觉管线；wire `type:"image"`）
    Image { image: ImageRef },
}

// ── 姿态（与 water-guard wire 兼容）──

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Posture { Ask, Agent, EditAll, FullAccess }

// ── 消息轨行（sessions/<encoded-root>/<sid>.jsonl 每行一条；格式与存量兼容）──

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum MessageLine {
    User { ts: i64, text: String, #[serde(default, skip_serializing_if = "Option::is_none")] turn_id: Option<String> },
    Assistant { ts: i64, turn_id: String, content: Vec<ContentBlock> },
    ToolResult {
        ts: i64,
        tool_use_id: String,
        content: String,
        /// 工具结果附图引用（usecomputer 未公开的设计文档 §2.6b：账本权威层往返不丢；
        /// serde default 兼容存量 jsonl，空时不出字段保持旧行形状）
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

impl MessageLine {
    /// 账本 kind（= JSONL type tag；mq appended 事件与 getEntries kinds 过滤共用）
    pub fn kind(&self) -> &'static str {
        match self {
            MessageLine::User { .. } => "user",
            MessageLine::Assistant { .. } => "assistant",
            MessageLine::ToolResult { .. } => "toolResult",
        }
    }
}

// ── 会话权威时间线（eventSeq + revision；前端历史与实时共用同一信封）──

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimelineEvent {
    pub session_id: String,
    pub event_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    pub kind: String,
    pub phase: TimelinePhase,
    pub revision: u64,
    pub payload: Value,
    pub ts: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TimelinePhase { Started, Delta, Completed, Snapshot }

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimelinePage {
    pub entries: Vec<TimelineEvent>,
    pub snapshot_seq: u64,
    pub has_more: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimelinePromptEntry {
    pub event_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    pub text: String,
    pub ts: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimelineSearchHit {
    pub event_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    pub kind: String,
    pub ts: i64,
    pub snippet: String,
    pub match_count: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimelineSearchResult {
    pub matches: Vec<TimelineSearchHit>,
    pub total_matches: usize,
}

// ── 会话 meta（索引文件 meta/sessions.json；新增字段全部带缺省，存量兼容读出）──

fn default_agent_target() -> String { "#water-agent".into() }

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionMeta {
    pub session_id: String,
    /// 会话主目录：空串 = 无目录会话（工作会话模式，对话型 agent；
    /// 相对路径基准/glob/grep 根/bash cwd 均以此为准，空则文件类工具不可用）
    pub root_path: String,
    /// 附加目录（主目录之外的访问范围说明；相对路径基准仍是 root_path，
    /// 附加目录仅以绝对路径访问）。空 = 单目录（项目模式现状）。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub additional_roots: Vec<String>,
    pub title: String,
    pub posture: Posture,
    pub model: String,
    /// 会话级可配后端 agent（决策 11：换 agent 如换模型）；旧会话缺省 #water-agent
    #[serde(default = "default_agent_target")]
    pub agent_target: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_mode: Option<String>,
    pub created_at: i64,
    pub last_active_at: i64,
    pub state: String, // active|suspended|archived|deleted
    #[serde(default)]
    pub is_subagent: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    /// 最近一次 turn 的能力三元组快照 hash（决策 13；SP3 context 拆分后由 agent 回写）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability_pin: Option<String>,
    /// 分叉切点（2026-11-30 会话按轮分叉）：本会话分叉自父会话（parent_id）的哪一轮之后——
    /// 该轮在父会话里的序号（第几轮，从 1 起）与轮次 id。只有 fork 建的会话有；空轨分叉两者皆无
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forked_from_turn_seq: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forked_from_turn_id: Option<String>,
}

// ── 错误（-32110..-32119 + M1a 订阅 -32120/-32121）──

#[derive(Debug)]
pub enum SessionError {
    SessionNotFound(String),   // -32110
    SessionBusy(String),       // -32111
    InvalidConfig(String),     // -32112
    AppendValidation(String),  // -32113
    InvalidBoundary(String),   // -32114
    NoWorkspace(String),       // -32115
    LedgerCorrupt(String),     // -32116
    AgentUnreachable(String),  // -32117
    /// 转发目标（agent/guard/tools）的原始错误透传（码保留调用方语义）
    AgentPassthrough { code: i64, message: String },
    Internal(String),          // -32119
    /// 订阅句柄已过期（未公开的设计文档 §5.1）：携带当前活跃 subscriptionId 供客户端
    /// `nextId=max(nextId, current+1)` 自愈；无槽时 current=0（重订即可）
    StaleSubscription(u64),    // -32120
    /// 同一 subscriptionId 携不同参数（计数器丢失后撞号）：current 内嵌，
    /// 仅最新意图可按更大 ID 重发
    SubscriptionIdConflict(u64), // -32121
}

impl SessionError {
    pub fn code(&self) -> i64 {
        match self {
            SessionError::SessionNotFound(_) => -32110,
            SessionError::SessionBusy(_) => -32111,
            SessionError::InvalidConfig(_) => -32112,
            SessionError::AppendValidation(_) => -32113,
            SessionError::InvalidBoundary(_) => -32114,
            SessionError::NoWorkspace(_) => -32115,
            SessionError::LedgerCorrupt(_) => -32116,
            SessionError::AgentUnreachable(_) => -32117,
            SessionError::AgentPassthrough { code, .. } => *code,
            SessionError::Internal(_) => -32119,
            SessionError::StaleSubscription(_) => -32120,
            SessionError::SubscriptionIdConflict(_) => -32121,
        }
    }
}

impl std::fmt::Display for SessionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SessionError::SessionNotFound(m) => write!(f, "session not found: {m}"),
            SessionError::SessionBusy(m) => write!(f, "session busy: {m}"),
            SessionError::InvalidConfig(m) => write!(f, "invalid config: {m}"),
            SessionError::AppendValidation(m) => write!(f, "append validation failed: {m}"),
            SessionError::InvalidBoundary(m) => write!(f, "invalid boundary: {m}"),
            SessionError::NoWorkspace(m) => write!(f, "no workspace: {m}"),
            SessionError::LedgerCorrupt(m) => write!(f, "ledger corrupt: {m}"),
            SessionError::AgentUnreachable(m) => write!(f, "agent unreachable: {m}"),
            SessionError::AgentPassthrough { message, .. } => write!(f, "{message}"),
            SessionError::Internal(m) => write!(f, "internal: {m}"),
            // current 数值内嵌 message（客户端自愈解析用，勿改格式）
            SessionError::StaleSubscription(current) =>
                write!(f, "stale subscription: current={current}"),
            SessionError::SubscriptionIdConflict(current) =>
                write!(f, "subscription id conflict: current={current}"),
        }
    }
}

impl std::error::Error for SessionError {}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn message_line_tagged() {
        let line = MessageLine::ToolResult { ts: 1, tool_use_id: "t1".into(), content: "ok".into(), images: Vec::new(), is_error: false, outcome: None, error_class: None, retry_policy: None, effect: None, reconcile_required: None };
        let v = serde_json::to_value(&line).unwrap();
        assert_eq!(v["type"], "toolResult");
        assert_eq!(v["toolUseId"], "t1");
        let back: MessageLine = serde_json::from_value(v).unwrap();
        assert!(matches!(back, MessageLine::ToolResult { .. }));
    }

    // usecomputer 未公开的设计文档 §2.6b：Image 变体与 ToolResult.images 的 wire 形状（跨 crate 契约）
    #[test]
    fn content_block_image_variant_wire() {
        let img = ImageRef {
            path: "C:\\x\\a.jpg".into(), media_type: "image/jpeg".into(), width: 1920, height: 1080,
        };
        let b = ContentBlock::Image { image: img.clone() };
        let v = serde_json::to_value(&b).unwrap();
        assert_eq!(v, json!({
            "type": "image",
            "image": { "path": "C:\\x\\a.jpg", "mediaType": "image/jpeg", "width": 1920, "height": 1080 }
        }));
        let back: ContentBlock = serde_json::from_value(v).unwrap();
        assert_eq!(back, ContentBlock::Image { image: img });
    }

    #[test]
    fn tool_result_images_roundtrip_and_legacy() {
        let img = ImageRef {
            path: "C:\\x\\a.jpg".into(), media_type: "image/jpeg".into(), width: 1920, height: 1080,
        };
        // 带图往返不丢
        let b = ContentBlock::ToolResult {
            tool_use_id: "t1".into(), content: "ok".into(), images: vec![img.clone()], is_error: false, outcome: None, error_class: None, retry_policy: None, effect: None, reconcile_required: None,
        };
        let v = serde_json::to_value(&b).unwrap();
        assert_eq!(v["images"][0]["mediaType"], json!("image/jpeg"));
        assert_eq!(v["images"][0]["width"], json!(1920));
        let back: ContentBlock = serde_json::from_value(v).unwrap();
        assert_eq!(back, b);
        // 旧格式（无 images 字段）→ 空 vec；空 vec 序列化不出字段（旧行形状不变）
        let legacy = json!({ "type": "toolResult", "toolUseId": "t1", "content": "ok", "isError": false });
        let b2: ContentBlock = serde_json::from_value(legacy).unwrap();
        assert!(matches!(&b2, ContentBlock::ToolResult { images, .. } if images.is_empty()));
        assert!(serde_json::to_value(&b2).unwrap().get("images").is_none());
        // MessageLine 同款兼容（存量 jsonl 行回放）
        let line_legacy = json!({ "type": "toolResult", "ts": 1, "toolUseId": "t1", "content": "ok", "isError": false });
        let l: MessageLine = serde_json::from_value(line_legacy).unwrap();
        assert!(matches!(&l, MessageLine::ToolResult { images, .. } if images.is_empty()));
    }

    #[test]
    fn tool_result_outcome_metadata_roundtrip_and_legacy_defaults() {
        let line: MessageLine = serde_json::from_value(json!({
            "type": "toolResult", "ts": 1, "toolUseId": "tu1", "content": "unknown",
            "isError": true, "outcome": "outcomeUnknown", "errorClass": "timeout",
            "retryPolicy": {
                "mode": "reconcileRequired", "reason": "先只读对账", "retryAfterMs": 500,
            },
            "effect": "mutating", "reconcileRequired": true,
        })).unwrap();
        assert!(matches!(&line, MessageLine::ToolResult {
            outcome: Some(outcome), error_class: Some(error_class),
            retry_policy: Some(retry_policy), effect: Some(effect),
            reconcile_required: Some(true), ..
        } if outcome == "outcomeUnknown" && error_class == "timeout"
            && retry_policy["mode"] == "reconcileRequired" && effect == "mutating"));
        let wire = serde_json::to_value(&line).unwrap();
        assert_eq!(wire["outcome"], "outcomeUnknown");
        assert_eq!(wire["errorClass"], "timeout");
        assert_eq!(wire["retryPolicy"]["mode"], "reconcileRequired");
        assert_eq!(wire["retryPolicy"]["reason"], "先只读对账");
        assert_eq!(wire["retryPolicy"]["retryAfterMs"], 500);
        assert_eq!(wire["effect"], "mutating");
        assert_eq!(wire["reconcileRequired"], true);

        // 旧生产端曾直接写字符串；Option<Value> 原样兼容并保持 wire 形状。
        let legacy_string: MessageLine = serde_json::from_value(json!({
            "type": "toolResult", "ts": 1, "toolUseId": "old-string", "content": "ok",
            "isError": false, "retryPolicy": "allowAfterFix",
        })).unwrap();
        assert!(matches!(&legacy_string, MessageLine::ToolResult {
            retry_policy: Some(Value::String(mode)), ..
        } if mode == "allowAfterFix"));
        assert_eq!(serde_json::to_value(legacy_string).unwrap()["retryPolicy"], "allowAfterFix");

        let legacy: MessageLine = serde_json::from_value(json!({
            "type": "toolResult", "ts": 1, "toolUseId": "old", "content": "ok", "isError": false,
        })).unwrap();
        assert!(matches!(&legacy, MessageLine::ToolResult {
            outcome: None, error_class: None, retry_policy: None, effect: None,
            reconcile_required: None, ..
        }));
        let legacy_wire = serde_json::to_value(legacy).unwrap();
        for key in ["outcome", "errorClass", "retryPolicy", "effect", "reconcileRequired"] {
            assert!(legacy_wire.get(key).is_none(), "旧 JSONL 重序列化不得新增 {key}=null");
        }
    }

    #[test]
    fn session_meta_legacy_json_loads_with_defaults() {
        // 存量 sessions.json 条目（无 agentTarget/approvalMode/capabilityPin）兼容读出
        let legacy = json!({
            "sessionId": "s1", "rootPath": "D:\\p", "title": "t",
            "posture": "agent", "model": "mock/m",
            "createdAt": 1, "lastActiveAt": 1, "state": "active",
            "isSubagent": false
        });
        let m: SessionMeta = serde_json::from_value(legacy).unwrap();
        assert_eq!(m.agent_target, "#water-agent");
        assert!(m.approval_mode.is_none());
        assert!(m.capability_pin.is_none());
        // 序列化不吐 None 字段（保持旧文件形状近似）
        let v = serde_json::to_value(&m).unwrap();
        assert!(v.get("approvalMode").is_none());
        assert_eq!(v["agentTarget"], "#water-agent");
    }

    #[test]
    fn error_codes() {
        assert_eq!(SessionError::SessionNotFound("x".into()).code(), -32110);
        assert_eq!(SessionError::SessionBusy("x".into()).code(), -32111);
        assert_eq!(SessionError::InvalidConfig("x".into()).code(), -32112);
        assert_eq!(SessionError::AppendValidation("x".into()).code(), -32113);
        assert_eq!(SessionError::InvalidBoundary("x".into()).code(), -32114);
        assert_eq!(SessionError::NoWorkspace("x".into()).code(), -32115);
        assert_eq!(SessionError::LedgerCorrupt("x".into()).code(), -32116);
        assert_eq!(SessionError::AgentUnreachable("x".into()).code(), -32117);
        assert_eq!(SessionError::Internal("x".into()).code(), -32119);
        // M1a 订阅错误（-32120/-32121）；Display 内嵌 current 数值（客户端自愈用）
        let stale = SessionError::StaleSubscription(42);
        assert_eq!(stale.code(), -32120);
        assert_eq!(stale.to_string(), "stale subscription: current=42");
        let conflict = SessionError::SubscriptionIdConflict(42);
        assert_eq!(conflict.code(), -32121);
        assert_eq!(conflict.to_string(), "subscription id conflict: current=42");
    }
}
