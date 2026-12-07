// ── #water-tools 应用层协议类型（零 IO 纯数据；camelCase）──
// Risk/Posture 与 water-guard wire 兼容；ToolDescriptor 对应 water-tools 未公开的设计文档 §2。

use serde::{Deserialize, Serialize};
use serde_json::Value;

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

// ── 工具描述符（tools/list 返回；决策 13 三元组之一的 registryVersion 载体）──

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RiskDecl {
    pub level: Risk,
    #[serde(default)]
    pub refineable: bool,
}

/// 自定义工具执行绑定（source=="custom" 必填）：rpc 平铺透传——工具 args 即 RPC
/// params（零映射），water-tools 以自身身份转发到 target 插件的 method
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CustomExecution {
    pub target: String,
    pub method: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Effect {
    ReadOnly,
    Mutating,
}

impl Default for Effect {
    fn default() -> Self {
        Self::Mutating
    }
}

/// 工具受众声明（内部计划 §5.2）：all（缺省，主/子代理皆可见）|
/// subagent（仅 spawned 子代理 schema）| session（仅会话级 agent schema）。
/// 声明式可见性——不在 loop 里按工具名特判；执行端仍须按 subagent 标志硬拒（纵深）
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Audience {
    All,
    Subagent,
    Session,
}

impl Default for Audience {
    fn default() -> Self {
        Self::All
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolDescriptor {
    pub name: String,
    pub description: String,
    pub parameters_schema: Value,
    pub risk: RiskDecl,
    /// 工具效果声明，与 risk 和 rootPath 调度写锁相互独立；旧条目缺省保守 mutating。
    #[serde(default)]
    pub effect: Effect,
    /// builtin | mcp:<serverId> | skill | memory | custom。
    /// 静态贡献目录条目不含此字段（归责=贡献者实体，contrib.rs 装载时补 builtin）
    #[serde(default)]
    pub source: String,
    #[serde(default)]
    pub version: String,
    /// 执行绑定（自定义工具通道，2026-10-13）。仅 source=="custom" 时有意义
    /// （register 侧校验必填）；旧条目（mcp/skill/memory/静态）无此字段——serde 兼容
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution: Option<CustomExecution>,
    /// 受众声明（all | subagent | session），缺省 all；wire 缺省不出字段（旧条目零漂移）
    #[serde(default, skip_serializing_if = "Audience::is_all")]
    pub audience: Audience,
}

impl Audience {
    fn is_all(&self) -> bool {
        matches!(self, Audience::All)
    }
}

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

// ── 工具输出（回喂语料 + Item 摘要；迁自 water-agent tools/mod.rs）──

/// 错误分类：环境/机制诊断之外，框架与任务错误也使用同一 errorClass 通道。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ErrorClass {
    Environment,
    Mechanism,
    Timeout,
    Unavailable,
    Protocol,
    InvalidInput,
    PermissionDenied,
    Cancelled,
    Task,
}

impl ErrorClass {
    pub fn as_str(self) -> &'static str {
        match self {
            ErrorClass::Environment => "environment",
            ErrorClass::Mechanism => "mechanism",
            ErrorClass::Timeout => "timeout",
            ErrorClass::Unavailable => "unavailable",
            ErrorClass::Protocol => "protocol",
            ErrorClass::InvalidInput => "invalidInput",
            ErrorClass::PermissionDenied => "permissionDenied",
            ErrorClass::Cancelled => "cancelled",
            ErrorClass::Task => "task",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ToolOutcome {
    Success,
    Failure,
    OutcomeUnknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RetryMode {
    /// 可按原参数重试。
    Allow,
    /// 修正输入、环境或任务错误后再重试。
    #[serde(alias = "task")]
    AllowAfterFix,
    /// 结果未确认，重试前必须对账。
    #[serde(alias = "reconcileFirst", alias = "timeout")]
    ReconcileRequired,
    /// 禁止重试（权限拒绝、取消、协议错误等）。
    Forbid,
}

impl Default for RetryMode {
    fn default() -> Self {
        Self::AllowAfterFix
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RetryPolicy {
    #[serde(default)]
    pub mode: RetryMode,
    #[serde(default)]
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
}

impl RetryPolicy {
    pub fn allow(reason: impl Into<String>) -> Self {
        Self {
            mode: RetryMode::Allow,
            reason: reason.into(),
            retry_after_ms: None,
        }
    }

    pub fn allow_after_fix(reason: impl Into<String>) -> Self {
        Self {
            mode: RetryMode::AllowAfterFix,
            reason: reason.into(),
            retry_after_ms: None,
        }
    }

    pub fn reconcile_required(reason: impl Into<String>) -> Self {
        Self {
            mode: RetryMode::ReconcileRequired,
            reason: reason.into(),
            retry_after_ms: None,
        }
    }

    pub fn forbid(reason: impl Into<String>) -> Self {
        Self {
            mode: RetryMode::Forbid,
            reason: reason.into(),
            retry_after_ms: None,
        }
    }
}

impl<'de> Deserialize<'de> for RetryPolicy {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Wire {
            Object {
                #[serde(default)]
                mode: RetryMode,
                #[serde(default)]
                reason: String,
                #[serde(default)]
                retry_after_ms: Option<u64>,
            },
            Legacy(String),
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
                "allow" => Self::allow("legacyAllow"),
                "allowAfterFix" | "task" => Self::allow_after_fix("legacyAllowAfterFix"),
                "reconcileFirst" | "reconcileRequired" | "timeout" => {
                    Self::reconcile_required(format!("legacy:{mode}"))
                }
                "forbid" | "never" => Self::forbid("legacyForbid"),
                other => Self::reconcile_required(format!("legacyUnknown:{other}")),
            },
        })
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolOutput {
    pub content: String,
    pub is_error: bool,
    pub summary: String,
    pub truncated: bool,
    pub error_class: Option<ErrorClass>,
    pub outcome: ToolOutcome,
    pub retry_policy: RetryPolicy,
    /// 工具产物图片（引用式，water-usecomputer 设计 §2.5）：
    /// 空 = 无图——wire 时空时省略不出字段（serde default 对称，旧消费方零感知）
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub images: Vec<ImageRef>,
    /// 结构化元数据（展示通道，不进模型语料）：provider 回调响应里的可选 `meta` 对象
    /// 原样透传到 onToolCompleted 的 result.meta（如子代理派发结果的
    /// meta.subagent）。None 时 wire 不出字段；非对象值在入口丢弃
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<Value>,
    /// 让渡信号（内部计划 §5.2）：工具结果要求调用方 loop 在本结果入轨后
    /// 停止后续 sampling（当前仅 needsInput——子代理向主代理请求人工确认）。
    /// 仅 provider 回调可携带；wire 上是 result.yield 对象（缺省不出字段）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub yld: Option<Value>,
}

/// 旧 ToolOutput wire 没有 outcome/retryPolicy：按 isError 推导，避免把旧成功
/// 误读成 unknown，也避免把旧失败误读成成功。
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ToolOutputWire {
    content: String,
    is_error: bool,
    summary: String,
    truncated: bool,
    #[serde(default)]
    error_class: Option<ErrorClass>,
    #[serde(default)]
    outcome: Option<ToolOutcome>,
    #[serde(default)]
    retry_policy: Option<RetryPolicy>,
    #[serde(default)]
    images: Vec<ImageRef>,
    #[serde(default)]
    meta: Option<Value>,
    #[serde(default)]
    yld: Option<Value>,
}

impl<'de> Deserialize<'de> for ToolOutput {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let wire = ToolOutputWire::deserialize(deserializer)?;
        let outcome = wire.outcome.unwrap_or(if wire.is_error {
            ToolOutcome::Failure
        } else {
            ToolOutcome::Success
        });
        let retry_policy = wire.retry_policy.unwrap_or_else(|| {
            if outcome == ToolOutcome::OutcomeUnknown {
                RetryPolicy::reconcile_required("outcomeUnknown")
            } else {
                RetryPolicy::allow_after_fix("legacyIsError")
            }
        });
        let error_class = wire.error_class.or(match outcome {
            ToolOutcome::Success => None,
            ToolOutcome::Failure => Some(ErrorClass::Task),
            ToolOutcome::OutcomeUnknown => Some(ErrorClass::Unavailable),
        });
        Ok(Self {
            content: wire.content,
            is_error: outcome != ToolOutcome::Success,
            summary: wire.summary,
            truncated: wire.truncated,
            error_class,
            outcome,
            retry_policy,
            images: wire.images,
            meta: wire.meta.filter(Value::is_object),
            yld: wire.yld.filter(Value::is_object),
        })
    }
}

impl ToolOutput {
    pub fn ok(content: impl Into<String>, summary: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            is_error: false,
            summary: summary.into(),
            truncated: false,
            error_class: None,
            outcome: ToolOutcome::Success,
            retry_policy: RetryPolicy::allow_after_fix("success"),
            images: Vec::new(),
            meta: None,
            yld: None,
        }
    }
    pub fn err(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            is_error: true,
            summary: "error".into(),
            truncated: false,
            error_class: Some(ErrorClass::Task),
            outcome: ToolOutcome::Failure,
            retry_policy: RetryPolicy::allow_after_fix("toolFailure"),
            images: Vec::new(),
            meta: None,
            yld: None,
        }
    }
    /// 环境级失败（依赖缺失/不可执行等）：触发 diagnose 诊断
    pub fn err_env(content: impl Into<String>) -> Self {
        Self {
            error_class: Some(ErrorClass::Environment),
            summary: "error(env)".into(),
            ..Self::err(content)
        }
    }
    /// 机制级失败（快照/审批等前置机制异常）：走降级审批保底
    pub fn err_mech(content: impl Into<String>) -> Self {
        Self {
            error_class: Some(ErrorClass::Mechanism),
            summary: "error(mech)".into(),
            ..Self::err(content)
        }
    }
    pub fn err_invalid_input(content: impl Into<String>) -> Self {
        Self {
            error_class: Some(ErrorClass::InvalidInput),
            ..Self::err(content)
        }
    }
    pub fn err_protocol(content: impl Into<String>) -> Self {
        Self {
            error_class: Some(ErrorClass::Protocol),
            retry_policy: RetryPolicy::forbid("protocol"),
            ..Self::err(content)
        }
    }
    pub fn err_permission(content: impl Into<String>) -> Self {
        Self {
            error_class: Some(ErrorClass::PermissionDenied),
            retry_policy: RetryPolicy::forbid("permissionDenied"),
            ..Self::err(content)
        }
    }
    pub fn err_cancelled(content: impl Into<String>) -> Self {
        Self {
            error_class: Some(ErrorClass::Cancelled),
            retry_policy: RetryPolicy::forbid("cancelled"),
            ..Self::err(content)
        }
    }
    pub fn err_timeout(content: impl Into<String>) -> Self {
        Self {
            error_class: Some(ErrorClass::Timeout),
            ..Self::err(content)
        }
    }
    /// 执行前已确认依赖不可用，可按原参数重试；执行结果未确认走 unknown。
    pub fn err_unavailable(content: impl Into<String>) -> Self {
        Self {
            error_class: Some(ErrorClass::Unavailable),
            retry_policy: RetryPolicy::allow("unavailable"),
            ..Self::err(content)
        }
    }

    pub fn unknown(content: impl Into<String>, retry_policy: RetryPolicy) -> Self {
        Self {
            content: content.into(),
            is_error: true,
            summary: "outcome unknown".into(),
            truncated: false,
            error_class: Some(ErrorClass::Unavailable),
            outcome: ToolOutcome::OutcomeUnknown,
            retry_policy,
            images: Vec::new(),
            meta: None,
            yld: None,
        }
    }

    /// 只有收到明确 JSON-RPC error 才能判定 failure。timeout/channel closed/send
    /// 失败都只是本地等待结束，对端可能已执行；unknown 一律 reconcileRequired。
    pub fn from_rpc_error(content: impl Into<String>, error: &str) -> Self {
        let content = content.into();
        if let Some(code) = json_rpc_code(error) {
            let (class, retry_policy) = match code {
                -32003 => (
                    ErrorClass::PermissionDenied,
                    RetryPolicy::forbid("permissionDenied"),
                ),
                -32602 => (
                    ErrorClass::InvalidInput,
                    RetryPolicy::allow_after_fix("invalidInput"),
                ),
                -32700 | -32600 | -32601 => (ErrorClass::Protocol, RetryPolicy::forbid("protocol")),
                -32084 => (ErrorClass::Timeout, RetryPolicy::allow_after_fix("timeout")),
                _ => (
                    ErrorClass::Task,
                    RetryPolicy::allow_after_fix("jsonRpcError"),
                ),
            };
            return Self {
                error_class: Some(class),
                retry_policy,
                ..Self::err(content)
            };
        }
        let (class, reason) = if error == "call timeout" {
            (ErrorClass::Timeout, "timeout".to_string())
        } else if error == "call channel closed" {
            (ErrorClass::Unavailable, "channelClosed".to_string())
        } else {
            (
                ErrorClass::Unavailable,
                format!("transportUnconfirmed: {error}"),
            )
        };
        Self {
            error_class: Some(class),
            ..Self::unknown(content, RetryPolicy::reconcile_required(reason))
        }
    }
}

/// main.rs 将远端 JSON-RPC error 编码为 "<code>: <message>"；本地错误没有该前缀。
pub fn json_rpc_code(error: &str) -> Option<i64> {
    error
        .split_once(':')
        .and_then(|(code, _)| code.trim().parse::<i64>().ok())
}

pub fn is_json_rpc_rejection(error: &str) -> bool {
    json_rpc_code(error).is_some()
}

// ── 错误（-32120..-32129）──

#[derive(Debug)]
pub enum ToolsError {
    UnknownTool(String),      // -32120
    SchemaInvalid(String),    // -32121
    CallNotFound(String),     // -32122
    WriteLockTimeout(String), // -32123
    CheckpointFailed(String), // -32124（2026-11-05 重构后仅 git/init baseline 落点在用；checkpoint 面错误码已迁 #water-agent）
    GuardUnavailable(String), // -32125
    RegisterInvalid(String),  // -32126
    CancelFailed(String),     // -32127
    PtyBridge(String),        // -32128
    Internal(String),         // -32129
}

impl ToolsError {
    pub fn code(&self) -> i64 {
        match self {
            ToolsError::UnknownTool(_) => -32120,
            ToolsError::SchemaInvalid(_) => -32121,
            ToolsError::CallNotFound(_) => -32122,
            ToolsError::WriteLockTimeout(_) => -32123,
            ToolsError::CheckpointFailed(_) => -32124,
            ToolsError::GuardUnavailable(_) => -32125,
            ToolsError::RegisterInvalid(_) => -32126,
            ToolsError::CancelFailed(_) => -32127,
            ToolsError::PtyBridge(_) => -32128,
            ToolsError::Internal(_) => -32129,
        }
    }
}

impl std::fmt::Display for ToolsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ToolsError::UnknownTool(m) => write!(f, "unknown tool: {m}"),
            ToolsError::SchemaInvalid(m) => write!(f, "schema invalid: {m}"),
            ToolsError::CallNotFound(m) => write!(f, "call not found: {m}"),
            ToolsError::WriteLockTimeout(m) => write!(f, "write lock timeout: {m}"),
            ToolsError::CheckpointFailed(m) => write!(f, "checkpoint failed: {m}"),
            ToolsError::GuardUnavailable(m) => write!(f, "guard unavailable: {m}"),
            ToolsError::RegisterInvalid(m) => write!(f, "register invalid: {m}"),
            ToolsError::CancelFailed(m) => write!(f, "cancel failed: {m}"),
            ToolsError::PtyBridge(m) => write!(f, "pty bridge: {m}"),
            ToolsError::Internal(m) => write!(f, "internal: {m}"),
        }
    }
}

impl std::error::Error for ToolsError {}

// ── PTY 事件（terminal/onData|onExit → mpsc）──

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
    fn risk_posture_wire() {
        assert_eq!(serde_json::to_value(Risk::C).unwrap(), json!("c"));
        assert_eq!(
            serde_json::from_str::<Posture>("\"editAll\"").unwrap(),
            Posture::EditAll
        );
    }

    /// ImageRef wire 契约（跨 crate 统一）：camelCase 四字段，与设计 §2.1 金样本一致
    #[test]
    fn image_ref_wire_contract() {
        let r = ImageRef {
            path: "C:\\x\\a.jpg".into(),
            media_type: "image/jpeg".into(),
            width: 1920,
            height: 1080,
        };
        let v = serde_json::to_value(&r).unwrap();
        assert_eq!(
            v,
            json!({
                "path": "C:\\x\\a.jpg", "mediaType": "image/jpeg",
                "width": 1920, "height": 1080,
            })
        );
        // 往返
        let back: ImageRef = serde_json::from_value(v).unwrap();
        assert_eq!(back, r);
    }

    #[test]
    fn legacy_forbid_retry_policy_never_becomes_allow_after_fix() {
        let forbid: RetryPolicy = serde_json::from_value(json!("forbid")).unwrap();
        assert_eq!(forbid.mode, RetryMode::Forbid);
        let unknown: RetryPolicy = serde_json::from_value(json!("unrecognized-old-mode")).unwrap();
        assert_eq!(unknown.mode, RetryMode::ReconcileRequired);
    }

    /// ToolOutput.images：空时序列化不出字段（serde default 对称——旧 wire 零漂移）
    #[test]
    fn tool_output_images_omitted_when_empty() {
        let o = ToolOutput::ok("ok", "s");
        let v = serde_json::to_value(&o).unwrap();
        assert!(v.get("images").is_none(), "空 images 不得出字段");
        // 带图时出 camelCase 数组
        let o = ToolOutput {
            images: vec![ImageRef {
                path: "p".into(),
                media_type: "image/png".into(),
                width: 1,
                height: 2,
            }],
            ..o
        };
        let v = serde_json::to_value(&o).unwrap();
        assert_eq!(v["images"][0]["mediaType"], "image/png");
        // 旧 wire（无 images 字段）反序列化兼容
        let old: ToolOutput = serde_json::from_value(json!({
            "content": "c", "isError": false, "summary": "s", "truncated": false,
        }))
        .unwrap();
        assert!(old.images.is_empty());
        assert_eq!(old.outcome, ToolOutcome::Success);
        assert_eq!(old.retry_policy.mode, RetryMode::AllowAfterFix);

        let old_failure: ToolOutput = serde_json::from_value(json!({
            "content": "bad", "isError": true, "summary": "error", "truncated": false,
        }))
        .unwrap();
        assert_eq!(old_failure.outcome, ToolOutcome::Failure);
        assert_eq!(old_failure.retry_policy.mode, RetryMode::AllowAfterFix);
    }

    /// ToolOutput.meta：None 时序列化不出字段（旧 wire 零漂移）；对象原样往返；
    /// 非对象值反序列化即丢弃（展示通道只认对象——不给坏形状留展示分支）
    #[test]
    fn tool_output_meta_object_roundtrip_and_non_object_dropped() {
        let o = ToolOutput::ok("ok", "s");
        assert!(serde_json::to_value(&o).unwrap().get("meta").is_none(), "无 meta 不出字段");
        let with_meta: ToolOutput = serde_json::from_value(json!({
            "content": "c", "isError": false, "summary": "s", "truncated": false,
            "meta": {"subagent": {"subSessionId": "sub-1"}},
        }))
        .unwrap();
        assert_eq!(with_meta.meta, Some(json!({"subagent": {"subSessionId": "sub-1"}})));
        assert_eq!(serde_json::to_value(&with_meta).unwrap()["meta"]["subagent"]["subSessionId"], "sub-1");
        for bad in [json!("x"), json!(3), json!(["a"]), json!(null)] {
            let o: ToolOutput = serde_json::from_value(json!({
                "content": "c", "isError": false, "summary": "s", "truncated": false, "meta": bad,
            }))
            .unwrap();
            assert!(o.meta.is_none(), "非对象 meta 须丢弃：{bad}");
        }
    }

    #[test]
    fn descriptor_shape() {
        let d = ToolDescriptor {
            name: "read".into(),
            description: "r".into(),
            parameters_schema: json!({"type":"object"}),
            risk: RiskDecl {
                level: Risk::A,
                refineable: true,
            },
            effect: Effect::Mutating,
            source: "builtin".into(),
            version: "".into(),
            execution: None,
            audience: Audience::All,
        };
        let v = serde_json::to_value(&d).unwrap();
        assert!(v.get("audience").is_none(), "all 缺省不出 audience 字段");
        assert_eq!(v["parametersSchema"]["type"], "object");
        assert_eq!(v["risk"]["level"], "a");
        assert_eq!(v["source"], "builtin");
        assert_eq!(v["effect"], "mutating");
        assert!(v.get("execution").is_none(), "无绑定时不出 execution 字段");
    }

    /// 受众声明（内部计划 §5.2）：all | subagent | session；缺省 all 且 wire 不出
    /// 字段（旧条目零漂移）；非 all 透出；非法值拒绝（贡献条目解析失败跳过）
    #[test]
    fn descriptor_audience_wire() {
        let base = json!({
            "name": "x", "description": "d", "parametersSchema": {"type": "object"},
            "risk": {"level": "a"},
        });
        let all: ToolDescriptor = serde_json::from_value(base.clone()).unwrap();
        assert_eq!(all.audience, Audience::All);
        assert!(serde_json::to_value(&all).unwrap().get("audience").is_none(), "all 不出字段");
        for w in ["subagent", "session"] {
            let mut v = base.clone();
            v["audience"] = json!(w);
            let d: ToolDescriptor = serde_json::from_value(v).unwrap();
            assert_eq!(serde_json::to_value(&d).unwrap()["audience"], w);
        }
        let mut bad = base.clone();
        bad["audience"] = json!("everyone");
        assert!(serde_json::from_value::<ToolDescriptor>(bad).is_err(), "非法受众拒绝");
    }

    /// 旧条目（无 execution 字段）反序列化兼容——自定义通道加字段不动既有 wire 形状
    #[test]
    fn descriptor_backcompat_without_execution() {
        let old = json!({
            "name": "mcp_srv_echo", "description": "d",
            "parametersSchema": {"type":"object"},
            "risk": {"level": "b", "refineable": false},
            "source": "mcp:srv", "version": ""
        });
        let d: ToolDescriptor = serde_json::from_value(old).unwrap();
        assert_eq!(d.name, "mcp_srv_echo");
        assert_eq!(d.effect, Effect::Mutating, "旧描述符缺省必须保守 mutating");
        assert!(d.execution.is_none());
        // custom 条目 wire：execution 平铺 camelCase
        let c = json!({
            "name": "custom_x", "description": "d",
            "parametersSchema": {"type":"object"},
            "risk": {"level": "a"},
            "source": "custom",
            "execution": {"target": "#water-memory", "method": "memory/executeTool"}
        });
        let d: ToolDescriptor = serde_json::from_value(c).unwrap();
        assert_eq!(
            d.execution,
            Some(CustomExecution {
                target: "#water-memory".into(),
                method: "memory/executeTool".into(),
            })
        );
    }

    #[test]
    fn error_codes() {
        assert_eq!(ToolsError::UnknownTool("x".into()).code(), -32120);
        assert_eq!(ToolsError::SchemaInvalid("x".into()).code(), -32121);
        assert_eq!(ToolsError::CallNotFound("x".into()).code(), -32122);
        assert_eq!(ToolsError::WriteLockTimeout("x".into()).code(), -32123);
        assert_eq!(ToolsError::CheckpointFailed("x".into()).code(), -32124);
        assert_eq!(ToolsError::GuardUnavailable("x".into()).code(), -32125);
        assert_eq!(ToolsError::RegisterInvalid("x".into()).code(), -32126);
        assert_eq!(ToolsError::CancelFailed("x".into()).code(), -32127);
        assert_eq!(ToolsError::PtyBridge("x".into()).code(), -32128);
        assert_eq!(ToolsError::Internal("x".into()).code(), -32129);
    }
}
