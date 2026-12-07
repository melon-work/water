// ── 协议数据模型（协议面 camelCase；rename_all_fields 勘误已应用）──

use serde::{Deserialize, Serialize};
use serde_json::Value;

// ── 风险分级 ──

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Risk {
    #[serde(rename = "a")] A,
    #[serde(rename = "b")] B,
    #[serde(rename = "c")] C,
}

pub fn max_risk(a: Risk, b: Risk) -> Risk { if a >= b { a } else { b } }

// ── 姿态 ──

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Posture {
    Ask,
    Agent,
    EditAll,
    /// 完全访问：跳过一切确认（Prompt 全放行）；显式 Deny 硬规则仍生效
    FullAccess,
}

// ── 三值决策 ──

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Decision {
    Allow,
    Prompt,
    Deny,
}

// ── 审批决议（客户端四级 + cancelled 收敛）──

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ResolveDecision {
    Allow,
    AllowForSession,
    Always,
    Deny,
    Cancelled,
}

impl ResolveDecision {
    pub fn is_allow_family(&self) -> bool {
        matches!(self, ResolveDecision::Allow | ResolveDecision::AllowForSession | ResolveDecision::Always)
    }
}

// ── evaluate 请求/响应 ──

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EvaluateRequest {
    pub tool: String,
    #[serde(default)]
    pub args: Value,
    pub risk: Risk,
    pub posture: Posture,
    pub root_path: String,
    /// 无会话裸调用（flow 直调等）允许缺省/null/空（拆分共识 D.3——审计记 caller 维度；
    /// serde default 只管字段缺失，显式 null 需 null→"" 容忍）
    #[serde(default, deserialize_with = "de_str_null_empty")]
    pub session_id: String,
    #[serde(default, deserialize_with = "de_str_null_empty")]
    pub tool_call_id: String,
}

fn de_str_null_empty<'de, D>(d: D) -> Result<String, D::Error>
where D: serde::Deserializer<'de> {
    let v: Option<String> = Option::deserialize(d)?;
    Ok(v.unwrap_or_default())
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EvaluateResponse {
    pub decision: Decision,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approval_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

// ── 规则 ──

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RuleDecision {
    Allow,   // 最松
    Prompt,
    Deny,    // 最严
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Rule {
    pub tool: String,
    pub pattern: String,
    pub decision: RuleDecision,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub justification: Option<String>,
}

/// 项目规则文件（<root>/.water/rules.toml）形状
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ProjectRulesFile {
    #[serde(default)]
    pub egress: EgressSection,
    #[serde(default)]
    pub rule: Vec<Rule>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct EgressSection {
    #[serde(default)]
    pub allow: Vec<String>,
}

/// 规则来源层（审计/list 标注）
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum RuleLayer {
    Project,
    User,
    Session,
}

// ── 审批 pending ──

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum PendingState {
    Waiting,
    Resolved { decision: ResolveDecision, by: String },
    Expired,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalPending {
    pub approval_id: String,
    pub session_id: String,
    pub tool_call_id: String,
    pub root_path: String,
    pub tool: String,
    pub args_summary: Value,
    /// 审批即授权 pattern（evaluate 创建期从原始 args 推导；空=工具级放行——
    /// 仅命中无 command/path 的工具）。旧 pending.jsonl 行缺省空（serde default）
    #[serde(default)]
    pub rule_pattern: String,
    pub risk: Risk,
    pub posture: Posture,
    pub justification: String,
    pub created_at: i64,
    pub expires_at: i64,
    pub state: PendingState,
    /// 审批等待方（guard/evaluate 调用方插件 id）——决议通知按此定向回投；
    /// 旧 pending.jsonl 行缺省回 #water-agent（拆分前唯一等待方）
    #[serde(default = "default_requester")]
    pub requester: String,
}

fn default_requester() -> String { "#water-agent".into() }

/// pending.jsonl 落盘行
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub enum PendingLogLine {
    Created { pending: ApprovalPending },
    Resolved { approval_id: String, decision: ResolveDecision, by: String, ts: i64 },
}

// ── 决议终态记录（未公开的设计文档 §7.1：guard 保留可查询的最终决议）──

/// approvalId 的权威终态：guard/getResolution 与 AlreadyResolved 附带数据的
/// 唯一数据源。内存即可不持久化——重启后 found:false 可接受（跨重启的
/// "已决议过"仍由 pending.jsonl 落盘历史区分，但不携带详情）。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolutionRecord {
    pub decision: ResolveDecision,
    pub by: String,
    /// 终态路径："resolved"（用户决议）/ "timeout"（超时扫描）/
    /// "sessionEnded"（会话结束收敛）/ "orphan"（停机期过期孤儿）
    pub reason: String,
    pub ts: i64,
    /// 单调插入序号——容量防护驱逐最旧用，不上 wire
    #[serde(skip)]
    pub seq: u64,
}

// ── 审计条目 ──

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AuditEntry {
    pub ts: i64,
    pub session_id: String,
    pub root_path: String,
    pub tool: String,
    pub args_digest: String,
    pub risk: Risk,
    pub posture: Posture,
    pub decision: Decision,
    pub matched_rules: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub approval_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
    pub duration_ms: u64,
}

// ── 错误（-32100..-32109）──

#[derive(Debug)]
pub enum GuardError {
    RulesParse(String),       // -32100
    ApprovalNotFound(String), // -32101
    /// -32102。resolution = 胜者登记的真实终态 {decision,by,reason,ts}：
    /// 进程内并发/重复决议必携带（未公开的设计文档 §7.1——败者是幂等事实响应，不是系统错误）；
    /// 跨重启的历史决议无内存记录时为 None（仅能区分"已决议过"）。
    AlreadyResolved { approval_id: String, resolution: Option<ResolutionRecord> },
    InvalidDecision(String),  // -32103
    InvalidPosture(String),   // -32104
    RuleValidation(String),   // -32105
    Internal(String),         // -32106
}

impl GuardError {
    pub fn code(&self) -> i64 {
        match self {
            GuardError::RulesParse(_) => -32100,
            GuardError::ApprovalNotFound(_) => -32101,
            GuardError::AlreadyResolved { .. } => -32102,
            GuardError::InvalidDecision(_) => -32103,
            GuardError::InvalidPosture(_) => -32104,
            GuardError::RuleValidation(_) => -32105,
            GuardError::Internal(_) => -32106,
        }
    }

    /// JSON-RPC error.data：仅 AlreadyResolved 且内存终态记录存在时携带
    /// {decision,by,reason,ts}（§6.5 前端据此移除旧卡并非阻断提示真实结果）
    pub fn data(&self) -> Option<Value> {
        match self {
            GuardError::AlreadyResolved { resolution: Some(r), .. } => {
                serde_json::to_value(r).ok()
            }
            _ => None,
        }
    }
}

impl std::fmt::Display for GuardError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            GuardError::RulesParse(m) => write!(f, "rules parse error: {m}"),
            GuardError::ApprovalNotFound(m) => write!(f, "approval not found: {m}"),
            GuardError::AlreadyResolved { approval_id, .. } => {
                write!(f, "approval already resolved: {approval_id}")
            }
            GuardError::InvalidDecision(m) => write!(f, "invalid decision: {m}"),
            GuardError::InvalidPosture(m) => write!(f, "invalid posture: {m}"),
            GuardError::RuleValidation(m) => write!(f, "rule validation failed: {m}"),
            GuardError::Internal(m) => write!(f, "internal: {m}"),
        }
    }
}

impl std::error::Error for GuardError {}

impl From<serde_json::Error> for GuardError {
    fn from(e: serde_json::Error) -> Self { GuardError::Internal(e.to_string()) }
}


#[cfg(test)]
mod sp5_null_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn null_session_id_tolerated() {
        let v = json!({
            "tool": "mcp_mock_echo", "args": {"text": "x"}, "risk": "a",
            "posture": "fullAccess", "rootPath": "C:/tmp",
            "sessionId": serde_json::Value::Null, "toolCallId": serde_json::Value::Null,
        });
        let r: EvaluateRequest = serde_json::from_value(v).unwrap();
        assert_eq!(r.session_id, "");
        assert_eq!(r.tool_call_id, "");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn risk_posture_decision_serde() {
        assert_eq!(serde_json::to_value(Risk::C).unwrap(), json!("c"));
        assert_eq!(serde_json::to_value(Posture::EditAll).unwrap(), json!("editAll"));
        assert_eq!(serde_json::to_value(Decision::Prompt).unwrap(), json!("prompt"));
        assert_eq!(serde_json::from_str::<Risk>("\"b\"").unwrap(), Risk::B);
    }

    #[test]
    fn evaluate_request_camel_case() {
        let raw = json!({
            "tool": "bash", "args": {"command": "cargo build"}, "risk": "b",
            "posture": "agent", "rootPath": "D:\\proj", "sessionId": "s1", "toolCallId": "tc1"
        });
        let req: EvaluateRequest = serde_json::from_value(raw).unwrap();
        assert_eq!(req.risk, Risk::B);
        assert_eq!(req.posture, Posture::Agent);
        assert_eq!(req.tool_call_id, "tc1");
    }

    #[test]
    fn pending_state_tagged() {
        let st = PendingState::Resolved { decision: ResolveDecision::AllowForSession, by: "alice".into() };
        let v = serde_json::to_value(&st).unwrap();
        assert_eq!(v, json!({"state":"resolved","decision":"allowForSession","by":"alice"}));
        // Waiting 序列化
        assert_eq!(serde_json::to_value(PendingState::Waiting).unwrap(), json!({"state":"waiting"}));
    }

    #[test]
    fn rule_toml_shape() {
        // 项目规则 [[rule]] 反序列化（snake_case toml 键）
        let t = r#"
[[rule]]
tool = "bash"
pattern = "cargo *"
decision = "allow"
justification = "构建命令"
"#;
        let f: ProjectRulesFile = toml::from_str(t).unwrap();
        assert_eq!(f.rule.len(), 1);
        assert_eq!(f.rule[0].decision, RuleDecision::Allow);
        assert_eq!(f.rule[0].justification.as_deref(), Some("构建命令"));
    }

    #[test]
    fn error_codes() {
        assert_eq!(GuardError::RulesParse("x".into()).code(), -32100);
        assert_eq!(GuardError::ApprovalNotFound("x".into()).code(), -32101);
        assert_eq!(GuardError::AlreadyResolved { approval_id: "x".into(), resolution: None }.code(), -32102);
        assert_eq!(GuardError::InvalidDecision("x".into()).code(), -32103);
        assert_eq!(GuardError::InvalidPosture("x".into()).code(), -32104);
        assert_eq!(GuardError::RuleValidation("x".into()).code(), -32105);
        assert_eq!(GuardError::Internal("x".into()).code(), -32106);
    }

    // AlreadyResolved 附带真实终态（未公开的设计文档 §7.1）：data() 携带 {decision,by,reason,ts}
    #[test]
    fn already_resolved_carries_resolution_data() {
        let rec = ResolutionRecord {
            decision: ResolveDecision::Allow,
            by: "alice".into(),
            reason: "resolved".into(),
            ts: 1731500000,
            seq: 7,
        };
        let e = GuardError::AlreadyResolved { approval_id: "a1".into(), resolution: Some(rec) };
        let data = e.data().unwrap();
        assert_eq!(data, json!({
            "decision": "allow", "by": "alice", "reason": "resolved", "ts": 1731500000
        }));
        // 无内存记录（跨重启）/ 其他错误 → 无 data
        assert!(GuardError::AlreadyResolved { approval_id: "a1".into(), resolution: None }.data().is_none());
        assert!(GuardError::ApprovalNotFound("a1".into()).data().is_none());
    }
}
