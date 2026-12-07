// ── 工具面支撑（批2 收编后缩编）──
// task/memory/skill 全部经贡献目录静态通道入 #water-tools 注册表（未公开的设计文档
// §4.2）：定义数据在各插件 contributes/tools/，执行统一走 tools 执行链（guard/
// 审批/取消/回投在 #water-tools；task 经 task/executeTool 回调回本插件）。
// 本模块仅保留调度侧仍需的输出结构与 mutating 判定。

pub const OUTCOME_SUCCESS: &str = "success";
pub const OUTCOME_FAILURE: &str = "failure";
pub const OUTCOME_UNKNOWN: &str = "outcomeUnknown";
pub const ERROR_OUTCOME_UNKNOWN: &str = "outcomeUnknown"; // 兼容早期本地 wire；新错误分类用 transport
pub const ERROR_TRANSPORT: &str = "unavailable";
pub const EFFECT_READ_ONLY: &str = "readOnly";
pub const EFFECT_WRITE: &str = "mutating";
pub const EFFECT_UNKNOWN: &str = "unknown";

/// 工具输出（ToolResult 语料 + Item 摘要）
/// error_class：#water-tools 三层错误分类透传（None=任务级；"environment"=环境级
/// ——触发 diagnose 诊断；"mechanism"=机制级——走降级审批；2026-10-14 死锁复盘）
/// images：工具结果附图引用（usecomputer 未公开的设计文档 §2.3——tools/onToolCompleted 载荷
/// 解析而来，emit_tool_result 落账本行；water-tools 侧装载校验后的可信引用）
///
/// outcome/errorClass/retryPolicy/effect/reconcileRequired 是批次3兼容元数据。
/// 老 tools 未回带时由 agent 根据 isOk 与 turn 工具表补默认值；本地异常也走同一
/// 形状，避免 session/context 后续消费时再猜测传输失败是否等于可安全重试。
#[derive(Debug, Clone)]
pub struct ToolOutput {
    pub content: String,
    pub is_error: bool,
    pub summary: String,
    pub truncated: bool,
    pub error_class: Option<String>,
    pub images: Vec<crate::protocol::ImageRef>,
    pub outcome: String,
    pub retry_policy: crate::protocol::RetryPolicy,
    pub effect: String,
    pub reconcile_required: bool,
    /// 结构化元数据（M4 展示通道）：#water-tools 结果载荷 result.meta 原样携带（如子代理
    /// 派发结果的 meta.subagent）→ 时间线结果 result.meta（持久，刷新后可读）。不进
    /// ToolResult.content——模型语料不变；本地构造的输出恒 None
    pub meta: Option<serde_json::Value>,
    /// 让渡信号（内部计划 §5.2）：#water-tools 结果载荷 result.yield.needsInput 对象
    /// ——子代理经 subagent_request_input 请求人工确认。loop 在本轮工具结果全部入轨后
    /// 停止后续 sampling，以 stopReason=needs_input 结束 turn。本地构造的输出恒 None
    pub yld: Option<serde_json::Value>,
}

impl ToolOutput {
    pub fn ok(content: impl Into<String>, summary: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            is_error: false,
            summary: summary.into(),
            truncated: false,
            error_class: None,
            images: Vec::new(),
            outcome: OUTCOME_SUCCESS.into(),
            retry_policy: crate::protocol::RetryPolicy::task("success"),
            effect: EFFECT_UNKNOWN.into(),
            reconcile_required: false,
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
            error_class: None,
            images: Vec::new(),
            outcome: OUTCOME_FAILURE.into(),
            retry_policy: crate::protocol::RetryPolicy::task("toolFailure"),
            effect: EFFECT_UNKNOWN.into(),
            reconcile_required: false,
            meta: None,
            yld: None,
        }
    }

    pub fn with_effect(mut self, effect: impl Into<String>) -> Self {
        self.effect = effect.into();
        self
    }

    /// 本地无法证明工具是否到达终态。不得把它描述成“可安全重试”；写调用的
    /// 指纹闸会保留，只有用户显式 resolveOutcome 后才允许同参数重放。
    pub fn outcome_unknown(content: impl Into<String>, effect: impl Into<String>) -> Self {
        let effect = effect.into();
        let reason = if effect == EFFECT_WRITE {
            "mutatingOutcomeUnknown"
        } else {
            "outcomeUnknown"
        };
        Self {
            outcome: OUTCOME_UNKNOWN.into(),
            error_class: Some(ERROR_TRANSPORT.into()),
            retry_policy: crate::protocol::RetryPolicy::reconcile(reason),
            effect,
            reconcile_required: true,
            ..Self::err(content)
        }
    }

    pub fn is_outcome_unknown(&self) -> bool {
        self.reconcile_required
            || self.outcome == OUTCOME_UNKNOWN
            || self.error_class.as_deref() == Some(ERROR_OUTCOME_UNKNOWN)
    }
}

/// 未决写调用。只保存在 agent 进程内：这是相同规范 JSON 参数的重放闸，
/// 不是语义等价识别器，也不承诺跨重启 exactly-once。
#[derive(Debug, Clone)]
pub struct PendingWrite {
    pub session_id: String,
    pub turn_id: String,
    pub tool_use_id: String,
    pub call_id: String,
    pub tool: String,
    pub canonical_args: String,
}

/// Mutating 判定（调度分组用；与 #water-tools chain 同名单——
/// task 不在其中：不变量 11"派生类工具不得持有 rootPath 写锁"，
/// 名称制改风险级制前必须先解决死锁，见 未公开的设计文档 §7）
pub fn is_mutating(tool: &str) -> bool {
    matches!(tool, "write" | "edit" | "bash")
}

/// 仅这些内建/自有工具在旧 tools/list 未声明 effect 时可确知只读。
/// 新工具、memory_save、gitea/custom 等一律保守按 mutating，不留重放闸后门。
pub fn is_known_read_only(tool: &str) -> bool {
    matches!(
        tool,
        "read" | "glob" | "grep" | "bash_output" | "web_fetch" | "task_output" | "todo_read"
    )
}

pub fn fallback_effect(tool: &str) -> &'static str {
    if is_known_read_only(tool) {
        EFFECT_READ_ONLY
    } else {
        EFFECT_WRITE
    }
}

/// tools/list 声明值优先；缺省/未知声明均保守 mutating。write/edit/bash 因不在
/// 只读白名单而自然保持旧兼容，自定义新工具不会再被误当成只读。
pub fn is_write_effect(tool: &str, effect: Option<&str>) -> bool {
    match effect {
        Some("readOnly" | "readonly" | "read" | "none") => false,
        Some("write" | "writeOnly" | "readWrite" | "mutating") => true,
        Some(_) => true,
        None => !is_known_read_only(tool),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mutating_classification() {
        assert!(is_mutating("write"));
        assert!(is_mutating("edit"));
        assert!(is_mutating("bash"));
        assert!(!is_mutating("read"));
        assert!(
            !is_mutating("task"),
            "不变量 11：task 不属 mutating（不持写锁不建 checkpoint）"
        );
    }

    #[test]
    fn local_output_defaults_and_unknown_metadata() {
        let ok = ToolOutput::ok("ok", "ok");
        assert_eq!(ok.outcome, OUTCOME_SUCCESS);
        assert_eq!(
            ok.retry_policy.mode,
            crate::protocol::RetryMode::AllowAfterFix
        );
        assert!(!ok.reconcile_required);
        let err = ToolOutput::err("bad");
        assert_eq!(err.outcome, OUTCOME_FAILURE);
        assert_eq!(
            err.retry_policy.mode,
            crate::protocol::RetryMode::AllowAfterFix
        );
        assert!(!err.reconcile_required);
        let unknown = ToolOutput::outcome_unknown("unknown", EFFECT_WRITE);
        assert_eq!(unknown.outcome, OUTCOME_UNKNOWN);
        assert_eq!(unknown.error_class.as_deref(), Some(ERROR_TRANSPORT));
        assert_eq!(
            unknown.retry_policy.mode,
            crate::protocol::RetryMode::ReconcileRequired
        );
        assert_eq!(unknown.retry_policy.reason, "mutatingOutcomeUnknown");
        assert!(unknown.reconcile_required);
        assert!(unknown.is_outcome_unknown());
    }

    #[test]
    fn declared_effect_overrides_legacy_name_fallback() {
        assert!(is_write_effect("custom_deploy", Some("mutating")));
        assert!(!is_write_effect("write", Some("readOnly")));
        assert!(is_write_effect("bash", None));
        assert!(!is_write_effect("read", None));
        assert!(
            is_write_effect("memory_save", None),
            "未声明写工具不得漏过重放闸"
        );
        assert!(
            is_write_effect("gitea_report", None),
            "未声明新工具保守 mutating"
        );
        assert!(
            is_write_effect("custom", Some("futureEffect")),
            "未知声明同样保守 mutating"
        );
        assert!(!is_write_effect("task_output", None));
        assert!(!is_write_effect("todo_read", None));
    }
}
