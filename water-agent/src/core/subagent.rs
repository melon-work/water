// ── 子代理调度（未公开的设计文档 §6.3）：同构 loop + 深度=1 + Semaphore(4) + 取消传播 ──
// SP1 拆分后：子代理会话经 #water-session 创建（isSubagent + parentId 显式）；
// 产出回流从 session/getEntries 取末条 assistant 文本。

use std::sync::Arc;

use serde_json::{json, Value};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

pub use crate::core::brief::TaskBrief;
use crate::ledger_client;
use crate::protocol::*;
use crate::State;

/// 全局子代理并发上限
pub static SUBAGENT_SEM: std::sync::LazyLock<Arc<Semaphore>> =
    std::sync::LazyLock::new(|| Arc::new(Semaphore::new(4)));

/// 派生上下文模式（SubagentOutcome.context_mode；词表与能力判定的单一事实源在
/// agent_registry）：isolated = 新空子会话只接收任务书；fork = 子会话承接父会话已完成
/// turn 的消息轨快照（M2）。续作取子会话的来源模式
pub const CONTEXT_ISOLATED: &str = crate::core::agent_registry::CONTEXT_MODE_ISOLATED;
pub const CONTEXT_FORK: &str = crate::core::agent_registry::CONTEXT_MODE_FORK;

/// 子代理产出（run_subagent / resume_subagent 始终返回本结构——失败分支同样带子会话 id）：
/// - 成功（failed=false）：output=报告（result_envelope 截断/提示后的成品），
///   stop_reason=end_turn | max_turns；
/// - 待确认（failed=false，终态但可续跑；内部计划 §5.2）：子代理经
///   subagent_request_input 请求人工确认——stop_reason=needs_input、output=请求摘要、
///   question=结构化问题（其余终态恒 None）；主代理向用户转述后用 task_resume 回传决定；
/// - 失败（failed=true）：output=原因，stop_reason=user_cancel | oscillation | error；
///   子会话已创建时 sub_session_id 有值——被中断的子任务可续作；
/// - 派生前失败：stop_reason=spawn_failed，sub_session_id=None（不留孤儿会话）；
///   续作前失败（校验未过/占用失败）：stop_reason=resume_failed，未占用、消息轨不变。
///
/// kind:plugin 程序式 agent 不建子会话——sub_session_id=None；贡献者回调只回
/// output 无 loop stopReason，成功归一 end_turn（outcome=done 同口径）
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubagentOutcome {
    /// 回流文本（调用方经 content() 回喂模型）
    pub output: String,
    pub stop_reason: String,
    pub sub_session_id: Option<String>,
    /// 失败分支（原 Err 语义：取消/异常终止/派生前失败）
    pub failed: bool,
    pub context_mode: String,
    /// fork 快照边界（复制进子会话的最后一个父会话 turn；M4）：首跑的 fork 派发=本次
    /// 派生的边界，续作=子会话来源派发的边界；isolated / 无历史被复制 / 无子会话 → None。
    /// 只进结构化 meta（前端展示「快照至」），不进模型可见的尾注
    pub source_turn_id: Option<String>,
    /// 实际执行的定义名（首跑=派生目标；续作=派生记录回查所得；解析前失败为空）——
    /// 后台表与 taskDone 的 subagentKind 取它（续作的定义名在校验后才已知）
    pub agent: String,
    /// 待确认问题（仅 stop_reason=needs_input）：{kind, title, context?, options?,
    /// multiSelect?, allowFreeText?, recommendedOptionId?}——执行端校验归一后的结构；
    /// 随 meta.subagent / 后台表项 / subagentDone 事件带出供前端展示，并进模型可见
    /// 正文的问题块（content()）
    pub question: Option<Value>,
}

impl SubagentOutcome {
    /// 派生前失败（未建子会话）
    pub fn spawn_failed(msg: impl Into<String>) -> Self {
        Self {
            output: msg.into(),
            stop_reason: "spawn_failed".into(),
            sub_session_id: None,
            failed: true,
            context_mode: CONTEXT_ISOLATED.into(),
            source_turn_id: None,
            agent: String::new(),
            question: None,
        }
    }

    /// 续作前失败（校验未过 / 占用失败）：未占用、子会话消息轨不变。目标子会话已知，
    /// 尾注与后台 taskDone 照带——前端续作卡据此获得跳转能力
    pub fn resume_failed(msg: impl Into<String>, sub_session: impl Into<String>) -> Self {
        Self {
            output: msg.into(),
            stop_reason: "resume_failed".into(),
            sub_session_id: Some(sub_session.into()),
            failed: true,
            context_mode: CONTEXT_ISOLATED.into(),
            source_turn_id: None,
            agent: String::new(),
            question: None,
        }
    }

    /// 在建子会话之前被取消（等待并发槽位 / 闸门期）：子代理从未起跑——不建子会话、
    /// 不落 subagentSpawn（内部计划 §4.2 步骤 2-3 验收：第 5 路等待中被取消）。
    /// 终态词表用 user_cancel 而非 spawn_failed：这不是派发被拒，是任务被收回。
    /// 续作路径已知目标子会话，照带 id 与尾注——前端续作卡保留跳转（与 resume_failed 同口径）
    pub fn cancelled(sub_session: Option<&str>) -> Self {
        Self {
            output: "子代理已随主任务取消。".into(),
            stop_reason: "user_cancel".into(),
            sub_session_id: sub_session.map(String::from),
            failed: true,
            context_mode: CONTEXT_ISOLATED.into(),
            source_turn_id: None,
            agent: String::new(),
            question: None,
        }
    }

    /// 回填实际执行的定义名（解析成功后的路径）
    fn with_agent(mut self, agent: impl Into<String>) -> Self {
        self.agent = agent.into();
        self
    }

    /// 结构化元数据（M4 展示通道）：子会话已创建时返回 meta.subagent 对象——同步
    /// task/task_resume 的工具结果、后台终态表项与 task_output 回读带它，前端持久
    /// 展示（子会话入口/终止原因/上下文模式/快照边界）取它，不依赖实时事件。
    /// 无子会话（派生前失败、kind:plugin）→ None：与尾注同口径。
    /// 待确认问题随行（内部计划 §5.3「结构化 question 仅随行展示」）：仅
    /// needs_input 出 question 键——其余终止原因的 meta 形状逐字节不变
    pub fn subagent_meta(&self) -> Option<Value> {
        self.sub_session_id.as_ref().map(|sid| {
            let mut sub = json!({
                "subSessionId": sid,
                "stopReason": self.stop_reason,
                "contextMode": self.context_mode,
                "sourceTurnId": self.source_turn_id,
            });
            if self.stop_reason == "needs_input" {
                if let Some(q) = &self.question {
                    sub["question"] = q.clone();
                }
            }
            json!({ "subagent": sub })
        })
    }

    /// 模型可见的回流全文：正文 + 尾注（子会话已创建时）。尾注拼在 4000 字符截断
    /// 之后，subSessionId 不受截断影响。模型只见 ToolResult.content——provider 返回值
    /// 的其它顶层字段在 #water-tools 入口即被裁剪，元数据必须走 content。
    /// 待确认（needs_input）时正文前置显式标记与问题块（内部计划 §5.1/§5.3
    /// 降级路径）：主代理据此以自然语言向用户转述，用户答复后 task_resume 回传——
    /// 问题结构随行，模型不必回读子会话。无子会话的待确认（kind:plugin）没有续作
    /// 句柄：下一步改为「把决定写进任务书重新派发」
    pub fn content(&self) -> String {
        let next_step = if self.sub_session_id.is_some() {
            "\n下一步：先把问题转达用户确认（任务书已授权你自决的可直接决定），再用 task_resume 把决定送回该子会话。"
        } else {
            "\n下一步：先把问题转达用户确认（任务书已授权你自决的可直接决定），再把决定写进任务书重新派发（该子代理无续作句柄）。"
        };
        let body = match (&self.question, self.stop_reason.as_str()) {
            (Some(q), "needs_input") => format!(
                "【待主代理确认｜子代理已暂停，等你回传决定】\n{}\n{}{next_step}",
                self.output,
                question_block(q)
            ),
            _ => self.output.clone(),
        };
        match &self.sub_session_id {
            Some(sid) => format!(
                "{}\n\n---\n子会话：{}\n终止原因：{}\n上下文：{}",
                body, sid, self.stop_reason, self.context_mode
            ),
            None => body,
        }
    }
}

/// 结构化问题 → 模型可见的问题块（执行端已校验归一；此处只渲染，非法形状降级为
/// 仅标题行）：种类行（单选/多选/确认/自由输入）+ 背景 + 选项清单 + 推荐/自由补充标注
pub(crate) fn question_block(q: &Value) -> String {
    let mut out = String::new();
    let kind_label = match q["kind"].as_str().unwrap_or("input") {
        "confirm" => "确认".to_string(),
        "choice" => if q["multiSelect"].as_bool() == Some(true) {
            "多选".to_string()
        } else {
            "单选".to_string()
        },
        _ => "自由输入".to_string(),
    };
    out.push_str(&format!(
        "问题（{kind_label}）：{}\n",
        q["title"].as_str().unwrap_or("（无标题）").trim()
    ));
    if let Some(ctx) = q["context"].as_str().map(str::trim).filter(|c| !c.is_empty()) {
        out.push_str(&format!("背景：{ctx}\n"));
    }
    if let Some(options) = q["options"].as_array().filter(|o| !o.is_empty()) {
        out.push_str("选项：\n");
        for o in options {
            let id = o["id"].as_str().unwrap_or("").trim();
            let label = o["label"].as_str().unwrap_or("").trim();
            match o["description"].as_str().map(str::trim).filter(|d| !d.is_empty()) {
                Some(d) => out.push_str(&format!("  - {id}：{label}（{d}）\n")),
                None => out.push_str(&format!("  - {id}：{label}\n")),
            }
        }
    }
    if let Some(rec) = q["recommendedOptionId"].as_str().filter(|r| !r.is_empty()) {
        out.push_str(&format!("（子代理推荐：{rec}）\n"));
    }
    if q["allowFreeText"].as_bool() == Some(true) && kind_label != "自由输入" {
        out.push_str("（允许在选项之外自由补充文字）\n");
    }
    out
}

/// 派生请求（task 工具 / agent/invoke / 自愈 diagnose 共用）
#[derive(Debug, Clone)]
pub struct SpawnRequest {
    /// 父 turn id（执行轨 spawn/done op 归属）
    pub parent_turn_id: String,
    /// 派生目标（短名或全 id——resolve_for_root 口径）
    pub agent: String,
    /// 任务书：task + 可选 handoff → 子代理首条 user 消息
    pub brief: TaskBrief,
    /// 真实父会话 id——任务书首行「父会话：<id>」的来源，子代理凭它按需查阅父会话
    /// （session_read 可读任意会话）。None = 无账本的瞬态父会话（agent/invoke 未传
    /// sessionId）。父会话在 session 侧不存在时不写
    pub parent_session: Option<String>,
    /// 派生上下文模式（M2）：isolated（缺省）| fork。能力由定义的 allowedContextModes
    /// 声明，在建子会话之前校验
    pub context_mode: String,
    pub task_ref: Option<TaskRef>,
}

/// 续作请求（task_resume 工具入口；内部计划 M3）。父会话即执行工具的会话
///（parent.session_id）——子会话归属按它校验，不需要另传
#[derive(Debug, Clone)]
pub struct ResumeRequest {
    /// 父 turn id（执行轨 resume/done op 归属）
    pub parent_turn_id: String,
    /// 要续作的子会话 id（模型取自 task 结果尾注「子会话：」一行）
    pub sub_session: String,
    /// 追加的新任务（已 trim 非空；长度上限在入口把关）
    pub task: String,
    pub task_ref: Option<TaskRef>,
}

/// 续作校验的结构化拒绝（prepare_resume → agents/send 执行端 → RPC 错误码）：
/// kind 决定子代理协议错误码（内部计划 §4.3 校验矩阵），message 保留原中文
/// 文案——调度层从 RPC 错误字符串剥「{code}: 」前缀即还原原文，task_resume 回流给
/// 模型的失败文案与进程内直调时代逐字节一致。工具路径与 RPC 路径共用同一份校验，
/// 不再各写一套
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResumeReject {
    /// sessionId 参数缺失/空白（-32200：句柄缺失即无法定位子会话；工具路径已在调度层
    /// 前置拦截，仅直调 RPC 消费者可见）
    MissingParam(String),
    /// 子会话不存在或已删除（-32200）
    NotFound(String),
    /// 非子会话 / 父会话不符 / 跨工作区（-32201 归属校验）
    AccessDenied(String),
    /// 子会话仍在执行（session 侧 running、进程内占用失败）（-32202）
    Busy(String),
    /// 定义不在册 / 无派生记录 / kind:plugin / 档态不可续作（-32203）
    NotResumable(String),
    /// 读取失败类（子会话 meta / 派生记录）——稍后重试（-32203：暂不可续作语义）
    Transient(String),
    /// 新任务渲染失败（任务书长度上限等；-32098 边界错误，工具路径已被调度层前置拦截）
    Render(String),
}

impl ResumeReject {
    pub fn message(&self) -> &str {
        match self {
            Self::MissingParam(m)
            | Self::NotFound(m)
            | Self::AccessDenied(m)
            | Self::Busy(m)
            | Self::NotResumable(m)
            | Self::Transient(m)
            | Self::Render(m) => m,
        }
    }
}

impl std::fmt::Display for ResumeReject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message())
    }
}

impl From<ResumeReject> for crate::protocol::AgentError {
    fn from(r: ResumeReject) -> Self {
        use crate::protocol::AgentError;
        match r {
            ResumeReject::MissingParam(m) | ResumeReject::NotFound(m) => {
                AgentError::SubagentNotFound(m)
            }
            ResumeReject::AccessDenied(m) => AgentError::SubagentAccessDenied(m),
            ResumeReject::Busy(m) => AgentError::SubagentBusy(m),
            ResumeReject::NotResumable(m) | ResumeReject::Transient(m) => {
                AgentError::SubagentNotResumable(m)
            }
            ResumeReject::Render(m) => AgentError::InvalidBoundary(m),
        }
    }
}

/// 派生准备结果（到建子会话为止；仅在 run_subagent 内部流转）
#[derive(Debug)]
struct PreparedSpawn {
    sub_sid: String,
    /// 子会话内存 meta
    meta: SessionMeta,
    /// 首条 user 消息（任务书全文；fork 且有历史时带接缝声明）
    prompt: String,
    /// fork 快照边界（复制进来的最后一个 turn）；isolated 或无历史被复制 → None
    source_turn_id: Option<String>,
}

/// 续作准备结果（校验、定义回查、占用都已完成；仅在 resume_subagent 内部流转）
struct PreparedResume {
    /// 子会话占用（持有到本次运行结束）
    claim: ChildClaim,
    /// 子会话内存 meta（档上事实 + 回查所得的定义/模型）
    meta: SessionMeta,
    definition: crate::core::agent_registry::AgentDefinition,
    /// 派生记录里的定义名（执行轨 op / 事件 kind）
    kind: String,
    /// 子会话的来源上下文模式（派生记录的 contextMode；M2 之前的记录按 isolated）——
    /// 续作尾注的「上下文：」取它
    context_mode: String,
    /// 子会话来源派发的 fork 快照边界（派生记录的 sourceTurnId；isolated / 旧记录 → None）——
    /// 只进续作结果的结构化 meta
    source_turn_id: Option<String>,
    /// 追加的新任务消息（「# 任务」+ task——父会话指针已在首条消息里，不重复）
    prompt: String,
}

/// 子会话句柄占用守卫（M3 续作原子占用）：子会话运行期间持 busy=true，drop 即释放。
/// 与 agent/turn/start 的会话级互斥是同一把锁——子会话运行与「用户在子会话标签页
/// 提交」互斥。首跑同样占用：「建会话 → 落 turnStart」之间此前没有进程内保护，
/// 续作只靠 session 侧执行状态会漏掉这个空窗
struct ChildClaim {
    handle: Arc<crate::core::agent_loop::SessionHandle>,
}

impl ChildClaim {
    /// 占用；已被占用返回 None
    fn acquire(handle: Arc<crate::core::agent_loop::SessionHandle>) -> Option<Self> {
        if handle.busy.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return None;
        }
        Some(Self { handle })
    }
}

impl Drop for ChildClaim {
    fn drop(&mut self) {
        self.handle.busy.store(false, std::sync::atomic::Ordering::SeqCst);
    }
}

/// 一次子会话运行——首跑（派生）与续作（同一子会话追加新任务）共用的执行体入参
struct ChildRun {
    sub_sid: String,
    meta: SessionMeta,
    /// 定义名（执行轨 op / 事件 kind；后台表 kind）
    agent_name: String,
    /// 任务文本（op / 事件 task 字段）
    task: String,
    /// 本次运行的新 user 消息全文
    prompt: String,
    /// 本次运行 turnId（每次运行唯一）
    turn_id: String,
    /// 续作标记：起跑边写 subagentResume op / subagentResumed 事件，done 边带 resume:true
    resume: bool,
    /// 上下文模式：首跑=本次派发模式；续作=子会话的来源模式。进起跑边与结果尾注
    context_mode: String,
    /// fork 快照边界：首跑的 fork 派发=本次边界（进起跑边）；续作=子会话来源派发的
    /// 边界（续作边不带，只进结果 meta）；isolated → None
    source_turn_id: Option<String>,
    /// 占用守卫——持有到本次运行结束
    claim: ChildClaim,
}

/// 派发关联键（task 工具卡 ↔ 子代理事件/账本 op 精确键连接，替代前端类型+顺序猜配）：
/// call_id = #water-tools 链透传的 callId；task_id = 后台派发 bg-* id（同步派发为 None）。
/// 自愈 diagnose / agent/invoke 无 task 卡——调用方传 None
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskRef {
    pub call_id: Option<String>,
    pub task_id: Option<String>,
}

/// 事件载荷 taskRef（有则填：None 不出键；内层 callId/taskId 同理）
fn put_task_ref(ev: &mut Value, task_ref: Option<&TaskRef>) {
    if let Some(r) = task_ref {
        let mut v = json!({});
        if let Some(c) = &r.call_id { v["callId"] = json!(c); }
        if let Some(t) = &r.task_id { v["taskId"] = json!(t); }
        ev["taskRef"] = v;
    }
}

/// 账本 op 关联键（顶层 callId/taskId，有则填——对账持久层）
fn put_ref_ids(op: &mut Value, task_ref: Option<&TaskRef>) {
    if let Some(r) = task_ref {
        if let Some(c) = &r.call_id { op["callId"] = json!(c); }
        if let Some(t) = &r.task_id { op["taskId"] = json!(t); }
    }
}

/// 派生上下文字段（首跑的 subagentSpawn op / subagentSpawned 事件；M2）：isolated 派发
/// 同样带 contextMode，sourceTurnId=null；fork 派发 sourceTurnId=快照边界（复制进来的
/// 最后一个 turn；无历史被复制时 null）
fn put_context(v: &mut Value, context_mode: &str, source_turn_id: Option<&str>) {
    v["contextMode"] = json!(context_mode);
    v["sourceTurnId"] = json!(source_turn_id);
}

/// stop_reason → outcome 口径：end_turn/max_turns=done，needs_input=needs_input（终态但
/// 可续跑，§6.1 outcome 词表扩展），其余 failed——与 result_envelope 的失败判定、
/// task_exec 后台 status、前端 spawnOutcome 同口径
fn outcome_of(stop_reason: &str) -> &'static str {
    match stop_reason {
        "end_turn" | "max_turns" => "done",
        "needs_input" => "needs_input",
        _ => "failed",
    }
}

/// subagentSpawned 事件载荷（契约补全：task 全文 + taskRef 有则填）；
/// kind:plugin 分支 sessionId=父会话，调用方另补 plugin
fn spawned_event(sid: &str, parent_id: &str, kind: &str, task: &str, task_ref: Option<&TaskRef>) -> Value {
    let mut v = json!({
        "sessionId": sid, "kind": "subagentSpawned",
        "parentId": parent_id, "subagentKind": kind, "task": task,
    });
    put_task_ref(&mut v, task_ref);
    v
}

/// subagentDone 事件公共载荷（契约补全：parentId + outcome + taskRef 有则填）；
/// 子会话分支调用方另补 stopReason，kind:plugin 分支另补 subagentKind/plugin
fn done_event(sid: &str, parent_id: &str, outcome: &str, task_ref: Option<&TaskRef>) -> Value {
    let mut v = json!({
        "sessionId": sid, "kind": "subagentDone", "parentId": parent_id, "outcome": outcome,
    });
    put_task_ref(&mut v, task_ref);
    v
}

/// subagentSpawn op（父会话执行轨 spawn 边；subSessionId=None → null（kind:plugin））
fn spawn_op(turn_id: &str, sub_sid: Option<&str>, kind: &str, task: &str, task_ref: Option<&TaskRef>, ts: i64) -> Value {
    let mut op = json!({
        "op": "subagentSpawn", "turnId": turn_id, "subSessionId": sub_sid,
        "kind": kind, "task": task, "ts": ts,
    });
    put_ref_ids(&mut op, task_ref);
    op
}

/// subagentResume op（父会话执行轨续作起跑边；字段同 subagentSpawn——续作自己也要
/// 写起跑边，再次续作才回查得到定义）
fn resume_op(turn_id: &str, sub_sid: &str, kind: &str, task: &str, task_ref: Option<&TaskRef>, ts: i64) -> Value {
    let mut op = spawn_op(turn_id, Some(sub_sid), kind, task, task_ref, ts);
    op["op"] = json!("subagentResume");
    op
}

/// subagentResumed 事件载荷（M3：字段同 subagentSpawned + resume:true——前端据此把
/// 同一子会话的多次运行区分开）
fn resumed_event(sid: &str, parent_id: &str, kind: &str, task: &str, task_ref: Option<&TaskRef>) -> Value {
    let mut v = spawned_event(sid, parent_id, kind, task, task_ref);
    v["kind"] = json!("subagentResumed");
    v["resume"] = json!(true);
    v
}

/// subagentDone op 公共字段（outcome 同 outcome_of 口径）；子会话分支调用方另补
/// stopReason，kind:plugin 分支另补 kind/result/plugin/durationMs
fn done_op(turn_id: &str, sub_sid: Option<&str>, outcome: &str, task_ref: Option<&TaskRef>, ts: i64) -> Value {
    let mut op = json!({
        "op": "subagentDone", "turnId": turn_id, "subSessionId": sub_sid,
        "outcome": outcome, "ts": ts,
    });
    put_ref_ids(&mut op, task_ref);
    op
}

/// 子会话标题。跨端契约：前端 waterSubagents.ts subagentTitleOf 按同口径重算并与
/// 子会话标题比对以关联派发卡——`{kind}: {task 前 40 字符}`，按 char（码点）截断；
/// task 由调用方 trim（task_exec 取 args.task 即 trim，前端 dispatch 同 trim），本函数不再处理
fn subagent_title(agent_name: &str, task: &str) -> String {
    format!("{}: {}", agent_name, task.chars().take(40).collect::<String>())
}

/// 子代理产出截断（回主轨的 ToolResult 上限，4000 字符）
pub fn truncate_result(text: &str) -> String {
    const CAP: usize = 4_000;
    if text.chars().count() <= CAP { return text.to_string(); }
    let head: String = text.chars().take(CAP).collect();
    format!("{head}\n\n[子代理产出截断] 完整内容见子代理会话消息轨")
}

/// 子代理 turnId：毫秒取模 + uuid 短后缀——同毫秒并行派发不碰撞
///（原纯毫秒取模在 2026-11-16 三路并行派发中三者同 id，见 run_subagent 注释）
fn subagent_turn_id() -> String {
    format!("t-sub-{}-{}",
        chrono::Utc::now().timestamp_millis() % 1_000_000_000,
        &uuid::Uuid::new_v4().simple().to_string()[..6])
}

/// 运行子代理（task 工具调用点）：
/// 独立 sessionId（is_subagent + parent 边，经 session/new 建立）→ 同构 loop → 产出回流
/// kind:plugin 程序式 agent 委托执行（M4 波次二）：
/// 注册表 id="<contributor 短名>:<name>"——回调目标为贡献者实体（短名回填 #）；
/// 约定方法 agents/execute（D1 统一，内部计划 §7），
/// 请求 {agent, task, rootPath, sessionId, model} → {output}。
/// 记账：父会话执行轨 subagentSpawn/subagentDone（不建子会话）。
/// 安全面：贡献者回调自由来自 water-agent requires ~^#（拍板 #7 声明式）；
/// 插件运行期一切工具调用照走 water-tools 执行链（钳 C/posture 查档/审批）。
async fn run_plugin_agent(
    state: Arc<State>,
    parent: &SessionMeta,
    req: &SpawnRequest,
    definition: crate::core::agent_registry::AgentDefinition,
    cancel: CancellationToken,
) -> SubagentOutcome {
    let _ = &definition; // 注册字段已在 resolve 消费；此处仅透传任务
    let parent_turn_id = req.parent_turn_id.as_str();
    let agent_name = req.agent.as_str();
    let task = req.brief.task.as_str();
    let task_ref = req.task_ref.as_ref();
    if cancel.is_cancelled() {
        return SubagentOutcome::cancelled(None).with_agent(agent_name);
    }
    // 回调收到任务书正文（task + handoff 各组）：不带「# 任务」标题与父会话指针——
    // 两者都是 water 会话面的约定，插件自带循环用不上；无 handoff 时即 task 原文
    //（回调契约不变）。长度上限同样生效（超限不派发，不留虚假 spawn 边）
    let brief = match req.brief.body() {
        Ok(b) => b,
        Err(e) => return SubagentOutcome::spawn_failed(e).with_agent(&req.agent),
    };
    // 解析贡献者：agent_name 可能是短名或全 id——统一走注册表全 id
    let full = crate::core::agent_registry::lookup_id(&state, agent_name)
        .unwrap_or_else(|| agent_name.to_string());
    let contributor_short = full.split(':').next().unwrap_or("").to_string();
    if contributor_short.is_empty() {
        return SubagentOutcome::spawn_failed(format!("agent '{agent_name}' 无贡献者（注册表 id 异常）"))
            .with_agent(&req.agent);
    }
    let target = format!("#{contributor_short}");
    let spawned_ts = chrono::Utc::now().timestamp_millis();
    let mut spawn = spawn_op(parent_turn_id, None, agent_name, task, task_ref, spawned_ts);
    spawn["plugin"] = json!(&target);
    ledger_client::append(&state, &parent.session_id, &[], &[spawn]).await.ok();
    let mut spawned = spawned_event(&parent.session_id, &parent.session_id, agent_name, task, task_ref);
    spawned["plugin"] = json!(&target);
    // 未公开的设计文档 §7：经 session/publish 按父会话路由（routeSessionId=父，载荷携原 sid）
    crate::notify::publish_session_event(&state, &parent.session_id, spawned).await;

    let params = json!({
        "agent": agent_name,
        "task": brief,
        "rootPath": parent.root_path,
        "sessionId": parent.session_id,
        "model": parent.model,
    });
    // 方法名随 D1 规整为 agents/execute（内部计划 §8 P0）；并拆除既有外层
    // tokio::time::timeout(0)——tokio 语义下立即 Elapsed，与 melon-rpc 的
    // timeout_secs == 0（不限时，melon-rpc/src/plugin.rs）方向相反，是真 bug。
    // 限时不缺席：长调用的空闲判死由 Router 的 route_idle_ttl 负责，回程路由由响应方
    // heartbeat 维持（未公开的设计文档 §4.1）。与 cancel 令牌竞争：取消即 drop call_plugin_rpc
    //（触发 melon-rpc RAII 向外部插件发 Mode: cancel）并照常落 subagentDone op/事件，
    // 避免 spawn 边永久悬挂
    let mut cancelled = false;
    let outcome = tokio::select! {
        biased;
        _ = cancel.cancelled() => {
            cancelled = true;
            Err("子代理已随主任务取消。".to_string())
        }
        res = crate::rpc::call_plugin_rpc(&state, &target, "agents/execute", params, 0) => match res {
            Ok(r) => plugin_run_result(&r, agent_name),
            Err(e) => Err(format!("插件 agent '{agent_name}' 回调失败（{target}/agents/execute）: {e}")),
        }
    };

    let done_ts = chrono::Utc::now().timestamp_millis();
    let (op_outcome, output, question) = match &outcome {
        Ok((o, Some(q))) => ("needs_input", o.clone(), Some(q.clone())),
        Ok((o, None)) => ("done", o.clone(), None),
        Err(e) => ("failed", e.clone(), None),
    };
    let mut done = done_op(parent_turn_id, None, op_outcome, task_ref, done_ts);
    done["kind"] = json!(agent_name);
    done["result"] = json!(&output);
    done["plugin"] = json!(&target);
    done["durationMs"] = json!(done_ts - spawned_ts);
    if let Some(q) = &question {
        done["question"] = q.clone();
    }
    ledger_client::append(&state, &parent.session_id, &[], &[done]).await.ok();
    let mut ev = done_event(&parent.session_id, &parent.session_id, op_outcome, task_ref);
    ev["subagentKind"] = json!(agent_name);
    ev["plugin"] = json!(&target);
    if let Some(q) = &question {
        ev["question"] = q.clone();
    }
    crate::notify::publish_session_event(&state, &parent.session_id, ev).await;
    if cancelled {
        return SubagentOutcome::cancelled(None).with_agent(agent_name);
    }
    match outcome {
        Ok((output, question)) => SubagentOutcome {
            stop_reason: if question.is_some() { "needs_input" } else { "end_turn" }.into(),
            output,
            sub_session_id: None,
            failed: false,
            context_mode: CONTEXT_ISOLATED.into(),
            source_turn_id: None,
            agent: agent_name.to_string(),
            question,
        },
        Err(e) => SubagentOutcome {
            output: e, stop_reason: "error".into(), sub_session_id: None,
            failed: true, context_mode: CONTEXT_ISOLATED.into(),
            source_turn_id: None,
            agent: agent_name.to_string(),
            question: None,
        },
    }
}

/// 插件 agents/execute 响应 → 运行结果（内部计划 §4.2 契约）：output 必填；
/// status=needs_input 为待确认（终态但可续跑——与 json 路径同词表透传，question 须为
/// 对象，缺则按契约违例判失败，不压平成 done）；其余 status 仍只取 output
fn plugin_run_result(r: &Value, agent_name: &str) -> Result<(String, Option<Value>), String> {
    let output = r["output"]
        .as_str()
        .map(String::from)
        .ok_or_else(|| format!("插件 agent '{agent_name}' 回调缺 output 字段"))?;
    if r["status"].as_str() != Some("needs_input") {
        return Ok((output, None));
    }
    match r.get("question").filter(|q| q.is_object()) {
        Some(q) => Ok((output, Some(q.clone()))),
        None => Err(format!(
            "插件 agent '{agent_name}' 回调 status=needs_input 但缺 question 对象（契约：待确认须携结构化问题）"
        )),
    }
}

/// 派生闸门（task 工具与 agent/invoke 共用）：仅 visibility=spawned 的定义可被
/// 派生——session 级面向用户会话（approval=auto/ledger=shared 按会话形态设计），
/// internal 级仅供内部调用（title-gen 类），混入子代理语境语义错位。
/// 拒绝消息动态列出在册 spawned 定义（2026-11-02 真实场景调优：模型以短名
/// "plan" 派规划任务被拒后不知 plan-spawned 存在而降级 general-purpose——
/// 引导信息给足可用形态，机制级引导优于 persona 措辞）。
/// 名单用规范定义名（短名优先）并按名排序（2026-11-30）：此前列的是注册表全 id，模型照抄后
/// 派生记录的 kind 与子会话标题成了全 id，与短名混用
fn ensure_spawnable(agent_name: &str, def: &crate::core::agent_registry::AgentDefinition, state: &Arc<State>) -> Result<(), String> {
    if def.visibility != "spawned" {
        let mut spawned: Vec<String> = state.agents.iter()
            .filter(|e| e.value().visibility == "spawned")
            .map(|e| crate::core::agent_registry::canonical_spawn_name(state, e.key()))
            .collect();
        spawned.sort();
        spawned.dedup();
        let roster = if spawned.is_empty() {
            "（注册表为空）".to_string()
        } else {
            format!("{}（短名或全 id 均可）", spawned.join("、"))
        };
        return Err(format!(
            "agent '{agent_name}' 为 {} 级定义，不可被派生。可派生的 spawned 定义：{}",
            def.visibility, roster
        ));
    }
    Ok(())
}

/// 派生上下文模式参数解析（task 工具与 agent/invoke 共用）：缺省 isolated；须为字符串且
/// 在词表内。能力校验在 run_subagent——那里才有定义
pub fn parse_context_mode(v: &Value) -> Result<String, String> {
    match v {
        Value::Null => Ok(CONTEXT_ISOLATED.to_string()),
        Value::String(s) if s.is_empty() => Ok(CONTEXT_ISOLATED.to_string()),
        Value::String(s) if s == CONTEXT_ISOLATED || s == CONTEXT_FORK => Ok(s.clone()),
        Value::String(s) => Err(format!("contextMode「{s}」不认识——只支持 isolated（缺省）与 fork")),
        _ => Err("contextMode 须是字符串：isolated（缺省）或 fork".into()),
    }
}

/// 派生上下文模式闸门（M2；task 工具与 agent/invoke 共用）：模式须在词表内、须由定义的
/// allowedContextModes 声明（缺省仅 isolated——不从 ledger 推导）；kind:plugin 没有子会话，
/// 请求 fork 明确拒绝，不静默退化成 isolated。
/// pub(crate)：调度层（task_exec::execute）快速失败预检与执行端（run_subagent）权威复核
/// 共用同一份校验——拒绝消息逐字一致
pub(crate) fn check_context_mode(
    mode: &str,
    agent_name: &str,
    def: &crate::core::agent_registry::AgentDefinition,
) -> Result<(), String> {
    if mode == CONTEXT_ISOLATED || mode == CONTEXT_FORK {
        if def.kind == "plugin" && mode == CONTEXT_FORK {
            return Err(format!(
                "agent '{agent_name}' 是程序式定义（kind:plugin），没有子会话，不支持 contextMode=fork——请去掉 contextMode"
            ));
        }
        if !def.allows_context_mode(mode) {
            return Err(format!(
                "agent '{agent_name}' 未声明以 contextMode={mode} 派生的能力（allowedContextModes：{}）——改用 isolated，或换声明了该能力的 agent",
                def.allowed_context_modes.join("、")
            ));
        }
        return Ok(());
    }
    Err(format!(
        "contextMode「{mode}」不认识——只支持 isolated（缺省）与 fork"
    ))
}

/// 运行子代理（agents/execute 执行端的执行体；agent/invoke / 自愈 diagnose / task 工具
/// 调度层均经自路由到达此处）：解析与闸门 → 独立 sessionId（is_subagent + parent 边，
/// 经 session/new 建立）→ 同构 loop → 产出回流。始终返回 SubagentOutcome——失败分支
/// 同样带子会话 id。
pub async fn run_subagent(
    state: Arc<State>,
    parent: &SessionMeta,
    mut req: SpawnRequest,
    cancel: CancellationToken,
) -> SubagentOutcome {
    // 并发槽位等待可取消（内部计划 §8 P1：acquire 不可取消——permit 到手后
    // 仍会建子会话、跑完整 turn）。等待中被取消：不占槽、不建子会话、不落 subagentSpawn。
    // permit 获取点保持唯一（agents/* handler 不得再 acquire，否则并发上限静默减半）
    let _permit = tokio::select! {
        biased;
        _ = cancel.cancelled() => return SubagentOutcome::cancelled(None),
        permit = SUBAGENT_SEM.acquire() => match permit {
            Ok(p) => p,
            Err(_) => return SubagentOutcome::spawn_failed("子代理并发槽位不可用（Semaphore 已关闭）").with_agent(&req.agent),
        },
    };
    // 解析与派生闸门前置（建子会话之前——失败不留孤儿子会话/虚假 spawn 边）：
    // M1 定义驱动（手册/白名单/审批/loop 参数全部来自定义）；visibility 闸门
    // （开放问题 4 前半收口）——仅 spawned 级定义可被派生。
    // 工作会话模式：会话根感知解析（项目域 .water/agents——子代理同样可项目自定义）
    let definition = match crate::core::agent_registry::resolve_for_root(&state, &req.agent, &parent.root_path) {
        Some(d) => d,
        None => return SubagentOutcome::spawn_failed(format!("agent '{}' 无在册定义（agent/list 可查）", req.agent)).with_agent(&req.agent),
    };
    if let Err(e) = ensure_spawnable(&req.agent, &definition, &state) {
        return SubagentOutcome::spawn_failed(e).with_agent(&req.agent);
    }
    // 此后的记录一律用规范定义名（短名优先）：调用方给短名或全 id 都行，派生记录 kind、子会话
    // 标题、事件与后台表不随之漂移（上面的拒绝消息回显调用方的原样名字）
    req.agent = crate::core::agent_registry::canonical_spawn_name(&state, &req.agent);
    // 派生上下文模式闸门（M2）：能力由定义声明——未声明 / 未知模式 / kind:plugin 请求
    // fork 都在建子会话之前拒绝
    if let Err(e) = check_context_mode(&req.context_mode, &req.agent, &definition) {
        return SubagentOutcome::spawn_failed(e).with_agent(&req.agent);
    }
    // kind:plugin（M4 波次二）：程序式 agent——委托贡献者 agents/execute 回调执行
    //（贡献者自带循环；本侧只做 spawn/done 记账与结果回流，
    // 不建子会话——插件不写 water 账本）。json/plugin 的区分只在执行端这一处：
    // 调度层恒调 #water-agent 的 agents/*，不感知 kind（内部计划 §3.2）
    if definition.kind == "plugin" {
        return run_plugin_agent(state, parent, &req, definition, cancel).await;
    }
    // 建会话前的取消拦截：permit 到手与真正建档之间取消仍可能到达——已取消则不建
    // 子会话、不落 subagentSpawn（prepare_spawn 首行同款防线；此处先行判别以保证
    // 终态词表是 user_cancel 而非 spawn_failed）
    if cancel.is_cancelled() {
        return SubagentOutcome::cancelled(None);
    }
    // 派生准备：任务书渲染校验 → 取父会话真实 meta → 建子会话。失败都发生在建会话之前
    let prepared = match prepare_spawn(&state, parent, &req, &cancel).await {
        Ok(p) => p,
        Err(e) => return SubagentOutcome::spawn_failed(e).with_agent(&req.agent),
    };
    execute_spawned(state, parent, &req, prepared, definition, cancel).await
}

/// 派生准备（到建子会话为止）——run_subagent 的可测前半段：拦截出站帧即可验证
/// 建档载荷与目录 sidecar，不进 loop。
async fn prepare_spawn(
    state: &Arc<State>,
    parent: &SessionMeta,
    req: &SpawnRequest,
    cancel: &CancellationToken,
) -> Result<PreparedSpawn, String> {
    // 取消防线（内部计划 §4.2 步骤 2）：已取消则不建子会话、不落 subagentSpawn。
    // （run_subagent 在此前已先行判别并回 user_cancel；这里是同一条防线的第二道，
    // 保证本函数被直调时同样不会为已取消的任务建档）
    if cancel.is_cancelled() {
        return Err("子代理已随主任务取消。".into());
    }
    // 任务书长度上限最先把关——在任何 RPC 之前（agent/invoke 路径不经工具入口的把关）；
    // 渲染放到建会话之后：fork 的首条消息形态取决于是否真有历史被复制
    //（无历史时与 isolated 逐字一致）
    req.brief.body()?;
    // 父会话真实 meta（durable 在 #water-session——task 工具路径构造的瞬态父会话
    // 对象附加目录恒为空）：附加目录取它；父会话在 session 侧不存在则任务书不带指针
    let mut additional_roots = parent.additional_roots.clone();
    let mut parent_session: Option<String> = req.parent_session.clone().filter(|s| !s.is_empty());
    if let Some(sid) = parent_session.as_deref() {
        match ledger_client::get_session_meta(state, sid).await {
            Ok(Some(meta)) => additional_roots = ledger_client::additional_roots_of(&meta),
            Ok(None) => parent_session = None,
            Err(e) => tracing::warn!(
                "父会话 meta 读取失败（session/get {sid}）：{e}——附加目录沿用调用方给的值"
            ),
        }
    }
    let title = subagent_title(&req.agent, &req.brief.task);
    // posture 随档写入：执行链查档制下子代理审批矩阵跟父会话（fullAccess 主会话
    // 派发的子代理不再默认 Agent 出卡空转 300s）。model 随档：M3 续作按档还原
    //（此前档上是全局默认，与实际执行用的模型不符）
    let model = subagent_model(state, &parent.model);
    // 按派生上下文模式选会话形态（M2）：isolated = 新空会话；fork = 父会话已完成 turn
    // 的快照会话——须有在档的真实父会话（瞬态父会话没有可复制的历史）
    let fork = req.context_mode == CONTEXT_FORK;
    if fork && parent_session.is_none() {
        return Err("contextMode=fork 需要父会话在档（session 侧存在）——当前父会话没有可复制的历史，请去掉 contextMode".into());
    }
    let (sub_sid, source_turn_id) = if fork {
        let (sid, edge) = ledger_client::fork_subagent_session(
            state, parent_session.as_deref().unwrap_or_default(), &title, &model,
        ).await?;
        // 根/附加目录/姿态继承父会话在 session 侧的真实 meta；内存 meta 的附加目录
        // 即上方回读的父会话真实值（同一份 meta）
        (sid, edge)
    } else {
        let sid = ledger_client::new_subagent_session(
            state, &parent.root_path, &parent.session_id, &title, &parent.posture, &model, &additional_roots,
        ).await?;
        (sid, None)
    };
    // fork 且确有历史被复制 → 接缝声明（复制来的是父级口吻的完整往来）；其余与 isolated 同
    let prompt = match (fork, source_turn_id.as_deref()) {
        (true, Some(_)) => req.brief.render_forked(parent_session.as_deref())?,
        _ => req.brief.render(parent_session.as_deref())?,
    };
    let meta = SessionMeta {
        session_id: sub_sid.clone(),
        root_path: parent.root_path.clone(),
        additional_roots: additional_roots.clone(),
        title,
        posture: parent.posture,
        model,
        created_at: chrono::Utc::now().timestamp(),
        last_active_at: chrono::Utc::now().timestamp(),
        state: "active".into(),
        is_subagent: true,
        parent_id: Some(parent.session_id.clone()),
        agent_target: format!("water-agent:{}", req.agent),
    };
    state.sessions.insert(sub_sid.clone(), Arc::new(crate::core::agent_loop::SessionHandle::new(parent.posture)));
    // 附加目录 sidecar：agent:identity 段 render 回调按会话 id 查——此前只有
    // agent/turn/start 为主会话登记，子会话从未登记，子代理一直拿不到附加目录
    state.session_dirs.insert(sub_sid.clone(), additional_roots);
    Ok(PreparedSpawn { sub_sid, meta, prompt, source_turn_id })
}

/// 执行已建好的子会话 turn（run_subagent 的后半段）：占用子会话 → 记 spawn 边 →
/// 同构 loop → 记 done 边 → 产出回流。执行体与续作共用（run_child_turn）
async fn execute_spawned(
    state: Arc<State>,
    parent: &SessionMeta,
    req: &SpawnRequest,
    prepared: PreparedSpawn,
    definition: crate::core::agent_registry::AgentDefinition,
    cancel: CancellationToken,
) -> SubagentOutcome {
    let PreparedSpawn { sub_sid, meta, prompt, source_turn_id } = prepared;
    // 占用：句柄由 prepare_spawn 刚插入（busy=false），必成；失败即框架级不变量被破
    let handle = state
        .sessions
        .entry(sub_sid.clone())
        .or_insert_with(|| Arc::new(crate::core::agent_loop::SessionHandle::new(meta.posture)))
        .clone();
    let Some(claim) = ChildClaim::acquire(handle) else {
        return SubagentOutcome::spawn_failed(format!("子会话 {sub_sid} 占用失败（新建子会话即忙）"));
    };
    run_child_turn(
        state,
        parent,
        ChildRun {
            sub_sid,
            meta,
            agent_name: req.agent.clone(),
            task: req.brief.task.clone(),
            prompt,
            turn_id: subagent_turn_id(),
            resume: false,
            context_mode: req.context_mode.clone(),
            source_turn_id,
            claim,
        },
        &req.parent_turn_id,
        req.task_ref.as_ref(),
        definition,
        cancel,
    )
    .await
}

/// 一次子会话运行（首跑与续作共用）：记起跑边 → 同构 loop → 记 done 边 → 产出回流。
/// 占用守卫随 ChildRun 持有到函数返回（panic 亦释放）
#[allow(clippy::too_many_arguments)]
async fn run_child_turn(
    state: Arc<State>,
    parent: &SessionMeta,
    run: ChildRun,
    parent_turn_id: &str,
    task_ref: Option<&TaskRef>,
    definition: crate::core::agent_registry::AgentDefinition,
    cancel: CancellationToken,
) -> SubagentOutcome {
    let ChildRun { sub_sid, meta, agent_name, task, prompt, turn_id, resume, context_mode, source_turn_id, claim: _claim } = run;
    // 执行轨记起跑边（设计 §6.3）：首跑 subagentSpawn / 续作 subagentResume
    let started_ts = chrono::Utc::now().timestamp_millis();
    let edge = if resume {
        resume_op(parent_turn_id, &sub_sid, &agent_name, &task, task_ref, started_ts)
    } else {
        let mut op = spawn_op(parent_turn_id, Some(&sub_sid), &agent_name, &task, task_ref, started_ts);
        put_context(&mut op, &context_mode, source_turn_id.as_deref());
        op
    };
    ledger_client::append(&state, &parent.session_id, &[], &[edge]).await.ok();
    // 子代理会话开始通知（前端 agent graph 可感知，P1 UI）——未公开的设计文档 §7 经
    // session/publish 按父会话路由，载荷携子会话 id（routeSessionId 不混用）
    let started = if resume {
        resumed_event(&sub_sid, &parent.session_id, &agent_name, &task, task_ref)
    } else {
        let mut ev = spawned_event(&sub_sid, &parent.session_id, &agent_name, &task, task_ref);
        put_context(&mut ev, &context_mode, source_turn_id.as_deref());
        ev
    };
    crate::notify::publish_session_event(&state, &parent.session_id, started).await;

    // 同构 loop（解析与 kind:plugin 分派已前移至建子会话/占用之前；任务书已渲染）
    // turn 注册（2026-11-16 21.7 事故修复）：子代理 turn 须进 state.turns——
    // water-session periodic-reconcile 僵尸核实经 agent/turn/status 探测，
    // 未注册答 unknown → turn 被按 agentLost 误关 → apply_append 的 assistant
    // busy 校验整批拒绝 → 子会话消息轨零 assistant、回流恒「（子代理未产出
    // 文本）」。turnId 唯一化：纯毫秒取模在同毫秒并行派发会碰撞（同事故三路
    // 并行实证 t-sub-812296678 三者同 id）
    state.turn_register(&sub_sid, &turn_id, None);
    let outcome = crate::core::agent_loop::run_turn_subagent(
        state.clone(), meta.clone(), prompt, turn_id.clone(),
        definition, cancel,
    ).await;
    // 终态回填（幂等）：loop 内已自落 turnEnd op，此处回填注册表——对账探测
    //（Terminal）按原 stopReason 关账不误判
    state.turn_finish(&turn_id, &outcome.stop_reason, outcome.usage.clone());

    // 产出回流：取消息轨里**本次 turn**最后一条 assistant 文本。待确认（needs_input）
    // 时模型以工具调用结束、无末条文本——回流取请求摘要（执行端已校验非空）；
    // 结构化问题随 subagentDone op/事件落出（前端冷刷新对账可读，§6.3）
    let lines = ledger_client::get_messages(&state, &sub_sid).await;
    let needs_input = outcome.needs_input.clone().filter(|_| outcome.stop_reason == "needs_input");
    let question = needs_input
        .as_ref()
        .and_then(|n| n.get("question"))
        .filter(|q| q.is_object())
        .cloned();
    let output = needs_input
        .as_ref()
        .and_then(|n| n["summary"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .unwrap_or_else(|| {
            last_assistant_text_of_turn(&lines, &turn_id)
                .unwrap_or_else(|| "（子代理未产出文本）".to_string())
        });

    let sub_outcome = outcome_of(&outcome.stop_reason);
    let mut done = done_op(parent_turn_id, Some(&sub_sid), sub_outcome, task_ref,
        chrono::Utc::now().timestamp_millis());
    done["stopReason"] = json!(outcome.stop_reason);
    if let Some(q) = &question {
        done["question"] = q.clone();
    }
    if resume { done["resume"] = json!(true); }
    ledger_client::append(&state, &parent.session_id, &[], &[done]).await.ok();
    let mut ev = done_event(&sub_sid, &parent.session_id, sub_outcome, task_ref);
    ev["stopReason"] = json!(outcome.stop_reason);
    if let Some(q) = &question {
        ev["question"] = q.clone();
    }
    if resume { ev["resume"] = json!(true); }
    crate::notify::publish_session_event(&state, &parent.session_id, ev).await;

    envelope(&outcome.stop_reason, &output, sub_sid, &agent_name, &context_mode, source_turn_id, question)
}

/// 本次 turn 的末条非空 assistant 文本。续作时消息轨里有上一轮的报告——不按
/// turnId 过滤会把上一轮的产出当成本次结果；首跑时消息轨只有本次 turn，与
///「取末条 assistant」等价
fn last_assistant_text_of_turn(lines: &[MessageLine], turn_id: &str) -> Option<String> {
    lines.iter().rev().find_map(|l| match l {
        MessageLine::Assistant { content, turn_id: t, .. } if t == turn_id => {
            content.iter().find_map(|b| match b {
                ContentBlock::Text { text } if !text.trim().is_empty() => Some(text.clone()),
                _ => None,
            })
        }
        _ => None,
    })
}

/// 续作（agents/send 执行端的执行体；task_resume 调度层经自路由到达此处）：
/// 校验 → 原子占用 → 在已有子会话追加新任务 → 同构 loop → 产出回流。子会话保留全部
/// 历史（上次任务、工具结果、报告）——带反馈返工不必新开会话重新调查。
/// 校验未过或占用失败 → Err(ResumeReject)（agents/send 据此回子代理协议错误码）；
/// 运行期失败（取消 / loop 异常终态）仍以 SubagentOutcome 返回（未占用、消息轨不变）
pub async fn resume_subagent(
    state: Arc<State>,
    parent: &SessionMeta,
    req: ResumeRequest,
    cancel: CancellationToken,
) -> Result<SubagentOutcome, ResumeReject> {
    // 并发槽位等待可取消（内部计划 §8 P1，与 run_subagent 同款）：biased 保证
    // 取消臂在双就绪时确定性胜出，等待中被取消则不占用、不发 session/get、不建 turn。
    // permit 获取点保持唯一
    let _permit = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Ok(SubagentOutcome::cancelled(Some(req.sub_session.trim()))),
        permit = SUBAGENT_SEM.acquire() => match permit {
            Ok(p) => p,
            Err(_) => return Ok(SubagentOutcome::resume_failed("子代理并发槽位不可用（Semaphore 已关闭）", req.sub_session.trim())),
        },
    };
    if cancel.is_cancelled() {
        return Ok(SubagentOutcome::cancelled(Some(req.sub_session.trim())));
    }
    let prepared = prepare_resume(&state, parent, &req).await?;
    if cancel.is_cancelled() {
        return Ok(SubagentOutcome::cancelled(Some(prepared.meta.session_id.as_str())));
    }
    let PreparedResume { claim, meta, definition, kind, context_mode, source_turn_id, prompt } = prepared;
    Ok(run_child_turn(
        state,
        parent,
        ChildRun {
            sub_sid: meta.session_id.clone(),
            meta,
            agent_name: kind,
            task: req.task.clone(),
            prompt,
            turn_id: subagent_turn_id(),
            resume: true,
            context_mode,
            source_turn_id,
            claim,
        },
        &req.parent_turn_id,
        req.task_ref.as_ref(),
        definition,
        cancel,
    )
    .await)
}

/// 续作准备（校验、定义回查、模型、占用）——resume_subagent 的可测前半段：拦截
/// 出站帧即可穷举校验矩阵，不进 loop。占用是最后一步：此前的拒绝都无需释放。
/// 每类拒绝带结构化 kind（ResumeReject → 子代理协议错误码），消息文本逐字保持
/// 进程内直调时代的原样——调度层按码前缀还原后回喂模型
async fn prepare_resume(
    state: &Arc<State>,
    parent: &SessionMeta,
    req: &ResumeRequest,
) -> Result<PreparedResume, ResumeReject> {
    let sub_sid = req.sub_session.trim();
    if sub_sid.is_empty() {
        return Err(ResumeReject::MissingParam("缺少 sessionId 参数（要续作的子会话 id——见 task 结果尾注「子会话：」一行）。".into()));
    }
    // 目标子会话在档事实（归属/工作区/执行状态）。读不到≠不存在：不当成不存在
    let child = ledger_client::get_session_meta(state, sub_sid)
        .await
        .map_err(|e| ResumeReject::Transient(format!("子会话 {sub_sid} 信息读取失败（{e}）——稍后重试")))?
        .ok_or_else(|| ResumeReject::NotFound(format!("子会话不存在或已被删除：{sub_sid}")))?;
    check_child_meta(parent, sub_sid, &child)?;
    // 定义还原：父会话执行轨的派生记录（M1：agentTarget 不随档，一律回查；续作
    // 自己写 subagentResume 边，再次续作同一条路径）。读不到≠无记录
    let spawn_ops = ledger_client::get_trace_ops(state, &parent.session_id, &["subagentSpawn", "subagentResume"])
        .await
        .map_err(|e| ResumeReject::Transient(format!("父会话派生记录读取失败（{e}）——无法确定子会话 {sub_sid} 的定义，稍后重试")))?;
    let (kind, context_mode, source_turn_id) = spawn_record_of(&spawn_ops, sub_sid)
        .ok_or_else(|| ResumeReject::NotResumable(format!(
            "子会话 {sub_sid} 没有派生记录（父会话执行轨无对应的 subagentSpawn/subagentResume op），无法确定续作定义。"
        )))?;
    let definition = crate::core::agent_registry::resolve_for_root(state, kind, &parent.root_path)
        .ok_or_else(|| ResumeReject::NotResumable(format!("子会话 {sub_sid} 派生时的 agent 定义「{kind}」已不在册，不能续作。")))?;
    ensure_spawnable(kind, &definition, state)
        .map_err(|e| ResumeReject::NotResumable(format!("子会话 {sub_sid} 不能续作：{e}")))?;
    if definition.kind == "plugin" {
        return Err(ResumeReject::NotResumable(format!("子会话 {sub_sid} 对应的 agent「{kind}」现为程序式定义（kind:plugin），不支持续作。")));
    }
    // 续作自己写的起跑边用规范定义名：旧派生记录里的全 id 自此归一（上面的拒绝消息回显记录原样）
    let kind = crate::core::agent_registry::canonical_spawn_name(state, kind);
    // 新任务消息（父会话指针已在首条消息里，不重复；长度上限由入口把关，此处兜底）
    let prompt = TaskBrief::task_only(&req.task).render(None).map_err(ResumeReject::Render)?;
    let posture: Posture = serde_json::from_value(child["posture"].clone()).unwrap_or(parent.posture);
    // 模型：M1 起建档的子会话档上即实际执行模型；M1 之前建档的档上是全局默认
    //（不可信）——按槽位链重算
    let first_message = ledger_client::first_message_text(state, sub_sid).await;
    let model = resume_model(state, &child, first_message.as_deref(), &parent.model);
    let additional_roots = ledger_client::additional_roots_of(&child);
    // 原子占用（最后一步）：子会话的 turnStart 经 session/append 落账、session 侧对它
    // 没有 busy 守卫，「先查 idle、再追加」两步之间若另有续作进入，两个 turn 会交错
    // 写同一子会话——占用在进程内完成，成功后才写新任务与 turnStart
    let handle = state
        .sessions
        .entry(sub_sid.to_string())
        .or_insert_with(|| Arc::new(crate::core::agent_loop::SessionHandle::new(posture)))
        .clone();
    let claim = ChildClaim::acquire(handle)
        .ok_or_else(|| ResumeReject::Busy(format!("子会话 {sub_sid} 仍在执行，等它结束后续作。")))?;
    // 生效 posture 与档对齐（dispatch_tool 活读源；重启后新建句柄/用户改过档都覆盖）
    *claim.handle.posture.write().unwrap() = posture;
    // 附加目录 sidecar：identity 段 render 回调按会话 id 查（进程内态，重启即空）
    state.session_dirs.insert(sub_sid.to_string(), additional_roots.clone());
    let now = chrono::Utc::now().timestamp();
    let meta = SessionMeta {
        session_id: sub_sid.to_string(),
        root_path: child["rootPath"].as_str().unwrap_or("").to_string(),
        additional_roots,
        title: child["title"].as_str().unwrap_or("").to_string(),
        posture,
        model,
        created_at: now,
        last_active_at: now,
        state: "active".into(),
        is_subagent: true,
        parent_id: Some(parent.session_id.clone()),
        agent_target: format!("water-agent:{kind}"),
    };
    Ok(PreparedResume {
        claim, meta, definition, kind: kind.to_string(),
        context_mode: context_mode.to_string(),
        source_turn_id: source_turn_id.map(String::from),
        prompt,
    })
}

/// 续作归属与状态校验（纯函数）：只认本会话的直接子会话、同一工作区、已结束。
/// 工作区逐字比较——父会话根与子会话根出自同一份会话档，不引入归一化等便利规则。
/// 拒绝按 ResumeReject 分类（归属类 -32201 / 忙碌 -32202 / 档态不可续作 -32203）
fn check_child_meta(
    parent: &SessionMeta,
    sub_sid: &str,
    child: &Value,
) -> Result<(), ResumeReject> {
    if child["isSubagent"].as_bool() != Some(true) {
        return Err(ResumeReject::AccessDenied(format!(
            "会话 {sub_sid} 不是子会话——只能续作本会话派生的子会话。"
        )));
    }
    match child["parentId"].as_str() {
        Some(p) if p == parent.session_id => {}
        Some(p) => return Err(ResumeReject::AccessDenied(format!("子会话 {sub_sid} 属于父会话 {p}，不能从当前会话续作。"))),
        None => return Err(ResumeReject::AccessDenied(format!("子会话 {sub_sid} 没有父会话记录，不能续作。"))),
    }
    let child_root = child["rootPath"].as_str().unwrap_or("");
    if child_root != parent.root_path {
        return Err(ResumeReject::AccessDenied(format!(
            "子会话 {sub_sid} 的工作区（{child_root:?}）与当前会话（{:?}）不一致，不能续作。",
            parent.root_path
        )));
    }
    match child["state"].as_str() {
        Some("active") | None => {}
        Some(s) => return Err(ResumeReject::NotResumable(format!("子会话 {sub_sid} 状态为 {s}，不能续作。"))),
    }
    match child["execution"]["status"].as_str() {
        Some("idle") => Ok(()),
        // 含重启后对账尚未关账的残留 turn（session 侧仍 running）——关账前一律拒绝
        Some("running") => Err(ResumeReject::Busy(format!("子会话 {sub_sid} 仍在执行，等它结束后续作。"))),
        other => Err(ResumeReject::NotResumable(format!("子会话 {sub_sid} 执行状态未知（{other:?}），不能续作。"))),
    }
}

/// 派生记录（父会话执行轨中该子会话的起跑边）：定义名取最后一条起跑边的 kind；来源
/// 上下文模式与 fork 快照边界只记在首跑的 subagentSpawn 边上（M3 的续作边不带）。
/// M2 之前的记录没有 contextMode/sourceTurnId——按 isolated / None
fn spawn_record_of<'a>(spawn_ops: &'a [Value], sub_sid: &str) -> Option<(&'a str, &'static str, Option<&'a str>)> {
    let of_sub = |op: &Value| op["subSessionId"].as_str() == Some(sub_sid);
    let last = spawn_ops.iter().rev().find(|op| of_sub(op))?;
    let kind = last["kind"].as_str().filter(|k| !k.is_empty())?;
    let spawn = spawn_ops.iter().find(|op| of_sub(op) && op["op"] == "subagentSpawn");
    let mode = spawn
        .map(|op| if op["contextMode"] == CONTEXT_FORK { CONTEXT_FORK } else { CONTEXT_ISOLATED })
        .unwrap_or(CONTEXT_ISOLATED);
    let source_turn_id = spawn.and_then(|op| op["sourceTurnId"].as_str()).filter(|t| !t.is_empty());
    Some((kind, mode, source_turn_id))
}

/// 续作模型。M1 起建档的子会话：档上 model 即派生时的实际执行模型（随档写入）。
/// M1 之前建档的：档上是全局默认、不可信——按派生时的槽位链重算（subagentModel
/// 配置，缺省父会话模型）。年代判别依据只有一个可用事实：任务书首行是否带父会话
/// 指针（M1 引入，此前首条消息恒为「# 任务」开头）；首条消息读不到时同样按不可信处理
fn resume_model(state: &Arc<State>, child: &Value, first_message: Option<&str>, parent_model: &str) -> String {
    let recorded = child["model"].as_str().unwrap_or("");
    let trusted = first_message.map(TaskBrief::has_parent_pointer).unwrap_or(false);
    if trusted && !recorded.is_empty() {
        recorded.to_string()
    } else {
        subagent_model(state, parent_model)
    }
}

/// 测试脚本：续作从校验到子会话循环入口沿途各 RPC 的回执（档=已结束、派生记录在、
/// 首条消息带指针、工具表为空、模型信息不可得回落全局窗口）。未预期的 RPC 直接 panic
#[cfg(test)]
pub(crate) fn resume_script_reply(target: &str, method: &str, p: &Value) -> Result<Value, String> {
    match (target, method) {
        ("#water-session", "session/get") => Ok(json!({"session": {
            "sessionId": "sub-1", "rootPath": "D:/p", "title": "explore: 摸底", "posture": "fullAccess",
            "model": "mock/child", "isSubagent": true, "parentId": "s1", "state": "active",
            "execution": { "status": "idle" },
        }})),
        ("#water-session", "session/getEntries") if p["rail"] == "trace" => Ok(json!({"entries": [
            {"op":"subagentSpawn","subSessionId":"sub-1","kind":"explore","ts":1},
        ]})),
        // 首条消息（limit=1）
        ("#water-session", "session/getEntries") if p["limit"] == 1 => Ok(json!({"entries": [
            {"type":"user","text":"父会话：s1\n\n# 任务\n摸底","ts":1,"seq":1},
        ]})),
        // 末条 assistant 提取（全量读）：子代理未产出
        ("#water-session", "session/getEntries") => Ok(json!({"entries": []})),
        ("#water-session", "session/append") => Ok(json!({"fromSeq": 1, "toSeq": 1})),
        ("#water-tools", "tools/list") => Ok(json!({"tools": [], "registryVersion": 0})),
        ("#water-llm", "llm/model/info") => Err("-32601: method not found".into()),
        // 首跑派生（isolated 建空会话 / fork 派生快照会话）：子会话 id 恒 sub-1，
        // fork 有一段已完成的历史（快照边界 p-turn-1）
        ("#water-session", "session/new") => Ok(json!({"sessionId": "sub-1"})),
        ("#water-session", "session/fork") => Ok(json!({"newSessionId": "sub-1", "copiedMessages": 3, "sourceTurnId": "p-turn-1"})),
        other => panic!("未预期的 RPC：{other:?} {p}"),
    }
}

/// 子会话 turn 的终态 → SubagentOutcome：end_turn/max_turns 为成功（failed=false），
/// needs_input 为待确认（failed=false、question 有值——终态但可续跑），其余失败但保留
/// sub_session_id——被中断的子任务可续作，回流尾注带得出子会话 id。
/// context_mode 进尾注「上下文：」（首跑=本次派发模式；续作=子会话的来源模式）；
/// source_turn_id 只进结构化 meta（快照边界对模型无用，不占语料）
fn envelope(
    stop_reason: &str, output: &str, sub_sid: String, agent_name: &str,
    context_mode: &str, source_turn_id: Option<String>, question: Option<Value>,
) -> SubagentOutcome {
    let (text, failed) = match result_envelope(stop_reason, output) {
        Ok(t) => (t, false),
        Err(e) => (e, true),
    };
    SubagentOutcome {
        output: text,
        stop_reason: stop_reason.to_string(),
        sub_session_id: Some(sub_sid),
        failed,
        context_mode: context_mode.to_string(),
        source_turn_id,
        agent: agent_name.to_string(),
        // question 只在 needs_input 终态生效（防御：其他终态不携带待确认负载）
        question: question.filter(|_| stop_reason == "needs_input"),
    }
}

/// 产出回流分流（stop_reason → Result）：end_turn 原样（截断回流）；
/// max_turns 仍 Ok 但头部补截断提示——主 agent 区分「正常完成」与「轮次上限
/// 掐断的半成品」，不把不完整报告当完成验收；needs_input 仍 Ok（output=请求摘要，
/// question 另行随行——不进「异常终止」分支）；user_cancel/其余（oscillation/
/// error）走 Err 语义不变。
fn result_envelope(stop_reason: &str, output: &str) -> Result<String, String> {
    match stop_reason {
        "end_turn" | "needs_input" => Ok(truncate_result(output)),
        "max_turns" => Ok(format!("[子代理达到轮次上限被截断，以下报告可能不完整]\n{}", truncate_result(output))),
        "user_cancel" => Err("子代理已随主任务取消。".into()),
        other => Err(format!("子代理异常终止（{other}）。产出（若有）：\n{}", truncate_result(output))),
    }
}

/// 子代理模型槽位（agent-config.json subagentModel 覆盖，默认继承主会话；
/// 读取收口 State::aux_model_slot——D12 视觉转述的选择序第一优先同键）
fn subagent_model(state: &Arc<State>, parent_model: &str) -> String {
    state.aux_model_slot().unwrap_or_else(|| parent_model.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 测试态 State（保留出站通道接收端——拦截 agent → session RPC / 事件帧）
    fn test_state(tag: &str) -> (Arc<State>, tokio::sync::mpsc::Receiver<melon_protocol::Frame>) {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let st = Arc::new(State {
            agents: dashmap::DashMap::new(),
            rpc: crate::rpc::new_rpc(tx.clone()), tx, llm_streams: dashmap::DashMap::new(),
            tool_calls: dashmap::DashMap::new(), pending_writes: dashmap::DashMap::new(), builds: dashmap::DashMap::new(),
            sessions: dashmap::DashMap::new(), task_routes: dashmap::DashMap::new(), task_cancels: dashmap::DashMap::new(), session_dirs: dashmap::DashMap::new(),
            turns: dashmap::DashMap::new(), turns_by_call: dashmap::DashMap::new(),
            todos: dashmap::DashMap::new(), background_tasks: dashmap::DashMap::new(),
            data_dir: std::env::temp_dir().join(format!("water-agent-subagent-tests-{tag}-{}", std::process::id())),
        });
        (st, rx)
    }

    #[test]
    fn subagent_title_cross_end_contract() {
        // 跨端契约锚点：前端 waterSubagents.ts subagentTitleOf（`${kind}: ${Array.from(task)
        // .slice(0, 40).join('')}`）按同口径重算子会话标题关联派发卡——改格式必须两端同步
        assert_eq!(subagent_title("explore", "探索 A 模块"), "explore: 探索 A 模块");
        // 40 字符截断按 char（码点）：多字节 / 代理对字符不按字节、不按 UTF-16 单元
        let t = subagent_title("explore", &"😀".repeat(45));
        assert!(t.starts_with("explore: "));
        assert_eq!(t["explore: ".len()..].chars().count(), 40);
        assert_eq!(subagent_title("review", &"字".repeat(40)), format!("review: {}", "字".repeat(40)));
        assert_eq!(subagent_title("review", &"x".repeat(41)), format!("review: {}", "x".repeat(40)));
        // trim 口径：task 先 trim 再截断（task_exec 取 args.task 即 trim，前端 dispatch 同
        // trim 后再 subagentTitleOf）——前导空白不占 40 字符名额
        let raw = format!("  {}  ", "y".repeat(45));
        assert_eq!(subagent_title("explore", raw.trim()), format!("explore: {}", "y".repeat(40)));
        // 标题函数本身不 trim/不归一：内部空白原样（前端 normTitle 只在比较时归一）
        assert_eq!(subagent_title("explore", "a  b"), "explore: a  b");
    }

    #[test]
    fn outcome_caliber_matches_result_envelope() {
        // subagentDone/op 的 outcome 与回流分流（Ok=done/Err=failed）同口径：
        // end_turn/max_turns=done，其余 failed（前端 spawnOutcome 同）
        for reason in ["end_turn", "max_turns", "user_cancel", "oscillation", "error", ""] {
            let expect = if result_envelope(reason, "x").is_ok() { "done" } else { "failed" };
            assert_eq!(outcome_of(reason), expect, "{reason}");
        }
        assert_eq!(outcome_of("end_turn"), "done");
        assert_eq!(outcome_of("max_turns"), "done");
        assert_eq!(outcome_of("user_cancel"), "failed");
        // needs_input 是 Ok（非失败）但 outcome 词表独立——终态但可续跑（§6.1）
        assert!(result_envelope("needs_input", "需要确认方案").is_ok(), "待确认不进「异常终止」分支");
        assert_eq!(outcome_of("needs_input"), "needs_input");
    }

    #[test]
    fn spawn_done_event_payload_anchors() {
        // 事件载荷字段锚点：subagentSpawned 带 task 全文 + taskRef；subagentDone 带
        // parentId + outcome + taskRef；taskRef 有则填（None 不出键，内层同理）
        let r = TaskRef { call_id: Some("wa-s1-tu1".into()), task_id: Some("bg-1a2b3c4d".into()) };
        let long_task = "探".repeat(60);
        let ev = spawned_event("sub-1", "s1", "explore", &long_task, Some(&r));
        assert_eq!(ev["sessionId"], "sub-1");
        assert_eq!(ev["kind"], "subagentSpawned");
        assert_eq!(ev["parentId"], "s1");
        assert_eq!(ev["subagentKind"], "explore");
        assert_eq!(ev["task"], json!(long_task), "task 全文（不截断）");
        assert_eq!(ev["taskRef"], json!({"callId": "wa-s1-tu1", "taskId": "bg-1a2b3c4d"}));

        let done = done_event("sub-1", "s1", "done", Some(&r));
        assert_eq!(done["kind"], "subagentDone");
        assert_eq!(done["parentId"], "s1");
        assert_eq!(done["outcome"], "done");
        assert_eq!(done["taskRef"]["taskId"], "bg-1a2b3c4d");

        // 同步派发：仅 callId；自愈/invoke：无 taskRef 键
        let sync_ref = TaskRef { call_id: Some("wa-s1-tu2".into()), task_id: None };
        assert_eq!(spawned_event("sub-2", "s1", "explore", "t", Some(&sync_ref))["taskRef"],
            json!({"callId": "wa-s1-tu2"}));
        assert!(spawned_event("sub-3", "s1", "diagnose", "t", None).get("taskRef").is_none());
        assert!(done_event("sub-3", "s1", "failed", None).get("taskRef").is_none());
    }

    #[test]
    fn spawn_done_op_carry_ref_ids() {
        // 账本 op（对账持久层）：subagentSpawn 补 callId/taskId；subagentDone 补
        // callId/taskId/outcome；有则填，kind:plugin subSessionId=null
        let r = TaskRef { call_id: Some("wa-s1-tu1".into()), task_id: Some("bg-1".into()) };
        let op = spawn_op("t1", Some("sub-1"), "explore", "任务", Some(&r), 7);
        assert_eq!(op, json!({
            "op": "subagentSpawn", "turnId": "t1", "subSessionId": "sub-1",
            "kind": "explore", "task": "任务", "ts": 7, "callId": "wa-s1-tu1", "taskId": "bg-1",
        }));
        let op = done_op("t1", Some("sub-1"), "failed", Some(&r), 8);
        assert_eq!(op, json!({
            "op": "subagentDone", "turnId": "t1", "subSessionId": "sub-1",
            "outcome": "failed", "ts": 8, "callId": "wa-s1-tu1", "taskId": "bg-1",
        }));
        let op = spawn_op("t1", None, "diagnose", "任务", None, 9);
        assert!(op["subSessionId"].is_null());
        assert!(op.get("callId").is_none() && op.get("taskId").is_none());
    }

    /// 拦截一帧出站消息（5s 超时）
    async fn next_frame(rx: &mut tokio::sync::mpsc::Receiver<melon_protocol::Frame>) -> melon_protocol::Frame {
        tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await.expect("等出站帧超时").expect("通道关闭")
    }

    /// 回执一条同步 RPC（target 断言），返回 (method, params)
    async fn reply_rpc(
        st: &Arc<State>,
        rx: &mut tokio::sync::mpsc::Receiver<melon_protocol::Frame>,
        target: &str,
        reply: Result<Value, String>,
    ) -> (String, Value) {
        let frame = next_frame(rx).await;
        assert_eq!(frame.header.target.as_deref(), Some(target));
        let melon_protocol::Message::Request(req) = melon_protocol::Message::from_bytes(&frame.body).unwrap()
            else { panic!("应是 Request") };
        let id = req.id.as_str().unwrap().to_string();
        assert!(st.rpc.reply_for_test(&id, reply).await, "应有待回执的调用");
        (req.method.clone(), req.params.clone())
    }

    /// 取一条 session/publish 通知（#water-session 出口；返回 routeSessionId 与内层 params）
    async fn next_session_event(rx: &mut tokio::sync::mpsc::Receiver<melon_protocol::Frame>) -> (String, Value) {
        let frame = next_frame(rx).await;
        assert_eq!(frame.header.target.as_deref(), Some("#water-session"));
        let melon_protocol::Message::Notification(n) = melon_protocol::Message::from_bytes(&frame.body).unwrap()
            else { panic!("应是 Notification") };
        assert_eq!(n.method, "session/publish");
        assert_eq!(n.params["method"], "water/onSessionEvent");
        let route = n.params["routeSessionId"].as_str().unwrap().to_string();
        (route, n.params["params"].clone())
    }

    #[tokio::test]
    async fn plugin_branch_structured_outcome_and_ref_wiring() {
        // run_subagent 全链路（kind:plugin 分支——不建子会话、不跑 loop，可完整拦截）：
        // task_ref 透传到 spawn/done op 与事件；Ok 结构化产出 sub_session_id=None、stop_reason=end_turn
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let st = Arc::new(State {
            agents: dashmap::DashMap::new(),
            rpc: crate::rpc::new_rpc(tx.clone()), tx, llm_streams: dashmap::DashMap::new(),
            tool_calls: dashmap::DashMap::new(), pending_writes: dashmap::DashMap::new(), builds: dashmap::DashMap::new(),
            sessions: dashmap::DashMap::new(), task_routes: dashmap::DashMap::new(), task_cancels: dashmap::DashMap::new(), session_dirs: dashmap::DashMap::new(),
            turns: dashmap::DashMap::new(), turns_by_call: dashmap::DashMap::new(),
            todos: dashmap::DashMap::new(), background_tasks: dashmap::DashMap::new(),
            data_dir: std::env::temp_dir(),
        });
        st.agents.insert("contrib:echo".into(), crate::core::agent_registry::AgentDefinition {
            kind: "plugin".into(), visibility: "spawned".into(), ..Default::default()
        });
        let parent = SessionMeta {
            session_id: "s1".into(), root_path: String::new(), additional_roots: Vec::new(),
            title: String::new(), posture: Posture::Agent, model: "mock/m".into(),
            created_at: 0, last_active_at: 0, state: "active".into(),
            is_subagent: false, parent_id: None, agent_target: "water-agent:code".into(),
        };
        let r = TaskRef { call_id: Some("wa-s1-tu1".into()), task_id: Some("bg-1".into()) };
        let s2 = st.clone();
        let h = tokio::spawn(async move {
            run_subagent(s2, &parent, SpawnRequest {
                parent_turn_id: "t1".into(),
                agent: "contrib:echo".into(),
                brief: TaskBrief::task_only("插件任务全文"),
                parent_session: None,
                context_mode: CONTEXT_ISOLATED.into(),
                task_ref: Some(r),
            }, CancellationToken::new()).await
        });

        let (m, p) = reply_rpc(&st, &mut rx, "#water-session", Ok(json!({"fromSeq": 1, "toSeq": 1}))).await;
        assert_eq!(m, "session/append");
        let op = &p["entries"][0]["event"];
        assert_eq!(op["op"], "subagentSpawn");
        assert_eq!((op["callId"].as_str(), op["taskId"].as_str()), (Some("wa-s1-tu1"), Some("bg-1")));
        assert_eq!(op["plugin"], "#contrib");
        let ev = next_session_event(&mut rx).await;
        assert_eq!(ev.0, "s1", "routeSessionId=父会话");
        assert_eq!(ev.1["kind"], "subagentSpawned");
        assert_eq!(ev.1["task"], "插件任务全文");
        assert_eq!(ev.1["taskRef"], json!({"callId": "wa-s1-tu1", "taskId": "bg-1"}));
        assert_eq!(ev.1["parentId"], "s1");

        let (m, p) = reply_rpc(&st, &mut rx, "#contrib", Ok(json!({"output": "插件产出"}))).await;
        assert_eq!(m, "agents/execute");
        assert_eq!(p["task"], "插件任务全文", "回调收到任务书（无 handoff 时即 task 原文）");

        let (_, p) = reply_rpc(&st, &mut rx, "#water-session", Ok(json!({"fromSeq": 2, "toSeq": 2}))).await;
        let op = &p["entries"][0]["event"];
        assert_eq!(op["op"], "subagentDone");
        assert_eq!(op["outcome"], "done");
        assert_eq!((op["callId"].as_str(), op["taskId"].as_str()), (Some("wa-s1-tu1"), Some("bg-1")));
        let ev = next_session_event(&mut rx).await;
        assert_eq!(ev.0, "s1", "routeSessionId=父会话");
        assert_eq!(ev.1["kind"], "subagentDone");
        assert_eq!(ev.1["parentId"], "s1");
        assert_eq!(ev.1["outcome"], "done");
        assert_eq!(ev.1["taskRef"]["taskId"], "bg-1");

        let out = h.await.unwrap();
        // 定义名入账用规范短名（短名能唯一回查到同一份定义——贡献者由 lookup_id 还原）
        assert_eq!(out, SubagentOutcome {
            output: "插件产出".into(), stop_reason: "end_turn".into(), sub_session_id: None,
            failed: false, context_mode: CONTEXT_ISOLATED.into(), source_turn_id: None,
            agent: "echo".into(), question: None,
        });
        assert_eq!(out.content(), "插件产出", "无子会话（kind:plugin）不接尾注");
    }

    /// 插件代理的待确认不压平成 done（内部计划 §4.2 契约：status=needs_input
    /// + question）：subagentDone op/事件 outcome=needs_input 且带 question；Outcome
    /// failed=false、stop_reason=needs_input。无子会话 → 无尾注无 meta，但正文前置标记
    /// + 问题块，下一步指引改为「重新派发」（插件代理无续作句柄）
    #[tokio::test]
    async fn plugin_agent_needs_input_is_not_flattened_to_done() {
        let (st, mut rx) = test_state("plugin-needs-input");
        st.agents.insert("contrib:echo".into(), fork_def("plugin", &["isolated"]));
        let parent = parent_for_fork("s1");
        let s2 = st.clone();
        let h = tokio::spawn(async move {
            run_subagent(s2, &parent, SpawnRequest {
                parent_turn_id: "t1".into(),
                agent: "contrib:echo".into(),
                brief: TaskBrief::task_only("插件任务全文"),
                parent_session: None,
                context_mode: CONTEXT_ISOLATED.into(),
                task_ref: None,
            }, CancellationToken::new()).await
        });
        let question = json!({"kind": "confirm", "title": "继续？"});
        let (_, p) = reply_rpc(&st, &mut rx, "#water-session", Ok(json!({"fromSeq": 1, "toSeq": 1}))).await;
        assert_eq!(p["entries"][0]["event"]["op"], "subagentSpawn");
        assert_eq!(next_session_event(&mut rx).await.1["kind"], "subagentSpawned");
        let (m, _) = reply_rpc(&st, &mut rx, "#contrib", Ok(json!({
            "status": "needs_input", "output": "需要确认迁移范围", "question": question,
            "subSessionId": null,
        }))).await;
        assert_eq!(m, "agents/execute");
        let (_, p) = reply_rpc(&st, &mut rx, "#water-session", Ok(json!({"fromSeq": 2, "toSeq": 2}))).await;
        let op = &p["entries"][0]["event"];
        assert_eq!(
            (op["op"].as_str(), op["outcome"].as_str()),
            (Some("subagentDone"), Some("needs_input"))
        );
        assert_eq!(op["question"], question);
        let ev = next_session_event(&mut rx).await.1;
        assert_eq!((ev["kind"].as_str(), ev["outcome"].as_str()), (Some("subagentDone"), Some("needs_input")));
        assert_eq!(ev["question"], question);
        let out = h.await.unwrap();
        assert_eq!((out.stop_reason.as_str(), out.failed), ("needs_input", false), "待确认不是完成也不是失败");
        assert_eq!(out.output, "需要确认迁移范围");
        assert_eq!(out.question, Some(question.clone()));
        assert_eq!(out.sub_session_id, None);
        assert_eq!(out.subagent_meta(), None, "无子会话 → 无 meta（与尾注同口径）");
        let c = out.content();
        assert!(
            c.starts_with("【待主代理确认｜子代理已暂停，等你回传决定】\n需要确认迁移范围\n问题（确认）：继续？\n"),
            "{c}"
        );
        assert!(c.contains("重新派发（该子代理无续作句柄）") && !c.contains("task_resume"), "{c}");
        assert!(!c.contains("子会话："), "无尾注：{c}");

        // 契约违例：status=needs_input 却缺 question 对象 → 判失败（不压平成 done）；
        // 既有口径：其余 status 只取 output，output 必填
        let bad = plugin_run_result(&json!({"status": "needs_input", "output": "o"}), "echo").unwrap_err();
        assert!(bad.contains("缺 question"), "{bad}");
        assert!(
            plugin_run_result(&json!({"status": "needs_input", "output": "o", "question": "继续？"}), "echo").is_err(),
            "question 非对象同判违例"
        );
        assert_eq!(
            plugin_run_result(&json!({"status": "max_turns", "output": "产出"}), "echo").unwrap(),
            ("产出".to_string(), None)
        );
        assert!(plugin_run_result(&json!({"status": "done"}), "echo").unwrap_err().contains("缺 output"));
    }

    #[test]
    fn subagent_prompts_in_definitions() {
        // M1：手册迁出厂定义 persona——两份互异且各含关键词
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/contributes/agents");
        let explore = std::fs::read_to_string(std::path::Path::new(dir).join("explore.json")).unwrap();
        let review = std::fs::read_to_string(std::path::Path::new(dir).join("review.json")).unwrap();
        assert!(explore.contains("探索"), "explore 定义 persona 含手册");
        assert!(review.contains("审查"), "review 定义 persona 含手册");
        assert_ne!(explore, review);
    }

    #[test]
    fn result_truncation_cap() {
        let long = "x".repeat(10_000);
        let s = truncate_result(&long);
        assert!(s.len() < 5_000);
        assert!(s.contains("[子代理产出截断]"));
    }

    #[test]
    fn subagent_turn_id_unique_under_parallel_dispatch() {
        // 2026-11-16 21.7 事故回归：原「毫秒取模」id 在同毫秒三路并行派发中
        // 碰撞（三者同 id）——现为毫秒 + uuid 短后缀，紧循环全唯一且保形状
        let mut seen = std::collections::HashSet::new();
        for _ in 0..512 {
            let id = subagent_turn_id();
            assert!(id.starts_with("t-sub-"), "前缀形状保持: {id}");
            assert!(seen.insert(id.clone()), "紧循环内碰撞: {id}");
        }
    }

    /// 2026-11-16 21.7 事故回归（agentLost 误关链）：run_subagent 现于 loop 前
    /// 注册 turn、loop 后 turn_finish——water-session periodic-reconcile 僵尸
    /// 核实经 agent/turn/status 探测（main.rs turn_status_tests 覆盖探测面），
    /// 未注册答 unknown → 按 agentLost 关账 → apply_append 的 assistant busy
    /// 校验整批拒绝。本测试锚定注册生命周期语义：running → 终态回填（幂等）
    #[tokio::test]
    async fn subagent_turn_registration_lifecycle() {
        let (tx, _rx) = tokio::sync::mpsc::channel(16);
        let st = std::sync::Arc::new(crate::State {
            agents: dashmap::DashMap::new(),
            rpc: crate::rpc::new_rpc(tx.clone()), tx, llm_streams: dashmap::DashMap::new(),
            tool_calls: dashmap::DashMap::new(), pending_writes: dashmap::DashMap::new(), builds: dashmap::DashMap::new(),
            sessions: dashmap::DashMap::new(), task_routes: dashmap::DashMap::new(), task_cancels: dashmap::DashMap::new(), session_dirs: dashmap::DashMap::new(),
            turns: dashmap::DashMap::new(), turns_by_call: dashmap::DashMap::new(),
            todos: dashmap::DashMap::new(), background_tasks: dashmap::DashMap::new(),
            data_dir: std::env::temp_dir(),
        });
        st.turn_register("sub-1", "t-sub-a1b2c3", None);
        {
            let rec = st.turns.get("t-sub-a1b2c3").unwrap();
            assert_eq!((rec.session_id.as_str(), rec.status.as_str()), ("sub-1", "running"),
                "探测窗口内（loop 运行中）status=running 且属子会话");
        }
        st.turn_finish("t-sub-a1b2c3", "end_turn", json!({"inputTokens": 1}));
        {
            let rec = st.turns.get("t-sub-a1b2c3").unwrap();
            assert_eq!(rec.status.as_str(), "completed");
            assert_eq!(rec.stop_reason.as_deref(), Some("end_turn"));
        }
        // 终态回填幂等：不回退
        st.turn_finish("t-sub-a1b2c3", "error", json!({}));
        assert_eq!(st.turns.get("t-sub-a1b2c3").unwrap().value().status, "completed");
    }

    /// 评审 P1-1 锚点：插件 agent 回调失败（超时同走合流后路径）不提前返回——
    /// done op（failed，随 append 入账）与 subagentDone 事件照发，spawn 边不悬挂
    #[tokio::test]
    async fn plugin_agent_err_still_records_done_op_and_event() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = std::sync::Arc::new(crate::State {
            agents: dashmap::DashMap::new(),
            rpc: crate::rpc::new_rpc(tx.clone()), tx, llm_streams: dashmap::DashMap::new(),
            tool_calls: dashmap::DashMap::new(), pending_writes: dashmap::DashMap::new(), builds: dashmap::DashMap::new(),
            sessions: dashmap::DashMap::new(), task_routes: dashmap::DashMap::new(), task_cancels: dashmap::DashMap::new(), session_dirs: dashmap::DashMap::new(),
            turns: dashmap::DashMap::new(), turns_by_call: dashmap::DashMap::new(),
            todos: dashmap::DashMap::new(), background_tasks: dashmap::DashMap::new(),
            data_dir: std::env::temp_dir(),
        });
        let def: crate::core::agent_registry::AgentDefinition = serde_json::from_str(
            r#"{"name":"plug","version":"1.0.0","description":"d","kind":"plugin","visibility":"spawned"}"#).unwrap();
        state.agents.insert("other:plug".into(), def);
        let parent = crate::protocol::SessionMeta {
            session_id: "p1".into(), root_path: "r".into(), additional_roots: vec![],
            title: String::new(), posture: crate::protocol::Posture::Ask, model: String::new(),
            created_at: 0, last_active_at: 0, state: "active".into(),
            is_subagent: false, parent_id: None, agent_target: "water-agent:code".into(),
        };
        let st = state.clone();
        let handle = tokio::spawn(async move {
            run_subagent(st.clone(), &parent, SpawnRequest {
                parent_turn_id: "t1".into(),
                agent: "plug".into(),
                brief: TaskBrief::task_only("任务"),
                parent_session: None,
                context_mode: CONTEXT_ISOLATED.into(),
                task_ref: None,
            }, tokio_util::sync::CancellationToken::new()).await
        });
        // 帧序列（5 帧）：spawn append → spawned notify → executeAgent(RPC) → done append → done notify
        let mut done_events = 0;
        let mut last_append = String::new();
        for _ in 0..5 {
            let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
                .await.expect("等帧超时").expect("通道关闭");
            match melon_protocol::Message::from_bytes(&frame.body).unwrap() {
                melon_protocol::Message::Request(req) => {
                    let id = req.id.as_str().expect("RPC id").to_string();
                    if req.method == "agents/execute" {
                        assert!(state.rpc.reply_for_test(&id, Err("回调失败（测试注入）".to_string())).await);
                    } else {
                        last_append = req.params.to_string();
                        assert!(state.rpc.reply_for_test(&id, Ok(serde_json::json!({"ok": true}))).await);
                    }
                }
                melon_protocol::Message::Notification(n) => {
                    if n.params["params"]["kind"].as_str() == Some("subagentDone") { done_events += 1; }
                }
                _ => {}
            }
        }
        let out = handle.await.unwrap();
        assert!(out.failed, "回调失败应判失败");
        assert!(out.output.contains("回调失败"));
        assert_eq!(out.stop_reason, "error");
        assert_eq!(done_events, 1, "subagentDone 事件应发出（spawn 边不悬挂）");
        assert!(last_append.contains("subagentDone"), "done op 应随 append 入账：{last_append}");
        assert!(last_append.contains("failed"), "done op 应记 failed：{last_append}");
    }

    /// 子代理已建会话的派生在定义解析/闸门/建会话失败时不留孤儿：返回 failed、
    /// stop_reason=spawn_failed、无子会话 id、不接尾注；且不发任何出站帧
    #[tokio::test]
    async fn spawn_failures_leave_no_session_and_no_frames() {
        let (st, mut rx) = test_state("spawn-fail");
        st.agents.insert("water-agent:code".into(), crate::core::agent_registry::AgentDefinition {
            visibility: "session".into(), ..Default::default()
        });
        let parent = SessionMeta {
            session_id: "p1".into(), root_path: "D:/proj".into(), additional_roots: Vec::new(),
            title: String::new(), posture: Posture::Agent, model: "mock/m".into(),
            created_at: 0, last_active_at: 0, state: "active".into(),
            is_subagent: false, parent_id: None, agent_target: "water-agent:code".into(),
        };
        let run = |agent: &str| {
            let st = st.clone();
            let parent = parent.clone();
            let agent = agent.to_string();
            tokio::spawn(async move {
                run_subagent(st, &parent, SpawnRequest {
                    parent_turn_id: "t1".into(),
                    agent,
                    brief: TaskBrief::task_only("任务"),
                    parent_session: Some("p1".into()),
                    context_mode: CONTEXT_ISOLATED.into(),
                    task_ref: None,
                }, CancellationToken::new()).await
            })
        };
        // 无在册定义
        let out = run("ghost").await.unwrap();
        assert!(out.failed && out.sub_session_id.is_none() && out.stop_reason == "spawn_failed");
        assert!(out.output.contains("无在册定义"));
        // 不可派生的 session 级定义
        let out = run("code").await.unwrap();
        assert!(out.failed && out.output.contains("不可被派生"));
        // 三次派生均未触达 session 侧（无出站帧）
        assert!(rx.try_recv().is_err(), "派生前失败不发任何帧");
    }

    /// 尾注（§3.3）：拼在 4000 截断之后，subSessionId 不受截断影响；失败分支保留
    /// 子会话 id（被中断的子任务可续作）；无子会话不接尾注
    #[test]
    fn outcome_content_appends_trailer_outside_truncation() {
        let long = "字".repeat(5_000);
        let o = envelope("end_turn", &long, "sub-1".into(), "explore", CONTEXT_ISOLATED, None, None);
        assert!(!o.failed);
        assert!(o.output.contains("[子代理产出截断]"), "正文先截断");
        assert_eq!(
            o.content(),
            format!("{}\n\n---\n子会话：sub-1\n终止原因：end_turn\n上下文：isolated", truncate_result(&long))
        );
        // 取消：failed 但带子会话 id
        let cancelled = envelope("user_cancel", "x", "sub-2".into(), "explore", CONTEXT_ISOLATED, None, None);
        assert!(cancelled.failed && cancelled.sub_session_id.as_deref() == Some("sub-2"));
        assert!(cancelled.content().ends_with("\n\n---\n子会话：sub-2\n终止原因：user_cancel\n上下文：isolated"));
        // max_turns：仍算完成，头部带截断提示
        let capped = envelope("max_turns", "部分", "sub-3".into(), "explore", CONTEXT_ISOLATED, None, None);
        assert!(!capped.failed && capped.output.starts_with("[子代理达到轮次上限被截断"));
        assert_eq!(capped.stop_reason, "max_turns");
        // 派生前失败 / 无子会话：不接尾注
        assert_eq!(SubagentOutcome::spawn_failed("无在册定义").content(), "无在册定义");
    }

    /// 结构化 meta（M4 展示通道）：子会话已创建 → meta.subagent 四字段齐全（isolated 的
    /// sourceTurnId=null、fork 的=快照边界）；快照边界不进模型可见尾注；无子会话（派生前
    /// 失败、kind:plugin）→ None，与尾注同口径
    #[test]
    fn outcome_meta_carries_subagent_fields_without_leaking_into_content() {
        let forked = envelope("end_turn", "报告", "sub-1".into(), "general-purpose", CONTEXT_FORK, Some("p-turn-1".into()), None);
        assert_eq!(forked.subagent_meta(), Some(json!({"subagent": {
            "subSessionId": "sub-1", "stopReason": "end_turn",
            "contextMode": "fork", "sourceTurnId": "p-turn-1",
        }})));
        assert!(!forked.content().contains("p-turn-1"), "快照边界不进模型语料");
        let isolated = envelope("end_turn", "报告", "sub-2".into(), "explore", CONTEXT_ISOLATED, None, None);
        assert_eq!(isolated.subagent_meta().unwrap()["subagent"]["sourceTurnId"], Value::Null);
        assert_eq!(isolated.subagent_meta().unwrap()["subagent"]["contextMode"], "isolated");
        // 续作前失败：目标子会话已知 → 照带 meta（stopReason=resume_failed）
        let resume_failed = SubagentOutcome::resume_failed("仍在执行", "sub-9");
        assert_eq!(resume_failed.subagent_meta().unwrap()["subagent"], json!({
            "subSessionId": "sub-9", "stopReason": "resume_failed",
            "contextMode": "isolated", "sourceTurnId": null,
        }));
        assert!(SubagentOutcome::spawn_failed("无在册定义").subagent_meta().is_none());
    }

    /// 派生准备：父会话真实 meta 的附加目录进建档载荷与目录 sidecar；任务书首行
    /// 带父会话指针；agentTarget 不随档（见 new_subagent_session 注释）
    #[tokio::test]
    async fn prepare_spawn_carries_pointer_model_and_additional_roots() {
        let (st, mut rx) = test_state("prepare");
        // 调用方给的瞬态父会话对象附加目录为空（task 工具路径的现况）
        let parent = SessionMeta {
            session_id: "p1".into(), root_path: "D:/proj".into(), additional_roots: Vec::new(),
            title: String::new(), posture: Posture::FullAccess, model: "mock/parent".into(),
            created_at: 0, last_active_at: 0, state: "active".into(),
            is_subagent: false, parent_id: None, agent_target: "water-agent:orchestrator".into(),
        };
        let req = SpawnRequest {
            parent_turn_id: "t1".into(),
            agent: "general-purpose".into(),
            brief: TaskBrief::parse(&json!({"task": "实现刷新", "handoff": {"decisions": ["沿用现有流程"]}})).unwrap(),
            parent_session: Some("p1".into()),
            context_mode: CONTEXT_ISOLATED.into(),
            task_ref: None,
        };
        let s2 = st.clone();
        let h = tokio::spawn(async move { prepare_spawn(&s2, &parent, &req, &CancellationToken::new()).await });
        let (m, p) = reply_rpc(&st, &mut rx, "#water-session",
            Ok(json!({"session": {"additionalRoots": ["E:/docs", "F:/refs"]}, "lastSeq": 3}))).await;
        assert_eq!(m, "session/get");
        assert_eq!(p, json!({"sessionId": "p1"}));
        let (m, p) = reply_rpc(&st, &mut rx, "#water-session", Ok(json!({"sessionId": "sub-1"}))).await;
        assert_eq!(m, "session/new");
        assert_eq!(p, json!({
            "rootPath": "D:/proj", "isSubagent": true, "parentId": "p1",
            "title": "general-purpose: 实现刷新", "posture": "fullAccess",
            "model": "mock/parent", "additionalRoots": ["E:/docs", "F:/refs"],
        }));
        let prepared = h.await.unwrap().unwrap();
        assert_eq!(prepared.sub_sid, "sub-1");
        assert!(prepared.prompt.starts_with("父会话：p1\n\n# 任务\n实现刷新\n\n## 已确认决策\n- 沿用现有流程"),
            "{}", prepared.prompt);
        assert_eq!(prepared.meta.additional_roots, vec!["E:/docs".to_string(), "F:/refs".to_string()]);
        assert!(prepared.meta.is_subagent && prepared.meta.parent_id.as_deref() == Some("p1"));
        assert_eq!(prepared.meta.model, "mock/parent");
        assert_eq!(*st.session_dirs.get("sub-1").unwrap(), vec!["E:/docs".to_string(), "F:/refs".to_string()],
            "附加目录 sidecar 按子会话 id 登记（身份段据此列出）");
        assert!(st.sessions.contains_key("sub-1"));
    }

    /// 父会话在 session 侧不存在（-32110）：任务书不带指针，附加目录沿用调用方给的值；
    /// 调用方未给父会话（瞬态父会话）：不查 meta 直接建档；任务书超限：建档前报错不留孤儿
    #[tokio::test]
    async fn prepare_spawn_pointer_and_cap_edge_cases() {
        let (st, mut rx) = test_state("prepare-edge");
        let parent = SessionMeta {
            session_id: "invoke-x".into(), root_path: "D:/proj".into(),
            additional_roots: vec!["E:/caller".into()],
            title: String::new(), posture: Posture::Agent, model: "mock/m".into(),
            created_at: 0, last_active_at: 0, state: "active".into(),
            is_subagent: false, parent_id: None, agent_target: "water-agent:code".into(),
        };
        let mk = |parent_session: Option<&str>, brief: TaskBrief| SpawnRequest {
            parent_turn_id: "t1".into(),
            agent: "general-purpose".into(),
            brief,
            parent_session: parent_session.map(String::from),
            context_mode: CONTEXT_ISOLATED.into(),
            task_ref: None,
        };
        // ① 父会话不存在
        let par = parent.clone();
        let s2 = st.clone();
        let req = mk(Some("ghost"), TaskBrief::task_only("任务"));
        let h = tokio::spawn(async move { prepare_spawn(&s2, &par, &req, &CancellationToken::new()).await });
        let (m, _) = reply_rpc(&st, &mut rx, "#water-session", Err("-32110: session not found".into())).await;
        assert_eq!(m, "session/get");
        let (m, p) = reply_rpc(&st, &mut rx, "#water-session", Ok(json!({"sessionId": "sub-a"}))).await;
        assert_eq!(m, "session/new");
        assert_eq!(p["additionalRoots"], json!(["E:/caller"]), "读不到父会话 meta 时沿用调用方给的");
        let prepared = h.await.unwrap().unwrap();
        assert!(prepared.prompt.starts_with("# 任务\n任务"), "父会话不存在不带指针：{}", prepared.prompt);

        // ② 未给父会话：不发 session/get，直接 session/new
        let par = parent.clone();
        let s2 = st.clone();
        let req = mk(None, TaskBrief::task_only("任务"));
        let h = tokio::spawn(async move { prepare_spawn(&s2, &par, &req, &CancellationToken::new()).await });
        let (m, _) = reply_rpc(&st, &mut rx, "#water-session", Ok(json!({"sessionId": "sub-b"}))).await;
        assert_eq!(m, "session/new");
        assert!(h.await.unwrap().unwrap().prompt.starts_with("# 任务\n任务"));

        // ③ 父会话 meta 读取的其它失败（读不到≠不存在）：告警后照常带指针
        let par = parent.clone();
        let s2 = st.clone();
        let req = mk(Some("p9"), TaskBrief::task_only("任务"));
        let h = tokio::spawn(async move { prepare_spawn(&s2, &par, &req, &CancellationToken::new()).await });
        let (m, _) = reply_rpc(&st, &mut rx, "#water-session", Err("call timeout".into())).await;
        assert_eq!(m, "session/get");
        let (m, _) = reply_rpc(&st, &mut rx, "#water-session", Ok(json!({"sessionId": "sub-c"}))).await;
        assert_eq!(m, "session/new");
        assert!(h.await.unwrap().unwrap().prompt.starts_with("父会话：p9\n\n# 任务"));

        // ④ 任务书超限：建档前报错，不发任何帧
        let req = mk(None, TaskBrief::task_only("字".repeat(crate::core::brief::BRIEF_CAP + 1)));
        let err = prepare_spawn(&st, &parent, &req, &CancellationToken::new()).await.unwrap_err();
        assert!(err.contains("任务书过长"), "{err}");
        assert!(rx.try_recv().is_err(), "超限不建档");
    }

    // ── M2 fork（内部计划）──

    fn fork_def(kind: &str, modes: &[&str]) -> crate::core::agent_registry::AgentDefinition {
        crate::core::agent_registry::AgentDefinition {
            kind: kind.into(),
            visibility: "spawned".into(),
            allowed_context_modes: modes.iter().map(|m| m.to_string()).collect(),
            ..Default::default()
        }
    }

    fn parent_for_fork(session_id: &str) -> SessionMeta {
        SessionMeta {
            session_id: session_id.into(), root_path: "D:/p".into(), additional_roots: Vec::new(),
            title: String::new(), posture: Posture::Agent, model: "mock/parent".into(),
            created_at: 0, last_active_at: 0, state: "active".into(),
            is_subagent: false, parent_id: None, agent_target: "water-agent:orchestrator".into(),
        }
    }

    /// 派生上下文模式闸门：未知模式、未声明、kind:plugin 请求 fork 都拒绝；ledger 与模式无关
    #[test]
    fn context_mode_gate_matrix() {
        let isolated_only = fork_def("json", &["isolated"]);
        let forkable = fork_def("json", &["isolated", "fork"]);
        let plugin = fork_def("plugin", &["isolated", "fork"]);
        let e = check_context_mode("replay", "x", &forkable).unwrap_err();
        assert!(e.contains("不认识"), "{e}");
        assert!(check_context_mode(CONTEXT_ISOLATED, "x", &forkable).is_ok());
        assert!(check_context_mode(CONTEXT_ISOLATED, "x", &isolated_only).is_ok());
        let e = check_context_mode(CONTEXT_FORK, "explore", &isolated_only).unwrap_err();
        assert!(e.contains("未声明") && e.contains("contextMode=fork") && e.contains("改用 isolated"), "{e}");
        // 声明只有 fork：不传 contextMode（即 isolated）同样被拒，报错点明原因
        let e = check_context_mode(CONTEXT_ISOLATED, "x", &fork_def("json", &["fork"])).unwrap_err();
        assert!(e.contains("contextMode=isolated"), "{e}");
        // kind:plugin 请求 fork：明确不支持，不静默退化成 isolated
        let e = check_context_mode(CONTEXT_FORK, "plug", &plugin).unwrap_err();
        assert!(e.contains("kind:plugin") && e.contains("不支持 contextMode=fork"), "{e}");
        assert!(check_context_mode(CONTEXT_ISOLATED, "plug", &plugin).is_ok());
        assert!(check_context_mode(CONTEXT_FORK, "general-purpose", &forkable).is_ok());
        let mut ledger_fork = fork_def("json", &["isolated"]);
        ledger_fork.ledger = "fork".into();
        assert!(check_context_mode(CONTEXT_FORK, "x", &ledger_fork).is_err(), "ledger=fork 不隐式触发 fork");
    }

    #[test]
    fn context_mode_param_parsing() {
        assert_eq!(parse_context_mode(&Value::Null).unwrap(), CONTEXT_ISOLATED);
        assert_eq!(parse_context_mode(&json!("")).unwrap(), CONTEXT_ISOLATED);
        assert_eq!(parse_context_mode(&json!("fork")).unwrap(), CONTEXT_FORK);
        assert_eq!(parse_context_mode(&json!("isolated")).unwrap(), CONTEXT_ISOLATED);
        assert!(parse_context_mode(&json!("FORK")).unwrap_err().contains("不认识"), "大小写不归一");
        assert!(parse_context_mode(&json!(true)).unwrap_err().contains("须是字符串"));
        // 缺省键
        let args = json!({"task": "x"});
        assert_eq!(parse_context_mode(&args["contextMode"]).unwrap(), CONTEXT_ISOLATED);
    }

    /// fork 派生：经 session/fork 建快照子会话（排除在途 turn + 继承压缩边界 + 子会话口径），
    /// 首条任务带接缝声明，快照边界随 PreparedSpawn 带出；附加目录 sidecar 照常登记
    #[tokio::test]
    async fn prepare_spawn_fork_snapshots_completed_turns() {
        let (st, mut rx) = test_state("prepare-fork");
        st.agents.insert("water-agent:general-purpose".into(), fork_def("json", &["isolated", "fork"]));
        let parent = parent_for_fork("p1");
        let req = SpawnRequest {
            parent_turn_id: "pt-2".into(),
            agent: "general-purpose".into(),
            brief: TaskBrief::task_only("实现方案"),
            parent_session: Some("p1".into()),
            context_mode: CONTEXT_FORK.into(),
            task_ref: None,
        };
        let s2 = st.clone();
        let h = tokio::spawn(async move { prepare_spawn(&s2, &parent, &req, &CancellationToken::new()).await });
        let (m, _) = reply_rpc(&st, &mut rx, "#water-session",
            Ok(json!({"session": {"additionalRoots": ["E:/docs"]}}))).await;
        assert_eq!(m, "session/get", "先回读父会话真实 meta");
        let (m, p) = reply_rpc(&st, &mut rx, "#water-session",
            Ok(json!({"newSessionId": "sub-1", "copiedMessages": 5, "sourceTurnId": "pt-1"}))).await;
        assert_eq!(m, "session/fork");
        assert_eq!(p, json!({
            "sessionId": "p1", "isSubagent": true, "title": "general-purpose: 实现方案",
            "model": "mock/parent", "agentTarget": "#water-agent",
            "excludeActiveTurn": true, "copyCompactionBoundary": true,
        }), "不带根/附加目录/姿态——继承源会话真实 meta");
        let prepared = h.await.unwrap().unwrap();
        assert_eq!(prepared.source_turn_id.as_deref(), Some("pt-1"));
        assert_eq!(prepared.prompt,
            format!("父会话：p1\n\n{}\n\n# 任务\n实现方案", crate::core::brief::FORK_SEAM));
        assert_eq!(prepared.meta.additional_roots, vec!["E:/docs".to_string()]);
        assert_eq!(*st.session_dirs.get("sub-1").unwrap(), vec!["E:/docs".to_string()]);
        assert!(st.sessions.contains_key("sub-1"));
    }

    /// fork 边界：父会话不在档 → 不发 session/fork 即拒绝；无历史被复制（sourceTurnId=null）→
    /// 首条消息与 isolated 逐字一致；父会话 meta 读不到（≠不存在）→ 照常 fork；超限不发帧
    #[tokio::test]
    async fn prepare_spawn_fork_edge_cases() {
        let (st, mut rx) = test_state("prepare-fork-edge");
        st.agents.insert("water-agent:general-purpose".into(), fork_def("json", &["isolated", "fork"]));
        let parent = parent_for_fork("p1");
        let mk = |sid: Option<&str>, brief: TaskBrief| SpawnRequest {
            parent_turn_id: "pt-2".into(),
            agent: "general-purpose".into(),
            brief,
            parent_session: sid.map(String::from),
            context_mode: CONTEXT_FORK.into(),
            task_ref: None,
        };
        // ① 父会话在 session 侧不存在：回读之后即拒，不发 session/fork
        let (par, s2) = (parent.clone(), st.clone());
        let req = mk(Some("ghost"), TaskBrief::task_only("实现方案"));
        let h = tokio::spawn(async move { prepare_spawn(&s2, &par, &req, &CancellationToken::new()).await });
        let (m, _) = reply_rpc(&st, &mut rx, "#water-session", Err("-32110: session not found".into())).await;
        assert_eq!(m, "session/get");
        let err = h.await.unwrap().unwrap_err();
        assert!(err.contains("contextMode=fork 需要父会话在档"), "{err}");
        assert!(rx.try_recv().is_err(), "不发 session/fork");
        // ② 调用方未给父会话（瞬态）：不发任何帧直接拒绝
        let err = prepare_spawn(&st, &parent, &mk(None, TaskBrief::task_only("实现方案")), &CancellationToken::new()).await.unwrap_err();
        assert!(err.contains("contextMode=fork 需要父会话在档"), "{err}");
        assert!(rx.try_recv().is_err());
        // ③ 无历史被复制：sourceTurnId=null → 首条消息与 isolated 逐字一致
        let (par, s2) = (parent.clone(), st.clone());
        let req = mk(Some("p1"), TaskBrief::task_only("实现方案"));
        let h = tokio::spawn(async move { prepare_spawn(&s2, &par, &req, &CancellationToken::new()).await });
        let (m, _) = reply_rpc(&st, &mut rx, "#water-session", Ok(json!({"session": {}}))).await;
        assert_eq!(m, "session/get");
        let (m, _) = reply_rpc(&st, &mut rx, "#water-session",
            Ok(json!({"newSessionId": "sub-2", "copiedMessages": 0, "sourceTurnId": null}))).await;
        assert_eq!(m, "session/fork");
        let prepared = h.await.unwrap().unwrap();
        assert!(prepared.source_turn_id.is_none());
        assert_eq!(prepared.prompt, "父会话：p1\n\n# 任务\n实现方案", "无历史时与 isolated 逐字一致");
        // ④ 父会话 meta 读不到（≠不存在）：告警后照常 fork，指针与接缝声明照带
        let (par, s2) = (parent.clone(), st.clone());
        let req = mk(Some("p9"), TaskBrief::task_only("实现方案"));
        let h = tokio::spawn(async move { prepare_spawn(&s2, &par, &req, &CancellationToken::new()).await });
        let (m, _) = reply_rpc(&st, &mut rx, "#water-session", Err("call timeout".into())).await;
        assert_eq!(m, "session/get");
        let (m, _) = reply_rpc(&st, &mut rx, "#water-session",
            Ok(json!({"newSessionId": "sub-3", "copiedMessages": 2, "sourceTurnId": "pt-1"}))).await;
        assert_eq!(m, "session/fork");
        let prepared = h.await.unwrap().unwrap();
        assert!(prepared.prompt.starts_with(&format!("父会话：p9\n\n{}", crate::core::brief::FORK_SEAM)), "{}", prepared.prompt);
        // ⑤ 任务书超限：不发任何帧
        let err = prepare_spawn(&st, &parent, &mk(Some("p1"), TaskBrief::task_only("字".repeat(crate::core::brief::BRIEF_CAP + 1))), &CancellationToken::new())
            .await.unwrap_err();
        assert!(err.contains("任务书过长"), "{err}");
        assert!(rx.try_recv().is_err());
    }

    /// 首跑起跑边与回流（M2）：isolated 派发的 subagentSpawn op / subagentSpawned 事件带
    /// contextMode=isolated、sourceTurnId=null；fork 派发带 fork 与快照边界；尾注「上下文：」
    /// 随模式。帧驱动整条链路到子会话循环入口后取消
    #[tokio::test]
    async fn spawn_edges_carry_context_mode_and_trailer() {
        for (mode, edge, needle) in [
            (CONTEXT_ISOLATED, Value::Null, "上下文：isolated"),
            (CONTEXT_FORK, json!("p-turn-1"), "上下文：fork"),
        ] {
            let (st, mut rx) = test_state(&format!("spawn-edge-{mode}"));
            st.agents.insert("water-agent:general-purpose".into(), fork_def("json", &["isolated", "fork"]));
            let parent = parent_for_fork("p1");
            let req = SpawnRequest {
                parent_turn_id: "pt-2".into(),
                agent: "general-purpose".into(),
                brief: TaskBrief::task_only("实现方案"),
                parent_session: Some("p1".into()),
                context_mode: mode.to_string(),
                task_ref: Some(TaskRef { call_id: Some("wa-p1-tu1".into()), task_id: None }),
            };
            let cancel = CancellationToken::new();
            let (s2, c2) = (st.clone(), cancel.clone());
            let mut h = Some(tokio::spawn(async move { run_subagent(s2, &parent, req, c2).await }));
            let (mut spawn_op, mut spawn_ev, mut user_appends) = (None, None, 0usize);
            let out = loop {
                tokio::select! {
                    r = &mut h.as_mut().unwrap() => break r.unwrap(),
                    f = rx.recv() => {
                        let frame = f.expect("通道关闭");
                        if let Some((target, method, params, call_id)) = split_request(&st, &frame) {
                            let ops = ops_of(&params);
                            if method == "session/append" && ops.first().map(|o| o.as_str()) == Some("subagentSpawn") {
                                spawn_op = Some(params["entries"][0]["event"].clone());
                            }
                            assert!(st.rpc.reply_for_test(&call_id, resume_script_reply(&target, &method, &params)).await);
                            if method == "session/append" && ops.iter().any(|o| o == "turnStart") {
                                user_appends += 1;
                                cancel.cancel(); // 新任务刚落账 → 父 turn 取消：循环入口即收敛
                            }
                        } else if let Ok(melon_protocol::Message::Notification(n)) =
                            melon_protocol::Message::from_bytes(&frame.body)
                        {
                            if n.params["params"]["kind"] == "subagentSpawned" {
                                spawn_ev = Some(n.params["params"].clone());
                            }
                        }
                    }
                }
            };
            assert_eq!(user_appends, 1);
            assert_eq!(out.context_mode, mode);
            assert!(out.content().ends_with(needle), "{}", out.content());
            let op = spawn_op.expect("落了 subagentSpawn op");
            assert_eq!(
                (op["contextMode"].as_str(), op["sourceTurnId"].clone(), op["subSessionId"].as_str(), op["callId"].as_str()),
                (Some(mode), edge.clone(), Some("sub-1"), Some("wa-p1-tu1"))
            );
            let ev = spawn_ev.expect("发了 subagentSpawned 事件");
            assert_eq!(
                (ev["kind"].as_str(), ev["contextMode"].as_str(), ev["sourceTurnId"].clone(), ev["parentId"].as_str(), ev["taskRef"]["callId"].as_str()),
                (Some("subagentSpawned"), Some(mode), edge, Some("p1"), Some("wa-p1-tu1"))
            );
        }
    }

    /// 等待 tool_calls 登记并取出完成回投通道（dispatch_tool 在发 tools/call 前登记）
    async fn wait_tool_call(st: &Arc<State>, key: &str) -> tokio::sync::oneshot::Sender<Value> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if let Some((_, tx)) = st.tool_calls.remove(key) {
                return tx;
            }
            assert!(std::time::Instant::now() < deadline, "tool_calls 未登记：{key}");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    /// 全链路 × needs_input（内部计划 §5.2 步骤 1–4 / §6.3）：子代理模型调用
    /// subagent_request_input → 工具结果 result.yield.needsInput 回投 → loop 在本轮结果
    /// 入轨后不再 sampling、以 needs_input 收敛 → subagentDone op/事件 outcome=needs_input
    /// 且带 question → SubagentOutcome{failed=false, output=请求摘要, question}；turn 终态
    /// 登记 completed（对账探测按终态处理）、占用释放——可续作
    #[tokio::test]
    async fn subagent_turn_ends_with_needs_input() {
        let (st, mut rx) = test_state("needs-input");
        st.agents.insert("water-agent:general-purpose".into(), fork_def("json", &["isolated", "fork"]));
        let parent = parent_for_fork("p1");
        let req = SpawnRequest {
            parent_turn_id: "pt-9".into(),
            agent: "general-purpose".into(),
            brief: TaskBrief::task_only("迁移旧接口"),
            parent_session: Some("p1".into()),
            context_mode: CONTEXT_ISOLATED.to_string(),
            task_ref: Some(TaskRef { call_id: Some("wa-p1-tu9".into()), task_id: None }),
        };
        let cancel = CancellationToken::new();
        let (s2, c2) = (st.clone(), cancel.clone());
        let mut h = Some(tokio::spawn(async move { run_subagent(s2, &parent, req, c2).await }));
        let tool_args = json!({
            "summary": "已定位 12 处调用点，迁移方案需确认", "kind": "choice", "title": "采用哪种迁移方案？",
            "options": [{"id": "a", "label": "渐进迁移"}, {"id": "b", "label": "一次性切换"}],
        });
        let question = json!({
            "kind": "choice", "title": "采用哪种迁移方案？",
            "options": [{"id": "a", "label": "渐进迁移"}, {"id": "b", "label": "一次性切换"}],
        });
        let (mut done_op, mut done_ev, mut tool_result_line) = (None, None, None);
        let mut llm_chats = 0usize;
        let out = loop {
            tokio::select! {
                r = &mut h.as_mut().unwrap() => break r.unwrap(),
                f = rx.recv() => {
                    let frame = f.expect("通道关闭");
                    let Some((target, method, params, call_id)) = split_request(&st, &frame) else {
                        if let Ok(melon_protocol::Message::Notification(n)) =
                            melon_protocol::Message::from_bytes(&frame.body)
                        {
                            if n.params["params"]["kind"] == "subagentDone" {
                                done_ev = Some(n.params["params"].clone());
                            }
                        }
                        continue;
                    };
                    let ops = ops_of(&params);
                    if method == "session/append" {
                        if ops.first().map(|o| o.as_str()) == Some("subagentDone") {
                            done_op = Some(params["entries"][0]["event"].clone());
                        }
                        if ops.first().map(|o| o.as_str()) == Some("toolResult") {
                            tool_result_line = Some(params["entries"][0]["line"].clone());
                        }
                    }
                    let reply = match (target.as_str(), method.as_str()) {
                        ("#water-session", "session/get") => Ok(json!({"session": {"rootPath": "D:/p"}})),
                        ("#water-session", "session/new") => Ok(json!({"sessionId": "sub-1"})),
                        ("#water-session", "session/getEntries") => Ok(json!({"entries": []})),
                        // 时间线条目停产（start 失败 → None：工具照常执行，仅不进时间线）
                        ("#water-session", "session/timeline/start") => Err("-32000: no timeline in test".into()),
                        ("#water-session", _) => Ok(json!({"fromSeq": 1, "toSeq": 1})),
                        ("#water-tools", "tools/list") => Ok(json!({"registryVersion": 1, "tools": [
                            {"name": "subagent_request_input", "description": "q",
                             "parametersSchema": {"type": "object"}, "risk": {"level": "a"},
                             "effect": "readOnly", "audience": "subagent"},
                        ]})),
                        ("#water-tools", _) => Ok(json!(true)),
                        ("#water-llm", "llm/model/info") => Err("-32601: method not found".into()),
                        ("#water-llm", "llm/chat") => {
                            llm_chats += 1;
                            Ok(json!({"accepted": true}))
                        }
                        ("#water-context", _) => Ok(json!(true)),
                        other => panic!("未预期的 RPC：{other:?} {params}"),
                    };
                    assert!(st.rpc.reply_for_test(&call_id, reply).await, "应有待回执的调用：{method}");
                    match (target.as_str(), method.as_str()) {
                        // build 完成回投（真实链路为 context/onBuildCompleted 通知）
                        ("#water-context", "context/build") => {
                            let k = st.builds.iter().next().map(|e| e.key().clone()).expect("build 应已登记");
                            let (_, tx) = st.builds.remove(&k).expect("build 应已登记");
                            tx.send(json!({
                                "system": "sys", "messages": [], "strategyVersion": "v1", "stats": {},
                            })).unwrap();
                        }
                        // 模型本轮只发出一个工具调用：subagent_request_input(tool_args)
                        ("#water-llm", "llm/chat") => {
                            let tx = st.llm_streams.iter().next().expect("流应已登记").value().clone();
                            let ev = |seq: u64, event: Value| crate::protocol::LlmStreamEvent::Delta { seq, event };
                            tx.send(ev(1, json!({"type":"toolUseStart","id":"tu1","name":"subagent_request_input"}))).await.unwrap();
                            tx.send(ev(2, json!({"type":"toolUseDelta","id":"tu1","argsJsonFragment": tool_args.to_string()}))).await.unwrap();
                            tx.send(ev(3, json!({"type":"toolUseEnd","id":"tu1"}))).await.unwrap();
                            tx.send(crate::protocol::LlmStreamEvent::Final {
                                message: json!({"role":"assistant","content":[]}),
                                usage: json!({"inputTokens":0,"outputTokens":0,"cacheReadTokens":0,"cacheCreationTokens":0}),
                                stop_reason: "tool_use".into(),
                            }).await.unwrap();
                        }
                        // 工具完成回投：结果取真实执行端产出（request_input_exec），按
                        // #water-tools complete() 的归一形状回投（isOk/content/summary/yield）
                        ("#water-tools", "tools/call") => {
                            let call = params["callId"].as_str().expect("tools/call 应带 callId").to_string();
                            assert_eq!(params["subagent"], true, "子代理标志随链透传");
                            let raw = crate::task_exec::request_input_exec(&json!({
                                "name": "subagent_request_input", "args": tool_args, "subagent": true,
                            }));
                            assert_eq!(raw["isError"], false, "执行端应通过：{raw}");
                            let result = json!({
                                "isOk": true, "content": raw["content"], "summary": raw["summary"],
                                "outcome": "success", "yield": raw["yield"],
                            });
                            let done = wait_tool_call(&st, &call).await;
                            done.send(json!({"callId": call, "result": result})).unwrap();
                        }
                        _ => {}
                    }
                }
            }
        };
        // 终态事件（subagentDone）在 run_subagent 返回前一刻入队——外层任务可能先于
        // 测试侧取帧完成；排空残余帧补收（Request 帧此时不应再有）
        while let Ok(frame) = rx.try_recv() {
            if let Ok(melon_protocol::Message::Notification(n)) =
                melon_protocol::Message::from_bytes(&frame.body)
            {
                if n.params["params"]["kind"] == "subagentDone" {
                    done_ev = Some(n.params["params"].clone());
                }
            }
        }
        assert_eq!(llm_chats, 1, "让渡后不再发起第二次 sampling");
        assert_eq!(out.stop_reason, "needs_input");
        assert!(!out.failed, "待确认不是失败");
        assert_eq!(out.sub_session_id.as_deref(), Some("sub-1"));
        assert_eq!(out.agent, "general-purpose");
        assert_eq!(
            out.output, "已定位 12 处调用点，迁移方案需确认",
            "回流取请求摘要（让渡 turn 无末条 assistant 文本）"
        );
        assert_eq!(out.question, Some(question.clone()));
        assert!(out.content().starts_with(
            "【待主代理确认｜子代理已暂停，等你回传决定】\n已定位 12 处调用点，迁移方案需确认\n"
        ));
        let op = done_op.expect("落了 subagentDone op");
        assert_eq!(
            (op["outcome"].as_str(), op["stopReason"].as_str()),
            (Some("needs_input"), Some("needs_input"))
        );
        assert_eq!(op["question"], question);
        assert_eq!(op["callId"], "wa-p1-tu9");
        let ev = done_ev.expect("发了 subagentDone 事件");
        assert_eq!(
            (ev["kind"].as_str(), ev["outcome"].as_str(), ev["stopReason"].as_str()),
            (Some("subagentDone"), Some("needs_input"), Some("needs_input"))
        );
        assert_eq!(ev["question"], question);
        // toolUse/toolResult 配对合法：让渡结果以「成功」ToolResult 入轨（不是错误、不缺结果）
        let line = tool_result_line.expect("让渡结果应入轨");
        assert_eq!((line["toolUseId"].as_str(), line["isError"].as_bool()), (Some("tu1"), Some(false)));
        // turn 终态登记 completed + 原 stopReason；占用已释放——可续作
        let rec = st.turns.iter().next().expect("子代理 turn 应已登记").value().clone();
        assert_eq!(
            (rec.status.as_str(), rec.stop_reason.as_deref()),
            ("completed", Some("needs_input"))
        );
        let handle = st.sessions.get("sub-1").expect("子会话句柄在").clone();
        assert!(ChildClaim::acquire(handle.clone()).is_some(), "占用已释放——可续作");
    }

    /// 续作读出来源模式（M2）：fork 出的子会话续作，尾注「上下文：fork」；
    /// M2 之前的派生记录（无 contextMode）→ isolated
    #[tokio::test]
    async fn resume_reports_origin_context_mode() {
        for (spawn_op, mode, needle) in [
            (
                json!({"op":"subagentSpawn","subSessionId":"sub-1","kind":"general-purpose","contextMode":"fork","sourceTurnId":"pt-1","ts":1}),
                CONTEXT_FORK,
                "上下文：fork",
            ),
            (
                json!({"op":"subagentSpawn","subSessionId":"sub-1","kind":"general-purpose","ts":1}),
                CONTEXT_ISOLATED,
                "上下文：isolated",
            ),
        ] {
            let (st, mut rx) = test_state(&format!("resume-mode-{mode}"));
            st.agents.insert("water-agent:general-purpose".into(), fork_def("json", &["isolated", "fork"]));
            let parent = parent_for_resume("D:/p");
            let cancel = CancellationToken::new();
            let (s2, c2) = (st.clone(), cancel.clone());
            let mut h = Some(tokio::spawn(async move { resume_subagent(s2, &parent, resume_req(), c2).await }));
            let mut user_appends = 0usize;
            let out = loop {
                tokio::select! {
                    r = &mut h.as_mut().unwrap() => break r.unwrap(),
                    f = rx.recv() => {
                        let frame = f.expect("通道关闭");
                        let Some((target, method, params, call_id)) = split_request(&st, &frame) else { continue };
                        if method == "session/getEntries" && params["rail"] == "trace" {
                            assert!(st.rpc.reply_for_test(&call_id, Ok(json!({"entries": [spawn_op.clone()]}))).await);
                            continue;
                        }
                        let ops = ops_of(&params);
                        assert!(st.rpc.reply_for_test(&call_id, resume_script_reply(&target, &method, &params)).await);
                        if method == "session/append" && ops.iter().any(|o| o == "turnStart") {
                            user_appends += 1;
                            cancel.cancel();
                        }
                    }
                }
            };
            assert_eq!(user_appends, 1);
            let out = out.expect("续作应成功进入循环");
            assert_eq!(out.context_mode, mode);
            assert!(out.content().ends_with(needle), "{}", out.content());
        }
    }

    #[test]
    fn max_turns_result_carries_truncation_notice() {
        // max_turns 静默回流补元信息：仍 Ok 但头部带截断提示（主 agent 区分
        // 正常完成与轮次上限掐断的半成品）；end_turn 原样、cancel/oscillation 保持 Err
        let capped = result_envelope("max_turns", "部分产出").unwrap();
        assert!(capped.starts_with("[子代理达到轮次上限被截断，以下报告可能不完整]\n"));
        assert!(capped.ends_with("部分产出"));
        assert_eq!(result_envelope("end_turn", "完整产出").unwrap(), "完整产出");
        assert!(result_envelope("user_cancel", "产出").is_err());
        assert!(result_envelope("oscillation", "产出").is_err());
    }

    #[test]
    fn max_turns_oversized_output_truncates_once_prefix_survives() {
        // 超长产出 + max_turns：内容截断只做一次（truncate_result 内部），
        // 截断提示前缀拼在截断之后——前缀必在头部、总长受 4000+前缀+截断尾标约束
        let long: String = "字".repeat(5_000);
        let out = result_envelope("max_turns", &long).unwrap();
        assert!(out.starts_with("[子代理达到轮次上限被截断，以下报告可能不完整]\n"));
        assert!(out.contains("[子代理产出截断]"));
        // 只截断一次：正文 4000 字 + 截断尾标 + 提示前缀（拼在截断之后），无二次裁剪
        let expected_len = 4_000
            + "[子代理达到轮次上限被截断，以下报告可能不完整]\n".chars().count()
            + "\n\n[子代理产出截断] 完整内容见子代理会话消息轨".chars().count();
        assert_eq!(out.chars().count(), expected_len);
    }

    #[test]
    fn spawn_gate_requires_spawned_visibility() {
        // 派生闸门：spawned 过；session/internal 拒且消息列出在册 spawned 定义（机制级引导）
        let mk = |vis: &str| crate::core::agent_registry::AgentDefinition {
            visibility: vis.into(),
            ..Default::default()
        };
        let (tx, _rx) = tokio::sync::mpsc::channel(4);
        let st = std::sync::Arc::new(crate::State {
            agents: dashmap::DashMap::new(),
            rpc: crate::rpc::new_rpc(tx.clone()), tx, llm_streams: dashmap::DashMap::new(),
            tool_calls: dashmap::DashMap::new(), pending_writes: dashmap::DashMap::new(), builds: dashmap::DashMap::new(),
            sessions: dashmap::DashMap::new(), task_routes: dashmap::DashMap::new(), task_cancels: dashmap::DashMap::new(), session_dirs: dashmap::DashMap::new(),
            turns: dashmap::DashMap::new(), turns_by_call: dashmap::DashMap::new(),
            todos: dashmap::DashMap::new(), background_tasks: dashmap::DashMap::new(),
            data_dir: std::env::temp_dir(),
        });
        st.agents.insert("water-agent:plan-spawned".into(), mk("spawned"));
        st.agents.insert("water-agent:code".into(), mk("session"));
        assert!(ensure_spawnable("x", &mk("spawned"), &st).is_ok());
        for vis in ["session", "internal"] {
            let err = ensure_spawnable("x", &mk(vis), &st).unwrap_err();
            assert!(err.contains("不可被派生"), "拒绝消息须含引导：{err}");
            assert!(err.contains("plan-spawned") && !err.contains("water-agent:code"),
                "拒绝消息列出 spawned 定义且不含 session 级：{err}");
            // 名单用规范短名（模型照抄后派生记录不再是全 id）并说明两种形式都可
            assert!(err.contains("可派生的 spawned 定义：plan-spawned（短名或全 id 均可）"),
                "名单须为短名并注明全 id 亦可：{err}");
        }
    }

    #[test]
    fn general_purpose_definition_loads() {
        // 兜底子代理装载锚点：spawned + 全工具面 + never + own + 手册内嵌
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/contributes/agents");
        let raw = std::fs::read_to_string(std::path::Path::new(dir).join("general-purpose.json")).unwrap();
        let d: crate::core::agent_registry::AgentDefinition = serde_json::from_str(&raw).unwrap();
        assert!(d.validate().is_ok());
        assert_eq!(d.visibility, "spawned");
        assert!(d.tools.allow.is_empty(), "全工具面（兜底不预设限制）");
        assert_eq!(d.approval, "never");
        assert_eq!(d.ledger, "own");
        assert!(!d.persona.is_empty(), "任务书必须内嵌 persona");
    }

    // ── M3 续作（内部计划）──

    fn parent_for_resume(root: &str) -> SessionMeta {
        SessionMeta {
            session_id: "s1".into(), root_path: root.into(), additional_roots: Vec::new(),
            title: String::new(), posture: Posture::Agent, model: "mock/parent".into(),
            created_at: 0, last_active_at: 0, state: "active".into(),
            is_subagent: false, parent_id: None, agent_target: "water-agent:orchestrator".into(),
        }
    }

    /// 目标子会话在档事实（session/get 的 session 对象）
    fn child_meta_json(exec: &str) -> Value {
        json!({
            "sessionId": "sub-1", "rootPath": "D:/p", "title": "explore: 摸底", "posture": "fullAccess",
            "model": "mock/child", "isSubagent": true, "parentId": "s1", "state": "active",
            "execution": { "status": exec },
        })
    }

    fn resume_req() -> ResumeRequest {
        ResumeRequest { parent_turn_id: "t9".into(), sub_session: "sub-1".into(), task: "返工".into(), task_ref: None }
    }

    #[test]
    fn resume_edge_payload_anchors() {
        // subagentResume op 字段同 subagentSpawn；subagentResumed 事件同 subagentSpawned
        // + resume:true（前端据此区分同一子会话的多次运行）；首跑事件不带 resume 键
        let r = TaskRef { call_id: Some("wa-s1-tu9".into()), task_id: Some("bg-1a2b3c4d".into()) };
        assert_eq!(resume_op("t9", "sub-1", "explore", "返工", Some(&r), 7), json!({
            "op": "subagentResume", "turnId": "t9", "subSessionId": "sub-1",
            "kind": "explore", "task": "返工", "ts": 7, "callId": "wa-s1-tu9", "taskId": "bg-1a2b3c4d",
        }));
        let ev = resumed_event("sub-1", "s1", "explore", "返工", Some(&r));
        assert_eq!(ev["kind"], "subagentResumed");
        assert_eq!(ev["resume"], true);
        assert_eq!(ev["sessionId"], "sub-1");
        assert_eq!(ev["parentId"], "s1");
        assert_eq!(ev["subagentKind"], "explore");
        assert_eq!(ev["task"], "返工");
        assert_eq!(ev["taskRef"], json!({"callId": "wa-s1-tu9", "taskId": "bg-1a2b3c4d"}));
        assert!(spawned_event("sub-1", "s1", "explore", "t", None).get("resume").is_none());
        // 续作前失败：尾注照带目标子会话（模型据此重试），stop_reason=resume_failed
        let f = SubagentOutcome::resume_failed("仍在执行", " sub-1 ");
        assert!(f.failed && f.agent.is_empty());
        assert_eq!(f.sub_session_id.as_deref(), Some(" sub-1 "));
        assert!(f.content().ends_with("子会话： sub-1 \n终止原因：resume_failed\n上下文：isolated"));
    }

    #[test]
    fn last_assistant_text_scoped_to_turn() {
        let first = vec![
            MessageLine::User { ts: 1, text: "父会话：s1\n\n# 任务\n首跑".into(), turn_id: Some("t1".into()) },
            MessageLine::Assistant { ts: 2, turn_id: "t1".into(), content: vec![ContentBlock::Text { text: "首轮报告".into() }] },
            MessageLine::User { ts: 3, text: "# 任务\n续作".into(), turn_id: Some("t2".into()) },
        ];
        assert_eq!(last_assistant_text_of_turn(&first, "t1").as_deref(), Some("首轮报告"));
        // 续作 turn 尚无产出：不得把上一轮报告当成本次结果
        assert_eq!(last_assistant_text_of_turn(&first, "t2"), None);
        let resumed = vec![
            first[0].clone(), first[1].clone(), first[2].clone(),
            MessageLine::Assistant { ts: 4, turn_id: "t2".into(), content: vec![
                ContentBlock::Thinking { thinking: "想".into() }, ContentBlock::Text { text: "  ".into() }] },
            MessageLine::ToolResult { ts: 5, tool_use_id: "tu1".into(), content: "ok".into(), images: vec![], is_error: false, metadata: Default::default() },
            MessageLine::Assistant { ts: 6, turn_id: "t2".into(), content: vec![ContentBlock::Text { text: "返工报告".into() }] },
        ];
        assert_eq!(last_assistant_text_of_turn(&resumed, "t2").as_deref(), Some("返工报告"),
            "取本 turn 末条非空文本，跳过空白与 thinking");
        assert_eq!(last_assistant_text_of_turn(&resumed, "t1").as_deref(), Some("首轮报告"), "上一轮产出不被续作污染");
    }

    #[test]
    fn child_claim_exclusive_and_released() {
        let handle = Arc::new(crate::core::agent_loop::SessionHandle::new(Posture::Agent));
        let first = ChildClaim::acquire(handle.clone()).expect("首次占用必成");
        assert!(handle.busy.load(std::sync::atomic::Ordering::SeqCst));
        assert!(ChildClaim::acquire(handle.clone()).is_none(), "占用互斥");
        drop(first);
        assert!(!handle.busy.load(std::sync::atomic::Ordering::SeqCst), "drop 即释放");
        assert!(ChildClaim::acquire(handle.clone()).is_some(), "释放后可再占用");
        // 与 agent/turn/start 同一把锁：句柄已 busy（主会话 turn 在跑）即占用失败
        handle.busy.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(ChildClaim::acquire(handle.clone()).is_none());
        assert!(handle.busy.load(std::sync::atomic::Ordering::SeqCst), "占用失败不得释放他人的占用");
    }

    #[test]
    fn resume_ownership_workspace_and_state_checks() {
        let parent = parent_for_resume("D:/p");
        // 通过：本会话的直接子会话、同工作区、已结束
        assert!(check_child_meta(&parent, "sub-1", &child_meta_json("idle")).is_ok());
        // 非子会话（父会话/普通会话）
        let mut m = child_meta_json("idle");
        m["isSubagent"] = json!(false);
        let e = check_child_meta(&parent, "sub-1", &m).unwrap_err().message().to_string();
        assert!(e.contains("不是子会话"), "{e}");
        // 别家子会话 / 无父记录
        let mut m = child_meta_json("idle");
        m["parentId"] = json!("s-other");
        let e = check_child_meta(&parent, "sub-1", &m).unwrap_err().message().to_string();
        assert!(e.contains("属于父会话 s-other"), "{e}");
        let mut m = child_meta_json("idle");
        m["parentId"] = Value::Null;
        assert!(check_child_meta(&parent, "sub-1", &m).unwrap_err().message().contains("没有父会话记录"));
        // 跨工作区：逐字比较，不做斜杠/大小写归一化
        let e = check_child_meta(&parent_for_resume("D:/other"), "sub-1", &child_meta_json("idle")).unwrap_err().message().to_string();
        assert!(e.contains("不一致"), "{e}");
        let e = check_child_meta(&parent_for_resume("D:\\p"), "sub-1", &child_meta_json("idle")).unwrap_err().message().to_string();
        assert!(e.contains("不一致"), "{e}");
        // 忙碌 / 执行状态未知 / 非活跃
        let e = check_child_meta(&parent, "sub-1", &child_meta_json("running")).unwrap_err().message().to_string();
        assert!(e.contains("仍在执行"), "{e}");
        let e = check_child_meta(&parent, "sub-1", &child_meta_json("weird")).unwrap_err().message().to_string();
        assert!(e.contains("执行状态未知"), "{e}");
        let mut m = child_meta_json("idle");
        m["state"] = json!("archived");
        assert!(check_child_meta(&parent, "sub-1", &m).unwrap_err().message().contains("archived"));
    }

    #[test]
    fn spawn_record_latest_kind_and_origin_mode() {
        let ops = vec![
            json!({"op":"subagentSpawn","subSessionId":"sub-1","kind":"general-purpose","contextMode":"fork","sourceTurnId":"p-turn-1","ts":1}),
            json!({"op":"subagentSpawn","subSessionId":"sub-2","kind":"review-spawned","contextMode":"isolated","sourceTurnId":null,"ts":2}),
            // M2 之前的记录：没有 contextMode
            json!({"op":"subagentSpawn","subSessionId":"sub-3","kind":"explore","ts":3}),
            // 续作边不带 contextMode——来源模式仍取首跑边
            json!({"op":"subagentResume","subSessionId":"sub-1","kind":"general-purpose","ts":4}),
        ];
        assert_eq!(spawn_record_of(&ops, "sub-1"), Some(("general-purpose", CONTEXT_FORK, Some("p-turn-1"))));
        assert_eq!(spawn_record_of(&ops, "sub-2"), Some(("review-spawned", CONTEXT_ISOLATED, None)), "isolated 边 sourceTurnId=null");
        assert_eq!(spawn_record_of(&ops, "sub-3"), Some(("explore", CONTEXT_ISOLATED, None)), "无 contextMode 的旧记录按 isolated、无边界");
        assert_eq!(spawn_record_of(&ops, "sub-9"), None, "无派生记录");
        assert_eq!(spawn_record_of(&[], "sub-1"), None);
        assert_eq!(spawn_record_of(&[json!({"subSessionId":"sub-1","kind":""})], "sub-1"), None, "空 kind 视同无记录");
        // fork 但无历史被复制（边界为空串）→ None
        let empty_edge = vec![json!({"op":"subagentSpawn","subSessionId":"sub-5","kind":"general-purpose","contextMode":"fork","sourceTurnId":""})];
        assert_eq!(spawn_record_of(&empty_edge, "sub-5"), Some(("general-purpose", CONTEXT_FORK, None)));
    }

    #[test]
    fn resume_model_trust_rules() {
        let (st, _rx) = test_state("resume-model");
        let mut child = child_meta_json("idle");
        child["model"] = json!("mock/child");
        let pointed = "父会话：s1\n\n# 任务\n摸底";
        let legacy = "# 任务\n摸底";
        // M1 起建档（首行带指针）：档上 model 即实际执行模型
        assert_eq!(resume_model(&st, &child, Some(pointed), "mock/parent"), "mock/child");
        // M1 之前建档：按槽位链重算（未配 subagentModel → 父会话模型）
        assert_eq!(resume_model(&st, &child, Some(legacy), "mock/parent"), "mock/parent");
        // 首条消息读不到：按不可信处理
        assert_eq!(resume_model(&st, &child, None, "mock/parent"), "mock/parent");
        // 档上 model 为空：即使带指针也重算
        let mut empty = child.clone();
        empty["model"] = json!("");
        assert_eq!(resume_model(&st, &empty, Some(pointed), "mock/parent"), "mock/parent");
        // 指针判别与 render 同源
        assert!(TaskBrief::has_parent_pointer(TaskBrief::task_only("x").render(Some("s1")).unwrap().as_str()));
        assert!(!TaskBrief::has_parent_pointer(TaskBrief::task_only("x").render(None).unwrap().as_str()));
    }

    /// prepare_resume 成功路径（拦截出站帧）：session/get → 派生记录 → 首条消息，之后才
    /// 占用；返回时子会话句柄 busy、meta 取档上事实；PreparedResume drop 即释放
    #[tokio::test]
    async fn prepare_resume_claims_only_after_checks() {
        let (st, mut rx) = test_state("prepare-ok");
        st.agents.insert("water-agent:explore".into(), crate::core::agent_registry::AgentDefinition {
            kind: "json".into(), visibility: "spawned".into(), ..Default::default()
        });
        let parent = parent_for_resume("D:/p");
        let mut req = resume_req();
        req.sub_session = " sub-1 ".into();
        let s2 = st.clone();
        let p = parent.clone();
        let h = tokio::spawn(async move { prepare_resume(&s2, &p, &req).await });

        let (m, p) = reply_rpc(&st, &mut rx, "#water-session", Ok(json!({"session": child_meta_json("idle")}))).await;
        assert_eq!(m, "session/get");
        assert_eq!(p["sessionId"], "sub-1", "id 先 trim");
        assert!(st.sessions.get("sub-1").is_none(), "校验完成前不建句柄");
        let (m, p) = reply_rpc(&st, &mut rx, "#water-session", Ok(json!({"entries": [
            {"op":"subagentSpawn","subSessionId":"sub-1","kind":"explore","ts":1}]}))).await;
        assert_eq!(m, "session/getEntries");
        assert_eq!((p["rail"].as_str(), p["sessionId"].as_str()), (Some("trace"), Some("s1")), "派生记录查父会话执行轨");
        assert_eq!(p["kinds"], json!(["subagentSpawn", "subagentResume"]));
        let (m, p) = reply_rpc(&st, &mut rx, "#water-session", Ok(json!({"entries": [
            {"type":"user","text":"父会话：s1\n\n# 任务\n摸底","ts":1,"seq":1}]}))).await;
        assert_eq!(m, "session/getEntries");
        assert_eq!((p["sessionId"].as_str(), p["fromSeq"].as_u64(), p["limit"].as_u64()), (Some("sub-1"), Some(1), Some(1)),
            "首条消息只读一行");
        assert!(rx.try_recv().is_err(), "占用前不发任何写帧");

        let prepared = h.await.unwrap().unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(prepared.kind, "explore");
        assert_eq!(prepared.prompt, "# 任务\n返工", "新任务不带父会话指针（首条消息里已有）");
        assert_eq!(prepared.meta.model, "mock/child", "带指针 → 档上 model");
        assert_eq!(prepared.meta.posture, Posture::FullAccess, "posture 取档");
        assert_eq!(prepared.meta.parent_id.as_deref(), Some("s1"));
        let handle = st.sessions.get("sub-1").expect("占用须有句柄").clone();
        assert!(handle.busy.load(std::sync::atomic::Ordering::SeqCst), "prepare_resume 返回即已占用");
        drop(prepared);
        assert!(!handle.busy.load(std::sync::atomic::Ordering::SeqCst), "PreparedResume drop 即释放");
    }

    /// 校验失败矩阵（经 prepare_resume 全链路）：每条都在占用前拒绝；占用失败不释放他人占用。
    /// replies 逐条回给 session 侧 RPC；执行体提前结束即停
    async fn run_resume_rejection(
        st: &Arc<State>,
        rx: &mut tokio::sync::mpsc::Receiver<melon_protocol::Frame>,
        parent: SessionMeta,
        replies: Vec<Result<Value, String>>,
    ) -> String {
        let req = resume_req();
        let s2 = st.clone();
        let mut h = Some(tokio::spawn(async move { prepare_resume(&s2, &parent, &req).await.map(|_| ()) }));
        for r in replies {
            if let Ok(done) = tokio::time::timeout(std::time::Duration::from_millis(30), h.as_mut().unwrap()).await {
                return done.unwrap().unwrap_err().message().to_string();
            }
            reply_rpc(st, rx, "#water-session", r).await;
        }
        tokio::time::timeout(std::time::Duration::from_secs(5), h.take().unwrap())
            .await.unwrap().unwrap().unwrap_err().message().to_string()
    }

    #[tokio::test]
    async fn prepare_resume_rejections_before_claim() {
        let idle = || Ok(json!({"session": child_meta_json("idle")}));
        let ops_ok = || Ok(json!({"entries": [{"op":"subagentSpawn","subSessionId":"sub-1","kind":"explore","ts":1}]}));
        let first_ok = || Ok(json!({"entries": [{"type":"user","text":"父会话：s1\n\n# 任务\n摸底","ts":1}]}));

        // 不存在
        let (st, mut rx) = test_state("reject-404");
        let e = run_resume_rejection(&st, &mut rx, parent_for_resume("D:/p"), vec![Err("-32110: session not found".into())]).await;
        assert!(e.contains("不存在或已被删除"), "{e}");
        // 读不到（非 -32110）≠ 不存在
        let (st, mut rx) = test_state("reject-io");
        let e = run_resume_rejection(&st, &mut rx, parent_for_resume("D:/p"), vec![Err("-32010: busy".into())]).await;
        assert!(e.contains("信息读取失败"), "{e}");

        // 在档但归属/工作区/状态不符：一条 session/get 后即拒
        let mut cases: Vec<(Value, &str)> = Vec::new();
        let mut m = child_meta_json("idle");
        m["isSubagent"] = json!(false);
        cases.push((m, "不是子会话"));
        let mut m = child_meta_json("idle");
        m["parentId"] = json!("s-other");
        cases.push((m, "属于父会话 s-other"));
        cases.push((child_meta_json("running"), "仍在执行"));
        for (i, (meta, needle)) in cases.into_iter().enumerate() {
            let (st, mut rx) = test_state(&format!("reject-meta-{i}"));
            let e = run_resume_rejection(&st, &mut rx, parent_for_resume("D:/p"), vec![Ok(json!({"session": meta}))]).await;
            assert!(e.contains(needle), "{e}");
            assert!(st.sessions.get("sub-1").is_none(), "拒绝不留句柄/占用");
        }
        // 跨工作区
        let (st, mut rx) = test_state("reject-root");
        let e = run_resume_rejection(&st, &mut rx, parent_for_resume("D:/other"), vec![idle()]).await;
        assert!(e.contains("不一致"), "{e}");

        // 无派生记录 / 派生记录读不到
        let (st, mut rx) = test_state("reject-nospawn");
        let e = run_resume_rejection(&st, &mut rx, parent_for_resume("D:/p"),
            vec![idle(), Ok(json!({"entries": []}))]).await;
        assert!(e.contains("没有派生记录"), "{e}");
        let (st, mut rx) = test_state("reject-spawn-io");
        let e = run_resume_rejection(&st, &mut rx, parent_for_resume("D:/p"),
            vec![idle(), Err("-32090: ledger".into())]).await;
        assert!(e.contains("派生记录读取失败"), "{e}");

        // 定义不在册 / 非 spawned 级 / 程序式定义
        let (st, mut rx) = test_state("reject-def");
        st.agents.insert("water-agent:code".into(), crate::core::agent_registry::AgentDefinition {
            kind: "json".into(), visibility: "session".into(), ..Default::default()
        });
        st.agents.insert("water-agent:plug".into(), crate::core::agent_registry::AgentDefinition {
            kind: "plugin".into(), visibility: "spawned".into(), ..Default::default()
        });
        let spawn_with = |kind: &str| Ok(json!({"entries": [{"op":"subagentSpawn","subSessionId":"sub-1","kind":kind,"ts":1}]}));
        let e = run_resume_rejection(&st, &mut rx, parent_for_resume("D:/p"), vec![idle(), spawn_with("ghost")]).await;
        assert!(e.contains("已不在册"), "{e}");
        let (st, mut rx) = test_state("reject-vis");
        st.agents.insert("water-agent:code".into(), crate::core::agent_registry::AgentDefinition {
            kind: "json".into(), visibility: "session".into(), ..Default::default()
        });
        let e = run_resume_rejection(&st, &mut rx, parent_for_resume("D:/p"), vec![idle(), spawn_with("code")]).await;
        assert!(e.contains("不能续作") && e.contains("不可被派生"), "{e}");
        let (st, mut rx) = test_state("reject-plugin");
        st.agents.insert("water-agent:plug".into(), crate::core::agent_registry::AgentDefinition {
            kind: "plugin".into(), visibility: "spawned".into(), ..Default::default()
        });
        let e = run_resume_rejection(&st, &mut rx, parent_for_resume("D:/p"), vec![idle(), spawn_with("plug")]).await;
        assert!(e.contains("kind:plugin"), "{e}");

        // 占用失败：校验全过但句柄已忙（另一续作在跑 / 重启后尚未关账之外的进程内占用）
        let (st, mut rx) = test_state("reject-busy");
        st.agents.insert("water-agent:explore".into(), crate::core::agent_registry::AgentDefinition {
            kind: "json".into(), visibility: "spawned".into(), ..Default::default()
        });
        let holder = Arc::new(crate::core::agent_loop::SessionHandle::new(Posture::Agent));
        holder.busy.store(true, std::sync::atomic::Ordering::SeqCst);
        st.sessions.insert("sub-1".into(), holder.clone());
        let e = run_resume_rejection(&st, &mut rx, parent_for_resume("D:/p"),
            vec![idle(), ops_ok(), first_ok()]).await;
        assert!(e.contains("仍在执行"), "{e}");
        assert!(holder.busy.load(std::sync::atomic::Ordering::SeqCst), "占用失败不释放他人的占用");
        assert!(st.session_dirs.get("sub-1").is_none(), "占用失败不登记目录");
    }

    /// 出站帧拆解：请求 → (target, method, params, 回执通道)；通知（事件发布）→ None
    fn split_request(
        _st: &Arc<State>,
        frame: &melon_protocol::Frame,
    ) -> Option<(String, String, Value, String)> {
        let melon_protocol::Message::Request(req) = melon_protocol::Message::from_bytes(&frame.body).unwrap()
            else { return None };
        let call_id = req.id.as_str().expect("RPC id 应为字符串").to_string();
        Some((frame.header.target.clone().unwrap_or_default(), req.method.clone(), req.params.clone(), call_id))
    }

    /// 一批 append 里的 trace op 名
    fn ops_of(params: &Value) -> Vec<String> {
        params["entries"].as_array().map(|a| {
            a.iter().filter_map(|e| e["event"]["op"].as_str().map(String::from)).collect()
        }).unwrap_or_default()
    }

    /// 并发（验收：同一子会话的两个续作同时发起，恰有一个执行、另一个被拒，消息轨不交错）——
    /// 走完整校验链路：两者都读到「已结束」的档；先到者占用并被扣在起跑边写入上（持占用），
    /// 后到者占用失败 → resume_failed。放行后胜者进入子会话循环，随父 turn 取消收敛为
    /// user_cancel、占用释放。全程只落一条续作起跑边、只写入一次新任务
    #[tokio::test]
    async fn concurrent_resumes_exactly_one_runs() {
        let (st, mut rx) = test_state("concurrent");
        st.agents.insert("water-agent:explore".into(), crate::core::agent_registry::AgentDefinition {
            kind: "json".into(), visibility: "spawned".into(), ..Default::default()
        });
        let parent = parent_for_resume("D:/p");
        // 同一父 turn 的两次续作共用该 turn 的取消 token（工具链透传口径）
        let cancel = CancellationToken::new();
        let (mut ha, mut hb) = {
            let (sa, sb) = (st.clone(), st.clone());
            let (pa, pb) = (parent.clone(), parent.clone());
            let (ca, cb) = (cancel.clone(), cancel.clone());
            (
                tokio::spawn(async move { resume_subagent(sa, &pa, resume_req(), ca).await }),
                tokio::spawn(async move { resume_subagent(sb, &pb, resume_req(), cb).await }),
            )
        };
        let (mut a_done, mut b_done) = (false, false);
        // 胜者 Ok(outcome)（被取消收敛 user_cancel）；败者 Err(ResumeReject::Busy)——
        // 校验拒绝自 resume_subagent 起改走结构化错误（agents/send 据此回 -32202）
        let mut results: Vec<Result<SubagentOutcome, ResumeReject>> = Vec::new();
        // 被扣住的起跑边写入（胜者持占用等待于此）
        let mut held: Option<String> = None;
        let (mut edges, mut task_appends) = (0usize, 0usize);
        let mut turn_end = false;
        loop {
            tokio::select! {
                r = &mut ha, if !a_done => { results.push(r.unwrap()); a_done = true; }
                r = &mut hb, if !b_done => { results.push(r.unwrap()); b_done = true; }
                f = rx.recv() => {
                    let frame = f.expect("通道关闭");
                    let Some((target, method, params, call_id)) = split_request(&st, &frame) else { continue };
                    let ops = ops_of(&params);
                    // 扣住首条续作起跑边：此刻占用在手、turnStart 尚未落账。扣住后必须落到
                    // 循环尾的放行检查——败者可能先于这帧返回，此处 continue 会让胜者等到超时
                    if method == "session/append" && ops.iter().any(|o| o == "subagentResume") && held.is_none() {
                        edges += 1;
                        held = Some(call_id);
                    } else {
                        if method == "session/append" && ops.iter().any(|o| o == "turnStart") {
                            task_appends += 1;
                        }
                        if method == "session/append" && ops.iter().any(|o| o == "turnEnd") {
                            turn_end = true;
                        }
                        assert!(st.rpc.reply_for_test(&call_id, resume_script_reply(&target, &method, &params)).await);
                        if method == "session/append" && ops.iter().any(|o| o == "turnStart") {
                            cancel.cancel(); // 新任务刚落账 → 父 turn 取消：循环入口即收敛
                        }
                    }
                }
            }
            // 败者已返回而胜者仍被扣着（占用在手）→ 此刻验证互斥，然后放行
            if results.len() == 1 && held.is_some() {
                let handle = st.sessions.get("sub-1").expect("胜者已占用子会话句柄").clone();
                assert!(handle.busy.load(std::sync::atomic::Ordering::SeqCst), "胜者持占用期间 busy=true");
                assert_eq!(task_appends, 0, "占用期间新任务尚未写入（败者不可能交错写入）");
                assert!(st.rpc.reply_for_test(&held.take().unwrap(), Ok(json!({"fromSeq": 1, "toSeq": 2}))).await);
            }
            if a_done && b_done { break; }
        }
        assert!(held.is_none(), "被扣住的起跑边须已放行");

        assert_eq!(edges, 1, "只落一条续作起跑边");
        assert_eq!(task_appends, 1, "只有胜者写入了新任务");
        assert!(turn_end, "胜者的子会话 turn 落了 turnEnd");
        let mut rejected: Option<ResumeReject> = None;
        let mut winner: Option<SubagentOutcome> = None;
        for r in results {
            match r {
                Ok(o) => winner = Some(o),
                Err(e) => rejected = Some(e),
            }
        }
        let rejected = rejected.expect("败者应被结构化拒绝");
        assert!(rejected.message().contains("仍在执行"), "{}", rejected);
        let winner = winner.expect("胜者应有运行结果");
        assert!(winner.failed && winner.output.contains("已随主任务取消"), "{}", winner.output);
        assert_eq!((winner.sub_session_id.as_deref(), winner.agent.as_str()), (Some("sub-1"), "explore"));
        let handle = st.sessions.get("sub-1").unwrap().clone();
        assert!(!handle.busy.load(std::sync::atomic::Ordering::SeqCst), "运行结束即释放占用");
        let rec = st.turns.iter().find(|e| e.value().session_id == "sub-1").map(|e| e.value().clone())
            .expect("续作 turn 须注册（对账探测据此不误关）");
        assert_eq!((rec.status.as_str(), rec.stop_reason.as_deref()), ("cancelled", Some("user_cancel")));
    }
}
