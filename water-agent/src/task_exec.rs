// ── task/executeTool：task 工具执行体（未公开的设计文档 §6 收编回调）──
// 定义数据在 contributes/tools/task.json（静态贡献通道入 #water-tools 注册表）；
// 调用链：agent tools/call → #water-tools 执行链（guard/审批/取消发起/callStatus）
// → 本回调（run_subagent 派生 + 产出回流）。深度=1 双保险与模型槽位在此恢复——
// 链透传 subagent/model 兜底，turn_cancel 经 sessionId 关联会话句柄。

use melon_protocol::{Frame, FrameMode};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use crate::core::agent_loop::SessionHandle;
use crate::core::subagent;
use crate::protocol::{AgentError, Posture, SessionMeta};
use crate::State;

/// provider 回调形状（与 memory/skill executeTool 同构）：
/// 入参 {name, args, rootPath, sessionId, turnId, posture?, model?, subagent?, callId?}
/// → {content, isError, summary[, meta, yield]}（工具级失败用 isError 回喂，不升 RPC 错误；
/// yield.needsInput 仅 subagent_request_input 携带——内部计划 §5.2）
pub async fn execute(state: &std::sync::Arc<State>, params: Value, route_id: Option<String>) -> Value {
    // water-agent 贡献工具统一入口（water-tools chain 按 source 映射回调
    // task/executeTool）：todo 族分发对应执行体（批2）
    let tool = params["name"].as_str().unwrap_or("").to_string();
    match tool.as_str() {
        "todo_write" | "todo_read" => {
            return crate::todo_exec::execute(state, params).await;
        }
        "task_output" => {
            let task_id = params["args"]["taskId"].as_str().unwrap_or("").trim().to_string();
            if task_id.is_empty() {
                return err_content("缺少 taskId 参数（task 后台派发返回的 id）。");
            }
            let Some(e) = state.background_tasks.get(&task_id) else {
                return err_content(&format!("任务 '{task_id}' 不存在（id 有误或进程已重启）。"));
            };
            let v = e.value().clone();
            drop(e);
            let status = v["status"].as_str().unwrap_or("running");
            let kind = task_kind_label(&v);
            let content = match status {
                "running" => format!("任务 '{task_id}'（{kind}）仍在运行——可继续其他工作，稍后再查。"),
                "done" => format!("任务 '{task_id}'（{kind}）已完成。产出：\n{}", v["result"].as_str().unwrap_or("")),
                // 待确认（needs_input）：终态但可续跑——表项 result 已含标记与问题块
                "needs_input" => format!(
                    "任务 '{task_id}'（{kind}）等待确认：请先向用户转述问题，决定后用 task_resume 续作。\n{}",
                    v["result"].as_str().unwrap_or("")
                ),
                "failed" => format!("任务 '{task_id}'（{kind}）失败：{}", v["result"].as_str().unwrap_or("")),
                other => format!("任务 '{task_id}' 状态异常（{other}）。"),
            };
            let mut r = json!({ "content": content, "isError": false, "summary": format!("task_output {status}") });
            // 终态结构化 meta（M4 展示通道）：后台任务完成时随表项存档——task_output 卡
            //（后台派发的结果落点）据此获得子会话入口/终止原因/上下文模式，与同步 task 卡同形
            if let Some(meta) = v.get("meta").filter(|m| m.is_object()) {
                r["meta"] = meta.clone();
            }
            return r;
        }
        // subagent_request_input（内部计划 §5.2）：快路径——执行端硬拒与参数
        // 校验在分支内，通过即回 yield.needsInput（loop 据此以 needs_input 结束子代理 turn）
        "subagent_request_input" => return request_input_exec(&params),
        // 长调用（task / task_resume）走下方慢路径——不能并入上面的快路径分支：
        // 那里没有心跳，超过空闲 TTL（默认 5 分钟）会被路由判死、回包丢失
        "task" | "task_resume" => {}
        _ => return err_content("task/executeTool 只服务 task/todo 工具。"),
    }
    // 深度=1 不变量（双保险——子代理工具面本就裁掉派发类工具）
    if params["subagent"].as_bool().unwrap_or(false) {
        return err_content(if tool == "task" {
            "子代理不可再派生子代理（深度=1 不变量）。"
        } else {
            "子代理不可续作子会话（深度=1 不变量）。"
        });
    }
    // M2（未公开的设计文档 §6 spawn 泛化）：type 接受任意在册 agent 名——
    // explore/review 为出厂，第三方随 contributes/agents/ 注册
    let agent_name = if tool == "task" {
        match params["args"]["type"].as_str().filter(|s| !s.is_empty()) {
            Some(n) => Some(n.to_string()),
            None => return err_content("缺少 type 参数（agent 名——agent/list 可查）。"),
        }
    } else {
        None
    };
    // 任务书（内部计划 M1）：task 必填 + 可选 handoff（handoff 内严格校验，
    // 顶层维持宽松）；长度上限在此把关——超限在触达 session 侧、建子会话/占用之前报错
    let brief = match subagent::TaskBrief::parse(&params["args"]) {
        Ok(b) => b,
        Err(e) => return err_content(&e),
    };
    if let Err(e) = brief.body() {
        return err_content(&e);
    }
    // 派发上下文模式（M2）：缺省 isolated，须在词表内；能力闸门同样在调度层快速失败
    // （必保闸门 3：定义解析 + allowedContextModes 校验先于任何出站帧——执行端
    // run_subagent 仍权威复核，两处同一份 check_context_mode）
    let context_mode = match subagent::parse_context_mode(&params["args"]["contextMode"]) {
        Ok(m) => m,
        Err(e) => return err_content(&e),
    };
    let root_path = params["rootPath"].as_str().unwrap_or("").to_string();
    if let Some(name) = &agent_name {
        if let Some(def) = crate::core::agent_registry::resolve_for_root(state, name, &root_path) {
            if let Err(e) = subagent::check_context_mode(&context_mode, name, &def) {
                return err_content(&e);
            }
        }
    }
    // 续作目标子会话 id 前置校验（快速失败）：空白拒绝不再经一跳自路由——回流与直调
    // 时代逐字节一致（resume_failed + 空 id 的尾注形态，经 sync_result_resume 组装）
    if tool == "task_resume"
        && params["args"]["sessionId"].as_str().map(str::trim).unwrap_or("").is_empty()
    {
        let outcome = subagent::SubagentOutcome::resume_failed(
            "缺少 sessionId 参数（要续作的子会话 id——见 task 结果尾注「子会话：」一行）。",
            "",
        );
        return sync_result_resume(&outcome);
    }

    let session_id = params["sessionId"].as_str().unwrap_or("").to_string();
    let turn_id = params["turnId"].as_str().unwrap_or("").to_string();
    let posture: Posture = params["posture"].as_str()
        .and_then(|s| serde_json::from_value(json!(s)).ok())
        .unwrap_or(Posture::Ask);
    // 模型槽位：链透传优先，缺省回落 agent-config defaultModel（客户端直调场景）
    let model = params["model"].as_str().filter(|s| !s.is_empty()).map(String::from)
        .unwrap_or_else(|| default_model(state));
    // 取消联动：turn token 在 run_turn 开始时存入会话句柄——interrupt 即时收敛子代理
    let cancel = state.sessions.get(&session_id).map(|h| h.clone())
        .and_then(|h: std::sync::Arc<SessionHandle>| h.turn_cancel.lock().unwrap().clone())
        .unwrap_or_else(CancellationToken::new);

    // 瞬态父会话（durable meta 在 #water-session；此处仅透传子代理执行所需字段）。
    // 父会话指针先行算出（session_id 随即移入瞬态父会话对象）
    let parent = transient_parent(
        session_id.clone(),
        root_path,
        posture,
        model,
    );
    // 派发关联键：链透传 callId（有则填）——随子代理 spawn/done 事件与账本 op 落出，
    // 前端 task 卡据此精确关联（后台另带 taskId=bg-*）
    let call_id = params["callId"].as_str().filter(|c| !c.is_empty()).map(String::from);
    let parent_session = (!session_id.is_empty()).then(|| session_id.clone());
    let task_ref = || subagent::TaskRef { call_id: call_id.clone(), task_id: None };
    let dispatch = if tool == "task_resume" {
        // 续作（内部计划 M3）：目标子会话 id 取自模型参数；归属/工作区/
        // 忙碌校验与定义回查在 resume_subagent 占用前完成
        Dispatch::Resume(subagent::ResumeRequest {
            parent_turn_id: turn_id,
            sub_session: params["args"]["sessionId"].as_str().unwrap_or("").trim().to_string(),
            task: brief.task.clone(),
            task_ref: Some(task_ref()),
        })
    } else {
        // 统一派发请求（内部计划 M1）：task 工具路径的 sessionId 即真实父会话——
        // 任务书首行带父会话指针，子代理凭它按需查阅
        Dispatch::Spawn(subagent::SpawnRequest {
            parent_turn_id: turn_id,
            agent: agent_name.unwrap_or_default(),
            brief,
            parent_session,
            context_mode,
            task_ref: Some(task_ref()),
        })
    };
    // 批5 后台派发：立即返回 taskId，子代理在 spawn 里跑（cancel 联动不变——
    // interrupt 即时收敛）；完成写表 + onSessionEvent kind=taskDone
    if params["args"]["background"].as_bool().unwrap_or(false) {
        return spawn_background(state.clone(), parent, dispatch, cancel).await;
    }
    run_sync(state.clone(), parent, dispatch, route_id, cancel).await
}

/// 瞬态父会话（durable meta 在 #water-session；此处仅透传子代理执行所需字段）
fn transient_parent(session_id: String, root_path: String, posture: Posture, model: String) -> SessionMeta {
    SessionMeta {
        session_id,
        root_path,
        additional_roots: Vec::new(),
        title: String::new(),
        posture,
        model,
        created_at: 0,
        last_active_at: 0,
        state: "active".into(),
        is_subagent: false,
        parent_id: None,
        agent_target: "water-agent:code".into(),
    }
}

/// 派发类工具的执行体：首跑（task）/ 续作（task_resume）——长调用形态、后台表、
/// 取消联动对两者一视同仁，差别只在契约方法与参数形状。调度层不再直调执行体
///（run_subagent / resume_subagent）：统一经 Router 自路由调 #water-agent 的 agents/*
///（内部计划 §3.2，json/plugin 的区分只在执行端一处）
enum Dispatch {
    Spawn(subagent::SpawnRequest),
    Resume(subagent::ResumeRequest),
}

impl Dispatch {
    /// 统一契约方法（内部计划 D1）
    fn method(&self) -> &'static str {
        match self {
            Self::Spawn(_) => "agents/execute",
            Self::Resume(_) => "agents/send",
        }
    }

    /// 契约参数（§4.2 / §4.3）：posture 由调用点显式给出（链透传的父姿态——缺省
    /// 会把调用点从 Agent 拉回 ask）；taskRef 随行（后台派发的 taskId 已由
    /// spawn_background 预填进请求，此处带出供执行端登记取消表）
    fn to_rpc_params(&self, parent: &SessionMeta, background: bool) -> Value {
        match self {
            Self::Spawn(req) => {
                let mut p = req.brief.to_wire();
                p["agent"] = json!(&req.agent);
                p["contextMode"] = json!(&req.context_mode);
                p["rootPath"] = json!(&parent.root_path);
                p["parentSessionId"] = json!(&parent.session_id);
                p["parentTurnId"] = json!(&req.parent_turn_id);
                p["model"] = json!(&parent.model);
                p["posture"] = serde_json::to_value(parent.posture).unwrap_or(json!("ask"));
                p["background"] = json!(background);
                if let Some(r) = &req.task_ref { put_task_ref_param(&mut p, r); }
                p
            }
            Self::Resume(req) => {
                let mut p = json!({
                    "subSessionId": req.sub_session.trim(),
                    "parentSessionId": &parent.session_id,
                    "parentTurnId": &req.parent_turn_id,
                    "task": &req.task,
                    "posture": serde_json::to_value(parent.posture).unwrap_or(json!("ask")),
                    "background": background,
                });
                if !parent.model.is_empty() { p["model"] = json!(&parent.model); }
                if let Some(r) = &req.task_ref { put_task_ref_param(&mut p, r); }
                p
            }
        }
    }
}

/// taskRef wire 载荷（有则填：内层 callId/taskId 同理，None 不出键）
fn put_task_ref_param(p: &mut Value, r: &subagent::TaskRef) {
    let mut v = json!({});
    if let Some(c) = &r.call_id { v["callId"] = json!(c); }
    if let Some(t) = &r.task_id { v["taskId"] = json!(t); }
    p["taskRef"] = v;
}

/// 后台表条目的 kind 展示标签：续作在定义回查前 kind 留空，按「续作」展示
fn task_kind_label(entry: &Value) -> String {
    match entry["kind"].as_str() {
        Some(k) if !k.is_empty() => k.to_string(),
        _ => "续作".to_string(),
    }
}

/// 同步派发/续作（长调用响应方契约，未公开的设计文档 §4）：任务期间每 ≤30s 发 Mode:heartbeat
/// （组装 route_id，router 只续期不回投）——调用方空闲 TTL 由其维持，task 调用无
/// 总时长硬限（#381 参数已退役）。drop 即停（RAII）。
/// 契约 4：route_id → 本跳取消令牌记账（cancel 帧按帧头反查中止该任务；任务终了移除）。
/// 调度层自身直调执行体已拆除：内层是 agents/execute|send 的自路由长调用（跳 ②），
/// 本函数持有的心跳/路由登记是跳 ①（#water-tools → task/executeTool）的响应方义务
/// RAII 路由/取消表注销守卫：任一早退或 panic 路径自动从 task_routes / task_cancels 移除，
/// 避免长调用表项泄漏（与 spawn_heartbeat 的 DropGuard 对称）
pub(crate) struct RouteCleanupGuard {
    state: std::sync::Arc<State>,
    route_id: Option<String>,
    task_id: Option<String>,
}

impl RouteCleanupGuard {
    pub(crate) fn new(
        state: std::sync::Arc<State>,
        route_id: Option<String>,
        task_id: Option<String>,
    ) -> Self {
        Self { state, route_id, task_id }
    }
}

impl Drop for RouteCleanupGuard {
    fn drop(&mut self) {
        if let Some(rid) = &self.route_id {
            self.state.task_routes.remove(rid);
        }
        if let Some(tid) = &self.task_id {
            self.state.task_cancels.remove(tid);
        }
    }
}

async fn run_sync(
    state: std::sync::Arc<State>,
    parent: SessionMeta,
    dispatch: Dispatch,
    route_id: Option<String>,
    cancel: CancellationToken,
) -> Value {
    let route_key = route_id.filter(|r| !r.is_empty());
    let _hb = route_key.clone().map(|rid| spawn_heartbeat(state.tx.clone(), rid));
    let hop = CancellationToken::new();
    if let Some(rid) = &route_key {
        state.task_routes.insert(rid.clone(), hop.clone());
    }
    let _cleanup = RouteCleanupGuard::new(state.clone(), route_key, None);
    let resume = matches!(dispatch, Dispatch::Resume(_));
    let resume_sub = match &dispatch {
        Dispatch::Resume(req) => req.sub_session.trim().to_string(),
        _ => String::new(),
    };
    let method = dispatch.method();
    let params = dispatch.to_rpc_params(&parent, false);
    let mut r = call_agents_with_cancel(&state, method, params, &cancel, Some(&hop)).await;
    // agents/send 的校验拒绝（-32200/-32201/-32202/-32203）与本地失败：按 resume_failed
    // 重建——目标子会话已知，尾注照带（与进程内直调时代 prepare_resume Err →
    // SubagentOutcome::resume_failed 同口径；消息原文由码前缀剥离还原）
    if resume && r.stop_reason == "spawn_failed" {
        r = subagent::SubagentOutcome::resume_failed(r.output, resume_sub);
    }
    if resume { sync_result_resume(&r) } else { sync_result(&r.agent, &r) }
}

/// agents/* 的调度侧长调用（跳 ② 发起方；内部计划 §4.7 取消链）：
/// timeout 0（不限时）+ 与取消令牌竞争——父 turn 令牌（interrupt 级联）或本跳令牌
/// （abort_turn_on_route 命中跳 ①）任一触发，即向内层发 Mode: cancel 并等待执行端
/// 以 user_cancel 收敛（有界宽限）：终态响应带回 subSessionId/stopReason，工具结果
/// 与进程内直调时代逐字节一致。宽限超时才放弃 future（melon-rpc RAII 守卫补发
/// cancel，CA-5 幂等）并合成无尾注的取消结果。
/// 返回 SubagentOutcome：Ok 响应按字段重建；Err（子代理协议错误码）剥「{code}: 」
/// 前缀还原原文——四个子代理码的 Display 即消息原文（protocol.rs 契约）
async fn call_agents_with_cancel(
    state: &std::sync::Arc<State>,
    method: &str,
    params: Value,
    primary_cancel: &CancellationToken,
    secondary_cancel: Option<&CancellationToken>,
) -> subagent::SubagentOutcome {
    // timeout_secs=0 = 不限总时长（未公开的设计文档 §4.1）：回程路由由执行端心跳维持，
    // 空闲判死由 Router route_idle_ttl 负责
    let request = state.rpc.request(SELF_RPC_TARGET, method, params, 0);
    let raw = request.raw.clone().unwrap_or_default();
    let mut call = match state.rpc.call_with(request) {
        Ok(f) => f,
        Err(e) => return rpc_err_outcome(format!("{e}")),
    };
    tokio::select! {
        _ = primary_cancel.cancelled() => {}
        _ = async {
            match secondary_cancel {
                Some(t) => { t.cancelled().await; }
                None => { std::future::pending::<()>().await; }
            }
        } => {}
        resp = &mut call => {
            return rpc_result_outcome(await_call(resp));
        }
    }
    // 取消触发：发 Mode: cancel（保留 pending 等终态——规范 D1「显式取消继续等」），
    // 执行端把子代理 turn 收敛为 user_cancel 后照常 Mode: final，回流带子会话尾注
    let _ = state.rpc.cancel(&raw);
    match tokio::time::timeout(CANCEL_GRACE, &mut call).await {
        Ok(resp) => rpc_result_outcome(await_call(resp)),
        Err(_) => {
            // 执行端宽限期内未收敛：放弃等待（RAII 补发 cancel），合成无尾注取消结果
            // ——子会话 id 无从得知（原请求已被取消），与「从未建会话」同形
            subagent::SubagentOutcome::cancelled(None)
        }
    }
}

/// CallFuture 终态 → 插件家族字符串错误形（与 call_plugin_rpc 同一映射：
/// RpcError → "{code}: {message}"，本地失败 → 固定文案）
fn await_call(resp: Result<melon_rpc::CallOutput, melon_rpc::CallError>) -> Result<Value, String> {
    resp.map(|o| o.result).map_err(|e| melon_rpc::plugin::call_error_string(&e, SELF_RPC_TARGET))
}

/// 取消后等待执行端收敛的宽限：子代理 loop 在采样/工具边界响应取消（毫秒级），
/// 防御上限 30s——超时即放弃并合成无尾注结果，不悬挂调度层
const CANCEL_GRACE: std::time::Duration = std::time::Duration::from_secs(30);

/// agents/* 出站目标：调度层恒调 #water-agent（agent 注册表在本插件；
/// kind:plugin 的转发是执行端义务，见 subagent::run_plugin_agent）
const SELF_RPC_TARGET: &str = "#water-agent";

/// agent/invoke 与自愈 diagnose 的自路由调用（跳 ② 发起方，单令牌竞争）：
/// call_agents_with_cancel 的单令牌封装——取消即向内层发 Mode: cancel 并宽限等待收敛
pub(crate) async fn invoke_agents_execute(
    state: &std::sync::Arc<State>,
    params: Value,
    cancel: &CancellationToken,
) -> subagent::SubagentOutcome {
    call_agents_with_cancel(state, "agents/execute", params, cancel, None).await
}

/// Ok 响应 → SubagentOutcome（字段重建）：output=去尾注正文、stopReason、subSessionId、
/// contextMode、sourceTurnId、agent、question 原样带回；failed = 非
/// done/max_turns/needs_input（与 outcome_of 同口径）。重建后走既有 sync_result/sync_result_resume——回流文本、
/// summary、isError、meta.subagent 与进程内直调时代逐字节一致
fn rpc_result_outcome(resp: Result<Value, String>) -> subagent::SubagentOutcome {
    match resp {
        Ok(v) => {
            let stop_reason = v["stopReason"].as_str().unwrap_or("error").to_string();
            let status_ok = matches!(
                v["status"].as_str(),
                Some("done") | Some("max_turns") | Some("needs_input")
            );
            subagent::SubagentOutcome {
                output: v["output"].as_str().unwrap_or("").to_string(),
                sub_session_id: v["subSessionId"].as_str().filter(|s| !s.is_empty()).map(String::from),
                failed: !status_ok,
                question: v["question"].as_object().map(|q| Value::Object(q.clone())),
                context_mode: v["contextMode"].as_str().unwrap_or(subagent::CONTEXT_ISOLATED).to_string(),
                source_turn_id: v["sourceTurnId"].as_str().map(String::from),
                agent: v["agent"].as_str().unwrap_or("").to_string(),
                stop_reason,
            }
        }
        Err(e) => rpc_err_outcome(e),
    }
}

/// Err（RPC 错误字符串）→ 失败 Outcome：剥「{code}: 」码前缀还原执行端原文。
/// execute 路径失败即 spawn_failed（无子会话）；send 路径的校验拒绝由调用方
/// 按 resume_failed 重建
fn rpc_err_outcome(err: String) -> subagent::SubagentOutcome {
    subagent::SubagentOutcome::spawn_failed(strip_rpc_code_prefix(&err))
}

/// 剥 RPC 错误字符串的「-{code}: 」前缀（melon-rpc call_error_string 形如
/// "-32200: 子会话不存在…"）：子代理协议段四个码的 Display 即消息原文，剥掉码前缀
/// 即逐字节还原；无前缀（本地失败如 "call timeout"）原样返回
fn strip_rpc_code_prefix(err: &str) -> String {
    if let Some((code, msg)) = err.split_once(": ") {
        let digits = code.strip_prefix('-').unwrap_or("");
        if !digits.is_empty() && digits.chars().all(|c| c.is_ascii_digit()) {
            return msg.to_string();
        }
    }
    err.to_string()
}

/// 心跳定时器（未公开的设计文档 §4 响应方契约）：每 ≤30s 发一帧 Mode:heartbeat；
/// 返回 DropGuard，句柄 drop 即自动 cancel 停止——同步任务结束或早退时随作用域离开即停，
/// 不泄漏后台任务（裸 CancellationToken drop 不会 cancel）。
/// agents/* 执行端（handlers.rs 自路由跳 ②）复用同一份心跳实现
pub(crate) fn spawn_heartbeat(
    tx: tokio::sync::mpsc::Sender<Frame>,
    route_id: String,
) -> tokio_util::sync::DropGuard {
    spawn_heartbeat_every(tx, route_id, std::time::Duration::from_secs(30))
}

/// 可配间隔版本（测试注入短间隔）
fn spawn_heartbeat_every(
    tx: tokio::sync::mpsc::Sender<Frame>,
    route_id: String,
    interval: std::time::Duration,
) -> tokio_util::sync::DropGuard {
    let stop = tokio_util::sync::CancellationToken::new();
    let token = stop.clone();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        // Delay 语义：调度卡顿后顺延而非连环补发（心跳无积压补发的意义）
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await; // 首个立即 tick 跳过
        loop {
            tokio::select! {
                _ = token.cancelled() => break,
                _ = ticker.tick() => {
                    let mut frame = Frame::with_route_id(&route_id, b"{}".to_vec());
                    frame.header.mode = Some(FrameMode::Heartbeat);
                    if tx.send(frame).await.is_err() {
                        break; // 出站通道关闭：插件在停机
                    }
                }
            }
        }
    });
    stop.drop_guard()
}

fn err_content(msg: &str) -> Value {
    json!({ "content": msg, "isError": true, "summary": "error" })
}

/// subagent_request_input 执行分支（内部计划 §5.2）：子代理向主代理请求人工确认。
/// 执行端硬拒——params.subagent != true 直接 isError（主代理 schema 本就不可见；主代理
/// 误调只得到一条普通失败 ToolResult，不影响主 turn 终态）。参数校验失败同样回普通
/// isError 让子代理修正、不终止；通过则回 {content, isError:false, summary,
/// yield.needsInput}——工具结果正常入轨（toolUse/toolResult 配对合法），loop 据 yield
/// 以 stopReason=needs_input 结束本子代理 turn
pub(crate) fn request_input_exec(params: &Value) -> Value {
    if !params["subagent"].as_bool().unwrap_or(false) {
        return err_content(
            "subagent_request_input 只能由子代理调用：主代理请直接向用户提问（自然语言转述即可），无需该工具。",
        );
    }
    let args = &params["args"];
    let summary = args["summary"].as_str().unwrap_or("").trim().to_string();
    if summary.is_empty() {
        return err_content("缺少 summary 参数（一两句话说明已完成什么、卡在哪里、需要主代理决定什么）。");
    }
    if summary.chars().count() > SUMMARY_MAX_CHARS {
        return err_content(&format!("summary 过长（上限 {SUMMARY_MAX_CHARS} 字符）——请精炼为请求摘要。"));
    }
    let question = match normalize_question(args) {
        Ok(q) => q,
        Err(e) => return err_content(&e),
    };
    json!({
        "content": "已将待确认问题提交主代理，本轮在此暂停——主代理确认后会用新任务消息把决定送回本会话，届时在此基础上继续。",
        "isError": false,
        "summary": "等待主代理确认",
        "yield": { "needsInput": { "summary": summary, "question": question } },
    })
}

const SUMMARY_MAX_CHARS: usize = 1000;
const TITLE_MAX_CHARS: usize = 300;
const CONTEXT_MAX_CHARS: usize = 2000;
const OPTION_ID_MAX_CHARS: usize = 40;
const OPTION_LABEL_MAX_CHARS: usize = 200;
const OPTION_DESC_MAX_CHARS: usize = 500;
const OPTIONS_MIN: usize = 2;
const OPTIONS_MAX: usize = 4;

/// 字符串参数读取（trim；缺失/null/空白 → None；超长/非字符串 → Err）
fn text_arg(v: &Value, key: &str, max_chars: usize) -> Result<Option<String>, String> {
    match v.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => {
            let s = s.trim();
            if s.is_empty() {
                return Ok(None);
            }
            if s.chars().count() > max_chars {
                return Err(format!("{key} 过长（上限 {max_chars} 字符）。"));
            }
            Ok(Some(s.to_string()))
        }
        Some(_) => Err(format!("{key} 须为字符串。")),
    }
}

/// question 结构校验与归一（§5.2 步骤 2）：kind=choice|confirm|input（缺失时按有无 ≥2 项
/// options 推断）；title 必填；choice 须 options 2–4 项且 id/label 非空、id 唯一，
/// recommendedOptionId 须命中选项；confirm/input 无选项（多给的 options 忽略）。
/// 布尔位：multiSelect 仅 choice 有效（confirm/input 多给即丢——单题无「多选」语义，
/// 下游映射 selectionMode 不得被污染）；allowFreeText 三种 kind 均保留。
/// 归一后的对象即对主代理/前端展示的结构（question_block 渲染模型可见问题块）
pub(crate) fn normalize_question(args: &Value) -> Result<Value, String> {
    let kind = match args["kind"].as_str().map(str::trim).filter(|k| !k.is_empty()) {
        Some(k) => k.to_lowercase(),
        None if args["options"].as_array().map(|o| o.len() >= OPTIONS_MIN).unwrap_or(false) => "choice".to_string(),
        None => "input".to_string(),
    };
    let kind = match kind.as_str() {
        k @ ("choice" | "confirm" | "input") => k,
        _ => return Err("kind 须为 choice（选项）、confirm（是否确认）或 input（自由输入）之一。".into()),
    };
    let title = text_arg(args, "title", TITLE_MAX_CHARS)?
        .ok_or_else(|| "缺少 title 参数（一句话写清要确认的问题）。".to_string())?;
    let mut q = json!({ "kind": kind, "title": title });
    if let Some(ctx) = text_arg(args, "context", CONTEXT_MAX_CHARS)? {
        q["context"] = json!(ctx);
    }
    if kind == "choice" {
        let opts = args["options"]
            .as_array()
            .ok_or_else(|| format!("kind=choice 须提供 options（{OPTIONS_MIN}–{OPTIONS_MAX} 项，每项含 id 与 label）。"))?;
        if !(OPTIONS_MIN..=OPTIONS_MAX).contains(&opts.len()) {
            return Err(format!(
                "kind=choice 的 options 须为 {OPTIONS_MIN}–{OPTIONS_MAX} 项（当前 {} 项）；选项更多请拆成多个问题或改用 input。",
                opts.len()
            ));
        }
        let mut ids: Vec<String> = Vec::new();
        let mut items: Vec<Value> = Vec::new();
        for o in opts {
            if !o.is_object() {
                return Err("options 每项须为对象 {id, label, description?}。".into());
            }
            let id = text_arg(o, "id", OPTION_ID_MAX_CHARS)?
                .ok_or_else(|| "options 每项须有非空 id（用于回传所选选项）。".to_string())?;
            let label = text_arg(o, "label", OPTION_LABEL_MAX_CHARS)?
                .ok_or_else(|| "options 每项须有非空 label（给用户看的选项名）。".to_string())?;
            if ids.iter().any(|x| x == &id) {
                return Err(format!("options 的 id 须唯一（重复：{id}）。"));
            }
            ids.push(id.clone());
            let mut item = json!({ "id": id, "label": label });
            if let Some(d) = text_arg(o, "description", OPTION_DESC_MAX_CHARS)? {
                item["description"] = json!(d);
            }
            items.push(item);
        }
        q["options"] = json!(items);
        if args["multiSelect"].as_bool() == Some(true) {
            q["multiSelect"] = json!(true);
        }
        if let Some(rec) = text_arg(args, "recommendedOptionId", OPTION_ID_MAX_CHARS)? {
            if !ids.iter().any(|x| x == &rec) {
                return Err(format!("recommendedOptionId（{rec}）须是 options 之一的 id。"));
            }
            q["recommendedOptionId"] = json!(rec);
        }
    }
    if args["allowFreeText"].as_bool() == Some(true) {
        q["allowFreeText"] = json!(true);
    }
    Ok(q)
}

/// 同步派发回流（SubagentOutcome → provider 回调形状）：content=带尾注的回流全文
/// （子会话 id 对模型可见——task_resume 据此续作）、summary="task {agent} 完成"；
/// 失败分支 isError=true、summary="error"（与此前 Err 分支同形）。
/// meta.subagent（M4 展示通道）：子会话已创建时带结构化元数据——经 #water-tools →
/// 时间线结果 result.meta 持久；无子会话不出字段
fn sync_result(agent_name: &str, o: &subagent::SubagentOutcome) -> Value {
    let mut r = json!({
        "content": o.content(),
        "isError": o.failed,
        "summary": result_summary("task", agent_name, o),
    });
    if let Some(meta) = o.subagent_meta() {
        r["meta"] = meta;
    }
    r
}

/// 同步续作回流（M3）：与 sync_result 同形，summary 工具名为 task_resume
fn sync_result_resume(o: &subagent::SubagentOutcome) -> Value {
    let mut r = json!({
        "content": o.content(),
        "isError": o.failed,
        "summary": result_summary("task_resume", &o.agent, o),
    });
    if let Some(meta) = o.subagent_meta() {
        r["meta"] = meta;
    }
    r
}

/// 工具结果 summary（时间线工具卡头部行）：失败 "error"；待确认「{tool} {agent} 待确认」
/// （needs_input——终态但可续跑，不是失败）；完成「{tool} {agent} 完成」
fn result_summary(tool: &str, agent_name: &str, o: &subagent::SubagentOutcome) -> String {
    if o.failed {
        return "error".to_string();
    }
    if o.stop_reason == "needs_input" {
        return format!("{tool} {agent_name} 待确认");
    }
    format!("{tool} {agent_name} 完成")
}

/// 后台派发/续作（批5；M3 续作同表）：spawn 跑执行体，完成写 background_tasks 表 +
/// 父会话账本 taskDone op + onSessionEvent kind=taskDone（前端可感知）；立即返回
/// taskId 给模型轮询（task_output）。取消语义与同步一致（turn_cancel 联动——interrupt 收敛）。
/// 跨 turn 生命周期：turn 结束后子代理继续跑（这正是后台的意义）；
/// 内存表为进程快照（重启即失效）——重启后对账走账本 taskDone op（agent/taskStatus）。
async fn spawn_background(
    state: std::sync::Arc<State>,
    parent: SessionMeta,
    mut dispatch: Dispatch,
    cancel: CancellationToken,
) -> Value {
    let task_id = format!("bg-{}", &uuid::Uuid::new_v4().simple().to_string()[..8]);
    let started = chrono::Utc::now().timestamp_millis();
    let resume = matches!(dispatch, Dispatch::Resume(_));
    // 展示字段：首跑的 kind 即派生目标；续作的定义名要等回查（完成后由 outcome 回填），
    // 在跑期间按「续作」展示
    let (kind_disp, task_disp, target_disp, parent_sid, turn_id) = match &dispatch {
        Dispatch::Spawn(r) => (
            r.agent.clone(), r.brief.task.clone(), String::new(),
            parent.session_id.clone(), r.parent_turn_id.clone(),
        ),
        Dispatch::Resume(r) => (
            String::new(), r.task.clone(), r.sub_session.trim().to_string(),
            parent.session_id.clone(), r.parent_turn_id.clone(),
        ),
    };
    let mut entry = json!({
        "taskId": &task_id, "kind": &kind_disp, "task": &task_disp,
        "status": "running", "startedAt": started,
        // 归属过滤（内部计划 §4.4）：后台表条目在派发时补父会话与提供方——
        // agents/status 只回本父会话派发的任务；调度层恒调 #water-agent，Phase 1
        // plugin 恒为本插件（kind:plugin 的贡献者转发在执行端，不经后台表）
        "parentSessionId": &parent_sid, "plugin": SELF_RPC_TARGET,
    });
    if resume { entry["resume"] = json!(true); }
    state.background_tasks.insert(task_id.clone(), entry);
    let st = state.clone();
    let tid = task_id.clone();
    let kind_fallback = kind_disp.clone();
    // 后台派发的关联键：链透传 callId + taskId=bg-*（前端据此与 taskDone 精确关联）
    let call_id = match &mut dispatch {
        Dispatch::Spawn(r) => r.task_ref.take(),
        Dispatch::Resume(r) => r.task_ref.take(),
    }.and_then(|r| r.call_id);
    let task_ref = Some(subagent::TaskRef { call_id, task_id: Some(task_id.clone()) });
    match &mut dispatch {
        Dispatch::Spawn(r) => r.task_ref = task_ref,
        Dispatch::Resume(r) => r.task_ref = task_ref,
    }
    let method = dispatch.method();
    let resume_sub = match &dispatch {
        Dispatch::Resume(req) => req.sub_session.trim().to_string(),
        _ => String::new(),
    };
    // background=true 仅随行记录（Phase 1 零行为回归）：执行端始终运行到终态再返回，
    // 「立即返回 + agent/onSubagentCompleted 完成投递」形态随 Phase 3 落地
    let params = dispatch.to_rpc_params(&parent, true);
    tokio::spawn(async move {
        // 后台派发的 RPC 调用已随 taskId 立即终态返回，Router 不再保留该 route_id，
        // 此处不再对已销毁的 route_id 发心跳（避免触发 renew on missing route）。
        // 长调用与父 turn 令牌竞争（interrupt 即时收敛——取消链语义与同步派发一致）
        let mut outcome = call_agents_with_cancel(&st, method, params, &cancel, None).await;
        // agents/send 校验拒绝与本地失败：按 resume_failed 重建（与同步派发 run_sync
        // 同一口径——目标子会话已知，taskDone 尾注照带；消息经码前缀剥离还原原文）
        if resume && outcome.stop_reason == "spawn_failed" {
            outcome = subagent::SubagentOutcome::resume_failed(outcome.output, resume_sub);
        }
        // 回查前失败的定义名为空：首跑回落派生目标名（与此前口径一致），续作按「续作」
        let kind = if outcome.agent.is_empty() {
            if resume { "续作".to_string() } else { kind_fallback }
        } else {
            outcome.agent.clone()
        };
        finish_background(&st, &parent_sid, &turn_id, &tid, &kind, &task_disp, &outcome, started).await;
    });
    if resume {
        json!({
            "content": format!("后台续作已派发（id={task_id}，子会话={target_disp}）。可继续其他工作；完成会推送 taskDone 事件，随时用 task_output（参数 taskId）查询结果。"),
            "isError": false,
            // summary 同样把 bg-* id 放在末尾（前端按「最后一个 bg-*」提取 taskId）
            "summary": format!("后台续作 {task_id}"),
        })
    } else {
        json!({
            "content": format!("后台任务已派发（id={task_id}，agent={kind_disp}）。可继续其他工作；完成会推送 taskDone 事件，随时用 task_output（参数 taskId）查询结果。"),
            "isError": false,
            // summary 携带 taskId：toolCall result 的 summary 达前端工具卡（content 只给
            // 模型）——前端据此与 taskDone 精确关联，不再退化为类型+顺序匹配
            "summary": format!("后台派发 {kind_disp} {task_id}"),
        })
    }
}

/// 后台终态收敛：写表 → 父会话账本 taskDone op → taskDone 事件（先落盘后发通知）。
/// 表内 result 为带尾注的回流全文（与同步派发同一口径——后台任务的模型可见结果只能
/// 经 task_output 取得，尾注里的 subSessionId 必须在这里带出）。
/// 子会话已创建时 subSessionId/stopReason 有值（取消、异常终止的子任务同样可续作）；
/// 派生前失败无子会话——置 null。
/// 终态条目在在跑条目上更新（保留 resume 标记）；无在跑条目（直调本函数）按入参重建
#[allow(clippy::too_many_arguments)]
async fn finish_background(
    st: &std::sync::Arc<State>,
    parent_sid: &str,
    turn_id: &str,
    task_id: &str,
    agent_name: &str,
    task: &str,
    outcome: &subagent::SubagentOutcome,
    started: i64,
) {
    let status = status_of_outcome(outcome);
    let result = outcome.content();
    let (sub_sid, stop_reason) = match &outcome.sub_session_id {
        Some(s) => (Some(s.clone()), Some(outcome.stop_reason.clone())),
        None => (None, None),
    };
    let done_at = chrono::Utc::now().timestamp_millis();
    let mut entry = st.background_tasks.get(task_id)
        .map(|e| e.value().clone())
        .unwrap_or_else(|| json!({ "taskId": task_id, "task": task, "startedAt": started }));
    entry["kind"] = json!(agent_name);
    entry["status"] = json!(status);
    entry["result"] = json!(result);
    entry["doneAt"] = json!(done_at);
    if let Some(s) = &sub_sid { entry["subSessionId"] = json!(s); }
    if let Some(r) = &stop_reason { entry["stopReason"] = json!(r); }
    // 终态结构化 meta（进程内表项——task_output 回读带出；不入 taskDone op/事件）
    if let Some(meta) = outcome.subagent_meta() { entry["meta"] = meta; }
    st.background_tasks.insert(task_id.to_string(), entry);
    // 对账持久层（重启后 agent/taskStatus 的第二查询源）：result 不入账——完整产出
    // 在子会话消息轨；落盘失败只告警（内存表与事件照常，进程存活期对账不受影响）
    let mut done_op = task_done_op(turn_id, task_id, status, sub_sid.as_deref(), stop_reason.as_deref(), done_at);
    // 待确认问题入账（outcome=needs_input 时）：重启后 agent/taskStatus 的账本分支仍能
    // 回传问题，前端冷刷新对账不丢（§6.3）
    if let Some(q) = &outcome.question {
        done_op["question"] = q.clone();
    }
    if let Err(e) = crate::ledger_client::append(st, parent_sid, &[], &[done_op]).await {
        tracing::warn!("taskDone 入账失败（{parent_sid}/{task_id}）: {e}——重启后该任务对账将判 lost");
    }
    // taskDone 投递面与 subagentSpawned/Done 对齐（未公开的设计文档 §7 session/publish 按父
    // 会话路由）：跨项目查看/无目录会话的详情订阅者也能收到终态——子代理未起
    // 即失败的后台任务在那些场景不再永远「执行中」
    let mut done_ev = task_done_event(parent_sid, task_id, agent_name, status, sub_sid.as_deref(), stop_reason.as_deref());
    if let Some(q) = &outcome.question {
        done_ev["question"] = q.clone();
    }
    crate::notify::publish_session_event(st, parent_sid, done_ev).await;
}

/// SubagentOutcome → 任务状态词表（后台表项 / taskDone op·事件 / agents/* 响应同口径）：
/// done | needs_input（终态但可续跑）| failed
fn status_of_outcome(o: &subagent::SubagentOutcome) -> &'static str {
    if o.failed {
        "failed"
    } else if o.stop_reason == "needs_input" {
        "needs_input"
    } else {
        "done"
    }
}

/// outcome 字符串 → 任务状态（账本 taskDone op 等只有 outcome 的来源）：done | needs_input
/// 原样透传，其余（含缺失/未知）按 failed——对账宁可失败重跑
fn status_from_outcome(outcome: &str) -> &'static str {
    match outcome {
        "done" => "done",
        "needs_input" => "needs_input",
        _ => "failed",
    }
}

/// 对账条目附待确认问题（有则出键）：内存表取 meta.subagent.question，账本取 question
fn attach_question(r: &mut Value, question: &Value) {
    if let Some(q) = question.as_object() {
        r["question"] = Value::Object(q.clone());
    }
}

/// taskDone 事件载荷（契约补全：subSessionId + stopReason，未知置 null）
fn task_done_event(
    parent_sid: &str, task_id: &str, kind: &str, status: &str,
    sub_sid: Option<&str>, stop_reason: Option<&str>,
) -> Value {
    json!({
        "sessionId": parent_sid, "kind": "taskDone", "taskId": task_id,
        "subagentKind": kind, "outcome": status,
        "subSessionId": sub_sid, "stopReason": stop_reason,
    })
}

/// taskDone op（父会话执行轨）：{op, turnId, taskId, subSessionId, outcome, stopReason, ts}——
/// stopReason 随行入账供 agent/taskStatus 账本分支回传
fn task_done_op(
    turn_id: &str, task_id: &str, status: &str,
    sub_sid: Option<&str>, stop_reason: Option<&str>, ts: i64,
) -> Value {
    json!({
        "op": "taskDone", "turnId": turn_id, "taskId": task_id,
        "subSessionId": sub_sid, "outcome": status, "stopReason": stop_reason, "ts": ts,
    })
}

/// agent/taskStatus：后台任务状态对账（前端重连/重载后收敛「执行中」任务卡）。
/// 请求 {taskIds: string[], sessionId: string}（sessionId=派发所在父会话）→
/// {tasks: [{taskId, status, result?, subSessionId?, stopReason?}]}（按请求序、去重）。
/// 查询序：① 内存表命中 → running/done/failed（终态带 result）；② 未命中查父会话
/// 执行轨 taskDone op → done/failed + subSessionId/stopReason（重启后持久层；result
/// 不入账——完整产出在子会话消息轨）；③ 双 miss → lost（重启前未达终态/id 有误）。
/// 防御式：taskIds 缺失/非数组/空 → tasks=[]（不读账本）；非字符串/空白条目跳过；
/// sessionId 缺失时未命中项无账本可查 → lost。账本读取失败 → Err（不把「读不到」
/// 误报成 lost 终态，调用方可重试）
pub async fn task_status(state: &std::sync::Arc<State>, params: &Value) -> Result<Value, String> {
    let mut ids: Vec<&str> = Vec::new();
    for v in params["taskIds"].as_array().map(|a| a.as_slice()).unwrap_or(&[]) {
        if let Some(id) = v.as_str().filter(|s| !s.trim().is_empty()) {
            if !ids.contains(&id) {
                ids.push(id);
            }
        }
    }
    let sid = params["sessionId"].as_str().unwrap_or("").trim();
    // ① 内存表（进程存活期权威）；未命中占位 None 待账本补
    let mut tasks: Vec<Option<Value>> = ids.iter()
        .map(|id| state.background_tasks.get(*id).map(|e| status_from_table(id, e.value())))
        .collect();
    if tasks.iter().any(Option::is_none) {
        // ② 父会话执行轨 taskDone op（session 侧按 op 过滤；同 taskId 多条取末条）
        let mut done_ops = std::collections::HashMap::new();
        if !sid.is_empty() {
            let entries = crate::ledger_client::get_trace_ops(state, sid, &["taskDone"]).await
                .map_err(|e| format!("账本读取失败（{sid}）：{e}"))?;
            for op in entries {
                if let Some(tid) = op["taskId"].as_str() {
                    done_ops.insert(tid.to_string(), op);
                }
            }
        }
        // ③ 双 miss → lost
        for (slot, id) in tasks.iter_mut().zip(&ids) {
            if slot.is_none() {
                *slot = Some(match done_ops.get(*id) {
                    Some(op) => status_from_op(id, op),
                    None => json!({ "taskId": id, "status": "lost" }),
                });
            }
        }
    }
    Ok(json!({ "tasks": tasks.into_iter().flatten().collect::<Vec<_>>() }))
}

/// 内存表条目 → 对账条目（running 无 result；终态带 result 与 subSessionId/stopReason，有则填）
fn status_from_table(task_id: &str, v: &Value) -> Value {
    let mut r = json!({ "taskId": task_id, "status": v["status"].as_str().unwrap_or("running") });
    for key in ["result", "subSessionId", "stopReason"] {
        if let Some(s) = v[key].as_str() {
            r[key] = json!(s);
        }
    }
    attach_question(&mut r, &v["meta"]["subagent"]["question"]);
    r
}

/// 账本 taskDone op → 对账条目（outcome=done → done，其余 failed；subSessionId/stopReason
/// 为 null（Err 分支）时不出键）
fn status_from_op(task_id: &str, op: &Value) -> Value {
    let mut r = json!({
        "taskId": task_id,
        "status": status_from_outcome(op["outcome"].as_str().unwrap_or("")),
    });
    for key in ["subSessionId", "stopReason"] {
        if let Some(s) = op[key].as_str() {
            r[key] = json!(s);
        }
    }
    attach_question(&mut r, &op["question"]);
    r
}

fn default_model(state: &std::sync::Arc<State>) -> String {
    std::fs::read_to_string(state.data_dir.join("agent-config.json")).ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .and_then(|v| v["defaultModel"].as_str().map(String::from))
        .unwrap_or_default()
}

// ════════ agents/* 执行端（内部计划 §4.2–§4.5；Phase 1 零行为回归形态）════════
// 调度层（run_sync / spawn_background / agent/invoke / diagnose）经 Router 自路由到达
// 这里；json / plugin 的区分只存在于执行端一处（run_subagent 内部），调度层不再出现
// kind 分叉。

/// agents/execute 执行端（§4.2 首次派发）：参数与闸门 → 取消登记（**先于任何 await**）
/// → RAII 30s 心跳 → run_subagent（permit 在其内部唯一获取）→ 契约响应。
/// Phase 1 始终运行到终态再返回：background 仅随行记录不改变行为（立即返回 +
/// agent/onSubagentCompleted 完成投递随 Phase 3 落地）
pub(crate) async fn agents_execute_handler(
    state: &std::sync::Arc<State>,
    route_id: Option<String>,
    params: Value,
) -> Result<Value, AgentError> {
    let agent = params["agent"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AgentError::InvalidBoundary("agents/execute 缺少 agent 参数".into()))?
        .to_string();
    let parent_session_id = params["parentSessionId"].as_str().unwrap_or("").trim().to_string();
    let parent_turn_id = params["parentTurnId"].as_str().unwrap_or("").to_string();
    let root_path = params["rootPath"].as_str().unwrap_or("").to_string();
    if parent_session_id.is_empty() || parent_turn_id.is_empty() {
        return Err(AgentError::InvalidBoundary(
            "agents/execute 缺少 parentSessionId/parentTurnId".into(),
        ));
    }
    let posture: Posture = params["posture"].as_str()
        .and_then(|s| serde_json::from_value(json!(s)).ok())
        .unwrap_or(Posture::Ask);
    // 模型三级链（§4.2）：显式 > 定义 defaultModel > agent-config——前两级已由调度层
    // 解析进 model 字段，此处只兜 agent-config（客户端直调场景）
    let model = params["model"].as_str().filter(|s| !s.is_empty()).map(String::from)
        .unwrap_or_else(|| default_model(state));
    let brief = subagent::TaskBrief::parse(&params).map_err(AgentError::InvalidBoundary)?;
    let context_mode = subagent::parse_context_mode(&params["contextMode"])
        .map_err(AgentError::InvalidBoundary)?;
    let task_ref = task_ref_from_params(&params);

    // 取消登记先于任何 await（§4.2 步骤 2）：Mode: cancel 按本跳组装 Route-Id 反查即
    // 命中该令牌；RAII 30s 心跳维持本跳路由（Router 空闲 TTL 判死的响应方义务）。
    // 带 taskId 的派发同时登记取消表（agents/cancel 的命中点，§4.5）；RAII 守卫确保
    // 早退或 panic 亦注销双表
    let route_key = route_id.filter(|r| !r.is_empty());
    let child = CancellationToken::new();
    if let Some(rid) = &route_key {
        state.task_routes.insert(rid.clone(), child.clone());
    }
    let _hb = route_key.clone().map(|rid| spawn_heartbeat(state.tx.clone(), rid));
    let task_id = task_ref.as_ref().and_then(|r| r.task_id.clone());
    if let Some(tid) = &task_id {
        state.task_cancels.insert(tid.clone(), child.clone());
    }
    let _cleanup = RouteCleanupGuard::new(state.clone(), route_key, task_id);
    let parent = transient_parent(parent_session_id.clone(), root_path, posture, model);
    let req = subagent::SpawnRequest {
        parent_turn_id,
        agent,
        brief,
        parent_session: (!parent.session_id.is_empty()).then(|| parent.session_id.clone()),
        context_mode,
        task_ref,
    };
    let outcome = subagent::run_subagent(state.clone(), &parent, req, child).await;
    Ok(outcome_to_response(&outcome))
}

/// agents/send 执行端（§4.3 续跑）：父会话真实 meta（工作区归属以 #water-session 为准，
/// 不信任请求参数——agents/send 无 rootPath 参数）→ 取消登记 → resume_subagent。
/// 校验顺序与错误码：不存在 -32200；归属/工作区 -32201；仍在执行 -32202；定义回查
/// 失败 / 无派生记录 / kind:plugin -32203（ResumeReject → AgentError）
pub(crate) async fn agents_send_handler(
    state: &std::sync::Arc<State>,
    route_id: Option<String>,
    params: Value,
) -> Result<Value, AgentError> {
    let sub_session = params["subSessionId"].as_str().unwrap_or("").trim().to_string();
    let parent_session_id = params["parentSessionId"].as_str().unwrap_or("").trim().to_string();
    let parent_turn_id = params["parentTurnId"].as_str().unwrap_or("").to_string();
    let task = params["task"].as_str().unwrap_or("").trim().to_string();
    if parent_session_id.is_empty() || parent_turn_id.is_empty() || task.is_empty() {
        return Err(AgentError::InvalidBoundary(
            "agents/send 缺少 parentSessionId/parentTurnId/task".into(),
        ));
    }
    let model = params["model"].as_str().filter(|s| !s.is_empty()).map(String::from)
        .unwrap_or_else(|| default_model(state));
    let task_ref = task_ref_from_params(&params);
    // 取消登记先于任何 await（同 agents/execute——父会话 meta 读取期间取消帧与
    // agents/cancel 均已可命中；RAII 守卫覆盖 ledger_fetch_parent 早退与 panic）
    let route_key = route_id.filter(|r| !r.is_empty());
    let child = CancellationToken::new();
    if let Some(rid) = &route_key {
        state.task_routes.insert(rid.clone(), child.clone());
    }
    let _hb = route_key.clone().map(|rid| spawn_heartbeat(state.tx.clone(), rid));
    let task_id = task_ref.as_ref().and_then(|r| r.task_id.clone());
    if let Some(tid) = &task_id {
        state.task_cancels.insert(tid.clone(), child.clone());
    }
    let _cleanup = RouteCleanupGuard::new(state.clone(), route_key, task_id);
    // 父会话真实 meta（§2.3 廉价加固）：瞬态父对象的工作区/姿态/模型以档为准——
    // prepare_resume 的工作区一致性校验吃的就是这份 root；档上模型缺失时回落请求
    // 携带的兜底模型
    let parent = ledger_fetch_parent(state, &parent_session_id, &model).await?;
    let req = subagent::ResumeRequest {
        parent_turn_id,
        sub_session,
        task,
        task_ref,
    };
    let outcome = subagent::resume_subagent(state.clone(), &parent, req, child).await;
    outcome.map(|o| outcome_to_response(&o)).map_err(AgentError::from)
}

/// agents/send 的父会话 meta 获取（session 侧为准）。读不到 / 读失败按子代理协议码
/// 透出（消息文本是新话术：直调时代父会话根由链透传，无此路径）
async fn ledger_fetch_parent(
    state: &std::sync::Arc<State>,
    parent_session_id: &str,
    fallback_model: &str,
) -> Result<SessionMeta, AgentError> {
    match crate::ledger_client::get_session_meta(state, parent_session_id).await {
        Ok(Some(meta)) => Ok(SessionMeta {
            session_id: parent_session_id.to_string(),
            root_path: meta["rootPath"].as_str().unwrap_or("").to_string(),
            additional_roots: crate::ledger_client::additional_roots_of(&meta),
            title: meta["title"].as_str().unwrap_or("").to_string(),
            posture: serde_json::from_value(meta["posture"].clone()).unwrap_or(Posture::Agent),
            model: meta["model"].as_str().filter(|s| !s.is_empty()).map(String::from)
                .unwrap_or_else(|| fallback_model.to_string()),
            created_at: 0,
            last_active_at: 0,
            state: "active".into(),
            is_subagent: false,
            parent_id: None,
            agent_target: "water-agent:code".into(),
        }),
        Ok(None) => Err(AgentError::SubagentAccessDenied(format!(
            "父会话不存在或已被删除：{parent_session_id}——只能续作本会话派生的子会话。"
        ))),
        Err(e) => Err(AgentError::SubagentNotResumable(format!(
            "父会话 {parent_session_id} 信息读取失败（{e}）——稍后重试"
        ))),
    }
}

/// agents/status 执行端（§4.4 后台任务对账）：只返回由该 parentSessionId 派发的任务
/// （不泄露存在性）；两源对账与 agent/taskStatus 同口径——①内存表 → ②父会话执行轨
/// taskDone op → 仍无则 lost。不改变 agent/taskStatus 的请求/响应形状（那是前端门面）
pub(crate) async fn agents_status_handler(
    state: &std::sync::Arc<State>,
    params: &Value,
) -> Result<Value, AgentError> {
    let parent = params["parentSessionId"].as_str().unwrap_or("").trim().to_string();
    if parent.is_empty() {
        return Err(AgentError::InvalidBoundary("agents/status 缺少 parentSessionId".into()));
    }
    // 请求序去重（与 task_status 同口径，避免重复 taskId 产出重复条目）
    let mut ids: Vec<&str> = Vec::new();
    for v in params["taskIds"].as_array().map(|a| a.as_slice()).unwrap_or(&[]) {
        if let Some(id) = v.as_str().filter(|s| !s.trim().is_empty()) {
            if !ids.contains(&id) {
                ids.push(id);
            }
        }
    }
    // ① 内存表（归属不符的条目直接排除——不返回条目、不查账本、不泄露存在性；
    // 未命中占位 None 待账本补，与 task_status 的槽位序同法保请求序）
    let mut foreign: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut tasks: Vec<Option<Value>> = ids.iter()
        .map(|id| {
            match state.background_tasks.get(*id) {
                Some(e) => {
                    if e.value()["parentSessionId"].as_str() == Some(parent.as_str()) {
                        Some(status_entry_from_table(id, e.value()))
                    } else {
                        foreign.insert((*id).to_string());
                        None
                    }
                }
                None => None,
            }
        })
        .collect();
    let needs_ledger = tasks
        .iter()
        .zip(&ids)
        .any(|(slot, id)| slot.is_none() && !foreign.contains(*id));
    if needs_ledger {
        // ② 父会话执行轨 taskDone op（同 taskId 多条取末条）；③ 双 miss → lost
        let mut done_ops = std::collections::HashMap::new();
        let entries = crate::ledger_client::get_trace_ops(state, &parent, &["taskDone"]).await
            .map_err(|e| AgentError::Internal(format!("账本读取失败（{parent}）：{e}")))?;
        for op in entries {
            if let Some(tid) = op["taskId"].as_str() {
                done_ops.insert(tid.to_string(), op);
            }
        }
        for (slot, id) in tasks.iter_mut().zip(&ids) {
            if slot.is_none() && !foreign.contains(*id) {
                *slot = Some(match done_ops.get(*id) {
                    Some(op) => status_entry_from_op(id, op),
                    None => json!({
                        "taskId": id, "subSessionId": null, "agent": null, "plugin": null,
                        "status": "lost", "stopReason": null, "output": null,
                        "question": null, "meta": null,
                    }),
                });
            }
        }
    }
    Ok(json!({ "tasks": tasks.into_iter().flatten().collect::<Vec<_>>() }))
}

/// 内存表条目 → agents/status 对账条目（§4.4 响应形状）：kind→agent，result→output，
/// question=待确认问题（表项 meta.subagent.question，needs_input 终态才有；其余 null）
fn status_entry_from_table(task_id: &str, v: &Value) -> Value {
    json!({
        "taskId": task_id,
        "subSessionId": v["subSessionId"].as_str().map(|s| json!(s)).unwrap_or(Value::Null),
        "agent": v["kind"].as_str().map(|s| json!(s)).unwrap_or(Value::Null),
        "plugin": v["plugin"].as_str().map(|s| json!(s)).unwrap_or(Value::Null),
        "status": v["status"].as_str().unwrap_or("running"),
        "stopReason": v["stopReason"].as_str().map(|s| json!(s)).unwrap_or(Value::Null),
        "output": v["result"].as_str().map(|s| json!(s)).unwrap_or(Value::Null),
        "question": v["meta"]["subagent"]["question"].as_object().map(|q| Value::Object(q.clone())).unwrap_or(Value::Null),
        "meta": v.get("meta").filter(|m| m.is_object()).cloned().unwrap_or(Value::Null),
    })
}

/// 账本 taskDone op → agents/status 对账条目（taskDone 不带 kind/plugin/output/meta——
/// 完整产出在子会话消息轨；重启后的持久层只能答状态两值）
fn status_entry_from_op(task_id: &str, op: &Value) -> Value {
    let status = status_from_outcome(op["outcome"].as_str().unwrap_or(""));
    json!({
        "taskId": task_id,
        "subSessionId": op["subSessionId"].as_str().map(|s| json!(s)).unwrap_or(Value::Null),
        "agent": Value::Null,
        "plugin": Value::Null,
        "status": status,
        "stopReason": op["stopReason"].as_str().map(|s| json!(s)).unwrap_or(Value::Null),
        "output": Value::Null,
        "question": op["question"].as_object().map(|q| Value::Object(q.clone())).unwrap_or(Value::Null),
        "meta": Value::Null,
    })
}

/// agents/cancel 执行端（§4.5，Phase 1 骨架但可用）：按 taskId→child_token 取消表命中
/// 取消；归属不符 -32201；幂等——同一任务重复取消仍答 cancelled。后台派发的原路由已
/// final（Mode: cancel 无路由可走），本方法是后台在途唯一的协议取消通道
pub(crate) async fn agents_cancel_handler(
    state: &std::sync::Arc<State>,
    params: &Value,
) -> Result<Value, AgentError> {
    let parent = params["parentSessionId"].as_str().unwrap_or("").trim().to_string();
    if parent.is_empty() {
        return Err(AgentError::InvalidBoundary("agents/cancel 缺少 parentSessionId".into()));
    }
    let task_id = params["taskId"].as_str().unwrap_or("").trim().to_string();
    let sub_session = params["subSessionId"].as_str().unwrap_or("").trim().to_string();
    if task_id.is_empty() && sub_session.is_empty() {
        return Err(AgentError::InvalidBoundary(
            "agents/cancel 需要 taskId 或 subSessionId 之一".into(),
        ));
    }
    // 目标解析：显式 taskId 优先；仅传 subSessionId 时按后台表反查（同父会话优先，
    // 命中他父会话明确回 -32201，完全未命中答 not_found——不误报「缺参数」）
    let tid = if !task_id.is_empty() {
        task_id
    } else {
        let mut own_tid = None;
        let mut foreign_hit = false;
        for e in state.background_tasks.iter() {
            if e.value()["subSessionId"].as_str() == Some(sub_session.as_str()) {
                if e.value()["parentSessionId"].as_str() == Some(parent.as_str()) {
                    own_tid = e.value()["taskId"].as_str().map(String::from);
                    break;
                } else {
                    foreign_hit = true;
                }
            }
        }
        match own_tid {
            Some(id) => id,
            None if foreign_hit => {
                return Err(AgentError::SubagentAccessDenied(format!(
                    "子会话 {sub_session} 不属于父会话 {parent}。"
                )));
            }
            None => return Ok(json!({ "ok": true, "status": "not_found" })),
        }
    };
    // 归属校验（§2.3 载荷自洽）：任务必须由该父会话派发；表内无条目（重启丢失）按
    // 取消表命中与否作答，不凭空判归属
    let owned = state.background_tasks.get(&tid)
        .map(|e| e.value()["parentSessionId"].as_str() == Some(parent.as_str()));
    if owned == Some(false) {
        return Err(AgentError::SubagentAccessDenied(format!(
            "任务 {tid} 不属于父会话 {parent}。"
        )));
    }
    let status = match state.task_cancels.get(&tid) {
        Some(token) => {
            let t = token.value().clone();
            drop(token);
            t.cancel();
            "cancelled"
        }
        None => match state.background_tasks.get(&tid)
            .map(|e| e.value()["status"].as_str().unwrap_or("").to_string())
        {
            // 请求期间已自然收敛（终态表项在）→ already_terminal；查无 → not_found
            Some(ref s) if s == "done" || s == "needs_input" || s == "failed" => "already_terminal",
            _ => "not_found",
        },
    };
    Ok(json!({ "ok": true, "status": status, "taskId": &tid }))
}

/// taskRef 参数（§4.2：callId + taskId 均可选；键缺省/空白 → None）
fn task_ref_from_params(params: &Value) -> Option<subagent::TaskRef> {
    let v = params.get("taskRef").filter(|v| v.is_object())?;
    let call_id = v["callId"].as_str().filter(|c| !c.is_empty()).map(String::from);
    let task_id = v["taskId"].as_str().filter(|t| !t.is_empty()).map(String::from);
    if call_id.is_none() && task_id.is_none() {
        return None;
    }
    Some(subagent::TaskRef { call_id, task_id })
}

/// SubagentOutcome → agents/* 契约响应（§4.2）：status 映射（end_turn→done、
/// max_turns→max_turns、needs_input→needs_input、其余 failed）；output=去尾注正文——
/// 调度层按 subSessionId/stopReason/contextMode 重组尾注（SubagentOutcome::content()），
/// 尾注只有一份事实源，回流逐字节一致；question=待确认问题（needs_input 才有值，
/// 其余 null）；subTurnId 本期不出（Outcome 未携带，需要时随 Phase 3 的
/// subagentDispatched 落轨补）
fn outcome_to_response(o: &subagent::SubagentOutcome) -> Value {
    let status = match o.stop_reason.as_str() {
        "end_turn" => "done",
        "max_turns" => "max_turns",
        "needs_input" => "needs_input",
        _ => "failed",
    };
    json!({
        "agent": &o.agent,
        "subSessionId": &o.sub_session_id,
        "subTurnId": Value::Null,
        "contextMode": &o.context_mode,
        "sourceTurnId": &o.source_turn_id,
        "status": status,
        "stopReason": &o.stop_reason,
        "output": &o.output,
        "question": &o.question,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_state() -> std::sync::Arc<crate::State> {
        let (tx, _rx) = tokio::sync::mpsc::channel(16);
        std::sync::Arc::new(crate::State {
            agents: dashmap::DashMap::new(),
            task_routes: dashmap::DashMap::new(),
            task_cancels: dashmap::DashMap::new(),
            rpc: crate::rpc::new_rpc(tx.clone()),
            tx,
            llm_streams: dashmap::DashMap::new(),
            tool_calls: dashmap::DashMap::new(),
            pending_writes: dashmap::DashMap::new(),
            builds: dashmap::DashMap::new(),
            sessions: dashmap::DashMap::new(),
        session_dirs: dashmap::DashMap::new(),
            turns: dashmap::DashMap::new(),
            turns_by_call: dashmap::DashMap::new(),
            todos: dashmap::DashMap::new(),
            background_tasks: dashmap::DashMap::new(),
            data_dir: std::env::temp_dir(),
        })
    }

    /// 批5 task_output：表状态三分支（running/done/failed）+ 不存在拒绝
    #[tokio::test]
    async fn task_output_reports_table_states() {
        let st = make_state();
        st.background_tasks.insert("bg-1".into(), json!({
            "taskId": "bg-1", "kind": "explore", "task": "t", "status": "running" }));
        st.background_tasks.insert("bg-2".into(), json!({
            "taskId": "bg-2", "kind": "explore", "task": "t", "status": "done", "result": "发现 3 处调用点" }));
        st.background_tasks.insert("bg-3".into(), json!({
            "taskId": "bg-3", "kind": "diagnose", "task": "t", "status": "failed", "result": "无在册定义" }));
        let r = execute(&st, json!({"name":"task_output","args":{"taskId":"bg-1"},"sessionId":"s"}), None).await;
        assert!(r["content"].as_str().unwrap().contains("仍在运行"));
        let r = execute(&st, json!({"name":"task_output","args":{"taskId":"bg-2"},"sessionId":"s"}), None).await;
        assert!(r["content"].as_str().unwrap().contains("发现 3 处调用点"));
        let r = execute(&st, json!({"name":"task_output","args":{"taskId":"bg-3"},"sessionId":"s"}), None).await;
        assert!(r["content"].as_str().unwrap().contains("无在册定义"));
        let r = execute(&st, json!({"name":"task_output","args":{"taskId":"ghost"},"sessionId":"s"}), None).await;
        assert!(r["isError"].as_bool().unwrap());
        let r = execute(&st, json!({"name":"task_output","args":{},"sessionId":"s"}), None).await;
        assert!(r["isError"].as_bool().unwrap(), "缺 taskId 拒绝");
    }

    /// 保留出站通道接收端的测试态（拦截 agent → session RPC / 事件帧）
    fn make_state_with_rx() -> (std::sync::Arc<crate::State>, tokio::sync::mpsc::Receiver<melon_protocol::Frame>) {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let st = std::sync::Arc::new(crate::State {
            agents: dashmap::DashMap::new(),
            task_routes: dashmap::DashMap::new(),
            task_cancels: dashmap::DashMap::new(),
            rpc: crate::rpc::new_rpc(tx.clone()),
            tx,
            llm_streams: dashmap::DashMap::new(),
            tool_calls: dashmap::DashMap::new(),
            pending_writes: dashmap::DashMap::new(),
            builds: dashmap::DashMap::new(),
            sessions: dashmap::DashMap::new(),
            session_dirs: dashmap::DashMap::new(),
            turns: dashmap::DashMap::new(),
            turns_by_call: dashmap::DashMap::new(),
            todos: dashmap::DashMap::new(),
            background_tasks: dashmap::DashMap::new(),
            data_dir: std::env::temp_dir(),
        });
        (st, rx)
    }

    /// 拦截一条 agent → #water-session 同步 RPC 并按脚本回执（agent_loop 测试同款），
    /// 返回 (method, params)
    async fn reply_session_rpc(
        st: &std::sync::Arc<crate::State>,
        rx: &mut tokio::sync::mpsc::Receiver<melon_protocol::Frame>,
        reply: Result<Value, String>,
    ) -> (String, Value) {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await.expect("等 session RPC 超时").expect("通道关闭");
        assert_eq!(frame.header.target.as_deref(), Some("#water-session"));
        let melon_protocol::Message::Request(req) = melon_protocol::Message::from_bytes(&frame.body).unwrap()
            else { panic!("应是 session RPC Request") };
        let id = req.id.as_str().expect("RPC id 应为字符串").to_string();
        assert!(st.rpc.reply_for_test(&id, reply).await, "应有待回执的调用");
        (req.method.clone(), req.params.clone())
    }

    /// agent/taskStatus 三分支：running（内存表）/ done（账本 taskDone op）/ lost（双 miss）；
    /// 账本只按 op 过滤拉 taskDone（session 侧 kinds 过滤）
    #[tokio::test]
    async fn task_status_memory_ledger_lost_branches() {
        let (st, mut rx) = make_state_with_rx();
        st.background_tasks.insert("bg-run".into(), json!({
            "taskId": "bg-run", "kind": "explore", "task": "t", "status": "running", "startedAt": 1 }));
        let s2 = st.clone();
        let h = tokio::spawn(async move {
            task_status(&s2, &json!({"taskIds": ["bg-run", "bg-old", "bg-gone"], "sessionId": "s1"})).await
        });
        let (m, p) = reply_session_rpc(&st, &mut rx, Ok(json!({"entries": [
            {"op":"taskDone","turnId":"t1","taskId":"bg-old","subSessionId":"sub-9",
             "outcome":"done","stopReason":"end_turn","ts":5,"seq":7},
        ]}))).await;
        assert_eq!(m, "session/getEntries");
        assert_eq!(p["sessionId"], "s1");
        assert_eq!(p["rail"], "trace");
        assert_eq!(p["kinds"], json!(["taskDone"]));
        let r = h.await.unwrap().unwrap();
        assert_eq!(r, json!({"tasks": [
            {"taskId": "bg-run", "status": "running"},
            {"taskId": "bg-old", "status": "done", "subSessionId": "sub-9", "stopReason": "end_turn"},
            {"taskId": "bg-gone", "status": "lost"},
        ]}));
    }

    /// 内存表全命中不读账本（终态带 result/subSessionId/stopReason）；账本 failed op
    /// （Err 分支 subSessionId/stopReason 为 null）→ failed 且不出空键；同 taskId 多条取末条
    #[tokio::test]
    async fn task_status_memory_hit_skips_ledger_and_failed_op_omits_nulls() {
        let (st, mut rx) = make_state_with_rx();
        st.background_tasks.insert("bg-a".into(), json!({
            "taskId": "bg-a", "kind": "explore", "task": "t", "status": "done", "result": "报告",
            "subSessionId": "sub-a", "stopReason": "max_turns", "startedAt": 1, "doneAt": 2 }));
        st.background_tasks.insert("bg-f".into(), json!({
            "taskId": "bg-f", "kind": "explore", "task": "t", "status": "failed",
            "result": "子代理已随主任务取消。", "startedAt": 1, "doneAt": 2 }));
        let r = task_status(&st, &json!({"taskIds": ["bg-a", "bg-f"], "sessionId": "s1"})).await.unwrap();
        assert_eq!(r, json!({"tasks": [
            {"taskId": "bg-a", "status": "done", "result": "报告", "subSessionId": "sub-a", "stopReason": "max_turns"},
            {"taskId": "bg-f", "status": "failed", "result": "子代理已随主任务取消。"},
        ]}));
        assert!(rx.try_recv().is_err(), "内存表全命中不读账本");

        let s2 = st.clone();
        let h = tokio::spawn(async move {
            task_status(&s2, &json!({"taskIds": ["bg-x"], "sessionId": "s1"})).await
        });
        reply_session_rpc(&st, &mut rx, Ok(json!({"entries": [
            {"op":"taskDone","turnId":"t1","taskId":"bg-x","subSessionId":"sub-old","outcome":"done","stopReason":"end_turn","ts":1},
            {"op":"taskDone","turnId":"t2","taskId":"bg-x","subSessionId":null,"outcome":"failed","stopReason":null,"ts":2},
        ]}))).await;
        let r = h.await.unwrap().unwrap();
        assert_eq!(r, json!({"tasks": [{"taskId": "bg-x", "status": "failed"}]}));
    }

    /// 防御式输入：taskIds 缺失/非数组/空/无有效条目 → tasks=[] 且不读账本；重复 id 去重保序；
    /// sessionId 缺失时未命中项 → lost（不发 RPC）；账本读取失败 → Err（不误报 lost）
    #[tokio::test]
    async fn task_status_defensive_inputs() {
        let (st, mut rx) = make_state_with_rx();
        for p in [
            json!({}),
            json!({"taskIds": [], "sessionId": "s1"}),
            json!({"taskIds": "bg-1", "sessionId": "s1"}),
            json!({"taskIds": [1, null, "", "  "], "sessionId": "s1"}),
        ] {
            assert_eq!(task_status(&st, &p).await.unwrap(), json!({"tasks": []}), "{p}");
        }
        let r = task_status(&st, &json!({"taskIds": ["bg-x", "bg-x"]})).await.unwrap();
        assert_eq!(r, json!({"tasks": [{"taskId": "bg-x", "status": "lost"}]}));
        assert!(rx.try_recv().is_err(), "无 sessionId 不读账本");

        let s2 = st.clone();
        let h = tokio::spawn(async move {
            task_status(&s2, &json!({"taskIds": ["bg-y"], "sessionId": "s1"})).await
        });
        reply_session_rpc(&st, &mut rx, Err("-32090: session not found".into())).await;
        let err = h.await.unwrap().unwrap_err();
        assert!(err.contains("账本读取失败"), "{err}");
    }

    /// 同步回流（SubagentOutcome → provider 回调形状）：content=带尾注的回流全文，
    /// 尾注里的子会话 id 对模型可见（task_resume 据此续作）；summary="task {agent} 完成"；
    /// 失败分支 isError=true、summary="error"，子会话已创建时同样带尾注
    #[test]
    fn sync_result_content_carries_trailer() {
        let ok = sync_result("explore", &subagent::SubagentOutcome {
            output: "发现 3 处调用点".into(), stop_reason: "end_turn".into(), sub_session_id: Some("sub-1".into()),
            failed: false, context_mode: subagent::CONTEXT_ISOLATED.into(), agent: "explore".into(),
            source_turn_id: None,
            question: None,
        });
        assert_eq!(ok["isError"], false);
        assert_eq!(ok["summary"], "task explore 完成");
        assert_eq!(ok["content"], "发现 3 处调用点\n\n---\n子会话：sub-1\n终止原因：end_turn\n上下文：isolated");
        // 结构化 meta（M4）：四字段齐全，isolated 的 sourceTurnId=null；content 不含 meta 文本
        assert_eq!(ok["meta"], json!({"subagent": {
            "subSessionId": "sub-1", "stopReason": "end_turn", "contextMode": "isolated", "sourceTurnId": null,
        }}));
        // 派生前失败：无子会话，不接尾注，与此前 Err 分支同形（也不出 meta）
        let err = sync_result("explore", &subagent::SubagentOutcome::spawn_failed("子代理 'x' 无在册定义"));
        assert_eq!(err, json!({ "content": "子代理 'x' 无在册定义", "isError": true, "summary": "error" }));
        // 子会话已创建后被取消：isError 且尾注带得出子会话 id
        let cancelled = sync_result("explore", &subagent::SubagentOutcome {
            output: "子代理已随主任务取消。".into(), stop_reason: "user_cancel".into(), sub_session_id: Some("sub-9".into()),
            failed: true, context_mode: subagent::CONTEXT_ISOLATED.into(), agent: "explore".into(),
            source_turn_id: None,
            question: None,
        });
        assert_eq!(cancelled["isError"], true);
        assert_eq!(cancelled["summary"], "error");
        assert!(cancelled["content"].as_str().unwrap().ends_with("子会话：sub-9\n终止原因：user_cancel\n上下文：isolated"));
        assert_eq!(cancelled["meta"]["subagent"]["subSessionId"], "sub-9", "失败分支照带 meta");
        // fork 派发：快照边界只在 meta，不进模型可见的 content
        let forked = sync_result("general-purpose", &subagent::SubagentOutcome {
            output: "已实现".into(), stop_reason: "end_turn".into(), sub_session_id: Some("sub-5".into()),
            failed: false, context_mode: subagent::CONTEXT_FORK.into(), agent: "general-purpose".into(),
            source_turn_id: Some("p-turn-1".into()),
            question: None,
        });
        assert_eq!(forked["meta"]["subagent"], json!({
            "subSessionId": "sub-5", "stopReason": "end_turn", "contextMode": "fork", "sourceTurnId": "p-turn-1",
        }));
        assert!(!forked["content"].as_str().unwrap().contains("p-turn-1"));
        // 续作回流同形（summary 工具名为 task_resume）
        let resumed = sync_result_resume(&subagent::SubagentOutcome {
            output: "已返工".into(), stop_reason: "end_turn".into(), sub_session_id: Some("sub-5".into()),
            failed: false, context_mode: subagent::CONTEXT_FORK.into(), agent: "general-purpose".into(),
            source_turn_id: Some("p-turn-1".into()),
            question: None,
        });
        assert_eq!(resumed["summary"], "task_resume general-purpose 完成");
        assert_eq!(resumed["meta"], forked["meta"]);
    }

    /// task 入参校验（M1）：handoff 内严格（未知字段/空白条目/整份为空），task 缺失——
    /// 均在派生前以 isError 回喂；不触达 session 侧
    #[tokio::test]
    async fn task_args_validation_before_spawn() {
        let st = make_state();
        let call = |args: Value| {
            let st = st.clone();
            async move {
                execute(&st, json!({"name":"task","args":args,"sessionId":"s1","turnId":"t1","rootPath":"D:/p"}), None).await
            }
        };
        let r = call(json!({"type": "general-purpose"})).await;
        assert!(r["isError"].as_bool().unwrap() && r["content"].as_str().unwrap().contains("缺少 task"));
        let r = call(json!({"type": "general-purpose", "task": "t", "handoff": {"role": "reviewer"}})).await;
        assert!(r["isError"].as_bool().unwrap() && r["content"].as_str().unwrap().contains("未知字段「role」"), "{r}");
        let r = call(json!({"type": "general-purpose", "task": "t", "handoff": {"decisions": [" "]}})).await;
        assert!(r["isError"].as_bool().unwrap() && r["content"].as_str().unwrap().contains("非空字符串"), "{r}");
        let r = call(json!({"type": "general-purpose", "task": "t", "handoff": {}})).await;
        assert!(r["isError"].as_bool().unwrap() && r["content"].as_str().unwrap().contains("handoff 不能为空"), "{r}");
    }

    /// 后台收敛等价 + 契约补全：写表（status/result 同前，附 subSessionId/stopReason）→
    /// 父会话账本 taskDone op → taskDone 事件带 subSessionId/stopReason（先落盘后发通知）
    #[tokio::test]
    async fn finish_background_writes_table_ledger_op_and_event() {
        let (st, mut rx) = make_state_with_rx();
        let s2 = st.clone();
        let h = tokio::spawn(async move {
            let outcome = subagent::SubagentOutcome {
                output: "报告".into(), stop_reason: "max_turns".into(), sub_session_id: Some("sub-1".into()),
                failed: false, context_mode: subagent::CONTEXT_ISOLATED.into(), agent: "explore".into(),
                source_turn_id: None,
                question: None,
            };
            finish_background(&s2, "s1", "t1", "bg-1", "explore", "任务", &outcome, 100).await;
        });
        let (m, p) = reply_session_rpc(&st, &mut rx, Ok(json!({"fromSeq": 1, "toSeq": 1}))).await;
        assert_eq!(m, "session/append");
        assert_eq!(p["sessionId"], "s1", "taskDone op 落父会话账本");
        let op = &p["entries"][0]["event"];
        assert_eq!(op["op"], "taskDone");
        assert_eq!(op["turnId"], "t1");
        assert_eq!(op["taskId"], "bg-1");
        assert_eq!(op["subSessionId"], "sub-1");
        assert_eq!(op["outcome"], "done");
        assert_eq!(op["stopReason"], "max_turns");
        assert!(op["ts"].as_i64().is_some());
        assert!(op.get("result").is_none(), "result 不入账");

        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await.expect("等 taskDone 事件超时").expect("通道关闭");
        assert_eq!(frame.header.target.as_deref(), Some("#water-session"));
        let melon_protocol::Message::Notification(n) = melon_protocol::Message::from_bytes(&frame.body).unwrap()
            else { panic!("应是 Notification") };
        assert_eq!(n.method, "session/publish");
        assert_eq!(n.params["routeSessionId"], "s1", "按父会话路由");
        assert_eq!(n.params["method"], "water/onSessionEvent");
        assert_eq!(n.params["params"], json!({
            "sessionId": "s1", "kind": "taskDone", "taskId": "bg-1", "subagentKind": "explore",
            "outcome": "done", "subSessionId": "sub-1", "stopReason": "max_turns",
        }));
        h.await.unwrap();

        let e = st.background_tasks.get("bg-1").unwrap().value().clone();
        assert_eq!(e["status"], "done");
        assert_eq!(e["task"], "任务", "表项保留 task（派发卡展示）");
        assert_eq!(e["result"], "报告\n\n---\n子会话：sub-1\n终止原因：max_turns\n上下文：isolated");
        assert_eq!(e["subSessionId"], "sub-1");
        assert_eq!(e["startedAt"], 100);
        // task_output 读表面不变：后台任务的模型可见结果只能经它取得——尾注须带出
        let r = execute(&st, json!({"name":"task_output","args":{"taskId":"bg-1"},"sessionId":"s1"}), None).await;
        let content = r["content"].as_str().unwrap();
        assert!(content.contains("已完成。产出：\n报告"));
        assert!(content.ends_with("子会话：sub-1\n终止原因：max_turns\n上下文：isolated"), "{content}");
        // 终态 meta 随表项存档 → task_output 回读带出（后台派发的结果落点，与同步 task 卡同形）
        assert_eq!(r["meta"], json!({"subagent": {
            "subSessionId": "sub-1", "stopReason": "max_turns", "contextMode": "isolated", "sourceTurnId": null,
        }}));
    }

    /// 派生前失败：status=failed、result=原因文本（无尾注）；无子会话 → op/事件
    /// subSessionId/stopReason 为 null
    #[tokio::test]
    async fn finish_background_err_branch_nulls_sub_session() {
        let (st, mut rx) = make_state_with_rx();
        let s2 = st.clone();
        let h = tokio::spawn(async move {
            let outcome = subagent::SubagentOutcome::spawn_failed("agent 'x' 无在册定义（agent/list 可查）");
            finish_background(&s2, "s1", "t1", "bg-2", "explore", "任务", &outcome, 100).await;
        });
        let (_, p) = reply_session_rpc(&st, &mut rx, Ok(json!({"fromSeq": 1, "toSeq": 1}))).await;
        let op = &p["entries"][0]["event"];
        assert_eq!(op["outcome"], "failed");
        assert!(op["subSessionId"].is_null() && op["stopReason"].is_null());
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await.expect("等 taskDone 事件超时").expect("通道关闭");
        assert_eq!(frame.header.target.as_deref(), Some("#water-session"));
        let melon_protocol::Message::Notification(n) = melon_protocol::Message::from_bytes(&frame.body).unwrap()
            else { panic!("应是 Notification") };
        assert_eq!(n.method, "session/publish");
        assert_eq!(n.params["routeSessionId"], "s1");
        assert_eq!(n.params["method"], "water/onSessionEvent");
        let ev = &n.params["params"];
        assert_eq!(ev["outcome"], "failed");
        assert!(ev.get("subSessionId").is_some_and(Value::is_null), "键在、值 null");
        h.await.unwrap();
        let e = st.background_tasks.get("bg-2").unwrap().value().clone();
        assert_eq!(e["status"], "failed");
        assert_eq!(e["result"], "agent 'x' 无在册定义（agent/list 可查）");
        assert!(e.get("subSessionId").is_none());
    }

    /// 子会话已创建后的失败（取消/异常终止）：status=failed，但 op/事件/表项带
    /// subSessionId 与 stopReason（此前 Err 分支恒 null——被中断的子任务无从续作）；
    /// result 带尾注
    #[tokio::test]
    async fn finish_background_failed_with_sub_session_keeps_ids() {
        let (st, mut rx) = make_state_with_rx();
        let s2 = st.clone();
        let h = tokio::spawn(async move {
            let outcome = subagent::SubagentOutcome {
                output: "子代理已随主任务取消。".into(), stop_reason: "user_cancel".into(),
                sub_session_id: Some("sub-7".into()),
                failed: true, context_mode: subagent::CONTEXT_ISOLATED.into(), agent: "general-purpose".into(),
                source_turn_id: None,
                question: None,
            };
            finish_background(&s2, "s1", "t1", "bg-3", "general-purpose", "任务", &outcome, 100).await;
        });
        let (_, p) = reply_session_rpc(&st, &mut rx, Ok(json!({"fromSeq": 1, "toSeq": 1}))).await;
        let op = &p["entries"][0]["event"];
        assert_eq!(op["outcome"], "failed");
        assert_eq!(op["subSessionId"], "sub-7");
        assert_eq!(op["stopReason"], "user_cancel");
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await.expect("等 taskDone 事件超时").expect("通道关闭");
        let melon_protocol::Message::Notification(n) = melon_protocol::Message::from_bytes(&frame.body).unwrap()
            else { panic!("应是 Notification") };
        assert_eq!(n.params["params"]["subSessionId"], "sub-7");
        assert_eq!(n.params["params"]["stopReason"], "user_cancel");
        h.await.unwrap();
        let e = st.background_tasks.get("bg-3").unwrap().value().clone();
        assert_eq!(e["status"], "failed");
        assert_eq!(e["subSessionId"], "sub-7");
        assert!(e["result"].as_str().unwrap().ends_with("子会话：sub-7\n终止原因：user_cancel\n上下文：isolated"));
        // 对账 RPC 同口径（终态带 result 与两个 id）
        let r = task_status(&st, &json!({"taskIds": ["bg-3"], "sessionId": "s1"})).await.unwrap();
        assert_eq!(r["tasks"][0]["status"], "failed");
        assert_eq!(r["tasks"][0]["subSessionId"], "sub-7");
        assert_eq!(r["tasks"][0]["stopReason"], "user_cancel");
    }

    // ── M3 续作入口（内部计划）：task_resume 走长调用形态与后台表 ──

    fn resume_params() -> Value {
        json!({"name":"task_resume","args":{"sessionId":"sub-1","task":"按审查意见返工"},
               "sessionId":"s1","turnId":"t1","rootPath":"D:/p","posture":"agent","callId":"wa-s1-tu9"})
    }

    fn task_params(context_mode: Option<&str>) -> Value {
        let mut args = json!({"type":"general-purpose","task":"实现方案"});
        if let Some(m) = context_mode {
            args["contextMode"] = json!(m);
        }
        json!({"name":"task","args":args,"sessionId":"s1","turnId":"t1","rootPath":"D:/p",
               "posture":"agent","callId":"wa-s1-tu1"})
    }

    // ══ 两跳自路由的回环驱动（测试态 Router + 执行端模拟）══
    //
    // 真实链路：调度层 run_sync → Router（Target: #water-agent）→ 本进程 serve 并发派发
    // → agents/* 执行端 → run_subagent。单测里 Router 与 serve 缺席：出站帧直接落在 rx。
    // 本驱动把 Target == "#water-agent" 的 agents/* 请求交回 handle_request（组装
    // Route-Id = "#water-agent:{raw}"，与 Router 转发行为一致），其内部帧继续从同一 rx
    // 涌出；执行端任务结束后经 reply_for_test 回填外层终态。Mode: Cancel 帧同法回投：
    // abort_turn_on_route 命中执行端登记的令牌——与生产「回环 cancel 送达自身主循环」
    // 逐帧等价（cancel 意图进主循环的路由分诊由 melon-rpc 自有测试向量锁定）。

    /// 回环观测事件（断言用；按出站顺序收集）
    #[derive(Debug)]
    enum TwoHopEvent {
        /// 调度层发出的 agents/* 请求：(method, params, raw)
        AgentsCall(String, Value, String),
        /// 转发面 RPC（#water-session 等）：(method, params)
        SessionRpc(String, Value),
        /// Mode: Cancel 帧：(target, route_id)
        CancelFrame(String, String),
    }

    /// 出站 Request 帧拆解 → (target, method, params, raw)
    fn split_request_of(frame: &melon_protocol::Frame) -> Option<(String, String, Value, String)> {
        let req = match melon_protocol::Message::from_bytes(&frame.body) {
            Ok(melon_protocol::Message::Request(req)) => req,
            _ => return None,
        };
        let raw = req.id.as_str().expect("RPC id 应为字符串").to_string();
        Some((frame.header.target.clone().unwrap_or_default(), req.method.clone(), req.params.clone(), raw))
    }

    /// session/append 一批的 trace op 名
    fn ops_of_param(params: &Value) -> Vec<String> {
        params["entries"].as_array().map(|a| {
            a.iter().filter_map(|e| e["event"]["op"].as_str().map(String::from)).collect()
        }).unwrap_or_default()
    }

    /// AgentError → 插件家族 wire 错误字符串（"{code}: {message}"）：执行端 handle_request
    /// 的 Err 经 serve respond_error 上 wire，调用方按同形还原——驱动里回填外层前做同一
    /// 转换，与生产路径逐字节一致
    fn agent_err_wire(e: crate::protocol::AgentError) -> String {
        format!("{}: {}", e.code(), e)
    }

    /// 两跳测试的 session 侧回执脚本：resume_script_reply 之上，把「父会话 meta 读取」
    /// （agents/send 执行端新增的一步）回成真实父会话形态
    fn two_hop_reply(target: &str, method: &str, p: &Value) -> Result<Value, String> {
        if target == "#water-session" && method == "session/get" && p["sessionId"] == "s1" {
            return Ok(json!({"session": {
                "sessionId": "s1", "rootPath": "D:/p", "title": "协调会话", "posture": "agent",
                "model": "mock/parent", "isSubagent": false, "state": "active",
                "execution": { "status": "idle" },
            }}));
        }
        crate::core::subagent::resume_script_reply(target, method, p)
    }

    /// 回环驱动：处理外层任务与内层 agents/* 执行端直至外层完成。
    /// `spawn_handler = true` 时 agents/* 请求经真实 handle_request 执行（全链路）；
    /// false 时经 `reply` 闭包直接回填（调度层重建逻辑的隔离测试——执行端正确性由
    /// 全链路测试与本文件其余单测覆盖）。
    /// 其余帧经 `reply` 闭包取回执（闭包内可断言在途状态、注入取消）。
    async fn drive_two_hop(
        st: &std::sync::Arc<crate::State>,
        rx: &mut tokio::sync::mpsc::Receiver<melon_protocol::Frame>,
        outer: &mut tokio::task::JoinHandle<Value>,
        events: &mut Vec<TwoHopEvent>,
        reply: &mut dyn FnMut(&str, &str, &Value) -> Result<Value, String>,
        spawn_handler: bool,
    ) -> Value {
        let mut inners: Vec<(String, tokio::task::JoinHandle<Result<Value, crate::protocol::AgentError>>)> = Vec::new();
        loop {
            // 已完成的内层执行端：回填外层终态（reply_for_test 命中外层 pending）
            for i in (0..inners.len()).rev() {
                if inners[i].1.is_finished() {
                    let (raw, t) = inners.remove(i);
                    let result = t.await
                        .unwrap_or_else(|e| Err(crate::protocol::AgentError::Internal(format!("join: {e}"))));
                    assert!(st.rpc.reply_for_test(&raw, result.map_err(agent_err_wire)).await, "外层 agents/* 调用应在途");
                }
            }
            if outer.is_finished() {
                return outer.await.unwrap();
            }
            let frame = match tokio::time::timeout(std::time::Duration::from_millis(20), rx.recv()).await {
                Ok(Some(f)) => f,
                Ok(None) => panic!("出站通道关闭"),
                Err(_) => continue, // 无新帧：回头部轮询内层完成态
            };
            if let Some((target, method, params, raw)) = split_request_of(&frame) {
                if target == "#water-agent" && method.starts_with("agents/") {
                    events.push(TwoHopEvent::AgentsCall(method.clone(), params.clone(), raw.clone()));
                    if spawn_handler {
                        let rid = format!("#water-agent:{raw}");
                        let s2 = st.clone();
                        inners.push((raw, tokio::spawn(async move {
                            crate::handlers::handle_request(&method, Some(rid), params, Some("#water-agent".to_string()), &s2).await
                        })));
                    } else {
                        let r = reply(&target, &method, &params);
                        assert!(st.rpc.reply_for_test(&raw, r).await, "外层调用应在途");
                    }
                    continue;
                }
                events.push(TwoHopEvent::SessionRpc(method.clone(), params.clone()));
                let r = reply(&target, &method, &params);
                assert!(st.rpc.reply_for_test(&raw, r).await, "转发面调用应在途");
                continue;
            }
            if frame.header.mode == Some(melon_protocol::FrameMode::Cancel) {
                let target = frame.header.target.clone().unwrap_or_default();
                let route = frame.header.route_id.clone().unwrap_or_default();
                events.push(TwoHopEvent::CancelFrame(target, route.clone()));
                // 自路由的 cancel 经 Router 送达本进程主循环：按帧头反查取消令牌
                crate::abort_turn_on_route(st, &route);
                continue;
            }
            // 事件发布（session/publish 通知）无需处理
        }
    }

    /// M2 contextMode：未知值 / 非字符串在触达 session 之前报错；未声明 fork 能力的 agent 请求
    /// fork 在建会话之前被拒；声明了能力的 fork 派发经两跳自路由 → session/fork（排除在途
    /// turn + 继承压缩边界），回流尾注「上下文：fork」
    #[tokio::test]
    async fn task_context_mode_gate_and_fork_dispatch() {
        let (st, mut rx) = make_state_with_rx();
        let mut non_string = task_params(None);
        non_string["args"]["contextMode"] = json!(true);
        for (label, p, needle) in [
            ("未知模式", task_params(Some("replay")), "不认识"),
            ("非字符串", non_string, "须是字符串"),
        ] {
            let r = execute(&st, p, None).await;
            assert_eq!(r["isError"], true, "{label}");
            assert!(r["content"].as_str().unwrap().contains(needle), "{label}");
        }
        assert!(rx.try_recv().is_err(), "参数错误不发任何帧");

        st.agents.insert("water-agent:explore".into(), crate::core::agent_registry::AgentDefinition {
            kind: "json".into(), visibility: "spawned".into(), ..Default::default()
        });
        st.agents.insert("water-agent:general-purpose".into(), crate::core::agent_registry::AgentDefinition {
            kind: "json".into(), visibility: "spawned".into(),
            allowed_context_modes: vec!["isolated".into(), "fork".into()], ..Default::default()
        });
        // 未声明 fork 能力：定义解析之后、建会话之前被拒（不接尾注、不发帧）
        let mut p = task_params(Some("fork"));
        p["args"]["type"] = json!("explore");
        let r = execute(&st, p, None).await;
        assert_eq!(r["isError"], true);
        let c = r["content"].as_str().unwrap();
        assert!(c.contains("未声明") && c.contains("contextMode=fork"), "{c}");
        assert!(!c.contains("子会话："), "未建子会话不接尾注：{c}");
        assert!(rx.try_recv().is_err(), "建会话之前拒绝，不发任何帧");

        // 声明了能力：经 agents/execute 自路由（两跳）→ session/fork 派生；帧驱动到子会话
        // 循环入口后取消（父令牌 → Mode: cancel → 执行端令牌 → user_cancel 收敛）
        let cancel = CancellationToken::new();
        let parent = std::sync::Arc::new(SessionHandle::new(Posture::Agent));
        *parent.turn_cancel.lock().unwrap() = Some(cancel.clone());
        st.sessions.insert("s1".into(), parent);
        let s2 = st.clone();
        let mut h = tokio::spawn(async move { execute(&s2, task_params(Some("fork")), None).await });
        let mut events = Vec::new();
        let (st2, cancel2) = (st.clone(), cancel.clone());
        let mut reply = move |target: &str, method: &str, p: &Value| -> Result<Value, String> {
            if method == "session/append" && ops_of_param(p).iter().any(|o| o == "turnStart") {
                // 新任务刚落账：此刻执行端已登记跳 ② 路由（Mode: cancel 据此命中）→ 父 turn 取消
                assert!(
                    st2.task_routes.iter().any(|e| e.key().starts_with("#water-agent:")),
                    "执行端在途已登记自路由跳 ②"
                );
                // 确定性收敛：Mode: cancel 的回环送达是异步帧（与子代理循环推进存在帧序
                // 竞态——竞速失败会多出 context/build 帧）。测试里同步直取消执行端令牌
                //（等价于 cancel 帧已送达；真实帧随后到达，驱动 abort 再取消一次幂等）
                for e in st2.task_routes.iter() {
                    if e.key().starts_with("#water-agent:") {
                        e.value().cancel();
                    }
                }
                cancel2.cancel();
            }
            two_hop_reply(target, method, p)
        };
        let outcome = drive_two_hop(&st, &mut rx, &mut h, &mut events, &mut reply, true).await;
        let fork_payload = events.iter().find_map(|e| match e {
            TwoHopEvent::SessionRpc(m, p) if m == "session/fork" => Some(p.clone()),
            _ => None,
        }).expect("经 session/fork 派生");
        let user_appends = events.iter().filter(|e| matches!(e,
            TwoHopEvent::SessionRpc(m, p) if m == "session/append"
                && ops_of_param(p).iter().any(|o| o == "turnStart"))).count();
        // 两跳帧形锚点（E.1）：外层出站 Target == "#water-agent"、method == "agents/execute"
        assert!(
            events.iter().any(|e| matches!(e,
                TwoHopEvent::AgentsCall(m, _, _) if m == "agents/execute")),
            "task 派发应发出 agents/execute 自路由"
        );
        // 取消级联：父令牌触发 → Mode: cancel 发向跳 ②（Target == #water-agent）
        assert!(
            events.iter().any(|e| matches!(e,
                TwoHopEvent::CancelFrame(t, _) if t == "#water-agent")),
            "父取消应向跳 ② 发 Mode: cancel"
        );
        assert_eq!(fork_payload, json!({
            "sessionId": "s1", "isSubagent": true, "title": "general-purpose: 实现方案",
            "model": "", "agentTarget": "#water-agent",
            "excludeActiveTurn": true, "copyCompactionBoundary": true,
        }));
        assert_eq!(user_appends, 1);
        assert_eq!(outcome["isError"], true);
        let c = outcome["content"].as_str().unwrap();
        assert!(c.ends_with("\n终止原因：user_cancel\n上下文：fork"), "{c}");
    }

    /// 定义名的两种写法派发结果一致：模型照拒绝消息抄全 id 时，子会话标题与派生记录 kind 仍是
    /// 规范短名（2026-11-30 真实模型运行实证：全 id 入账后与短名记录混用）
    #[tokio::test]
    async fn full_id_dispatch_records_canonical_short_name() {
        let (st, mut rx) = make_state_with_rx();
        st.agents.insert("water-agent:general-purpose".into(), crate::core::agent_registry::AgentDefinition {
            kind: "json".into(), visibility: "spawned".into(),
            allowed_context_modes: vec!["isolated".into(), "fork".into()], ..Default::default()
        });
        let cancel = CancellationToken::new();
        let parent = std::sync::Arc::new(SessionHandle::new(Posture::Agent));
        *parent.turn_cancel.lock().unwrap() = Some(cancel.clone());
        st.sessions.insert("s1".into(), parent);
        let s2 = st.clone();
        let mut p = task_params(Some("fork"));
        p["args"]["type"] = json!("water-agent:general-purpose");
        let mut h = tokio::spawn(async move { execute(&s2, p, None).await });
        let mut events = Vec::new();
        let (st2, cancel2) = (st.clone(), cancel.clone());
        let mut reply = move |target: &str, method: &str, p: &Value| -> Result<Value, String> {
            if method == "session/append" && ops_of_param(p).iter().any(|o| o == "turnStart") {
                // 确定性收敛（同 fork 用例注释）：直取消执行端令牌，消除帧序竞态
                for e in st2.task_routes.iter() {
                    if e.key().starts_with("#water-agent:") {
                        e.value().cancel();
                    }
                }
                cancel2.cancel();
            }
            two_hop_reply(target, method, p)
        };
        let outcome = drive_two_hop(&st, &mut rx, &mut h, &mut events, &mut reply, true).await;
        let fork_payload = events.iter().find_map(|e| match e {
            TwoHopEvent::SessionRpc(m, p) if m == "session/fork" => Some(p.clone()),
            _ => None,
        }).expect("经 session/fork 派生");
        let spawn_op = events.iter().find_map(|e| match e {
            TwoHopEvent::SessionRpc(m, p) if m == "session/append" => p["entries"].as_array()
                .and_then(|a| a.iter().find(|e| e["event"]["op"] == "subagentSpawn"))
                .map(|e| e["event"].clone()),
            _ => None,
        }).expect("落了 subagentSpawn op");
        assert_eq!(fork_payload["title"], "general-purpose: 实现方案", "子会话标题用规范短名");
        assert_eq!(spawn_op["kind"], "general-purpose", "派生记录 kind 用规范短名");
        assert_eq!(spawn_op["callId"], "wa-s1-tu1");
        assert_eq!(spawn_op["contextMode"], "fork");
        let c = outcome["content"].as_str().unwrap();
        assert!(c.ends_with("\n终止原因：user_cancel\n上下文：fork"), "{c}");
    }

    /// 入参校验在触达 session 之前：缺 task / 缺 sessionId / 子代理调用——均 isError 回喂，不发帧
    #[tokio::test]
    async fn task_resume_args_validation() {
        let (st, mut rx) = make_state_with_rx();
        let mut no_task = resume_params();
        no_task["args"] = json!({"sessionId":"sub-1"});
        let mut no_sid = resume_params();
        no_sid["args"] = json!({"task":"x"});
        let mut blank_sid = resume_params();
        blank_sid["args"] = json!({"sessionId":"  ","task":"x"});
        let mut too_long = resume_params();
        too_long["args"]["task"] = json!("字".repeat(crate::core::brief::BRIEF_CAP + 1));
        let mut nested = resume_params();
        nested["subagent"] = json!(true);
        for (label, p, needle) in [
            ("缺 task", no_task, "缺少 task 参数"),
            ("缺 sessionId", no_sid, "缺少 sessionId 参数"),
            ("sessionId 空白", blank_sid, "缺少 sessionId 参数"),
            ("超长", too_long, "任务书过长"),
            ("子代理调用", nested, "深度=1 不变量"),
        ] {
            let r = execute(&st, p, None).await;
            assert_eq!(r["isError"], true, "{label}");
            let c = r["content"].as_str().unwrap();
            assert!(c.contains(needle), "{label}: {c}");
        }
        assert!(rx.try_recv().is_err(), "校验失败不发任何帧");
    }

    /// 长调用接入（两跳）：续作在途期间两跳路由均已登记（跳 ① 本跳令牌、跳 ② 执行端令牌），
    /// 任务终了双双移除；续作前失败（-32200）isError 回喂，消息经码前缀剥离还原原文、
    /// 尾注照带目标子会话
    #[tokio::test]
    async fn task_resume_registers_route_while_in_flight() {
        let (st, mut rx) = make_state_with_rx();
        let s2 = st.clone();
        let mut h = tokio::spawn(async move {
            execute(&s2, resume_params(), Some("#water-tools:wtool-r".into())).await
        });
        let mut events = Vec::new();
        let st2 = st.clone();
        let mut gets = 0usize;
        let mut reply = move |target: &str, method: &str, p: &Value| -> Result<Value, String> {
            if target == "#water-session" && method == "session/get" {
                gets += 1;
                if gets == 1 {
                    // 第一条 = agents/send 执行端的父会话 meta 读取：此刻两跳路由均已登记
                    assert!(st2.task_routes.contains_key("#water-tools:wtool-r"), "跳 ① 在途已登记");
                    assert!(
                        st2.task_routes.iter().any(|e| e.key().starts_with("#water-agent:")),
                        "跳 ②（自路由）在途已登记"
                    );
                    return Ok(json!({"session": {
                        "sessionId": "s1", "rootPath": "D:/p", "title": "协调", "posture": "agent",
                        "model": "mock/parent", "isSubagent": false, "state": "active",
                    }}));
                }
                // 第二条 = 目标子会话在档事实：不存在
                return Err("-32110: session not found".into());
            }
            two_hop_reply(target, method, p)
        };
        let r = drive_two_hop(&st, &mut rx, &mut h, &mut events, &mut reply, true).await;
        // 出站帧形锚点（E.1）：agents/send、Route-Id 与 jsonrpc id 同为 raw（无冒号组装）
        let (m, _, raw) = match &events[0] {
            TwoHopEvent::AgentsCall(m, _, raw) => (m.clone(), (), raw.clone()),
            other => panic!("首帧应是 agents/execute 自路由：{other:?}"),
        };
        assert_eq!(m, "agents/send");
        assert!(!raw.contains(':'), "Route-Id/raw 为不带冒号的 raw：{raw}");
        assert_eq!(r["isError"], true);
        assert_eq!(r["summary"], "error");
        let c = r["content"].as_str().unwrap();
        assert!(c.contains("不存在或已被删除"), "{c}");
        assert!(c.ends_with("子会话：sub-1\n终止原因：resume_failed\n上下文：isolated"), "{c}");
        assert!(st.task_routes.get("#water-tools:wtool-r").is_none(), "任务终了移除跳 ① 路由");
        assert!(
            st.task_routes.iter().all(|e| !e.key().starts_with("#water-agent:")),
            "任务终了移除跳 ② 路由"
        );
    }

    /// 后台续作：立即返回回执（summary 末尾 bg-* id；表项带 resume 标记、kind 待回查）→ 续作前
    /// 失败同样走 taskDone（subSessionId 带目标子会话）→ 终态表项保留 resume 标记 → task_output
    /// 文案按「续作」
    #[tokio::test]
    async fn task_resume_background_receipt_and_terminal() {
        let (st, mut rx) = make_state_with_rx();
        let mut p = resume_params();
        p["args"]["background"] = json!(true);
        let r = execute(&st, p, Some("#water-tools:wtool-b".into())).await;
        assert_eq!(r["isError"], false);
        let content = r["content"].as_str().unwrap();
        let summary = r["summary"].as_str().unwrap();
        assert!(content.starts_with("后台续作已派发（id=bg-") && content.contains("子会话=sub-1"), "{content}");
        let task_id = summary.strip_prefix("后台续作 ").unwrap().to_string();
        assert!(task_id.starts_with("bg-") && task_id.len() == 11, "bg-* id 在 summary 末尾：{summary}");
        let e = st.background_tasks.get(&task_id).unwrap().value().clone();
        assert_eq!((e["status"].as_str(), e["resume"].as_bool(), e["kind"].as_str()),
            (Some("running"), Some(true), Some("")));
        assert!(st.task_routes.get("#water-tools:wtool-b").is_none(), "后台分支不登记 cancel 路由（仅心跳）");

        // 后台任务起跑（自路由两跳）：外层 execute 已随 taskId 立即返回，后台任务持有
        // agents/send 长调用——手动驱动：读父会话 → 目标子会话不存在 → -32200 →
        // resume_failed → taskDone op + 事件
        let mut inner: Option<(String, tokio::task::JoinHandle<Result<Value, crate::protocol::AgentError>>)> = None;
        let mut done_op = Value::Null;
        let mut done_event = Value::Null;
        let mut first_get = Value::Null;
        for _ in 0..400 {
            // 内层执行端完成 → 回填外层（后台任务随 ack 继续：taskDone 落轨 + 事件）
            if let Some((raw, h)) = inner.take() {
                if h.is_finished() {
                    let result = h.await
                        .unwrap_or_else(|e| Err(crate::protocol::AgentError::Internal(format!("join: {e}"))));
                    assert!(st.rpc.reply_for_test(&raw, result.map_err(agent_err_wire)).await, "后台长调用应在途");
                } else {
                    inner = Some((raw, h));
                }
            }
            if !done_op.is_null() && !done_event.is_null() {
                break;
            }
            match tokio::time::timeout(std::time::Duration::from_millis(25), rx.recv()).await {
                Err(_) => continue,
                Ok(None) => panic!("出站通道关闭"),
                Ok(Some(frame)) => {
                    if let Some((target, method, params, raw)) = split_request_of(&frame) {
                        if target == "#water-agent" && method.starts_with("agents/") {
                            let s2 = st.clone();
                            let rid = format!("#water-agent:{raw}");
                            inner = Some((raw, tokio::spawn(async move {
                                crate::handlers::handle_request(&method, Some(rid), params, Some("#water-agent".to_string()), &s2).await
                            })));
                            continue;
                        }
                        if method == "session/get" && first_get.is_null() {
                            first_get = params.clone();
                        }
                        // 父会话 meta 正常回；目标子会话不存在
                        let r = if method == "session/get" && params["sessionId"] == "sub-1" {
                            Err("-32110: session not found".into())
                        } else {
                            two_hop_reply(&target, &method, &params)
                        };
                        assert!(st.rpc.reply_for_test(&raw, r).await);
                        if method == "session/append" {
                            for e in params["entries"].as_array().unwrap() {
                                if e["event"]["op"] == "taskDone" {
                                    done_op = e["event"].clone();
                                }
                            }
                        }
                        continue;
                    }
                    if let Ok(melon_protocol::Message::Notification(n)) = melon_protocol::Message::from_bytes(&frame.body) {
                        if n.params["params"]["kind"] == "taskDone" {
                            done_event = n.params["params"].clone();
                        }
                    }
                }
            }
        }
        assert_eq!(first_get["sessionId"], "s1", "agents/send 执行端先读父会话 meta（session 侧为准）");
        let op = &done_op;
        assert_eq!(op["op"], "taskDone");
        assert_eq!(op["taskId"], task_id.as_str());
        assert_eq!(op["outcome"], "failed");
        assert_eq!(op["stopReason"], "resume_failed");
        assert_eq!(op["subSessionId"], "sub-1", "续作前失败也带目标子会话");
        assert_eq!(op["turnId"], "t1");
        let ev = &done_event;
        assert_eq!(ev["kind"], "taskDone");
        assert_eq!(ev["taskId"], task_id.as_str());
        assert_eq!(ev["subagentKind"], "续作", "定义回查前失败按「续作」展示");
        assert_eq!(ev["subSessionId"], "sub-1");
        assert_eq!(ev["stopReason"], "resume_failed");

        // 终态表项：保留续作标记；task_output 文案
        let e = st.background_tasks.get(&task_id).unwrap().value().clone();
        assert_eq!(e["status"], "failed");
        assert_eq!(e["resume"], true, "终态条目保留续作标记");
        assert_eq!((e["kind"].as_str(), e["subSessionId"].as_str()), (Some("续作"), Some("sub-1")));
        let r = execute(&st, json!({"name":"task_output","args":{"taskId": task_id},"sessionId":"s1"}), None).await;
        let c = r["content"].as_str().unwrap();
        assert!(c.contains("（续作）失败：") && c.contains("子会话：sub-1"), "{c}");
    }

    /// 两跳取消链（验收，内部计划 §4.7）：续作进入子会话循环、新任务刚落账时父
    /// turn 取消 → 跳 ① 的调度层发 Mode: cancel 给跳 ②（Target == #water-agent、Route-Id
    /// = 内层 raw）→ 执行端令牌取消 → 子代理 turn 以 user_cancel 收敛并照常回终态
    /// → 调度层宽限等待拿到终态，回流与直调时代逐字节一致（尾注带子会话）；重复取消
    /// 幂等——只落一条 turnEnd；占用释放、两跳路由移除
    #[tokio::test]
    async fn task_resume_cancel_linked_to_parent_turn() {
        let (st, mut rx) = make_state_with_rx();
        st.agents.insert("water-agent:explore".into(), crate::core::agent_registry::AgentDefinition {
            kind: "json".into(), visibility: "spawned".into(), ..Default::default()
        });
        let cancel = CancellationToken::new();
        let parent = std::sync::Arc::new(SessionHandle::new(Posture::Agent));
        *parent.turn_cancel.lock().unwrap() = Some(cancel.clone());
        st.sessions.insert("s1".into(), parent);
        let route = "#water-tools:wtool-c".to_string();
        let s2 = st.clone();
        let route_for_task = route.clone();
        let mut h = tokio::spawn(async move { execute(&s2, resume_params(), Some(route_for_task)).await });
        let mut events = Vec::new();
        let (st2, cancel2) = (st.clone(), cancel.clone());
        let mut child_turn = String::new();
        let mut turn_end_appends = 0usize;
        // 闭包按可变借用捕获（drive 返回后 drop 即还借，读 child_turn/计数）
        let mut reply = |target: &str, method: &str, p: &Value| -> Result<Value, String> {
            if method == "session/append" {
                let ops = ops_of_param(p);
                if ops.contains(&"turnStart".to_string()) {
                    // 新任务刚落账：此刻两跳路由已登记 → 父 turn 取消（级联向跳 ②）
                    assert!(st2.task_routes.contains_key("#water-tools:wtool-c"), "跳 ① 在途已登记");
                    assert!(
                        st2.task_routes.iter().any(|e| e.key().starts_with("#water-agent:")),
                        "跳 ② 在途已登记"
                    );
                    if let Some(t) = p["entries"].as_array().and_then(|a| a.iter()
                        .find(|e| e["event"]["op"] == "turnStart")).and_then(|e| e["event"]["turnId"].as_str()) {
                        child_turn = t.to_string();
                    }
                    // 确定性收敛（同 fork 用例注释）：同步直取消执行端令牌，消除帧序竞态；
                    // 真实 Mode: cancel 帧随后到达（下方事件断言），驱动 abort 再取消幂等
                    for e in st2.task_routes.iter() {
                        if e.key().starts_with("#water-agent:") {
                            e.value().cancel();
                        }
                    }
                    cancel2.cancel();
                    // 重复取消（幂等验收）：cancel() 二次触发不得产生第二条 turn 终态
                    cancel2.cancel();
                }
                if ops.contains(&"turnEnd".to_string()) {
                    turn_end_appends += 1;
                }
            }
            two_hop_reply(target, method, p)
        };
        let outcome = drive_two_hop(&st, &mut rx, &mut h, &mut events, &mut reply, true).await;
        drop(reply);
        assert!(!child_turn.is_empty(), "应观测到续作 turn 起跑");
        assert_eq!(turn_end_appends, 1, "同一子代理无论收到几次取消只落一条 turnEnd");
        // Mode: cancel 发向跳 ②：Target == #water-agent、Route-Id == 内层 raw（E.2）
        let inner_raw = match events.iter().find_map(|e| match e {
            TwoHopEvent::AgentsCall(m, _, raw) if m == "agents/send" => Some(raw.clone()),
            _ => None,
        }) {
            Some(r) => r,
            None => panic!("应发出 agents/send 自路由"),
        };
        assert!(
            events.iter().any(|e| matches!(e,
                TwoHopEvent::CancelFrame(t, r) if t == "#water-agent" && *r == inner_raw)),
            "父取消应向跳 ② 发 Mode: cancel（Route-Id == 内层 raw）"
        );
        // 回流与直调时代逐字节一致：终态经 Mode: final 返回（宽限等待拿到），尾注带子会话
        assert_eq!((outcome["isError"].as_bool(), outcome["summary"].as_str()), (Some(true), Some("error")));
        let c = outcome["content"].as_str().unwrap();
        assert!(c.starts_with("子代理已随主任务取消。")
            && c.ends_with("子会话：sub-1\n终止原因：user_cancel\n上下文：isolated"), "{c}");
        assert!(st.task_routes.get(&route).is_none(), "任务终了移除跳 ① 路由");
        assert!(
            st.task_routes.iter().all(|e| !e.key().starts_with("#water-agent:")),
            "任务终了移除跳 ② 路由"
        );
        let child = st.sessions.get("sub-1").expect("续作须占用子会话句柄");
        assert!(!child.busy.load(std::sync::atomic::Ordering::SeqCst), "运行结束即释放占用");
        let rec = st.turns.get(&child_turn).map(|r| r.clone()).expect("续作 turn 须注册");
        assert_eq!((rec.session_id.as_str(), rec.status.as_str(), rec.stop_reason.as_deref()),
            ("sub-1", "cancelled", Some("user_cancel")));
    }

    // ══ Phase 1 新增覆盖（内部计划 §10 验收 E.1-E.7）══

    /// E.1 同步派发出站帧 + 结果等价：出站 Target == "#water-agent"、method ==
    /// agents/execute、Route-Id 与 jsonrpc id 同为 raw；执行端响应（canned end_turn）
    /// 重建的 SubagentOutcome 走既有 sync_result——工具结果与进程内直调时代逐字节一致
    ///（content 含「子会话：」尾注、summary、isError、meta.subagent）
    #[tokio::test]
    async fn sync_dispatch_outbound_frame_and_result_equivalence() {
        let (st, mut rx) = make_state_with_rx();
        let s2 = st.clone();
        let mut h = tokio::spawn(async move { execute(&s2, task_params(None), Some("#water-tools:wtool-e".into())).await });
        let mut events = Vec::new();
        // 隔离模式：agents/execute 由闭包 canned 应答（执行端正确性由全链路测试覆盖）
        let canned = json!({
            "agent": "general-purpose", "subSessionId": "sub-1", "subTurnId": null,
            "contextMode": "isolated", "sourceTurnId": null,
            "status": "done", "stopReason": "end_turn",
            "output": "发现 3 处调用点", "question": null,
        });
        let mut canned_reply = move |_target: &str, method: &str, _p: &Value| -> Result<Value, String> {
            let _ = method;
            Ok(canned.clone())
        };
        let r = drive_two_hop(&st, &mut rx, &mut h, &mut events, &mut canned_reply, false).await;
        // 出站帧形锚点
        let (method, params, raw) = match events.first() {
            Some(TwoHopEvent::AgentsCall(m, p, raw)) => (m.clone(), p.clone(), raw.clone()),
            other => panic!("首帧应是 agents/execute 自路由：{other:?}"),
        };
        assert_eq!(method, "agents/execute");
        assert!(!raw.contains(':'), "Route-Id 与 jsonrpc id 同为 raw：{raw}");
        assert_eq!(params["agent"], "general-purpose");
        assert_eq!(params["task"], "实现方案");
        assert_eq!(params["parentSessionId"], "s1", "链透传父会话");
        assert_eq!(params["parentTurnId"], "t1");
        assert_eq!(params["rootPath"], "D:/p");
        assert_eq!(params["posture"], "agent", "posture 显式随链（不回落 ask）");
        assert_eq!(params["taskRef"], json!({"callId": "wa-s1-tu1"}));
        // 工具结果逐字节等价（与 sync_result_content_carries_trailer 同一口径）
        assert_eq!(r, json!({
            "content": "发现 3 处调用点\n\n---\n子会话：sub-1\n终止原因：end_turn\n上下文：isolated",
            "isError": false,
            "summary": "task general-purpose 完成",
            "meta": {"subagent": {
                "subSessionId": "sub-1", "stopReason": "end_turn",
                "contextMode": "isolated", "sourceTurnId": null,
            }},
        }));
        assert!(st.task_routes.get("#water-tools:wtool-e").is_none(), "任务终了移除路由");
    }

    /// E.2b 并行两路只取消其中一路：A 路父令牌在观察到出站请求后被取消 → 仅 A 发 Mode: cancel
    /// 并收敛 user_cancel；B 路不受影响照常完成。两路以 agent 名区分（explore / review）
    #[tokio::test]
    async fn two_hop_cancel_hits_only_its_own_route() {
        let (st, mut rx) = make_state_with_rx();
        let cancel_a = CancellationToken::new();
        let cancel_b = CancellationToken::new();
        // execute 从会话句柄读父 turn 令牌——A/B 各自会话各挂各的令牌（并行两路互不影响）
        let ha_parent = std::sync::Arc::new(SessionHandle::new(Posture::Agent));
        *ha_parent.turn_cancel.lock().unwrap() = Some(cancel_a.clone());
        st.sessions.insert("s1".into(), ha_parent);
        let hb_parent = std::sync::Arc::new(SessionHandle::new(Posture::Agent));
        *hb_parent.turn_cancel.lock().unwrap() = Some(cancel_b.clone());
        st.sessions.insert("s2".into(), hb_parent);
        let mut pa = task_params(None);
        pa["args"]["type"] = json!("explore");
        let mut pb = task_params(None);
        pb["args"]["type"] = json!("review");
        pb["sessionId"] = json!("s2");
        let sa = st.clone();
        let ha = tokio::spawn(async move { execute(&sa, pa, Some("#water-tools:wtool-a".into())).await });
        let sb = st.clone();
        let hb = tokio::spawn(async move { execute(&sb, pb, Some("#water-tools:wtool-b".into())).await });
        // canned 终态：A = user_cancel（执行端收敛后的正常终态响应），B = end_turn
        let cancelled = json!({
            "agent": "explore", "subSessionId": "sub-a", "subTurnId": null,
            "contextMode": "isolated", "sourceTurnId": null,
            "status": "failed", "stopReason": "user_cancel", "output": "子代理已随主任务取消。", "question": null,
        });
        let done = json!({
            "agent": "review", "subSessionId": "sub-b", "subTurnId": null,
            "contextMode": "isolated", "sourceTurnId": null,
            "status": "done", "stopReason": "end_turn", "output": "完成", "question": null,
        });
        let (mut raw_a, mut raw_b) = (String::new(), String::new());
        let mut cancel_frames: Vec<(String, String)> = Vec::new();
        // A 的终态回执挂起：观察到 A 的 Mode: cancel 后再回——保证 select! 的取消臂
        // 先于应答被 poll（应答先到会与已就绪的取消臂随机竞争，取消帧可能不发）
        let mut pending_reply: Option<(String, Value)> = None;
        for _ in 0..400 {
            if ha.is_finished() && hb.is_finished() && pending_reply.is_none() {
                break;
            }
            if let Some((raw, v)) = pending_reply.take() {
                assert!(st.rpc.reply_for_test(&raw, Ok(v)).await);
                continue;
            }
            match tokio::time::timeout(std::time::Duration::from_millis(20), rx.recv()).await {
                Err(_) => continue,
                Ok(None) => panic!("出站通道关闭"),
                Ok(Some(frame)) => {
                    if frame.header.mode == Some(melon_protocol::FrameMode::Cancel) {
                        let route = frame.header.route_id.clone().unwrap_or_default();
                        cancel_frames.push((
                            frame.header.target.clone().unwrap_or_default(),
                            route.clone(),
                        ));
                        if route == raw_a {
                            pending_reply = Some((raw_a.clone(), cancelled.clone()));
                        }
                        continue;
                    }
                    if let Some((target, method, params, raw)) = split_request_of(&frame) {
                        assert_eq!((target.as_str(), method.as_str()), ("#water-agent", "agents/execute"));
                        match params["agent"].as_str() {
                            Some("explore") => {
                                raw_a = raw.clone();
                                // 请求帧已观察 → 此刻注入父取消：应答未回，取消臂确定性胜出
                                cancel_a.cancel();
                            }
                            Some("review") => {
                                raw_b = raw.clone();
                                assert!(st.rpc.reply_for_test(&raw, Ok(done.clone())).await);
                            }
                            other => panic!("未预期的 agent：{other:?}"),
                        }
                    }
                }
            }
        }
        // 排空残余帧：Mode: cancel 可能晚于两路终态入队（非阻塞发送 + 各任务异步收敛）
        let drain_until = tokio::time::Instant::now() + std::time::Duration::from_millis(500);
        while tokio::time::Instant::now() < drain_until {
            match tokio::time::timeout(std::time::Duration::from_millis(50), rx.recv()).await {
                Err(_) => break,
                Ok(None) => break,
                Ok(Some(frame)) => {
                    if frame.header.mode == Some(melon_protocol::FrameMode::Cancel) {
                        cancel_frames.push((
                            frame.header.target.clone().unwrap_or_default(),
                            frame.header.route_id.clone().unwrap_or_default(),
                        ));
                    }
                }
            }
        }
        let ra = ha.await.unwrap();
        let rb = hb.await.unwrap();
        assert!(!raw_a.is_empty() && !raw_b.is_empty() && raw_a != raw_b, "两路各有一条自路由");
        // 仅 A 被取消：Mode: cancel 只发向 A 的 raw，B 无取消帧
        assert!(
            cancel_frames.iter().any(|(t, r)| t == "#water-agent" && r == &raw_a),
            "A 路应发 Mode: cancel（raw={raw_a}）：{cancel_frames:?}"
        );
        assert!(
            cancel_frames.iter().all(|(_, r)| r != &raw_b),
            "B 路不得收到取消：{cancel_frames:?}"
        );
        // A 收敛 user_cancel（尾注带子会话——终态经宽限等待拿到）；B 照常完成
        let ca = ra["content"].as_str().unwrap();
        assert!(ca.starts_with("子代理已随主任务取消。")
            && ca.ends_with("子会话：sub-a\n终止原因：user_cancel\n上下文：isolated"), "{ca}");
        assert_eq!(ra["summary"], "error");
        assert_eq!(rb["summary"], "task review 完成");
        assert_eq!(rb["isError"], false);
        assert_eq!(rb["meta"]["subagent"]["subSessionId"], "sub-b");
    }

    /// E.3 信号量等待可取消 + 路由先于 permit 登记：占满 4 个 permit 后第 5 路在等待中
    /// 被取消 → 不出现 session/new 出站帧、不落 subagentSpawn；经 agents/execute 执行端
    /// 路径取消时响应 status=failed/stopReason=user_cancel 且路由表项移除
    /// 占满全部并发槽位。测试并行执行时其他用例可能短暂持有 permit——循环等待直到
    /// 4 个全到手（now_or_never 抢不到就让渡调度，避免与其他用例竞争时 panic）
    async fn acquire_all_permits() -> Vec<tokio::sync::OwnedSemaphorePermit> {
        use futures::FutureExt as _;
        let sem = subagent::SUBAGENT_SEM.clone();
        let mut out: Vec<tokio::sync::OwnedSemaphorePermit> = Vec::new();
        while out.len() < 4 {
            match sem.clone().acquire_owned().now_or_never() {
                Some(Ok(p)) => out.push(p),
                Some(Err(_)) => panic!("并发槽位被关闭"),
                None => tokio::time::sleep(std::time::Duration::from_millis(10)).await,
            }
        }
        out
    }

    #[tokio::test]
    async fn sem_wait_cancellable_no_orphan_spawn() {
        // 直达执行体：占满槽位后派第 5 路，等待中取消——无任何出站帧
        let permits = acquire_all_permits().await;
        let (st, mut rx) = make_state_with_rx();
        let parent = SessionMeta {
            session_id: "s1".into(), root_path: "D:/p".into(), additional_roots: Vec::new(),
            title: String::new(), posture: Posture::Agent, model: "mock/m".into(),
            created_at: 0, last_active_at: 0, state: "active".into(),
            is_subagent: false, parent_id: None, agent_target: "water-agent:code".into(),
        };
        let cancel = CancellationToken::new();
        let cancel2 = cancel.clone();
        let s2 = st.clone();
        let h = tokio::spawn(async move {
            subagent::run_subagent(s2, &parent, subagent::SpawnRequest {
                parent_turn_id: "t1".into(),
                agent: "general-purpose".into(),
                brief: crate::core::brief::TaskBrief::task_only("任务"),
                parent_session: Some("s1".into()),
                context_mode: subagent::CONTEXT_ISOLATED.into(),
                task_ref: None,
            }, cancel2).await
        });
        // 确认卡在等待（200ms 内无任何出站帧）
        match tokio::time::timeout(std::time::Duration::from_millis(200), rx.recv()).await {
            Err(_) => {}
            Ok(other) => panic!("等待 permit 期间不应有任何出站帧：{other:?}"),
        }
        cancel.cancel();
        let out = h.await.unwrap();
        assert!(out.failed && out.sub_session_id.is_none() && out.stop_reason == "user_cancel",
            "等待中被取消：不建子会话、终态 user_cancel：{out:?}");
        assert!(rx.try_recv().is_err(), "取消前无 session/new：不留孤儿会话、不落 subagentSpawn");
        drop(permits);

        // 经 agents/execute 执行端：路由登记先于 permit 等待；等待中取消（Mode: cancel
        // 经 abort_turn_on_route 命中）→ 响应 failed/user_cancel、路由移除、无出站帧
        let permits2 = acquire_all_permits().await;
        let (st2, mut rx2) = make_state_with_rx();
        let s3 = st2.clone();
        let hp = tokio::spawn(async move {
            crate::handlers::handle_request(
                "agents/execute",
                Some("#water-agent:wa-canceltst".into()),
                json!({
                    "agent": "general-purpose", "task": "任务", "contextMode": "isolated",
                    "rootPath": "D:/p", "parentSessionId": "s1", "parentTurnId": "t1",
                    "model": "", "posture": "agent", "background": false,
                }),
                Some("#water-agent".to_string()),
                &s3,
            ).await
        });
        // 轮询等路由出现（登记先于 permit 等待——此刻槽位已满，handler 必在等待中）
        let mut registered = false;
        for _ in 0..100 {
            registered = st2.task_routes.contains_key("#water-agent:wa-canceltst");
            if registered {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(registered, "执行端先登记路由再等待 permit");
        crate::abort_turn_on_route(&st2, "#water-agent:wa-canceltst");
        let resp = tokio::time::timeout(std::time::Duration::from_secs(5), hp)
            .await.expect("取消后应立即收敛").unwrap();
        let resp = resp.unwrap_or_else(|e| panic!("执行端应回 Ok 终态响应: {e}"));
        assert_eq!(resp["status"], "failed");
        assert_eq!(resp["stopReason"], "user_cancel");
        assert!(resp["subSessionId"].is_null(), "未建子会话：无句柄");
        assert!(st2.task_routes.get("#water-agent:wa-canceltst").is_none(), "终了移除路由");
        assert!(rx2.try_recv().is_err(), "无 session/new 出站帧");
        drop(permits2);
    }

    /// E.4 agents/send 校验矩阵（经执行端全链路）：不存在 -32200 / 归属不符 -32201 /
    /// 仍在执行 -32202（session 侧 running 与进程内占用两路）/ 定义不在册与 kind:plugin
    /// -32203——错误码随 RPC 错误回传，message 为原文
    #[tokio::test]
    async fn agents_send_validation_matrix() {
        let def = |kind: &str, vis: &str| crate::core::agent_registry::AgentDefinition {
            kind: kind.into(), visibility: vis.into(), ..Default::default()
        };
        // ① 不存在：目标子会话 session/get -32110 → -32200
        let (st, mut rx) = make_state_with_rx();
        let s2 = st.clone();
        let h = tokio::spawn(async move {
            crate::handlers::handle_request("agents/send", None, send_params("sub-1"), Some("#water-agent".to_string()), &s2).await
        });
        let err = drive_session_script(&st, &mut rx, h, |gets, _| {
            gets.push(gets.len());
            match gets.len() {
                1 => Ok(json!({"session": parent_meta()})),
                _ => Err("-32110: session not found".into()),
            }
        }).await.unwrap_err();
        assert_eq!(err.code(), -32200);
        assert_eq!(err.to_string(), "子会话不存在或已被删除：sub-1", "message 为原文");

        // ② 归属不符：子会话 parentId 属别家 → -32201
        let (st, mut rx) = make_state_with_rx();
        let s2 = st.clone();
        let h = tokio::spawn(async move {
            crate::handlers::handle_request("agents/send", None, send_params("sub-1"), Some("#water-agent".to_string()), &s2).await
        });
        let err = drive_session_script(&st, &mut rx, h, |gets, _| {
            gets.push(gets.len());
            match gets.len() {
                1 => Ok(json!({"session": parent_meta()})),
                _ => Ok(json!({"session": {
                    "sessionId": "sub-1", "rootPath": "D:/p", "title": "x", "posture": "agent",
                    "model": "mock/child", "isSubagent": true, "parentId": "s-other", "state": "active",
                    "execution": { "status": "idle" },
                }})),
            }
        }).await.unwrap_err();
        assert_eq!(err.code(), -32201);

        // ③ 仍在执行（session 侧 running）→ -32202
        let (st, mut rx) = make_state_with_rx();
        let s2 = st.clone();
        let h = tokio::spawn(async move {
            crate::handlers::handle_request("agents/send", None, send_params("sub-1"), Some("#water-agent".to_string()), &s2).await
        });
        let err = drive_session_script(&st, &mut rx, h, |gets, _| {
            gets.push(gets.len());
            match gets.len() {
                1 => Ok(json!({"session": parent_meta()})),
                _ => Ok(json!({"session": {
                    "sessionId": "sub-1", "rootPath": "D:/p", "title": "x", "posture": "agent",
                    "model": "mock/child", "isSubagent": true, "parentId": "s1", "state": "active",
                    "execution": { "status": "running" },
                }})),
            }
        }).await.unwrap_err();
        assert_eq!(err.code(), -32202);
        assert!(err.to_string().contains("仍在执行"), "{err}");

        // ③' 进程内占用失败（ChildClaim busy）→ -32202
        let (st, mut rx) = make_state_with_rx();
        st.agents.insert("water-agent:explore".into(), def("json", "spawned"));
        let holder = std::sync::Arc::new(crate::core::agent_loop::SessionHandle::new(Posture::Agent));
        holder.busy.store(true, std::sync::atomic::Ordering::SeqCst);
        st.sessions.insert("sub-1".into(), holder);
        let s2 = st.clone();
        let h = tokio::spawn(async move {
            crate::handlers::handle_request("agents/send", None, send_params("sub-1"), Some("#water-agent".to_string()), &s2).await
        });
        let err = drive_session_script(&st, &mut rx, h, |gets, p| {
            gets.push(gets.len());
            reply_send_script(gets, p, "explore")
        }).await.unwrap_err();
        assert_eq!(err.code(), -32202);

        // ④ 定义不在册 → -32203
        let (st, mut rx) = make_state_with_rx();
        let s2 = st.clone();
        let h = tokio::spawn(async move {
            crate::handlers::handle_request("agents/send", None, send_params("sub-1"), Some("#water-agent".to_string()), &s2).await
        });
        let err = drive_session_script(&st, &mut rx, h, |gets, p| {
            gets.push(gets.len());
            reply_send_script(gets, p, "explore")
        }).await.unwrap_err();
        assert_eq!(err.code(), -32203);
        assert!(err.to_string().contains("已不在册"), "{err}");

        // ④' kind:plugin（D9：本期不支持续跑）→ -32203
        let (st, mut rx) = make_state_with_rx();
        st.agents.insert("water-agent:plug".into(), def("plugin", "spawned"));
        let s2 = st.clone();
        let h = tokio::spawn(async move {
            crate::handlers::handle_request("agents/send", None, send_params("sub-1"), Some("#water-agent".to_string()), &s2).await
        });
        let err = drive_session_script(&st, &mut rx, h, |gets, p| {
            gets.push(gets.len());
            reply_send_script(gets, p, "plug")
        }).await.unwrap_err();
        assert_eq!(err.code(), -32203);
        assert!(err.to_string().contains("kind:plugin"), "{err}");
    }

    /// agents/send 矩阵测试的入参
    fn send_params(sub: &str) -> Value {
        json!({
            "subSessionId": sub,
            "parentSessionId": "s1",
            "parentTurnId": "t9",
            "task": "返工",
            "posture": "agent",
            "background": false,
        })
    }

    /// agents/send 矩阵测试的父会话 meta（session 侧）
    fn parent_meta() -> Value {
        json!({
            "sessionId": "s1", "rootPath": "D:/p", "title": "协调", "posture": "agent",
            "model": "mock/parent", "isSubagent": false, "state": "active",
        })
    }

    /// 子会话在档 + 派生记录 + 首条消息都就绪（kind 由用例给定：占用失败用在册定义，
    /// 定义不在册用空注册表、kind:plugin 用 plug）
    fn reply_send_script(gets: &mut Vec<usize>, _p: &Value, kind: &str) -> Result<Value, String> {
        let n = gets.len();
        match n {
            1 => Ok(json!({"session": parent_meta()})),
            2 => Ok(json!({"session": {
                "sessionId": "sub-1", "rootPath": "D:/p", "title": "explore: 摸底", "posture": "fullAccess",
                "model": "mock/child", "isSubagent": true, "parentId": "s1", "state": "active",
                "execution": { "status": "idle" },
            }})),
            3 => Ok(json!({"entries": [
                {"op":"subagentSpawn","subSessionId":"sub-1","kind":kind,"ts":1},
            ]})),
            4 => Ok(json!({"entries": [
                {"type":"user","text":"父会话：s1\n\n# 任务\n摸底","ts":1,"seq":1},
            ]})),
            other => panic!("未预期的第 {other} 次 session RPC"),
        }
    }

    /// 驱动「执行端直调 + 拦截 session RPC」到完成，回执由闭包给出；返回 handler 终态
    async fn drive_session_script(
        st: &std::sync::Arc<crate::State>,
        rx: &mut tokio::sync::mpsc::Receiver<melon_protocol::Frame>,
        h: tokio::task::JoinHandle<Result<Value, crate::protocol::AgentError>>,
        mut script: impl FnMut(&mut Vec<usize>, &Value) -> Result<Value, String>,
    ) -> Result<Value, crate::protocol::AgentError> {
        let mut gets: Vec<usize> = Vec::new();
        for _ in 0..400 {
            if h.is_finished() {
                return h.await.unwrap();
            }
            match tokio::time::timeout(std::time::Duration::from_millis(20), rx.recv()).await {
                Err(_) => continue,
                Ok(None) => panic!("出站通道关闭"),
                Ok(Some(frame)) => {
                    if let Some((_target, _method, params, raw)) = split_request_of(&frame) {
                        let r = script(&mut gets, &params);
                        assert!(st.rpc.reply_for_test(&raw, r).await);
                    }
                }
            }
        }
        panic!("执行端未在时限内完成");
    }

    /// E.5 agents/status 归属过滤：只回本父会话派发的任务；他父条目不返回（不泄露存在性、
    /// 不查账本）；未知 taskId 走两源对账（内存表 → 父会话执行轨 taskDone）→ lost
    #[tokio::test]
    async fn agents_status_filters_by_parent() {
        let (st, mut rx) = make_state_with_rx();
        st.background_tasks.insert("bg-mine".into(), json!({
            "taskId": "bg-mine", "kind": "explore", "task": "t", "status": "done",
            "result": "报告", "subSessionId": "sub-1", "stopReason": "end_turn",
            "parentSessionId": "s1", "plugin": "#water-agent", "startedAt": 1,
        }));
        st.background_tasks.insert("bg-other".into(), json!({
            "taskId": "bg-other", "kind": "explore", "task": "t", "status": "running",
            "parentSessionId": "s2", "plugin": "#water-agent", "startedAt": 1,
        }));
        let s2 = st.clone();
        let h = tokio::spawn(async move {
            crate::handlers::handle_request(
                "agents/status",
                None,
                json!({"parentSessionId": "s1", "taskIds": ["bg-mine", "bg-other", "bg-ghost"]}),
                Some("#water-agent".to_string()),
                &s2,
            ).await
        });
        let mut ledger_queried = false;
        let r = loop {
            if h.is_finished() {
                break h.await.unwrap().unwrap();
            }
            match tokio::time::timeout(std::time::Duration::from_millis(20), rx.recv()).await {
                Err(_) => continue,
                Ok(None) => panic!("出站通道关闭"),
                Ok(Some(frame)) => {
                    if let Some((_t, method, params, raw)) = split_request_of(&frame) {
                        assert_eq!(method, "session/getEntries");
                        assert_eq!(params["sessionId"], "s1", "账本查询限定本父会话");
                        ledger_queried = true;
                        assert!(st.rpc.reply_for_test(&raw, Ok(json!({"entries": []}))).await);
                    }
                }
            }
        };
        assert!(ledger_queried, "未知 taskId 走了父会话执行轨第二源");
        let tasks = r["tasks"].as_array().unwrap();
        assert_eq!(tasks.len(), 2, "他父条目不返回（bg-other 被过滤）");
        assert_eq!(tasks[0], json!({
            "taskId": "bg-mine", "subSessionId": "sub-1", "agent": "explore",
            "plugin": "#water-agent", "status": "done", "stopReason": "end_turn",
            "output": "报告", "question": null, "meta": null,
        }));
        assert_eq!(tasks[1]["taskId"], "bg-ghost");
        assert_eq!(tasks[1]["status"], "lost", "双 miss 判 lost");
        assert!(tasks.iter().all(|t| t["taskId"] != "bg-other"), "不泄露他父任务存在性");
    }

    /// E.6 agents/cancel：命中取消表 → cancelled 且令牌被取消（幂等，二次仍 cancelled）；
    /// 未知 taskId → not_found；已终态 → already_terminal；归属不符 → -32201；
    /// subSessionId 反查亦命中
    #[tokio::test]
    async fn agents_cancel_hits_unknown_and_terminal() {
        let (st, _rx) = make_state_with_rx();
        st.background_tasks.insert("bg-1".into(), json!({
            "taskId": "bg-1", "kind": "explore", "task": "t", "status": "running",
            "parentSessionId": "s1", "plugin": "#water-agent", "startedAt": 1,
        }));
        st.background_tasks.insert("bg-done".into(), json!({
            "taskId": "bg-done", "kind": "explore", "task": "t", "status": "done",
            "parentSessionId": "s1", "plugin": "#water-agent", "startedAt": 1,
        }));
        st.background_tasks.insert("bg-foreign".into(), json!({
            "taskId": "bg-foreign", "kind": "explore", "task": "t", "status": "running",
            "parentSessionId": "s2", "plugin": "#water-agent", "startedAt": 1,
        }));
        let tok1 = CancellationToken::new();
        st.task_cancels.insert("bg-1".into(), tok1.clone());
        // 命中：cancelled + 令牌取消 + 幂等
        let r = crate::handlers::handle_request(
            "agents/cancel", None,
            json!({"parentSessionId": "s1", "taskId": "bg-1"}),
            Some("#water-agent".to_string()), &st).await.unwrap();
        assert_eq!(r, json!({"ok": true, "status": "cancelled", "taskId": "bg-1"}));
        assert!(tok1.is_cancelled(), "执行端子代理令牌被取消");
        let r = crate::handlers::handle_request(
            "agents/cancel", None,
            json!({"parentSessionId": "s1", "taskId": "bg-1"}),
            Some("#water-agent".to_string()), &st).await.unwrap();
        assert_eq!(r["status"], "cancelled", "幂等：重复取消同一任务");
        // 已终态
        let r = crate::handlers::handle_request(
            "agents/cancel", None,
            json!({"parentSessionId": "s1", "taskId": "bg-done"}),
            Some("#water-agent".to_string()), &st).await.unwrap();
        assert_eq!(r["status"], "already_terminal");
        // 未知
        let r = crate::handlers::handle_request(
            "agents/cancel", None,
            json!({"parentSessionId": "s1", "taskId": "bg-ghost"}),
            Some("#water-agent".to_string()), &st).await.unwrap();
        assert_eq!(r["status"], "not_found");
        // 归属不符
        let e = crate::handlers::handle_request(
            "agents/cancel", None,
            json!({"parentSessionId": "s1", "taskId": "bg-foreign"}),
            Some("#water-agent".to_string()), &st).await.unwrap_err();
        assert_eq!(e.code(), -32201);
        // subSessionId 反查（同父会话）
        st.background_tasks.get_mut("bg-1").unwrap().value_mut()["subSessionId"] = json!("sub-1");
        let r = crate::handlers::handle_request(
            "agents/cancel", None,
            json!({"parentSessionId": "s1", "subSessionId": "sub-1"}),
            Some("#water-agent".to_string()), &st).await.unwrap();
        assert_eq!(r["status"], "cancelled");
        // subSessionId 未命中后台表 → not_found（不得误报 -32098 缺参数）
        let r = crate::handlers::handle_request(
            "agents/cancel", None,
            json!({"parentSessionId": "s1", "subSessionId": "sub-missing"}),
            Some("#water-agent".to_string()), &st).await.unwrap();
        assert_eq!(r, json!({"ok": true, "status": "not_found"}));
        // subSessionId 命中他父会话 → -32201
        st.background_tasks.get_mut("bg-foreign").unwrap().value_mut()["subSessionId"] = json!("sub-foreign");
        let e = crate::handlers::handle_request(
            "agents/cancel", None,
            json!({"parentSessionId": "s1", "subSessionId": "sub-foreign"}),
            Some("#water-agent".to_string()), &st).await.unwrap_err();
        assert_eq!(e.code(), -32201);
        // taskId 与 subSessionId 均缺失 → -32098 InvalidBoundary
        let e = crate::handlers::handle_request(
            "agents/cancel", None,
            json!({"parentSessionId": "s1"}),
            Some("#water-agent".to_string()), &st).await.unwrap_err();
        assert_eq!(e.code(), -32098);
    }

    /// 评审回归（P1-1）：agents/send 带 taskRef.taskId 时同步登记 task_cancels，
    /// 运行期可被 agents/cancel 命中并取消；结束/早退后由 RAII 守卫自动注销
    #[tokio::test]
    async fn agents_send_registers_and_cleans_task_cancel() {
        let (st, mut rx) = make_state_with_rx();
        st.background_tasks.insert("bg-res-1".into(), json!({
            "taskId": "bg-res-1", "kind": "explore", "task": "继续", "status": "running",
            "parentSessionId": "s1", "plugin": "#water-agent", "startedAt": 1,
        }));
        let s2 = st.clone();
        let h = tokio::spawn(async move {
            crate::handlers::handle_request(
                "agents/send",
                Some("#water-agent:raw-send".into()),
                json!({
                    "subSessionId": "sub-1",
                    "parentSessionId": "s1",
                    "parentTurnId": "t2",
                    "task": "继续分析",
                    "taskRef": { "taskId": "bg-res-1" },
                }),
                Some("#water-agent".to_string()),
                &s2,
            ).await
        });
        // 等待首个出站 session/get（父会话 meta）：此刻取消登记已先于 await 完成
        let raw_get = loop {
            match tokio::time::timeout(std::time::Duration::from_millis(500), rx.recv()).await {
                Ok(Some(frame)) => {
                    if let Some((_t, method, _p, raw)) = split_request_of(&frame) {
                        assert_eq!(method, "session/get");
                        break raw;
                    }
                }
                other => panic!("预期收到 session/get：{other:?}"),
            }
        };
        // 在途调用 agents/cancel：应命中 task_cancels 并取消该续作令牌
        let cr = crate::handlers::handle_request(
            "agents/cancel", None,
            json!({"parentSessionId": "s1", "taskId": "bg-res-1"}),
            Some("#water-agent".to_string()), &st,
        ).await.unwrap();
        assert_eq!(cr, json!({"ok": true, "status": "cancelled", "taskId": "bg-res-1"}));
        assert!(st.task_cancels.get("bg-res-1").unwrap().is_cancelled(), "续作令牌已被取消");
        // 回执父会话有效 meta → 进 resume_subagent 后因令牌已取消直接收敛 user_cancel，
        // 同时验证 RAII 守卫自动清理 task_routes 与 task_cancels
        assert!(st.rpc.reply_for_test(
            &raw_get,
            Ok(json!({"session": {"rootPath": "D:/p", "posture": "agent", "model": "mock/m"}})),
        ).await);
        let resp = h.await.unwrap().unwrap();
        assert_eq!(resp["status"], "failed");
        assert_eq!(resp["stopReason"], "user_cancel");
        assert_eq!(resp["subSessionId"], "sub-1");
        assert!(st.task_cancels.get("bg-res-1").is_none(), "结束后 task_cancels 自动清理");
        assert!(st.task_routes.get("#water-agent:raw-send").is_none(), "结束后 task_routes 自动清理");
    }

    /// 评审回归（P2）：agents/status 对重复 taskIds 去重，且仅剩 foreign 项时不发账本 RPC
    #[tokio::test]
    async fn agents_status_dedups_and_skips_ledger_for_foreign_only() {
        let (st, mut rx) = make_state_with_rx();
        st.background_tasks.insert("bg-mine".into(), json!({
            "taskId": "bg-mine", "kind": "explore", "task": "t", "status": "done",
            "result": "ok", "subSessionId": "sub-1", "stopReason": "end_turn",
            "parentSessionId": "s1", "plugin": "#water-agent", "startedAt": 1,
        }));
        st.background_tasks.insert("bg-other".into(), json!({
            "taskId": "bg-other", "kind": "explore", "task": "t", "status": "running",
            "parentSessionId": "s2", "plugin": "#water-agent", "startedAt": 1,
        }));
        let r = crate::handlers::handle_request(
            "agents/status", None,
            json!({"parentSessionId": "s1", "taskIds": ["bg-mine", "bg-mine", "bg-other"]}),
            Some("#water-agent".to_string()), &st,
        ).await.unwrap();
        let tasks = r["tasks"].as_array().unwrap();
        assert_eq!(tasks.len(), 1, "重复 taskId 去重且 foreign 过滤");
        assert_eq!(tasks[0]["taskId"], "bg-mine");
        assert!(rx.try_recv().is_err(), "无真实 miss 时不应发 session/getEntries RPC");
    }

    // ── Phase 2a：subagent_request_input 与 needs_input 终态（内部计划 §5.2 / §6.3）──

    fn request_call(st: &std::sync::Arc<crate::State>, args: Value) -> impl std::future::Future<Output = Value> + '_ {
        execute(st, json!({"name":"subagent_request_input","subagent":true,"args":args}), None)
    }

    /// 贡献声明（contributes/tools/subagent_request_input.json）与执行分支同源：name 对得上
    /// execute 分发名；audience=subagent（主代理 schema 不可见）、risk=a + effect=readOnly
    /// （子代理 allowApproval=false 下可直通；不进写锁组）；schema 必填项与执行端校验一致
    #[test]
    fn request_input_contribution_matches_executor() {
        let raw = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/contributes/tools/subagent_request_input.json"
        )).unwrap();
        let d: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(d["name"], "subagent_request_input", "分发名（execute 的 match 臂）");
        assert_eq!(d["audience"], "subagent");
        assert_eq!((d["risk"]["level"].as_str(), d["risk"]["refineable"].as_bool()),
            (Some("a"), Some(false)));
        assert_eq!(d["effect"], "readOnly");
        let schema = &d["parametersSchema"];
        assert_eq!(schema["type"], "object", "注册表装载校验：parametersSchema.type 须为 object");
        assert_eq!(schema["required"], json!(["summary", "kind", "title"]), "与执行端必填一致");
        assert_eq!(schema["properties"]["kind"]["enum"], json!(["choice", "confirm", "input"]));
        for key in ["options", "multiSelect", "allowFreeText", "recommendedOptionId", "context"] {
            assert!(schema["properties"].get(key).is_some(), "schema 应声明 {key}");
        }
        assert!(schema["properties"].get("audience").is_none(), "audience 是声明级字段，不是工具参数");
        // 受众可见性：子代理可见（不受 allow 裁剪）、会话级不可见
        assert!(crate::core::agent_loop::tool_visible(&d, &[], true));
        assert!(crate::core::agent_loop::tool_visible(&d, &["read".to_string()], true));
        assert!(!crate::core::agent_loop::tool_visible(&d, &[], false));
    }

    /// 执行端硬拒（§5.2）：非子代理调用（subagent 缺失/false）回普通 isError ToolResult
    /// ——不升 RPC 错误、不产出 yield；主代理误调只得到一条失败结果，主 turn 终态不受影响
    #[tokio::test]
    async fn request_input_hard_rejects_non_subagent() {
        let (st, _rx) = make_state_with_rx();
        for params in [
            json!({"name":"subagent_request_input","args":{"summary":"s","kind":"input","title":"t"}}),
            json!({"name":"subagent_request_input","subagent":false,"args":{"summary":"s","kind":"input","title":"t"}}),
        ] {
            let r = execute(&st, params, None).await;
            assert_eq!(r["isError"], true);
            assert_eq!(r["summary"], "error");
            assert!(r["content"].as_str().unwrap().contains("只能由子代理调用"), "{r}");
            assert!(r.get("yield").is_none(), "硬拒不产出 yield：{r}");
        }
    }

    /// 参数校验与归一：choice 的 options 2–4 项、id/label 非空且 id 唯一、推荐项须命中；
    /// 失败回普通 isError（子代理可修正，不终止）；通过回 yield.needsInput{summary, question}，
    /// 归一后缺省布尔位不出键；kind 缺失按有无选项推断；confirm 多给的 options 忽略
    #[tokio::test]
    async fn request_input_validates_and_yields() {
        let (st, _rx) = make_state_with_rx();
        let r = request_call(&st, json!({
            "summary": " 已定位 12 处调用点，迁移方案需确认 ", "kind": "choice", "title": "采用哪种迁移方案？",
            "context": "两套方案都可行",
            "options": [
                {"id": "a", "label": "渐进迁移", "description": "分三期"},
                {"id": "b", "label": "一次性切换"},
            ],
            "multiSelect": false, "allowFreeText": true, "recommendedOptionId": "a",
        })).await;
        assert_eq!(r["isError"], false, "{r}");
        assert_eq!(r["summary"], "等待主代理确认");
        assert!(r["content"].as_str().unwrap().contains("本轮在此暂停"), "{}", r["content"]);
        assert_eq!(r["yield"]["needsInput"]["summary"], "已定位 12 处调用点，迁移方案需确认", "summary 先 trim");
        assert_eq!(r["yield"]["needsInput"]["question"], json!({
            "kind": "choice", "title": "采用哪种迁移方案？", "context": "两套方案都可行",
            "options": [
                {"id": "a", "label": "渐进迁移", "description": "分三期"},
                {"id": "b", "label": "一次性切换"},
            ],
            "recommendedOptionId": "a", "allowFreeText": true,
        }), "缺省 false 的布尔位不出键");

        for (args, needle) in [
            (json!({"kind":"input","title":"t"}), "缺少 summary"),
            (json!({"summary":"   ","kind":"input","title":"t"}), "缺少 summary"),
            (json!({"summary": 7,"kind":"input","title":"t"}), "summary"),
            (json!({"summary":"s","kind":"input"}), "缺少 title"),
            (json!({"summary":"s","kind":"yesno","title":"t"}), "kind 须为"),
            (json!({"summary":"s","kind":"choice","title":"t"}), "须提供 options"),
            (json!({"summary":"s","kind":"choice","title":"t","options":[{"id":"a","label":"x"}]}), "2–4 项"),
            (json!({"summary":"s","kind":"choice","title":"t","options":[
                {"id":"a","label":"x"},{"id":"a","label":"y"}]}), "须唯一"),
            (json!({"summary":"s","kind":"choice","title":"t","options":[
                {"id":"a","label":"x"},{"id":" ","label":"y"}]}), "非空 id"),
            (json!({"summary":"s","kind":"choice","title":"t","options":[
                {"id":"a","label":"x"},{"id":"b","label":"  "}]}), "非空 label"),
            (json!({"summary":"s","kind":"choice","title":"t","options":[{"id":"a"},{"id":"b","label":"y"}]}), "非空 label"),
            (json!({"summary":"s","kind":"choice","title":"t","options":[
                {"id":"a","label":"x"},{"id":"b","label":"y"}],"recommendedOptionId":"z"}), "须是 options 之一"),
        ] {
            let r = request_call(&st, args.clone()).await;
            assert_eq!(r["isError"], true, "{args}");
            let c = r["content"].as_str().unwrap();
            assert!(c.contains(needle), "{args} → {c}");
            assert!(r.get("yield").is_none(), "校验失败不产出 yield：{args}");
        }
        // kind 缺失推断：有 ≥2 项 options → choice；否则 input
        let r = request_call(&st, json!({"summary":"s","title":"t"})).await;
        assert_eq!(r["yield"]["needsInput"]["question"], json!({"kind": "input", "title": "t"}));
        let r = request_call(&st, json!({"summary":"s","title":"t","options":[
            {"id":"a","label":"x"},{"id":"b","label":"y"}]})).await;
        assert_eq!(r["yield"]["needsInput"]["question"]["kind"], "choice");
        // confirm（大小写不敏感）：多给的 options / 推荐项 / multiSelect 忽略，无选项键；
        // allowFreeText 保留（是否确认之外可附说明）
        let r = request_call(&st, json!({
            "summary":"s","kind":"Confirm","title":"继续？","multiSelect":true,"allowFreeText":true,
            "options":[{"id":"a","label":"x"},{"id":"b","label":"y"}],
        })).await;
        let q = &r["yield"]["needsInput"]["question"];
        assert_eq!((q["kind"].as_str(), q["title"].as_str()), (Some("confirm"), Some("继续？")));
        assert!(q.get("options").is_none());
        assert!(q.get("multiSelect").is_none(), "multiSelect 仅 choice 有效（confirm/input 多给即丢）");
        assert_eq!(q["allowFreeText"], true);
        // choice 的多选位照常保留
        let r = request_call(&st, json!({
            "summary":"s","kind":"choice","title":"选哪些？","multiSelect":true,
            "options":[{"id":"a","label":"x"},{"id":"b","label":"y"}],
        })).await;
        assert_eq!(r["yield"]["needsInput"]["question"]["multiSelect"], true);
    }

    /// 同步回流（§5.1 / §5.3 降级路径）：needs_input 不是失败（isError=false、summary
    /// 「待确认」）；正文前置显式标记 + 请求摘要 + 结构化问题块 + 下一步指引，尾注照带
    /// （task_resume 据此续作）；meta.subagent 仅 needs_input 多出 question 键
    #[test]
    fn sync_result_needs_input_carries_question_block() {
        let question = json!({
            "kind":"choice","title":"采用哪种迁移方案？","context":"两套方案都可行",
            "options":[{"id":"a","label":"渐进迁移","description":"分三期"},{"id":"b","label":"一次性切换"}],
            "recommendedOptionId":"a","allowFreeText":true,
        });
        let o = subagent::SubagentOutcome {
            output: "已定位 12 处调用点，迁移方案需确认".into(), stop_reason: "needs_input".into(),
            sub_session_id: Some("sub-6".into()), failed: false,
            context_mode: subagent::CONTEXT_ISOLATED.into(), agent: "general-purpose".into(),
            source_turn_id: None, question: Some(question.clone()),
        };
        let r = sync_result("general-purpose", &o);
        assert_eq!(r["isError"], false, "待确认不是失败");
        assert_eq!(r["summary"], "task general-purpose 待确认");
        let c = r["content"].as_str().unwrap();
        assert!(c.starts_with(
            "【待主代理确认｜子代理已暂停，等你回传决定】\n已定位 12 处调用点，迁移方案需确认\n\
             问题（单选）：采用哪种迁移方案？\n背景：两套方案都可行\n选项：\n\
             \x20 - a：渐进迁移（分三期）\n\x20 - b：一次性切换\n（子代理推荐：a）\n\
             （允许在选项之外自由补充文字）\n\n下一步：先把问题转达用户确认"
        ), "{c}");
        assert!(c.ends_with("\n\n---\n子会话：sub-6\n终止原因：needs_input\n上下文：isolated"),
            "尾注照带——task_resume 据此续作：{c}");
        assert_eq!(r["meta"]["subagent"]["question"], question);
        assert_eq!((r["meta"]["subagent"]["stopReason"].as_str(), r["meta"]["subagent"]["subSessionId"].as_str()),
            (Some("needs_input"), Some("sub-6")));
        // 续作回流同形（工具名 task_resume）
        assert_eq!(sync_result_resume(&o)["summary"], "task_resume general-purpose 待确认");
        // 多选 / 确认 / 自由输入的种类行
        let mut multi = question.clone();
        multi["multiSelect"] = json!(true);
        assert!(subagent::question_block(&multi).starts_with("问题（多选）："));
        assert!(subagent::question_block(&json!({"kind":"confirm","title":"继续？"})).starts_with("问题（确认）：继续？\n"));
        assert_eq!(subagent::question_block(&json!({"kind":"input","title":"路径？"})), "问题（自由输入）：路径？\n");
        // 防御：非待确认终态即使带 question 也不出键、正文无标记
        let mut plain = o.clone();
        plain.stop_reason = "end_turn".into();
        let plain = sync_result("general-purpose", &plain);
        assert!(plain["content"].as_str().unwrap().starts_with("已定位 12 处"));
        assert!(plain["meta"]["subagent"].get("question").is_none());
    }

    /// 后台收敛 × needs_input：表项 status=needs_input（非 failed）、result 带标记与问题块；
    /// taskDone op outcome=needs_input + question 入账（重启后账本分支仍能回传问题）；
    /// taskDone 事件带 question；task_output 回读文案与 meta 同步口径
    #[tokio::test]
    async fn finish_background_needs_input_status_and_question() {
        let (st, mut rx) = make_state_with_rx();
        let question = json!({"kind":"confirm","title":"是否删除旧接口？"});
        let s2 = st.clone();
        let h = tokio::spawn(async move {
            let outcome = subagent::SubagentOutcome {
                output: "旧接口已无内部调用，删除前请确认".into(), stop_reason: "needs_input".into(),
                sub_session_id: Some("sub-1".into()), failed: false,
                context_mode: subagent::CONTEXT_ISOLATED.into(), agent: "general-purpose".into(),
                source_turn_id: None, question: Some(question),
            };
            finish_background(&s2, "s1", "t1", "bg-1", "general-purpose", "任务", &outcome, 100).await;
        });
        let (m, p) = reply_session_rpc(&st, &mut rx, Ok(json!({"fromSeq": 1, "toSeq": 1}))).await;
        assert_eq!(m, "session/append");
        let op = &p["entries"][0]["event"];
        assert_eq!((op["op"].as_str(), op["outcome"].as_str(), op["stopReason"].as_str()),
            (Some("taskDone"), Some("needs_input"), Some("needs_input")));
        assert_eq!(op["question"], json!({"kind":"confirm","title":"是否删除旧接口？"}), "问题入账——重启后对账可回传");
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await.expect("等 taskDone 事件超时").expect("通道关闭");
        let melon_protocol::Message::Notification(n) = melon_protocol::Message::from_bytes(&frame.body).unwrap()
            else { panic!("应是 Notification") };
        let ev = &n.params["params"];
        assert_eq!((ev["kind"].as_str(), ev["outcome"].as_str(), ev["stopReason"].as_str()),
            (Some("taskDone"), Some("needs_input"), Some("needs_input")));
        assert_eq!(ev["question"]["title"], "是否删除旧接口？");
        h.await.unwrap();

        let e = st.background_tasks.get("bg-1").unwrap().value().clone();
        assert_eq!(e["status"], "needs_input", "终态但可续跑——不是 failed");
        assert!(e["result"].as_str().unwrap().starts_with("【待主代理确认｜子代理已暂停，等你回传决定】"));
        assert_eq!(e["meta"]["subagent"]["question"]["kind"], "confirm");
        let r = execute(&st, json!({"name":"task_output","args":{"taskId":"bg-1"},"sessionId":"s1"}), None).await;
        let content = r["content"].as_str().unwrap();
        assert!(content.starts_with("任务 'bg-1'（general-purpose）等待确认：请先向用户转述问题，决定后用 task_resume 续作。"));
        assert!(content.contains("问题（确认）：是否删除旧接口？"));
        assert_eq!(r["isError"], false);
        assert_eq!(r["meta"]["subagent"]["question"]["title"], "是否删除旧接口？");
    }

    /// 对账透传：agent/taskStatus 与 agents/status 对内存表 / 账本两个来源都回
    /// status=needs_input + question；agents/cancel 对待确认任务答 already_terminal
    #[tokio::test]
    async fn status_queries_pass_through_needs_input_and_question() {
        let (st, mut rx) = make_state_with_rx();
        let question = json!({"kind":"choice","title":"采用哪种迁移方案？","options":[
            {"id":"a","label":"渐进迁移"},{"id":"b","label":"一次性切换"}]});
        st.background_tasks.insert("bg-mem".into(), json!({
            "taskId": "bg-mem", "kind": "general-purpose", "task": "t", "status": "needs_input",
            "result": "待确认", "subSessionId": "sub-3", "stopReason": "needs_input",
            "parentSessionId": "s1", "plugin": "#water-agent", "startedAt": 1,
            "meta": {"subagent": {"subSessionId": "sub-3", "stopReason": "needs_input",
                                  "contextMode": "isolated", "sourceTurnId": null, "question": question}},
        }));
        // ① agent/taskStatus：内存表命中 + 账本 taskDone op（重启后）两来源
        let s2 = st.clone();
        let h = tokio::spawn(async move {
            task_status(&s2, &json!({"taskIds": ["bg-mem", "bg-old"], "sessionId": "s1"})).await
        });
        reply_session_rpc(&st, &mut rx, Ok(json!({"entries": [
            {"op":"taskDone","turnId":"t1","taskId":"bg-old","subSessionId":"sub-7","outcome":"needs_input",
             "stopReason":"needs_input","question":{"kind":"confirm","title":"继续？"},"ts":5},
        ]}))).await;
        let r = h.await.unwrap().unwrap();
        assert_eq!(r["tasks"][0], json!({
            "taskId": "bg-mem", "status": "needs_input", "result": "待确认",
            "subSessionId": "sub-3", "stopReason": "needs_input", "question": question,
        }));
        assert_eq!(r["tasks"][1], json!({
            "taskId": "bg-old", "status": "needs_input", "subSessionId": "sub-7",
            "stopReason": "needs_input", "question": {"kind":"confirm","title":"继续？"},
        }), "账本分支：outcome=needs_input 不再并入 failed，question 随行");
        // ② agents/status 同口径
        let s2 = st.clone();
        let h = tokio::spawn(async move {
            crate::handlers::handle_request(
                "agents/status", None,
                json!({"parentSessionId": "s1", "taskIds": ["bg-mem", "bg-old"]}),
                Some("#water-agent".to_string()), &s2,
            ).await
        });
        reply_session_rpc(&st, &mut rx, Ok(json!({"entries": [
            {"op":"taskDone","turnId":"t1","taskId":"bg-old","subSessionId":"sub-7","outcome":"needs_input",
             "stopReason":"needs_input","question":{"kind":"confirm","title":"继续？"},"ts":5},
        ]}))).await;
        let r = h.await.unwrap().unwrap();
        assert_eq!(r["tasks"][0]["status"], "needs_input");
        assert_eq!(r["tasks"][0]["question"], question);
        assert_eq!(r["tasks"][1]["status"], "needs_input", "账本条目 outcome=needs_input 透传");
        assert_eq!(r["tasks"][1]["question"]["title"], "继续？");
        // ③ agents/cancel：待确认是终态——已终态、无在途令牌
        let r = crate::handlers::handle_request(
            "agents/cancel", None,
            json!({"parentSessionId": "s1", "taskId": "bg-mem"}),
            Some("#water-agent".to_string()), &st).await.unwrap();
        assert_eq!(r["status"], "already_terminal");
    }

    /// 两跳回环 × needs_input：执行端契约响应（status=needs_input + question）经调度层重建
    /// SubagentOutcome——工具结果正文带标记与问题块、isError=false、summary「待确认」、
    /// meta.subagent 带子会话与 question（与进程内直调同一回流形态）
    #[tokio::test]
    async fn two_hop_sync_dispatch_needs_input_equivalence() {
        let (st, mut rx) = make_state_with_rx();
        let s2 = st.clone();
        let mut h = tokio::spawn(async move { execute(&s2, task_params(None), Some("#water-tools:wtool-q".into())).await });
        let mut events = Vec::new();
        let question = json!({
            "kind":"choice","title":"采用哪种迁移方案？",
            "options":[{"id":"a","label":"渐进迁移"},{"id":"b","label":"一次性切换"}],
        });
        let canned = json!({
            "agent": "general-purpose", "subSessionId": "sub-q", "subTurnId": null,
            "contextMode": "isolated", "sourceTurnId": null,
            "status": "needs_input", "stopReason": "needs_input",
            "output": "已定位全部调用点，迁移方案需要确认", "question": question,
        });
        let mut canned_reply = move |_target: &str, _method: &str, _p: &Value| -> Result<Value, String> {
            Ok(canned.clone())
        };
        let r = drive_two_hop(&st, &mut rx, &mut h, &mut events, &mut canned_reply, false).await;
        assert_eq!(r["isError"], false, "待确认不是失败");
        assert_eq!(r["summary"], "task general-purpose 待确认");
        let c = r["content"].as_str().unwrap();
        assert!(c.starts_with("【待主代理确认｜子代理已暂停，等你回传决定】\n已定位全部调用点，迁移方案需要确认\n问题（单选）：采用哪种迁移方案？\n"), "{c}");
        assert!(c.ends_with("子会话：sub-q\n终止原因：needs_input\n上下文：isolated"), "{c}");
        assert_eq!(r["meta"]["subagent"]["subSessionId"], "sub-q");
        assert_eq!(r["meta"]["subagent"]["question"], question);
    }

    /// E.7b agent/invoke 自路由：出站 method agents/execute（posture 显式 agent、
    /// parentTurnId "invoke"、无 sessionId 时 parentSessionId 为瞬态 invoke-*）；
    /// 本跳路由在途登记、终了移除；取消令牌与本调用竞争
    #[tokio::test]
    async fn agent_invoke_registers_route_and_self_routes() {
        let (st, mut rx) = make_state_with_rx();
        // invoke 前置解析定义（在册校验——执行端权威复核在 run_subagent）
        st.agents.insert("water-agent:diagnose".into(), crate::core::agent_registry::AgentDefinition {
            kind: "json".into(), visibility: "internal".into(), ..Default::default()
        });
        let canned = json!({
            "agent": "diagnose", "subSessionId": "sub-inv", "subTurnId": null,
            "contextMode": "isolated", "sourceTurnId": null,
            "status": "done", "stopReason": "end_turn", "output": "根因是 X", "question": null,
        });
        let s2 = st.clone();
        let route = "#fe:invoke-1".to_string();
        let route2 = route.clone();
        let h = tokio::spawn(async move {
            crate::handlers::handle_request(
                "agent/invoke",
                Some(route2),
                json!({"agentId": "diagnose", "task": "诊断", "rootPath": "D:/p"}),
                Some("#core-flow".to_string()),
                &s2,
            ).await
        });
        loop {
            if h.is_finished() {
                break;
            }
            match tokio::time::timeout(std::time::Duration::from_millis(20), rx.recv()).await {
                Err(_) => continue,
                Ok(None) => panic!("出站通道关闭"),
                Ok(Some(frame)) => {
                    let (target, method, params, raw) = split_request_of(&frame).expect("应只有自路由请求帧");
                    assert_eq!((target.as_str(), method.as_str()), ("#water-agent", "agents/execute"));
                    assert!(!raw.contains(':'));
                    assert_eq!(params["agent"], "diagnose");
                    assert_eq!(params["posture"], "agent", "显式 posture=agent（现状硬编码不回归）");
                    assert_eq!(params["parentTurnId"], "invoke");
                    assert!(
                        params["parentSessionId"].as_str().unwrap_or("").starts_with("invoke-"),
                        "无 sessionId → 瞬态 invoke-* 父会话：{}", params["parentSessionId"]
                    );
                    // 在途断言：本跳路由已登记（心跳共用 spawn_heartbeat，帧形由 r23 用例锚定）
                    assert!(st.task_routes.contains_key("#fe:invoke-1"), "agent/invoke 在途已登记路由");
                    assert!(st.rpc.reply_for_test(&raw, Ok(canned.clone())).await, "自路由调用应在途");
                }
            }
        }
        let r = h.await.unwrap().unwrap();
        // 响应形状与错误行为保持不变（output 不带尾注、结构化字段同组）；
        // Phase 2a 仅新增 question 键（非待确认终态恒 null）
        assert_eq!(r, json!({
            "output": "根因是 X", "subSessionId": "sub-inv",
            "stopReason": "end_turn", "contextMode": "isolated", "sourceTurnId": null,
            "question": null,
        }));
        assert!(st.task_routes.get("#fe:invoke-1").is_none(), "终了移除路由");
    }

    /// E.7c agent/invoke × needs_input（内部计划 §5.2 / Phase 2a）：执行端回
    /// status=needs_input + question → 程序化调用方拿到非失败响应，question 结构原样、
    /// stopReason=needs_input——由调用方决定是否续作（不是 Internal 错误）
    #[tokio::test]
    async fn agent_invoke_passes_through_needs_input_question() {
        let (st, mut rx) = make_state_with_rx();
        st.agents.insert("water-agent:diagnose".into(), crate::core::agent_registry::AgentDefinition {
            kind: "json".into(), visibility: "internal".into(), ..Default::default()
        });
        let question = json!({
            "kind": "choice", "title": "采用哪种迁移方案？",
            "options": [{"id": "a", "label": "渐进迁移"}, {"id": "b", "label": "一次性切换"}],
            "recommendedOptionId": "a",
        });
        let canned = json!({
            "agent": "general-purpose", "subSessionId": "sub-q", "subTurnId": null,
            "contextMode": "isolated", "sourceTurnId": null,
            "status": "needs_input", "stopReason": "needs_input",
            "output": "已定位全部调用点，迁移方案需要确认", "question": question,
        });
        let s2 = st.clone();
        let h = tokio::spawn(async move {
            crate::handlers::handle_request(
                "agent/invoke",
                Some("#fe:invoke-2".into()),
                json!({"agentId": "diagnose", "task": "诊断", "rootPath": "D:/p"}),
                Some("#core-flow".to_string()),
                &s2,
            ).await
        });
        loop {
            if h.is_finished() {
                break;
            }
            match tokio::time::timeout(std::time::Duration::from_millis(20), rx.recv()).await {
                Err(_) => continue,
                Ok(None) => panic!("出站通道关闭"),
                Ok(Some(frame)) => {
                    let (_target, _method, _p, raw) = split_request_of(&frame).expect("应只有自路由请求帧");
                    assert!(st.rpc.reply_for_test(&raw, Ok(canned.clone())).await, "自路由调用应在途");
                }
            }
        }
        let r = h.await.unwrap().unwrap();
        assert_eq!(r["stopReason"], "needs_input", "待确认不是失败：不升 Internal 错误");
        assert_eq!(r["subSessionId"], "sub-q");
        assert_eq!(r["output"], "已定位全部调用点，迁移方案需要确认");
        assert_eq!(r["question"], question, "question 结构原样透传");
    }

    /// ResumeReject → AgentError 映射（逐码）：工具路径与 RPC 路径共用的分类契约
    #[test]
    fn resume_reject_maps_to_agent_error_codes() {
        use super::*;
        let mk = |r: subagent::ResumeReject| {
            let e: crate::protocol::AgentError = r.into();
            e.code()
        };
        assert_eq!(mk(subagent::ResumeReject::MissingParam("m".into())), -32200);
        assert_eq!(mk(subagent::ResumeReject::NotFound("m".into())), -32200);
        assert_eq!(mk(subagent::ResumeReject::AccessDenied("m".into())), -32201);
        assert_eq!(mk(subagent::ResumeReject::Busy("m".into())), -32202);
        assert_eq!(mk(subagent::ResumeReject::NotResumable("m".into())), -32203);
        assert_eq!(mk(subagent::ResumeReject::Transient("m".into())), -32203);
        assert_eq!(mk(subagent::ResumeReject::Render("m".into())), -32098);
        // Display = 原文（调度层码前缀剥离还原的契约）
        let e: crate::protocol::AgentError =
            subagent::ResumeReject::Busy("子会话 sub-1 仍在执行".into()).into();
        assert_eq!(e.to_string(), "子会话 sub-1 仍在执行");
    }
}

// ════════ 长调用形态（架构 09）批次4：R23 响应侧心跳与任务路由表 ════════
#[cfg(test)]
mod longcall_tests {
    use super::*;
    use std::sync::Arc;

    fn make_tx_state() -> (Arc<crate::State>, tokio::sync::mpsc::Receiver<Frame>) {
        // 复用 main.rs 测试构造的最小形态（只需 tx/task_routes）
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let st = Arc::new(crate::State {
            agents: dashmap::DashMap::new(),
            rpc: crate::rpc::new_rpc(tx.clone()),
            tx,
            llm_streams: dashmap::DashMap::new(),
            tool_calls: dashmap::DashMap::new(),
            pending_writes: dashmap::DashMap::new(),
            builds: dashmap::DashMap::new(),
            sessions: dashmap::DashMap::new(),
            task_routes: dashmap::DashMap::new(),
            task_cancels: dashmap::DashMap::new(),
            session_dirs: dashmap::DashMap::new(),
            turns: dashmap::DashMap::new(),
            turns_by_call: dashmap::DashMap::new(),
            todos: dashmap::DashMap::new(),
            background_tasks: dashmap::DashMap::new(),
            data_dir: std::env::temp_dir(),
        });
        (st, rx)
    }

    /// 心跳定时器：周期发 Mode:heartbeat（组装 route_id）；drop 句柄即停（真 RAII，防任务与帧泄漏）
    #[tokio::test]
    async fn r23_heartbeat_emits_and_stops() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let guard = spawn_heartbeat_every(tx, "#water-tools:wtool-x".into(), std::time::Duration::from_millis(30));
        let f1 = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .expect("heartbeat frame");
        assert_eq!(f1.header.mode, Some(FrameMode::Heartbeat));
        assert_eq!(f1.header.route_id.as_deref(), Some("#water-tools:wtool-x"));
        // 生产路径只依赖 let _hb 离开作用域自动 drop，不再显式调 cancel
        drop(guard);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        // 排空 drop 前竞态已入队的至多一帧，此后不得再有新心跳帧
        while rx.try_recv().is_ok() {}
        match tokio::time::timeout(std::time::Duration::from_millis(90), rx.recv()).await {
            Err(_) | Ok(None) => {}
            Ok(Some(f)) => panic!("stray frame after drop: {:?}", f.header.mode),
        }
    }

    /// 任务路由表（§4 契约 4）：Route-Id → 本跳取消令牌的记账语义
    #[test]
    fn task_routes_accounting() {
        let (st, _rx) = make_tx_state();
        let token = tokio_util::sync::CancellationToken::new();
        st.task_routes.insert("#water-tools:wtool-a".into(), token.clone());
        assert!(
            st.task_routes.get("#water-tools:wtool-a").map(|v| v.is_cancelled()) == Some(false),
            "在途任务路由有项且未取消"
        );
        st.task_routes.remove("#water-tools:wtool-a");
        assert!(st.task_routes.get("#water-tools:wtool-a").is_none());
    }
}
