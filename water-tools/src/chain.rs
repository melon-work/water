// ── 执行链：guard 委托 + 写锁 + callId 异步驱动 ──
// 迁自 water-agent tools/mod.rs guard_gate + agent_loop.rs 执行包装链段（SP1 合并批次）。
//
// 链序（设计 §4）：schema 校验 → refine_risk → guard/evaluate（Prompt 挂起审批）
//   → Mutating：rootPath 写锁（跨会话跨调用方互斥）
//   → execute（桥 #core-*）→ onToolCompleted（先发结果后释放写锁）。
//
// 2026-11-05 checkpoint 重构（批1）：per-call 快照点出链——写前 blob/turn 末建点
// 由 #water-agent 引擎承担（onToolCompleted 不再带 checkpointId，agent 侧入轨附；
// wire 兼容=字段缺失，前端 v-if 消费）；写串行（写锁）语义不变。
//
// 2026-11-05 超时体系重构（批2 §3.1）：CallRecord 终态存 result 载荷——
// tools/call 幂等重放与 tools/callStatus 对已终态调用补投 result/durationMs
//（agent 侧通知丢失经对账自愈）；probeOnly 对账探测（无记录 → {"unknown":true}
// 不新建执行）；首次接受返回 maxDurationSecs（agent 侧对账首窗依据）。
//
// 不变量对应：1/2 委托安全类（guard 前置、fail-closed）；4/7/9 执行语义类
// （写串行、取消语义、callId 幂等）。

use std::sync::Arc;
use std::time::Duration;

use melon_protocol::{Frame, Message};
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use crate::protocol::{
    CustomExecution, Effect, ErrorClass, ImageRef, Posture, RetryMode, RetryPolicy, Risk,
    ToolDescriptor, ToolOutcome, ToolOutput, ToolsError,
};
use crate::registry::{args_summary, is_mutating, Tool, ToolContext};
use crate::rpc::{call_plugin_rpc, SELF_ID};
use crate::State;

/// callId 调用记录（对账 + 幂等重放判定）
pub struct CallRecord {
    pub tool: String,
    pub caller: String,
    /// 会话归属（有则完成回执走 notifySession 定向——工作会话模式的可达性）
    pub session_id: Option<String>,
    pub status: String, // queued|refining|awaitingApproval|running|completed|failed|cancelled|expired
    pub accepted_at: i64,
    pub cancel: CancellationToken,
    pub approval_id: Option<String>,
    pub duration_ms: Option<u64>,
    /// 终态结果载荷（批2 §3.1 重放补投）：complete() 存档，与 onToolCompleted
    /// payload 的 result 字段同构（{isOk,summary,content,truncated,(images),(errorClass),(meta)}）。
    /// 非终态恒 None。
    pub result: Option<Value>,
}

/// 终态判定（重放补投/对账探测共用口径）
pub fn is_terminal_status(status: &str) -> bool {
    matches!(status, "completed" | "failed" | "cancelled")
}

/// provider 回调路由的执行超时表（execute_chain 执行段同表镜像——ack 的
/// maxDurationSecs 据此回带；改一处须同步另一处）
fn route_timeout_secs(key: &str) -> u64 {
    match key {
        "memory" | "#water-memory" => 15,
        "skill" | "#water-skills" => 15,
        s if s.starts_with("mcp:") => 125,
        // task 子代理长跑（不变量：< route_ttl，见 execute_chain 内联路由处注释）
        // 长调用形态（未公开的设计文档 §4.1）：task 子代理不限总时长（0=无限）——
        // #381 的 1800s 硬限退役；空闲判死由 route_idle_ttl + heartbeat 负责
        "#water-agent" => 0,
        _ => 60, // 通用 provider 回调 + custom 透传
    }
}

/// 本次调用的最大可执行时长（秒）——ack.maxDurationSecs 的来源：
/// builtin bash = 声明 timeoutSecs（min 截断后）；其余 builtin = 120；
/// provider 回调按路由超时表。
fn max_duration_secs(
    tool: &Option<Arc<dyn crate::registry::Tool>>,
    injected: &Option<(String, crate::protocol::ToolDescriptor)>,
    static_provider: &Option<(String, crate::protocol::ToolDescriptor)>,
    args: &Value,
) -> u64 {
    match (tool, injected, static_provider) {
        (Some(t), _, _) if t.name() == "bash" => {
            args["timeoutSecs"].as_u64().unwrap_or(120).min(86400)
        }
        (Some(_), _, _) => 120,
        (None, Some((key, _)), _) | (None, _, Some((key, _))) => route_timeout_secs(key),
        // handle_call 前置校验保证三选一存在（UnknownTool 早退）
        (None, None, None) => 60,
    }
}

/// 调用方定向通知（onToolDelta/onToolCompleted 回投）：
/// 插件调用方（#前缀）直发帧；客户端等非插件调用方优先按会话定向
/// （notifySession：会话订阅者 ∪ 会话工作区客户端——工作会话模式的可达性），
/// 无会话 id 时经 notifyProject 按 rootPath 定向（router target_map 只登记
/// 插件端点+route_id 回程，客户端 routing id 不可直发）。
pub async fn emit_to_caller(state: &Arc<State>, caller: &str, method: &str, params: Value) {
    if caller.starts_with('#') {
        let msg = Message::notification(method, params);
        let frame = Frame::with_source_and_target(SELF_ID, caller, msg.to_bytes()).with_mode(melon_protocol::FrameMode::Notify);
        if let Err(e) = state.tx.send(frame).await {
            tracing::warn!("emit_to_caller({}) failed: {}", method, e);
        }
    } else {
        // 先取键值再 move params（借用与传参解耦）
        let sid = params
            .get("sessionId")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let root = params
            .get("rootPath")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        match (sid, root) {
            (Some(sid), root) => {
                let root = root.as_deref().unwrap_or("");
                emit_session(state, root, &sid, method, params).await;
            }
            (None, Some(root)) => emit_project(state, &root, method, params).await,
            (None, None) => tracing::warn!(
                "emit_to_caller({}): 非插件调用方且无 sessionId/rootPath，丢弃",
                method
            ),
        }
    }
}

/// 客户端定向通知（审批卡）
pub async fn emit_project(state: &Arc<State>, root_path: &str, method: &str, params: Value) {
    let msg = Message::notification(
        "workspace/notifyProject",
        json!({ "rootPath": root_path, "method": method, "params": params }),
    );
    let frame = Frame::with_source_and_target(SELF_ID, "#core-workspace", msg.to_bytes()).with_mode(melon_protocol::FrameMode::Notify);
    if let Err(e) = state.tx.send(frame).await {
        tracing::warn!("emit_project({}) failed: {}", method, e);
    }
}

/// 会话定向通知（工作会话模式）：workspace/notifySession——目标 = 会话订阅者
/// （watchSession 登记，跨项目查看/无目录会话）∪ 打开会话 rootPath 工作区的客户端
pub async fn emit_session(
    state: &Arc<State>,
    root_path: &str,
    session_id: &str,
    method: &str,
    params: Value,
) {
    let msg = Message::notification(
        "workspace/notifySession",
        json!({ "sessionId": session_id, "rootPath": root_path, "method": method, "params": params }),
    );
    let frame = Frame::with_source_and_target(SELF_ID, "#core-workspace", msg.to_bytes()).with_mode(melon_protocol::FrameMode::Notify);
    if let Err(e) = state.tx.send(frame).await {
        tracing::warn!("emit_session({}) failed: {}", method, e);
    }
}

/// tools/call 入口：校验 + 登记 callId + spawn 执行链（立即返回——长时协议不挂长 request）
/// 2026-11-02 可用性第一定调（用户拍板）：**删除 ROOT_REQUIRED_TOOLS 入口拒清单**——
/// "任何时候都不应该让本可以使用的工具不可用"。无目录会话不再一刀切拒绝文件/
/// shell/git/搜索工具：绝对路径照常（guard 对根外写升 C 审批提示而非硬拒），
/// 相对路径由各工具自引导（改绝对路径或先设置会话目录）；glob/grep/git 支持
/// 显式 path/repo 参数指定作用域。守卫语义不变：无 root=空项目规则+写一律升 C。
pub async fn handle_call(
    state: &Arc<State>,
    params: Value,
    source: Option<String>,
) -> Result<Value, ToolsError> {
    let tool_name = params["tool"].as_str().unwrap_or("").to_string();
    if tool_name.is_empty() {
        return Err(ToolsError::SchemaInvalid("缺少 tool 参数".into()));
    }
    // callId 提前解析（幂等重放/对账探测共用）
    let call_id = params["callId"]
        .as_str()
        .filter(|c| !c.is_empty())
        .map(String::from)
        .unwrap_or_else(|| format!("wt-{}", uuid::Uuid::new_v4()));
    // 对账探测（批2 §3.2）：probeOnly 只读——在一切副作用（registry 查询/登记/
    // 执行）之前判定。有记录返回现状态（终态附 result 补投）；无记录返回
    // {"unknown":true} 且**不登记不执行**（防呆：tools 重启后对账重放不得新建
    // 重复执行——agent 侧据此判「调用已丢失」快速失败）。
    if params["probeOnly"].as_bool().unwrap_or(false) {
        return Ok(match state.calls.get(&call_id) {
            Some(rec) => {
                let mut resp = json!({
                    "callId": call_id,
                    "acceptedAt": rec.accepted_at,
                    "status": rec.status,
                    "replayed": true,
                });
                if is_terminal_status(&rec.status) {
                    if let Some(r) = &rec.result {
                        resp["result"] = r.clone();
                    }
                    if let Some(d) = rec.duration_ms {
                        resp["durationMs"] = json!(d);
                    }
                }
                resp
            }
            None => json!({ "unknown": true }),
        });
    }
    let root_path = params["rootPath"].as_str().unwrap_or("").to_string();
    let injected = state.registry.injected(&tool_name);
    let static_provider = state.registry.static_provider(&tool_name); // 批2：第三方静态条目
    let tool = match state.registry.get(&tool_name) {
        Some(t) => Some(t),
        // 注入/第三方静态：经 provider executeTool 回调执行
        None if injected.is_some() || static_provider.is_some() => None,
        None => return Err(ToolsError::UnknownTool(tool_name)),
    };
    let args = params.get("args").cloned().unwrap_or(Value::Null);
    // 轻校验：args 须为对象（schema 逐字段校验由工具自身 execute 承担）
    if !args.is_object() {
        return Err(ToolsError::SchemaInvalid("args 须为对象".into()));
    }
    // posture 服务端查档（M4 复评 #17/拍板 #5，2026-10-16）：档位值不再采信调用方
    // 自报——会话内 = #water-session meta 权威值（session/configure 即时生效的同一
    // 数据源）；无会话/查档失败 fail-closed 固定 Ask（最严）。第三方自报 FullAccess
    // 绕过审批矩阵的路自此关闭（params["posture"] 仅兼容接收，不参与决策）。
    let sid = params["sessionId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(String::from);
    let posture = resolve_posture(state, sid.as_deref()).await;
    // 调用方路由 id 原样保留（插件 #前缀 直发帧；客户端 id 经 notifyProject 定向——
    // emit_to_caller 分流。不可改写为 #water-agent：客户端直调的完成回执会发错目标）
    let caller = source
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "#water-agent".into());

    // callId 幂等：调用方生成则重放返回现状态，不重复执行（不变量 9）。
    // 终态时补投 result/durationMs（批2 §3.1 重放补投——调用方通知丢失时
    // 以同 callId 重发 tools/call 即可拿到完整终态载荷，自愈不算失败）
    if let Some(rec) = state.calls.get(&call_id) {
        let mut resp = json!({
            "callId": call_id,
            "acceptedAt": rec.accepted_at,
            "status": rec.status,
            "replayed": true,
        });
        if is_terminal_status(&rec.status) {
            if let Some(r) = &rec.result {
                resp["result"] = r.clone();
            }
            if let Some(d) = rec.duration_ms {
                resp["durationMs"] = json!(d);
            }
        }
        return Ok(resp);
    }

    let accepted_at = chrono::Utc::now().timestamp_millis();
    let cancel = CancellationToken::new();
    state.calls.insert(
        call_id.clone(),
        CallRecord {
            tool: tool_name.clone(),
            caller: caller.clone(),
            session_id: sid.clone(),
            status: "queued".into(),
            accepted_at,
            cancel: cancel.clone(),
            approval_id: None,
            duration_ms: None,
            result: None,
        },
    );

    let st = state.clone();
    let tid = params["turnId"].as_str().map(String::from);
    // 子代理等无审批 UI 上下文的调用方：guard 非 allow 直接 is_error 回喂，不挂起
    let allow_approval = params["allowApproval"].as_bool().unwrap_or(true);
    // 批2：透传 provider 回调所需的调用方上下文（task 子代理需 model/subagent；
    // memory/skill/mcp handler 忽略额外字段）
    let model = params["model"].as_str().map(String::from);
    let subagent = params["subagent"].as_bool().unwrap_or(false);
    // 首次接受回带 maxDurationSecs（批2 §3.2）：本调用链路已知执行上限——
    // agent 侧据此定对账首窗（max(maxDurationSecs,60)+60s），废除固定 660s 硬超时。
    // spawn 前计算（spawn 会 move 执行三元组）
    let mds = max_duration_secs(&tool, &injected, &static_provider, &args);
    let cid = call_id.clone();
    tokio::spawn(async move {
        execute_chain(
            st,
            cid,
            tool,
            injected,
            static_provider,
            args,
            root_path,
            sid,
            tid,
            posture,
            model,
            subagent,
            caller,
            cancel,
            allow_approval,
        )
        .await;
    });

    Ok(json!({
        "callId": call_id,
        "acceptedAt": accepted_at,
        "maxDurationSecs": mds,
    }))
}

fn set_status(state: &Arc<State>, call_id: &str, status: &str) {
    if let Some(mut rec) = state.calls.get_mut(call_id) {
        rec.status = status.to_string();
    }
}

/// 终态结果唯一归一化点：实时通知、幂等重放和 probeOnly 都消费这里存入的
/// result。outcome 是权威状态，isError/isOk 仅为兼容投影；unknown 无论读写均必须
/// reconcileRequired，provider 不得自行声明 allow。
fn normalize_output(output: &ToolOutput, _effect: Effect, provider: bool) -> ToolOutput {
    let mut out = output.clone();
    out.is_error = out.outcome != ToolOutcome::Success;
    match out.outcome {
        ToolOutcome::Success => out.error_class = None,
        ToolOutcome::Failure if out.error_class.is_none() => {
            out.error_class = Some(ErrorClass::Task);
        }
        ToolOutcome::OutcomeUnknown if out.error_class.is_none() => {
            out.error_class = Some(ErrorClass::Unavailable);
        }
        _ => {}
    }
    if provider && out.retry_policy.mode == RetryMode::Allow {
        out.retry_policy.mode = RetryMode::AllowAfterFix;
    }
    if out.outcome == ToolOutcome::OutcomeUnknown {
        out.retry_policy.mode = RetryMode::ReconcileRequired;
    }
    if out.retry_policy.reason.trim().is_empty() {
        out.retry_policy.reason = match out.outcome {
            ToolOutcome::Success => "success",
            ToolOutcome::Failure => "toolFailure",
            ToolOutcome::OutcomeUnknown => "outcomeUnknown",
        }
        .into();
    }
    out
}

/// 终态：更新记录 + 回投调用方（先发结果后释放写锁——permit 在函数返回时 drop）。
/// checkpointId 不再随载荷下发（2026-11-05 checkpoint 重构：agent 侧建点后入轨附；
/// wire 兼容=字段缺失，前端 v-if 消费）
#[allow(clippy::too_many_arguments)]
async fn complete(
    state: &Arc<State>,
    call_id: &str,
    status: &str,
    output: &ToolOutput,
    approval: Option<Value>,
    started_ms: i64,
    root_path: &str,
    effect: Effect,
    provider: bool,
) {
    let duration_ms = (chrono::Utc::now().timestamp_millis() - started_ms).max(0) as u64;
    let (caller, tool, session_id) = match state.calls.get(call_id) {
        Some(rec) => (rec.caller.clone(), rec.tool.clone(), rec.session_id.clone()),
        None => return,
    };
    let output = normalize_output(output, effect, provider);
    let status = if status == "cancelled" {
        "cancelled"
    } else if output.outcome == ToolOutcome::Success {
        "completed"
    } else {
        "failed"
    };
    let result = json!({
        "isOk": output.outcome == ToolOutcome::Success,
        "summary": output.summary,
        "content": output.content,
        "truncated": output.truncated,
        "outcome": output.outcome,
        "retryPolicy": output.retry_policy,
    });
    // 会话归属透传（emit_to_caller 客户端分支据此走 notifySession 定向）
    let mut payload = json!({
        "callId": call_id,
        "tool": tool,
        "rootPath": root_path,
        "status": status,
        "result": result,
        "durationMs": duration_ms,
    });
    if let Some(sid) = &session_id {
        payload["sessionId"] = json!(sid);
    }
    // 图片引用透传（设计 §2.5 输出侧——H2 终审勘正）：此处逐字段手工构造，
    // 漏加则图片在本插件出口被静默丢弃。空时省略不出字段（serde default 对称）。
    if !output.images.is_empty() {
        payload["result"]["images"] =
            serde_json::to_value(&output.images).unwrap_or_else(|_| json!([]));
    }
    // 错误三层分类透传（water-agent 据此触发 diagnose 诊断子代理/降级处理协议）
    if let Some(class) = output.error_class {
        payload["result"]["errorClass"] = json!(class.as_str());
    }
    // 结构化元数据透传（展示通道）：provider 回调响应里的 meta 对象原样进 result.meta
    //（模型语料只有 content；前端持久展示——子会话入口/终止原因/上下文模式——取它）。
    // 终态存档取 payload["result"]，幂等重放同带
    if let Some(meta) = &output.meta {
        payload["result"]["meta"] = meta.clone();
    }
    // 让渡信号透传（内部计划 §5.2）：result.yield.needsInput——调用方 loop
    //（water-agent dispatch_tool）据此在本结果入轨后停止后续 sampling，以
    // stopReason=needs_input 结束 turn。无让渡不出字段（旧消费方零感知）
    if let Some(y) = &output.yld {
        payload["result"]["yield"] = y.clone();
    }
    if let Some(a) = approval {
        payload["approval"] = a;
    }
    // 终态存档（批2 §3.1 重放补投）：result 载荷与 onToolCompleted 的 result
    // 字段同构，幂等重放/对账探测对终态调用回带
    if let Some(mut rec) = state.calls.get_mut(call_id) {
        rec.status = status.to_string();
        rec.duration_ms = Some(duration_ms);
        rec.result = Some(payload["result"].clone());
    }
    emit_to_caller(state, &caller, "tools/onToolCompleted", payload).await;
}

/// posture 权威查档（M4 复评 #17）：#water-session meta-only 轻量面；
/// 无会话或查档/解析失败 fail-closed=Ask（机制失败只抬门槛）
async fn resolve_posture(state: &Arc<State>, session_id: Option<&str>) -> Posture {
    let Some(sid) = session_id else {
        return Posture::Ask;
    };
    match call_plugin_rpc(
        state,
        "#water-session",
        "session/getPosture",
        json!({ "sessionId": sid }),
        5,
    )
    .await
    {
        Ok(v) => v["posture"]
            .as_str()
            .and_then(|s| serde_json::from_value(json!(s)).ok())
            .unwrap_or(Posture::Ask),
        Err(e) => {
            tracing::warn!("#water-tools: posture 查档失败（fail-closed Ask）: {e}");
            Posture::Ask
        }
    }
}

/// guard 审批挂起：Prompt → onApprovalRequested → select! 等决议
/// （cancel / 300s fail-closed Deny 兜底——guard 侧 expiry 同款双保险）
async fn guard_gate(
    state: &Arc<State>,
    caller_ctx: &GateCtx,
    tool: &str,
    args: &Value,
    risk: Risk,
    cancel: &CancellationToken,
) -> Result<Option<Value>, ToolOutput> {
    let eval = call_plugin_rpc(
        state,
        "#water-guard",
        "guard/evaluate",
        json!({
            "tool": tool, "args": args, "risk": risk, "posture": caller_ctx.posture,
            "rootPath": caller_ctx.root_path,
            "sessionId": caller_ctx.session_id, "toolCallId": caller_ctx.call_id,
        }),
        10,
    )
    .await;

    let eval = match eval {
        Ok(v) => v,
        Err(e) => {
            // fail-closed：guard 不可达视同 Deny（含 A 级只读，不变量 2）
            return Err(ToolOutput::err_unavailable(format!(
                "权限服务暂不可用（guard_unavailable: {e}）。请稍后重试；若持续出现，检查 #water-guard 插件状态。")));
        }
    };

    match eval["decision"].as_str().unwrap_or("deny") {
        "allow" => Ok(None),
        "deny" => {
            let reason = eval["reason"].as_str().unwrap_or("规则拒绝");
            Err(ToolOutput::err_permission(format!(
                "操作被权限规则拒绝: {reason}。请换用更安全的替代方案（缩小范围/只读操作），或向用户说明后请求显式授权。")))
        }
        "prompt" => {
            let approval_id = eval["approvalId"].as_str().unwrap_or("").to_string();
            wait_approval_decision(state, caller_ctx, tool, args, risk, &approval_id, cancel).await
        }
        other => Err(ToolOutput::err_protocol(format!(
            "权限决策异常（{other}），操作未执行。"
        ))),
    }
}

/// 审批挂起等待（guard_gate prompt 分支）：
/// 注册 oneshot 通道 → 发布审批卡 → 快速决议补查（§7.1）→ select! 等决议
/// （cancel / 300s fail-closed / 决议）
async fn wait_approval_decision(
    state: &Arc<State>,
    caller_ctx: &GateCtx,
    tool: &str,
    args: &Value,
    risk: Risk,
    approval_id: &str,
    cancel: &CancellationToken,
) -> Result<Option<Value>, ToolOutput> {
    let approval_id = approval_id.to_string();
    // 先注册等待通道再发通知——审批端（脚本/自动化）机器速度决议时，
    // onApprovalResolved 可能先于注册到达而被丢弃（300s 假超时）
    let (tx, rx) = tokio::sync::oneshot::channel();
    state.approvals.insert(approval_id.clone(), tx);
    if let Some(mut rec) = state.calls.get_mut(&caller_ctx.call_id) {
        rec.status = "awaitingApproval".into();
        rec.approval_id = Some(approval_id.clone());
    }
    // 审批卡发布（未公开的设计文档 §7 第2条生产者收口）：有会话归属 → 向 #water-session 发
    // session/publish **Notification**（QoS-0，无响应面）分发
    // water/onApprovalRequested——waiter 就绪后才发布（只有 tools 知道执行链
    // 已挂起且可接收决议，agent 不再承担审批发布），接收者由 session 订阅表
    // 决定；无 sessionId 的项目级审批保留 notifyProject 回落（§7 第5条，
    // 不硬塞进会话订阅）
    match &caller_ctx.session_id {
        Some(sid) => {
            let msg = Message::notification(
                "session/publish",
                json!({
                    "routeSessionId": sid,
                    "method": "water/onApprovalRequested",
                    // 现载荷原样（原始 args 随载荷——P2 live view：审批卡按
                    // computer_* 的 x/y/display 映射缩略图坐标）
                    "params": {
                        "sessionId": sid,
                        "approvalId": approval_id,
                        "tool": tool,
                        "argsSummary": args_summary(args),
                        "args": args,
                        "risk": risk,
                    },
                }),
            );
            let frame = Frame::with_source_and_target(SELF_ID, "#water-session", msg.to_bytes()).with_mode(melon_protocol::FrameMode::Notify);
            if let Err(e) = state.tx.send(frame).await {
                tracing::warn!("session/publish(onApprovalRequested) failed: {e}");
            }
        }
        None => {
            emit_project(
                state,
                &caller_ctx.root_path,
                "water/onApprovalRequested",
                json!({
                    "approvalId": approval_id,
                    "tool": tool,
                    "argsSummary": args_summary(args),
                    "args": args,
                    "risk": risk,
                }),
            )
            .await
        }
    }
    // 快速决议补查（未公开的设计文档 §7.1）：注册先于查询——"pending 已公开、决议先于注册
    // 到达"的假等待窗口由此关闭。found:true 立即按真实决议唤醒执行链，不再
    // 等 300s 兜底；found:false 维持等待（注册先于查询，窗口已闭合）；查询
    // 失败（guard 暂不可达）同样维持等待不误伤——waiter 已注册，后续
    // guard/onApprovalResolved 控制面回执照常唤醒。
    let fast = match call_plugin_rpc(
        state,
        "#water-guard",
        "guard/getResolution",
        json!({ "approvalId": approval_id }),
        5,
    )
    .await
    {
        Ok(v) if v["found"].as_bool() == Some(true) => {
            // 竞争仲裁：移除 waiter 成功才消费补查结果——查询期间若 live 回执
            // 已消费 waiter，则移除失败，回落 select! 取其缓冲载荷（同源同值，
            // 不双消费）
            state.approvals.remove(&approval_id).map(|_| {
                json!({
                    "approvalId": approval_id,
                    "decision": v["decision"],
                    "by": v["by"],
                    "reason": v["reason"],
                })
            })
        }
        _ => None,
    };
    // 挂起等决议（guard 侧 300s 超时 fail-closed Deny 兜底；此处同额双保险）
    let resolved = match fast {
        Some(payload) => Ok(payload),
        None => tokio::select! {
            _ = cancel.cancelled() => {
                state.approvals.remove(&approval_id);
                return Err(ToolOutput::err_cancelled("操作已被用户取消。"));
            }
            _ = tokio::time::sleep(Duration::from_secs(300)) => {
                state.approvals.remove(&approval_id);
                return Err(ToolOutput::err_timeout("审批超时（300s），操作未执行（fail-closed）。"));
            }
            r = rx => r.map_err(|_| ToolOutput::err("审批通道异常关闭，操作未执行。请重试。")),
        },
    };
    apply_resolution(&approval_id, resolved?)
}

/// 决议消费映射（未公开的设计文档 §7.1：guard/onApprovalResolved 控制面回执与
/// guard/getResolution 补查共用同一映射）：allow 族放行（approval 凭据回执），
/// 其余（deny/cancelled/缺省）一律 fail-closed 拒绝回喂
fn apply_resolution(approval_id: &str, payload: Value) -> Result<Option<Value>, ToolOutput> {
    let decision = payload["decision"].as_str().unwrap_or("deny");
    if matches!(decision, "allow" | "allowForSession" | "always") {
        Ok(Some(
            json!({ "approvalId": approval_id, "decision": decision }),
        ))
    } else {
        Err(ToolOutput::err(format!(
            "用户拒绝了本次操作（{decision}）。请尊重该决定，转向用户认可的方向；不要换壳重试同一操作。")))
    }
}

struct GateCtx {
    root_path: String,
    session_id: Option<String>,
    call_id: String,
    posture: Posture,
}

/// 子代理直通评估（审计不变量"凡执行必留痕"：仍经 guard/evaluate 但不挂起审批）；
/// fail-closed：guard 不可达视同 deny
async fn direct_evaluate(
    state: &Arc<State>,
    gate: &GateCtx,
    tool: &str,
    args: &Value,
    risk: Risk,
) -> bool {
    match call_plugin_rpc(
        state,
        "#water-guard",
        "guard/evaluate",
        json!({
            "tool": tool, "args": args, "risk": risk, "posture": gate.posture,
            "rootPath": gate.root_path,
            "sessionId": gate.session_id, "toolCallId": gate.call_id,
        }),
        10,
    )
    .await
    {
        Ok(v) => v["decision"].as_str() == Some("allow"),
        Err(_) => false,
    }
}

/// 完整执行链（spawn 内运行；结果只经 onToolCompleted 回投）
#[allow(clippy::too_many_arguments)]
async fn execute_chain(
    state: Arc<State>,
    call_id: String,
    tool: Option<Arc<dyn Tool>>, // builtin；provider 条目为 None
    injected: Option<(String, ToolDescriptor)>, // 动态注入 (source, descriptor)
    static_provider: Option<(String, ToolDescriptor)>, // 批2 静态贡献 (origin, descriptor)
    args: Value,
    root_path: String,
    session_id: Option<String>,
    turn_id: Option<String>,
    posture: Posture,
    model: Option<String>, // 批2：task 子代理模型（调用方透传）
    subagent: bool,        // 批2：深度=1 双保险信号
    caller: String,
    cancel: CancellationToken,
    allow_approval: bool,
) {
    let started_ms = chrono::Utc::now().timestamp_millis();
    set_status(&state, &call_id, "refining");

    let tool_name = match (&tool, &injected, &static_provider) {
        (Some(t), _, _) => t.name().to_string(),
        (_, Some((_, d)), _) => d.name.clone(),
        // 批2：静态第三方条目与注入同构——描述符来自贡献目录声明
        (_, _, Some((_, d))) => d.name.clone(),
        _ => call_id.clone(),
    };
    let risk = match (&tool, &injected, &static_provider) {
        (Some(t), _, _) => t.refine_risk(&args),
        (_, Some((_, d)), _) => d.risk.level, // 注入无 refine，用注册声明值（不变量 3）
        (_, _, Some((_, d))) => d.risk.level, // 静态同构（不变量 3）
        _ => Risk::B,
    };
    let (effect, provider_output) = match (&tool, &injected, &static_provider) {
        (Some(t), _, _) => (t.spec().effect, false),
        (_, Some((_, d)), _) | (_, _, Some((_, d))) => (d.effect, true),
        _ => (Effect::Mutating, true),
    };

    let gate = GateCtx {
        root_path: root_path.clone(),
        session_id: session_id.clone(),
        call_id: call_id.clone(),
        posture,
    };

    // guard 委托（C 级永不自动 Act——guard evaluate 前置，无 fast-path，不变量 1）
    // allowApproval=false（子代理）：guard 非 allow 直接 is_error 回喂，不挂起等审批
    let approval = if allow_approval {
        match guard_gate(&state, &gate, &tool_name, &args, risk, &cancel).await {
            Ok(a) => a,
            Err(output) => {
                let status = if cancel.is_cancelled() {
                    "cancelled"
                } else {
                    "failed"
                };
                complete(
                    &state,
                    &call_id,
                    status,
                    &output,
                    None,
                    started_ms,
                    &root_path,
                    effect,
                    provider_output,
                )
                .await;
                return;
            }
        }
    } else {
        match direct_evaluate(&state, &gate, &tool_name, &args, risk).await {
            true => None,
            false => {
                let output = ToolOutput::err(format!(
                    "子代理只读任务被权限规则拦截（工具 {}），未执行。请由主代理直接执行或调整规则。", tool_name));
                complete(
                    &state,
                    &call_id,
                    "failed",
                    &output,
                    None,
                    started_ms,
                    &root_path,
                    effect,
                    provider_output,
                )
                .await;
                return;
            }
        }
    };

    // Mutating：写+bash 按 rootPath 串行（服务级写锁，对任何调用方有效——不变量 4）。
    // 无目录会话写锁 key="" 照常串行（防御性保留原条件语义）。
    // 2026-11-05 checkpoint 重构（批1）：per-call 快照建点出链（写前 blob/turn 末
    // 建点由 #water-agent 引擎承担），此处仅保留写锁段——写串行语义不变。
    let _permit = if is_mutating(&tool_name) && !root_path.is_empty() {
        // acquire_owned：permit 自持 Arc，不借用局部 lock（作用域外仍持有）
        let lock = state.write_lock(&root_path);
        match tokio::time::timeout(Duration::from_secs(600), lock.acquire_owned()).await {
            Ok(Ok(p)) => Some(p),
            _ => {
                let output = ToolOutput::err(format!(
                    "写锁获取超时（600s）：工作区 '{root_path}' 存在长时间写操作。请稍后重试。"
                ));
                complete(
                    &state,
                    &call_id,
                    "failed",
                    &output,
                    approval,
                    started_ms,
                    &root_path,
                    effect,
                    provider_output,
                )
                .await;
                return;
            }
        }
    } else {
        None
    };

    set_status(&state, &call_id, "running");
    // 自定义工具通道（2026-10-13，rpc 透传绑定）：descriptor.execution 存在
    //（source=custom 注册）→ 不走 provider 回调表，以本插件身份平铺透传 RPC——
    // 工具 args 即 RPC params（零映射）。guard 审批/写锁链序在前已走完
    //（C 级声明=最严档，各姿势都 Prompt 审批）；超时 60s；取消联动照 provider 路径（select! cancel）
    if let Some(exec) = injected.as_ref().and_then(|(_, d)| d.execution.clone()) {
        let CustomExecution { target, method } = exec;
        let r = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err("cancelled".to_string()),
            r = call_plugin_rpc(&state, &target, &method, args.clone(), 60) => r,
        };
        let output = match r {
            // 成功：result 的 JSON 序列化为 content（compact）——与 provider 路径
            //{content,isError,summary} 同构，但透传目标无约定形状，整体序列化回喂。
            // CustomExecution 通道显式不支持 images（设计 §2.5 实现期取"声明"分支）：
            // 整个 result JSON 拍扁进 content 字符串——透传目标即便返回 images 数组
            // 也会在拍扁中丢弃（不做形状对齐）。产图工具应走 provider 回调通道
            //（tools/executeTool 约定形状，经 parse_provider_output 校验装载）。
            Ok(v) => ToolOutput {
                content: serde_json::to_string(&v).unwrap_or_else(|_| v.to_string()),
                is_error: false,
                summary: "ok".into(),
                truncated: false,
                error_class: None,
                outcome: ToolOutcome::Success,
                retry_policy: RetryPolicy::allow_after_fix("success"),
                images: Vec::new(),
                meta: None,
                yld: None,
            },
            Err(e) if e == "cancelled" => ToolOutput::err_cancelled("操作已被用户取消。"),
            Err(e) => {
                // -32003（PermissionDenied）：target/method 不在 manifest requires
                // 覆盖内的典型表现——路由权限检查先行拒绝
                let hint = if e.contains("-32003") {
                    "（target/method 不在 water-tools requires 覆盖内，请检查 execution 绑定与 CUSTOM_ALLOWED_TARGETS/manifest 是否同步）"
                } else {
                    ""
                };
                rpc_execution_output("自定义工具", &format!("{target}/{method}"), &e, hint)
            }
        };
        let status = if cancel.is_cancelled() {
            "cancelled"
        } else if output.is_error {
            "failed"
        } else {
            "completed"
        };
        complete(
            &state,
            &call_id,
            status,
            &output,
            approval,
            started_ms,
            &root_path,
            effect,
            provider_output,
        )
        .await;
        return;
    }
    // provider 执行（动态注入 key=source ∥ 批2 静态贡献 key=贡献者实体 origin）：
    // guard/写锁语义同链适用——路由表两键空间并列
    let route_key = injected
        .as_ref()
        .map(|(s, _)| s.clone())
        .or_else(|| static_provider.as_ref().map(|(o, _)| o.clone()));
    if let Some(key) = route_key {
        let (target, method, timeout_secs) = match key.as_str() {
            // 动态注入（tools/register）
            "memory" => ("#water-memory", "memory/executeTool", 15),
            "skill" => ("#water-skills", "skills/executeTool", 15),
            // MCP 第三方工具：子进程调用可长（内部 120s 上限），回调超时同额
            s if s.starts_with("mcp:") => ("#water-mcp", "mcp/executeTool", 125),
            // 静态贡献（未公开的设计文档 §4.2/§6）：第一方按贡献者实体专用路由。
            // task 子代理：长调用形态，0=不限总时长（未公开的设计文档 §4.1；#381 退役）。
            // 2026-11-16 事故的「同步等待上限 < route_ttl」不变量已随长调用形态
            // （heartbeat 续期 + 空闲 TTL）失效——回程路由由响应方心跳维持，
            // 不再需要调用侧硬限保护。原 600s/1800s 两代硬限均废止
            "#water-memory" => ("#water-memory", "memory/executeTool", 15),
            "#water-skills" => ("#water-skills", "skills/executeTool", 15),
            "#water-agent" => ("#water-agent", "task/executeTool", 0),
            // 通用 provider 回调（贡献化第二批：装载面全收）：任意其他贡献者实体
            // → 回调其 tools/executeTool 约定方法（贡献者自行实现；执行前提 =
            // 静态条目已过装载校验，非第一方 risk 已钳 C——guard 闸全姿势审批）。
            // 实体路由权限豁免（water-tools 调任意 origin）挂 M4 复评
            other => (other, "tools/executeTool", 60),
        };
        let server_id = key.strip_prefix("mcp:").unwrap_or("").to_string();
        let mut exec_params = json!({
            "name": tool_name, "args": args, "rootPath": root_path,
            "sessionId": session_id, "turnId": turn_id,
            // 批2：调用方上下文透传（task 子代理需要；其余 provider 忽略额外字段）
            "posture": serde_json::to_value(posture).unwrap_or(serde_json::json!("ask")),
            "subagent": subagent,
            "allowApproval": allow_approval,
            "callId": call_id,
        });
        if let Some(m) = &model {
            exec_params["model"] = json!(m);
        }
        if !server_id.is_empty() {
            exec_params["serverId"] = json!(server_id);
        }
        // 取消联动（批2：长跑 provider 如 task——tools/cancel 即时收敛；
        // 竞争失败的 RPC 响应由 dispatch 侧按缺失 id 自然丢弃）
        let r = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err("cancelled".to_string()),
            r = call_plugin_rpc(&state, target, method, exec_params, timeout_secs) => r,
        };
        let output = match r {
            Ok(v) => parse_provider_output(&v),
            Err(e) if e == "cancelled" => ToolOutput::err_cancelled("操作已被用户取消。"),
            Err(e) => rpc_execution_output("provider", target, &e, ""),
        };
        let status = if cancel.is_cancelled() {
            "cancelled"
        } else if output.is_error {
            "failed"
        } else {
            "completed"
        };
        complete(
            &state,
            &call_id,
            status,
            &output,
            approval,
            started_ms,
            &root_path,
            effect,
            provider_output,
        )
        .await;
        return;
    }
    let Some(tool) = tool else { return };
    let ctx = ToolContext {
        root_path: root_path.clone(),
        session_id,
        turn_id,
        call_id: call_id.clone(),
        caller,
        posture,
        state: state.clone(),
        cancel: cancel.clone(),
        delta_seq: Arc::new(std::sync::atomic::AtomicU64::new(0)),
    };
    let output = tool.execute(args, &ctx).await;
    let status = if cancel.is_cancelled() {
        "cancelled"
    } else if output.is_error {
        "failed"
    } else {
        "completed"
    };
    // 先发结果后释放写锁：complete 发出 onToolCompleted 后 _permit 才随作用域 drop
    complete(
        &state,
        &call_id,
        status,
        &output,
        approval,
        started_ms,
        &root_path,
        effect,
        provider_output,
    )
    .await;
}

/// provider/custom 的本地 RPC 错误分类：明确 JSON-RPC error 才是失败；本地
/// timeout/channel closed/send 失败仅表示响应未确认，不能据此宣称对端未执行或已停止。
fn rpc_execution_output(kind: &str, route: &str, error: &str, hint: &str) -> ToolOutput {
    let content = if crate::protocol::is_json_rpc_rejection(error) {
        format!("{kind} 执行被 JSON-RPC 明确拒绝（{route}: {error}）。{hint}")
    } else {
        format!(
            "{kind} 结果未确认（{route}: {error}）。本地等待已结束，但对端执行可能仍在进行；请先对账确认结果。{hint}"
        )
    };
    ToolOutput::from_rpc_error(content, error)
}

/// provider 回调响应 → ToolOutput（输入侧，设计 §2.5）：旧响应无
/// outcome/retryPolicy 时按 isError 推导 success/failure、普通失败归 task，重试缺省
/// allowAfterFix；新字段经 complete 统一钳制。images 仍做装载校验，errorClass 保留透传。
/// meta（展示通道）：可选对象，非对象丢弃；不进 content，不影响 outcome/重试判定
fn parse_provider_output(v: &Value) -> ToolOutput {
    let declared_outcome = v
        .get("outcome")
        .and_then(|o| serde_json::from_value::<ToolOutcome>(o.clone()).ok());
    let legacy_is_error = v["isError"].as_bool();
    let outcome = declared_outcome.unwrap_or(if legacy_is_error.unwrap_or(true) {
        ToolOutcome::Failure
    } else {
        ToolOutcome::Success
    });
    let is_error = outcome != ToolOutcome::Success;
    let retry_policy = v
        .get("retryPolicy")
        .and_then(|p| serde_json::from_value::<RetryPolicy>(p.clone()).ok())
        .unwrap_or_else(|| RetryPolicy::allow_after_fix("legacyIsError"));
    let content = v["content"].as_str().unwrap_or("").to_string();
    let summary = v["summary"].as_str().unwrap_or("error").to_string();
    let error_class = v
        .get("errorClass")
        .and_then(|c| serde_json::from_value(c.clone()).ok())
        .or(match outcome {
            ToolOutcome::Success => None,
            ToolOutcome::Failure => Some(ErrorClass::Task),
            ToolOutcome::OutcomeUnknown => Some(ErrorClass::Unavailable),
        });
    let meta = v.get("meta").filter(|m| m.is_object()).cloned();
    // 让渡信号（内部计划 §5.2）：provider 回调响应里的可选 yield 对象——
    // 仅接受 needsInput 形态（其他键忽略，视为无让渡）；非对象丢弃
    let yld = v.get("yield").and_then(|y| y.get("needsInput")).filter(|n| n.is_object()).map(|n| {
        json!({ "needsInput": n })
    });
    match load_images(v.get("images")) {
        Ok(images) => ToolOutput {
            content,
            is_error,
            summary,
            truncated: v["truncated"].as_bool().unwrap_or(false),
            error_class,
            outcome,
            retry_policy,
            images,
            meta,
            yld,
        },
        // 装载校验失败 → 整个 ToolResult 判 is_error + 原因写进 content
        //（设计 D/L1：剥图但状态 ok = 模型对着不存在的图幻觉，是最坏分支；响亮失败）。
        // meta 是展示通道，与图片判错无关——两个失败分支都保留
        Err(reason) if outcome == ToolOutcome::OutcomeUnknown => ToolOutput {
            content: format!(
                "工具结果图片装载校验失败：{reason}；原执行结果仍未知，必须先对账。原结果：{content}"
            ),
            is_error: true,
            summary,
            truncated: v["truncated"].as_bool().unwrap_or(false),
            error_class: Some(ErrorClass::Protocol),
            outcome,
            retry_policy: RetryPolicy::reconcile_required("unknownImageValidation"),
            images: Vec::new(),
            meta,
            yld,
        },
        Err(reason) => {
            let mut out = ToolOutput::err_protocol(format!("工具结果图片装载校验失败：{reason}"));
            out.meta = meta;
            out
        }
    }
}

/// images 装载校验（健壮性，设计 §2.1/§2.5）：mediaType 白名单（image/png、
/// image/jpeg）、文件存在、单响应 ≤4 张；任何失败 → Err(原因)（整体判 is_error）。
/// 无 images 字段 = 旧 provider 回调——返回空集兼容（serde default 同语义）。
fn load_images(v: Option<&Value>) -> Result<Vec<ImageRef>, String> {
    let Some(arr) = v.and_then(|v| v.as_array()) else {
        return Ok(Vec::new());
    };
    if arr.len() > 4 {
        return Err(format!("单响应图片数 {} 超上限（≤4 张）", arr.len()));
    }
    let mut out = Vec::with_capacity(arr.len());
    for (i, item) in arr.iter().enumerate() {
        let img: ImageRef = serde_json::from_value(item.clone()).map_err(|e| {
            format!(
                "第 {} 张形状非法（须 path/mediaType/width/height）: {}",
                i + 1,
                e
            )
        })?;
        if img.media_type != "image/png" && img.media_type != "image/jpeg" {
            return Err(format!(
                "第 {} 张 mediaType '{}' 不在白名单（image/png、image/jpeg）",
                i + 1,
                img.media_type
            ));
        }
        if !std::path::Path::new(&img.path).is_file() {
            return Err(format!("第 {} 张图片文件不存在: {}", i + 1, img.path));
        }
        out.push(img);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persist::CustomStore;
    use crate::protocol::ImageRef;
    use crate::registry::{self, Registry};
    use dashmap::DashMap;

    #[test]
    fn is_mutating_matrix() {
        assert!(is_mutating("write"));
        assert!(is_mutating("bash"));
        assert!(!is_mutating("git"));
    }

    /// 无目录会话（root 空）：**入口不再拒任何工具**（2026-11-02 可用性第一——
    /// ROOT_REQUIRED_TOOLS 清单已删：绝对路径照常、相对路径由各工具引导、
    /// glob/grep/git 支持 path/repo 参数；旧"八工具入口拒"测试语义反转）
    #[tokio::test]
    async fn rootless_tools_not_rejected_at_entry() {
        let (tx, _rx) = tokio::sync::mpsc::channel(16);
        let dir = std::env::temp_dir().join(format!("water-tools-noroot2-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let state = Arc::new(State {
            rpc: crate::rpc::new_rpc(tx.clone()),
            tx,
            approvals: DashMap::new(),
            terminals: Default::default(),
            write_locks: DashMap::new(),
            calls: DashMap::new(),
            registry: Registry::new(),
            custom_store: CustomStore::new(&dir),
            background_jobs: DashMap::new(),
            background_job_seq: std::sync::atomic::AtomicU64::new(0),
            background_admission: std::sync::Mutex::new(()),
            background_pending: std::sync::atomic::AtomicUsize::new(0),
            background_config: std::sync::RwLock::new(crate::config::BackgroundConfig::default()),
            background_store: crate::builtin::background::BackgroundStore::new(&dir),
            truncation: std::sync::RwLock::new(crate::config::TruncationConfig::default()),
        });
        // 原八工具入口全放行——失败原因不再是"需要项目目录"（root 拒），
        // 而是链路后续（registry 空表 UnknownTool / 各工具参数引导）
        for tool in [
            "read", "write", "edit", "glob", "grep", "bash", "git", "task",
        ] {
            let err = handle_call(&state, json!({ "tool": tool, "args": {} }), None)
                .await
                .unwrap_err();
            assert_ne!(err.code(), -32121, "{tool} 不应在入口按 root 拒");
            assert!(!err.to_string().contains("项目目录"), "{tool}: {}", err);
        }
    }

    fn img_json(path: &str, media_type: &str) -> Value {
        json!({ "path": path, "mediaType": media_type, "width": 100, "height": 50 })
    }

    /// 回调响应含合法 images：解析通过，images 装载进 ToolOutput
    #[test]
    fn provider_output_valid_images() {
        let tmp = tempfile::tempdir().unwrap();
        let f1 = tmp.path().join("a.png");
        let f2 = tmp.path().join("b.jpg");
        std::fs::write(&f1, b"png-bytes").unwrap();
        std::fs::write(&f2, b"jpeg-bytes").unwrap();
        let v = json!({
            "content": "ok", "isError": false, "summary": "s",
            "images": [
                img_json(f1.to_str().unwrap(), "image/png"),
                img_json(f2.to_str().unwrap(), "image/jpeg"),
            ],
        });
        let out = parse_provider_output(&v);
        assert!(!out.is_error);
        assert_eq!(out.images.len(), 2);
        assert_eq!(out.images[0].width, 100);
        assert_eq!(out.images[1].media_type, "image/jpeg");
    }

    /// 旧 provider 回调（无 images 字段）：兼容，空集不判错
    #[test]
    fn provider_output_without_images_backcompat() {
        let v = json!({ "content": "纯文本", "isError": false, "summary": "s" });
        let out = parse_provider_output(&v);
        assert!(!out.is_error);
        assert!(out.images.is_empty());
        assert_eq!(out.outcome, ToolOutcome::Success);
        assert_eq!(out.retry_policy.mode, RetryMode::AllowAfterFix);
        assert_eq!(out.retry_policy.reason, "legacyIsError");

        let old_failure = parse_provider_output(&json!({
            "content": "bad", "isError": true, "summary": "error",
        }));
        assert_eq!(old_failure.outcome, ToolOutcome::Failure);
        assert_eq!(old_failure.retry_policy.mode, RetryMode::AllowAfterFix);
    }

    #[test]
    fn provider_local_timeout_is_unknown_but_json_rpc_rejection_is_failure() {
        for error in ["call timeout", "call channel closed", "send to #p failed"] {
            let out = rpc_execution_output("provider", "#p", error, "");
            assert_eq!(out.outcome, ToolOutcome::OutcomeUnknown, "{error}");
            assert_eq!(
                out.retry_policy.mode,
                RetryMode::ReconcileRequired,
                "{error}"
            );
            assert!(out.content.contains("结果未确认"));
            assert!(!out.content.contains("执行失败"));
        }
        let rejected = rpc_execution_output("provider", "#p", "-32003: PermissionDenied", "");
        assert_eq!(rejected.outcome, ToolOutcome::Failure);
        assert_eq!(rejected.retry_policy.mode, RetryMode::Forbid);
    }

    #[test]
    fn complete_normalizes_read_write_unknown_and_provider_allow() {
        let unknown = ToolOutput {
            retry_policy: RetryPolicy {
                mode: RetryMode::Allow,
                reason: "providerSaysRetry".into(),
                retry_after_ms: Some(25),
            },
            ..ToolOutput::unknown("unknown", RetryPolicy::reconcile_required("timeout"))
        };
        let read = normalize_output(&unknown, Effect::ReadOnly, true);
        assert_eq!(
            read.retry_policy.mode,
            RetryMode::ReconcileRequired,
            "unknown 即使 readOnly 也不得由 provider 标成直接重试"
        );
        assert_eq!(read.retry_policy.retry_after_ms, Some(25));
        let write = normalize_output(&unknown, Effect::Mutating, true);
        assert_eq!(write.retry_policy.mode, RetryMode::ReconcileRequired);
        let builtin_read = normalize_output(
            &ToolOutput::unknown("timeout", RetryPolicy::reconcile_required("timeout")),
            Effect::ReadOnly,
            false,
        );
        assert_eq!(builtin_read.retry_policy.mode, RetryMode::ReconcileRequired);
    }

    /// mediaType 越界 → 整个 ToolResult 判 is_error + 原因写进 content
    #[test]
    fn provider_output_rejects_non_whitelisted_media_type() {
        let tmp = tempfile::tempdir().unwrap();
        let f = tmp.path().join("a.webp");
        std::fs::write(&f, b"x").unwrap();
        let v = json!({
            "content": "ok", "isError": false, "summary": "s",
            "images": [img_json(f.to_str().unwrap(), "image/webp")],
        });
        let out = parse_provider_output(&v);
        assert!(out.is_error);
        assert!(
            out.content.contains("mediaType"),
            "原因须写进 content: {}",
            out.content
        );
        assert!(out.content.contains("image/webp"));
    }

    /// 文件缺失 → is_error（剥图但状态 ok 是最坏分支——禁止）
    #[test]
    fn provider_output_rejects_missing_file() {
        let missing = "Z:\\definitely\\not\\exists\\shot.png";
        let v = json!({
            "content": "ok", "isError": false, "summary": "s",
            "images": [img_json(missing, "image/png")],
        });
        let out = parse_provider_output(&v);
        assert!(out.is_error);
        assert!(out.content.contains("文件不存在"));
        assert!(out.images.is_empty(), "判错后不得携带 images");
    }

    /// 单响应超 4 张 → is_error
    #[test]
    fn provider_output_rejects_over_four_images() {
        let tmp = tempfile::tempdir().unwrap();
        let f = tmp.path().join("a.png");
        std::fs::write(&f, b"x").unwrap();
        let images: Vec<Value> = (0..5)
            .map(|_| img_json(f.to_str().unwrap(), "image/png"))
            .collect();
        let v = json!({
            "content": "ok", "isError": false, "summary": "s", "images": images,
        });
        let out = parse_provider_output(&v);
        assert!(out.is_error);
        assert!(out.content.contains("超上限"));
    }

    #[test]
    fn unknown_outcome_survives_invalid_image_validation() {
        let v = json!({
            "content": "write may have run", "isError": true, "summary": "unknown",
            "outcome": "outcomeUnknown", "effect": "mutating",
            "images": [json!({ "path": "missing", "mediaType": "image/png" })],
        });
        let out = parse_provider_output(&v);
        assert_eq!(out.outcome, ToolOutcome::OutcomeUnknown);
        assert_eq!(out.retry_policy.mode, RetryMode::ReconcileRequired);
        assert_eq!(out.error_class, Some(ErrorClass::Protocol));
        assert!(out.images.is_empty());
        assert!(out.content.contains("仍未知"));
    }

    /// 形状非法（缺 width）→ is_error
    #[test]
    fn provider_output_rejects_malformed_image_entry() {
        let tmp = tempfile::tempdir().unwrap();
        let f = tmp.path().join("a.png");
        std::fs::write(&f, b"x").unwrap();
        let v = json!({
            "content": "ok", "isError": false, "summary": "s",
            "images": [json!({ "path": f.to_str().unwrap(), "mediaType": "image/png" })],
        });
        let out = parse_provider_output(&v);
        assert!(out.is_error);
        assert!(out.content.contains("形状非法"));
    }

    /// 构造最小 State（complete() 回投路径测试用：tx 通道收帧断言载荷）
    fn test_state(tmp: &tempfile::TempDir) -> (Arc<State>, tokio::sync::mpsc::Receiver<Frame>) {
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        let state = Arc::new(State {
            rpc: crate::rpc::new_rpc(tx.clone()),
            tx,
            approvals: DashMap::new(),
            terminals: Default::default(),
            write_locks: DashMap::new(),
            calls: DashMap::new(),
            registry: Registry::new(),
            custom_store: CustomStore::new(tmp.path()),
            background_jobs: DashMap::new(),
            background_job_seq: std::sync::atomic::AtomicU64::new(0),
            background_admission: std::sync::Mutex::new(()),
            background_pending: std::sync::atomic::AtomicUsize::new(0),
            background_config: std::sync::RwLock::new(crate::config::BackgroundConfig::default()),
            background_store: crate::builtin::background::BackgroundStore::new(tmp.path()),
            truncation: std::sync::RwLock::new(crate::config::TruncationConfig::default()),
        });
        (state, rx)
    }

    fn insert_call(state: &Arc<State>, call_id: &str) {
        state.calls.insert(
            call_id.to_string(),
            CallRecord {
                tool: "computer_screenshot".into(),
                caller: "#water-agent".into(),
                session_id: None,
                status: "running".into(),
                accepted_at: 0,
                cancel: CancellationToken::new(),
                approval_id: None,
                duration_ms: None,
                result: None,
            },
        );
    }

    /// 从通道取出首帧并解出通知 params
    async fn first_notification_params(rx: &mut tokio::sync::mpsc::Receiver<Frame>) -> Value {
        let frame = rx.recv().await.expect("应发出 onToolCompleted 帧");
        match Message::from_bytes(&frame.body).unwrap() {
            Message::Notification(n) => n.params,
            other => panic!("应为通知帧，实际: {other:?}"),
        }
    }

    /// complete() 载荷（输出侧）：非空 images → result.images 出字段且形状正确
    #[tokio::test]
    async fn complete_payload_carries_images() {
        let tmp = tempfile::tempdir().unwrap();
        let shot = tmp.path().join("0007.jpg");
        std::fs::write(&shot, b"jpeg").unwrap();
        let (state, mut rx) = test_state(&tmp);
        insert_call(&state, "wt-1");
        let output = ToolOutput {
            images: vec![ImageRef {
                path: shot.to_string_lossy().into_owned(),
                media_type: "image/jpeg".into(),
                width: 1920,
                height: 1080,
            }],
            ..ToolOutput::ok("meta", "s")
        };
        complete(
            &state,
            "wt-1",
            "completed",
            &output,
            None,
            0,
            "E:\\root",
            Effect::Mutating,
            false,
        )
        .await;
        let payload = first_notification_params(&mut rx).await;
        assert_eq!(payload["callId"], "wt-1");
        assert_eq!(payload["result"]["images"][0]["mediaType"], "image/jpeg");
        assert_eq!(payload["result"]["images"][0]["width"], 1920);
        assert_eq!(payload["result"]["images"][0]["height"], 1080);
        assert_eq!(
            payload["result"]["images"][0]["path"],
            shot.to_string_lossy().to_string()
        );
    }

    /// complete() 载荷：空 images → result 不出 images 字段（旧消费方零感知）
    #[tokio::test]
    async fn complete_payload_omits_empty_images() {
        let tmp = tempfile::tempdir().unwrap();
        let (state, mut rx) = test_state(&tmp);
        insert_call(&state, "wt-2");
        let output = ToolOutput::ok("纯文本结果", "s");
        complete(
            &state,
            "wt-2",
            "completed",
            &output,
            None,
            0,
            "E:\\root",
            Effect::Mutating,
            false,
        )
        .await;
        let payload = first_notification_params(&mut rx).await;
        assert!(
            payload["result"].get("images").is_none(),
            "空 images 不得出字段"
        );
        assert_eq!(payload["result"]["content"], "纯文本结果");
    }

    /// complete() 载荷（展示通道）：provider 给了 meta 对象 → result.meta 原样带出，且终态
    /// 存档同带（幂等重放/对账探测不丢）；content 不受影响；无 meta → 不出字段
    #[tokio::test]
    async fn complete_payload_carries_meta_and_archives_it() {
        let tmp = tempfile::tempdir().unwrap();
        let (state, mut rx) = test_state(&tmp);
        insert_call(&state, "wt-meta");
        let mut output = ToolOutput::ok("子会话产出", "task explore 完成");
        output.meta = Some(json!({"subagent": {
            "subSessionId": "sub-1", "stopReason": "end_turn",
            "contextMode": "fork", "sourceTurnId": "p-turn-1",
        }}));
        complete(&state, "wt-meta", "completed", &output, None, 0, "E:/root", Effect::Mutating, true).await;
        let payload = first_notification_params(&mut rx).await;
        assert_eq!(payload["result"]["meta"]["subagent"]["subSessionId"], "sub-1");
        assert_eq!(payload["result"]["meta"]["subagent"]["sourceTurnId"], "p-turn-1");
        assert_eq!(payload["result"]["content"], "子会话产出", "meta 不进 content");
        assert_eq!(
            state.calls.get("wt-meta").unwrap().result.as_ref().unwrap()["meta"],
            payload["result"]["meta"],
            "终态存档与通知同带 meta"
        );
    }

    /// provider 回调响应的 meta：对象原样进 ToolOutput（旧响应/非对象 → None）；
    /// 图片装载校验失败的分支同样保留（展示信息不因图片判错丢失）
    #[test]
    fn provider_output_meta_passthrough_and_non_object_dropped() {
        let meta = json!({"subagent": {"subSessionId": "sub-1"}});
        let out = parse_provider_output(&json!({
            "content": "ok", "isError": false, "summary": "s", "meta": meta,
        }));
        assert_eq!(out.meta.as_ref(), Some(&meta));
        assert!(parse_provider_output(&json!({"content": "ok", "isError": false, "summary": "s"}))
            .meta.is_none(), "旧响应无 meta");
        for bad in [json!("sub-1"), json!(7), json!(["a"])] {
            assert!(parse_provider_output(&json!({
                "content": "ok", "isError": false, "summary": "s", "meta": bad,
            })).meta.is_none(), "非对象丢弃：{bad}");
        }
        let missing = "Z:/definitely/not/exists/shot.png";
        let out = parse_provider_output(&json!({
            "content": "ok", "isError": false, "summary": "s", "meta": meta,
            "images": [img_json(missing, "image/png")],
        }));
        assert!(out.is_error, "图片判错照常");
        assert_eq!(out.meta.as_ref(), Some(&meta), "图片判错分支保留 meta");
    }

    /// 让渡信号（内部计划 §5.2）：provider 回调响应的 yield.needsInput 对象进
    /// ToolOutput.yld；无 yield / 其他键 / 非对象 / needsInput 非对象 → None
    #[test]
    fn provider_output_yield_needs_input_passthrough() {
        let need = json!({"summary": "两种迁移方案需确认", "question": {"kind": "choice", "title": "方案"}});
        let out = parse_provider_output(&json!({
            "content": "已将待确认问题提交主代理", "isError": false, "summary": "等待主代理确认",
            "yield": {"needsInput": need},
        }));
        assert_eq!(out.yld.as_ref(), Some(&json!({"needsInput": need})));
        assert!(!out.is_error, "让渡不是失败：toolUse/toolResult 配对照常合法");
        assert!(parse_provider_output(&json!({"content": "ok", "isError": false, "summary": "s"}))
            .yld.is_none(), "旧响应无 yield");
        for bad in [
            json!({"other": {"a": 1}}),
            json!("x"),
            json!({"needsInput": "not-object"}),
            json!({"needsInput": null}),
        ] {
            assert!(parse_provider_output(&json!({
                "content": "ok", "isError": false, "summary": "s", "yield": bad,
            })).yld.is_none(), "非 needsInput 对象一律忽略：{bad}");
        }
    }

    /// complete() 载荷（让渡通道）：result.yield.needsInput 原样带出且终态存档同带
    ///（对账探测/幂等重放不丢让渡信号）；无让渡不出字段
    #[tokio::test]
    async fn complete_payload_carries_yield_and_archives_it() {
        let tmp = tempfile::tempdir().unwrap();
        let (state, mut rx) = test_state(&tmp);
        insert_call(&state, "wt-yield");
        let mut output = ToolOutput::ok("已将待确认问题提交主代理，本轮在此暂停。", "等待主代理确认");
        output.yld = Some(json!({"needsInput": {
            "summary": "两种迁移方案需确认", "question": {"kind": "choice", "title": "方案"},
        }}));
        complete(&state, "wt-yield", "completed", &output, None, 0, "E:/root", Effect::ReadOnly, true).await;
        let payload = first_notification_params(&mut rx).await;
        assert_eq!(payload["result"]["yield"]["needsInput"]["summary"], "两种迁移方案需确认");
        assert_eq!(payload["status"], "completed", "让渡结果按成功终态入轨");
        assert_eq!(
            state.calls.get("wt-yield").unwrap().result.as_ref().unwrap()["yield"],
            payload["result"]["yield"],
            "终态存档与通知同带 yield"
        );
        insert_call(&state, "wt-yield-plain");
        complete(&state, "wt-yield-plain", "completed", &ToolOutput::ok("普通", "s"), None, 0, "E:/root", Effect::ReadOnly, false).await;
        let payload = first_notification_params(&mut rx).await;
        assert!(payload["result"].get("yield").is_none(), "无让渡不出 yield 字段");
    }

    /// complete() 载荷不再携带 checkpointId（2026-11-05 checkpoint 重构：
    /// per-call 点出链，agent 侧建点后入轨附；wire 兼容=字段缺失，前端 v-if 消费）
    #[tokio::test]
    async fn complete_payload_omits_checkpoint_id() {
        let tmp = tempfile::tempdir().unwrap();
        let (state, mut rx) = test_state(&tmp);
        insert_call(&state, "wt-3");
        let output = ToolOutput::ok("ok", "s");
        complete(
            &state,
            "wt-3",
            "completed",
            &output,
            None,
            0,
            "E:\\root",
            Effect::Mutating,
            false,
        )
        .await;
        let payload = first_notification_params(&mut rx).await;
        assert!(
            payload.get("checkpointId").is_none(),
            "checkpointId 不得再随载荷下发"
        );
    }

    // ── 超时体系重构批2（§3.1/§3.2）：终态存档 / 重放补投 / probeOnly 对账 / maxDurationSecs ──

    /// complete() 终态存档：CallRecord.result 与 onToolCompleted payload.result 同构
    #[tokio::test]
    async fn complete_archives_result_on_call_record() {
        let tmp = tempfile::tempdir().unwrap();
        let (state, mut rx) = test_state(&tmp);
        insert_call(&state, "wt-arc");
        let output = ToolOutput::err_env("依赖缺失");
        complete(
            &state,
            "wt-arc",
            "failed",
            &output,
            None,
            0,
            "E:\\root",
            Effect::Mutating,
            false,
        )
        .await;
        let _ = first_notification_params(&mut rx).await;
        let rec = state.calls.get("wt-arc").expect("记录应存在");
        assert_eq!(rec.status, "failed");
        let result = rec.result.as_ref().expect("终态应存 result");
        assert_eq!(result["isOk"], false);
        assert_eq!(result["content"], "依赖缺失");
        assert_eq!(result["errorClass"], "environment");
        assert_eq!(result["outcome"], "failure");
        assert_eq!(result["retryPolicy"]["mode"], "allowAfterFix");
    }

    /// 实时通知、幂等重放与 probeOnly 必须共享 complete 归一化后的同一 result。
    #[tokio::test]
    async fn live_replay_and_probe_results_are_isomorphic() {
        let tmp = tempfile::tempdir().unwrap();
        let (state, mut rx) = test_state(&tmp);
        let _ = state.registry.replace_static(vec![static_entry(
            "read",
            "#water-tools",
            Some(Arc::new(crate::builtin::fs_tools::ReadTool)),
        )]);
        state.calls.insert(
            "wt-iso".into(),
            CallRecord {
                tool: "read".into(),
                caller: "#water-agent".into(),
                session_id: None,
                status: "running".into(),
                accepted_at: 1000,
                cancel: CancellationToken::new(),
                approval_id: None,
                duration_ms: None,
                result: None,
            },
        );
        let output =
            ToolOutput::unknown("read timeout", RetryPolicy::reconcile_required("timeout"));
        complete(
            &state,
            "wt-iso",
            "completed",
            &output,
            None,
            0,
            "E:\\root",
            Effect::ReadOnly,
            false,
        )
        .await;
        let live = first_notification_params(&mut rx).await;
        let replay = handle_call(
            &state,
            json!({
                "tool": "read", "args": {}, "callId": "wt-iso",
            }),
            None,
        )
        .await
        .unwrap();
        let probe = handle_call(
            &state,
            json!({
                "tool": "read", "args": {}, "callId": "wt-iso", "probeOnly": true,
            }),
            None,
        )
        .await
        .unwrap();
        assert_eq!(replay["result"], live["result"]);
        assert_eq!(probe["result"], live["result"]);
        assert_eq!(live["result"]["outcome"], "outcomeUnknown");
        assert_eq!(
            live["status"], "failed",
            "unknown 不得按 completed 终态存档"
        );
        assert_eq!(live["result"]["retryPolicy"]["mode"], "reconcileRequired");
    }

    /// 静态条目构造（maxDurationSecs 测试用：builtin 实现 / 第三方 provider 两形态）
    fn static_entry(
        name: &str,
        contributor: &str,
        tool: Option<Arc<dyn registry::Tool>>,
    ) -> registry::StaticEntry {
        let source = if contributor == "#water-tools" {
            "builtin".to_string()
        } else {
            format!("plugin:{}", contributor.trim_start_matches('#'))
        };
        registry::StaticEntry {
            contributor: contributor.into(),
            descriptor: crate::protocol::ToolDescriptor {
                name: name.into(),
                description: "d".into(),
                parameters_schema: json!({"type": "object"}),
                risk: crate::protocol::RiskDecl {
                    level: crate::protocol::Risk::B,
                    refineable: false,
                },
                effect: crate::protocol::Effect::Mutating,
                source,
                version: "0.1.0".into(),
                execution: None,
                audience: crate::protocol::Audience::All,
            },
            tool,
        }
    }

    /// 幂等重放补投：终态调用重放返回体带 result/durationMs（通知丢失自愈路径）
    #[tokio::test]
    async fn replay_of_terminal_call_carries_result_and_duration() {
        let tmp = tempfile::tempdir().unwrap();
        let (state, _rx) = test_state(&tmp);
        let _ = state.registry.replace_static(vec![static_entry(
            "read",
            "#water-tools",
            Some(Arc::new(crate::builtin::fs_tools::ReadTool)),
        )]);
        state.calls.insert(
            "wt-term".into(),
            CallRecord {
                tool: "read".into(),
                caller: "#water-agent".into(),
                session_id: None,
                status: "completed".into(),
                accepted_at: 1000,
                cancel: CancellationToken::new(),
                approval_id: None,
                duration_ms: Some(42),
                result: Some(
                    json!({"isOk": true, "summary": "ok", "content": "done", "truncated": false}),
                ),
            },
        );
        let resp = handle_call(
            &state,
            json!({
                "tool": "read", "args": {}, "callId": "wt-term",
            }),
            None,
        )
        .await
        .unwrap();
        assert_eq!(resp["replayed"], true);
        assert_eq!(resp["status"], "completed");
        assert_eq!(resp["result"]["content"], "done", "终态重放须补投 result");
        assert_eq!(resp["durationMs"], 42);

        // 非终态重放：维持原形状（无 result——调用尚未完成，无载荷可补）
        state.calls.insert(
            "wt-run".into(),
            CallRecord {
                tool: "read".into(),
                caller: "#water-agent".into(),
                session_id: None,
                status: "running".into(),
                accepted_at: 1000,
                cancel: CancellationToken::new(),
                approval_id: None,
                duration_ms: None,
                result: None,
            },
        );
        let resp = handle_call(
            &state,
            json!({
                "tool": "read", "args": {}, "callId": "wt-run",
            }),
            None,
        )
        .await
        .unwrap();
        assert_eq!(resp["status"], "running");
        assert!(resp.get("result").is_none(), "非终态不得出 result 字段");
    }

    /// probeOnly 对账探测：无记录 → {"unknown":true} 不登记不执行；
    /// 有记录 → 返回现状态（终态含 result 补投）
    #[tokio::test]
    async fn probe_only_returns_unknown_without_registering() {
        let tmp = tempfile::tempdir().unwrap();
        let (state, _rx) = test_state(&tmp);
        // 无记录：unknown + 零副作用（registry 空表也能探测——不依赖工具存在）
        let resp = handle_call(
            &state,
            json!({
                "tool": "read", "args": {}, "callId": "wt-missing", "probeOnly": true,
            }),
            None,
        )
        .await
        .unwrap();
        assert_eq!(resp["unknown"], true);
        assert!(state.calls.is_empty(), "探测不得登记新记录");

        // 有记录（终态）：返回现状态 + result/durationMs
        state.calls.insert("wt-known".into(), CallRecord {
            tool: "read".into(), caller: "#water-agent".into(), session_id: None,
            status: "failed".into(), accepted_at: 1000,
            cancel: CancellationToken::new(), approval_id: None,
            duration_ms: Some(7),
            result: Some(json!({"isOk": false, "summary": "error", "content": "boom", "truncated": false})),
        });
        let resp = handle_call(
            &state,
            json!({
                "tool": "read", "args": {}, "callId": "wt-known", "probeOnly": true,
            }),
            None,
        )
        .await
        .unwrap();
        assert_eq!(resp["unknown"], Value::Null, "有记录不得回 unknown");
        assert_eq!(resp["status"], "failed");
        assert_eq!(resp["result"]["content"], "boom", "终态探测须补投 result");

        // 有记录（运行中）：返回现状态，无 result
        state.calls.insert(
            "wt-live".into(),
            CallRecord {
                tool: "read".into(),
                caller: "#water-agent".into(),
                session_id: None,
                status: "running".into(),
                accepted_at: 1000,
                cancel: CancellationToken::new(),
                approval_id: None,
                duration_ms: None,
                result: None,
            },
        );
        let resp = handle_call(
            &state,
            json!({
                "tool": "read", "args": {}, "callId": "wt-live", "probeOnly": true,
            }),
            None,
        )
        .await
        .unwrap();
        assert_eq!(resp["status"], "running");
        assert!(resp.get("result").is_none());
        assert_eq!(state.calls.len(), 2, "探测全程不增删记录");
    }

    /// 首次接受返回 maxDurationSecs：builtin bash=声明 timeoutSecs（min 后）、
    /// 其余 builtin=120、provider 回调按路由超时表（skill=15/mcp=125/task=600）
    #[tokio::test]
    async fn accept_ack_carries_max_duration_secs_by_route() {
        let tmp = tempfile::tempdir().unwrap();
        let (state, _rx) = test_state(&tmp);
        let _ = state.registry.replace_static(vec![
            static_entry(
                "bash",
                "#water-tools",
                Some(Arc::new(crate::builtin::bash::BashTool)),
            ),
            static_entry(
                "read",
                "#water-tools",
                Some(Arc::new(crate::builtin::fs_tools::ReadTool)),
            ),
            static_entry("task_probe", "#water-agent", None), // 静态 provider 条目
        ]);
        let skill_desc = crate::protocol::ToolDescriptor {
            name: "skill_probe".into(),
            description: "d".into(),
            parameters_schema: json!({"type": "object"}),
            risk: crate::protocol::RiskDecl {
                level: crate::protocol::Risk::B,
                refineable: false,
            },
            effect: crate::protocol::Effect::Mutating,
            source: "skill".into(),
            version: "0.1.0".into(),
            execution: None,
            audience: crate::protocol::Audience::All,
        };
        let mcp_desc = crate::protocol::ToolDescriptor {
            name: "mcp_srv_probe".into(),
            description: "d".into(),
            parameters_schema: json!({"type": "object"}),
            risk: crate::protocol::RiskDecl {
                level: crate::protocol::Risk::C,
                refineable: false,
            },
            effect: crate::protocol::Effect::Mutating,
            source: "mcp:srv".into(),
            version: "0.1.0".into(),
            execution: None,
            audience: crate::protocol::Audience::All,
        };
        state.registry.register("skill", vec![skill_desc]).unwrap();
        state.registry.register("mcp:srv", vec![mcp_desc]).unwrap();

        let accept = |tool: &str, args: serde_json::Value| {
            handle_call(
                &state,
                json!({
                    "tool": tool, "args": args, "rootPath": "D:/p",
                }),
                Some("#water-agent".to_string()),
            )
        };

        // builtin bash：声明值直取 / 缺省 120 / 上限截断 86400
        let r = accept("bash", json!({"command": "echo hi", "timeoutSecs": 300}))
            .await
            .unwrap();
        assert_eq!(r["maxDurationSecs"], 300, "bash 声明 timeoutSecs 直取");
        let r = accept("bash", json!({"command": "echo hi"})).await.unwrap();
        assert_eq!(r["maxDurationSecs"], 120, "bash 缺省 120");
        let r = accept("bash", json!({"command": "echo hi", "timeoutSecs": 999999}))
            .await
            .unwrap();
        assert_eq!(r["maxDurationSecs"], 86400, "bash 上限 86400（批2 放开）");
        // 其余 builtin = 120
        let r = accept("read", json!({"path": "a"})).await.unwrap();
        assert_eq!(r["maxDurationSecs"], 120);
        // provider 回调按路由超时表
        let r = accept("skill_probe", json!({})).await.unwrap();
        assert_eq!(r["maxDurationSecs"], 15, "skill 回调 15s");
        let r = accept("mcp_srv_probe", json!({})).await.unwrap();
        assert_eq!(r["maxDurationSecs"], 125, "mcp 回调 125s");
        let r = accept("task_probe", json!({})).await.unwrap();
        assert_eq!(
            r["maxDurationSecs"], 0,
            "#water-agent task 长调用形态：0=不限总时长（#381 退役）"
        );
        // 接受即返回（异步执行链在后台，不阻塞 ack）
        assert!(state.calls.len() >= 7);
    }

    // ── 未公开的设计文档 §7/§7.1：审批请求 session/publish 改道 + 快速决议补查 ──

    /// 收一帧通知并解出 (method, params, frame)；非通知帧即失败
    async fn recv_notification(
        rx: &mut tokio::sync::mpsc::Receiver<Frame>,
    ) -> (String, Value, Frame) {
        let frame = rx.recv().await.expect("应收到通知帧");
        match Message::from_bytes(&frame.body).unwrap() {
            Message::Notification(n) => (n.method, n.params, frame),
            other => panic!("应为通知帧，实际: {other:?}"),
        }
    }

    /// 收一帧 #water-guard RPC 请求（断言方法/目标/入参键）并以 mock 结果回执
    /// ——guard/getResolution 补查的测试驱动
    async fn answer_guard_rpc(
        state: &Arc<State>,
        rx: &mut tokio::sync::mpsc::Receiver<Frame>,
        expect_method: &str,
        result: Result<Value, String>,
    ) -> Value {
        let frame = rx.recv().await.expect("应收到 RPC 请求帧");
        let req = match Message::from_bytes(&frame.body).unwrap() {
            Message::Request(r) => r,
            other => panic!("应为请求帧，实际: {other:?}"),
        };
        assert_eq!(req.method, expect_method);
        assert_eq!(frame.header.target.as_deref(), Some("#water-guard"));
        // Source 由宿主的收帧循环注入，插件自己不设（规范 §4）
        assert_eq!(frame.header.source, None);
        let id = req.id.as_str().expect("call id 应为字符串").to_string();
        assert!(state.rpc.reply_for_test(&id, result).await, "pending call 应存在");
        req.params
    }

    /// 挂起一个审批等待任务（wait_approval_decision 直驱；root 固定 E:\root）
    fn spawn_approval_wait(
        state: &Arc<State>,
        call_id: &str,
        session_id: Option<&str>,
        approval_id: &str,
        cancel: &CancellationToken,
    ) -> tokio::task::JoinHandle<Result<Option<Value>, ToolOutput>> {
        let st = state.clone();
        let ctx = GateCtx {
            root_path: "E:\\root".into(),
            session_id: session_id.map(str::to_string),
            call_id: call_id.into(),
            posture: Posture::Ask,
        };
        let args = json!({ "command": "rm -rf ./tmp" });
        let approval_id = approval_id.to_string();
        let cancel = cancel.clone();
        tokio::spawn(async move {
            wait_approval_decision(&st, &ctx, "bash", &args, Risk::C, &approval_id, &cancel).await
        })
    }

    /// 审批请求改道（未公开的设计文档 §7 第2条）：有会话归属 → 向 #water-session 发
    /// session/publish Notification，routeSessionId/内层信封正确；且发布帧
    /// 到达时 waiter 已注册（顺序=注册后发布）、记录已进 awaitingApproval
    #[tokio::test]
    async fn approval_request_publishes_via_session_after_waiter_registration() {
        let tmp = tempfile::tempdir().unwrap();
        let (state, mut rx) = test_state(&tmp);
        insert_call(&state, "wt-appr");
        let cancel = CancellationToken::new();
        let handle = spawn_approval_wait(&state, "wt-appr", Some("s-1"), "ap-1", &cancel);

        let (method, params, frame) = recv_notification(&mut rx).await;
        assert_eq!(method, "session/publish");
        assert_eq!(frame.header.target.as_deref(), Some("#water-session"));
        assert_eq!(frame.header.source.as_deref(), Some("#water-tools"));
        assert_eq!(params["routeSessionId"], "s-1");
        assert_eq!(params["method"], "water/onApprovalRequested");
        // 内层信封（现载荷原样）
        assert_eq!(params["params"]["sessionId"], "s-1");
        assert_eq!(params["params"]["approvalId"], "ap-1");
        assert_eq!(params["params"]["tool"], "bash");
        assert_eq!(params["params"]["risk"], "c");
        assert!(
            params["params"]["argsSummary"].is_string(),
            "argsSummary 应随载荷"
        );
        assert_eq!(
            params["params"]["args"]["command"], "rm -rf ./tmp",
            "原始 args 原样保留（P2 live view）"
        );
        // 顺序：发布帧已到达 ⇒ waiter 必已注册 + 状态已翻转
        assert!(
            state.approvals.get("ap-1").is_some(),
            "waiter 注册须先于 session/publish"
        );
        {
            let rec = state.calls.get("wt-appr").expect("调用记录应存在");
            assert_eq!(rec.status, "awaitingApproval");
            assert_eq!(rec.approval_id.as_deref(), Some("ap-1"));
        }

        // 补查 found:false → 维持等待（不提前出链）；取消路径回归收尾
        let p = answer_guard_rpc(
            &state,
            &mut rx,
            "guard/getResolution",
            Ok(json!({ "found": false })),
        )
        .await;
        assert_eq!(p["approvalId"], "ap-1");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            state.approvals.get("ap-1").is_some(),
            "found:false 不得移除 waiter"
        );
        assert!(!handle.is_finished(), "found:false 不得提前出链");
        cancel.cancel();
        let out = tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("取消应立即收敛")
            .unwrap()
            .expect_err("取消应回喂 is_error");
        assert!(out.content.contains("取消"));
        assert!(state.approvals.is_empty(), "取消须移除 waiter");
    }

    /// 快速决议窗口（未公开的设计文档 §7.1）：补查 found:true → 立即按真实决议出链，
    /// 不落 300s 假等待（5s 内完成即证明）；allow 放行 / deny 拒绝两态
    #[tokio::test]
    async fn fast_resolution_wakes_chain_immediately_with_real_decision() {
        let tmp = tempfile::tempdir().unwrap();
        let (state, mut rx) = test_state(&tmp);

        // allow：立即放行，approval 凭据回带
        insert_call(&state, "wt-fast");
        let cancel = CancellationToken::new();
        let handle = spawn_approval_wait(&state, "wt-fast", Some("s-1"), "ap-fast", &cancel);
        let _ = recv_notification(&mut rx).await; // session/publish
        answer_guard_rpc(
            &state,
            &mut rx,
            "guard/getResolution",
            Ok(json!({
                "found": true, "decision": "allow", "by": "alice",
                "reason": "userAllowed", "ts": 1731500000,
            })),
        )
        .await;
        let approval = tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("应立即完成（不等 300s 超时）")
            .unwrap()
            .unwrap()
            .expect("allow 应放行");
        assert_eq!(approval["approvalId"], "ap-fast");
        assert_eq!(approval["decision"], "allow");
        assert!(state.approvals.is_empty(), "补查消费须移除 waiter");

        // deny：立即拒绝回喂
        insert_call(&state, "wt-fast2");
        let cancel2 = CancellationToken::new();
        let handle2 = spawn_approval_wait(&state, "wt-fast2", Some("s-1"), "ap-fast2", &cancel2);
        let _ = recv_notification(&mut rx).await; // session/publish
        answer_guard_rpc(
            &state,
            &mut rx,
            "guard/getResolution",
            Ok(json!({
                "found": true, "decision": "deny", "by": "bob", "ts": 1731500001,
            })),
        )
        .await;
        let out = tokio::time::timeout(Duration::from_secs(5), handle2)
            .await
            .expect("应立即完成")
            .unwrap()
            .expect_err("deny 应拒绝");
        assert!(out.content.contains("拒绝"));
    }

    /// found:false 维持等待，后续 guard/onApprovalResolved 控制面回执照常唤醒
    ///（既有唤醒路径回归：载荷=guard 实发形状 {approvalId,toolCallId,decision,by,reason}）
    #[tokio::test]
    async fn not_found_keeps_waiting_then_control_receipt_wakes_allow() {
        let tmp = tempfile::tempdir().unwrap();
        let (state, mut rx) = test_state(&tmp);
        insert_call(&state, "wt-wake");
        let cancel = CancellationToken::new();
        let handle = spawn_approval_wait(&state, "wt-wake", Some("s-1"), "ap-wake", &cancel);

        let _ = recv_notification(&mut rx).await; // session/publish
        answer_guard_rpc(
            &state,
            &mut rx,
            "guard/getResolution",
            Ok(json!({ "found": false })),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(
            state.approvals.get("ap-wake").is_some(),
            "found:false 维持等待"
        );
        assert!(!handle.is_finished(), "不得提前出链");

        // 模拟 main.rs handle_notification 的 guard/onApprovalResolved 消费：
        // 移除 waiter 并向 oneshot 回投决议载荷（与真实分发行为同构）
        let (_, sender) = state.approvals.remove("ap-wake").unwrap();
        sender
            .send(json!({
                "approvalId": "ap-wake", "toolCallId": "wt-wake",
                "decision": "allowForSession", "by": "alice", "reason": null,
            }))
            .unwrap();

        let approval = tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("控制面回执应立即唤醒")
            .unwrap()
            .unwrap()
            .expect("allowForSession 应放行");
        assert_eq!(approval["approvalId"], "ap-wake");
        assert_eq!(approval["decision"], "allowForSession");
    }

    /// 补查失败（guard 暂不可达）不误伤：维持等待，回执唤醒路径照常
    #[tokio::test]
    async fn get_resolution_failure_keeps_waiting_then_receipt_wakes_deny() {
        let tmp = tempfile::tempdir().unwrap();
        let (state, mut rx) = test_state(&tmp);
        insert_call(&state, "wt-rpc-err");
        let cancel = CancellationToken::new();
        let handle = spawn_approval_wait(&state, "wt-rpc-err", Some("s-1"), "ap-rpc-err", &cancel);

        let _ = recv_notification(&mut rx).await; // session/publish
        answer_guard_rpc(
            &state,
            &mut rx,
            "guard/getResolution",
            Err("guard unreachable: call timeout".into()),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(
            state.approvals.get("ap-rpc-err").is_some(),
            "查询失败不得移除 waiter"
        );
        assert!(!handle.is_finished(), "查询失败不得提前出链");

        let (_, sender) = state.approvals.remove("ap-rpc-err").unwrap();
        sender
            .send(json!({
                "approvalId": "ap-rpc-err", "toolCallId": "wt-rpc-err",
                "decision": "deny", "by": "bob", "reason": null,
            }))
            .unwrap();
        let out = tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("回执应立即唤醒")
            .unwrap()
            .expect_err("deny 应拒绝");
        assert!(out.content.contains("拒绝"));
    }

    /// 无 sessionId 的项目级审批（未公开的设计文档 §7 第5条）：回落 notifyProject，
    /// 全程不出 session/publish 帧；补查照做（窗口与通知渠道无关）
    #[tokio::test]
    async fn project_level_approval_falls_back_to_notify_project() {
        let tmp = tempfile::tempdir().unwrap();
        let (state, mut rx) = test_state(&tmp);
        insert_call(&state, "wt-proj");
        let cancel = CancellationToken::new();
        let handle = spawn_approval_wait(&state, "wt-proj", None, "ap-proj", &cancel);

        let (method, params, frame) = recv_notification(&mut rx).await;
        assert_eq!(method, "workspace/notifyProject");
        assert_eq!(frame.header.target.as_deref(), Some("#core-workspace"));
        assert_eq!(frame.header.source.as_deref(), Some("#water-tools"));
        assert_eq!(params["rootPath"], "E:\\root");
        assert_eq!(params["method"], "water/onApprovalRequested");
        assert_eq!(params["params"]["approvalId"], "ap-proj");
        assert!(
            params["params"].get("sessionId").is_none(),
            "项目级载荷不含 sessionId（现载荷原样）"
        );
        assert!(
            state.approvals.get("ap-proj").is_some(),
            "回落路径 waiter 同样先注册"
        );

        // 补查 found:false 维持等待后取消收尾；通道再无多余帧（无 session/publish）
        answer_guard_rpc(
            &state,
            &mut rx,
            "guard/getResolution",
            Ok(json!({ "found": false })),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!handle.is_finished());
        cancel.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .unwrap()
            .unwrap();
        assert!(
            rx.try_recv().is_err(),
            "不得出现 session/publish 或其他多余帧"
        );
    }
}
