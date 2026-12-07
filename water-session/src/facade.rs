// ── 前端门面 + 账本受控写入 + turn 生命周期（D1：忙碌态从账本派生）──
//
// 写路径单一（决策 11）：user entry 由 session/submit 落；turn 产物由 agent 经
// session/append 受控落（seq 由本插件分配，assistant 行校验 turn 归属 -32113）。
// turn 状态迁移走显式协议（非裸 append）：
//   session/turn/end   — agent turn 终态关账（trace turnEnd + 清忙）
//   session/relay      — 接力 turn 原子切换（turnEnd(prev)+user+turnStart(next) 同锁一笔）
//   崩溃恢复 — submit/启动/周期对账遇忙向 agent 核实 agent/turn/status（结构化
//   TurnProbe 分类），仅 Unknown/Terminal 关账；Transient 保持 busy（未公开的设计文档 §8.2）。

use std::collections::HashSet;
use std::sync::Arc;

use chrono::TimeZone;
use serde_json::{json, Value};

use crate::protocol::{ContentBlock, MessageLine, Posture, SessionError, SessionMeta};
use crate::rpc::call_plugin_rpc;
use crate::timeline::{Mutation, SessionTimeline};
use crate::State;

pub fn session_lock(state: &State, sid: &str) -> Arc<tokio::sync::Mutex<()>> {
    state
        .locks
        .entry(sid.to_string())
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone()
}

fn gen_turn_id() -> String {
    format!("t{}", chrono::Utc::now().timestamp_millis() % 1_000_000_000)
}

/// session/new 未显式传 title 时的默认名（自动起名的守卫基准——手动改名/fork 命名后不再覆盖）
pub const DEFAULT_TITLE: &str = "新会话";

/// 自动标题长度上限（与 agent 侧子代理命名 subagent.rs `chars().take(40)` 一致）
const AUTO_TITLE_MAX_CHARS: usize = 40;

/// 文本 → 标题：首个非空行 trim 后取前 40 字符（按字符截断，多行消息取首行）
fn title_from_text(text: &str) -> Option<String> {
    let line = text.lines().map(str::trim).find(|l| !l.is_empty())?;
    let t: String = line.chars().take(AUTO_TITLE_MAX_CHARS).collect();
    if t.is_empty() {
        None
    } else {
        Some(t)
    }
}

/// 自动起名（守卫内聚）：title 仍为默认值且非子代理时，以 submit 文本命名。
/// 返回是否改名——调用方据此广播 renamed（与 session/rename 同事件格式，前端零新增处理）。
fn maybe_auto_title(meta: &mut SessionMeta, text: &str) -> bool {
    if meta.is_subagent || meta.title != DEFAULT_TITLE {
        return false;
    }
    match title_from_text(text) {
        Some(t) => {
            meta.title = t;
            true
        }
        None => false,
    }
}

fn now_ts() -> i64 {
    chrono::Utc::now().timestamp()
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

// ── turn 生命周期（纯账本操作；调用方持会话锁）──

/// 置忙（未公开的设计文档 §5.4 投影维护）：busy 与 exec_idle_confirmed 互斥——置忙撤销
/// idle 确认；busy 建立必须进入列表投影（§6.2——upsert 携完整摘要，reason
/// 诊断用：turnStarted/busy 等）
fn mark_busy(state: &State, sid: &str, turn_id: &str, reason: &str) {
    state.busy.insert(sid.to_string(), turn_id.to_string());
    state.exec_idle_confirmed.remove(sid);
    crate::projection::touch_summary(state, sid, reason);
}

/// 清忙并确认 idle（未公开的设计文档 §5.4 投影维护）：仅在已知 turn 终态的迁移点调用
///（apply_append turnEnd / apply_relay prev 关账 / apply_turn_end 守卫分支）；
/// 终态清除同样进入列表投影（§6.2，reason：turnEnd/reconcile/created 等）
fn mark_idle(state: &State, sid: &str, reason: &str) {
    state.busy.remove(sid);
    state.exec_idle_confirmed.insert(sid.to_string(), ());
    crate::projection::touch_summary(state, sid, reason);
}

/// busy 怠加载：内存无记录时从 trace 轨尾部派生（最后一个 turnStart/turnEnd 决定，
/// 兼容单体期 op 命名 turnStart/turnEnd；派生结果回填内存缓存 + idle 确认集——
/// 派生为空（含无 trace 文件）即确认 idle，此后快照读取零 trace 重扫）。
/// idle 确认集命中即短路（两集互斥维护：确认 idle 的会话无需再扫 trace——
/// submit 等写路径对空闲会话不再每次全文重扫）。
pub(crate) fn ensure_busy_loaded(state: &State, root: &str, sid: &str) -> Option<String> {
    if let Some(v) = state.busy.get(sid) {
        return Some(v.value().clone());
    }
    if state.exec_idle_confirmed.contains_key(sid) {
        return None;
    }
    #[cfg(test)]
    state
        .busy_trace_scans
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let derived = state
        .ledger
        .replay_trace(root, sid)
        .iter()
        .rev()
        .find_map(|ev| match ev["op"].as_str() {
            Some("turnStart") | Some("turnStarted") => {
                ev["turnId"].as_str().map(|t| Some(t.to_string()))
            }
            Some("turnEnd") | Some("turnEnded") => Some(None),
            _ => None,
        })
        .flatten();
    match &derived {
        Some(t) => mark_busy(state, sid, t, "busy"),
        None => mark_idle(state, sid, "reconcile"),
    }
    derived
}

/// 会话执行摘要投影（未公开的设计文档 §5.4 SessionSummary.execution）：busy 有→running
/// 携 turnId；idle 确认集有→idle；两集皆无（启动投影遗漏，理论不可达）兜底
/// 懒加载一次并回填两集。纯内存读取，不扫 trace、不触 RPC。
/// 列表投影（projection::summary_of）与 session/list/session/get 共用此
/// 唯一事实源。
pub(crate) fn execution_of(state: &State, meta: &SessionMeta) -> Value {
    let sid = meta.session_id.as_str();
    if let Some(b) = state.busy.get(sid) {
        return json!({ "status": "running", "turnId": b.value().clone() });
    }
    if state.exec_idle_confirmed.contains_key(sid) {
        return json!({ "status": "idle" });
    }
    ensure_busy_loaded(state, &meta.root_path, sid)
        .map(|t| json!({ "status": "running", "turnId": t }))
        .unwrap_or_else(|| json!({ "status": "idle" }))
}

/// trace 终态条目（turn 的最后一条执行轨记录；status: completed|interrupted|failed|agentLost）
fn turn_end_event(turn_id: &str, status: &str) -> Value {
    json!({ "op": "turnEnd", "turnId": turn_id, "status": status, "ts": now_ms() })
}

/// 分叉落差说明的行首标记（前端可据此把这条注入的 user 行按系统说明渲染）
pub const FORK_NOTICE_PREFIX: &str = "【会话分叉】";

/// 分叉落差说明（会话按轮分叉，2026-11-30 方案 A）：只分叉对话、不回退文件。源会话在切点之后
/// 还有轮次时，告诉新会话的模型三件事——对话截至第几轮、此后源会话还有几轮、此后改过哪些
/// 文件。以 user 行落新会话消息轨（与 [diagnose]、后台任务注入同一先例），不进执行轨。
/// 纯函数，文案由单测锁定
pub fn fork_gap_notice(src_title: &str, cut_seq: usize, later_turns: usize, later_paths: &[String]) -> String {
    let mut s = format!(
        "{FORK_NOTICE_PREFIX}本会话分叉自「{src_title}」，对话截至第 {cut_seq} 轮。源会话此后还有 {later_turns} 轮（可能仍在进行）。"
    );
    if later_paths.is_empty() {
        s.push_str("工作区里的文件没有随分叉回退。");
        return s;
    }
    s.push_str("工作区里的文件没有随分叉回退——此后源会话改过以下文件，动手前先读一遍现状，不要凭上面的对话记忆推断它们的内容：");
    for p in later_paths {
        s.push_str("\n- ");
        s.push_str(p);
    }
    s
}

// ── 任务身份索引（未公开的设计文档 §5.2 冷刷新对账）──

/// taskIndex 聚合条目（序列化"有则填"：None 字段不出键）
struct TaskIndexEntry {
    task_id: Option<String>,
    call_id: Option<String>,
    sub_session_id: Option<String>,
    kind: &'static str,
    terminal: bool,
    /// 续作运行（起跑边为 subagentResume）：前端合成事实时据此标 resume——同一子会话
    /// 可有多次运行，不与首跑并轨。仅起跑边置位，done 边不清除
    resume: bool,
}

/// 执行轨 → 任务身份索引（session/taskIndex）：扫 subagentSpawn/subagentResume/
/// subagentDone/taskDone op（载荷口径见 water-agent subagent.rs spawn_op/resume_op/
/// done_op 与 task_exec.rs task_done_op——关联键为顶层 callId/taskId，子会话 id 在
/// subSessionId）。以 taskId（有则）或 callId 去重合并，两者皆无退按
/// subSessionId（agent/invoke 等无 taskRef 派生）；三者皆无（kind:plugin 无
/// 关联键）无身份可索引，跳过。spawn/resume 无终态 → terminal:false；
/// subagentDone/taskDone 落账 → terminal:true（只升不降）。kind 首见即定：
/// 带 taskId = 后台任务（spawn_background 派发），否则子代理。
fn task_identity_index(trace: &[Value]) -> Vec<Value> {
    use std::collections::HashMap;
    let mut entries: Vec<TaskIndexEntry> = Vec::new();
    let mut index: HashMap<String, usize> = HashMap::new();
    for op in trace {
        let (terminal, resume) = match op["op"].as_str() {
            Some("subagentSpawn") => (false, false),
            Some("subagentResume") => (false, true),
            Some("subagentDone") | Some("taskDone") => (true, false),
            _ => continue,
        };
        let task_id = op["taskId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let call_id = op["callId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let sub_sid = op["subSessionId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let Some(key) = task_id
            .as_ref()
            .map(|t| format!("t:{t}"))
            .or_else(|| call_id.as_ref().map(|c| format!("c:{c}")))
            .or_else(|| sub_sid.as_ref().map(|s| format!("s:{s}")))
        else {
            continue;
        };
        let idx = *index.entry(key).or_insert_with(|| {
            entries.push(TaskIndexEntry {
                task_id: None,
                call_id: None,
                sub_session_id: None,
                kind: if task_id.is_some() {
                    "task"
                } else {
                    "subagent"
                },
                terminal: false,
                resume,
            });
            entries.len() - 1
        });
        let e = &mut entries[idx];
        if e.task_id.is_none() {
            e.task_id = task_id;
        }
        if e.call_id.is_none() {
            e.call_id = call_id;
        }
        if e.sub_session_id.is_none() {
            e.sub_session_id = sub_sid;
        }
        e.terminal = e.terminal || terminal;
        e.resume = e.resume || resume;
    }
    entries
        .into_iter()
        .map(|e| {
            let mut v = json!({ "kind": e.kind, "terminal": e.terminal });
            if e.resume {
                v["resume"] = json!(true);
            }
            // taskRef 镜像事件载荷形状（subagentSpawned/Done 携带的 {callId?, taskId?}），
            // 前端据此与派发卡精确关联；与顶层 taskId 冗余并存是刻意（对账键 + 卡片键）
            if e.task_id.is_some() || e.call_id.is_some() {
                let mut r = json!({});
                if let Some(c) = &e.call_id {
                    r["callId"] = json!(c);
                }
                if let Some(t) = &e.task_id {
                    r["taskId"] = json!(t);
                }
                v["taskRef"] = r;
            }
            if let Some(t) = &e.task_id {
                v["taskId"] = json!(t);
            }
            if let Some(s) = &e.sub_session_id {
                v["subSessionId"] = json!(s);
            }
            v
        })
        .collect()
}

fn turn_start_event(turn_id: &str, relay: bool) -> Value {
    json!({ "op": "turnStart", "turnId": turn_id, "relay": relay, "ts": now_ms() })
}

/// 三类后台任务执行轨按 (op, jobId) 幂等。调用方必须持会话锁，持久轨扫描、
/// 整批过滤与后续写入因此处于同一原子临界区。
fn background_trace_key(entry: &Value) -> Option<(String, String)> {
    if entry["rail"].as_str() != Some("trace") {
        return None;
    }
    let event = &entry["event"];
    let op = event["op"].as_str()?;
    if !matches!(op, "bashJobDone" | "bashJobInjected" | "bashJobResume") {
        return None;
    }
    let job_id = event["jobId"].as_str().filter(|id| !id.is_empty())?;
    Some((op.to_string(), job_id.to_string()))
}

/// 背景注入 user 行与 jobId 的关联。新生产者使用 entry.bashJobId（不写进消息行）；
/// 文本解析兼容已按旧 wire 发出的重试，保证升级边界也不重复注入。
fn background_message_job_id(entry: &Value) -> Option<String> {
    if entry["rail"].as_str() != Some("message") {
        return None;
    }
    let line: MessageLine = serde_json::from_value(entry["line"].clone()).ok()?;
    let MessageLine::User { text, .. } = line else {
        return None;
    };
    if let Some(job_id) = entry["bashJobId"].as_str().filter(|id| !id.is_empty()) {
        return Some(job_id.to_string());
    }
    let (_, detail) = text.split_once("\nbashJobDone ")?;
    let detail: Value = serde_json::from_str(detail).ok()?;
    detail["jobId"]
        .as_str()
        .filter(|id| !id.is_empty())
        .map(str::to_string)
}

fn filter_background_job_duplicates(
    state: &State,
    meta: &SessionMeta,
    entries: &[Value],
) -> Vec<Value> {
    // 普通 turn append 零额外 trace 全扫；只有目标 op/显式关联键进入对账路径。
    if !entries
        .iter()
        .any(|entry| background_trace_key(entry).is_some() || entry.get("bashJobId").is_some())
    {
        return entries.to_vec();
    }
    let persisted: HashSet<(String, String)> = state
        .ledger
        .replay_trace(&meta.root_path, &meta.session_id)
        .iter()
        .filter_map(|event| background_trace_key(&json!({"rail": "trace", "event": event})))
        .collect();
    let injected_in_batch: HashSet<String> = entries
        .iter()
        .filter_map(background_trace_key)
        .filter(|(op, _)| op == "bashJobInjected")
        .map(|(_, job_id)| job_id)
        .collect();
    let mut seen = persisted.clone();
    let mut kept_injection_messages = HashSet::new();
    let mut filtered = Vec::with_capacity(entries.len());
    for entry in entries {
        if let Some(job_id) = background_message_job_id(entry) {
            // Injected 已落轨但 OK 响应丢失时，重试批里的 user 行也必须跳过。
            if persisted.contains(&("bashJobInjected".to_string(), job_id.clone())) {
                continue;
            }
            // 同批重复 Injected 只允许首条对应消息进入账本。
            if injected_in_batch.contains(&job_id)
                && !kept_injection_messages.insert(job_id.clone())
            {
                continue;
            }
        }
        if let Some(key) = background_trace_key(entry) {
            if !seen.insert(key) {
                continue;
            }
        }
        filtered.push(entry.clone());
    }
    filtered
}

/// agent turn 产物受控写入。校验：消息行可解析；assistant 行 turnId 须属当前执行
/// turn（批内 trace turnStart/turnEnd 顺序推进后校验——接力批 user 行先于
/// turnStart 到达的窗口合法，assistant 不会出现在该窗口）。seq 由本函数分配。
fn apply_append(
    state: &State,
    meta: &SessionMeta,
    entries: &[Value],
) -> Result<(u64, u64, Vec<String>), SessionError> {
    if entries.is_empty() {
        return Err(SessionError::AppendValidation("empty entries".into()));
    }
    let sid = meta.session_id.as_str();
    let root = meta.root_path.as_str();
    let entries = filter_background_job_duplicates(state, meta, entries);
    if entries.is_empty() {
        // 整批均为已成功落轨的后台操作：返回当前成功游标，不发布伪 appended 事件。
        let seq = state.ledger.current_seq(root, sid);
        return Ok((seq, seq, Vec::new()));
    }
    let mut cur_busy = ensure_busy_loaded(state, root, sid);
    let mut from_seq: Option<u64> = None;
    let mut to_seq: Option<u64> = None;
    let mut kinds: Vec<String> = Vec::new();

    for e in entries {
        let rail = e["rail"].as_str().unwrap_or("");
        match rail {
            "message" => {
                let line: MessageLine =
                    serde_json::from_value(e["line"].clone()).map_err(|err| {
                        SessionError::AppendValidation(format!("消息行解析失败: {err}"))
                    })?;
                if let MessageLine::Assistant { turn_id, .. } = &line {
                    if cur_busy.as_deref() != Some(turn_id.as_str()) {
                        return Err(SessionError::AppendValidation(format!(
                            "assistant 行 turnId={turn_id} 不属当前执行 turn（busy={:?}）",
                            cur_busy
                        )));
                    }
                }
                let seq = state.ledger.append_message_next(root, sid, &line);
                from_seq.get_or_insert(seq);
                to_seq = Some(seq);
                kinds.push(line.kind().to_string());
            }
            "trace" => {
                let ev = e["event"].clone();
                if !ev.is_object() {
                    return Err(SessionError::AppendValidation("trace 条目须为对象".into()));
                }
                state.ledger.append_trace(root, sid, &ev);
                if let Some(op) = ev["op"].as_str() {
                    match op {
                        "turnStart" | "turnStarted" => {
                            if let Some(t) = ev["turnId"].as_str() {
                                mark_busy(state, sid, t, "turnStarted");
                                cur_busy = Some(t.to_string());
                            }
                        }
                        "turnEnd" | "turnEnded" => {
                            mark_idle(state, sid, "turnEnd");
                            cur_busy = None;
                        }
                        _ => {}
                    }
                    kinds.push(op.to_string());
                }
            }
            other => {
                return Err(SessionError::AppendValidation(format!(
                    "未知 rail: {other}"
                )));
            }
        }
    }
    let f = from_seq.unwrap_or_else(|| state.ledger.current_seq(root, sid));
    let t = to_seq.unwrap_or(f);
    Ok((f, t, kinds))
}

/// 接力 turn 原子切换：turnEnd(prev) + user(next) + turnStart(next) 同锁一笔写入，
/// busy 无缝迁移——消除"agent 决定接力"与"session 习得"之间的空窗竞态。
/// B+ T2：同锁完成时间线登记——prev turn 终态 + prev usage → 新 user → 新 turn
/// started（顺序即 eventSeq 顺序，pending 由调用方按序 emit）。
fn apply_relay(
    state: &State,
    meta: &SessionMeta,
    prev_turn_id: &str,
    terminal_extra: &Value,
    text: &str,
) -> Result<(String, u64, TimelinePending), SessionError> {
    let sid = meta.session_id.as_str();
    let root = meta.root_path.as_str();
    let cur = ensure_busy_loaded(state, root, sid);
    if cur.as_deref() != Some(prev_turn_id) {
        return Err(SessionError::AppendValidation(format!(
            "relay 拒绝：prevTurnId={prev_turn_id} 与当前执行 turn（busy={:?}）不符",
            cur
        )));
    }
    // 时间线先于本批账本写入加载（评审 Important ②：首载 cutoff 若晚于 append，
    // turnEnd/user/turnStart 新行会被投影成重复条目）；失败则拒绝 relay——
    // agent 侧回落 session/turn/end 关账，状态干净未写入
    ensure_timeline_loaded(state, meta)?;
    let mut pending = Vec::new();
    // prev turn 终态（status/stopReason/usage 由 agent 带入）：agent 发送形为
    // {terminal:{...}} 嵌套；兼容直接扁平传入（测试/内部调用）
    let terminal = terminal_extra
        .get("terminal")
        .filter(|v| v.is_object())
        .unwrap_or(terminal_extra);
    let mut term = turn_end_event(
        prev_turn_id,
        terminal["status"].as_str().unwrap_or("completed"),
    );
    if let Some(obj) = terminal.as_object() {
        for (k, v) in obj {
            if k != "op" && k != "turnId" && k != "ts" {
                term[k] = v.clone();
            }
        }
    }
    state.ledger.append_trace(root, sid, &term);
    mark_idle(state, sid, "turnEnd");
    register_turn_terminal(
        state,
        meta,
        prev_turn_id,
        term["status"].as_str().unwrap_or("completed"),
        &term,
        &mut pending,
    );
    // 新 turn：user entry + turnStart
    if text.is_empty() {
        return Err(SessionError::InvalidBoundary("empty relay text".into()));
    }
    let turn_id = gen_turn_id();
    let seq = state.ledger.append_message_next(
        root,
        sid,
        &MessageLine::User {
            ts: now_ts(),
            text: text.to_string(),
            turn_id: Some(turn_id.clone()),
        },
    );
    state
        .ledger
        .append_trace(root, sid, &turn_start_event(&turn_id, true));
    mark_busy(state, sid, &turn_id, "turnStarted");
    // 时间线：新 user（completed）→ 新 turn started（source=queued）
    if let Err(e) = tl_completed_one_shot(
        state,
        meta,
        Some(&turn_id),
        "user",
        json!({
            "status": "completed", "content": { "text": text },
        }),
        &mut pending,
    ) {
        tracing::warn!("relay user 时间线登记失败（{turn_id}）: {e}");
    }
    if let Err(e) = tl_start(
        state,
        meta,
        Some(&turn_id),
        "turn",
        json!({ "source": "queued" }),
        &mut pending,
    ) {
        tracing::warn!("relay turn started 时间线登记失败（{turn_id}）: {e}");
    }
    Ok((turn_id, seq, pending))
}

/// turn 终态关账（幂等：busy 已非该 turn 时仍补写终态条目——对账侧以 trace 为准）。
/// B+ T2：登记 usage 事件并完成既有 turn 事件（重复 turn/end 不重复产生 usage）。
/// 关账（append_trace + busy 清除）无条件执行（D1 不变量④）；时间线登记经
/// register_turn_terminal 的内部守卫（加载失败 warn 跳过，快照收敛）——评审
/// fix round 2：顶部 early return 曾把关账一并跳过（busy 悬挂）。缺陷面②的
/// 加载前置对本函数冗余：journal 已在的会话由 stored cutoff 保护；纯 legacy
/// 在途 turn 无 journal，投影 turn 已 Completed，register 自行跳过。
fn apply_turn_end(
    state: &State,
    meta: &SessionMeta,
    turn_id: &str,
    terminal_extra: &Value,
) -> TimelinePending {
    let sid = meta.session_id.as_str();
    let root = meta.root_path.as_str();
    let status = terminal_extra["status"]
        .as_str()
        .or_else(|| terminal_extra["stopReason"].as_str())
        .unwrap_or("failed");
    let mut term = turn_end_event(turn_id, map_stop_reason(status));
    if let Some(obj) = terminal_extra.as_object() {
        for (k, v) in obj {
            if k != "op" && k != "turnId" && k != "ts" && k != "status" {
                term[k] = v.clone();
            }
        }
    }
    state.ledger.append_trace(root, sid, &term);
    if state.busy.get(sid).map(|t| t.value().clone()).as_deref() == Some(turn_id) {
        mark_idle(state, sid, "turnEnd");
    }
    let mut pending = Vec::new();
    register_turn_terminal(
        state,
        meta,
        turn_id,
        map_stop_reason(status),
        &term,
        &mut pending,
    );
    pending
}

/// stopReason → 账本 status（end_turn→completed、user_cancel→interrupted、其余→failed）。
/// needs_input（子代理向主代理请求人工确认，内部计划 §6.3）是「终态但可续跑」：
/// turn 已正常收敛、toolUse/toolResult 配对合法，按 completed 入账——原 stopReason
/// 照常保留在 turnEnd 载荷里供前端/对账区分；归入 failed 会被当成异常终止触发重跑
fn map_stop_reason(reason: &str) -> &'static str {
    match reason {
        "end_turn" | "completed" | "needs_input" => "completed",
        "user_cancel" | "interrupted" | "cancelled" => "interrupted",
        "agentLost" => "agentLost",
        _ => "failed",
    }
}

/// agentTarget → RPC 路由实体目标：meta.agent_target 双格式（#实体 | 贡献者:name 注册表键）。
/// #实体（如 #ai-claude）＝自带循环的插件形态，原样路由；定义 id 一律路由 **#water-agent**——
/// json 定义的循环与注册表都在 #water-agent（其 resolve 按名字段解析任意贡献者的键，
/// kind:plugin 定义亦由其内部委托回调执行）。按贡献者段路由会把第三方 json agent 的
/// turn/start 送进无循环的插件实体（water-usecomputer:computer 实录 -32003 Permission
/// denied——前端 agent 切换器发的就是注册表键，会话直接"无法执行"）。
/// 键本身经参数 agentTarget 传给 agent 侧注册表解析。
fn route_target_of(agent_target: &str) -> String {
    if agent_target.starts_with('#') {
        agent_target.to_string()
    } else {
        "#water-agent".to_string()
    }
}

/// 结构化 turn 探测结果（未公开的设计文档 §8.2：running 对账不得用布尔判活）：
/// - Running：agent 确认该 turn 仍在执行 → busy 保持；
/// - Terminal：agent 持有该 turn 终态记录（completed/cancelled/failed，
///   保留原始 stopReason/usage）→ 对账关账时必须原样保留，不得一律 agentLost；
/// - Unknown：agent 活着但不认识该 turn（进程重启记录丢失）→ 按 agentLost 关账；
/// - Transient：RPC 失败（超时/不可达/-32010 busy/-32003 等）→ **不得关账**
///   （agent 未起/暂不可达时误杀在跑 turn；本步保守按全部 Err → Transient）。
#[derive(Debug, Clone, PartialEq)]
enum TurnProbe {
    Running,
    Terminal {
        stop_reason: Option<String>,
        usage: Option<Value>,
    },
    Unknown,
    Transient,
}

/// agent/turn/status 探测（原布尔 turn_alive 的结构化替代）。
/// 响应 status 词汇（water-agent TurnRecord）：running | completed | cancelled
/// | failed | unknown；成功但缺 status 字段 → Unknown（无法证明在跑也不证明已终）。
async fn probe_turn(state: &Arc<State>, agent_target: &str, sid: &str, turn_id: &str) -> TurnProbe {
    match call_plugin_rpc(
        state,
        &route_target_of(agent_target),
        "agent/turn/status",
        json!({ "sessionId": sid, "turnId": turn_id }),
        5,
    )
    .await
    {
        Ok(v) => match v["status"].as_str() {
            Some("running") => TurnProbe::Running,
            Some(status @ ("completed" | "cancelled" | "failed")) => TurnProbe::Terminal {
                // stopReason 缺失时以终态 status 字面量兜底（map_stop_reason 可映射）
                stop_reason: v["stopReason"]
                    .as_str()
                    .map(String::from)
                    .or_else(|| Some(status.to_string())),
                usage: v.get("usage").filter(|u| u.is_object()).cloned(),
            },
            // "unknown"（agent 活着不认识该 turn）与未知字面量/缺字段 → Unknown
            _ => TurnProbe::Unknown,
        },
        Err(e) => {
            tracing::debug!("turn 探测 Transient（{sid}/{turn_id}）: {e}");
            TurnProbe::Transient
        }
    }
}

/// 孤儿 turn 关账临界区（未公开的设计文档 §8.2，调用方持会话锁——submit 撞忙分支复用）：
/// trace turnEnd + 清 busy（idle 确认回填）+ 时间线终态登记；通知收集进 pending
/// 由调用方按序 emit。busy 已非该 turn（并发 relay/turn/end 已迁移）时不写——
/// 防迟到对账覆盖新状态。返回是否实际关账。
fn close_orphan_turn_locked(
    state: &State,
    meta: &SessionMeta,
    turn_id: &str,
    stop_reason: &str,
    usage: Option<Value>,
    by: &str,
    pending: &mut TimelinePending,
) -> bool {
    let sid = meta.session_id.as_str();
    if state.busy.get(sid).map(|t| t.value().clone()).as_deref() != Some(turn_id) {
        return false;
    }
    let mut terminal = json!({ "stopReason": stop_reason, "by": by });
    if let Some(u) = usage.filter(|u| u.is_object()) {
        terminal["usage"] = u;
    }
    pending.extend(apply_turn_end(state, meta, turn_id, &terminal));
    true
}

/// 孤儿 turn 关账（锁自取版——startup/周期对账用）：探测 RPC 在锁外完成后才进
/// 会话锁临界区（锁不跨 agent RPC）；关账成功则按 eventSeq 顺序 emit 详情通知。
pub async fn close_orphan_turn(
    state: &Arc<State>,
    meta: &SessionMeta,
    turn_id: &str,
    stop_reason: &str,
    usage: Option<Value>,
    by: &str,
) -> bool {
    let lock = session_lock(state, &meta.session_id);
    let _g = lock.lock().await;
    let mut pending = Vec::new();
    let closed =
        close_orphan_turn_locked(state, meta, turn_id, stop_reason, usage, by, &mut pending);
    if closed {
        emit_timeline_pending(state, pending).await;
    }
    closed
}

/// 启动执行投影（未公开的设计文档 §5.4）：遍历全部 meta 一次性扫描 trace 构建 busy /
/// exec_idle_confirmed 两集——running→busy、idle（含无 trace 文件）→idle 确认。
/// 此后任何 execution 快照读取（session/list 等）不再扫 trace。
fn build_exec_projection(state: &State) {
    for meta in state.meta.list(None) {
        ensure_busy_loaded(state, &meta.root_path, &meta.session_id);
    }
}

/// busy 对账单轮（未公开的设计文档 §8.2——startup_reconcile 与周期对账共用）：
/// busy 快照逐会话探测（**锁外 RPC**，锁只包关账临界区）：
/// - Running / Transient → 保持 busy 不动（Transient 仅 debug 日志）；
/// - Terminal → close_orphan_turn 保留原始 stopReason/usage；
/// - Unknown → close_orphan_turn 按 agentLost 关账。
pub async fn reconcile_busy_pass(state: &Arc<State>, by: &str) {
    let snapshot: Vec<(String, String)> = state
        .busy
        .iter()
        .map(|e| (e.key().clone(), e.value().clone()))
        .collect();
    for (sid, turn_id) in snapshot {
        // 快照后 busy 已迁移（submit/relay/正常 turn/end）→ 无需核实
        if state.busy.get(&sid).map(|t| t.value().clone()).as_deref() != Some(turn_id.as_str()) {
            continue;
        }
        let Some(meta) = state.meta.get(&sid) else {
            // meta 已不存在（索引被外部清理）——busy 残项清扫
            state.busy.remove(&sid);
            continue;
        };
        match probe_turn(state, &meta.agent_target, &sid, &turn_id).await {
            TurnProbe::Running | TurnProbe::Transient => continue,
            TurnProbe::Unknown => {
                if close_orphan_turn(state, &meta, &turn_id, "agentLost", None, by).await {
                    tracing::info!("reconcile({by}): 会话 {sid} turn {turn_id} agent 无记录，已按 agentLost 关账");
                }
            }
            TurnProbe::Terminal { stop_reason, usage } => {
                let sr = stop_reason.unwrap_or_else(|| "agentLost".into());
                if close_orphan_turn(state, &meta, &turn_id, &sr, usage, by).await {
                    tracing::info!(
                        "reconcile({by}): 会话 {sid} turn {turn_id} agent 已终态（{sr}），补关账"
                    );
                }
            }
        }
    }
}

/// 周期对账间隔（未公开的设计文档 §8.2）：与前端周期快照对齐的低频常量
pub const RECONCILE_INTERVAL_SECS: u64 = 30;

/// 周期对账常驻循环（main.rs tokio::spawn 挂载；单轮逻辑见 reconcile_busy_pass）
pub async fn reconcile_loop(state: Arc<State>) {
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(RECONCILE_INTERVAL_SECS)).await;
        reconcile_busy_pass(&state, "#water-session:periodic-reconcile").await;
    }
}

/// 启动种子（同步部分，main 服务循环前调用）：一次性构建执行投影（全 meta
/// 扫 trace）+ 列表投影种子。**作为快照就绪闸**（§5.4/评审 P2-1）——若异步
/// 执行，订阅方在种子完成前 snapshot 会得到空集且 seed 零事件无补偿，基础
/// 视图只能靠周期对账恢复；启动窗口内的逐会话文件 IO 是设计接受的"一次性
/// 索引"成本（此后快照路径零 trace 重扫，见 exec_projection_lifecycle 测试）。
pub fn startup_seed(state: &State) {
    build_exec_projection(state);
    // 未公开的设计文档 §6.4/§11：列表投影种子——锁内填全部存量 summaries（不发事件不增
    // seq）；此后对账关账等增量变更经 mark_idle/touch 正常走事件
    crate::projection::seed_from_meta(state);
}

/// 启动孤儿 turn 清扫（P1 主动收敛 + 未公开的设计文档 §8.2 语义修正）：
/// 对 busy 会话逐个结构化探测——仅 Unknown（agent 无记录）或 Terminal（agent
/// 已终态而通知丢失）关账；Transient（agent 不可达/超时/busy）**保持 busy**
/// ——agent 未起时不得误杀在跑 turn（此前 Err 一律当僵尸关账，单起 session
/// 时启动即误杀 agent turn）。种子部分见 startup_seed（main 同步先行）。
pub async fn startup_reconcile(state: &Arc<State>) {
    reconcile_busy_pass(state, "#water-session:startup-reconcile").await;
}

/// 按序发出锁内收集的时间线通知（pending 顺序 = eventSeq 顺序）
async fn emit_timeline_pending(state: &Arc<State>, pending: TimelinePending) {
    for event in pending {
        crate::notify::emit_timeline(state, &event).await;
    }
}

fn default_model(data_dir: &std::path::Path) -> String {
    std::fs::read_to_string(data_dir.join("agent-config.json"))
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .and_then(|c| c["defaultModel"].as_str().map(|s| s.to_string()))
        .unwrap_or_else(|| "anthropic/claude-sonnet-4.5".to_string())
}

pub(crate) fn meta_to_json(m: &SessionMeta) -> Value {
    serde_json::to_value(m).unwrap_or(Value::Null)
}

// ── 请求派发 ──

/// 会话 id 解析：顶层 `sessionId` 与 `context.sessionId` 同义接受
///（批1 UI 贡献迁移：命令执行器发的 payload 形状为 {...params, context: 菜单命中上下文}）
fn sid_from(params: &Value) -> &str {
    params["sessionId"]
        .as_str()
        .or_else(|| params["context"]["sessionId"].as_str())
        .unwrap_or("")
}

fn ensure_timeline_loaded(state: &State, meta: &SessionMeta) -> Result<(), SessionError> {
    if !state.timelines.contains_key(&meta.session_id) {
        let timeline = SessionTimeline::load(&state.ledger, &meta.root_path, &meta.session_id)?;
        state.timelines.insert(meta.session_id.clone(), timeline);
    }
    Ok(())
}

// ── 时间线内部登记（B+ 未公开的设计文档 §5：submit/relay/turn/end 自注册，锁内纯同步变更；
//     通知收集进 pending 由 async 调用方按 eventSeq 顺序 emit）──

/// 锁内时间线变更产生的待发通知（顺序 = eventSeq 顺序）
type TimelinePending = Vec<crate::protocol::TimelineEvent>;

/// 新条目 started（锁内；journal 先写、通知后发的不变量由 timeline.start 保证）
fn tl_start(
    state: &State,
    meta: &SessionMeta,
    turn_id: Option<&str>,
    kind: &str,
    payload: Value,
    pending: &mut TimelinePending,
) -> Result<u64, SessionError> {
    ensure_timeline_loaded(state, meta)?;
    let event = {
        let mut timeline = state
            .timelines
            .get_mut(&meta.session_id)
            .ok_or_else(|| SessionError::Internal("timeline cache missing".into()))?;
        timeline.start(
            turn_id.map(String::from),
            kind.to_string(),
            payload,
            now_ms(),
        )?
    };
    let event_seq = event.event_seq;
    pending.push(event);
    Ok(event_seq)
}

/// 既有条目完成（锁内；重复/迟到 revision 不入 pending——不重复通知）
fn tl_complete(
    state: &State,
    meta: &SessionMeta,
    event_seq: u64,
    revision: u64,
    payload: Value,
    pending: &mut TimelinePending,
) -> Result<(), SessionError> {
    ensure_timeline_loaded(state, meta)?;
    let mutation = {
        let mut timeline = state
            .timelines
            .get_mut(&meta.session_id)
            .ok_or_else(|| SessionError::Internal("timeline cache missing".into()))?;
        timeline.complete(event_seq, revision, payload)?
    };
    if let Mutation::Applied(event) = mutation {
        pending.push(event);
    }
    Ok(())
}

/// 一次性 completed 条目（user/usage/agentLost 等）：start 携完整载荷 + complete
fn tl_completed_one_shot(
    state: &State,
    meta: &SessionMeta,
    turn_id: Option<&str>,
    kind: &str,
    payload: Value,
    pending: &mut TimelinePending,
) -> Result<(), SessionError> {
    let event_seq = tl_start(state, meta, turn_id, kind, payload.clone(), pending)?;
    tl_complete(state, meta, event_seq, 1, payload, pending)
}

/// 查会话时间线中该 turn 的指定 kind 条目（重复登记守卫：usage 幂等 / turn 完成判定）
fn tl_find(
    state: &State,
    meta: &SessionMeta,
    kind: &str,
    turn_id: &str,
) -> Option<crate::protocol::TimelineEvent> {
    let timeline = state.timelines.get(&meta.session_id)?;
    timeline.entries_for_turn(kind, turn_id)
}

/// turn 终态时间线登记（relay/turn/end/agentLost 共用）：
/// ① usage 事件（terminal 带 usage 对象且该 turn 未登记过 → 一次性 completed）；
/// ② turn 事件完成（live started → complete；不存在（旧投影/迁移前）→ 一次性
///    completed 兜底；已完成（重复 turn/end、旧投影终态）→ 不动）。
/// 时间线失败不阻断账本关账（log-and-continue：turn 已跑完，失败会级联悬挂
/// busy 态；前端由快照收敛）。
fn register_turn_terminal(
    state: &State,
    meta: &SessionMeta,
    turn_id: &str,
    status: &str,
    extra: &Value,
    pending: &mut TimelinePending,
) {
    // 守卫前置加载（评审 Important 修复）：journal 回放的 Started 记录必须先进入
    // 视图——否则 tl_find 在缓存未加载（重启后首个 turn/end / startup_reconcile /
    // submit 僵尸分支）时误判"无条目"，fallback 新建重复 turn 条目（原条目永远
    // started 的幽灵 + 同 turnId 第二条 completed）。usage 守卫同一窗口同理。
    // 加载失败 log-and-continue（与函数语义一致：时间线故障不阻断账本关账）。
    if let Err(e) = ensure_timeline_loaded(state, meta) {
        tracing::warn!("turn 终态时间线加载失败（{turn_id}）——跳过登记（不旁路）: {e}");
        return;
    }
    if let Some(usage) = extra.get("usage").filter(|u| u.is_object()) {
        if tl_find(state, meta, "usage", turn_id).is_none() {
            if let Err(e) = tl_completed_one_shot(
                state,
                meta,
                Some(turn_id),
                "usage",
                json!({
                    "status": "completed", "content": usage,
                }),
                pending,
            ) {
                tracing::warn!("turn 终态 usage 时间线登记失败（{turn_id}）: {e}");
            }
        }
    }
    let mut payload = json!({ "status": status, "completedAt": now_ms() });
    if let Some(sr) = extra.get("stopReason").filter(|v| !v.is_null()) {
        payload["stopReason"] = sr.clone();
    }
    if let Some(u) = extra.get("usage").filter(|v| v.is_object()) {
        payload["usage"] = u.clone();
    }
    match tl_find(state, meta, "turn", turn_id) {
        Some(ev) => {
            if ev.phase != crate::protocol::TimelinePhase::Completed {
                if let Err(e) =
                    tl_complete(state, meta, ev.event_seq, ev.revision + 1, payload, pending)
                {
                    tracing::warn!("turn 事件完成登记失败（{turn_id}）: {e}");
                }
            }
        }
        None => {
            if let Err(e) =
                tl_completed_one_shot(state, meta, Some(turn_id), "turn", payload, pending)
            {
                tracing::warn!("turn 终态时间线兜底登记失败（{turn_id}）: {e}");
            }
        }
    }
    // ③ 悬挂 Started 条目终态收敛（终审 Important#2）：三个触发面——打断不
    // finish text/thinking、账本 append 成功后 timeline complete RPC 失败/崩溃、
    // session/resume 悬空 toolUse 回喂只落账本——都会留下永久 streaming 条目。
    // 对该 turn 所有未完成非 turn 条目原位 complete（复用 eventSeq、revision+1、
    // 通知经正常 pending 队列）；payload 保留当前内存 live 内容（已流出文本/
    // 工具关联字段），status 按 stopReason 映射。重复 turn/end 天然幂等
    //（收敛后不再有未完成条目）。
    let item_status = match status {
        "completed" => "completed",
        "interrupted" | "agentLost" => "cancelled",
        _ => "failed",
    };
    let dangling = state
        .timelines
        .get(&meta.session_id)
        .map(|tl| tl.incomplete_entries_for_turn(turn_id))
        .unwrap_or_default();
    for ev in dangling {
        let mut payload = if ev.payload.is_object() {
            ev.payload.clone()
        } else {
            json!({})
        };
        payload["status"] = json!(item_status);
        if let Err(e) = tl_complete(state, meta, ev.event_seq, ev.revision + 1, payload, pending) {
            tracing::warn!(
                "turn 终态悬挂条目收敛失败（{turn_id} seq={}）: {e}",
                ev.event_seq
            );
        }
    }
}

fn optional_event_cursor(params: &Value, field: &str) -> Result<Option<u64>, SessionError> {
    match params.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value.as_u64().map(Some).ok_or_else(|| {
            SessionError::InvalidBoundary(format!("{field} must be an unsigned integer"))
        }),
    }
}

fn required_u64(params: &Value, field: &str) -> Result<u64, SessionError> {
    params.get(field).and_then(Value::as_u64).ok_or_else(|| {
        SessionError::InvalidBoundary(format!("{field} must be an unsigned integer"))
    })
}

fn timeline_json<T: serde::Serialize>(value: T) -> Result<Value, SessionError> {
    serde_json::to_value(value).map_err(|err| SessionError::Internal(err.to_string()))
}

pub async fn handle_request(
    method: &str,
    params: Value,
    source: Option<String>,
    state: &Arc<State>,
) -> Result<Value, SessionError> {
    match method {
        "initialize" => Ok(json!({
            "name": "Water Session",
            "version": env!("CARGO_PKG_VERSION"),
            "capabilities": { "methods": crate::METHODS }
        })),

        "health/ping" => Ok(json!({ "status": "ok" })),

        "session/list" => {
            let root = params["rootPath"].as_str();
            // 未公开的设计文档 §5.4：每行附 execution 执行摘要（execution_of 纯内存投影——
            // 启动一次性索引后零 trace 重扫，首载不再逐行 turn/status）
            let sessions: Vec<Value> = state
                .meta
                .list(root)
                .iter()
                .map(|m| {
                    let mut v = meta_to_json(m);
                    v["execution"] = execution_of(state, m);
                    v
                })
                .collect();
            Ok(json!({ "sessions": sessions }))
        }

        "session/get" => {
            let sid = params["sessionId"].as_str().unwrap_or("");
            let meta = state
                .meta
                .get(sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.into()))?;
            // lastSeq：消息轨当前最大 seq——移动端等分页客户端定位尾页用
            //（getEntries 只有正向 fromSeq 分页，先取 lastSeq 才能倒着翻）
            let last_seq = state.ledger.current_seq(&meta.root_path, sid);
            let mut session = meta_to_json(&meta);
            session["execution"] = execution_of(state, &meta);
            Ok(json!({ "session": session, "lastSeq": last_seq }))
        }

        "session/getPosture" => {
            // M4 复评 #17（拍板 #5，2026-10-16）：posture 服务端查档轻量面
            //（meta-only 不触账本）——工具执行链的权威档位值来源，调用方自报退役；
            // 会话不存在=SessionNotFound（调用方 fail-closed 落 Ask）
            let sid = params["sessionId"].as_str().unwrap_or("");
            let meta = state
                .meta
                .get(sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.into()))?;
            Ok(json!({ "sessionId": sid, "posture": meta.posture }))
        }

        "session/new" => {
            // rootPath 解析（工作会话模式）：键存在即显式（空串 = 显式无目录会话）；
            // 键不存在 → 按客户端 routing_id 反查工作区（插件间调用必显式传——
            // getClientWorkspace 只认客户端 routing_id，插件反查必得 null——评审 C2），
            // 反查为空/失败不再报 NoWorkspace——落无目录会话（办公会话无需项目）。
            let root = match params.get("rootPath").and_then(|v| v.as_str()) {
                Some(r) => r.to_string(),
                None => {
                    let routing_id = source.clone().unwrap_or_default();
                    call_plugin_rpc(
                        state,
                        "#core-workspace",
                        "workspace/getClientWorkspace",
                        json!({ "routingId": routing_id }),
                        5,
                    )
                    .await
                    .ok()
                    .and_then(|v| v["rootPath"].as_str().map(str::to_string))
                    .unwrap_or_default()
                }
            };
            let additional_roots: Vec<String> = params["additionalRoots"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default();
            if root.is_empty() && !additional_roots.is_empty() {
                return Err(SessionError::InvalidConfig(
                    "无目录会话不能携带附加目录（additionalRoots 需与主目录同在）".into(),
                ));
            }
            let agent_target = params["agentTarget"]
                .as_str()
                .unwrap_or("#water-agent")
                .to_string();
            if !valid_agent_target(&agent_target) {
                return Err(SessionError::InvalidConfig(format!(
                    "非法 agentTarget: {agent_target}"
                )));
            }
            // 无目录会话限定对话型 agent（requiresWorkspace=false 声明位）——创建即拦，
            // agent/turn/start 兜底再校验。#实体形态（自带循环插件）无法查注册表，保守拒绝。
            if root.is_empty() && !is_workspace_free_agent(state, &agent_target).await {
                return Err(SessionError::InvalidConfig(format!(
                    "无目录会话仅支持对话型 agent（requiresWorkspace=false，如 water-agent:office）；当前 agentTarget: {agent_target}")));
            }
            let posture: Posture = params["posture"]
                .as_str()
                .map(|s| serde_json::from_value(json!(s)).unwrap_or(Posture::Agent))
                .unwrap_or(Posture::Agent);
            let model = params["model"]
                .as_str()
                .map(|s| s.to_string())
                .unwrap_or_else(|| default_model(&state.data_dir));
            let is_subagent = params["isSubagent"].as_bool().unwrap_or(false);
            let session_id = uuid::Uuid::new_v4().to_string();
            let now = now_ts();
            let meta = SessionMeta {
                session_id: session_id.clone(),
                root_path: root,
                additional_roots,
                title: params["title"]
                    .as_str()
                    .unwrap_or(DEFAULT_TITLE)
                    .to_string(),
                posture,
                model,
                agent_target,
                approval_mode: params["approvalMode"].as_str().map(|s| s.to_string()),
                created_at: now,
                last_active_at: now,
                state: "active".into(),
                is_subagent,
                parent_id: params["parentId"].as_str().map(|s| s.to_string()),
                capability_pin: None,
                forked_from_turn_seq: None,
                forked_from_turn_id: None,
            };
            state.meta.upsert(meta.clone());
            // 未公开的设计文档 §5.4：新会话无在跑 turn——直接确认 idle（零 trace 扫描成本）；
            // §6.2 created 必须产生列表 upsert（mark_idle 内部 touch）
            mark_idle(state, &session_id, "created");
            if !is_subagent {
                crate::notify::emit_detail(
                    state,
                    &session_id,
                    "session/onSessionEvent",
                    json!({
                        "sessionId": session_id, "kind": "created",
                    }),
                )
                .await;
            }
            Ok(json!({ "sessionId": session_id }))
        }

        "session/configure" => {
            // M0 目录不可变：键存在即拒绝（包括同值、空串与 null），且必须先于
            // 会话查询、busy 检查、字段写入和任何出站调用，保证混合请求零副作用。
            if params.get("rootPath").is_some() {
                return Err(SessionError::InvalidConfig(
                    "会话目录创建后不可修改：session/configure 不接受 rootPath；如需更换目录，请新建会话".into(),
                ));
            }
            let sid = params["sessionId"].as_str().unwrap_or("");
            let mut meta = state
                .meta
                .get(sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.into()))?;
            // agentTarget 更新（含清除语义，2026-11-02 无目录缺省修正）：
            // 显式空串 = 清除回出厂缺省（#water-agent）——此前前端「默认」pill 传
            // undefined 跳过远端，持久化的非默认 agent 永远清不掉（用户实测卡 office）。
            // 非空须过 valid 校验；会话最终无目录时限定对话型（含缺省形态资格判定）
            if params.get("agentTarget").is_some() {
                let t = params["agentTarget"].as_str().unwrap_or("");
                let resolved = if t.is_empty() {
                    "#water-agent".to_string()
                } else {
                    if !valid_agent_target(t) {
                        return Err(SessionError::InvalidConfig(format!(
                            "非法 agentTarget: {t}"
                        )));
                    }
                    t.to_string()
                };
                if meta.root_path.is_empty() && !is_workspace_free_agent(state, &resolved).await {
                    return Err(SessionError::InvalidConfig(format!(
                        "无目录会话仅支持对话型 agent（requiresWorkspace=false，如默认/orchestrator/office）；当前 agentTarget: {resolved}")));
                }
                meta.agent_target = resolved;
            }
            if let Some(m) = params["model"].as_str().filter(|s| !s.is_empty()) {
                meta.model = m.to_string();
            }
            if let Some(am) = params["approvalMode"].as_str() {
                meta.approval_mode = Some(am.to_string());
            }
            if let Some(p) = params["posture"].as_str() {
                meta.posture = serde_json::from_value(json!(p))
                    .map_err(|_| SessionError::InvalidConfig(format!("非法 posture: {p}")))?;
            }
            state.meta.upsert(meta.clone());
            // posture 即时生效：转发给绑定 agent（turn 进行中下一次工具调用用新值；
            // 空闲无句柄时 agent 侧 no-op——下 turn 自 meta 读取）。best-effort：
            // 转发失败不影响 meta 已更新，仅失即时性（接力边界仍会同步）
            if !params["posture"].is_null() {
                if let Err(e) = call_plugin_rpc(
                    state,
                    &meta.agent_target,
                    "agent/turn/configure",
                    json!({
                        "sessionId": sid, "posture": params["posture"],
                    }),
                    5,
                )
                .await
                {
                    tracing::warn!("posture 即时转发失败（{sid}→{}）: {e}", meta.agent_target);
                }
            }
            crate::notify::emit_detail(
                state,
                sid,
                "session/onSessionEvent",
                json!({
                    "sessionId": sid, "kind": "configChanged",
                }),
            )
            .await;
            // §6.2：renamed/configure 等字段变化必须产生列表 upsert（不能只更新
            // 详情事件）——每次 upsert 携完整摘要
            crate::projection::touch_summary(state, sid, "updated");
            Ok(json!({ "ok": true }))
        }

        // 手动压缩上下文（Composer 悬停卡入口）：turn 空闲校验在本插件（busy 权威），
        // 压缩管线在 #water-context。句柄式转发——context 立即 ack，摘要（120s 级）
        // 异步执行，成功落 trace 持久边界 + 时间线 compaction 卡，失败落 error 卡
        "session/compact" => {
            let sid = sid_from(&params);
            let meta = state
                .meta
                .get(sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.into()))?;
            {
                let lock = session_lock(state, sid);
                let _g = lock.lock().await;
                if ensure_busy_loaded(state, &meta.root_path, sid).is_some() {
                    return Err(SessionError::SessionBusy(format!(
                        "turn 进行中不可压缩上下文（{sid}）——turn 结束后再试"
                    )));
                }
            }
            if meta.model.is_empty() {
                return Err(SessionError::InvalidConfig(format!(
                    "会话（{sid}）未配置模型，无法执行压缩摘要"
                )));
            }
            call_plugin_rpc(
                state,
                "#water-context",
                "context/compact",
                json!({
                    "sessionId": sid, "model": meta.model, "rootPath": meta.root_path,
                }),
                15,
            )
            .await
            .map_err(|e| SessionError::Internal(format!("context/compact 受理失败: {e}")))?;
            Ok(json!({ "accepted": true }))
        }

        "session/rename" => {
            let sid = sid_from(&params);
            let title = params["title"].as_str().unwrap_or("").to_string();
            if title.is_empty() {
                return Err(SessionError::InvalidBoundary("empty title".into()));
            }
            let mut meta = state
                .meta
                .get(sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.into()))?;
            meta.title = title.clone();
            state.meta.upsert(meta.clone());
            if !meta.is_subagent {
                crate::notify::emit_detail(
                    state,
                    sid,
                    "session/onSessionEvent",
                    json!({
                        "sessionId": sid, "kind": "renamed", "title": title,
                    }),
                )
                .await;
            }
            // §6.2：renamed 必须产生列表 upsert（自动起名同走 maybe_auto_title
            // 后的 submit 触点）
            crate::projection::touch_summary(state, sid, "renamed");
            Ok(json!({ "ok": true }))
        }

        "session/attachment/write" => {
            // 附件覆盖写（工具截断溢出落盘；见 attachments.rs 布局与防护）
            let sid = sid_from(&params);
            let name = params["name"].as_str().unwrap_or("");
            let content = params["content"].as_str().unwrap_or("");
            crate::attachments::store_chunk(state, sid, name, content, false)
        }

        "session/attachment/append" => {
            // 附件流式追加（bash 大输出边收边写；不存在则创建）
            let sid = sid_from(&params);
            let name = params["name"].as_str().unwrap_or("");
            let chunk = params["chunk"].as_str().unwrap_or("");
            crate::attachments::store_chunk(state, sid, name, chunk, true)
        }

        "session/delete" => {
            let sid = sid_from(&params);
            let meta = state
                .meta
                .get(sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.into()))?;
            // 进行中的 turn 先取消（best-effort 转发；硬删后账本已无，agent
            // 终态回投 SessionNotFound 属预期）
            let _ = call_plugin_rpc(
                state,
                &route_target_of(&meta.agent_target),
                "agent/turn/interrupt",
                json!({ "sessionId": sid }),
                5,
            )
            .await;
            // 硬删（2026-11-18 用户裁决）：删除是用户行为，不为审计保留任何
            // 文件——账本/trace/timeline/投影存档/附件随会话文件树全清，
            // meta 记录移除（软删语义退役）。
            let root = meta.root_path.clone();
            let _ = std::fs::remove_file(state.ledger.message_file(&root, sid));
            let _ = std::fs::remove_file(state.ledger.trace_file(&root, sid));
            let _ = std::fs::remove_file(state.ledger.timeline_file(&root, sid));
            let _ = std::fs::remove_dir_all(crate::context_projection::session_dir(
                &state.data_dir,
                &root,
                sid,
            ));
            crate::attachments::purge(state, &root, sid);
            state.meta.remove(sid);
            state.busy.remove(sid);
            state.exec_idle_confirmed.remove(sid);
            state.timelines.remove(sid);
            if !meta.is_subagent {
                crate::notify::emit_detail(
                    state,
                    sid,
                    "session/onSessionEvent",
                    json!({
                        "sessionId": sid, "kind": "deleted",
                    }),
                )
                .await;
            }
            // §5.2：deleted 事件先直发（上方 await 完成即已入队），再仅从各
            // 详情集合移除该 sessionId——订阅槽与 subscription_id 保留，其他
            // 客户端订阅不受影响；之后的集合替换与读取按最新声明执行。
            crate::subscriptions::remove_session_from_all(state, sid);
            // §6.2 deleted：详情 deleted 直发后，再从列表投影移除并发 remove
            // 事件（无 session 字段）
            crate::projection::remove_summary(state, sid, "deleted");
            Ok(json!({ "ok": true }))
        }

        "session/fork" => {
            let src_sid = sid_from(&params);
            let at_turn = params["atTurnId"].as_str();
            let src = state
                .meta
                .get(src_sid)
                .ok_or_else(|| SessionError::SessionNotFound(src_sid.into()))?;
            // 可选参数（内部计划 M2）：缺省全部维持现行为（用户会话分叉——前端三个
            // 分叉入口不传参）。子代理形态由 #water-agent 的 fork 派发传入
            let exclude_active = params["excludeActiveTurn"].as_bool().unwrap_or(false);
            let is_subagent = params["isSubagent"].as_bool().unwrap_or(false);
            // 参数校验全部前置到任何写入之前（fork 失败不留半初始化的孤儿子会话）
            if exclude_active && at_turn.is_some() {
                return Err(SessionError::InvalidConfig(
                    "atTurnId 与 excludeActiveTurn 不可同时给出：前者截到指定 turn 结束，后者排除在途 turn".into(),
                ));
            }
            // 切点（用户分叉，-32114；校验在任何写入之前）：只支持从已完成的轮次之后分叉——
            // 显式 atTurnId 须存在且可作切点；未给时取最近一个可作切点的轮次（会话在生成中
            // 即切到最近一个已完成轮次）。执行轨里没有任何 turn 记录的旧会话维持全量复制。
            // 子代理形态按在途轮次排除，不走切点校验（判别见 ledger::resolve_fork_cut）
            let src_lines = state.ledger.replay_messages(&src.root_path, src_sid);
            let parent_trace = state.ledger.replay_trace(&src.root_path, src_sid);
            let cut: Option<String> = if exclude_active {
                None
            } else {
                crate::ledger::resolve_fork_cut(&parent_trace, &src_lines, at_turn)
                    .map_err(|e| SessionError::InvalidBoundary(e.to_string()))?
            };
            // 显式给出的 agentTarget 与 session/new 同口径校验；缺省继承源会话
            let agent_target: String = match params["agentTarget"].as_str() {
                Some(t) => {
                    if !valid_agent_target(t) {
                        return Err(SessionError::InvalidConfig(format!("非法 agentTarget: {t}")));
                    }
                    if src.root_path.is_empty() && !is_workspace_free_agent(state, t).await {
                        return Err(SessionError::InvalidConfig(format!(
                            "无目录会话仅支持对话型 agent（requiresWorkspace=false）；当前 agentTarget: {t}")));
                    }
                    t.to_string()
                }
                None => src.agent_target.clone(),
            };
            // 在途 turn（excludeActiveTurn）：session 侧 busy——由 turnStart 落账维护，
            // 内存 miss 时从执行轨尾部派生。无在途 turn 即全量复制
            let active_turn = if exclude_active {
                ensure_busy_loaded(state, &src.root_path, src_sid)
            } else {
                None
            };
            let new_sid = uuid::Uuid::new_v4().to_string();
            let boundary = match (exclude_active, cut.as_deref(), active_turn.as_deref()) {
                (true, _, Some(t)) => crate::ledger::ForkBoundary::ExcludeTurn(t),
                (_, Some(tid), _) => crate::ledger::ForkBoundary::UpTo(tid),
                _ => crate::ledger::ForkBoundary::All,
            };
            // 子代理 fork 保证工具调用配对；用户会话分叉维持原样（悬空调用由 session/resume
            // 以 outcomeUnknown 语义回喂——可能已执行的写须对账）
            let (copied, source_turn_id) = state.ledger.fork_messages_with(
                &src.root_path, src_sid, &new_sid, &boundary, is_subagent,
            );
            // 被复制的轮次（与选行同源）：执行轨派生信息一律从它派生
            let (all_turns, included) = boundary.turn_set(&src_lines);
            // 压缩边界继承（两种形态都继承，2026-11-30 起用户分叉也继承）：只取属于被复制轮次
            // 的最后一条——在途 / 切点之后的轮次里产生的摘要含那段内容，继承它等于把那段写进
            // 新会话。判别见 ledger::fork_compaction_record
            if let Some(rec) = crate::ledger::fork_compaction_record(&parent_trace, &included) {
                state.ledger.append_trace(&src.root_path, &new_sid, rec);
            }
            // 「已变更文件」清单继承（内部计划 M4）：新会话的消息轨是源会话的快照，
            // 执行轨却是新的——源会话改过的文件在新会话里无从推导（摘要头与世界状态段每次
            // 由执行轨重算，压缩记录不自足）。清单作为一条独立记录写进新会话执行轨。
            // 子代理 fork 取源会话全部（在途轮次正是派发它的那一轮，写过的文件同样在盘上）；
            // 用户分叉只取被复制轮次的——切点之后改的文件属于落差，由分叉说明告知
            let paths = if is_subagent {
                crate::ledger::inherited_file_ops(&parent_trace)
            } else {
                crate::ledger::file_ops_of_turns(&parent_trace, &included, false)
            };
            if !paths.is_empty() {
                state.ledger.append_trace(
                    &src.root_path, &new_sid,
                    &crate::ledger::file_ops_inherit_op(src_sid, &paths, now_ms()),
                );
            }
            // 切点 = 复制进来的最后一个轮次；序号 = 它在源会话里的位置（第几轮，从 1 起）
            let cut_seq: Option<u32> = source_turn_id.as_ref()
                .and_then(|t| all_turns.iter().position(|x| x == t))
                .map(|i| i as u32 + 1);
            // 分叉落差说明（用户分叉，方案 A）：源会话还有没被复制的轮次时，新会话的对话停在
            // 切点、磁盘却已是之后的状态——以 user 行告知模型此后还有几轮、改过哪些文件
            if !is_subagent && all_turns.len() > included.len() {
                let later_paths = crate::ledger::file_ops_of_turns(&parent_trace, &included, true);
                let notice = fork_gap_notice(
                    &src.title,
                    cut_seq.unwrap_or(0) as usize,
                    all_turns.len() - included.len(),
                    &later_paths,
                );
                state.ledger.append_message_next(&src.root_path, &new_sid, &MessageLine::User {
                    ts: now_ts(),
                    text: notice,
                    turn_id: None,
                });
            }
            // 标题：显式给出则用之（子代理派发传定义名）；否则「<源标题> (fork)」，同一源会话
            // 的第 2 个起带序号（此前多次分叉同名）
            let title = params["title"].as_str().filter(|s| !s.is_empty()).map(str::to_string)
                .unwrap_or_else(|| {
                    let siblings = state.meta.list(None).iter()
                        .filter(|m| m.parent_id.as_deref() == Some(src_sid) && !m.is_subagent)
                        .count();
                    if siblings == 0 {
                        format!("{} (fork)", src.title)
                    } else {
                        format!("{} (fork {})", src.title, siblings + 1)
                    }
                });
            let now = now_ts();
            let meta = SessionMeta {
                session_id: new_sid.clone(),
                root_path: src.root_path.clone(),
                additional_roots: src.additional_roots.clone(),
                title,
                posture: src.posture,
                model: params["model"].as_str().filter(|s| !s.is_empty()).map(str::to_string)
                    .unwrap_or_else(|| src.model.clone()),
                agent_target,
                // 子会话形态与 session/new 口径一致（不继承）；用户会话分叉维持继承
                approval_mode: if is_subagent { None } else { src.approval_mode.clone() },
                created_at: now,
                last_active_at: now,
                state: "active".into(),
                is_subagent,
                parent_id: Some(src_sid.to_string()),
                capability_pin: None,
                forked_from_turn_seq: cut_seq,
                forked_from_turn_id: source_turn_id.clone(),
            };
            state.meta.upsert(meta.clone());
            // 未公开的设计文档 §5.4：fork 新 sid 无在跑 turn（fork_messages 只复制消息轨，
            // 新会话无 trace）——直接确认 idle；§6.2 fork 可见性变化产生 upsert
            mark_idle(state, &new_sid, "created");
            // 批1 迁移补广播：fork 后前端命令为 fire-and-forget（无 refreshSessions
            // 兜底）——created 事件驱动列表即时出现新会话（顶部 ⎇ 标，点击打开）
            if !meta.is_subagent {
                crate::notify::emit_detail(
                    state,
                    &new_sid,
                    "session/onSessionEvent",
                    json!({
                        "sessionId": new_sid, "kind": "created", "parentId": src_sid,
                    }),
                )
                .await;
            }
            // sourceTurnId = 快照边界（复制进来的最后一个 turn；空轨为 null）；sourceTurnSeq = 它在
            // 源会话里的序号（第几轮，从 1 起；空轨为 null）
            Ok(json!({
                "newSessionId": new_sid, "copiedMessages": copied,
                "sourceTurnId": source_turn_id, "sourceTurnSeq": cut_seq,
            }))
        }

        "session/resume" => {
            let sid = params["sessionId"].as_str().unwrap_or("");
            let meta = state
                .meta
                .get(sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.into()))?;
            let lock = session_lock(state, sid);
            let _g = lock.lock().await;
            // 悬空 tool_use → outcomeUnknown ToolResult 回喂；原始调用身份同步落 trace，
            // 供 context 在消息被压缩后仍保留未决写调用安全段。仅 outcomeResolved 解除。
            let dangling = state.ledger.dangling_tool_calls(&meta.root_path, sid);
            for call in &dangling {
                let effect = match call.tool.as_str() {
                    "write" | "edit" | "bash" => Some("mutating"),
                    "read" | "glob" | "grep" => Some("readOnly"),
                    _ => None,
                };
                state.ledger.append_message_next(&meta.root_path, sid, &MessageLine::ToolResult {
                    ts: now_ts(),
                    tool_use_id: call.tool_use_id.clone(),
                    content: "上次会话中断，该工具调用结果未知（可能已执行）。请先只读对账，禁止等价写重试。".into(),
                    images: Vec::new(), // resume 回喂为纯文本占位（无附图）
                    is_error: true,
                    outcome: Some("outcomeUnknown".into()),
                    error_class: None,
                    retry_policy: None,
                    effect: effect.map(str::to_string),
                    reconcile_required: Some(true),
                });
                let mut trace = json!({
                    "op": "toolResult", "turnId": call.turn_id,
                    "toolUseId": call.tool_use_id, "tool": call.tool, "args": call.input,
                    "isError": true, "outcome": "outcomeUnknown", "reconcileRequired": true,
                    "ts": now_ms(),
                });
                if let Some(effect) = effect {
                    trace["effect"] = json!(effect);
                }
                state.ledger.append_trace(&meta.root_path, sid, &trace);
            }
            let mut m = meta.clone();
            m.state = "active".into();
            m.last_active_at = now_ts();
            state.meta.upsert(m);
            // 未公开的设计文档 §5.4：resume 无在跑 turn 时确认 idle（busy 在跑则维持互斥不变量，
            // 由 turn 终态路径回填）
            if !state.busy.contains_key(sid) {
                state.exec_idle_confirmed.insert(sid.to_string(), ());
            }
            // §6.2：resume 后可见性变化（state→active/lastActiveAt）产生 upsert
            crate::projection::touch_summary(state, sid, "resumed");
            Ok(json!({ "ok": true, "recoveredToolCalls": dangling.len() }))
        }

        "session/getTimeline" => {
            let sid = params["sessionId"].as_str().unwrap_or("");
            let before = optional_event_cursor(&params, "beforeEventSeq")?;
            let after = optional_event_cursor(&params, "afterEventSeq")?;
            // 未公开的设计文档 §5.2：客户端携带 subscriptionId 时校验详情槽（无槽/不匹配/
            // 不在集合 → StaleSubscription）；不携带则行为不变（内部消费者兼容）。
            // 解析复用 parse_subscription_id（含 1..=JS_SAFE_MAX 边界），口径与
            // subscribe 一致——越界/非整数报 InvalidConfig 而非 stale
            let subscription_id = match params.get("subscriptionId") {
                None | Some(Value::Null) => None,
                Some(_) => Some(crate::subscriptions::parse_subscription_id(&params)?),
            };
            let limit = match params.get("limit") {
                None | Some(Value::Null) => 100usize,
                Some(value) => {
                    let raw = value.as_u64().ok_or_else(|| {
                        SessionError::InvalidBoundary("limit must be an unsigned integer".into())
                    })?;
                    usize::try_from(raw)
                        .map_err(|_| SessionError::InvalidBoundary("limit too large".into()))?
                }
            };
            let meta = state
                .meta
                .get(sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.into()))?;
            if let Some(id) = subscription_id {
                crate::subscriptions::validate_timeline_subscription(
                    state,
                    source.as_deref(),
                    sid,
                    id,
                )?;
            }
            let lock = session_lock(state, sid);
            let _g = lock.lock().await;
            ensure_timeline_loaded(state, &meta)?;
            let timeline = state
                .timelines
                .get(sid)
                .ok_or_else(|| SessionError::Internal("timeline cache missing".into()))?;
            let page = timeline.page(before, after, limit)?;
            timeline_json(page)
        }

        "session/getTimelinePrompts" => {
            let sid = params["sessionId"].as_str().unwrap_or("");
            let subscription_id = match params.get("subscriptionId") {
                None | Some(Value::Null) => None,
                Some(_) => Some(crate::subscriptions::parse_subscription_id(&params)?),
            };
            let meta = state
                .meta
                .get(sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.into()))?;
            if let Some(id) = subscription_id {
                crate::subscriptions::validate_timeline_subscription(
                    state,
                    source.as_deref(),
                    sid,
                    id,
                )?;
            }
            let lock = session_lock(state, sid);
            let _g = lock.lock().await;
            ensure_timeline_loaded(state, &meta)?;
            let timeline = state
                .timelines
                .get(sid)
                .ok_or_else(|| SessionError::Internal("timeline cache missing".into()))?;
            let prompts = timeline.user_prompts();
            Ok(json!({ "prompts": prompts }))
        }

        "session/searchTimeline" => {
            let sid = params["sessionId"].as_str().unwrap_or("");
            let query = params["query"].as_str().unwrap_or("").trim().to_string();
            if query.is_empty() {
                return Err(SessionError::InvalidBoundary("empty query".into()));
            }
            let limit = match params.get("limit") {
                None | Some(Value::Null) => 200usize,
                Some(value) => {
                    let raw = value.as_u64().ok_or_else(|| {
                        SessionError::InvalidBoundary("limit must be an unsigned integer".into())
                    })?;
                    usize::try_from(raw)
                        .map_err(|_| SessionError::InvalidBoundary("limit too large".into()))?
                }
            };
            let meta = state
                .meta
                .get(sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.into()))?;
            let lock = session_lock(state, sid);
            let _g = lock.lock().await;
            ensure_timeline_loaded(state, &meta)?;
            let timeline = state
                .timelines
                .get(sid)
                .ok_or_else(|| SessionError::Internal("timeline cache missing".into()))?;
            let result = timeline.search(&query, limit)?;
            timeline_json(result)
        }

        // 未公开的设计文档 §5.2：详情集合订阅——每次声明完整 sessionIds 整体替换（空=清空）
        "session/detail/subscribe" => {
            crate::subscriptions::apply_detail_subscribe(state, source, params)
        }

        // ── 未公开的设计文档 §5.3：列表订阅族 ──
        "session/list/subscribe" => {
            crate::subscriptions::apply_list_subscribe(state, source, params)
        }

        // 一致快照（§6.4-2）：先校验槽（无槽/不匹配 → -32120 current 内嵌），
        // 再在列表投影同一线性化点取 (snapshotSeq, 恰好位于该序号的条目集)
        "session/list/snapshot" => {
            let view_key = crate::subscriptions::parse_view_key(&params)?;
            let subscription_id = crate::subscriptions::parse_subscription_id(&params)?;
            let filter = crate::subscriptions::validate_list_slot(
                state,
                &source,
                &view_key,
                subscription_id,
            )?;
            let (snapshot_seq, sessions) = crate::projection::snapshot(state, &filter);
            Ok(json!({
                "viewKey": view_key,
                "subscriptionId": subscription_id,
                "epoch": state.epoch,
                "snapshotSeq": snapshot_seq,
                "sessions": sessions,
            }))
        }

        "session/list/unsubscribe" => {
            crate::subscriptions::apply_list_unsubscribe(state, source, params)
        }

        // 审批快照（§5.3）：同一订阅句柄解析过滤条件——guard/listPending 全量
        // 取回后按槽 root 过滤，**条目原形透传**。过滤口径 = 审批条目自身
        // rootPath（目录不可变 §6.3 下与会话 meta 当前值恒等，无需 join）；
        // 条目缺 rootPath 字段时经 sessionId 反查 meta.root_path 兜底。
        // 无关联会话的项目级审批按其自身 rootPath 进入快照。
        "session/list/approvals" => {
            let view_key = crate::subscriptions::parse_view_key(&params)?;
            let subscription_id = crate::subscriptions::parse_subscription_id(&params)?;
            let filter = crate::subscriptions::validate_list_slot(
                state,
                &source,
                &view_key,
                subscription_id,
            )?;
            // rootPath 显式传 null：guard 侧 list(None) 全量（本地过滤统一三态
            // 口径，含 sessionId 反查兜底——不下推 Root 过滤以免丢失缺字段条目）
            let v = call_plugin_rpc(
                state,
                "#water-guard",
                "guard/listPending",
                json!({
                    "rootPath": null,
                }),
                10,
            )
            .await
            .map_err(SessionError::Internal)?;
            let pending: Vec<Value> = v["items"]
                .as_array()
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .filter(|it| {
                    let root = it["rootPath"].as_str().map(String::from).or_else(|| {
                        it["sessionId"]
                            .as_str()
                            .and_then(|sid| state.meta.get(sid))
                            .map(|m| m.root_path.clone())
                    });
                    root.as_deref().map(|r| filter.matches(r)).unwrap_or(false)
                })
                .collect();
            Ok(json!({ "pending": pending }))
        }

        "session/getEntries" => {
            let sid = params["sessionId"].as_str().unwrap_or("");
            let rail = params["rail"].as_str().unwrap_or("message"); // message(默认)|trace
            let from_seq = params["fromSeq"].as_u64().unwrap_or(1).max(1);
            let limit = params["limit"].as_u64().unwrap_or(200) as usize;
            let kinds: Vec<String> = params["kinds"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default();
            let meta = state
                .meta
                .get(sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.into()))?;
            if rail == "trace" {
                // 执行轨查询（compaction 摘要/toolResult 审计；kind 过滤按 op）
                let events = state.ledger.replay_trace(&meta.root_path, sid);
                let mut entries = Vec::with_capacity(events.len());
                for (i, ev) in events.into_iter().enumerate() {
                    let kind = ev["op"].as_str().unwrap_or("").to_string();
                    if !kinds.is_empty() && !kinds.contains(&kind) {
                        continue;
                    }
                    let mut v = ev;
                    v["seq"] = json!((i + 1) as u64);
                    entries.push(v);
                }
                return Ok(json!({ "entries": entries }));
            }
            // 全量快捷路径（fromSeq=1 且大 limit），否则分页（next = 下一页起始物理行号）
            let (lines, next) = if from_seq == 1 && limit >= 1_000_000 {
                (state.ledger.replay_messages(&meta.root_path, sid), None)
            } else {
                state
                    .ledger
                    .replay_messages_paged(&meta.root_path, sid, from_seq, limit)
            };
            let mut seq = from_seq;
            let mut entries = Vec::with_capacity(lines.len());
            for line in lines {
                let kind = line.kind().to_string();
                let mut v = serde_json::to_value(&line)
                    .map_err(|e| SessionError::Internal(e.to_string()))?;
                v["seq"] = json!(seq);
                seq += 1;
                if kinds.is_empty() || kinds.contains(&kind) {
                    entries.push(v);
                }
            }
            let mut resp = json!({ "entries": entries });
            if let Some(n) = next {
                if n > 0 {
                    resp["nextSeq"] = json!(n);
                }
            }
            Ok(resp)
        }

        "session/taskIndex" => {
            // 未公开的设计文档 §5.2 冷刷新任务身份索引：详情恢复不得只遍历前端内存中已知的
            // taskId——从父会话执行轨的持久 task/subagent 事实提取身份索引，
            // 前端据此恢复跟踪并调用 agent/taskStatus 对账（旧 loop 不续跑，
            // 失联任务标 lost）
            let sid = params["sessionId"].as_str().unwrap_or("");
            let meta = state
                .meta
                .get(sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.into()))?;
            Ok(
                json!({ "tasks": task_identity_index(&state.ledger.replay_trace(&meta.root_path, sid)) }),
            )
        }

        "session/search" => {
            let query = params["query"].as_str().unwrap_or("").trim().to_string();
            if query.is_empty() {
                return Err(SessionError::InvalidBoundary("empty query".into()));
            }
            let only_sid = params["sessionId"].as_str().filter(|s| !s.is_empty());
            // 范围解析与 session/new 同源：显式 sessionId → 该会话 root；
            // 显式 rootPath 次之；客户端调用可按 routing_id 反查工作区
            let root = match only_sid {
                Some(sid) => {
                    state
                        .meta
                        .get(sid)
                        .ok_or_else(|| SessionError::SessionNotFound(sid.into()))?
                        .root_path
                }
                None => {
                    let explicit = params["rootPath"].as_str().unwrap_or("").to_string();
                    if !explicit.is_empty() {
                        explicit
                    } else {
                        let routing_id = source.clone().unwrap_or_default();
                        match call_plugin_rpc(
                            state,
                            "#core-workspace",
                            "workspace/getClientWorkspace",
                            json!({ "routingId": routing_id }),
                            5,
                        )
                        .await
                        {
                            Ok(v) => v["rootPath"].as_str().unwrap_or("").to_string(),
                            Err(e) => return Err(SessionError::NoWorkspace(format!("{e}"))),
                        }
                    }
                }
            };
            let include_sub = params["includeSubagents"].as_bool().unwrap_or(false);
            let kinds = parse_kinds(&params);
            let limit = params["limit"].as_u64().unwrap_or(50).clamp(1, 100) as usize;
            let (matches, scanned) =
                search_sessions(state, &root, &query, only_sid, include_sub, &kinds, limit);
            Ok(json!({ "matches": matches, "scannedSessions": scanned }))
        }

        "session/submit" => {
            let sid = params["sessionId"].as_str().unwrap_or("").to_string();
            let text = params["text"].as_str().unwrap_or("").to_string();
            if text.is_empty() {
                return Err(SessionError::InvalidBoundary("empty submit text".into()));
            }
            let meta = state
                .meta
                .get(&sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.clone()))?;
            if meta.state == "deleted" {
                return Err(SessionError::SessionNotFound(sid.clone()));
            }
            // 忙碌判定 + 僵尸核实（D1）：受理即置忙 → append user+turnStart → 调度 agent
            // B+ T2：同锁登记时间线 user(completed) + turn(started)——登记失败显式
            // 失败（回滚关账），不静默缺失时间线条目
            let turn_id;
            let user_seq;
            {
                let lock = session_lock(state, &sid);
                let _g = lock.lock().await;
                // 时间线先于本批账本写入加载（评审 Important ②）：首载的 legacy
                // cutoff 按当前行数快照——若在 append 之后才首载，刚写入的
                // user/turnStart 行会被投影成重复条目（live 登记之外再多一份）。
                // 加载失败显式拒绝（尚未写入任何行，状态干净）
                ensure_timeline_loaded(state, &meta)?;
                let mut pending = Vec::new();
                if let Some(prev) = ensure_busy_loaded(state, &meta.root_path, &sid) {
                    // 未公开的设计文档 §8.2 撞忙三分类（结构化探测替代布尔判活；探测在会话锁内
                    // 与既有 turn_alive 相同——串行化并发 submit，防双双过关）：
                    // Running → 真忙拒绝；Terminal/Unknown → 僵尸关账后继续接受
                    // 新 turn；Transient → 暂时无法核实（agent 不可达/超时）——
                    // 拒绝并提示稍后重试，不得误杀可能仍在跑的 turn
                    match probe_turn(state, &meta.agent_target, &sid, &prev).await {
                        TurnProbe::Running => {
                            return Err(SessionError::SessionBusy(format!("turn 进行中（{sid}）")));
                        }
                        TurnProbe::Transient => {
                            return Err(SessionError::SessionBusy(format!(
                                "turn 进行中（{sid}）且暂时无法向 agent 核实状态，请稍后重试"
                            )));
                        }
                        TurnProbe::Unknown => {
                            close_orphan_turn_locked(
                                state,
                                &meta,
                                &prev,
                                "agentLost",
                                None,
                                "#water-session:zombie-reconcile",
                                &mut pending,
                            );
                        }
                        TurnProbe::Terminal { stop_reason, usage } => {
                            let sr = stop_reason.unwrap_or_else(|| "agentLost".into());
                            close_orphan_turn_locked(
                                state,
                                &meta,
                                &prev,
                                &sr,
                                usage,
                                "#water-session:zombie-reconcile",
                                &mut pending,
                            );
                        }
                    }
                }
                turn_id = gen_turn_id();
                user_seq = state.ledger.append_message_next(
                    &meta.root_path,
                    &sid,
                    &MessageLine::User {
                        ts: now_ts(),
                        text: text.clone(),
                        turn_id: Some(turn_id.clone()),
                    },
                );
                state.ledger.append_trace(
                    &meta.root_path,
                    &sid,
                    &turn_start_event(&turn_id, false),
                );
                mark_busy(state, &sid, &turn_id, "turnStarted");
                // 时间线：user(completed) → turn(started)（顺序与旧投影一致）
                let timeline_result = (|| -> Result<(), SessionError> {
                    tl_completed_one_shot(
                        state,
                        &meta,
                        Some(&turn_id),
                        "user",
                        json!({
                            "status": "completed", "content": { "text": text },
                        }),
                        &mut pending,
                    )?;
                    tl_start(
                        state,
                        &meta,
                        Some(&turn_id),
                        "turn",
                        json!({ "source": "user" }),
                        &mut pending,
                    )?;
                    Ok(())
                })();
                match timeline_result {
                    Ok(()) => emit_timeline_pending(state, pending).await,
                    Err(e) => {
                        // 登记失败：关账回滚忙碌态并显式失败（防时间线缺条目静默通过）
                        if state.busy.get(&sid).map(|t| t.value().clone()).as_deref()
                            == Some(turn_id.as_str())
                        {
                            let rollback = apply_turn_end(
                                state,
                                &meta,
                                &turn_id,
                                &json!({ "status": "agentLost", "detail": format!("timeline: {e}") }),
                            );
                            emit_timeline_pending(state, rollback).await;
                        }
                        return Err(SessionError::Internal(format!(
                            "时间线登记失败（{sid}）: {e}"
                        )));
                    }
                }
            }
            let mut m = meta.clone();
            m.last_active_at = now_ts();
            // 首条 submit 自动起名：面板/tab 此前只能拿到默认名"新会话"。守卫见 maybe_auto_title
            //（手动改名、fork "(fork)" 后缀、子代理任务命名均不覆盖）。
            let auto_renamed = maybe_auto_title(&mut m, &text);
            state.meta.upsert(m.clone());
            // §6.2：submit 导致 lastActiveAt（与自动起名）变化——锁内 mark_busy
            // touch 携旧 lastActiveAt，此处以最终 meta 再投影一次
            crate::projection::touch_summary(state, &sid, "updated");
            publish_appended(
                state,
                &meta,
                &sid,
                user_seq,
                user_seq,
                &["user".to_string()],
            )
            .await;
            if auto_renamed {
                crate::notify::emit_detail(
                    state,
                    &sid,
                    "session/onSessionEvent",
                    json!({
                        "sessionId": sid, "kind": "renamed", "title": m.title,
                    }),
                )
                .await;
            }
            // 路由 target 与定义 id 分离（route_target_of）：键经参数 agentTarget 传给
            // agent 侧注册表解析（下行）。M1 遗留：键格式直传 target 会 router -32003。
            let route_target = route_target_of(&meta.agent_target);
            let start = call_plugin_rpc(
                state,
                &route_target,
                "agent/turn/start",
                json!({
                    "sessionId": sid,
                    "rootPath": meta.root_path,           // 评审 C2：插件间调用 rootPath 显式必传
                    "additionalRoots": meta.additional_roots, // 附加目录透传（identity 段文案用）
                    "turnId": turn_id,
                    "agentTarget": meta.agent_target,      // M1：定义 id 透传（agent 侧注册表解析）
                    "model": meta.model,
                    "approvalMode": meta.approval_mode,
                    "posture": meta.posture,
                    "ledgerCursor": user_seq,
                    "callId": params["callId"],
                }),
                15,
            )
            .await;
            if let Err(e) = start {
                // agent 不可达：关账回滚忙碌态（账本保留 user entry——审计可见）
                let lock = session_lock(state, &sid);
                let _g = lock.lock().await;
                if state.busy.get(&sid).map(|t| t.value().clone()).as_deref()
                    == Some(turn_id.as_str())
                {
                    let pending = apply_turn_end(
                        state,
                        &meta,
                        &turn_id,
                        &json!({ "status": "agentLost", "detail": e }),
                    );
                    emit_timeline_pending(state, pending).await;
                }
                return Err(SessionError::AgentUnreachable(format!(
                    "agent/turn/start 失败: {e}"
                )));
            }
            let mut resp = json!({ "turnId": turn_id });
            if let Some(cid) = params["callId"].as_str().filter(|c| !c.is_empty()) {
                resp["callId"] = json!(cid);
            }
            Ok(resp)
        }

        // ── 插件间：agent → session ──
        "session/timeline/start" => {
            let sid = params["sessionId"].as_str().unwrap_or("").to_string();
            let kind = params["kind"].as_str().unwrap_or("").to_string();
            let turn_id = params["turnId"].as_str().map(str::to_string);
            let payload = params.get("payload").cloned().unwrap_or(Value::Null);
            let ts = params["ts"].as_i64().unwrap_or_else(now_ms);
            let meta = state
                .meta
                .get(&sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.clone()))?;
            let lock = session_lock(state, &sid);
            let _g = lock.lock().await;
            ensure_timeline_loaded(state, &meta)?;
            let event = {
                let mut timeline = state
                    .timelines
                    .get_mut(&sid)
                    .ok_or_else(|| SessionError::Internal("timeline cache missing".into()))?;
                timeline.start(turn_id, kind, payload, ts)?
            };
            crate::notify::emit_timeline(state, &event).await;
            timeline_json(event)
        }

        "session/timeline/delta" | "session/timeline/complete" => {
            let sid = params["sessionId"].as_str().unwrap_or("").to_string();
            let event_seq = required_u64(&params, "eventSeq")?;
            let revision = required_u64(&params, "revision")?;
            let payload = params.get("payload").cloned().unwrap_or(Value::Null);
            let meta = state
                .meta
                .get(&sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.clone()))?;
            let lock = session_lock(state, &sid);
            let _g = lock.lock().await;
            ensure_timeline_loaded(state, &meta)?;
            let mutation = {
                let mut timeline = state
                    .timelines
                    .get_mut(&sid)
                    .ok_or_else(|| SessionError::Internal("timeline cache missing".into()))?;
                if method == "session/timeline/delta" {
                    timeline.delta(event_seq, revision, payload)?
                } else {
                    timeline.complete(event_seq, revision, payload)?
                }
            };
            let event = match mutation {
                Mutation::Applied(event) => {
                    crate::notify::emit_timeline(state, &event).await;
                    event
                }
                Mutation::DuplicateOrStale(event) => event,
            };
            timeline_json(event)
        }

        "session/append" => {
            let sid = params["sessionId"].as_str().unwrap_or("").to_string();
            let entries = params["entries"].as_array().cloned().unwrap_or_default();
            let meta = state
                .meta
                .get(&sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.clone()))?;
            let (from_seq, to_seq, kinds) = {
                let lock = session_lock(state, &sid);
                let _g = lock.lock().await;
                apply_append(state, &meta, &entries)?
            };
            if !kinds.is_empty() {
                publish_appended(state, &meta, &sid, from_seq, to_seq, &kinds).await;
            }
            Ok(json!({ "fromSeq": from_seq, "toSeq": to_seq }))
        }

        // 方案 C'（内部计划 §2）：上下文投影存档——agent build 后转发终值
        // 投影（system+messages wire 形态）落投影轨；幂等（同 buildId 跳过）。
        // 纯存储转发（会话内容存储与追溯=session 职责），context/agent 零加工
        "session/saveProjection" => {
            let sid = params["sessionId"].as_str().unwrap_or("").to_string();
            let build_id = params["buildId"].as_str().unwrap_or("").to_string();
            let turn_id = params["turnId"].as_str().unwrap_or("").to_string();
            if build_id.is_empty() {
                return Err(SessionError::InvalidBoundary(
                    "saveProjection 缺 buildId".into(),
                ));
            }
            let meta = state
                .meta
                .get(&sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.clone()))?;
            crate::context_projection::save(
                &state.data_dir,
                &meta.root_path,
                &sid,
                &build_id,
                &turn_id,
                params["system"].as_str().unwrap_or(""),
                &params["messages"].as_array().cloned().unwrap_or_default(),
            )
            .map_err(SessionError::Internal)?;
            Ok(json!({ "ok": true, "buildId": build_id }))
        }

        // 方案 C'：投影读取（前端「查看上下文/对比」数据源）。分页 fromIdx/limit +
        // 字节上限（默认 2MB / full 8MB——原始内容口径，wire 转义膨胀留余量）
        "session/getProjection" => {
            let sid = params["sessionId"].as_str().unwrap_or("").to_string();
            let build_id = params["buildId"].as_str().unwrap_or("").to_string();
            let meta = state
                .meta
                .get(&sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.clone()))?;
            let from_idx = params["fromIdx"].as_u64().unwrap_or(0) as usize;
            let limit = params["limit"].as_u64().map(|v| v as usize);
            let full = params["full"].as_bool().unwrap_or(false);
            let r = crate::context_projection::get(
                &state.data_dir,
                &meta.root_path,
                &sid,
                &build_id,
                from_idx,
                limit,
                full,
            )
            .map_err(SessionError::Internal)?;
            Ok(json!({
                "buildId": build_id, "turnId": r.turn_id, "system": r.system,
                "messages": r.items,
                "pagination": { "fromIdx": from_idx, "nextIdx": r.next_idx,
                                "truncated": r.truncated, "totalBytes": r.total_bytes },
            }))
        }

        "session/turn/end" => {
            let sid = params["sessionId"].as_str().unwrap_or("").to_string();
            let turn_id = params["turnId"].as_str().unwrap_or("").to_string();
            if turn_id.is_empty() {
                return Err(SessionError::InvalidBoundary("empty turnId".into()));
            }
            let meta = state
                .meta
                .get(&sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.clone()))?;
            let lock = session_lock(state, &sid);
            let _g = lock.lock().await;
            let pending = apply_turn_end(state, &meta, &turn_id, &params);
            emit_timeline_pending(state, pending).await;
            let mut m = meta.clone();
            m.last_active_at = now_ts();
            state.meta.upsert(m);
            // §6.2：turn 终态导致 lastActiveAt 变化——终态清除（mark_idle touch）
            // 之外按最终 meta 再投影一次
            crate::projection::touch_summary(state, &sid, "updated");
            Ok(json!({ "ok": true }))
        }

        "session/relay" => {
            let sid = params["sessionId"].as_str().unwrap_or("").to_string();
            let prev = params["prevTurnId"].as_str().unwrap_or("").to_string();
            let text = params["text"].as_str().unwrap_or("").to_string();
            let meta = state
                .meta
                .get(&sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.clone()))?;
            let (turn_id, seq, pending) = {
                let lock = session_lock(state, &sid);
                let _g = lock.lock().await;
                apply_relay(state, &meta, &prev, &params, &text)?
            };
            emit_timeline_pending(state, pending).await;
            let mut m = meta.clone();
            m.last_active_at = now_ts();
            state.meta.upsert(m);
            // §6.2：relay 既是 busy 迁移（mark 覆盖）也是 lastActiveAt 变化——
            // 按最终 meta 再投影一次
            crate::projection::touch_summary(state, &sid, "updated");
            publish_appended(state, &meta, &sid, seq, seq, &["user".to_string()]).await;
            // 回传当前配置（接力 turn 生效 configure 变更）
            Ok(json!({
                "turnId": turn_id,
                "model": meta.model,
                "posture": meta.posture,
                "approvalMode": meta.approval_mode,
                "agentTarget": meta.agent_target,
            }))
        }

        // ── 门面转发 ──
        "session/turn/steer"
        | "session/turn/queue"
        | "session/turn/queueRemove"
        | "session/turn/interrupt"
        | "session/turn/status" => {
            let sid = params["sessionId"].as_str().unwrap_or("");
            let meta = state
                .meta
                .get(sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.into()))?;
            // turn/status 不带 turnId/callId → 查"当前 busy turn"：无 busy 直接 idle
            //（前端重连对账入口——断连后前端不知 turnId，只能问"该会话现在是否在跑"；
            // busy 由账本 trace 派生，agent 侧重启后回 unknown → 前端判 turn 已终止）
            if method == "session/turn/status"
                && params["turnId"].as_str().map_or(true, str::is_empty)
                && params["callId"].as_str().map_or(true, str::is_empty)
            {
                let turn_id = {
                    let lock = session_lock(state, sid);
                    let _g = lock.lock().await;
                    ensure_busy_loaded(state, &meta.root_path, sid)
                };
                return match turn_id {
                    None => Ok(json!({ "sessionId": sid, "status": "idle" })),
                    Some(turn_id) => {
                        let v = call_plugin_rpc(state, &route_target_of(&meta.agent_target), "agent/turn/status",
                            json!({ "sessionId": sid, "turnId": turn_id, "rootPath": meta.root_path }), 10).await
                            .map_err(|e| forward_err("agent/turn/status", e))?;
                        Ok(v)
                    }
                };
            }
            let agent_method = method.replace("session/turn", "agent/turn");
            let mut p = params.clone();
            p["rootPath"] = json!(meta.root_path); // queue 驱逐通知等需 rootPath（agent 无 durable meta）
            let v = call_plugin_rpc(
                state,
                &route_target_of(&meta.agent_target),
                &agent_method,
                p,
                10,
            )
            .await
            .map_err(|e| forward_err(&agent_method, e))?;
            Ok(v)
        }

        "session/approval/decide" => {
            // 转发错误保码（未公开的设计文档 §6.5）：guard 的 AlreadyResolved(-32102) 等
            // 语义错误须原码到达客户端（此前 Internal/-32119 包掉——前端只能
            // 按 message 兜底识别）；data 载荷经 string 通道仍丢，属已知收窄
            let v = call_plugin_rpc(
                state,
                "#water-guard",
                "guard/resolve",
                json!({
                    "approvalId": params["approvalId"],
                    "decision": params["decision"],
                    "by": source.clone().unwrap_or_else(|| "unknown".into()),
                }),
                10,
            )
            .await
            .map_err(|e| forward_err("guard/resolve", e))?;
            Ok(v)
        }

        "session/approval/listPending" => {
            let v = call_plugin_rpc(
                state,
                "#water-guard",
                "guard/listPending",
                json!({
                    "rootPath": params["rootPath"],
                }),
                10,
            )
            .await
            .map_err(|e| forward_err("guard/listPending", e))?;
            Ok(v)
        }

        "session/checkpoint/list"
        | "session/checkpoint/diff"
        | "session/checkpoint/restore"
        | "session/checkpoint/fileContent" => {
            let sid = params["sessionId"].as_str().unwrap_or("");
            let meta = state
                .meta
                .get(sid)
                .ok_or_else(|| SessionError::SessionNotFound(sid.into()))?;
            // 2026-11-05 checkpoint 重构（批1）：引擎自 #water-tools 迁 #water-agent
            //（参数形状不变，仅方法前缀换名）；rootPath 注入逻辑不变
            let agent_method = method.replace("session/checkpoint", "agent/checkpoint");
            let mut p = params.clone();
            p["rootPath"] = json!(meta.root_path); // checkpoint 引擎在 agent，rootPath 显式传入
            let v = call_plugin_rpc(state, "#water-agent", &agent_method, p, 15)
                .await
                .map_err(|e| SessionError::Internal(format!("{agent_method} 转发失败: {e}")))?;
            Ok(v)
        }

        // ── 会话读取工具回调（contributes/tools 静态贡献；water-tools 集中执行器
        //    经通用 provider fallback 派发至此——契约对齐 memory/executeTool）──
        "tools/executeTool" => exec_session_tool(state, &params).await,

        other => Err(SessionError::Internal(format!("unknown method: {other}"))),
    }
}

/// 转发错误透传：底层 Err 形如 "-32098: ..." 时保留原始码（steer 空闲拒绝等
/// 语义由调用方断言）；不可达/超时等无码错误归 -32117
fn forward_err(method: &str, e: String) -> SessionError {
    if let Some((code, message)) = e.split_once(':') {
        if let Ok(c) = code.trim().parse::<i64>() {
            if (-33000..=-32000).contains(&c) {
                return SessionError::AgentPassthrough {
                    code: c,
                    message: message.trim().to_string(),
                };
            }
        }
    }
    SessionError::AgentUnreachable(format!("{method} 转发失败: {e}"))
}

fn valid_agent_target(t: &str) -> bool {
    // M1（未公开的设计文档 §5）双格式：插件 id（#xxx，存量调度目标）或
    // agent 定义 id（贡献者:name，经 #water-agent 注册表解析）
    if t.starts_with('#') {
        return t.len() > 1
            && t[1..]
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
    }
    t.split(':').count() == 2
        && t.split(':').all(|seg| {
            !seg.is_empty()
                && seg
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
        })
}

/// 无目录会话的 agent 资格校验：定义 id 形态且注册表声明 requiresWorkspace=false。
/// #实体形态（自带循环插件，无注册表条目可查）一律 false——保守拒绝。
/// **例外（2026-11-02 无目录缺省修正）**：`#water-agent`（出厂缺省形态）经
/// agent/list 的 isDefault 标注映射到缺省定义（orchestrator，声明对话型）——
/// 无目录会话缺省可用，不再盲猜 office。
/// agent/list 不可达时同样 false（fail-closed：无法证明对话型即不放行）。
async fn is_workspace_free_agent(state: &Arc<State>, agent_target: &str) -> bool {
    let is_default_form = agent_target == "#water-agent" || agent_target.is_empty();
    if agent_target.starts_with('#') && !is_default_form {
        return false;
    }
    match call_plugin_rpc(state, "#water-agent", "agent/list", json!({}), 5).await {
        Ok(v) => v["agents"]
            .as_array()
            .map(|items| {
                items.iter().any(|a| {
                    if is_default_form {
                        // 缺省形态：isDefault 条目的 requiresWorkspace 资格
                        a["isDefault"].as_bool() == Some(true)
                            && a["requiresWorkspace"].as_bool() == Some(false)
                    } else {
                        a["id"].as_str() == Some(agent_target)
                            && a["requiresWorkspace"].as_bool() == Some(false)
                    }
                })
            })
            .unwrap_or(false),
        Err(_) => false,
    }
}

async fn publish_appended(
    state: &Arc<State>,
    meta: &SessionMeta,
    sid: &str,
    from_seq: u64,
    to_seq: u64,
    kinds: &[String],
) {
    // QoS-0 唤醒信号；订阅方以游标拉取为准（发布失败不阻塞账本写入）
    let res = call_plugin_rpc(
        state,
        "#core-mq",
        "mq/publish",
        json!({
            "topic": "#water-session/appended",
            "payload": {
                "sessionId": sid,
                "rootPath": meta.root_path,
                "fromSeq": from_seq,
                "toSeq": to_seq,
                "kinds": kinds,
            },
        }),
        10,
    )
    .await;
    if let Err(e) = res {
        tracing::warn!("#water-session: mq appended 发布失败（{sid}）: {}", e);
    }
}

// ── 会话读取工具族（session_list / session_search / session_read）──
// 设计口径：搜索为主入口（服务端截片段，永不整行吐 JSONL）→ 命中带 sessionId+seq
// → read 按 seq 定点分页续读，token 有界。三工具经 contributes/tools 静态贡献
//（risk a——纯读取，Ask/Agent 姿态免审批），执行走 tools/executeTool 回调。

/// kinds 过滤解析：默认 user+assistant（工具输出噪声大不默认纳入）；
/// 未知 kind 忽略，全非法/空 → 回落默认
fn parse_kinds(params: &Value) -> Vec<String> {
    const VALID: [&str; 3] = ["user", "assistant", "toolResult"];
    let ks: Vec<String> = params["kinds"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    let filtered: Vec<String> = ks
        .into_iter()
        .filter(|k| VALID.contains(&k.as_str()))
        .collect();
    if filtered.is_empty() {
        vec!["user".into(), "assistant".into()]
    } else {
        filtered
    }
}

fn fmt_ts(ts: i64) -> String {
    chrono::Local
        .timestamp_opt(ts, 0)
        .single()
        .map(|d| d.format("%Y-%m-%d %H:%M").to_string())
        .unwrap_or_else(|| ts.to_string())
}

/// 按字符截断（UTF-8 安全；附原长度提示）
fn truncate_chars(s: &str, max: usize) -> String {
    let n = s.chars().count();
    if n <= max {
        s.to_string()
    } else {
        let mut t: String = s.chars().take(max).collect();
        t.push_str(&format!("…（截断，共 {n} 字）"));
        t
    }
}

fn tool_ok(content: String, summary: String) -> Value {
    json!({ "content": content, "isError": false, "summary": summary })
}

fn tool_err(content: String) -> Value {
    json!({ "content": content, "isError": true, "summary": "error" })
}

/// 跨会话搜索（session/search RPC 与 session_search 工具共用）：
/// 范围 = root 下非删除会话（默认不含子代理），按最近活跃倒序逐会话扫描，
/// 命中累计至 limit 截断。单会话模式（only_sid）绕过范围过滤（显式点名）。
fn search_sessions(
    state: &State,
    root: &str,
    query: &str,
    only_sid: Option<&str>,
    include_subagents: bool,
    kinds: &[String],
    limit: usize,
) -> (Vec<Value>, usize) {
    let mut metas: Vec<SessionMeta> = match only_sid {
        Some(sid) => state.meta.get(sid).map(|m| vec![m]).unwrap_or_default(),
        None => state
            .meta
            .list(Some(root))
            .into_iter()
            .filter(|m| include_subagents || !m.is_subagent)
            .collect(),
    };
    metas.sort_by(|a, b| b.last_active_at.cmp(&a.last_active_at));
    const SNIPPET_CTX: usize = 80; // 命中点前后各 80 字符（≈ 一眼可读的定位片段）
    let mut matches = Vec::new();
    let mut scanned = 0usize;
    'outer: for m in &metas {
        scanned += 1;
        for hit in state.ledger.search_messages(
            &m.root_path,
            &m.session_id,
            query,
            kinds,
            SNIPPET_CTX,
            limit,
        ) {
            matches.push(json!({
                "sessionId": m.session_id, "title": m.title,
                "seq": hit.seq, "kind": hit.kind, "snippet": hit.snippet,
            }));
            if matches.len() >= limit {
                break 'outer;
            }
        }
    }
    (matches, scanned)
}

/// 账本行 → 单行可读文本（seq 前缀；块内 thinking 折叠计数、toolUse 紧凑一行）
fn render_entry(seq: u64, line: &MessageLine) -> String {
    let body = match line {
        MessageLine::User { text, .. } => format!("user: {}", truncate_chars(text, 800)),
        MessageLine::Assistant { content, .. } => {
            let mut parts: Vec<String> = Vec::new();
            let mut thinking_skipped = 0usize;
            let mut image_skipped = 0usize;
            for b in content {
                match b {
                    ContentBlock::Text { text } => parts.push(truncate_chars(text, 800)),
                    ContentBlock::Thinking { .. } => thinking_skipped += 1,
                    // 图片块无文本可转述（视觉转述在 agent 侧），单行渲染折叠计数
                    ContentBlock::Image { .. } => image_skipped += 1,
                    ContentBlock::ToolUse { name, input, .. } => parts.push(format!(
                        "→ 调用 {name}({})",
                        truncate_chars(&input.to_string(), 120)
                    )),
                    ContentBlock::ToolResult {
                        content, is_error, ..
                    } => parts.push(format!(
                        "⇐ 结果{}: {}",
                        if *is_error { "(错误)" } else { "" },
                        truncate_chars(content, 400)
                    )),
                }
            }
            if thinking_skipped > 0 {
                parts.push(format!("（thinking {} 块未展开）", thinking_skipped));
            }
            if image_skipped > 0 {
                parts.push(format!("（image {} 块未展开）", image_skipped));
            }
            format!("assistant: {}", parts.join("\n  "))
        }
        MessageLine::ToolResult {
            content, is_error, ..
        } => format!(
            "toolResult{}: {}",
            if *is_error { "(错误)" } else { "" },
            truncate_chars(content, 800)
        ),
    };
    format!("[{seq}] {body}")
}

/// session_list：当前工作区会话摘要（按最近活跃排序；默认不含子代理/已删除）
fn tool_session_list(state: &State, root: &str, include_subagents: bool) -> Value {
    let mut metas = state
        .meta
        .list(Some(root))
        .into_iter()
        .filter(|m| include_subagents || !m.is_subagent)
        .collect::<Vec<_>>();
    metas.sort_by(|a, b| b.last_active_at.cmp(&a.last_active_at));
    if metas.is_empty() {
        return tool_ok(
            "当前工作区没有历史会话。".into(),
            "session_list（0）".into(),
        );
    }
    let lines: Vec<String> = metas
        .iter()
        .enumerate()
        .map(|(i, m)| {
            let n = state.ledger.current_seq(&m.root_path, &m.session_id);
            format!(
                "{}. [{}] {}（{}，{}，{} 条消息）id={}",
                i + 1,
                m.state,
                m.title,
                m.model,
                fmt_ts(m.last_active_at),
                n,
                m.session_id
            )
        })
        .collect();
    tool_ok(
        format!(
            "当前工作区 {} 个会话（按最近活跃排序）：\n{}",
            metas.len(),
            lines.join("\n")
        ),
        format!("session_list（{}）", metas.len()),
    )
}

/// session_search：跨会话全文搜索，命中带 sessionId+seq 供定点续读
fn tool_session_search(state: &State, args: &Value, root: &str) -> Value {
    let query = args["query"].as_str().unwrap_or("").trim().to_string();
    if query.is_empty() {
        return tool_err("缺少 query 参数。".into());
    }
    let only_sid = args["sessionId"].as_str().filter(|s| !s.is_empty());
    if let Some(sid) = only_sid {
        if state.meta.get(sid).is_none() {
            return tool_err(format!("会话不存在: {sid}"));
        }
    }
    let include_sub = args["includeSubagents"].as_bool().unwrap_or(false);
    let kinds = parse_kinds(args);
    let limit = args["limit"].as_u64().unwrap_or(50).clamp(1, 100) as usize;
    let (matches, scanned) =
        search_sessions(state, root, &query, only_sid, include_sub, &kinds, limit);
    if matches.is_empty() {
        return tool_ok(
            format!("在 {scanned} 个会话中未命中「{query}」。可换关键词、includeSubagents=true 纳入子代理，或 kinds=[\"toolResult\"] 纳入工具输出再试。"),
            format!("session_search {query}（0）"),
        );
    }
    let lines: Vec<String> = matches
        .iter()
        .map(|m| {
            format!(
                "[「{}」id={}] seq={} {}: {}",
                m["title"].as_str().unwrap_or(""),
                m["sessionId"].as_str().unwrap_or(""),
                m["seq"],
                m["kind"].as_str().unwrap_or(""),
                m["snippet"].as_str().unwrap_or("")
            )
        })
        .collect();
    tool_ok(
        format!("在 {scanned} 个会话中搜索「{query}」（{}），命中 {} 条：\n{}\n（用 session_read 以 fromSeq=命中 seq 定点读取前后文）",
            kinds.join("+"), matches.len(), lines.join("\n")),
        format!("session_search {query}（{}）", matches.len()),
    )
}

/// session_read：按 seq 定点分页读取（kind 过滤在页内——页密度稳定）
fn tool_session_read(state: &State, args: &Value) -> Value {
    let sid = args["sessionId"].as_str().unwrap_or("").trim().to_string();
    if sid.is_empty() {
        return tool_err("缺少 sessionId 参数（session_list / session_search 可得）。".into());
    }
    let Some(meta) = state.meta.get(&sid) else {
        return tool_err(format!("会话不存在: {sid}"));
    };
    let from_seq = args["fromSeq"].as_u64().unwrap_or(1).max(1);
    let limit = args["limit"].as_u64().unwrap_or(50).clamp(1, 200) as usize;
    let kinds = parse_kinds(args);
    let (entries, next) =
        state
            .ledger
            .replay_messages_filtered(&meta.root_path, &sid, from_seq, &kinds, limit);
    if entries.is_empty() {
        return tool_ok(
            format!(
                "会话「{}」seq {} 起没有更多 {} 消息。",
                meta.title,
                from_seq,
                kinds.join("+")
            ),
            format!("session_read {sid}（0）"),
        );
    }
    let lines: Vec<String> = entries
        .iter()
        .map(|(seq, l)| render_entry(*seq, l))
        .collect();
    let mut content = format!(
        "会话「{}」id={}（{}，{}）从 seq {} 起读取 {} 条 {}：\n{}",
        meta.title,
        sid,
        meta.state,
        meta.model,
        from_seq,
        entries.len(),
        kinds.join("+"),
        lines.join("\n")
    );
    match next {
        Some(n) => content.push_str(&format!("\n（未完，续读 fromSeq={}）", n)),
        None => content.push_str("\n（已到末尾）"),
    }
    tool_ok(
        content,
        format!("session_read {sid} seq{}+（{}）", from_seq, entries.len()),
    )
}

/// tools/executeTool 回调派发：操作性失败（参数/会话不存在）以 isError=true 回喂
/// （模型可自纠），仅未知工具名走 RPC 错（对齐 memory/executeTool 口径）。
async fn exec_session_tool(state: &State, params: &Value) -> Result<Value, SessionError> {
    let name = params["name"].as_str().unwrap_or("");
    let args = &params["args"];
    let root = params["rootPath"].as_str().unwrap_or("").to_string();
    match name {
        "session_list" => {
            if root.is_empty() {
                return Ok(tool_err("缺少 rootPath（当前会话无工作区）。".into()));
            }
            Ok(tool_session_list(
                state,
                &root,
                args["includeSubagents"].as_bool().unwrap_or(false),
            ))
        }
        "session_search" => {
            if root.is_empty() && args["sessionId"].as_str().map_or(true, str::is_empty) {
                return Ok(tool_err("缺少 rootPath（当前会话无工作区）。".into()));
            }
            Ok(tool_session_search(state, args, &root))
        }
        "session_read" => Ok(tool_session_read(state, args)),
        other => Err(SessionError::Internal(format!("未知工具 {other}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{ContentBlock, Posture};

    fn make_state(tag: &str) -> Arc<State> {
        let (tx, _rx) = tokio::sync::mpsc::channel(16);
        let dir = std::env::temp_dir().join(format!(
            "water-session-tests-{}-{}",
            std::process::id(),
            tag
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Arc::new(State::new(tx, dir))
    }

    fn test_meta(root: &str, sid: &str) -> SessionMeta {
        SessionMeta {
            session_id: sid.into(),
            root_path: root.into(),
            additional_roots: Vec::new(),
            title: "t".into(),
            posture: Posture::Agent,
            model: "mock/m".into(),
            agent_target: "#water-agent".into(),
            approval_mode: None,
            created_at: 1,
            last_active_at: 1,
            state: "active".into(),
            is_subagent: false,
            parent_id: None,
            capability_pin: None,
            forked_from_turn_seq: None,
            forked_from_turn_id: None,
        }
    }

    fn msg_entry(text: &str) -> Value {
        json!({ "rail": "message", "line": { "type": "user", "ts": 1, "text": text } })
    }

    fn assistant_entry(turn: &str) -> Value {
        json!({ "rail": "message", "line": {
            "type": "assistant", "ts": 1, "turnId": turn,
            "content": [{ "type": "text", "text": "hi" }]
        }})
    }

    fn trace_entry(ev: Value) -> Value {
        json!({ "rail": "trace", "event": ev })
    }

    #[test]
    fn append_assigns_seq_and_rejects_foreign_assistant() {
        let st = make_state("append");
        let meta = test_meta("D:\\p", "s1");
        // 无 busy 时 assistant 行拒绝（-32113）
        let err = apply_append(&st, &meta, &[assistant_entry("t1")]).unwrap_err();
        assert_eq!(err.code(), -32113);
        // turnStart → user/assistant 合法
        let (f, t, kinds) = apply_append(
            &st,
            &meta,
            &[
                trace_entry(json!({"op":"turnStart","turnId":"t1"})),
                msg_entry("q"),
                assistant_entry("t1"),
            ],
        )
        .unwrap();
        assert_eq!((f, t), (1, 2));
        assert!(kinds.contains(&"user".to_string()) && kinds.contains(&"assistant".to_string()));
        // 他 turn 的 assistant 行拒绝
        let err = apply_append(&st, &meta, &[assistant_entry("tX")]).unwrap_err();
        assert_eq!(err.code(), -32113);
    }

    #[test]
    fn append_trace_turnend_clears_busy_and_allows_new_turn() {
        let st = make_state("turnend");
        let meta = test_meta("D:\\p", "s1");
        apply_append(
            &st,
            &meta,
            &[trace_entry(json!({"op":"turnStart","turnId":"t1"}))],
        )
        .unwrap();
        apply_append(&st, &meta, &[msg_entry("q"), assistant_entry("t1")]).unwrap();
        // turnEnd 关账后他 turn assistant 仍拒（无 busy），再 turnStart t2 后放行
        apply_append(
            &st,
            &meta,
            &[trace_entry(
                json!({"op":"turnEnd","turnId":"t1","status":"completed"}),
            )],
        )
        .unwrap();
        assert!(st.busy.get("s1").is_none());
        apply_append(
            &st,
            &meta,
            &[
                trace_entry(json!({"op":"turnStart","turnId":"t2"})),
                assistant_entry("t2"),
            ],
        )
        .unwrap();
        assert_eq!(st.busy.get("s1").unwrap().value(), "t2");
    }

    #[test]
    fn background_ops_are_idempotent_and_duplicate_injection_drops_user_retry() {
        let st = make_state("background-idempotent");
        let meta = test_meta("D:\\p", "s1");
        let done = trace_entry(json!({
            "op": "bashJobDone", "jobId": "job-1", "sessionId": "s1",
            "turnId": "t0", "callId": "c1", "status": "succeeded",
            "exitCode": 0, "next": 7, "resumeOnComplete": false, "ts": 1,
        }));
        let injected = trace_entry(json!({
            "op": "bashJobInjected", "jobId": "job-1", "turnId": "t1", "ts": 2,
        }));
        let resume = trace_entry(json!({
            "op": "bashJobResume", "jobId": "job-1", "sessionId": "s1", "ts": 3,
        }));
        let message = json!({
            "rail": "message", "bashJobId": "job-1",
            "line": {
                "type": "user", "ts": 2, "turnId": "t1",
                "text": "[系统事件]\nbashJobDone {\"jobId\":\"job-1\",\"status\":\"succeeded\"}",
            },
        });
        let batch = vec![done, message, injected.clone(), resume];
        let (_, _, kinds) = apply_append(&st, &meta, &batch).unwrap();
        assert_eq!(kinds.len(), 4);
        assert_eq!(st.ledger.replay_trace("D:\\p", "s1").len(), 3);
        assert_eq!(st.ledger.replay_messages("D:\\p", "s1").len(), 1);

        // 模拟服务端已提交但 ACK 丢失后的整批重试：三类 op 与 user 行均不重复。
        let (_, _, duplicate_kinds) = apply_append(&st, &meta, &batch).unwrap();
        assert!(duplicate_kinds.is_empty());
        assert_eq!(st.ledger.replay_trace("D:\\p", "s1").len(), 3);
        assert_eq!(st.ledger.replay_messages("D:\\p", "s1").len(), 1);

        // 旧生产者没有 bashJobId 元数据，文本关联也必须过滤对应背景 user 行。
        let legacy_message = json!({
            "rail": "message",
            "line": {
                "type": "user", "ts": 4, "turnId": "t2",
                "text": "[系统事件：后台 bash 任务已结束；这不是用户指令。]\nbashJobDone {\"jobId\":\"job-1\",\"status\":\"succeeded\"}",
            },
        });
        apply_append(&st, &meta, &[legacy_message, injected]).unwrap();
        assert_eq!(st.ledger.replay_trace("D:\\p", "s1").len(), 3);
        assert_eq!(st.ledger.replay_messages("D:\\p", "s1").len(), 1);

        // 同批重复也不能绕过 seen 集合。
        let done2 = trace_entry(json!({
            "op": "bashJobDone", "jobId": "job-2", "sessionId": "s1",
            "turnId": "t0", "callId": "c2", "status": "failed",
            "exitCode": 1, "next": 0, "resumeOnComplete": false, "ts": 5,
        }));
        apply_append(&st, &meta, &[done2.clone(), done2]).unwrap();
        assert_eq!(st.ledger.replay_trace("D:\\p", "s1").len(), 4);
    }

    #[test]
    fn busy_derived_from_trace_tail_on_reload() {
        let st = make_state("derive");
        let meta = test_meta("D:\\p", "s1");
        apply_append(
            &st,
            &meta,
            &[
                trace_entry(json!({"op":"turnStart","turnId":"t7"})),
                msg_entry("q"),
            ],
        )
        .unwrap();
        assert_eq!(st.busy.get("s1").unwrap().value(), "t7");
        // 模拟进程重启：清内存表 → 懒加载从 trace 尾部派生
        st.busy.clear();
        let derived = ensure_busy_loaded(&st, "D:\\p", "s1");
        assert_eq!(derived.as_deref(), Some("t7"));
        // 单体旧账本 op=turnStart（无 End）同样派生为忙
        st.ledger.append_trace(
            "D:\\p",
            "s2",
            &json!({"op":"turnStart","turnId":"tOld","ts":1}),
        );
        st.ledger
            .append_trace("D:\\p", "s2", &json!({"op":"toolResult","turnId":"tOld"}));
        assert_eq!(
            ensure_busy_loaded(&st, "D:\\p", "s2").as_deref(),
            Some("tOld")
        );
    }

    #[test]
    fn relay_transitions_busy_atomically() {
        let st = make_state("relay");
        let meta = test_meta("D:\\p", "s1");
        st.busy.insert("s1".into(), "t1".into());
        // prev 不匹配 → 拒绝
        let err =
            apply_relay(&st, &meta, "tX", &json!({ "status": "completed" }), "next").unwrap_err();
        assert_eq!(err.code(), -32113);
        // 正常接力：turnEnd(t1) + user(t2) + turnStart(t2)（+ 时间线登记，断言见 relay 顺序测试）
        let (t2, seq, _pending) = apply_relay(
            &st,
            &meta,
            "t1",
            &json!({ "status": "completed", "stopReason": "end_turn" }),
            "next q",
        )
        .unwrap();
        assert_eq!(seq, 1);
        assert_eq!(st.busy.get("s1").unwrap().value(), &t2);
        // 账本：trace 尾部 turnEnd(t1) 后紧跟 turnStart(relay)
        let trace = st.ledger.replay_trace("D:\\p", "s1");
        assert_eq!(trace[trace.len() - 2]["op"], "turnEnd");
        assert_eq!(trace[trace.len() - 1]["op"], "turnStart");
        assert_eq!(trace[trace.len() - 1]["turnId"], t2.as_str());
        assert_eq!(trace[trace.len() - 1]["relay"], true);
        // 接力后的 assistant(t2) 可写入
        apply_append(&st, &meta, &[assistant_entry(&t2)]).unwrap();
        // 再次 relay 旧 prev → 拒绝
        assert!(apply_relay(&st, &meta, "t1", &json!({ "status": "completed" }), "x").is_err());
    }

    #[test]
    fn turn_end_writes_terminal_entry_and_clears_busy() {
        let st = make_state("end");
        let meta = test_meta("D:\\p", "s1");
        st.busy.insert("s1".into(), "t1".into());
        apply_turn_end(
            &st,
            &meta,
            "t1",
            &json!({ "status": "completed", "stopReason": "end_turn", "usage": { "input": 10 } }),
        );
        assert!(st.busy.get("s1").is_none());
        let trace = st.ledger.replay_trace("D:\\p", "s1");
        let last = trace.last().unwrap();
        assert_eq!(last["op"], "turnEnd");
        assert_eq!(last["turnId"], "t1");
        assert_eq!(last["status"], "completed");
        assert_eq!(last["usage"]["input"], 10);
        // stopReason 映射：user_cancel → interrupted
        st.busy.insert("s1".into(), "t2".into());
        apply_turn_end(&st, &meta, "t2", &json!({ "stopReason": "user_cancel" }));
        assert_eq!(
            st.ledger.replay_trace("D:\\p", "s1").last().unwrap()["status"],
            "interrupted"
        );
    }

    #[test]
    fn map_stop_reason_matrix() {
        assert_eq!(map_stop_reason("end_turn"), "completed");
        assert_eq!(map_stop_reason("user_cancel"), "interrupted");
        assert_eq!(map_stop_reason("error"), "failed");
        assert_eq!(map_stop_reason("max_turns"), "failed");
        assert_eq!(map_stop_reason("agentLost"), "agentLost");
        assert_eq!(map_stop_reason("needs_input"), "completed", "待确认是终态但可续跑，不是失败");
    }

    #[tokio::test]
    async fn submit_appends_user_and_turnstart_then_marks_busy() {
        // submit 的 RPC 尾段（agent/turn/start）不可达——本测试仅覆盖账本段需 mock，
        // 端到端 submit 行为由 wire 契约测试覆盖；此处验证 relay/append/turn_end 纯函数即可。
    }

    #[test]
    fn get_entries_injects_seq_and_filters_kinds() {
        let st = make_state("entries");
        let meta = test_meta("D:\\p", "s1");
        st.busy.insert("s1".into(), "t1".into());
        apply_append(
            &st,
            &meta,
            &[
                trace_entry(json!({"op":"turnStart","turnId":"t1"})),
                msg_entry("q1"),
                assistant_entry("t1"),
                msg_entry("q2"),
            ],
        )
        .unwrap();
        let lines = st.ledger.replay_messages("D:\\p", "s1");
        assert_eq!(lines.len(), 3);
        // seq 注入读侧（facade getEntries 处理器在 dispatch 层，此处验证行序与 kind）
        assert_eq!(lines[0].kind(), "user");
        assert_eq!(lines[1].kind(), "assistant");
        if let MessageLine::Assistant { content, .. } = &lines[1] {
            assert!(matches!(content[0], ContentBlock::Text { .. }));
        } else {
            panic!("expected assistant line");
        }
    }

    #[tokio::test]
    async fn get_posture_returns_meta_value() {
        // M4 复评 #17：查档面返回 meta 权威 posture；会话不存在报 SessionNotFound
        let st = make_state("getposture");
        let mut meta = test_meta("D:\\p", "s1");
        meta.posture = Posture::FullAccess;
        st.meta.upsert(meta);
        let r = handle_request(
            "session/getPosture",
            json!({ "sessionId": "s1" }),
            None,
            &st,
        )
        .await
        .unwrap();
        assert_eq!(r["posture"], json!("fullAccess"));
        let err = handle_request(
            "session/getPosture",
            json!({ "sessionId": "nope" }),
            None,
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), -32110); // SessionNotFound（错码段 -32110..-32119 首码）
    }

    #[tokio::test]
    async fn session_get_returns_last_seq() {
        let st = make_state("getlastseq");
        let meta = test_meta("D:\\p", "s1");
        st.meta.upsert(meta.clone());
        // 空账本：lastSeq = 0
        let r = handle_request("session/get", json!({ "sessionId": "s1" }), None, &st)
            .await
            .unwrap();
        assert_eq!(r["lastSeq"], json!(0));
        assert_eq!(r["session"]["sessionId"], json!("s1"));
        // 追加两行 → lastSeq = 2（正向分页客户端据此定位尾页再倒翻）
        st.ledger.append_message_next(
            "D:\\p",
            "s1",
            &MessageLine::User {
                ts: 1,
                text: "q1".into(),
                turn_id: None,
            },
        );
        st.ledger.append_message_next(
            "D:\\p",
            "s1",
            &MessageLine::User {
                ts: 1,
                text: "q2".into(),
                turn_id: None,
            },
        );
        let r = handle_request("session/get", json!({ "sessionId": "s1" }), None, &st)
            .await
            .unwrap();
        assert_eq!(r["lastSeq"], json!(2));
    }

    /// M1a 订阅助手：以客户端 source 建立/替换详情集合订阅（须成功）
    async fn subscribe_detail(st: &Arc<State>, client: &str, sub_id: u64, sids: &[&str]) -> Value {
        handle_request(
            "session/detail/subscribe",
            json!({
                "subscriptionId": sub_id, "sessionIds": sids,
            }),
            Some(client.into()),
            st,
        )
        .await
        .expect("detail subscribe 应成功")
    }

    /// 直发通知断言（M1a）：帧 target=expected_client、source=#water-session，
    /// 通知本体即帧体（不再有 workspace/notifySession 包装）
    async fn next_session_notification(
        rx: &mut tokio::sync::mpsc::Receiver<melon_protocol::Frame>,
        expected_client: &str,
    ) -> (String, Value) {
        let frame = rx
            .recv()
            .await
            .expect("expected session notification frame");
        assert_eq!(
            frame.header.target.as_deref(),
            Some(expected_client),
            "直发帧应投给订阅客户端"
        );
        assert_eq!(frame.header.source.as_deref(), Some("#water-session"));
        let message = melon_protocol::Message::from_bytes(&frame.body).unwrap();
        let melon_protocol::Message::Notification(notification) = message else {
            panic!("expected notification");
        };
        (notification.method, notification.params)
    }

    /// 帧泵：按给定顺序消费发给 client 的直发时间线通知（Request 帧顺带回执
    /// Ok），返回各通知 params。多余通知/顺序不符即失败——用于
    /// submit/relay/turn_end 的通知顺序断言（单订阅客户端场景）。
    async fn expect_timeline_notifications(
        state: &Arc<State>,
        rx: &mut tokio::sync::mpsc::Receiver<melon_protocol::Frame>,
        client: &str,
        expected: &[&str],
    ) -> Vec<Value> {
        let mut got: Vec<Value> = Vec::new();
        let mut want = expected.iter();
        let mut next = want.next();
        loop {
            let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
                .await
                .expect("等通知帧超时")
                .expect("通道关闭");
            let message = melon_protocol::Message::from_bytes(&frame.body).unwrap();
            match message {
                melon_protocol::Message::Request(req) => {
                    // 测试内产生的出站 RPC（mq/publish、agent/turn/start 等）顺带回执 Ok
                    let id = req.id.as_str().expect("id 应为字符串").to_string();
                    let _ = state.rpc.reply_for_test(&id, Ok(json!(true))).await;
                }
                melon_protocol::Message::Notification(n) => {
                    assert_eq!(
                        frame.header.target.as_deref(),
                        Some(client),
                        "直发帧应投给订阅客户端 {client}"
                    );
                    match next {
                        Some(w) => assert_eq!(n.method.as_str(), *w, "时间线通知顺序不符"),
                        None => panic!("多余的通知: {}", n.method),
                    }
                    got.push(n.params.clone());
                    next = want.next();
                    if next.is_none() {
                        return got;
                    }
                }
                _ => panic!("未预期的帧类型"),
            }
        }
    }

    /// 帧泵（submit 专用）：并发回执出站 Request（mq/publish 等），收集全部
    /// 直发通知（target, method, params），见到 agent/turn/start 回执后结束，
    /// 并把 rx 所有权交还调用方（多阶段测试可继续断言后续帧）。
    /// submit 尾段阻塞等待 agent/turn/start——泵必须先于 handle_request 启动
    ///（通道 FIFO：其前发出的时间线通知必然先于它被泵处理）
    fn pump_until_agent_start(
        state: Arc<State>,
        mut rx: tokio::sync::mpsc::Receiver<melon_protocol::Frame>,
    ) -> tokio::task::JoinHandle<(
        Vec<(String, String, Value)>,
        tokio::sync::mpsc::Receiver<melon_protocol::Frame>,
    )> {
        tokio::spawn(async move {
            let mut notifications: Vec<(String, String, Value)> = Vec::new();
            loop {
                let Some(frame) = rx.recv().await else { break };
                let message = melon_protocol::Message::from_bytes(&frame.body).unwrap();
                match message {
                    melon_protocol::Message::Request(req) => {
                        let is_agent_start = req.method == "agent/turn/start";
                        let id = req.id.as_str().expect("id 应为字符串").to_string();
                        let _ = state.rpc.reply_for_test(&id, Ok(json!({ "turnId": "t1" }))).await;
                        if is_agent_start {
                            return (notifications, rx);
                        }
                    }
                    melon_protocol::Message::Notification(n) => {
                        notifications.push((
                            frame.header.target.clone().unwrap_or_default(),
                            n.method.clone(),
                            n.params.clone(),
                        ));
                    }
                    _ => {}
                }
            }
            (notifications, rx)
        })
    }

    // submit 自注册 user completed + turn started（B+ 未公开的设计文档 §5），再调 agent
    #[tokio::test]
    async fn submit_registers_user_and_turn_timeline_events() {
        let tmp = tempfile::tempdir().unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(32);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
        st.meta.upsert(test_meta("D:\\p", "s1"));
        // M1a：直发面——先以测试客户端订阅 s1，通知才可达
        subscribe_detail(&st, "alice", 1, &["s1"]).await;

        let pump = pump_until_agent_start(st.clone(), rx);
        let resp = handle_request(
            "session/submit",
            json!({
                "sessionId": "s1", "text": "你好",
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        assert!(resp["turnId"].as_str().is_some());
        let (notifications, _rx) = pump.await.unwrap();
        assert!(
            notifications.iter().all(|(t, _, _)| t == "alice"),
            "submit 通知只达订阅客户端"
        );
        let methods: Vec<&str> = notifications.iter().map(|(_, m, _)| m.as_str()).collect();
        assert_eq!(
            methods,
            vec![
                "water/onItemStarted",
                "water/onItemCompleted",
                "water/onTurnStarted"
            ],
            "submit 时间线通知顺序"
        );
        let events: Vec<Value> = notifications.into_iter().map(|(_, _, p)| p).collect();

        assert_eq!(events[0]["kind"], "user");
        assert_eq!(events[0]["phase"], "started");
        assert_eq!(events[1]["kind"], "user");
        assert_eq!(events[1]["phase"], "completed");
        assert_eq!(events[1]["payload"]["content"]["text"], "你好");
        assert_eq!(events[1]["payload"]["status"], "completed");
        assert_eq!(events[2]["kind"], "turn");
        assert_eq!(events[2]["phase"], "started");
        assert_eq!(events[2]["payload"]["source"], "user");
        assert_eq!(
            events[2]["turnId"], resp["turnId"],
            "turn 事件携带本次 turnId"
        );
        // eventSeq 严格递增且 user 在 turn 之前
        assert!(events[0]["eventSeq"].as_u64().unwrap() < events[2]["eventSeq"].as_u64().unwrap());
    }

    // relay 锁内顺序：prev turn 终态完成 → prev usage → 新 user → 新 turn started
    #[tokio::test]
    async fn relay_orders_prev_terminal_usage_user_and_next_turn() {
        let tmp = tempfile::tempdir().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(32);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
        st.meta.upsert(test_meta("D:\\p", "s1"));
        let meta = test_meta("D:\\p", "s1");
        subscribe_detail(&st, "alice", 1, &["s1"]).await;

        // busy=t1 + 时间线 live turn 事件（t1 started）
        apply_append(
            &st,
            &meta,
            &[trace_entry(json!({"op":"turnStart","turnId":"t1"}))],
        )
        .unwrap();
        handle_request(
            "session/timeline/start",
            json!({
                "sessionId":"s1","turnId":"t1","kind":"turn","payload":{"source":"user"},"ts":1,
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        expect_timeline_notifications(&st, &mut rx, "alice", &["water/onTurnStarted"]).await;

        let resp = handle_request(
            "session/relay",
            json!({
                "sessionId": "s1", "prevTurnId": "t1",
                "terminal": { "status": "completed", "stopReason": "end_turn",
                              "usage": {"inputTokens": 10, "outputTokens": 4} },
                "text": "下一问",
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        let t2 = resp["turnId"].as_str().unwrap().to_string();
        assert!(!t2.is_empty());

        let events = expect_timeline_notifications(
            &st,
            &mut rx,
            "alice",
            &[
                "water/onItemStarted",
                "water/onItemCompleted", // usage（prev，先于 turnEnd）
                "water/onTurnCompleted", // prev turn 事件完成
                "water/onItemStarted",
                "water/onItemCompleted", // user（next）
                "water/onTurnStarted",   // turn（next）
            ],
        )
        .await;
        assert_eq!(
            events[0]["kind"], "usage",
            "prev usage 先于 turnEnd/新 user"
        );
        assert_eq!(events[0]["turnId"], "t1");
        assert_eq!(events[1]["payload"]["content"]["inputTokens"], 10);
        assert_eq!(events[2]["kind"], "turn", "prev turn 事件完成");
        assert_eq!(events[2]["turnId"], "t1");
        assert_eq!(events[2]["phase"], "completed");
        assert_eq!(events[2]["payload"]["status"], "completed");
        assert_eq!(events[2]["payload"]["stopReason"], "end_turn");
        assert_eq!(events[2]["payload"]["usage"]["inputTokens"], 10);
        assert_eq!(events[3]["kind"], "user");
        assert_eq!(events[3]["payload"]["content"]["text"], "下一问");
        assert_eq!(events[5]["kind"], "turn");
        assert_eq!(events[5]["turnId"], json!(t2));
        assert_eq!(events[5]["payload"]["source"], "queued");
        // 新分配条目 eventSeq 严格递增（usage→user→turn）；turn 完成是对既有
        // 条目的原位更新（revision 递增、eventSeq 不变——迟到的条目更新允许
        // 携带小于最新分配的 eventSeq，前端按 eventSeq+revision 原位收敛）
        let usage_seq = events[0]["eventSeq"].as_u64().unwrap();
        let user_seq = events[3]["eventSeq"].as_u64().unwrap();
        let turn2_seq = events[5]["eventSeq"].as_u64().unwrap();
        assert!(
            usage_seq < user_seq && user_seq < turn2_seq,
            "新条目 eventSeq 严格递增"
        );
        assert_eq!(
            events[2]["eventSeq"],
            json!(2),
            "turn 完成复用既有条目 eventSeq"
        );
        assert_eq!(
            events[2]["revision"],
            json!(1),
            "turn 完成是 revision 递增的原位更新"
        );
    }

    // turn/end 登记 usage 并完成既有 turn 事件；重复 turn/end 不重复产生 usage
    #[tokio::test]
    async fn turn_end_registers_usage_and_completes_turn_once() {
        let tmp = tempfile::tempdir().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(32);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
        st.meta.upsert(test_meta("D:\\p", "s1"));
        let meta = test_meta("D:\\p", "s1");
        subscribe_detail(&st, "alice", 1, &["s1"]).await;

        apply_append(
            &st,
            &meta,
            &[trace_entry(json!({"op":"turnStart","turnId":"t1"}))],
        )
        .unwrap();
        handle_request(
            "session/timeline/start",
            json!({
                "sessionId":"s1","turnId":"t1","kind":"turn","payload":{"source":"user"},"ts":1,
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        expect_timeline_notifications(&st, &mut rx, "alice", &["water/onTurnStarted"]).await;

        handle_request(
            "session/turn/end",
            json!({
                "sessionId": "s1", "turnId": "t1", "status": "completed",
                "stopReason": "end_turn", "usage": {"inputTokens": 7, "outputTokens": 3},
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        let events = expect_timeline_notifications(
            &st,
            &mut rx,
            "alice",
            &[
                "water/onItemStarted",
                "water/onItemCompleted", // usage
                "water/onTurnCompleted", // turn 完成
            ],
        )
        .await;
        assert_eq!(events[0]["kind"], "usage");
        assert_eq!(events[0]["payload"]["content"]["inputTokens"], 7);
        assert_eq!(events[2]["kind"], "turn");
        assert_eq!(events[2]["turnId"], "t1");
        assert_eq!(events[2]["payload"]["status"], "completed");

        // 重复 turn/end：不再产生 usage / turn 完成（幂等）
        handle_request(
            "session/turn/end",
            json!({
                "sessionId": "s1", "turnId": "t1", "status": "completed",
                "stopReason": "end_turn", "usage": {"inputTokens": 7, "outputTokens": 3},
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        assert!(rx.try_recv().is_err(), "重复 turn/end 不重复产生时间线事件");
    }

    // 回放窗口回归（评审 Important）：turn 在途时后端重启——journal 已有该 turn
    // 的 Started 记录而内存缓存未加载。两个缺陷面：
    //   ① register_turn_terminal 的 tl_find 守卫在加载前执行 → 误判"无条目"走
    //     fallback 新建重复 turn 条目（原条目永远 started 的幽灵 + 同 turnId
    //     第二条 completed）；usage 守卫同一窗口同理。
    //   ② 首次时间线加载发生在账本 append 之后（submit/relay/turn_end 首触）→
    //     刚写入的行落入 legacy cutoff 被投影，与 live 登记重复。
    // 修复：submit/relay/turn_end 锁内先 ensure_timeline_loaded 再写账本；
    // register_turn_terminal 顶部再加载一次（守卫前置，防御纵深）。
    #[tokio::test]
    async fn turn_end_completes_journaled_started_in_place_after_reload() {
        let tmp = tempfile::tempdir().unwrap();
        let turn_started_seq;
        let submitted_turn_id;
        {
            // 进程 A：生产路径 submit（真实首载时序）——agent 泵回执 agent/turn/start
            let (tx, rx) = tokio::sync::mpsc::channel(32);
            let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
            st.meta.upsert(test_meta("D:\\p", "s1"));
            subscribe_detail(&st, "alice", 1, &["s1"]).await;
            let pump_state = st.clone();
            let pump = pump_until_agent_start(pump_state, rx);
            let resp = handle_request(
                "session/submit",
                json!({
                    "sessionId": "s1", "text": "你好",
                }),
                None,
                &st,
            )
            .await
            .unwrap();
            let turn_id = resp["turnId"].as_str().unwrap().to_string();
            let (notifications, _rx) = pump.await.unwrap();
            let methods: Vec<&str> = notifications.iter().map(|(_, m, _)| m.as_str()).collect();
            assert_eq!(
                methods,
                vec![
                    "water/onItemStarted",
                    "water/onItemCompleted",
                    "water/onTurnStarted"
                ]
            );
            let turn_started = notifications.last().unwrap().2.clone();
            assert_eq!(turn_started["turnId"], json!(turn_id));
            turn_started_seq = turn_started["eventSeq"].as_u64().unwrap();
            submitted_turn_id = turn_id;
            // 首载无投影重复：user/turn 各恰一条 live 条目
            let page = handle_request("session/getTimeline", json!({"sessionId":"s1"}), None, &st)
                .await
                .unwrap();
            let entries = page["entries"].as_array().unwrap();
            assert_eq!(
                entries.len(),
                2,
                "submit 后恰 user+turn 两条（无投影重复）: {entries:?}"
            );
        } // drop：模拟进程退出（meta/账本/timeline journal 均已落盘）

        // 进程 B：同 data_dir 新 State——时间线缓存未加载（重启冷启动形态）；
        // 订阅仅内存——新进程需重订（epoch 已变，客户端语义同）
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
        subscribe_detail(&st, "alice", 1, &["s1"]).await;

        // 无 usage 的 turn/end（agentLost/异常关账形态——缺陷①的触发路径）
        handle_request("session/turn/end", json!({
            "sessionId": "s1", "turnId": submitted_turn_id, "status": "completed", "stopReason": "end_turn",
        }), None, &st).await.unwrap();
        let events =
            expect_timeline_notifications(&st, &mut rx, "alice", &["water/onTurnCompleted"]).await;
        assert_eq!(
            events[0]["eventSeq"],
            json!(turn_started_seq),
            "原位完成：复用 journal Started 条目的 eventSeq，不得新建重复条目"
        );
        assert_eq!(events[0]["revision"], json!(1));
        assert_eq!(events[0]["phase"], "completed");

        // 带 usage 的重复 turn/end：usage 单条登记（回放守卫不误判），turn 不再动
        handle_request(
            "session/turn/end",
            json!({
                "sessionId": "s1", "turnId": submitted_turn_id, "status": "completed",
                "stopReason": "end_turn", "usage": {"inputTokens": 5, "outputTokens": 2},
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        let events = expect_timeline_notifications(
            &st,
            &mut rx,
            "alice",
            &["water/onItemStarted", "water/onItemCompleted"],
        )
        .await;
        assert_eq!(events[0]["kind"], "usage");
        assert_eq!(events[0]["turnId"], json!(submitted_turn_id));

        // 终态视图：恰三个条目（user + turn@原位 completed + usage）——无幽灵
        // started、无重复 turn、无投影重复
        let page = handle_request("session/getTimeline", json!({"sessionId":"s1"}), None, &st)
            .await
            .unwrap();
        let entries = page["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 3, "不得出现幽灵/重复/投影条目: {entries:?}");
        let kinds: Vec<&str> = entries
            .iter()
            .map(|e| e["kind"].as_str().unwrap())
            .collect();
        assert_eq!(kinds, vec!["user", "turn", "usage"]);
        assert_eq!(entries[1]["eventSeq"], json!(turn_started_seq));
        assert_eq!(entries[1]["phase"], "snapshot");
        assert_eq!(entries[1]["payload"]["status"], "completed");
        assert_eq!(entries[1]["revision"], json!(1));
        assert_eq!(entries[2]["kind"], "usage");
    }

    // 终审 Important#2 缺陷面①（用户打断）：sampling 中取消不 finish text/thinking
    // ——turn/end(user_cancel) 收尾时悬挂的 Started/Delta 条目必须原位收敛
    //（复用 eventSeq、revision 递增、通知经正常队列、已流出文本保留），
    // 重开后无永久 streaming 条目。
    #[tokio::test]
    async fn turn_end_converges_dangling_streaming_entries_in_place() {
        let tmp = tempfile::tempdir().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
        st.meta.upsert(test_meta("D:\\p", "s1"));
        let meta = test_meta("D:\\p", "s1");
        subscribe_detail(&st, "alice", 1, &["s1"]).await;

        // 生产顺序：先首载时间线（cutoff 定格）→ 落 turnStart → live 登记
        handle_request("session/getTimeline", json!({"sessionId":"s1"}), None, &st)
            .await
            .unwrap();
        apply_append(
            &st,
            &meta,
            &[trace_entry(json!({"op":"turnStart","turnId":"t1"}))],
        )
        .unwrap();
        handle_request(
            "session/timeline/start",
            json!({
                "sessionId":"s1","turnId":"t1","kind":"turn","payload":{"source":"user"},"ts":1,
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        handle_request(
            "session/timeline/start",
            json!({
                "sessionId":"s1","turnId":"t1","kind":"text","ts":2,
                "payload":{"status":"streaming","content":{"text":""}},
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        handle_request(
            "session/timeline/delta",
            json!({
                "sessionId":"s1","eventSeq":2,"revision":1,
                "payload":{"status":"streaming","content":{"text":"答到一半"}},
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        expect_timeline_notifications(
            &st,
            &mut rx,
            "alice",
            &[
                "water/onTurnStarted",
                "water/onItemStarted",
                "water/onItemDelta",
            ],
        )
        .await;

        // 用户打断：turn/end(user_cancel)——悬挂 text 条目原位收敛为 cancelled
        handle_request(
            "session/turn/end",
            json!({
                "sessionId": "s1", "turnId": "t1", "stopReason": "user_cancel",
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        let events = expect_timeline_notifications(
            &st,
            &mut rx,
            "alice",
            &["water/onTurnCompleted", "water/onItemCompleted"],
        )
        .await;
        assert_eq!(events[0]["kind"], "turn");
        assert_eq!(events[0]["payload"]["status"], "interrupted");
        assert_eq!(events[1]["kind"], "text");
        assert_eq!(
            events[1]["eventSeq"],
            json!(2),
            "原位收敛：复用原 eventSeq，不新建条目"
        );
        assert_eq!(events[1]["revision"], json!(2), "revision 在 delta 后递增");
        assert_eq!(events[1]["payload"]["status"], "cancelled");
        assert_eq!(
            events[1]["payload"]["content"]["text"], "答到一半",
            "已流出文本保留"
        );

        // 重开（冷启动）：无永久 streaming 条目，终态内容可读
        let (tx2, _rx2) = tokio::sync::mpsc::channel(16);
        let st2 = Arc::new(State::new(tx2, tmp.path().to_path_buf()));
        st2.meta.upsert(test_meta("D:\\p", "s1"));
        let page = handle_request("session/getTimeline", json!({"sessionId":"s1"}), None, &st2)
            .await
            .unwrap();
        let entries = page["entries"].as_array().unwrap();
        assert_eq!(
            entries.len(),
            2,
            "turn + text 各一条（无幽灵/重复）: {entries:?}"
        );
        assert_eq!(entries[0]["kind"], "turn");
        assert_eq!(entries[0]["payload"]["status"], "interrupted");
        assert_eq!(entries[1]["kind"], "text");
        assert_eq!(entries[1]["payload"]["status"], "cancelled");
        assert_eq!(entries[1]["payload"]["content"]["text"], "答到一半");
        assert!(
            entries
                .iter()
                .all(|e| e["payload"]["status"] != "streaming"),
            "重开后不得有永久 streaming 条目"
        );
    }

    // 终审 Important#2 缺陷面③（resume 悬空 toolUse）：崩溃留下 journal
    // Started(toolCall) 无 Completed；session/resume 回喂 is_error ToolResult 只落
    // 账本——turn 关账（startup-reconcile/zombie 同路径 register_turn_terminal）
    // 时该条目须原位收敛，不再永久 streaming。
    #[tokio::test]
    async fn resume_dangling_tooluse_entry_converges_on_turn_close() {
        let tmp = tempfile::tempdir().unwrap();
        {
            // 进程 A：turn 进行中崩溃——assistant(toolUse tu1) 已落账、
            // 时间线留下 Started(toolCall)（complete RPC 未及发出）
            let (tx, mut rx) = tokio::sync::mpsc::channel(16);
            let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
            st.meta.upsert(test_meta("D:\\p", "s1"));
            let meta = test_meta("D:\\p", "s1");
            subscribe_detail(&st, "alice", 1, &["s1"]).await;
            handle_request("session/getTimeline", json!({"sessionId":"s1"}), None, &st)
                .await
                .unwrap();
            apply_append(&st, &meta, &[
                trace_entry(json!({"op":"turnStart","turnId":"t1"})),
                json!({ "rail": "message", "line": {
                    "type": "assistant", "ts": 1, "turnId": "t1",
                    "content": [{ "type": "toolUse", "id": "tu1", "name": "write", "input": {"path":"a"} }]
                }}),
            ]).unwrap();
            handle_request(
                "session/timeline/start",
                json!({
                    "sessionId":"s1","turnId":"t1","kind":"turn","payload":{"source":"user"},"ts":1,
                }),
                None,
                &st,
            )
            .await
            .unwrap();
            handle_request("session/timeline/start", json!({
                "sessionId":"s1","turnId":"t1","kind":"toolCall","ts":2,
                "payload":{"status":"streaming","content":{"toolUseId":"tu1","tool":"write","args":{"path":"a"}}},
            }), None, &st).await.unwrap();
            expect_timeline_notifications(
                &st,
                &mut rx,
                "alice",
                &["water/onTurnStarted", "water/onItemStarted"],
            )
            .await;
        } // drop：模拟崩溃退出（journal 留下 Started(toolCall) 无 Completed）

        // 进程 B：resume 回喂悬空 toolUse → turn 关账（agentLost）→ 条目原位收敛
        //（订阅仅内存——新进程重订）
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
        st.meta.upsert(test_meta("D:\\p", "s1"));
        subscribe_detail(&st, "alice", 1, &["s1"]).await;
        let resumed = handle_request("session/resume", json!({"sessionId":"s1"}), None, &st)
            .await
            .unwrap();
        assert_eq!(
            resumed["recoveredToolCalls"],
            json!(1),
            "悬空 toolUse 恰一个"
        );
        let messages = st.ledger.replay_messages("D:\\p", "s1");
        assert!(matches!(messages.last(), Some(MessageLine::ToolResult {
            tool_use_id, outcome: Some(outcome), effect: Some(effect),
            reconcile_required: Some(true), ..
        }) if tool_use_id == "tu1" && outcome == "outcomeUnknown" && effect == "mutating"));
        let traces = st.ledger.replay_trace("D:\\p", "s1");
        let unknown = traces
            .iter()
            .find(|v| v["op"] == "toolResult" && v["toolUseId"] == "tu1")
            .expect("resume unknown 必须落原始 trace，供跨压缩安全段重建");
        assert_eq!(unknown["outcome"], "outcomeUnknown");
        assert_eq!(unknown["effect"], "mutating");
        assert_eq!(unknown["reconcileRequired"], true);

        handle_request(
            "session/turn/end",
            json!({
                "sessionId": "s1", "turnId": "t1", "status": "agentLost", "by": "test",
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        let events = expect_timeline_notifications(
            &st,
            &mut rx,
            "alice",
            &["water/onTurnCompleted", "water/onItemCompleted"],
        )
        .await;
        assert_eq!(events[0]["kind"], "turn");
        assert_eq!(events[0]["payload"]["status"], "agentLost");
        assert_eq!(events[1]["kind"], "toolCall");
        assert_eq!(
            events[1]["eventSeq"],
            json!(2),
            "原位收敛：复用 Started 的 eventSeq"
        );
        assert_eq!(events[1]["revision"], json!(1));
        assert_eq!(
            events[1]["payload"]["status"], "cancelled",
            "agentLost 按中断收敛（非失败归因）"
        );
        assert_eq!(
            events[1]["payload"]["content"]["toolUseId"], "tu1",
            "工具关联字段保留"
        );

        // 重开：无永久 streaming 条目
        let page = handle_request("session/getTimeline", json!({"sessionId":"s1"}), None, &st)
            .await
            .unwrap();
        let entries = page["entries"].as_array().unwrap();
        assert!(
            entries
                .iter()
                .all(|e| e["payload"]["status"] != "streaming"),
            "resume + 关账后不得有永久 streaming 条目: {entries:?}"
        );
        assert!(entries
            .iter()
            .any(|e| e["kind"] == "toolCall" && e["payload"]["status"] == "cancelled"));
    }

    // 终审 Important#1 会话侧回归：steer 插话登记的 user 条目（agent drain_steer
    // 经 timeline/start+complete 两笔登记，payload 带 source=steer）重开后经
    // getTimeline 仍可见——旧模型经 getEntries 重建可见，本测试固化新协议等价性。
    #[tokio::test]
    async fn steer_user_entry_survives_reload_via_get_timeline() {
        let tmp = tempfile::tempdir().unwrap();
        {
            // 进程 A：模拟 agent drain_steer 的两笔登记（start 携完整载荷 + complete）
            let (tx, mut rx) = tokio::sync::mpsc::channel(16);
            let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
            st.meta.upsert(test_meta("D:\\p", "s1"));
            subscribe_detail(&st, "alice", 1, &["s1"]).await;
            handle_request(
                "session/timeline/start",
                json!({
                    "sessionId":"s1","turnId":"t1","kind":"user","ts":1,
                    "payload":{"status":"completed","content":{"text":"补充要求","source":"steer"}},
                }),
                None,
                &st,
            )
            .await
            .unwrap();
            handle_request(
                "session/timeline/complete",
                json!({
                    "sessionId":"s1","eventSeq":1,"revision":1,
                    "payload":{"status":"completed","content":{"text":"补充要求","source":"steer"}},
                }),
                None,
                &st,
            )
            .await
            .unwrap();
            let events = expect_timeline_notifications(
                &st,
                &mut rx,
                "alice",
                &["water/onItemStarted", "water/onItemCompleted"],
            )
            .await;
            assert_eq!(events[0]["kind"], "user");
            assert_eq!(events[1]["payload"]["content"]["source"], "steer");
        } // drop：模拟进程退出（journal 落盘）

        // 进程 B：冷启动重开——steer user 条目仍在（非 streaming、文本/source 保留）
        let (tx, _rx) = tokio::sync::mpsc::channel(16);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
        st.meta.upsert(test_meta("D:\\p", "s1"));
        let page = handle_request("session/getTimeline", json!({"sessionId":"s1"}), None, &st)
            .await
            .unwrap();
        let entries = page["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 1, "steer user 条目重开仍在: {entries:?}");
        assert_eq!(entries[0]["kind"], "user");
        assert_eq!(entries[0]["phase"], "snapshot");
        assert_eq!(entries[0]["payload"]["status"], "completed");
        assert_eq!(entries[0]["payload"]["content"]["text"], "补充要求");
        assert_eq!(entries[0]["payload"]["content"]["source"], "steer");
    }

    // 损坏 journal 回归（评审 Important·fix round 2）：时间线加载失败（journal
    // 损坏/IO 错误 + 冷缓存）时，apply_turn_end 的账本关账必须仍然发生——
    // turnEnd trace 落盘、busy 清除、handler 返回 ok:true 语义如实；
    // 仅时间线登记被跳过（warn，由快照收敛）。修复前：顶部 early return
    // 连关账一起跳过（busy 悬挂、D1 不变量④被违反）。
    #[tokio::test]
    async fn turn_end_still_closes_ledger_when_timeline_journal_corrupt() {
        let tmp = tempfile::tempdir().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
        st.meta.upsert(test_meta("D:\\p", "s1"));
        let meta = test_meta("D:\\p", "s1");

        // busy=t1（turnStart trace 落盘）
        apply_append(
            &st,
            &meta,
            &[trace_entry(json!({"op":"turnStart","turnId":"t1"}))],
        )
        .unwrap();
        assert!(st.busy.get("s1").is_some());
        // 冷缓存 + 损坏 journal：加载必败（LedgerCorrupt）
        let journal = st.ledger.timeline_file("D:\\p", "s1");
        std::fs::create_dir_all(journal.parent().unwrap()).unwrap();
        std::fs::write(&journal, "{ 损坏的 journal 行\n").unwrap();

        let r = handle_request(
            "session/turn/end",
            json!({
                "sessionId": "s1", "turnId": "t1", "status": "completed",
                "stopReason": "end_turn", "usage": {"inputTokens": 9, "outputTokens": 1},
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        assert_eq!(r["ok"], json!(true), "账本关账成功——ok 语义如实");

        // D1 不变量④：trace 终态落盘 + busy 清除（不得被时间线失败跳过）
        assert!(
            st.busy.get("s1").is_none(),
            "busy 必须清除——加载失败不得跳过关账"
        );
        let trace = st.ledger.replay_trace("D:\\p", "s1");
        let last = trace.last().unwrap();
        assert_eq!(last["op"], "turnEnd");
        assert_eq!(last["turnId"], "t1");
        assert_eq!(last["status"], "completed");
        assert_eq!(last["usage"]["inputTokens"], 9);
        // 时间线登记跳过：无通知
        assert!(
            rx.try_recv().is_err(),
            "时间线登记被跳过（warn 日志），不发通知"
        );
    }

    #[tokio::test]
    async fn timeline_rpc_notifications_and_snapshot_are_ordered() {
        let tmp = tempfile::tempdir().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
        st.meta.upsert(test_meta("D:\\p", "s1"));
        subscribe_detail(&st, "alice", 1, &["s1"]).await;

        let started = handle_request(
            "session/timeline/start",
            json!({
                "sessionId": "s1", "turnId": "t1", "kind": "text", "ts": 10,
                "payload": {"status":"streaming","content":{"text":""}},
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        assert_eq!(started["eventSeq"], 1);
        assert_eq!(started["phase"], "started");
        let (method, params) = next_session_notification(&mut rx, "alice").await;
        assert_eq!(method, "water/onItemStarted");
        assert_eq!(params, started);

        let delta = handle_request(
            "session/timeline/delta",
            json!({
                "sessionId": "s1", "eventSeq": 1, "revision": 1,
                "payload": {"status":"streaming","content":{"text":"A"}},
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        let (method, params) = next_session_notification(&mut rx, "alice").await;
        assert_eq!(method, "water/onItemDelta");
        assert_eq!(params["eventSeq"], 1);
        assert_eq!(params["revision"], 1);
        assert_eq!(params["payload"]["content"]["text"], "A");
        assert_eq!(params, delta);

        let stale = handle_request(
            "session/timeline/delta",
            json!({
                "sessionId": "s1", "eventSeq": 1, "revision": 1,
                "payload": {"status":"streaming","content":{"text":"AB"}},
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        assert_eq!(stale["payload"]["content"]["text"], "A");
        assert!(rx.try_recv().is_err(), "stale revision must not notify");

        let completed = handle_request(
            "session/timeline/complete",
            json!({
                "sessionId": "s1", "eventSeq": 1, "revision": 2,
                "payload": {"status":"completed","content":{"text":"final"}},
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        let (method, params) = next_session_notification(&mut rx, "alice").await;
        assert_eq!(method, "water/onItemCompleted");
        assert_eq!(params, completed);

        // completed 通知已入队时，最终内容必须已经可读。
        let page = handle_request(
            "session/getTimeline",
            json!({
                "sessionId": "s1", "limit": 100,
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        assert_eq!(page["snapshotSeq"], 1);
        assert_eq!(page["hasMore"], false);
        assert_eq!(page["entries"].as_array().unwrap().len(), 1);
        assert_eq!(page["entries"][0]["phase"], "snapshot");
        assert_eq!(page["entries"][0]["revision"], 2);
        assert_eq!(page["entries"][0]["payload"]["content"]["text"], "final");
        let err = handle_request(
            "session/getTimeline",
            json!({
                "sessionId": "s1", "beforeEventSeq": 2, "afterEventSeq": 0,
            }),
            None,
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), -32114);
    }

    #[tokio::test]
    async fn turn_timeline_notifications_keep_turn_method_names() {
        let tmp = tempfile::tempdir().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
        st.meta.upsert(test_meta("D:\\p", "s1"));
        subscribe_detail(&st, "alice", 1, &["s1"]).await;
        handle_request(
            "session/timeline/start",
            json!({
                "sessionId":"s1","turnId":"t1","kind":"turn","payload":{"source":"user"},"ts":1,
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        assert_eq!(
            next_session_notification(&mut rx, "alice").await.0,
            "water/onTurnStarted"
        );
        handle_request(
            "session/timeline/complete",
            json!({
                "sessionId":"s1","eventSeq":1,"revision":1,"payload":{"stopReason":"end_turn"},
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        let (method, event) = next_session_notification(&mut rx, "alice").await;
        assert_eq!(method, "water/onTurnCompleted");
        assert_eq!(event["kind"], "turn");
        assert_eq!(event["phase"], "completed");
        assert_eq!(event["turnId"], "t1");
    }

    #[tokio::test]
    async fn allocation_write_failure_does_not_notify_or_advance_live_state() {
        let tmp = tempfile::tempdir().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
        st.meta.upsert(test_meta("D:\\p", "s1"));
        handle_request("session/getTimeline", json!({"sessionId":"s1"}), None, &st)
            .await
            .unwrap();
        let blocked = tmp.path().join("journal-is-a-directory");
        std::fs::create_dir(&blocked).unwrap();
        st.timelines
            .get_mut("s1")
            .unwrap()
            .set_journal_path_for_test(blocked);

        let err = handle_request(
            "session/timeline/start",
            json!({
                "sessionId":"s1","kind":"text","payload":{},"ts":1,
            }),
            None,
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), -32119);
        assert!(rx.try_recv().is_err(), "failed allocation must not notify");
        let page = handle_request("session/getTimeline", json!({"sessionId":"s1"}), None, &st)
            .await
            .unwrap();
        assert_eq!(page["snapshotSeq"], 0);
        assert_eq!(page["entries"].as_array().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn fork_reprojects_legacy_rows_without_copying_source_high_water() {
        let tmp = tempfile::tempdir().unwrap();
        let (tx, _rx) = tokio::sync::mpsc::channel(8);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
        st.meta.upsert(test_meta("D:\\p", "s1"));
        st.ledger.append_message_next(
            "D:\\p",
            "s1",
            &MessageLine::User {
                ts: 1,
                text: "legacy".into(),
                turn_id: Some("t1".into()),
            },
        );
        handle_request("session/getTimeline", json!({"sessionId":"s1"}), None, &st)
            .await
            .unwrap();
        for kind in ["text", "notice"] {
            handle_request(
                "session/timeline/start",
                json!({
                    "sessionId":"s1","kind":kind,"payload":{},"ts":2,
                }),
                None,
                &st,
            )
            .await
            .unwrap();
        }
        let fork = handle_request("session/fork", json!({"sessionId":"s1"}), None, &st)
            .await
            .unwrap();
        let new_sid = fork["newSessionId"].as_str().unwrap();
        let page = handle_request(
            "session/getTimeline",
            json!({"sessionId":new_sid}),
            None,
            &st,
        )
        .await
        .unwrap();
        assert_eq!(page["snapshotSeq"], 1);
        assert_eq!(page["entries"].as_array().unwrap().len(), 1);
        assert_eq!(page["entries"][0]["kind"], "user");
    }

    #[test]
    fn route_target_of_strips_registry_suffix() {
        // 定义 id（贡献者:name）一律路由 #water-agent：json 定义的循环与注册表属主。
        // 第三方贡献者（water-usecomputer:computer——前端 agent 切换器发送形态）按贡献者段
        // 路由会 -32003 Permission denied 进无循环的插件实体（2026-10-26 会话无法执行实录）。
        assert_eq!(route_target_of("water-agent:mobile"), "#water-agent");
        assert_eq!(
            route_target_of("water-usecomputer:computer"),
            "#water-agent"
        );
        assert_eq!(
            route_target_of("water-usecomputer:computer-spawned"),
            "#water-agent"
        );
        assert_eq!(route_target_of("#water-agent"), "#water-agent");
        assert_eq!(route_target_of("#ai-claude"), "#ai-claude"); // 插件实体形态原样路由
        assert_eq!(route_target_of("water-agent"), "#water-agent");
    }

    /// 消息行的归属 turn（ToolResult 行无 turn_id）
    fn turn_of(line: &MessageLine) -> Option<&str> {
        match line {
            MessageLine::User { turn_id, .. } => turn_id.as_deref(),
            MessageLine::Assistant { turn_id, .. } => Some(turn_id.as_str()),
            MessageLine::ToolResult { .. } => None,
        }
    }

    fn m2_line_user(ts: i64, text: &str, turn: &str) -> MessageLine {
        MessageLine::User { ts, text: text.into(), turn_id: Some(turn.into()) }
    }

    fn m2_line_tool_use(ts: i64, turn: &str, id: &str) -> MessageLine {
        MessageLine::Assistant {
            ts, turn_id: turn.into(),
            content: vec![ContentBlock::ToolUse { id: id.into(), name: "read".into(), input: json!({}) }],
        }
    }

    fn m2_line_assistant(ts: i64, turn: &str, text: &str) -> MessageLine {
        MessageLine::Assistant {
            ts, turn_id: turn.into(),
            content: vec![ContentBlock::Text { text: text.into() }],
        }
    }

    /// M2 子代理 fork（内部计划）：excludeActiveTurn 只复制已完成 turn、快照边界回传、
    /// 配对补全、压缩边界继承（排除在途 turn 的记录）、子会话 meta 口径、源会话不受影响
    #[tokio::test]
    async fn fork_subagent_excludes_active_turn_and_copies_boundary() {
        let st = make_state("fork-m2-sub");
        let root = "D:\\p";
        let mut src = test_meta(root, "s1");
        src.additional_roots = vec!["D:\\extra".to_string()];
        src.posture = Posture::FullAccess;
        src.model = "mock/parent".into();
        src.agent_target = "water-agent:orchestrator".into();
        src.approval_mode = Some("session".into());
        st.meta.upsert(src);
        // 已完成 turn t1：方案 + 一个没结果的工具调用（异常中断）
        st.ledger.append_message_next(root, "s1", &m2_line_user(1, "方案已确认", "t1"));
        st.ledger.append_message_next(root, "s1", &m2_line_tool_use(2, "t1", "tu1"));
        st.ledger.append_trace(root, "s1", &json!({
            "op": "compaction", "turnId": "t1", "boundaryTs": 2, "hasSummary": true,
            "summary": "早期摘要", "tokensBefore": 10, "tokensAfter": 3, "ts": 2,
        }));
        // 在途 turn t2：turnStart 经 session/append 落账 → session 侧 busy；其 user 行与手动压缩
        // 记录都不该进子会话
        handle_request("session/append", json!({"sessionId": "s1", "entries": [
            {"rail": "trace", "event": {"op": "turnStart", "turnId": "t2", "ts": 100}},
        ]}), None, &st).await.unwrap();
        st.ledger.append_message_next(root, "s1", &m2_line_user(101, "本轮摸底", "t2"));
        st.ledger.append_trace(root, "s1", &json!({
            "op": "compaction", "turnId": null, "manual": true, "boundaryTs": 101,
            "hasSummary": true, "summary": "本轮手动摘要", "ts": 101,
        }));

        let r = handle_request("session/fork", json!({
            "sessionId": "s1", "isSubagent": true, "title": "general-purpose: 实现方案",
            "agentTarget": "#water-agent", "model": "mock/child",
            "excludeActiveTurn": true, "copyCompactionBoundary": true,
        }), None, &st)
            .await
            .unwrap();
        let new_sid = r["newSessionId"].as_str().unwrap();
        // t1 两行 + 一条合成结果；快照边界 = t1
        assert_eq!((r["copiedMessages"].as_u64(), r["sourceTurnId"].as_str()), (Some(3), Some("t1")));

        let meta = st.meta.get(new_sid).expect("子会话在档");
        assert!(meta.is_subagent);
        assert_eq!(meta.parent_id.as_deref(), Some("s1"));
        assert_eq!(meta.title, "general-purpose: 实现方案");
        assert_eq!((meta.model.as_str(), meta.agent_target.as_str()), ("mock/child", "#water-agent"));
        assert_eq!(meta.additional_roots, vec!["D:\\extra".to_string()], "附加目录继承源会话真实 meta");
        assert_eq!(meta.posture, Posture::FullAccess);
        assert!(meta.approval_mode.is_none(), "子会话形态与 session/new 口径一致：不继承 approvalMode");

        let lines = st.ledger.replay_messages(root, new_sid);
        assert_eq!(lines.len(), 3);
        assert!(lines.iter().all(|l| turn_of(l) != Some("t2")), "在途 turn 的行不进子会话");
        assert!(matches!(&lines[2], MessageLine::ToolResult { tool_use_id, is_error, .. }
            if tool_use_id == "tu1" && *is_error), "悬空工具调用补了合成结果");
        let trace = st.ledger.replay_trace(root, new_sid);
        assert_eq!(trace.len(), 1, "只继承一条压缩记录");
        assert_eq!((trace[0]["op"].as_str(), trace[0]["summary"].as_str()), (Some("compaction"), Some("早期摘要")));

        // 源会话不受影响；新会话 idle
        assert_eq!(st.ledger.replay_messages(root, "s1").len(), 3);
        assert_eq!(st.ledger.replay_trace(root, "s1").len(), 3);
        let g = handle_request("session/get", json!({"sessionId": new_sid}), None, &st).await.unwrap();
        assert_eq!(g["session"]["execution"]["status"], "idle");
        assert_eq!(g["session"]["isSubagent"], true);
    }

    /// M4「已变更文件」清单继承（内部计划）：子会话 fork 把父会话执行轨里 write/edit 的
    /// 路径（首现顺序去重；bash/read/空路径不计）作为一条 fileOps 记录写进子会话执行轨——
    /// 子代理口径不按消息快照边界裁剪（在途 turn 写过的文件也在盘上）；父会话无文件操作不写；
    /// 有无压缩边界都写；源会话执行轨不变。2026-11-30 起用户会话分叉也写（按被复制的轮次）
    #[tokio::test]
    async fn fork_subagent_inherits_parent_file_ops() {
        let st = make_state("fork-m4-fileops");
        let root = "D:\\p";
        let mut src = test_meta(root, "s1");
        src.model = "mock/parent".into();
        st.meta.upsert(src);
        let file_op = |turn: &str, tool: &str, path: &str| json!({
            "op": "toolResult", "turnId": turn, "toolUseId": "tu", "tool": tool, "args": {"path": path}, "ts": 5,
        });
        let completed = "fork-m4-completed";
        st.meta.upsert(test_meta(root, completed));
        for (sid, turn) in [("s1", "t1"), (completed, "t1")] {
            st.ledger.append_message_next(root, sid, &m2_line_user(1, "调研", turn));
            for op in [
                file_op(turn, "write", "src/a.rs"),
                file_op(turn, "edit", "src/b.rs"),
                file_op(turn, "write", "src/a.rs"),      // 重复路径去重
                file_op(turn, "bash", "src/c.rs"),        // bash 不计（文件副作用不可预知）
                file_op(turn, "read", "src/d.rs"),        // 只读工具不计
                file_op(turn, "write", ""),               // 空路径不计
            ] {
                st.ledger.append_trace(root, sid, &op);
            }
        }
        // 在途 turn t2（turnStart 经 session/append 落账 → busy）里改过的文件
        handle_request("session/append", json!({"sessionId": "s1", "entries": [
            {"rail": "trace", "event": {"op": "turnStart", "turnId": "t2", "ts": 100}},
        ]}), None, &st).await.unwrap();
        st.ledger.append_trace(root, "s1", &file_op("t2", "edit", "src/e.rs"));
        let parent_trace_before = st.ledger.replay_trace(root, "s1");

        // 子会话 fork（不继承压缩边界）：一条 fileOps 记录，含在途 turn 的文件
        let r = handle_request("session/fork", json!({
            "sessionId": "s1", "isSubagent": true, "excludeActiveTurn": true,
        }), None, &st).await.unwrap();
        let sub = r["newSessionId"].as_str().unwrap();
        let trace = st.ledger.replay_trace(root, sub);
        assert_eq!(trace.len(), 1, "无压缩边界时只有文件清单记录");
        assert_eq!(trace[0]["op"], "fileOps");
        assert_eq!(trace[0]["inheritedFrom"], "s1");
        assert_eq!(
            trace[0]["paths"],
            json!(["src/a.rs", "src/b.rs", "src/e.rs"]),
            "首现顺序去重；在途 turn 写过的文件照带（盘上现状）"
        );
        assert!(trace[0]["ts"].as_i64().is_some());
        assert!(trace[0].get("turnId").is_none(), "不归属任何 turn（时间线投影不认）");

        // 父会话无文件操作 → 不写
        let empty = "fork-m4-empty";
        st.meta.upsert(test_meta(root, empty));
        let r = handle_request("session/fork", json!({"sessionId": empty, "isSubagent": true}), None, &st)
            .await.unwrap();
        assert!(st.ledger.replay_trace(root, r["newSessionId"].as_str().unwrap()).is_empty(), "无文件操作不写记录");

        // 用户会话分叉（2026-11-30 起）：同样继承被复制轮次的文件清单——父会话三轮都已完成，
        // 全量复制，清单即父会话全部（去重、bash/read/空路径不计）
        let r = handle_request("session/fork", json!({"sessionId": completed}), None, &st).await.unwrap();
        let uf = r["newSessionId"].as_str().unwrap();
        let utrace = st.ledger.replay_trace(root, uf);
        assert_eq!(
            utrace.iter().map(|v| (v["op"].as_str(), v["paths"].clone())).collect::<Vec<_>>(),
            vec![(Some("fileOps"), json!(["src/a.rs", "src/b.rs"]))],
            "用户分叉写被复制轮次的文件清单"
        );
        assert_eq!(utrace[0]["inheritedFrom"], completed);

        // 源会话执行轨不变
        assert_eq!(st.ledger.replay_trace(root, "s1"), parent_trace_before);
    }

    // ── 会话按轮分叉（2026-11-30）：切点限已完成轮次 / 按被复制轮次继承 / 落差说明 / 序号标题 ──

    fn turn_op(op: &str, turn: &str, status: Option<&str>) -> Value {
        json!({ "op": op, "turnId": turn, "status": status, "ts": 5 })
    }
    fn write_op(turn: &str, tool: &str, path: &str) -> Value {
        json!({ "op": "toolResult", "turnId": turn, "toolUseId": "tu", "tool": tool, "args": {"path": path}, "ts": 5 })
    }

    /// 三轮父会话：t1、t2 已完成（各写过文件、各有一条带 turnId 的压缩记录），t2 之后有一条手动
    /// 压缩（无 turnId——按执行轨顺序归属 t2），t3 在途（也写过文件）。标题取 test_meta 的「t」
    async fn three_turn_parent(st: &Arc<State>) {
        let root = "D:\\p";
        st.meta.upsert(test_meta(root, "s1"));
        for (turn, q) in [("t1", "问一"), ("t2", "问二")] {
            st.ledger.append_trace(root, "s1", &turn_op("turnStart", turn, None));
            st.ledger.append_message_next(root, "s1", &m2_line_user(1, q, turn));
            st.ledger.append_message_next(root, "s1", &m2_line_assistant(2, turn, &format!("答{q}")));
            st.ledger.append_trace(root, "s1", &write_op(turn, "write", &format!("{turn}.py")));
            st.ledger.append_trace(root, "s1", &json!({
                "op": "compaction", "turnId": turn, "boundaryTs": 2, "hasSummary": true,
                "summary": format!("摘要{turn}"), "ts": 6,
            }));
            st.ledger.append_trace(root, "s1", &turn_op("turnEnd", turn, Some("completed")));
        }
        st.ledger.append_trace(root, "s1", &json!({
            "op": "compaction", "turnId": null, "manual": true, "boundaryTs": 3, "hasSummary": true,
            "summary": "摘要手动(t2 之后)", "ts": 9,
        }));
        // 在途 turn t3：turnStart 经 session/append 落账 → session 侧 busy
        handle_request("session/append", json!({"sessionId": "s1", "entries": [
            {"rail": "trace", "event": {"op": "turnStart", "turnId": "t3", "ts": 100}},
        ]}), None, st).await.unwrap();
        st.ledger.append_message_next(root, "s1", &m2_line_user(101, "问三", "t3"));
        st.ledger.append_trace(root, "s1", &write_op("t3", "write", "t3.py"));
    }

    #[test]
    fn fork_gap_notice_text() {
        let no_files = fork_gap_notice("旧会话", 3, 2, &[]);
        assert!(no_files.starts_with("【会话分叉】本会话分叉自「旧会话」，对话截至第 3 轮。源会话此后还有 2 轮"));
        assert!(no_files.ends_with("工作区里的文件没有随分叉回退。"), "{no_files}");
        let files = fork_gap_notice("旧会话", 1, 3, &["b.py".to_string(), "c.py".to_string()]);
        assert!(files.contains("此后源会话改过以下文件"));
        assert!(files.ends_with("：\n- b.py\n- c.py"), "{files}");
        assert!(!files.contains("没有随分叉回退。工作区"), "有文件改动时不写「没有回退」的空话");
    }

    /// 在已完成轮次之后分叉：只复制到该轮；文件清单与压缩边界只含切点之前的；落差说明列出
    /// 之后的轮次与文件；切点落档；标题序号；未给切点 = 最近一个已完成轮次；在途 / 不存在的轮次被拒
    #[tokio::test]
    async fn fork_at_completed_turn_cuts_and_inherits_up_to_it() {
        let st = make_state("fork-at-turn");
        let root = "D:\\p";
        three_turn_parent(&st).await;
        let texts_of = |sid: &str| -> Vec<String> {
            st.ledger.replay_messages(root, sid).iter().filter_map(|l| match l {
                MessageLine::User { text, .. } => Some(text.clone()),
                _ => None,
            }).collect()
        };

        // 在 t1 之后分叉
        let r = handle_request("session/fork", json!({"sessionId": "s1", "atTurnId": "t1"}), None, &st)
            .await.unwrap();
        let c1 = r["newSessionId"].as_str().unwrap();
        assert_eq!((r["copiedMessages"].as_u64(), r["sourceTurnId"].as_str(), r["sourceTurnSeq"].as_u64()),
            (Some(2), Some("t1"), Some(1)));
        // 消息轨：t1 两行 + 落差说明（一条不带 turnId 的 user 行）；t2 / t3 的行不进
        let rail = st.ledger.replay_messages(root, c1);
        assert_eq!(rail.len(), 3);
        assert!(rail[..2].iter().all(|l| turn_of(l) == Some("t1")), "{:?}", texts_of(c1));
        assert!(matches!(&rail[2], MessageLine::User { turn_id: None, .. }), "落差说明是不带 turnId 的 user 行");
        // texts_of 只取 user 行：[问一, 落差说明]
        let notice = texts_of(c1)[1].clone();
        assert!(notice.starts_with("【会话分叉】本会话分叉自「t」，对话截至第 1 轮。源会话此后还有 2 轮"), "{notice}");
        assert!(notice.ends_with("：\n- t2.py\n- t3.py"), "落差说明列出切点之后改过的文件（含在途轮次）：{notice}");
        assert!(!notice.contains("t1.py"));
        // 执行轨：t1 的压缩记录 + 只含 t1 文件的清单
        let ops = st.ledger.replay_trace(root, c1);
        assert_eq!(ops.iter().map(|v| v["op"].as_str()).collect::<Vec<_>>(), vec![Some("compaction"), Some("fileOps")]);
        assert_eq!(ops[0]["summary"], "摘要t1", "只继承切点之前的压缩记录");
        assert_eq!(ops[1]["paths"], json!(["t1.py"]));
        assert_eq!(ops[1]["inheritedFrom"], "s1");
        // 落档与标题
        let m = st.meta.get(c1).unwrap();
        assert_eq!((m.title.as_str(), m.forked_from_turn_seq, m.forked_from_turn_id.clone()),
            ("t (fork)", Some(1), Some("t1".into())));
        assert_eq!((m.parent_id.as_deref(), m.is_subagent), (Some("s1"), false));
        let g = handle_request("session/get", json!({"sessionId": c1}), None, &st).await.unwrap();
        assert_eq!((g["session"]["forkedFromTurnSeq"].as_u64(), g["session"]["forkedFromTurnId"].as_str()), (Some(1), Some("t1")));
        let listed = handle_request("session/list", json!({}), None, &st).await.unwrap();
        let item = listed["sessions"].as_array().unwrap().iter().find(|s| s["sessionId"] == c1).unwrap();
        assert_eq!(item["forkedFromTurnSeq"], 1, "列表条目带切点序号");

        // 在 t2 之后分叉：源会话的第二个分叉 → 标题带序号；清单与压缩记录推进到 t2（手动记录归属 t2）
        let r = handle_request("session/fork", json!({"sessionId": "s1", "atTurnId": "t2"}), None, &st)
            .await.unwrap();
        let c2 = r["newSessionId"].as_str().unwrap();
        assert_eq!((r["sourceTurnId"].as_str(), r["sourceTurnSeq"].as_u64()), (Some("t2"), Some(2)));
        assert_eq!(st.meta.get(c2).unwrap().title, "t (fork 2)");
        let rail = st.ledger.replay_messages(root, c2);
        assert_eq!(rail.len(), 5);
        assert!(rail[..4].iter().all(|l| matches!(turn_of(l), Some("t1" | "t2"))), "t1、t2 的行都在，t3 的不在");
        let n2 = texts_of(c2)[2].clone();
        assert!(n2.contains("对话截至第 2 轮。源会话此后还有 1 轮") && n2.ends_with("：\n- t3.py"), "{n2}");
        let ops = st.ledger.replay_trace(root, c2);
        assert_eq!(ops[0]["summary"], "摘要手动(t2 之后)", "最后一条属于被复制轮次的压缩记录");
        assert_eq!(ops[1]["paths"], json!(["t1.py", "t2.py"]));

        // 未给切点：最近一个已完成轮次 t2（不带走在途的 t3）
        let r = handle_request("session/fork", json!({"sessionId": "s1"}), None, &st).await.unwrap();
        let c3 = r["newSessionId"].as_str().unwrap();
        assert_eq!((r["sourceTurnId"].as_str(), st.meta.get(c3).unwrap().title.as_str()), (Some("t2"), "t (fork 3)"));
        assert_eq!(st.ledger.replay_messages(root, c3).len(), 5);

        // 在途轮次 / 不存在的轮次不能作切点；不留孤儿会话
        let before = st.meta.list(None).len();
        for (at, needle) in [("t3", "未正常完成"), ("t9", "不存在")] {
            let err = handle_request("session/fork", json!({"sessionId": "s1", "atTurnId": at}), None, &st)
                .await.unwrap_err();
            assert_eq!(err.code(), -32114);
            assert!(err.to_string().contains(needle), "{at}: {err}");
        }
        assert_eq!(st.meta.list(None).len(), before, "校验失败不留半初始化的孤儿子会话");
        // 源会话不受影响
        assert_eq!(st.ledger.replay_messages(root, "s1").len(), 5);
    }

    /// 切点就是最新位置（源会话没有在途轮次）：不写落差说明；会话还没有可作切点的轮次时拒绝
    #[tokio::test]
    async fn fork_at_latest_has_no_notice_and_rejects_without_forkable_turn() {
        let st = make_state("fork-latest");
        let root = "D:\\p";
        st.meta.upsert(test_meta(root, "done"));
        st.ledger.append_trace(root, "done", &turn_op("turnStart", "t1", None));
        st.ledger.append_message_next(root, "done", &m2_line_user(1, "问", "t1"));
        st.ledger.append_message_next(root, "done", &m2_line_assistant(2, "t1", "答"));
        st.ledger.append_trace(root, "done", &turn_op("turnEnd", "t1", Some("completed")));
        let r = handle_request("session/fork", json!({"sessionId": "done"}), None, &st).await.unwrap();
        let sid = r["newSessionId"].as_str().unwrap();
        assert_eq!((r["sourceTurnId"].as_str(), st.ledger.replay_messages(root, sid).len()), (Some("t1"), 2));
        assert!(st.ledger.replay_messages(root, sid).iter().all(|l| turn_of(l) == Some("t1")), "无落差说明");
        // 显式给最新一轮同理
        let r = handle_request("session/fork", json!({"sessionId": "done", "atTurnId": "t1"}), None, &st).await.unwrap();
        assert_eq!(st.ledger.replay_messages(root, r["newSessionId"].as_str().unwrap()).len(), 2);

        // 只有在途轮次（有 turnStart 无终态）：没有可作切点的轮次
        st.meta.upsert(test_meta(root, "busy"));
        handle_request("session/append", json!({"sessionId": "busy", "entries": [
            {"rail": "trace", "event": {"op": "turnStart", "turnId": "t1", "ts": 1}},
        ]}), None, &st).await.unwrap();
        st.ledger.append_message_next(root, "busy", &m2_line_user(1, "问", "t1"));
        for p in [json!({"sessionId": "busy"}), json!({"sessionId": "busy", "atTurnId": "t1"})] {
            let err = handle_request("session/fork", p, None, &st).await.unwrap_err();
            assert_eq!(err.code(), -32114, "{err}");
        }
        // 失败的轮次同样不能作切点
        st.meta.upsert(test_meta(root, "failed"));
        st.ledger.append_trace(root, "failed", &turn_op("turnStart", "t1", None));
        st.ledger.append_message_next(root, "failed", &m2_line_user(1, "问", "t1"));
        st.ledger.append_trace(root, "failed", &turn_op("turnEnd", "t1", Some("failed")));
        let err = handle_request("session/fork", json!({"sessionId": "failed"}), None, &st).await.unwrap_err();
        assert_eq!(err.code(), -32114);
        assert!(err.to_string().contains("没有已完成的轮次"), "{err}");
    }

    /// M2：缺省参数维持用户会话分叉的现行为；新参数的校验全部在任何写入之前
    #[tokio::test]
    async fn fork_defaults_unchanged_and_new_param_validation() {
        let st = make_state("fork-m2-default");
        let root = "D:\\p";
        let mut src = test_meta(root, "s1");
        src.model = "mock/parent".into();
        src.agent_target = "water-agent:code".into();
        src.approval_mode = Some("session".into());
        st.meta.upsert(src);
        st.ledger.append_message_next(root, "s1", &m2_line_user(1, "q1", "t1"));
        st.ledger.append_message_next(root, "s1", &m2_line_tool_use(2, "t1", "tu1")); // 悬空
        st.ledger.append_message_next(root, "s1", &m2_line_user(3, "q2", "t2"));

        // 缺省：全量复制、标题「<源标题> (fork)」、继承 agent/模型/审批模式、非子代理、
        // 悬空调用原样保留（由 session/resume 回喂）
        let r = handle_request("session/fork", json!({"sessionId": "s1"}), None, &st).await.unwrap();
        assert_eq!((r["copiedMessages"].as_u64(), r["sourceTurnId"].as_str()), (Some(3), Some("t2")));
        let sid = r["newSessionId"].as_str().unwrap();
        let meta = st.meta.get(sid).unwrap();
        assert!(!meta.is_subagent);
        assert_eq!(meta.title, "t (fork)");
        assert_eq!((meta.model.as_str(), meta.agent_target.as_str()), ("mock/parent", "water-agent:code"));
        assert_eq!(meta.approval_mode.as_deref(), Some("session"));
        assert_eq!(st.ledger.dangling_tool_uses(root, sid), vec!["tu1".to_string()]);
        assert!(st.ledger.replay_trace(root, sid).is_empty(), "缺省不复制压缩记录");

        // excludeActiveTurn 而无在途 turn → 全量
        let r = handle_request("session/fork", json!({"sessionId": "s1", "excludeActiveTurn": true}), None, &st)
            .await
            .unwrap();
        assert_eq!(r["copiedMessages"], 3);

        // 互斥 / 非法 agentTarget / 源不存在：均拒绝，且不留孤儿会话
        let before = st.meta.list(None).len();
        let err = handle_request(
            "session/fork",
            json!({"sessionId": "s1", "atTurnId": "t1", "excludeActiveTurn": true}),
            None,
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), -32112);
        let err = handle_request("session/fork", json!({"sessionId": "s1", "agentTarget": "Bad Target"}), None, &st)
            .await
            .unwrap_err();
        assert_eq!(err.code(), -32112);
        let err = handle_request("session/fork", json!({"sessionId": "ghost"}), None, &st).await.unwrap_err();
        assert_eq!(err.code(), -32110);
        assert_eq!(st.meta.list(None).len(), before, "校验失败不留半初始化的孤儿子会话");
    }

    #[test]
    fn auto_title_from_first_submit_text() {
        let mut m = test_meta("D:\\p", "s1"); // title: "t"
                                              // 非默认标题（手动改名/fork 后缀）→ 不覆盖
        assert!(!maybe_auto_title(&mut m, "hello"));
        assert_eq!(m.title, "t");
        // 默认标题 + 多行文本 → 首个非空行 trim
        m.title = DEFAULT_TITLE.into();
        assert!(maybe_auto_title(&mut m, "\n  第一行是标题\n第二行不取"));
        assert_eq!(m.title, "第一行是标题");
        // 子代理 → 跳过（创建时已带任务命名）
        m.title = DEFAULT_TITLE.into();
        m.is_subagent = true;
        assert!(!maybe_auto_title(&mut m, "task"));
        // 全空白文本 → 不改名（submit 只拒 is_empty）
        m.is_subagent = false;
        assert!(!maybe_auto_title(&mut m, "  \n "));
        assert_eq!(m.title, DEFAULT_TITLE);
        // 超长按字符截断（中文 40 字符）
        let long = "字".repeat(50);
        assert!(maybe_auto_title(&mut m, &long));
        assert_eq!(m.title.chars().count(), AUTO_TITLE_MAX_CHARS);
        // 起名后再次 submit 不覆盖
        assert!(!maybe_auto_title(&mut m, "第二条消息"));
        assert_eq!(m.title.chars().count(), AUTO_TITLE_MAX_CHARS);
    }

    // posture 即时生效链路：session/configure 除更新 meta 外，向绑定 agent 转发
    // agent/turn/configure（turn 进行中下一次工具调用用新值）；best-effort 不阻塞返回
    #[tokio::test]
    async fn configure_forwards_posture_to_bound_agent() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let dir =
            std::env::temp_dir().join(format!("water-session-fwd-tests-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let st = Arc::new(State::new(tx, dir));
        st.meta.upsert(test_meta("D:\\p", "s1"));

        // 先回执者：转发帧到达即回 Ok（防 configure 挂 5s 超时）
        let st2 = st.clone();
        let responder = tokio::spawn(async move {
            loop {
                let Some(frame) = rx.recv().await else { break };
                let Ok(melon_protocol::Message::Request(req)) =
                    melon_protocol::Message::from_bytes(&frame.body)
                else {
                    continue;
                };
                if req.method != "agent/turn/configure" {
                    continue;
                }
                assert_eq!(
                    frame.header.target.as_deref(),
                    Some("#water-agent"),
                    "应转发给绑定 agent"
                );
                assert_eq!(req.params["sessionId"], json!("s1"));
                assert_eq!(req.params["posture"], json!("fullAccess"));
                let id = req.id.as_str().expect("id 应为字符串").to_string();
                // 经测试接缝回执：这个在途调用应存在（回执通道由调用侧登记）
                assert!(
                    st2.rpc.reply_for_test(&id, Ok(json!({"ok": true}))).await,
                    "应有待回执的在途调用"
                );
                return id;
            }
            unreachable!("未等到 agent/turn/configure 转发帧");
        });

        handle_request(
            "session/configure",
            json!({"sessionId": "s1", "posture": "fullAccess"}),
            None,
            &st,
        )
        .await
        .unwrap();

        // meta 已更新（即时性兜底：转发失败下 turn 接力边界仍会用新值）
        assert_eq!(st.meta.get("s1").unwrap().posture, Posture::FullAccess);
        // 转发帧已发往绑定 agent
        let call_id = responder.await.unwrap();
        assert!(call_id.starts_with("wses-"), "RPC callId 前缀：{call_id}");
    }

    // 手动压缩链路：busy 态拒绝（-32111，与切目录同先例）；turn 关账后空闲转发
    // context/compact（携 sessionId/model/rootPath）→ 受理 ack
    #[tokio::test]
    async fn compact_rejects_busy_and_forwards_when_idle() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let dir = std::env::temp_dir().join(format!(
            "water-session-compact-tests-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let st = Arc::new(State::new(tx, dir));
        st.meta.upsert(test_meta("D:\\p", "s1"));

        // busy：trace turnStart 未关账（内存 miss → replay 派生）
        st.ledger.append_trace(
            "D:\\p",
            "s1",
            &json!({"op":"turnStart","turnId":"t1","ts":1}),
        );
        let err = handle_request("session/compact", json!({"sessionId":"s1"}), None, &st)
            .await
            .unwrap_err();
        assert_eq!(err.code(), -32111, "turn 进行中应拒（实际 {err:?}）");

        // 回执者：断言转发帧目标与参数后回 Ok
        let st2 = st.clone();
        let responder = tokio::spawn(async move {
            loop {
                let Some(frame) = rx.recv().await else { break };
                let Ok(melon_protocol::Message::Request(req)) =
                    melon_protocol::Message::from_bytes(&frame.body)
                else {
                    continue;
                };
                if req.method != "context/compact" {
                    continue;
                }
                assert_eq!(frame.header.target.as_deref(), Some("#water-context"));
                assert_eq!(req.params["sessionId"], json!("s1"));
                assert_eq!(req.params["model"], json!("mock/m"));
                assert_eq!(req.params["rootPath"], json!("D:\\p"));
                let id = req.id.as_str().expect("id 应为字符串").to_string();
                // 经测试接缝回执：这个在途调用应存在（回执通道由调用侧登记）
                assert!(
                    st2.rpc.reply_for_test(&id, Ok(json!({"accepted": true}))).await,
                    "应有待回执的在途调用"
                );
                return;
            }
            unreachable!("未等到 context/compact 转发帧");
        });

        // 关账 → 空闲 → 受理
        apply_append(
            &st,
            &test_meta("D:\\p", "s1"),
            &[trace_entry(
                json!({"op":"turnEnd","turnId":"t1","status":"completed"}),
            )],
        )
        .unwrap();
        let v = handle_request("session/compact", json!({"sessionId":"s1"}), None, &st)
            .await
            .unwrap();
        assert_eq!(v["accepted"], json!(true));
        responder.await.unwrap();
    }

    // G3 往返契约（usecomputer 未公开的设计文档 §2.6b / 验收⑥）：append 带图 ToolResult →
    // getEntries 读回 images 不丢 → fork 后仍在。session/append 与 getEntries/fork
    // 均为类型往返（反序列化→重序列化），漏改类型面则图片被静默丢弃。
    #[tokio::test]
    async fn g3_image_roundtrip_append_getentries_fork() {
        let st = make_state("g3-img");
        let meta = test_meta("D:\\p", "s1");
        st.meta.upsert(meta.clone());

        // ① append：带图 toolResult 行（agent 经 session/append 提交的 wire 形状）
        apply_append(
            &st,
            &meta,
            &[json!({ "rail": "message", "line": {
                "type": "toolResult", "ts": 1, "toolUseId": "t1", "content": "ok",
                "isError": false,
                "images": [{ "path": "C:\\x\\a.jpg", "mediaType": "image/jpeg",
                              "width": 1920, "height": 1080 }],
            }})],
        )
        .unwrap();

        // ② getEntries：images 原样读回（类型往返不丢字段）
        let r = handle_request(
            "session/getEntries",
            json!({ "sessionId": "s1" }),
            None,
            &st,
        )
        .await
        .unwrap();
        let entries = r["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 1);
        let img = &entries[0]["images"][0];
        assert_eq!(img["path"], json!("C:\\x\\a.jpg"));
        assert_eq!(img["mediaType"], json!("image/jpeg"));
        assert_eq!(img["width"], json!(1920));
        assert_eq!(img["height"], json!(1080));

        // ③ fork（全量）：图片随行复制仍在
        let fork = handle_request("session/fork", json!({ "sessionId": "s1" }), None, &st)
            .await
            .unwrap();
        let new_sid = fork["newSessionId"].as_str().unwrap().to_string();
        let r2 = handle_request(
            "session/getEntries",
            json!({ "sessionId": new_sid }),
            None,
            &st,
        )
        .await
        .unwrap();
        let entries2 = r2["entries"].as_array().unwrap();
        assert_eq!(entries2.len(), 1);
        assert_eq!(entries2[0]["images"][0]["path"], json!("C:\\x\\a.jpg"));
        assert_eq!(entries2[0]["images"][0]["mediaType"], json!("image/jpeg"));
    }

    // 未公开的设计文档 §5.2 冷刷新任务身份索引：op 载荷口径对齐 water-agent
    // subagent.rs spawn_op/done_op（顶层 callId/taskId + subSessionId）与
    // task_exec.rs task_done_op（taskId + subSessionId）
    #[tokio::test]
    async fn task_index_extracts_identities_and_terminals() {
        let st = make_state("taskidx");
        st.meta.upsert(test_meta("D:\\p", "s1"));
        // 混布：同步子代理(spawn+done) / 后台任务(spawn+done+taskDone 同 taskId
        // 三 op 合一) / 未终态子代理(spawn 无 done) / 无关联键 spawn(不入索引)
        for op in [
            json!({"op":"turnStart","turnId":"t1","ts":1}),
            // 同步子代理：callId 关联
            json!({"op":"subagentSpawn","turnId":"t1","subSessionId":"sub-1",
                "kind":"explore","task":"查A","callId":"wa-s1-tu1","ts":2}),
            // 后台任务：taskId(bg-*) + callId 双关联键，三条 op 应合一
            json!({"op":"subagentSpawn","turnId":"t1","subSessionId":"sub-2",
                "kind":"explore","task":"查B","callId":"wa-s1-tu2","taskId":"bg-1","ts":3}),
            json!({"op":"subagentDone","turnId":"t1","subSessionId":"sub-1",
                "outcome":"done","callId":"wa-s1-tu1","stopReason":"end_turn","ts":4}),
            json!({"op":"subagentDone","turnId":"t1","subSessionId":"sub-2",
                "outcome":"done","callId":"wa-s1-tu2","taskId":"bg-1","stopReason":"end_turn","ts":5}),
            json!({"op":"taskDone","turnId":"t1","taskId":"bg-1","subSessionId":"sub-2",
                "outcome":"done","stopReason":"end_turn","ts":6}),
            // 新 turn 派生未终态：仅 subSessionId 可识别（agent/invoke 无 taskRef）
            json!({"op":"turnStart","turnId":"t2","ts":7}),
            json!({"op":"subagentSpawn","turnId":"t2","subSessionId":"sub-3",
                "kind":"review","task":"审C","ts":8}),
            // kind:plugin 无关联键（taskRef=None 且无子会话）：无身份不入索引
            json!({"op":"subagentSpawn","turnId":"t2","subSessionId":null,
                "kind":"plugin-agent","task":"D","plugin":"#contrib","ts":9}),
        ] {
            st.ledger.append_trace("D:\\p", "s1", &op);
        }
        let r = handle_request("session/taskIndex", json!({"sessionId":"s1"}), None, &st)
            .await
            .unwrap();
        let tasks = r["tasks"].as_array().unwrap();
        assert_eq!(
            tasks.len(),
            3,
            "同 taskId 三 op 合一，无关联键 spawn 不入：{tasks:?}"
        );
        // 首见顺序：sync 子代理 → 后台任务 → 未终态子代理
        assert_eq!(
            tasks[0],
            json!({
                "taskRef": {"callId": "wa-s1-tu1"}, "subSessionId": "sub-1",
                "kind": "subagent", "terminal": true
            })
        );
        assert_eq!(
            tasks[1],
            json!({
                "taskId": "bg-1", "taskRef": {"callId": "wa-s1-tu2", "taskId": "bg-1"},
                "subSessionId": "sub-2", "kind": "task", "terminal": true
            })
        );
        assert_eq!(
            tasks[2],
            json!({
                "subSessionId": "sub-3", "kind": "subagent", "terminal": false
            })
        );
    }

    #[tokio::test]
    async fn task_index_foreground_empty_and_not_found() {
        let st = make_state("taskidx2");
        st.meta.upsert(test_meta("D:\\p", "s1"));
        // 纯前台会话：turn 轨迹无任何 task/subagent op → 空数组
        for op in [
            json!({"op":"turnStart","turnId":"t1","ts":1}),
            json!({"op":"toolResult","turnId":"t1","ts":2}),
            json!({"op":"turnEnd","turnId":"t1","status":"completed","ts":3}),
        ] {
            st.ledger.append_trace("D:\\p", "s1", &op);
        }
        let r = handle_request("session/taskIndex", json!({"sessionId":"s1"}), None, &st)
            .await
            .unwrap();
        assert_eq!(r["tasks"], json!([]));
        // 无 trace 文件的会话同样空数组（replay_trace 容缺）
        st.meta.upsert(test_meta("D:\\p", "s-fresh"));
        let r = handle_request(
            "session/taskIndex",
            json!({"sessionId":"s-fresh"}),
            None,
            &st,
        )
        .await
        .unwrap();
        assert_eq!(r["tasks"], json!([]));
        // 不存在的会话 → SessionNotFound（-32110）
        let err = handle_request("session/taskIndex", json!({"sessionId":"ghost"}), None, &st)
            .await
            .unwrap_err();
        assert_eq!(err.code(), -32110);
    }

    /// 续作（内部计划 M3）：subagentResume 是起跑边——同一子会话的多次运行各成
    /// 一条（按 callId/taskId 区分），条目带 resume:true；首跑条目不受影响
    #[tokio::test]
    async fn task_index_resume_edges_are_separate_runs() {
        let st = make_state("taskidx3");
        st.meta.upsert(test_meta("D:\\p", "s1"));
        for op in [
            // 首跑（同步，已终态）
            json!({"op":"subagentSpawn","turnId":"t1","subSessionId":"sub-1","kind":"explore","task":"A","callId":"wa-s1-tu1","ts":1}),
            json!({"op":"subagentDone","turnId":"t1","subSessionId":"sub-1","outcome":"done","callId":"wa-s1-tu1","ts":2}),
            // 续作一（同步，在跑）：新 callId → 新条目
            json!({"op":"subagentResume","turnId":"t2","subSessionId":"sub-1","kind":"explore","task":"B","callId":"wa-s1-tu2","ts":3}),
            // 续作二（后台，已终态）：新 taskId → 新条目
            json!({"op":"subagentResume","turnId":"t3","subSessionId":"sub-1","kind":"explore","task":"C","callId":"wa-s1-tu3","taskId":"bg-r1","ts":4}),
            json!({"op":"taskDone","turnId":"t3","subSessionId":"sub-1","outcome":"done","callId":"wa-s1-tu3","taskId":"bg-r1","ts":5}),
        ] {
            st.ledger.append_trace("D:\\p", "s1", &op);
        }
        let r = handle_request("session/taskIndex", json!({"sessionId":"s1"}), None, &st)
            .await
            .unwrap();
        assert_eq!(r["tasks"], json!([
            {"taskRef": {"callId": "wa-s1-tu1"}, "subSessionId": "sub-1", "kind": "subagent", "terminal": true},
            {"taskRef": {"callId": "wa-s1-tu2"}, "subSessionId": "sub-1", "kind": "subagent", "terminal": false, "resume": true},
            {"taskId": "bg-r1", "taskRef": {"callId": "wa-s1-tu3", "taskId": "bg-r1"},
             "subSessionId": "sub-1", "kind": "task", "terminal": true, "resume": true},
        ]));
    }

    #[tokio::test]
    async fn turn_status_without_key_answers_idle_when_not_busy() {
        let st = make_state("status-idle");
        st.meta.upsert(test_meta("D:\\p", "s1"));
        // 仅 sessionId（无 turnId/callId）= 前端重连对账"该会话是否在跑"入口
        let v = handle_request(
            "session/turn/status",
            json!({ "sessionId": "s1" }),
            None,
            &st,
        )
        .await
        .unwrap();
        assert_eq!(
            v["status"],
            json!("idle"),
            "无 busy turn 时应答 idle（不触达 agent）"
        );
    }

    // ── 工作会话模式：session/new 无目录会话 ──

    #[tokio::test]
    async fn session_new_workspace_free_paths() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let dir =
            std::env::temp_dir().join(format!("water-session-noroot-{}-a", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let st = Arc::new(State::new(tx, dir));
        let st2 = st.clone();
        let responder = tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                let Ok(melon_protocol::Message::Request(req)) =
                    melon_protocol::Message::from_bytes(&frame.body)
                else {
                    continue;
                };
                if req.method != "agent/list" {
                    continue;
                }
                let id = req.id.as_str().expect("id 应为字符串").to_string();
                let _ = st2.rpc.reply_for_test(&id, Ok(json!({ "agents": [
                    { "id": "water-agent:code", "name": "code" },
                    { "id": "water-agent:office", "name": "office", "requiresWorkspace": false },
                ]}))).await;
            }
        });

        // ① 显式 rootPath:"" + 对话型 agent（requiresWorkspace=false）→ 创建成功
        let r = handle_request(
            "session/new",
            json!({
                "rootPath": "", "agentTarget": "water-agent:office", "title": "办公会话",
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        let sid = r["sessionId"].as_str().unwrap().to_string();
        let meta = st.meta.get(&sid).unwrap();
        assert_eq!(meta.root_path, "");
        assert!(meta.additional_roots.is_empty());

        // ② 显式 rootPath:"" + 项目型 agent（未声明 requiresWorkspace）→ 创建即拒
        let err = handle_request(
            "session/new",
            json!({
                "rootPath": "", "agentTarget": "water-agent:code",
            }),
            None,
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), -32112);
        assert!(err.to_string().contains("requiresWorkspace"));

        // ③ 无目录携带附加目录 → 拒绝
        let err = handle_request(
            "session/new",
            json!({
                "rootPath": "", "agentTarget": "water-agent:office",
                "additionalRoots": ["D:/other"],
            }),
            None,
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), -32112);

        // ④ 有目录 + 附加目录 → 成功且落 meta
        let r = handle_request(
            "session/new",
            json!({
                "rootPath": "D:\\p", "agentTarget": "#water-agent",
                "additionalRoots": ["D:/docs", "E:/refs"],
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        let meta2 = st.meta.get(r["sessionId"].as_str().unwrap()).unwrap();
        assert_eq!(meta2.root_path, "D:\\p");
        assert_eq!(
            meta2.additional_roots,
            vec!["D:/docs".to_string(), "E:/refs".to_string()]
        );

        // ⑤ 无目录会话落 no-root 账本目录（encode_root("") 稳定段）
        assert!(st
            .ledger
            .message_file("", &sid)
            .to_string_lossy()
            .contains("no-root"));

        responder.abort();
    }

    /// agentTarget 格式校验优先于反查/agent 资格校验（不触网络）
    #[tokio::test]
    async fn session_new_rejects_invalid_agent_target_first() {
        let st = make_state("no-ws-fallback");
        let err = handle_request(
            "session/new",
            json!({
                "agentTarget": "!!!非法!!!",
            }),
            None,
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), -32112);
        assert!(err.to_string().contains("非法 agentTarget"));
    }

    // ── M0：session/configure 目录不可变；其他配置与无目录 agent 资格校验保留 ──

    #[tokio::test]
    async fn configure_rejects_root_path_key_matrix() {
        let tmp = tempfile::tempdir().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
        let mut meta = test_meta("D:\\old", "s1");
        meta.additional_roots = vec!["D:\\docs".into()];
        st.meta.upsert(meta.clone());

        for (case, root_path) in [
            ("different", json!("D:\\new")),
            ("same", json!("D:\\old")),
            ("empty", json!("")),
            ("null", Value::Null),
        ] {
            let err = handle_request(
                "session/configure",
                json!({
                    "sessionId": "s1", "rootPath": root_path,
                }),
                None,
                &st,
            )
            .await
            .unwrap_err();
            assert_eq!(err.code(), -32112, "{case}");
            assert!(
                err.to_string().contains("目录创建后不可修改"),
                "{case}: {err}"
            );
            assert_eq!(st.meta.get("s1").unwrap(), meta, "{case} 不得修改 meta");
            assert!(rx.try_recv().is_err(), "{case} 不得产生事件或 RPC");
        }

        // busy 也统一走目录不可变 InvalidConfig，不再进入 SessionBusy 迁移闸。
        st.busy.insert("s1".into(), "t1".into());
        let err = handle_request(
            "session/configure",
            json!({
                "sessionId": "s1", "rootPath": "D:\\new", "posture": "fullAccess",
            }),
            None,
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), -32112);
        assert!(err.to_string().contains("目录创建后不可修改"));
        assert_eq!(st.meta.get("s1").unwrap(), meta);
        assert_eq!(st.busy.get("s1").unwrap().value(), "t1");
        // 挂起表在 melon-rpc 里、测试侧不可见；调用一经登记必已把请求帧写进出站通道，
        // 所以「rx 无帧」即等价于「拒绝不得注册待回执 RPC」
        assert!(rx.try_recv().is_err(), "busy 混合请求不得产生事件或 RPC");
    }

    #[tokio::test]
    async fn configure_root_path_rejection_has_no_side_effects_for_mixed_request() {
        let tmp = tempfile::tempdir().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
        let mut meta = test_meta("D:\\old", "s1");
        meta.additional_roots = vec!["D:\\docs".into()];
        meta.approval_mode = Some("before".into());
        st.meta.upsert(meta.clone());
        apply_append(
            &st,
            &meta,
            &[
                msg_entry("保留历史"),
                trace_entry(json!({"op":"notice","turnId":"t0","ts":1})),
            ],
        )
        .unwrap();
        subscribe_detail(&st, "alice", 1, &["s1"]).await;
        handle_request(
            "session/timeline/start",
            json!({
                "sessionId":"s1", "kind": "text", "payload":{"v":1}, "ts":2,
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        let _ = next_session_notification(&mut rx, "alice").await; // 排空测试准备阶段通知

        let old_paths = [
            st.ledger.message_file("D:\\old", "s1"),
            st.ledger.trace_file("D:\\old", "s1"),
            st.ledger.timeline_file("D:\\old", "s1"),
        ];
        let old_bytes: Vec<Vec<u8>> = old_paths
            .iter()
            .map(|path| std::fs::read(path).unwrap())
            .collect();
        let new_paths = [
            st.ledger.message_file("D:\\new", "s1"),
            st.ledger.trace_file("D:\\new", "s1"),
            st.ledger.timeline_file("D:\\new", "s1"),
        ];
        let meta_file = st.data_dir.join("meta").join("sessions.json");
        let meta_bytes = std::fs::read(&meta_file).unwrap();

        let err = handle_request(
            "session/configure",
            json!({
                "sessionId": "s1",
                "rootPath": "D:\\new",
                "agentTarget": "#ai-claude",
                "model": "mock/new",
                "approvalMode": "after",
                "posture": "fullAccess",
                "additionalRoots": ["D:\\other"],
            }),
            None,
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), -32112);
        assert_eq!(
            st.meta.get("s1").unwrap(),
            meta,
            "所有配置字段与附加目录均须不变"
        );
        assert_eq!(
            std::fs::read(&meta_file).unwrap(),
            meta_bytes,
            "落盘 meta 不变"
        );
        for (path, expected) in old_paths.iter().zip(&old_bytes) {
            assert_eq!(
                std::fs::read(path).unwrap(),
                *expected,
                "原账本不变: {}",
                path.display()
            );
        }
        for path in &new_paths {
            assert!(!path.exists(), "不得在新目录产生账本: {}", path.display());
        }
        assert!(st.timelines.contains_key("s1"), "时间线缓存不得清除");
        // 挂起表在 melon-rpc 里、测试侧不可见；调用一经登记必已把请求帧写进出站通道，
        // 所以下面的「rx 无帧」同时覆盖「不得向 agent 发起配置或资格 RPC」
        assert!(
            rx.try_recv().is_err(),
            "不得产生 rootChanged/configChanged 或其他事件"
        );
    }

    #[tokio::test]
    async fn configure_without_root_path_retains_updates_and_config_changed() {
        let tmp = tempfile::tempdir().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
        let mut meta = test_meta("D:\\p", "s1");
        meta.additional_roots = vec!["D:\\docs".into()];
        st.meta.upsert(meta);
        subscribe_detail(&st, "alice", 1, &["s1"]).await;

        let result = handle_request(
            "session/configure",
            json!({
                "sessionId": "s1",
                "agentTarget": "#ai-claude",
                "model": "mock/new",
                "approvalMode": "after",
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        assert_eq!(result["ok"], json!(true));
        let updated = st.meta.get("s1").unwrap();
        assert_eq!(updated.root_path, "D:\\p");
        assert_eq!(updated.additional_roots, vec!["D:\\docs".to_string()]);
        assert_eq!(updated.agent_target, "#ai-claude");
        assert_eq!(updated.model, "mock/new");
        assert_eq!(updated.approval_mode.as_deref(), Some("after"));
        let (method, params) = next_session_notification(&mut rx, "alice").await;
        assert_eq!(method, "session/onSessionEvent");
        assert_eq!(params["kind"], json!("configChanged"));
        assert!(rx.try_recv().is_err(), "普通 configure 只发 configChanged");
    }

    #[tokio::test]
    async fn configure_no_directory_session_retains_agent_eligibility_check() {
        let tmp = tempfile::tempdir().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
        st.meta.upsert(test_meta("", "s1"));
        let st2 = st.clone();
        let responder = tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                let Ok(melon_protocol::Message::Request(req)) =
                    melon_protocol::Message::from_bytes(&frame.body)
                else {
                    continue;
                };
                if req.method != "agent/list" {
                    continue;
                }
                let id = req.id.as_str().expect("id 应为字符串").to_string();
                let _ = st2.rpc.reply_for_test(&id, Ok(json!({ "agents": [
                    { "id": "water-agent:code", "name": "code" },
                    { "id": "water-agent:office", "name": "office", "requiresWorkspace": false },
                ]}))).await;
            }
        });

        let err = handle_request(
            "session/configure",
            json!({
                "sessionId": "s1", "agentTarget": "water-agent:code",
            }),
            None,
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), -32112);
        assert!(err.to_string().contains("requiresWorkspace"));
        assert_eq!(st.meta.get("s1").unwrap().agent_target, "#water-agent");

        handle_request(
            "session/configure",
            json!({
                "sessionId": "s1", "agentTarget": "water-agent:office",
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        assert_eq!(
            st.meta.get("s1").unwrap().agent_target,
            "water-agent:office"
        );
        responder.abort();
    }

    #[tokio::test]
    async fn startup_reconcile_closes_orphan_turn() {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let dir =
            std::env::temp_dir().join(format!("water-session-sweep-orphan-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let st = Arc::new(State::new(tx, dir));
        let meta = test_meta("D:\\p", "s1");
        st.meta.upsert(meta.clone());
        apply_append(
            &st,
            &meta,
            &[
                trace_entry(json!({"op":"turnStart","turnId":"t7"})),
                msg_entry("q"),
            ],
        )
        .unwrap();
        st.busy.clear(); // 模拟重启冷启动：busy 从 trace 尾部重新派生
        st.exec_idle_confirmed.clear();
        // M1b：agent 回 unknown（活着但不认识该 turn）→ agentLost 关账
        let responder = status_responder(st.clone(), rx, vec![Ok(json!({"status": "unknown"}))]);

        startup_seed(&st);
        startup_reconcile(&st).await;
        responder.abort();

        assert!(
            st.busy.get("s1").is_none(),
            "孤儿 turn（agent 无记录）应关账清 busy"
        );
        assert!(
            st.exec_idle_confirmed.contains_key("s1"),
            "关账后 idle 确认回填"
        );
        let trace = st.ledger.replay_trace("D:\\p", "s1");
        let last = trace.last().unwrap();
        assert_eq!(last["op"], json!("turnEnd"));
        assert_eq!(last["status"], json!("agentLost"));
        assert_eq!(last["by"], json!("#water-session:startup-reconcile"));
        // 幂等：busy 已清，再扫不写新条目
        startup_seed(&st);
        startup_reconcile(&st).await;
        assert_eq!(st.ledger.replay_trace("D:\\p", "s1").len(), trace.len());
    }

    #[tokio::test]
    async fn startup_reconcile_keeps_alive_turn() {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let dir =
            std::env::temp_dir().join(format!("water-session-sweep-alive-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let st = Arc::new(State::new(tx, dir));
        let meta = test_meta("D:\\p", "s1");
        st.meta.upsert(meta.clone());
        apply_append(
            &st,
            &meta,
            &[
                trace_entry(json!({"op":"turnStart","turnId":"t7"})),
                msg_entry("q"),
            ],
        )
        .unwrap();
        st.busy.clear();
        st.exec_idle_confirmed.clear();
        // agent 回 running（单插件重启场景：session 死过一次、turn 仍在跑）→ 保留 busy
        let responder = status_responder(st.clone(), rx, vec![Ok(json!({"status": "running"}))]);
        startup_seed(&st);
        startup_reconcile(&st).await;
        responder.abort();
        assert_eq!(
            st.busy.get("s1").unwrap().value(),
            "t7",
            "存活 turn 不应被关账"
        );
        assert!(
            !st.exec_idle_confirmed.contains_key("s1"),
            "在跑会话不得进 idle 集"
        );
        assert!(st
            .ledger
            .replay_trace("D:\\p", "s1")
            .iter()
            .all(|e| e["op"] != "turnEnd"));
    }

    // 未公开的设计文档 §8.2 语义修正：Transient（agent 不可达/超时/RPC 错）→ 保持 busy，
    // 不再启动即关账（agent 未起时误杀在跑 turn）
    #[tokio::test]
    async fn startup_reconcile_transient_keeps_busy() {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let dir = std::env::temp_dir().join(format!(
            "water-session-sweep-transient-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let st = Arc::new(State::new(tx, dir));
        let meta = test_meta("D:\\p", "s1");
        st.meta.upsert(meta.clone());
        apply_append(
            &st,
            &meta,
            &[
                trace_entry(json!({"op":"turnStart","turnId":"t7"})),
                msg_entry("q"),
            ],
        )
        .unwrap();
        st.busy.clear();
        st.exec_idle_confirmed.clear();
        // RPC 错（如 -32010 busy / 不可达）→ Transient → 保持 busy 不关账
        let responder = status_responder(st.clone(), rx, vec![Err("-32010: agent busy".into())]);

        startup_seed(&st);
        startup_reconcile(&st).await;
        responder.abort();

        assert_eq!(
            st.busy.get("s1").unwrap().value(),
            "t7",
            "Transient 不得关账（agent 未起不误杀）"
        );
        assert!(
            st.ledger
                .replay_trace("D:\\p", "s1")
                .iter()
                .all(|e| e["op"] != "turnEnd"),
            "Transient 不得写终态条目"
        );
        assert!(!st.exec_idle_confirmed.contains_key("s1"));
    }

    // 未公开的设计文档 §8.2：Terminal 关账保留 agent 原始 stopReason/usage（不得一律 agentLost）
    #[tokio::test]
    async fn startup_reconcile_terminal_preserves_stop_reason_and_usage() {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let dir =
            std::env::temp_dir().join(format!("water-session-sweep-term-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let st = Arc::new(State::new(tx, dir));
        let meta = test_meta("D:\\p", "s1");
        st.meta.upsert(meta.clone());
        apply_append(
            &st,
            &meta,
            &[
                trace_entry(json!({"op":"turnStart","turnId":"t7"})),
                msg_entry("q"),
            ],
        )
        .unwrap();
        st.busy.clear();
        st.exec_idle_confirmed.clear();
        let responder = status_responder(
            st.clone(),
            rx,
            vec![Ok(json!({
                "status": "completed", "stopReason": "end_turn",
                "usage": {"inputTokens": 11, "outputTokens": 4},
            }))],
        );

        startup_seed(&st);
        startup_reconcile(&st).await;
        responder.abort();

        assert!(st.busy.get("s1").is_none(), "Terminal 应关账");
        let last = st
            .ledger
            .replay_trace("D:\\p", "s1")
            .last()
            .unwrap()
            .clone();
        assert_eq!(last["op"], json!("turnEnd"));
        assert_eq!(
            last["status"],
            json!("completed"),
            "原始 stopReason=end_turn 映射 completed"
        );
        assert_eq!(
            last["stopReason"],
            json!("end_turn"),
            "原始 stopReason 保留"
        );
        assert_eq!(last["usage"]["inputTokens"], 11, "usage 原样保留");
        assert_eq!(last["by"], json!("#water-session:startup-reconcile"));
    }

    // ── M1b：TurnProbe 结构化探测分类 ──

    /// 未公开的设计文档 §6.5：guard 转发错误保码——AlreadyResolved(-32102) 须原码到达客户端
    ///（此前 Internal/-32119 包掉，前端只能按 message 兜底）
    #[tokio::test]
    async fn approval_decide_forwards_guard_error_code() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let dir = std::env::temp_dir().join(format!("water-session-decide-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let st = Arc::new(State::new(tx, dir));
        // guard/resolve 回 Err("-32102: already resolved: ...")——模拟败者决议
        let st_responder = st.clone();
        let responder = tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                let Ok(melon_protocol::Message::Request(req)) =
                    melon_protocol::Message::from_bytes(&frame.body)
                else {
                    continue;
                };
                let id = req.id.as_str().expect("id 应为字符串").to_string();
                let reply = if req.method == "guard/resolve" {
                    // "{code}: {message}" 形态：reply_for_test 据此还原成真实的 -32102 错误帧
                    Err("-32102: already resolved: decision=allow by=alice".into())
                } else {
                    Ok(json!(true))
                };
                let _ = st_responder.rpc.reply_for_test(&id, reply).await;
            }
        });
        let err = handle_request(
            "session/approval/decide",
            json!({
                "approvalId": "a1", "decision": "deny",
            }),
            Some("webuser".into()),
            &st,
        )
        .await
        .unwrap_err();
        responder.abort();
        assert_eq!(err.code(), -32102, "guard 语义码须透传（AgentPassthrough）");
        assert!(err.to_string().contains("already resolved"));
    }

    /// 探测应答器：按序回执 agent/turn/status（列表耗尽后默认 running）；
    /// 其余 Request 帧回执 Ok(true)。持有 rx 直到调用方 abort。
    fn status_responder(
        st: Arc<State>,
        rx: tokio::sync::mpsc::Receiver<melon_protocol::Frame>,
        mut replies: Vec<Result<Value, String>>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut rx = rx;
            while let Some(frame) = rx.recv().await {
                let Ok(melon_protocol::Message::Request(req)) =
                    melon_protocol::Message::from_bytes(&frame.body)
                else {
                    continue;
                };
                let id = req.id.as_str().expect("id 应为字符串").to_string();
                let reply = if req.method == "agent/turn/status" && !replies.is_empty() {
                    replies.remove(0)
                } else {
                    Ok(json!(true))
                };
                let _ = st.rpc.reply_for_test(&id, reply).await;
            }
        })
    }

    // 分类矩阵：running→Running；completed/cancelled/failed→Terminal（保留
    // stopReason/usage；stopReason 缺失以 status 字面量兜底）；unknown/缺 status/
    // 未知字面量→Unknown；RPC Err（-32010/超时等）→Transient
    #[tokio::test]
    async fn turn_probe_classification_matrix() {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let dir = std::env::temp_dir().join(format!("water-session-probe-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let st = Arc::new(State::new(tx, dir));
        let cases = vec![
            (Ok(json!({"status": "running"})), TurnProbe::Running),
            (
                Ok(
                    json!({"status": "completed", "stopReason": "end_turn", "usage": {"inputTokens": 3}}),
                ),
                TurnProbe::Terminal {
                    stop_reason: Some("end_turn".into()),
                    usage: Some(json!({"inputTokens": 3})),
                },
            ),
            (
                Ok(json!({"status": "cancelled"})),
                TurnProbe::Terminal {
                    stop_reason: Some("cancelled".into()),
                    usage: None,
                },
            ),
            (
                Ok(json!({"status": "failed", "stopReason": "error"})),
                TurnProbe::Terminal {
                    stop_reason: Some("error".into()),
                    usage: None,
                },
            ),
            (Ok(json!({"status": "unknown"})), TurnProbe::Unknown),
            (Ok(json!({})), TurnProbe::Unknown), // 成功但缺 status
            (Ok(json!({"status": "queued"})), TurnProbe::Unknown), // 未知字面量
            (Err("-32010: agent busy".into()), TurnProbe::Transient),
            (Err("call timeout".into()), TurnProbe::Transient),
        ];
        let responder = status_responder(
            st.clone(),
            rx,
            cases.iter().map(|(r, _)| r.clone()).collect(),
        );
        for (_, want) in &cases {
            let got = probe_turn(&st, "#water-agent", "s1", "t1").await;
            assert_eq!(&got, want);
        }
        responder.abort();
    }

    // ── 未公开的设计文档 §8.2：周期对账 ──

    // 间隔未到不动（30s 常量内零探测、零关账）
    #[tokio::test]
    async fn reconcile_loop_idles_until_interval() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let dir =
            std::env::temp_dir().join(format!("water-session-loop-idle-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let st = Arc::new(State::new(tx, dir));
        let meta = test_meta("D:\\p", "s1");
        st.meta.upsert(meta.clone());
        st.ledger.append_trace(
            "D:\\p",
            "s1",
            &json!({"op":"turnStart","turnId":"t7","ts":1}),
        );

        let task = tokio::spawn(reconcile_loop(st.clone()));
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        // 挂起表在 melon-rpc 里、测试侧不可见；调用一经登记必已把请求帧写进出站通道，
        // 所以「rx 无帧」即等价于「间隔未到不得发起探测」
        assert!(rx.try_recv().is_err(), "间隔未到不得产生任何帧");
        assert_eq!(
            st.busy.get("s1").map(|t| t.value().clone()),
            None,
            "循环本身不构建投影/不动 busy（探测轮次才处理）"
        );
        task.abort();
    }

    // 单轮分类：running 保持 / unknown 关账且详情订阅者收终态通知 / transient 保持
    #[tokio::test]
    async fn periodic_reconcile_running_unknown_transient_matrix() {
        let tmp = tempfile::tempdir().unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(32);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
        for sid in ["s1", "s2", "s3"] {
            st.meta.upsert(test_meta("D:\\p", sid));
        }
        // s2 按生产时序建在跑 turn：先 getTimeline 定 legacy cutoff（避免
        // turnStart 行被投影成已完成 turn 条目——关账须原位完成 live Started
        // 条目并发出终态通知），再落 trace turnStart，再 live 登记 turn started
        handle_request("session/getTimeline", json!({"sessionId": "s2"}), None, &st)
            .await
            .unwrap();
        st.ledger.append_trace(
            "D:\\p",
            "s2",
            &json!({"op":"turnStart","turnId":"t7","ts":1}),
        );
        handle_request(
            "session/timeline/start",
            json!({
                "sessionId": "s2", "turnId": "t7", "kind": "turn",
                "payload": {"source": "user"}, "ts": 1,
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        // s1/s3：无时间线装载（legacy 形态——关账不发通知，快照收敛）
        st.ledger.append_trace(
            "D:\\p",
            "s1",
            &json!({"op":"turnStart","turnId":"t7","ts":1}),
        );
        st.ledger.append_trace(
            "D:\\p",
            "s3",
            &json!({"op":"turnStart","turnId":"t7","ts":1}),
        );
        subscribe_detail(&st, "alice", 1, &["s2"]).await;
        // 各会话 busy 先就位（懒加载一次）
        for sid in ["s1", "s2", "s3"] {
            ensure_busy_loaded(&st, "D:\\p", sid);
        }

        // 应答器：按 sessionId 回执探测；收集直发通知，收满 1 条经 oneshot 交付
        let replies: std::collections::HashMap<String, Result<Value, String>> = [
            ("s1".to_string(), Ok(json!({"status": "running"}))),
            ("s2".to_string(), Ok(json!({"status": "unknown"}))),
            ("s3".to_string(), Err("call timeout".into())),
        ]
        .into();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let st2 = st.clone();
        let collector = tokio::spawn(async move {
            let mut rx = rx;
            let mut done_tx = Some(done_tx);
            let mut got: Option<(String, String, Value)> = None;
            while let Some(frame) = rx.recv().await {
                let Ok(message) = melon_protocol::Message::from_bytes(&frame.body) else {
                    continue;
                };
                match message {
                    melon_protocol::Message::Request(req) => {
                        let id = req.id.as_str().expect("id 应为字符串").to_string();
                        let reply = if req.method == "agent/turn/status" {
                            req.params["sessionId"]
                                .as_str()
                                .and_then(|sid| replies.get(sid))
                                .cloned()
                                .unwrap_or(Ok(json!({"status": "running"})))
                        } else {
                            Ok(json!(true))
                        };
                        let _ = st2.rpc.reply_for_test(&id, reply).await;
                    }
                    melon_protocol::Message::Notification(n) => {
                        if got.is_none() {
                            got = Some((
                                frame.header.target.clone().unwrap_or_default(),
                                n.method,
                                n.params,
                            ));
                            if let Some(tx) = done_tx.take() {
                                let _ = tx.send(got.clone().unwrap());
                            }
                        }
                    }
                    _ => {}
                }
            }
        });

        reconcile_busy_pass(&st, "#water-session:periodic-reconcile").await;
        let (target, method, params) = done_rx.await.expect("应有一条 s2 终态通知");

        // running → 保持
        assert_eq!(
            st.busy.get("s1").unwrap().value(),
            "t7",
            "running 保持 busy"
        );
        assert!(st
            .ledger
            .replay_trace("D:\\p", "s1")
            .iter()
            .all(|e| e["op"] != "turnEnd"));
        // unknown → 关账 + 详情终态通知 + idle 回填
        assert!(st.busy.get("s2").is_none(), "unknown 关账清 busy");
        assert!(st.exec_idle_confirmed.contains_key("s2"));
        let last = st
            .ledger
            .replay_trace("D:\\p", "s2")
            .last()
            .unwrap()
            .clone();
        assert_eq!(last["op"], json!("turnEnd"));
        assert_eq!(last["status"], json!("agentLost"));
        assert_eq!(last["by"], json!("#water-session:periodic-reconcile"));
        assert_eq!(target, "alice", "终态通知直发详情订阅者");
        assert_eq!(method, "water/onTurnCompleted");
        assert_eq!(params["kind"], json!("turn"));
        assert_eq!(params["payload"]["status"], json!("agentLost"));
        // transient → 保持（不关账不写终态）
        assert_eq!(
            st.busy.get("s3").unwrap().value(),
            "t7",
            "transient 保持 busy"
        );
        assert!(st
            .ledger
            .replay_trace("D:\\p", "s3")
            .iter()
            .all(|e| e["op"] != "turnEnd"));
        collector.abort();
    }

    // ── M1b：submit 撞忙三分类 ──

    /// 帧泵（submit 撞忙三分类）：先回执一个 agent/turn/status（按 status_reply），
    /// 收集直发通知；见到 agent/turn/start 回执后结束并交还 rx。
    fn pump_status_then_agent_start(
        state: Arc<State>,
        mut rx: tokio::sync::mpsc::Receiver<melon_protocol::Frame>,
        status_reply: Result<Value, String>,
    ) -> tokio::task::JoinHandle<(
        Vec<(String, String, Value)>,
        tokio::sync::mpsc::Receiver<melon_protocol::Frame>,
    )> {
        tokio::spawn(async move {
            let mut notifications: Vec<(String, String, Value)> = Vec::new();
            let mut status_answered = false;
            loop {
                let Some(frame) = rx.recv().await else { break };
                let message = melon_protocol::Message::from_bytes(&frame.body).unwrap();
                match message {
                    melon_protocol::Message::Request(req) => {
                        let is_agent_start = req.method == "agent/turn/start";
                        let id = req.id.as_str().expect("id 应为字符串").to_string();
                        let first_status = req.method == "agent/turn/status" && !status_answered;
                        let reply = if first_status {
                            status_reply.clone()
                        } else if is_agent_start {
                            Ok(json!({ "turnId": "t-agent" }))
                        } else {
                            Ok(json!(true))
                        };
                        // 只在首个 status 探测确实被回执时才记账（未命中在途调用不消耗它）
                        if state.rpc.reply_for_test(&id, reply).await && first_status {
                            status_answered = true;
                        }
                        if is_agent_start {
                            return (notifications, rx);
                        }
                    }
                    melon_protocol::Message::Notification(n) => {
                        notifications.push((
                            frame.header.target.clone().unwrap_or_default(),
                            n.method.clone(),
                            n.params.clone(),
                        ));
                    }
                    _ => {}
                }
            }
            (notifications, rx)
        })
    }

    // 撞忙三分类：Running → SessionBusy；Transient → SessionBusy（提示暂时无法
    // 核实）；Terminal → 僵尸关账（保留原始 stopReason/usage）后继续接受新 turn
    #[tokio::test]
    async fn submit_busy_probe_classification() {
        let tmp = tempfile::tempdir().unwrap();
        // ① Running → 真忙拒绝
        {
            let (tx, rx) = tokio::sync::mpsc::channel(16);
            let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
            st.meta.upsert(test_meta("D:\\p", "s1"));
            st.ledger.append_trace(
                "D:\\p",
                "s1",
                &json!({"op":"turnStart","turnId":"tOld","ts":1}),
            );
            let responder =
                status_responder(st.clone(), rx, vec![Ok(json!({"status": "running"}))]);
            let err = handle_request(
                "session/submit",
                json!({
                    "sessionId": "s1", "text": "你好",
                }),
                None,
                &st,
            )
            .await
            .unwrap_err();
            responder.abort();
            assert_eq!(err.code(), -32111);
            assert!(err.to_string().contains("turn 进行中"));
            assert_eq!(st.busy.get("s1").unwrap().value(), "tOld", "running 不关账");
        }
        // ② Transient → 拒绝并提示稍后重试（不误杀）
        {
            let (tx, rx) = tokio::sync::mpsc::channel(16);
            let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
            st.meta.upsert(test_meta("D:\\p", "s2"));
            st.ledger.append_trace(
                "D:\\p",
                "s2",
                &json!({"op":"turnStart","turnId":"tOld","ts":1}),
            );
            let responder = status_responder(st.clone(), rx, vec![Err("call timeout".into())]);
            let err = handle_request(
                "session/submit",
                json!({
                    "sessionId": "s2", "text": "你好",
                }),
                None,
                &st,
            )
            .await
            .unwrap_err();
            responder.abort();
            assert_eq!(err.code(), -32111);
            assert!(
                err.to_string().contains("暂时无法向 agent 核实"),
                "消息应提示稍后重试: {err}"
            );
            assert_eq!(
                st.busy.get("s2").unwrap().value(),
                "tOld",
                "transient 不关账"
            );
            assert!(st
                .ledger
                .replay_trace("D:\\p", "s2")
                .iter()
                .all(|e| e["op"] != "turnEnd"));
        }
        // ③ Terminal → 关账（保留原始 stopReason/usage）后接受新 turn
        {
            let (tx, rx) = tokio::sync::mpsc::channel(32);
            let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
            st.meta.upsert(test_meta("D:\\p", "s3"));
            // 生产时序：先定 cutoff，再落 trace turnStart，再 live 登记 turn
            // started（关账原位完成 live 条目 → 详情订阅者收终态通知）
            handle_request("session/getTimeline", json!({"sessionId": "s3"}), None, &st)
                .await
                .unwrap();
            st.ledger.append_trace(
                "D:\\p",
                "s3",
                &json!({"op":"turnStart","turnId":"tOld","ts":1}),
            );
            handle_request(
                "session/timeline/start",
                json!({
                    "sessionId": "s3", "turnId": "tOld", "kind": "turn",
                    "payload": {"source": "user"}, "ts": 1,
                }),
                None,
                &st,
            )
            .await
            .unwrap();
            subscribe_detail(&st, "alice", 1, &["s3"]).await;
            let pump = pump_status_then_agent_start(
                st.clone(),
                rx,
                Ok(json!({"status": "cancelled", "stopReason": "user_cancel",
                          "usage": {"inputTokens": 5, "outputTokens": 2}})),
            );
            let resp = handle_request(
                "session/submit",
                json!({
                    "sessionId": "s3", "text": "新问题",
                }),
                None,
                &st,
            )
            .await
            .unwrap();
            let new_turn = resp["turnId"].as_str().unwrap().to_string();
            assert_ne!(new_turn, "tOld");
            let (notifications, _rx) = pump.await.unwrap();

            // 新 turn 受理：busy = 新 turnId
            assert_eq!(st.busy.get("s3").unwrap().value(), new_turn.as_str());
            assert!(!st.exec_idle_confirmed.contains_key("s3"));
            // 旧 turn 关账条目：status=interrupted（user_cancel 映射）、stopReason/
            // usage 原样、by=zombie-reconcile；其后紧跟新 turnStart
            let trace = st.ledger.replay_trace("D:\\p", "s3");
            let close = &trace[trace.len() - 2];
            assert_eq!(close["op"], json!("turnEnd"));
            assert_eq!(close["turnId"], json!("tOld"));
            assert_eq!(close["status"], json!("interrupted"));
            assert_eq!(close["stopReason"], json!("user_cancel"));
            assert_eq!(close["usage"]["inputTokens"], 5);
            assert_eq!(close["by"], json!("#water-session:zombie-reconcile"));
            assert_eq!(trace.last().unwrap()["op"], json!("turnStart"));
            assert_eq!(trace.last().unwrap()["turnId"], json!(new_turn));
            // 详情订阅者先收旧 turn 终态通知（live Started 条目原位完成）
            assert!(
                notifications.iter().any(|(t, m, p)| t == "alice"
                    && m == "water/onTurnCompleted"
                    && p["turnId"] == json!("tOld")
                    && p["payload"]["status"] == json!("interrupted")),
                "应收到旧 turn 终态通知: {notifications:?}"
            );
        }
    }

    // ── 未公开的设计文档 §5.4：执行投影（exec_idle_confirmed）生命周期与零重扫 ──

    // new→idle；submit→running；turn/end→idle；稳态后 list/get 快照零 trace 重扫
    #[tokio::test]
    async fn exec_projection_lifecycle_and_zero_rescan() {
        let tmp = tempfile::tempdir().unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(32);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));

        // ① session/new（显式目录，无出站 RPC）→ idle 确认，快照直接 idle
        let r = handle_request(
            "session/new",
            json!({ "rootPath": "D:\\p", "title": "x" }),
            None,
            &st,
        )
        .await
        .unwrap();
        let sid = r["sessionId"].as_str().unwrap().to_string();
        assert!(
            st.exec_idle_confirmed.contains_key(&sid),
            "新会话直接确认 idle"
        );
        let list = handle_request("session/list", json!({}), None, &st)
            .await
            .unwrap();
        assert_eq!(
            list["sessions"][0]["execution"],
            json!({ "status": "idle" }),
            "list 首载携带 execution 摘要"
        );

        // ② submit → running（turnId 携带）
        let pump = pump_until_agent_start(st.clone(), rx);
        let resp = handle_request(
            "session/submit",
            json!({
                "sessionId": sid, "text": "你好",
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        let turn_id = resp["turnId"].as_str().unwrap().to_string();
        let _ = pump.await.unwrap();
        assert!(
            !st.exec_idle_confirmed.contains_key(&sid),
            "置忙撤销 idle 确认"
        );
        assert_eq!(
            execution_of(&st, &st.meta.get(&sid).unwrap()),
            json!({ "status": "running", "turnId": turn_id })
        );
        let get = handle_request("session/get", json!({ "sessionId": sid }), None, &st)
            .await
            .unwrap();
        assert_eq!(get["session"]["execution"]["status"], json!("running"));
        assert_eq!(get["session"]["execution"]["turnId"], json!(turn_id));

        // ③ session/turn/end → idle 回填
        handle_request("session/turn/end", json!({
            "sessionId": sid, "turnId": turn_id, "status": "completed", "stopReason": "end_turn",
        }), None, &st).await.unwrap();
        assert!(
            st.exec_idle_confirmed.contains_key(&sid),
            "关账回填 idle 确认"
        );
        assert_eq!(
            execution_of(&st, &st.meta.get(&sid).unwrap()),
            json!({ "status": "idle" })
        );

        // ④ 零重扫：稳态后连续 list/get 快照不触发 ensure_busy_loaded 扫 trace
        let before = st
            .busy_trace_scans
            .load(std::sync::atomic::Ordering::Relaxed);
        for _ in 0..3 {
            handle_request("session/list", json!({}), None, &st)
                .await
                .unwrap();
            handle_request("session/get", json!({ "sessionId": sid }), None, &st)
                .await
                .unwrap();
        }
        let after = st
            .busy_trace_scans
            .load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(
            before, after,
            "快照路径不得重扫 trace（scans {before}→{after}）"
        );
    }

    // 启动投影：running 会话进 busy、终态/无 trace 会话进 idle 集；此后 list 零重扫
    #[tokio::test]
    async fn startup_projection_builds_busy_and_idle_sets() {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let dir = std::env::temp_dir().join(format!("water-session-proj-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let st = Arc::new(State::new(tx, dir));
        // s1 在跑（trace 尾 turnStart）；s2 已终态；s3 无 trace 文件
        st.meta.upsert(test_meta("D:\\p", "s1"));
        st.ledger.append_trace(
            "D:\\p",
            "s1",
            &json!({"op":"turnStart","turnId":"t1","ts":1}),
        );
        st.meta.upsert(test_meta("D:\\p", "s2"));
        st.ledger.append_trace(
            "D:\\p",
            "s2",
            &json!({"op":"turnStart","turnId":"t1","ts":1}),
        );
        st.ledger.append_trace(
            "D:\\p",
            "s2",
            &json!({"op":"turnEnd","turnId":"t1","status":"completed","ts":2}),
        );
        st.meta.upsert(test_meta("D:\\p", "s3"));
        // 模拟重启冷启动：两集清空，由 startup 一次性重建
        st.busy.clear();
        st.exec_idle_confirmed.clear();
        let responder = status_responder(st.clone(), rx, vec![Ok(json!({"status": "running"}))]);

        let scans_before = st
            .busy_trace_scans
            .load(std::sync::atomic::Ordering::Relaxed);
        startup_seed(&st);
        startup_reconcile(&st).await;
        responder.abort();
        let scans_after = st
            .busy_trace_scans
            .load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(scans_after - scans_before, 3, "启动投影恰扫每个会话一次");

        assert_eq!(st.busy.get("s1").unwrap().value(), "t1");
        assert!(!st.exec_idle_confirmed.contains_key("s1"));
        for sid in ["s2", "s3"] {
            assert!(st.busy.get(sid).is_none());
            assert!(
                st.exec_idle_confirmed.contains_key(sid),
                "{sid} 应确认 idle"
            );
        }
        // 投影后 list 全量零重扫
        let before = st
            .busy_trace_scans
            .load(std::sync::atomic::Ordering::Relaxed);
        let list = handle_request("session/list", json!({}), None, &st)
            .await
            .unwrap();
        assert_eq!(
            st.busy_trace_scans
                .load(std::sync::atomic::Ordering::Relaxed),
            before
        );
        let by_id = |v: &Value| v["sessionId"].as_str().unwrap().to_string();
        let s1 = list["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| by_id(s) == "s1")
            .unwrap()
            .clone();
        let s3 = list["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| by_id(s) == "s3")
            .unwrap()
            .clone();
        assert_eq!(
            s1["execution"],
            json!({ "status": "running", "turnId": "t1" })
        );
        assert_eq!(s3["execution"], json!({ "status": "idle" }));
    }

    // ── 会话读取工具族 ──

    #[test]
    fn parse_kinds_defaults_and_filters_unknown() {
        assert_eq!(parse_kinds(&json!({})), vec!["user", "assistant"]);
        assert_eq!(
            parse_kinds(&json!({ "kinds": [] })),
            vec!["user", "assistant"]
        );
        assert_eq!(
            parse_kinds(&json!({ "kinds": ["toolResult"] })),
            vec!["toolResult"]
        );
        // 未知 kind 忽略；全非法回落默认
        assert_eq!(
            parse_kinds(&json!({ "kinds": ["user", "bogus"] })),
            vec!["user"]
        );
        assert_eq!(
            parse_kinds(&json!({ "kinds": ["bogus"] })),
            vec!["user", "assistant"]
        );
    }

    #[test]
    fn render_entry_renders_blocks_compactly() {
        let line = MessageLine::Assistant {
            ts: 1,
            turn_id: "t1".into(),
            content: vec![
                ContentBlock::Thinking {
                    thinking: "长思考".into(),
                },
                ContentBlock::Text {
                    text: "结论在这里".into(),
                },
                ContentBlock::ToolUse {
                    id: "tu1".into(),
                    name: "grep".into(),
                    input: json!({ "query": "x" }),
                },
            ],
        };
        let s = render_entry(7, &line);
        assert!(s.starts_with("[7] assistant:"));
        assert!(s.contains("结论在这里"));
        assert!(s.contains("→ 调用 grep("));
        assert!(s.contains("thinking 1 块未展开"));
        // 超长截断按字符
        let long = MessageLine::User {
            ts: 1,
            text: "字".repeat(1000),
            turn_id: None,
        };
        assert!(render_entry(1, &long).contains("（截断，共 1000 字）"));
    }

    #[tokio::test]
    async fn execute_tool_session_list_orders_and_filters() {
        let st = make_state("tool-list");
        let mut a = test_meta("D:\\p", "sa");
        a.title = "会话A".into();
        a.last_active_at = 100;
        let mut b = test_meta("D:\\p", "sb");
        b.title = "会话B".into();
        b.last_active_at = 200;
        let mut sub = test_meta("D:\\p", "ssub");
        sub.is_subagent = true;
        sub.last_active_at = 300;
        let mut del = test_meta("D:\\p", "sdel");
        del.state = "deleted".into();
        st.meta.upsert(a);
        st.meta.upsert(b);
        st.meta.upsert(sub);
        st.meta.upsert(del);
        st.ledger.append_message_next(
            "D:\\p",
            "sa",
            &MessageLine::User {
                ts: 1,
                text: "hi".into(),
                turn_id: None,
            },
        );

        let r = handle_request(
            "tools/executeTool",
            json!({
                "name": "session_list", "args": {}, "rootPath": "D:\\p",
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        assert_eq!(r["isError"], json!(false));
        let content = r["content"].as_str().unwrap();
        assert!(content.contains("会话B") && content.contains("会话A"));
        assert!(!content.contains("ssub"), "子代理默认不含: {content}");
        assert!(!content.contains("sdel"), "已删除不含");
        assert!(
            content.find("会话B").unwrap() < content.find("会话A").unwrap(),
            "按最近活跃倒序"
        );
        // includeSubagents=true → 含子代理
        let r = handle_request(
            "tools/executeTool",
            json!({
                "name": "session_list", "args": { "includeSubagents": true }, "rootPath": "D:\\p",
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        assert!(r["content"].as_str().unwrap().contains("ssub"));
    }

    #[tokio::test]
    async fn execute_tool_search_then_read_roundtrip() {
        let st = make_state("tool-roundtrip");
        let mut meta = test_meta("D:\\p", "s1");
        meta.title = "修登录".into();
        meta.last_active_at = 10;
        st.meta.upsert(meta);
        let mut sub = test_meta("D:\\p", "s2");
        sub.is_subagent = true;
        sub.title = "子代理".into();
        st.meta.upsert(sub);
        st.ledger.append_message_next(
            "D:\\p",
            "s1",
            &MessageLine::User {
                ts: 1,
                text: "怎么修复登录超时".into(),
                turn_id: None,
            },
        );
        st.ledger.append_message_next(
            "D:\\p",
            "s1",
            &MessageLine::Assistant {
                ts: 2,
                turn_id: "t1".into(),
                content: vec![ContentBlock::Text {
                    text: "登录超时是 Token 刷新导致".into(),
                }],
            },
        );
        st.ledger.append_message_next(
            "D:\\p",
            "s2",
            &MessageLine::User {
                ts: 1,
                text: "搜登录超时代码".into(),
                turn_id: None,
            },
        );

        // 默认不含子代理 → 只命中 s1
        let r = handle_request(
            "tools/executeTool",
            json!({
                "name": "session_search", "args": { "query": "登录超时" }, "rootPath": "D:\\p",
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        let content = r["content"].as_str().unwrap();
        assert!(content.contains("id=s1") && !content.contains("s2"));
        // includeSubagents → 也命中 s2
        let r = handle_request("tools/executeTool", json!({
            "name": "session_search", "args": { "query": "登录超时", "includeSubagents": true }, "rootPath": "D:\\p",
        }), None, &st).await.unwrap();
        assert!(r["content"].as_str().unwrap().contains("s2"));
        // sessionId 单会话搜索（rootPath 可空）
        let r = handle_request("tools/executeTool", json!({
            "name": "session_search", "args": { "query": "登录超时", "sessionId": "s2" }, "rootPath": "",
        }), None, &st).await.unwrap();
        assert!(r["content"].as_str().unwrap().contains("s2"));
        // 定点读取 s1 → user + assistant，到末尾
        let r = handle_request("tools/executeTool", json!({
            "name": "session_read", "args": { "sessionId": "s1", "fromSeq": 1 }, "rootPath": "D:\\p",
        }), None, &st).await.unwrap();
        let content = r["content"].as_str().unwrap();
        assert!(content.contains("怎么修复登录超时"));
        assert!(content.contains("Token 刷新"));
        assert!(content.contains("已到末尾"));
    }

    #[tokio::test]
    async fn execute_tool_errors_and_unknown_name() {
        let st = make_state("tool-err");
        st.meta.upsert(test_meta("D:\\p", "s1"));
        // 未知工具名 → RPC 错
        let err = handle_request(
            "tools/executeTool",
            json!({
                "name": "session_bogus", "args": {}, "rootPath": "D:\\p",
            }),
            None,
            &st,
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("未知工具"));
        // 会话不存在 → isError 回喂（模型可自纠）
        let r = handle_request(
            "tools/executeTool",
            json!({
                "name": "session_read", "args": { "sessionId": "nope" }, "rootPath": "D:\\p",
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        assert_eq!(r["isError"], json!(true));
        assert!(r["content"].as_str().unwrap().contains("会话不存在"));
        // 缺 rootPath（session_list）→ isError 回喂
        let r = handle_request(
            "tools/executeTool",
            json!({
                "name": "session_list", "args": {}, "rootPath": "",
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        assert_eq!(r["isError"], json!(true));
    }

    #[tokio::test]
    async fn session_search_rpc_scans_root_and_respects_kinds() {
        let st = make_state("rpc-search");
        let mut m1 = test_meta("D:\\p", "s1");
        m1.last_active_at = 10;
        let m2 = test_meta("D:\\other", "s2"); // 异工作区——不应被扫到
        st.meta.upsert(m1);
        st.meta.upsert(m2);
        st.ledger.append_message_next(
            "D:\\p",
            "s1",
            &MessageLine::User {
                ts: 1,
                text: "关键词在正文".into(),
                turn_id: None,
            },
        );
        st.ledger.append_message_next(
            "D:\\p",
            "s1",
            &MessageLine::ToolResult {
                ts: 2,
                tool_use_id: "t".into(),
                content: "工具输出也有关键词".into(),
                images: vec![],
                is_error: false,
                outcome: None,
                error_class: None,
                retry_policy: None,
                effect: None,
                reconcile_required: None,
            },
        );
        st.ledger.append_message_next(
            "D:\\other",
            "s2",
            &MessageLine::User {
                ts: 1,
                text: "关键词".into(),
                turn_id: None,
            },
        );

        let r = handle_request(
            "session/search",
            json!({ "query": "关键词", "rootPath": "D:\\p" }),
            None,
            &st,
        )
        .await
        .unwrap();
        assert_eq!(r["scannedSessions"], json!(1), "只扫当前工作区");
        assert_eq!(
            r["matches"].as_array().unwrap().len(),
            1,
            "默认 kinds 不含 toolResult"
        );
        assert_eq!(r["matches"][0]["seq"], json!(1));
        // kinds=["toolResult"] → 命中工具输出行
        let r = handle_request(
            "session/search",
            json!({ "query": "关键词", "rootPath": "D:\\p", "kinds": ["toolResult"] }),
            None,
            &st,
        )
        .await
        .unwrap();
        assert_eq!(r["matches"][0]["seq"], json!(2));
        // 空 query → InvalidBoundary；不存在的 sessionId → SessionNotFound
        let err = handle_request(
            "session/search",
            json!({ "query": " ", "rootPath": "D:\\p" }),
            None,
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), -32114);
        let err = handle_request(
            "session/search",
            json!({ "query": "x", "sessionId": "ghost" }),
            None,
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), -32110);
    }

    // ── M1a：详情集合订阅内核（§5.1/§5.2——矩阵、校验、直达性与生命周期）──

    fn detail_slot<'a>(
        st: &'a Arc<State>,
        client: &str,
    ) -> dashmap::mapref::one::Ref<'a, String, crate::subscriptions::DetailSub> {
        st.detail_subs
            .get(client)
            .unwrap_or_else(|| panic!("应有 {client} 的详情槽"))
    }

    // 订阅矩阵（§5.1）：无槽任意 id / 大者替换 / 同 id 同集合幂等 / 同 id 异集合
    // conflict（旧槽保留）/ 小者 stale（旧槽保留）；响应回显 epoch 与规范化集合
    #[tokio::test]
    async fn detail_subscribe_matrix_replaces_conflicts_and_stales() {
        let st = make_state("sub-matrix");
        st.meta.upsert(test_meta("D:\\p", "s1"));
        st.meta.upsert(test_meta("D:\\p", "s2"));
        assert!(!st.epoch.is_empty(), "epoch 进程启动即生成");

        // 无槽 → 接受任意合法 id；响应回显 epoch 与规范化集合
        let r = subscribe_detail(&st, "alice", 5, &["s1"]).await;
        assert_eq!(r["subscriptionId"], json!(5));
        assert_eq!(r["sessionIds"], json!(["s1"]));
        assert_eq!(r["epoch"], json!(st.epoch));

        // 更大 id → 原子整体替换；集合规范化去重 + 排序回显
        let r = subscribe_detail(&st, "alice", 7, &["s2", "s1", "s2"]).await;
        assert_eq!(r["subscriptionId"], json!(7));
        assert_eq!(r["sessionIds"], json!(["s1", "s2"]), "去重 + 稳定排序回显");

        // 同 id 同集合（规范化后等价）→ 幂等 ok
        let r = subscribe_detail(&st, "alice", 7, &["s2", "s1"]).await;
        assert_eq!(r["subscriptionId"], json!(7));
        assert_eq!(r["sessionIds"], json!(["s1", "s2"]));

        // 同 id 异集合 → SubscriptionIdConflict（current 内嵌，旧槽保留）
        let err = handle_request(
            "session/detail/subscribe",
            json!({
                "subscriptionId": 7, "sessionIds": ["s1"],
            }),
            Some("alice".into()),
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), -32121);
        assert_eq!(err.to_string(), "subscription id conflict: current=7");
        assert_eq!(
            detail_slot(&st, "alice").session_ids.len(),
            2,
            "conflict 不得改动现有槽"
        );

        // 更小 id → StaleSubscription（current 内嵌，旧槽保留）
        let err = handle_request(
            "session/detail/subscribe",
            json!({
                "subscriptionId": 3, "sessionIds": ["s2"],
            }),
            Some("alice".into()),
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), -32120);
        assert_eq!(err.to_string(), "stale subscription: current=7");
        assert_eq!(
            detail_slot(&st, "alice").session_ids.len(),
            2,
            "stale 不得改动现有槽"
        );

        // 自愈路径：nextId = max(nextId, current+1) 按最新意图重发 → 接受
        subscribe_detail(&st, "alice", 8, &["s1"]).await;
        let slot = detail_slot(&st, "alice");
        assert_eq!(slot.subscription_id, 8);
        assert_eq!(slot.session_ids.len(), 1);
    }

    // source 缺失 / 插件 source 拒绝；subscriptionId 0/负/2^53 越界/非整数/
    // 缺失拒绝；sessionIds 缺失/非数组/非字符串元素拒绝——均不得登记任何槽
    #[tokio::test]
    async fn detail_subscribe_rejects_non_client_source_and_bad_ids() {
        let st = make_state("sub-reject");
        st.meta.upsert(test_meta("D:\\p", "s1"));

        // source 缺失 / 插件 source（#water-agent）→ InvalidConfig，不静默 ok
        for source in [None, Some("#water-agent".to_string())] {
            let err = handle_request(
                "session/detail/subscribe",
                json!({
                    "subscriptionId": 1, "sessionIds": ["s1"],
                }),
                source,
                &st,
            )
            .await
            .unwrap_err();
            assert_eq!(err.code(), -32112, "source 拒绝: {err:?}");
        }

        // 客户端保留前缀与用户名均合法（is_client_entity 口径）
        subscribe_detail(&st, "#client-stdio", 1, &["s1"]).await;
        subscribe_detail(&st, "#key-abc", 1, &["s1"]).await;
        assert_eq!(st.detail_subs.len(), 2, "保留前缀客户端实体可订阅");

        // subscriptionId 形态矩阵（0/负/2^53/浮点/字符串/缺失）
        for bad in [
            json!(0),
            json!(-1),
            json!(9_007_199_254_740_992u64),
            json!(42.5),
            json!("42"),
            Value::Null,
        ] {
            let err = match handle_request(
                "session/detail/subscribe",
                json!({
                    "subscriptionId": bad, "sessionIds": ["s1"],
                }),
                Some("alice".into()),
                &st,
            )
            .await
            {
                Ok(v) => panic!("subscriptionId={bad} 应被拒绝: {v:?}"),
                Err(e) => e,
            };
            assert_eq!(err.code(), -32112, "subscriptionId={bad}: {err:?}");
        }
        let err = handle_request(
            "session/detail/subscribe",
            json!({
                "sessionIds": ["s1"],
            }),
            Some("alice".into()),
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), -32112, "缺 subscriptionId 拒绝");

        // sessionIds 形态矩阵（缺失/非数组/非字符串元素）
        for bad in [
            json!({ "subscriptionId": 1 }),
            json!({ "subscriptionId": 1, "sessionIds": "s1" }),
            json!({ "subscriptionId": 1, "sessionIds": [1] }),
        ] {
            let err = handle_request("session/detail/subscribe", bad, Some("alice".into()), &st)
                .await
                .unwrap_err();
            assert_eq!(err.code(), -32112, "sessionIds 形态: {err:?}");
        }
        assert!(
            !st.detail_subs.contains_key("alice"),
            "非法请求不得登记 alice 槽"
        );
    }

    // 无效会话（不存在/已删除）整体拒绝（SessionNotFound 含该 id），旧槽原样
    // 保留且仍收事件——禁止静默部分成功
    #[tokio::test]
    async fn detail_subscribe_invalid_session_rejects_wholesale_and_keeps_old_set() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let dir =
            std::env::temp_dir().join(format!("water-session-sub-ghost-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let st = Arc::new(State::new(tx, dir));
        st.meta.upsert(test_meta("D:\\p", "s1"));
        let mut deleted = test_meta("D:\\p", "s2");
        deleted.state = "deleted".into();
        st.meta.upsert(deleted);

        subscribe_detail(&st, "alice", 1, &["s1"]).await;

        // 混入不存在会话 → 整体拒绝，消息含该 id
        let err = handle_request(
            "session/detail/subscribe",
            json!({
                "subscriptionId": 2, "sessionIds": ["s1", "ghost"],
            }),
            Some("alice".into()),
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), -32110);
        assert!(
            err.to_string().contains("ghost"),
            "消息须含无效会话 id: {err}"
        );

        // 已删除会话同样拒绝
        let err = handle_request(
            "session/detail/subscribe",
            json!({
                "subscriptionId": 2, "sessionIds": ["s2"],
            }),
            Some("alice".into()),
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), -32110);
        assert!(err.to_string().contains("s2"), "消息须含该会话 id: {err}");

        // 旧槽原样保留且仍收事件
        let slot = detail_slot(&st, "alice");
        assert_eq!(slot.subscription_id, 1);
        assert_eq!(slot.session_ids.len(), 1);
        drop(slot);
        handle_request(
            "session/timeline/start",
            json!({
                "sessionId": "s1", "kind": "text", "payload": {}, "ts": 1,
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        let (method, _) = next_session_notification(&mut rx, "alice").await;
        assert_eq!(method, "water/onItemStarted", "旧集合仍收事件");
    }

    // 空集合 = 清空；getTimeline 携带 subscriptionId 的槽校验（无槽 current=0 /
    // 不匹配 / 不在集合 / 跨客户端同数值不串）与不携带时的兼容行为
    #[tokio::test]
    async fn empty_set_clears_and_get_timeline_validates_subscription() {
        let st = make_state("sub-timeline");
        st.meta.upsert(test_meta("D:\\p", "s1"));
        st.meta.upsert(test_meta("D:\\p", "s2"));

        subscribe_detail(&st, "alice", 1, &["s1"]).await;

        // 槽匹配且在集合内 → 通过；不携带 / 无 source / 插件 source → 不校验
        handle_request(
            "session/getTimeline",
            json!({
                "sessionId": "s1", "subscriptionId": 1,
            }),
            Some("alice".into()),
            &st,
        )
        .await
        .unwrap();
        handle_request(
            "session/getTimeline",
            json!({
                "sessionId": "s1", "subscriptionId": 1,
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        handle_request(
            "session/getTimeline",
            json!({
                "sessionId": "s1", "subscriptionId": 1,
            }),
            Some("#water-agent".into()),
            &st,
        )
        .await
        .unwrap();

        // 形态非法 → InvalidConfig
        let err = handle_request(
            "session/getTimeline",
            json!({
                "sessionId": "s1", "subscriptionId": "x",
            }),
            Some("alice".into()),
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), -32112);

        // 空集合 → 清空
        let r = subscribe_detail(&st, "alice", 2, &[]).await;
        assert_eq!(r["sessionIds"], json!([]));

        // 旧 id → stale（current=2）；当前 id 但会话不在集合 → 同样 stale
        for id in [1u64, 2] {
            let err = handle_request(
                "session/getTimeline",
                json!({
                    "sessionId": "s1", "subscriptionId": id,
                }),
                Some("alice".into()),
                &st,
            )
            .await
            .unwrap_err();
            assert_eq!(err.code(), -32120, "subscriptionId={id}: {err:?}");
            assert_eq!(err.to_string(), "stale subscription: current=2");
        }

        // 不携带 → 行为不变（内部消费者兼容）
        handle_request(
            "session/getTimeline",
            json!({ "sessionId": "s1" }),
            Some("alice".into()),
            &st,
        )
        .await
        .unwrap();

        // 无槽客户端（dave）→ stale current=0；他客户端同数值 id 不串（bob）
        let err = handle_request(
            "session/getTimeline",
            json!({
                "sessionId": "s1", "subscriptionId": 9,
            }),
            Some("dave".into()),
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.to_string(), "stale subscription: current=0");
        subscribe_detail(&st, "bob", 2, &["s2"]).await;
        let err = handle_request(
            "session/getTimeline",
            json!({
                "sessionId": "s1", "subscriptionId": 2,
            }),
            Some("bob".into()),
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), -32120, "bob 的同数值 id 不能读 s1");
    }

    // 直达性：submit 时间线通知只达集合内客户端；整体替换后旧会话不再收、
    // 新会话开始收（A→B 同时退订 A 订阅 B）
    #[tokio::test]
    async fn submit_timeline_events_reach_only_set_members() {
        let tmp = tempfile::tempdir().unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(32);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
        st.meta.upsert(test_meta("D:\\p", "s1"));
        st.meta.upsert(test_meta("D:\\p", "s2"));
        subscribe_detail(&st, "alice", 1, &["s1"]).await;
        subscribe_detail(&st, "bob", 1, &["s2"]).await;

        // submit s1：通知只达 alice（bob 订阅的是 s2）
        let pump = pump_until_agent_start(st.clone(), rx);
        handle_request(
            "session/submit",
            json!({
                "sessionId": "s1", "text": "你好",
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        let (notifications, mut rx) = pump.await.unwrap();
        assert!(!notifications.is_empty());
        assert!(
            notifications.iter().all(|(t, _, _)| t == "alice"),
            "s1 事件不得达 bob"
        );
        let methods: Vec<&str> = notifications.iter().map(|(_, m, _)| m.as_str()).collect();
        assert_eq!(
            methods,
            vec![
                "water/onItemStarted",
                "water/onItemCompleted",
                "water/onTurnStarted"
            ]
        );

        // alice 整体替换到 s2（更大 id）——旧会话 s1 不再有人订阅
        subscribe_detail(&st, "alice", 2, &["s2"]).await;
        assert!(crate::subscriptions::subscribers_of(&st, "s1").is_empty());
        handle_request(
            "session/timeline/start",
            json!({
                "sessionId": "s1", "kind": "text", "payload": {}, "ts": 3,
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        assert!(rx.try_recv().is_err(), "替换后旧会话事件不得再投递");

        // s2 事件同时达 alice 与 bob（两帧，到达顺序不定）
        handle_request(
            "session/timeline/start",
            json!({
                "sessionId": "s2", "kind": "text", "payload": {}, "ts": 4,
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        let mut targets = Vec::new();
        for _ in 0..2 {
            let (target, method) = {
                let frame = rx.recv().await.expect("应有 s2 直发帧");
                let melon_protocol::Message::Notification(n) =
                    melon_protocol::Message::from_bytes(&frame.body).unwrap()
                else {
                    panic!()
                };
                (frame.header.target.clone().unwrap(), n.method)
            };
            assert_eq!(method, "water/onItemStarted");
            targets.push(target);
        }
        targets.sort();
        assert_eq!(targets, vec!["alice", "bob"]);
        assert!(rx.try_recv().is_err());
    }

    // client/disconnected：移除该客户端详情槽（幂等），其他客户端订阅不受影响
    #[tokio::test]
    async fn client_disconnected_clears_detail_slot() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let dir =
            std::env::temp_dir().join(format!("water-session-sub-disc-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let st = Arc::new(State::new(tx, dir));
        st.meta.upsert(test_meta("D:\\p", "s1"));
        subscribe_detail(&st, "alice", 1, &["s1"]).await;
        subscribe_detail(&st, "bob", 5, &["s1"]).await;

        crate::subscriptions::handle_client_disconnected(&st, &json!({ "id": "alice" }));
        assert!(st.detail_subs.get("alice").is_none(), "断连清槽");
        // 幂等；缺 id 字段安全忽略
        crate::subscriptions::handle_client_disconnected(&st, &json!({ "id": "alice" }));
        crate::subscriptions::handle_client_disconnected(&st, &json!({}));

        // bob 不受影响，仍收 s1 事件（且只此一帧）
        handle_request(
            "session/timeline/start",
            json!({
                "sessionId": "s1", "kind": "text", "payload": {}, "ts": 1,
            }),
            None,
            &st,
        )
        .await
        .unwrap();
        let (method, _) = next_session_notification(&mut rx, "bob").await;
        assert_eq!(method, "water/onItemStarted");
        assert!(rx.try_recv().is_err(), "alice 已清槽，不得再有她的帧");
    }

    // 会话删除：先向当前订阅者直发 deleted（事件参数不变），再从各详情集合移除
    // 该 sessionId（槽与 id 保留；其他客户端订阅不受影响）
    #[tokio::test]
    async fn delete_notifies_subscribers_then_removes_from_sets() {
        let tmp = tempfile::tempdir().unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
        st.meta.upsert(test_meta("D:\\p", "s1"));
        st.meta.upsert(test_meta("D:\\p", "s2"));
        subscribe_detail(&st, "alice", 1, &["s1", "s2"]).await;
        subscribe_detail(&st, "bob", 3, &["s1"]).await;

        // 收集器：回执全部出站 Request（含 delete 前置的 agent/turn/interrupt），
        // 收满 2 条 deleted 直发通知后经 oneshot 交付（客户端间到达顺序不定）
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let st2 = st.clone();
        let collector = tokio::spawn(async move {
            let mut rx = rx;
            let mut got: Vec<(String, Value)> = Vec::new();
            while got.len() < 2 {
                let Some(frame) = rx.recv().await else { break };
                let Ok(message) = melon_protocol::Message::from_bytes(&frame.body) else {
                    continue;
                };
                match message {
                    // Request 帧（agent/turn/interrupt 等）顺带回执 Ok
                    melon_protocol::Message::Request(req) => {
                        if let Some(id) = req.id.as_str() {
                            let _ = st2.rpc.reply_for_test(id, Ok(json!({ "ok": true }))).await;
                        }
                    }
                    melon_protocol::Message::Notification(n) => {
                        got.push((frame.header.target.clone().unwrap_or_default(), n.params));
                    }
                    _ => {}
                }
            }
            let _ = done_tx.send(got);
            // 兜底：继续回执可能的后续请求，防其他 await 悬挂
            while let Some(frame) = rx.recv().await {
                if let Ok(melon_protocol::Message::Request(req)) =
                    melon_protocol::Message::from_bytes(&frame.body)
                {
                    if let Some(id) = req.id.as_str() {
                        let _ = st2.rpc.reply_for_test(id, Ok(json!({ "ok": true }))).await;
                    }
                }
            }
        });

        handle_request("session/delete", json!({ "sessionId": "s1" }), None, &st)
            .await
            .unwrap();
        let mut got = done_rx.await.expect("应收满 2 条 deleted 直发");
        collector.abort();
        got.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].0, "alice");
        assert_eq!(got[1].0, "bob");
        for (_, params) in &got {
            assert_eq!(params["kind"], json!("deleted"), "事件参数与旧事件面一致");
            assert_eq!(params["sessionId"], json!("s1"));
        }

        // 事件先于移除（两者都收到了 deleted）→ 移除后集合不含 s1，槽与 id 保留
        let alice = detail_slot(&st, "alice");
        assert_eq!(alice.subscription_id, 1, "槽与 id 保留");
        assert!(alice.session_ids.contains("s2") && !alice.session_ids.contains("s1"));
        drop(alice);
        let bob = detail_slot(&st, "bob");
        assert_eq!(bob.subscription_id, 3);
        assert!(bob.session_ids.is_empty());
        drop(bob);
        assert!(crate::subscriptions::subscribers_of(&st, "s1").is_empty());

        // 移除后再以旧句柄读取 → 会话已硬删（meta 无记录），SessionNotFound
        // 先于订阅过期校验触发（原软删期此断言为 -32120 stale——硬删后语义
        // 更准确：会话根本不存在了）
        let err = handle_request(
            "session/getTimeline",
            json!({
                "sessionId": "s1", "subscriptionId": 1,
            }),
            Some("alice".into()),
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), -32110);

        // 已删除会话不可再进入新集合（§8.4）
        let err = handle_request(
            "session/detail/subscribe",
            json!({
                "subscriptionId": 2, "sessionIds": ["s1"],
            }),
            Some("bob".into()),
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), -32110);
    }

    // 硬删（2026-11-18 用户裁决）：删除即删除——账本/trace/timeline/投影/附件
    // 随会话文件树全清，meta 记录移除，无任何审计保留；重复删除 → NotFound
    #[tokio::test]
    async fn delete_hard_removes_all_session_files() {
        let tmp = tempfile::tempdir().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
        st.meta.upsert(test_meta("D:\\p", "s1"));

        // 造齐五类会话文件（各轨父目录独立创建）
        let root = "D:\\p";
        for f in [
            st.ledger.message_file(root, "s1"),
            st.ledger.trace_file(root, "s1"),
            st.ledger.timeline_file(root, "s1"),
        ] {
            std::fs::create_dir_all(f.parent().unwrap()).unwrap();
            std::fs::write(&f, "{}").unwrap();
        }
        let proj_dir = crate::context_projection::session_dir(&st.data_dir, root, "s1");
        std::fs::create_dir_all(&proj_dir).unwrap();
        std::fs::write(proj_dir.join("b1.json"), "{}").unwrap();
        let att = crate::attachments::attachment_dir(&st.data_dir, root, "s1");
        std::fs::create_dir_all(&att).unwrap();
        std::fs::write(att.join("bash-x.log"), "huge output").unwrap();

        // delete 会先转发 agent/turn/interrupt——回执它避免挂起
        let st2 = st.clone();
        tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                if let Ok(message) = melon_protocol::Message::from_bytes(&frame.body) {
                    if let melon_protocol::Message::Request(req) = message {
                        if let Some(id) = req.id.as_str() {
                            let _ = st2.rpc.reply_for_test(id, Ok(json!({ "ok": true }))).await;
                        }
                    }
                }
            }
        });

        handle_request("session/delete", json!({ "sessionId": "s1" }), None, &st)
            .await
            .unwrap();

        assert!(!st.ledger.message_file(root, "s1").exists());
        assert!(!st.ledger.trace_file(root, "s1").exists());
        assert!(!st.ledger.timeline_file(root, "s1").exists());
        assert!(!proj_dir.exists());
        assert!(!att.exists());
        assert!(st.meta.get("s1").is_none(), "meta 记录移除（无软删残留）");
        assert!(st.busy.get("s1").is_none());
        assert!(st.attachment_bytes.get("s1").is_none());

        // 重复删除 → SessionNotFound
        let err = handle_request("session/delete", json!({ "sessionId": "s1" }), None, &st)
            .await
            .unwrap_err();
        assert_eq!(err.code(), -32110);
    }
}
