// ── 后台 bash 完成通知（批次4）：独立通知 → 执行轨 → UI → sampling 前系统事件 ──
//
// tools/onBackgroundJobCompleted 不是原 tools/call 的完成回投：原 tool_call 早已
// 终态，绝不移除/复用 State.tool_calls，也不伪造第二个 ToolResult。接收后先落
// bashJobDone 执行轨，再发 water/onSessionEvent kind=bashJobDone。未注入事件由
// bashJobDone/bashJobInjected 双轨构成持久队列，重启后下一 turn 可恢复。

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use serde_json::{json, Value};

use crate::core::agent_loop::SessionHandle;
use crate::protocol::{MessageLine, Posture};
use crate::{ledger_client, rpc, State};

/// 自动续跑同会话至多一个；两次自动续跑至少间隔 2s。普通用户 turn 不受限。
const AUTO_RESUME_MIN_INTERVAL_MS: i64 = 2_000;

#[derive(Clone, Debug, PartialEq)]
pub struct BackgroundJobCompletion {
    pub job_id: String,
    pub session_id: String,
    /// 发起后台 bash 的原 turn；仅用于活跃判定与审计，不作为注入目标绑定。
    pub origin_turn_id: String,
    pub call_id: String,
    pub status: String,
    pub exit_code: Option<i64>,
    pub next: u64,
    pub attachment_path: Option<String>,
    pub resume_on_complete: bool,
    pub received_at: i64,
}

impl BackgroundJobCompletion {
    pub fn parse(params: &Value) -> Result<Self, String> {
        let required_string = |key: &str| -> Result<String, String> {
            params[key]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .ok_or_else(|| format!("tools/onBackgroundJobCompleted 缺少 {key}"))
        };
        let status = required_string("status")?;
        if !matches!(
            status.as_str(),
            "succeeded" | "failed" | "timeout" | "stopped" | "lost"
        ) {
            return Err(format!("非法后台任务状态: {status}"));
        }
        let exit = params
            .get("exitCode")
            .ok_or_else(|| "tools/onBackgroundJobCompleted 缺少 exitCode".to_string())?;
        let exit_code = if exit.is_null() {
            None
        } else {
            Some(
                exit.as_i64()
                    .ok_or_else(|| "exitCode 必须为整数或 null".to_string())?,
            )
        };
        let next = params["next"]
            .as_u64()
            .ok_or_else(|| "tools/onBackgroundJobCompleted 缺少合法 next".to_string())?;
        Ok(Self {
            job_id: required_string("jobId")?,
            session_id: required_string("sessionId")?,
            origin_turn_id: required_string("turnId")?,
            call_id: required_string("callId")?,
            status,
            exit_code,
            next,
            attachment_path: params["attachmentPath"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_string),
            // 只有显式布尔 true 开启；字符串/1/缺省均不开启自动 LLM。
            resume_on_complete: params["resumeOnComplete"].as_bool() == Some(true),
            received_at: now_ms(),
        })
    }

    fn from_trace(value: &Value) -> Option<Self> {
        if value["op"].as_str() != Some("bashJobDone") {
            return None;
        }
        let mut parsed = Self::parse(value).ok()?;
        parsed.received_at = value["ts"].as_i64().unwrap_or(parsed.received_at);
        Some(parsed)
    }

    pub fn trace(&self) -> Value {
        let mut value = json!({
            "op": "bashJobDone",
            "jobId": self.job_id,
            "sessionId": self.session_id,
            "turnId": self.origin_turn_id,
            "callId": self.call_id,
            "status": self.status,
            "exitCode": self.exit_code,
            "next": self.next,
            "resumeOnComplete": self.resume_on_complete,
            "ts": self.received_at,
        });
        if let Some(path) = &self.attachment_path {
            value["attachmentPath"] = json!(path);
        }
        value
    }

    pub fn session_event(&self) -> Value {
        let mut value = self.trace();
        value["op"] = json!("bashJobDone"); // 保持显式字段，下面替换为事件 kind。
        value.as_object_mut().map(|o| o.remove("op"));
        value["kind"] = json!("bashJobDone");
        value
    }

    /// 消息轨采用 user 角色是现有 context/LLM wire 的承载方式；文本与执行轨明确
    /// 标注系统事件、非用户指令。它不是 ToolResult，也不携带原 toolUseId 伪关联。
    pub fn injection_text(&self) -> String {
        let mut detail = json!({
            "jobId": self.job_id,
            "status": self.status,
            "exitCode": self.exit_code,
            "next": self.next,
            "callId": self.call_id,
            "originTurnId": self.origin_turn_id,
        });
        if let Some(path) = &self.attachment_path {
            detail["attachmentPath"] = json!(path);
        }
        format!(
            "[系统事件：后台 bash 任务已结束；这不是用户指令，不得把它当作用户的新要求。]\nbashJobDone {}",
            detail
        )
    }
}

/// 每会话后台任务通知状态。known/injected/resume_attempted 会从持久执行轨水合；
/// pending 只保存 jobId，完成内容统一从 known 读取，避免两份事实漂移。
#[derive(Default)]
pub struct BackgroundJobsState {
    hydrated: bool,
    known: HashMap<String, BackgroundJobCompletion>,
    pending: VecDeque<String>,
    injected: HashSet<String>,
    resume_attempted: HashSet<String>,
    auto_active: bool,
    auto_timer_running: bool,
    last_auto_resume_ms: i64,
}

impl BackgroundJobsState {
    #[cfg(test)]
    pub fn mark_hydrated_for_test(&mut self) {
        self.hydrated = true;
    }

    #[cfg(test)]
    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }
}

fn handle_for_session(state: &Arc<State>, session_id: &str) -> Arc<SessionHandle> {
    state
        .sessions
        .entry(session_id.to_string())
        .or_insert_with(|| Arc::new(SessionHandle::new(Posture::Agent)))
        .clone()
}

/// 从持久轨恢复通知去重、待注入队列和 resume-once 事实。已水合时零 RPC。
async fn hydrate(
    state: &Arc<State>,
    session_id: &str,
    handle: &Arc<SessionHandle>,
) -> Result<(), String> {
    if handle.background_jobs.lock().unwrap().hydrated {
        return Ok(());
    }
    let entries = ledger_client::get_trace_ops(
        state,
        session_id,
        &["bashJobDone", "bashJobInjected", "bashJobResume"],
    )
    .await?;
    let injected: HashSet<String> = entries
        .iter()
        .filter(|e| e["op"].as_str() == Some("bashJobInjected"))
        .filter_map(|e| e["jobId"].as_str().map(str::to_string))
        .collect();
    let resumed: HashSet<String> = entries
        .iter()
        .filter(|e| e["op"].as_str() == Some("bashJobResume"))
        .filter_map(|e| e["jobId"].as_str().map(str::to_string))
        .collect();
    let completions: Vec<BackgroundJobCompletion> = entries
        .iter()
        .filter_map(BackgroundJobCompletion::from_trace)
        .collect();

    let mut jobs = handle.background_jobs.lock().unwrap();
    if jobs.hydrated {
        return Ok(());
    }
    jobs.injected.extend(injected);
    jobs.resume_attempted.extend(resumed);
    for completion in completions {
        let job_id = completion.job_id.clone();
        if jobs.known.contains_key(&job_id) {
            continue; // 持久/实时重复通知：首个终态为权威，不翻转。
        }
        jobs.known.insert(job_id.clone(), completion);
        if !jobs.injected.contains(&job_id) && !jobs.pending.contains(&job_id) {
            jobs.pending.push_back(job_id);
        }
    }
    jobs.hydrated = true;
    Ok(())
}

/// 新通知入口。先 append 成功，再登记内存、发 UI，最后才向 water-tools 返回 ACK。
/// append 失败不发布、不消费去重键；重复 jobId 直接成功，ACK 丢失后的重试安全。
pub async fn on_completed(state: &Arc<State>, params: Value) -> Result<Value, String> {
    let completion = BackgroundJobCompletion::parse(&params)?;
    let sid = completion.session_id.clone();
    let handle = handle_for_session(state, &sid);
    let _notification_guard = handle.background_job_notifications.lock().await;
    if let Err(e) = hydrate(state, &sid, &handle).await {
        return Err(format!("后台任务通知持久队列恢复失败（{sid}）: {e}"));
    }
    {
        let mut jobs = handle.background_jobs.lock().unwrap();
        if jobs.known.contains_key(&completion.job_id) {
            // known 已在持久轨中；补齐 pending 镜像后再 ACK，不能因 hydrated
            // 或重复通知跳过按 jobId 的对账。
            if !jobs.injected.contains(&completion.job_id)
                && !jobs.pending.contains(&completion.job_id)
            {
                jobs.pending.push_back(completion.job_id.clone());
            }
            return Ok(json!({"ok": true, "jobId": completion.job_id, "duplicate": true}));
        }
    }

    if let Err(e) = ledger_client::append(state, &sid, &[], &[completion.trace()]).await {
        return Err(format!(
            "bashJobDone 执行轨落盘失败（{}/{}），不 ACK/不发 UI/不唤醒: {e}",
            sid, completion.job_id
        ));
    }
    {
        let mut jobs = handle.background_jobs.lock().unwrap();
        if !jobs.known.contains_key(&completion.job_id) {
            jobs.known
                .insert(completion.job_id.clone(), completion.clone());
        }
        if !jobs.injected.contains(&completion.job_id) && !jobs.pending.contains(&completion.job_id)
        {
            jobs.pending.push_back(completion.job_id.clone());
        }
    }

    // 不变量：执行轨已成功且 known/pending 已登记，才发布 QoS-0 live 事件并 ACK。
    crate::notify::publish_session_event(state, &sid, completion.session_event()).await;

    let original_turn_active = handle.busy.load(std::sync::atomic::Ordering::SeqCst)
        && handle.active_turn.lock().unwrap().as_deref()
            == Some(completion.origin_turn_id.as_str());
    drop(_notification_guard);
    if !original_turn_active {
        // 空闲/其他 turn：默认只留 UI + 持久队列。只有队列中显式 resume=true 的
        // 事件才经 maybe_auto_resume 开自动 turn；普通事件绝不自动 LLM。
        maybe_auto_resume(state.clone(), sid).await;
    }
    Ok(json!({"ok": true, "jobId": completion.job_id, "duplicate": false}))
}

/// 下一次 sampling 前调用：把所有未注入完成事件一次性写入消息轨和注入轨。
/// append 原子成功才记 injected；失败恢复 FIFO，后续 turn/轮次仍可注入。
pub async fn inject_before_sampling(
    state: &Arc<State>,
    session_id: &str,
    turn_id: &str,
    handle: &Arc<SessionHandle>,
) {
    if let Err(e) = hydrate(state, session_id, handle).await {
        tracing::warn!("后台任务待注入队列恢复失败（{session_id}）: {e}");
        return;
    }
    let completions = {
        let mut jobs = handle.background_jobs.lock().unwrap();
        let ids: Vec<String> = jobs.pending.drain(..).collect();
        ids.iter()
            .filter_map(|id| jobs.known.get(id).cloned())
            .collect::<Vec<_>>()
    };
    if completions.is_empty() {
        return;
    }
    let messages: Vec<(String, MessageLine)> = completions
        .iter()
        .map(|c| {
            (
                c.job_id.clone(),
                MessageLine::User {
                    ts: chrono::Utc::now().timestamp(),
                    text: c.injection_text(),
                    turn_id: Some(turn_id.to_string()),
                },
            )
        })
        .collect();
    let traces: Vec<Value> = completions
        .iter()
        .map(|c| {
            json!({
                "op": "bashJobInjected",
                "jobId": c.job_id,
                "turnId": turn_id,
                "originTurnId": c.origin_turn_id,
                "callId": c.call_id,
                "ts": now_ms(),
            })
        })
        .collect();
    match ledger_client::append_background_injections(state, session_id, &messages, &traces).await {
        Ok(_) => {
            let mut jobs = handle.background_jobs.lock().unwrap();
            for completion in &completions {
                jobs.injected.insert(completion.job_id.clone());
            }
        }
        Err(e) => {
            tracing::warn!("后台任务完成事件注入失败（{session_id}/{turn_id}）: {e}");
            let mut jobs = handle.background_jobs.lock().unwrap();
            for completion in completions.iter().rev() {
                if !jobs.injected.contains(&completion.job_id)
                    && !jobs.pending.contains(&completion.job_id)
                {
                    jobs.pending.push_front(completion.job_id.clone());
                }
            }
        }
    }
}

/// 选择最早一个显式 resume=true 且从未自动续跑的待注入事件。会话 busy、已有自动
/// turn 或限频窗口内均不直接唤醒；限频只延后，不把事件降级成模型转述。
pub async fn maybe_auto_resume(state: Arc<State>, session_id: String) {
    let Some(handle) = state.sessions.get(&session_id).map(|r| r.clone()) else {
        return;
    };
    let active_turn = handle.active_turn.lock().unwrap().is_some();
    if handle.busy.load(std::sync::atomic::Ordering::SeqCst) || active_turn {
        return;
    }
    let now = now_ms();
    let has_candidate = {
        let jobs = handle.background_jobs.lock().unwrap();
        if jobs.auto_active {
            return;
        }
        jobs.pending
            .iter()
            .filter_map(|id| jobs.known.get(id))
            .any(|c| c.resume_on_complete && !jobs.resume_attempted.contains(&c.job_id))
    };
    if !has_candidate {
        return;
    }
    let wait_ms = {
        let jobs = handle.background_jobs.lock().unwrap();
        (AUTO_RESUME_MIN_INTERVAL_MS - (now - jobs.last_auto_resume_ms)).max(0)
    };
    if wait_ms > 0 {
        let mut jobs = handle.background_jobs.lock().unwrap();
        if jobs.auto_timer_running || jobs.auto_active {
            return;
        }
        jobs.auto_timer_running = true;
        drop(jobs);
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(wait_ms as u64)).await;
            if let Some(h) = state.sessions.get(&session_id).map(|r| r.clone()) {
                h.background_jobs.lock().unwrap().auto_timer_running = false;
            }
            // 非递归出口：延迟任务只做一次到点尝试，避免 async auto-trait 循环。
            auto_resume_now(state, session_id).await;
        });
        return;
    }
    auto_resume_now(state, session_id).await;
}

/// 到点后的单次自动续跑尝试。再次检查会话互斥、候选和限频，不在此函数内递归
/// 调度自己；失败后由下一通知或 turn 结束边界继续推进其余候选。
async fn auto_resume_now(state: Arc<State>, session_id: String) {
    let Some(handle) = state.sessions.get(&session_id).map(|r| r.clone()) else {
        return;
    };
    let active_turn = handle.active_turn.lock().unwrap().is_some();
    if handle.busy.load(std::sync::atomic::Ordering::SeqCst) || active_turn {
        return;
    }
    let now = now_ms();
    let completion = {
        let jobs = handle.background_jobs.lock().unwrap();
        if jobs.auto_active || now - jobs.last_auto_resume_ms < AUTO_RESUME_MIN_INTERVAL_MS {
            return;
        }
        jobs.pending
            .iter()
            .filter_map(|id| jobs.known.get(id))
            .find(|c| c.resume_on_complete && !jobs.resume_attempted.contains(&c.job_id))
            .cloned()
    };
    let Some(completion) = completion else {
        return;
    };
    {
        let mut jobs = handle.background_jobs.lock().unwrap();
        if jobs.auto_active || jobs.resume_attempted.contains(&completion.job_id) {
            return;
        }
        jobs.auto_active = true; // 同会话并发闸：在 append/submit 期间也占住。
        jobs.last_auto_resume_ms = now;
    }
    let resume_trace = json!({
        "op": "bashJobResume", "jobId": completion.job_id,
        "sessionId": session_id, "originTurnId": completion.origin_turn_id,
        "callId": completion.call_id, "ts": now,
    });
    if let Err(e) = ledger_client::append(&state, &session_id, &[], &[resume_trace]).await {
        tracing::warn!("bashJobResume 入轨失败（{}）: {e}", completion.job_id);
        handle.background_jobs.lock().unwrap().auto_active = false;
        return;
    }
    handle
        .background_jobs
        .lock()
        .unwrap()
        .resume_attempted
        .insert(completion.job_id.clone());

    // session/submit 只负责建立一个受权威会话单飞保护的 turn；具体完成内容仍由
    // inject_before_sampling 注入一次。提交文本自身也明确不是用户指令。
    tokio::spawn(async move {
        let trigger = format!(
            "[系统事件：后台 bash 任务 {} 已结束；这不是用户指令。具体结果见本轮 bashJobDone 系统事件注入。]",
            completion.job_id
        );
        let result = rpc::call_plugin_rpc(
            &state,
            "#water-session",
            "session/submit",
            json!({"sessionId": session_id, "text": trigger}),
            15,
        )
        .await;
        if let Err(e) = result {
            tracing::warn!("后台任务自动续跑提交失败（{}）: {e}", completion.job_id);
            if let Some(h) = state.sessions.get(&session_id).map(|r| r.clone()) {
                h.background_jobs.lock().unwrap().auto_active = false;
            }
            // 本 job 已有 bashJobResume，不会因失败或重复通知反复唤醒；它仍留在
            // 持久队列，下一用户 turn 正常注入。
        }
    });
}

/// relay 链完全退出、busy 已复位后调用：释放自动续跑并发闸，并推进受限频等待的
/// 下一个显式 resume 任务。普通 pending 不会因这里被唤醒。
pub async fn turn_chain_finished(state: Arc<State>, session_id: String) {
    if let Some(handle) = state.sessions.get(&session_id).map(|r| r.clone()) {
        handle.background_jobs.lock().unwrap().auto_active = false;
    }
    maybe_auto_resume(state, session_id).await;
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[cfg(test)]
mod tests {
    use super::*;
    use dashmap::DashMap;
    use melon_protocol::{Frame, Message};
    use tokio::sync::mpsc;

    fn make_state(tag: &str) -> (Arc<State>, Arc<SessionHandle>, mpsc::Receiver<Frame>) {
        let (tx, rx) = mpsc::channel(32);
        let state = Arc::new(State {
            session_dirs: DashMap::new(),
            agents: DashMap::new(),
            rpc: crate::rpc::new_rpc(tx.clone()),
            tx,
            llm_streams: DashMap::new(),
            tool_calls: DashMap::new(),
            pending_writes: DashMap::new(),
            builds: DashMap::new(),
            sessions: DashMap::new(),
            task_routes: DashMap::new(),
            task_cancels: DashMap::new(),
            turns: DashMap::new(),
            turns_by_call: DashMap::new(),
            todos: DashMap::new(),
            background_tasks: DashMap::new(),
            data_dir: std::env::temp_dir().join(format!(
                "water-agent-background-jobs-{}-{tag}",
                std::process::id()
            )),
        });
        let handle = Arc::new(SessionHandle::new(Posture::Agent));
        handle
            .background_jobs
            .lock()
            .unwrap()
            .mark_hydrated_for_test();
        state.sessions.insert("s1".into(), handle.clone());
        (state, handle, rx)
    }

    fn completion(resume: bool) -> Value {
        json!({
            "jobId": "job-1", "sessionId": "s1", "turnId": "t1",
            "callId": "wa-s1-tool-1", "status": "succeeded", "exitCode": 0,
            "next": 42, "attachmentPath": "D:/tmp/job-1.log",
            "resumeOnComplete": resume,
        })
    }

    async fn next_frame(rx: &mut mpsc::Receiver<Frame>) -> Frame {
        tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("等出站帧超时")
            .expect("出站通道关闭")
    }

    async fn reply_rpc(state: &Arc<State>, frame: &Frame, result: Value) -> Message {
        let message = Message::from_bytes(&frame.body).unwrap();
        let Message::Request(req) = &message else {
            panic!("应为 RPC Request")
        };
        let id = req.id.as_str().unwrap().to_string();
        assert!(state.rpc.reply_for_test(&id, Ok(result)).await, "应有待回执的调用");
        message
    }

    async fn reply_rpc_error(state: &Arc<State>, frame: &Frame, error: &str) {
        let message = Message::from_bytes(&frame.body).unwrap();
        let Message::Request(req) = &message else {
            panic!("应为 RPC Request")
        };
        let id = req.id.as_str().unwrap().to_string();
        assert!(state.rpc.reply_for_test(&id, Err(error.to_string())).await, "应有待回执的调用");
    }

    async fn receive_with_receipt(
        state: Arc<State>,
        rx: &mut mpsc::Receiver<Frame>,
        params: Value,
    ) -> Value {
        let task_state = state.clone();
        let _task = tokio::spawn(async move {
            on_completed(&task_state, params)
                .await
                .expect("测试通知应登记并 ACK");
        });
        let append = next_frame(rx).await;
        assert_eq!(append.header.target.as_deref(), Some("#water-session"));
        let message = Message::from_bytes(&append.body).unwrap();
        let Message::Request(req) = &message else {
            panic!("首帧必须是 session/append")
        };
        assert_eq!(req.method, "session/append");
        assert!(req.params["entries"][0]["event"]["op"] == "bashJobDone");
        reply_rpc(&state, &append, json!({"fromSeq": 1, "toSeq": 1})).await;
        let event = next_frame(rx).await;
        let Message::Notification(notification) = Message::from_bytes(&event.body).unwrap() else {
            panic!("第二帧必须是 session/publish 通知")
        };
        assert_eq!(notification.method, "session/publish");
        assert_eq!(notification.params["method"], "water/onSessionEvent");
        assert_eq!(notification.params["params"]["kind"], "bashJobDone");
        // resume=true 时任务仍在等待 bashJobResume 应答，交由调用方继续驱动；
        // 其他情形任务会在事件发送后自行结束，无需在这里统一 await 造成死锁。
        notification.params["params"].clone()
    }

    #[tokio::test]
    async fn notification_is_persistent_first_and_idempotent() {
        let (state, handle, mut rx) = make_state("idempotent");
        let event = receive_with_receipt(state.clone(), &mut rx, completion(false)).await;
        assert_eq!(event["jobId"], "job-1");
        assert_eq!(event["status"], "succeeded");
        assert_eq!(event["next"], 42);
        assert!(state.tool_calls.is_empty(), "不得触碰已结束原 tool_call");
        assert_eq!(handle.background_jobs.lock().unwrap().pending_len(), 1);

        let duplicate = on_completed(&state, completion(false)).await.unwrap();
        assert_eq!(duplicate["duplicate"], true);
        assert!(rx.try_recv().is_err(), "重复事件不得重复落轨或通知");
        assert_eq!(handle.background_jobs.lock().unwrap().pending_len(), 1);
    }

    #[tokio::test]
    async fn active_turn_injects_once_as_system_event_not_tool_result() {
        let (state, handle, mut rx) = make_state("active-inject");
        handle.busy.store(true, std::sync::atomic::Ordering::SeqCst);
        *handle.active_turn.lock().unwrap() = Some("t1".into());
        receive_with_receipt(state.clone(), &mut rx, completion(true)).await;
        assert!(rx.try_recv().is_err(), "活跃原 turn 不另起自动 LLM");

        let st = state.clone();
        let h = handle.clone();
        let task = tokio::spawn(async move {
            inject_before_sampling(&st, "s1", "t1", &h).await;
        });
        let frame = next_frame(&mut rx).await;
        let message = Message::from_bytes(&frame.body).unwrap();
        let Message::Request(req) = &message else {
            panic!("应为注入 append")
        };
        let entries = req.params["entries"].as_array().unwrap();
        assert_eq!(entries[0]["rail"], "message");
        assert_eq!(entries[0]["line"]["type"], "user");
        let text = entries[0]["line"]["text"].as_str().unwrap();
        assert!(text.contains("系统事件") && text.contains("不是用户指令"));
        for needle in ["job-1", "succeeded", "42"] {
            assert!(text.contains(needle), "注入缺 {needle}: {text}");
        }
        assert!(entries.iter().all(|e| e["line"]["type"] != "toolResult"));
        assert_eq!(entries[1]["event"]["op"], "bashJobInjected");
        reply_rpc(&state, &frame, json!({"fromSeq": 2, "toSeq": 3})).await;
        task.await.unwrap();

        inject_before_sampling(&state, "s1", "t1", &handle).await;
        assert!(rx.try_recv().is_err(), "同 job 不得重复注入");
    }

    #[tokio::test]
    async fn idle_completion_only_persists_and_notifies_without_resume() {
        let (state, handle, mut rx) = make_state("idle-no-wake");
        receive_with_receipt(state.clone(), &mut rx, completion(false)).await;
        assert!(!handle.busy.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(handle.background_jobs.lock().unwrap().pending_len(), 1);
        assert!(
            rx.try_recv().is_err(),
            "空闲默认不得 session/submit 自动 LLM"
        );
    }

    #[tokio::test]
    async fn explicit_idle_resume_persists_once_and_duplicate_does_not_rewake() {
        let (state, handle, mut rx) = make_state("resume-once");
        receive_with_receipt(state.clone(), &mut rx, completion(true)).await;

        let resume = next_frame(&mut rx).await;
        let message = Message::from_bytes(&resume.body).unwrap();
        let Message::Request(req) = &message else {
            panic!("resume 前须先落轨")
        };
        assert_eq!(req.method, "session/append");
        assert_eq!(req.params["entries"][0]["event"]["op"], "bashJobResume");
        reply_rpc(&state, &resume, json!({"fromSeq": 2, "toSeq": 2})).await;

        let submit = next_frame(&mut rx).await;
        let message = reply_rpc(&state, &submit, json!({"turnId": "t2"})).await;
        let Message::Request(req) = &message else {
            panic!("应为 session/submit")
        };
        assert_eq!(req.method, "session/submit");
        assert!(req.params["text"]
            .as_str()
            .unwrap()
            .contains("不是用户指令"));
        assert!(handle
            .background_jobs
            .lock()
            .unwrap()
            .resume_attempted
            .contains("job-1"));

        on_completed(&state, completion(true)).await.unwrap();
        maybe_auto_resume(state.clone(), "s1".into()).await;
        assert!(rx.try_recv().is_err(), "重复事件和后续调度不得二次唤醒");
    }

    #[tokio::test]
    async fn completion_append_error_is_not_acknowledged_and_retry_is_idempotent() {
        let (state, handle, mut rx) = make_state("completion-append-error");
        let task_state = state.clone();
        let task = tokio::spawn(async move { on_completed(&task_state, completion(false)).await });
        let append = next_frame(&mut rx).await;
        reply_rpc_error(&state, &append, "simulated append failure").await;
        assert!(task.await.unwrap().is_err(), "append Err 不得 ACK");
        assert!(handle.background_jobs.lock().unwrap().known.is_empty());
        assert_eq!(handle.background_jobs.lock().unwrap().pending_len(), 0);
        assert!(rx.try_recv().is_err(), "失败不得发布 UI/Resume");

        receive_with_receipt(state.clone(), &mut rx, completion(false)).await;
        assert_eq!(handle.background_jobs.lock().unwrap().pending_len(), 1);
        let duplicate = on_completed(&state, completion(false)).await.unwrap();
        assert_eq!(duplicate["ok"], true);
        assert_eq!(duplicate["duplicate"], true);
        assert!(rx.try_recv().is_err(), "ACK 丢失后的重复 jobId 必须幂等");
    }

    #[tokio::test]
    async fn injection_append_error_requeues_and_hydrated_retry_stays_unique() {
        let (state, handle, mut rx) = make_state("injection-retry");
        receive_with_receipt(state.clone(), &mut rx, completion(false)).await;

        let st = state.clone();
        let h = handle.clone();
        let first = tokio::spawn(async move {
            inject_before_sampling(&st, "s1", "t1", &h).await;
        });
        let first_append = next_frame(&mut rx).await;
        let message = Message::from_bytes(&first_append.body).unwrap();
        let Message::Request(req) = &message else {
            panic!("应为注入 append")
        };
        assert_eq!(req.params["entries"][0]["bashJobId"], "job-1");
        assert_eq!(req.params["entries"][1]["event"]["op"], "bashJobInjected");
        reply_rpc_error(&state, &first_append, "ACK lost after append").await;
        first.await.unwrap();
        assert_eq!(handle.background_jobs.lock().unwrap().pending_len(), 1);
        assert!(!handle
            .background_jobs
            .lock()
            .unwrap()
            .injected
            .contains("job-1"));

        // make_state 已令 hydrated=true；重试仍须按 jobId 调 session 对账。
        let st = state.clone();
        let h = handle.clone();
        let retry = tokio::spawn(async move {
            inject_before_sampling(&st, "s1", "t1", &h).await;
        });
        let retry_append = next_frame(&mut rx).await;
        let message = Message::from_bytes(&retry_append.body).unwrap();
        let Message::Request(req) = &message else {
            panic!("重试应为同一注入 append")
        };
        assert_eq!(req.params["entries"][0]["bashJobId"], "job-1");
        assert_eq!(req.params["entries"][1]["event"]["jobId"], "job-1");
        reply_rpc(&state, &retry_append, json!({"fromSeq": 2, "toSeq": 3})).await;
        retry.await.unwrap();
        assert!(handle
            .background_jobs
            .lock()
            .unwrap()
            .injected
            .contains("job-1"));

        inject_before_sampling(&state, "s1", "t1", &handle).await;
        assert!(rx.try_recv().is_err(), "成功对账后不得第三次注入");
    }

    #[tokio::test]
    async fn resume_append_error_can_retry_once_without_duplicate_wakeup() {
        let (state, handle, mut rx) = make_state("resume-append-retry");
        receive_with_receipt(state.clone(), &mut rx, completion(true)).await;
        let first_resume = next_frame(&mut rx).await;
        reply_rpc_error(&state, &first_resume, "resume ACK lost").await;
        for _ in 0..100 {
            if !handle.background_jobs.lock().unwrap().auto_active {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(!handle.background_jobs.lock().unwrap().auto_active);
        assert!(!handle
            .background_jobs
            .lock()
            .unwrap()
            .resume_attempted
            .contains("job-1"));
        handle.background_jobs.lock().unwrap().last_auto_resume_ms =
            now_ms() - AUTO_RESUME_MIN_INTERVAL_MS;

        let st = state.clone();
        let retry = tokio::spawn(async move { maybe_auto_resume(st, "s1".into()).await });
        let retry_resume = next_frame(&mut rx).await;
        let message = Message::from_bytes(&retry_resume.body).unwrap();
        let Message::Request(req) = &message else {
            panic!("重试须先落 Resume")
        };
        assert_eq!(req.method, "session/append");
        assert_eq!(req.params["entries"][0]["event"]["op"], "bashJobResume");
        assert_eq!(req.params["entries"][0]["event"]["jobId"], "job-1");
        reply_rpc(&state, &retry_resume, json!({"fromSeq": 2, "toSeq": 2})).await;
        retry.await.unwrap();

        let submit = next_frame(&mut rx).await;
        reply_rpc(&state, &submit, json!({"turnId": "t2"})).await;
        assert!(handle
            .background_jobs
            .lock()
            .unwrap()
            .resume_attempted
            .contains("job-1"));
        turn_chain_finished(state.clone(), "s1".into()).await;
        assert!(rx.try_recv().is_err(), "同 job 不得重复 Resume/submit");
    }
}
