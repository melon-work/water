// ── 后台 bash 生命周期（批次4）──
// 同一 TerminalEventStream / OutputBuffer / SpillStream 可由前台软等待直接移交；
// 活跃并发与已完成记录保留完全分离，任何清理路径都不得 kill 最老活跃任务。

use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::Arc;

use crate::builtin::bash::{OutputBuffer, SpillStream};
use crate::protocol::{Effect, Risk, TermEvent, ToolOutput};
use crate::registry::{Tool, ToolContext, ToolSpec};
use crate::rpc::call_plugin_rpc;
use crate::{State, TerminalEventStream};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub const BUF_CAP: usize = 1024 * 1024;
pub const MAX_RUNNING_JOBS: usize = 20;
pub const COMPLETED_JOB_LIMIT: usize = 20;
/// 兼容批3测试/错误文案中的旧名；现在只表示已完成记录保留数。
pub const JOB_LIMIT: usize = COMPLETED_JOB_LIMIT;
const EXIT_UNSET: i32 = i32::MIN;
const NOTIFICATION_RETRY_INTERVAL_SECS: u64 = 5;
const STOPPING_TIMEOUT_BACKOFF_SECS: u64 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum JobStatus {
    Running,
    Stopping,
    Succeeded,
    Failed,
    Timeout,
    Stopped,
    Lost,
}

impl JobStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Stopping => "stopping",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Timeout => "timeout",
            Self::Stopped => "stopped",
            Self::Lost => "lost",
        }
    }

    fn terminal(self) -> bool {
        !matches!(self, Self::Running | Self::Stopping)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StopReason {
    User,
    Timeout,
}

#[derive(Debug)]
struct JobState {
    status: JobStatus,
    stop_reason: Option<StopReason>,
    finalizing: bool,
    notification_sent: bool,
    /// 仅内存：避免周期重试与恢复/实时收尾并发投递同一 job。
    notification_in_flight: bool,
}

pub struct BackgroundJob {
    pub term_id: String,
    pub(crate) buf: std::sync::Mutex<OutputBuffer>,
    pub done: AtomicBool,
    pub exit_code: AtomicI32,
    pub started_at: i64,
    pub seq: u64,
    pub session_id: Option<String>,
    pub turn_id: Option<String>,
    pub call_id: String,
    pub caller: String,
    pub root_path: String,
    pub resume_on_complete: bool,
    pub spill_path: std::sync::Mutex<Option<String>>,
    spill: tokio::sync::Mutex<SpillStream>,
    state: std::sync::Mutex<JobState>,
    changes: tokio::sync::watch::Sender<u64>,
}

impl BackgroundJob {
    #[allow(clippy::too_many_arguments)]
    fn new(
        term_id: String,
        buf: OutputBuffer,
        spill: SpillStream,
        started_at: i64,
        seq: u64,
        session_id: Option<String>,
        turn_id: Option<String>,
        call_id: String,
        caller: String,
        root_path: String,
        resume_on_complete: bool,
        status: JobStatus,
        exit_code: Option<i32>,
        spill_path: Option<String>,
        notification_sent: bool,
    ) -> Self {
        Self {
            term_id,
            buf: std::sync::Mutex::new(buf),
            done: AtomicBool::new(status.terminal()),
            exit_code: AtomicI32::new(exit_code.unwrap_or(EXIT_UNSET)),
            started_at,
            seq,
            session_id,
            turn_id,
            call_id,
            caller,
            root_path,
            resume_on_complete,
            spill_path: std::sync::Mutex::new(spill_path),
            spill: tokio::sync::Mutex::new(spill),
            state: std::sync::Mutex::new(JobState {
                status,
                stop_reason: None,
                finalizing: false,
                notification_sent,
                notification_in_flight: false,
            }),
            changes: tokio::sync::watch::channel(0).0,
        }
    }

    pub fn status(&self) -> JobStatus {
        self.state.lock().unwrap().status
    }

    pub fn running(&self) -> bool {
        !self.done.load(Ordering::SeqCst)
    }

    pub fn cursor(&self) -> u64 {
        self.buf.lock().unwrap().total_seen()
    }

    fn signal(&self) {
        let next = self.changes.borrow().wrapping_add(1);
        self.changes.send_replace(next);
    }
}

#[derive(Clone)]
struct JobMetadata {
    session_id: Option<String>,
    turn_id: Option<String>,
    call_id: String,
    caller: String,
    root_path: String,
}

impl JobMetadata {
    fn from_ctx(ctx: &ToolContext) -> Self {
        Self {
            session_id: ctx.session_id.clone(),
            turn_id: ctx.turn_id.clone(),
            call_id: ctx.call_id.clone(),
            caller: ctx.caller.clone(),
            root_path: ctx.root_path.clone(),
        }
    }
}

/// create 前的活跃槽位预留。commit 前 Drop 会自动释放，覆盖 create 失败与前台先退出。
pub struct BackgroundReservation {
    state: Arc<State>,
    held: bool,
}

impl BackgroundReservation {
    pub fn commit(mut self) {
        self.release();
    }

    fn release(&mut self) {
        if self.held {
            self.state.background_pending.fetch_sub(1, Ordering::SeqCst);
            self.held = false;
        }
    }
}

impl Drop for BackgroundReservation {
    fn drop(&mut self) {
        self.release();
    }
}

pub fn reserve(state: &Arc<State>) -> Result<BackgroundReservation, ToolOutput> {
    let _admission = state.background_admission.lock().unwrap();
    let active = state
        .background_jobs
        .iter()
        .filter(|job| job.value().running())
        .count();
    let pending = state.background_pending.load(Ordering::SeqCst);
    if active + pending >= MAX_RUNNING_JOBS {
        return Err(ToolOutput::err_unavailable(format!(
            "后台 bash 活跃并发已达上限 {MAX_RUNNING_JOBS}（运行中 {active}，创建中 {pending}）；已在 terminal/create 前拒绝，未杀最老任务。请等待完成或 bash_stop 后重试。"
        )));
    }
    state.background_pending.fetch_add(1, Ordering::SeqCst);
    Ok(BackgroundReservation {
        state: state.clone(),
        held: true,
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredJob {
    job_id: String,
    term_id: String,
    status: JobStatus,
    exit_code: Option<i32>,
    started_at: i64,
    seq: u64,
    session_id: Option<String>,
    turn_id: Option<String>,
    call_id: String,
    caller: String,
    root_path: String,
    next: u64,
    #[serde(default)]
    resume_on_complete: bool,
    attachment_path: Option<String>,
    notification_sent: bool,
}

/// 仅持久化生命周期记录，不持久化命令，重启恢复不存在自动重跑入口。
pub struct BackgroundStore {
    file: std::path::PathBuf,
    write_lock: std::sync::Mutex<()>,
}

impl BackgroundStore {
    pub fn new(data_dir: &std::path::Path) -> Self {
        Self {
            file: data_dir.join("background-jobs.json"),
            write_lock: std::sync::Mutex::new(()),
        }
    }

    fn load(&self) -> Vec<StoredJob> {
        std::fs::read_to_string(&self.file)
            .ok()
            .and_then(|text| serde_json::from_str::<Value>(&text).ok())
            .and_then(|v| serde_json::from_value(v["jobs"].clone()).ok())
            .unwrap_or_default()
    }

    fn save(&self, jobs: &[StoredJob]) -> Result<(), String> {
        let _guard = self.write_lock.lock().unwrap();
        if let Some(parent) = self.file.parent() {
            std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
        let tmp = self.file.with_extension("tmp");
        let body =
            serde_json::to_string_pretty(&json!({ "jobs": jobs })).map_err(|e| e.to_string())?;
        std::fs::write(&tmp, body).map_err(|e| e.to_string())?;
        std::fs::rename(&tmp, &self.file).map_err(|e| e.to_string())
    }
}

fn snapshot_jobs(state: &Arc<State>) -> Vec<StoredJob> {
    let mut jobs: Vec<_> = state
        .background_jobs
        .iter()
        .map(|entry| {
            let job_id = entry.key().clone();
            let job = entry.value();
            let exit = job.exit_code.load(Ordering::SeqCst);
            StoredJob {
                job_id,
                term_id: job.term_id.clone(),
                status: job.status(),
                exit_code: (exit != EXIT_UNSET).then_some(exit),
                started_at: job.started_at,
                seq: job.seq,
                session_id: job.session_id.clone(),
                turn_id: job.turn_id.clone(),
                call_id: job.call_id.clone(),
                caller: job.caller.clone(),
                root_path: job.root_path.clone(),
                next: job.cursor(),
                resume_on_complete: job.resume_on_complete,
                attachment_path: job.spill_path.lock().unwrap().clone(),
                notification_sent: job.state.lock().unwrap().notification_sent,
            }
        })
        .collect();
    jobs.sort_by_key(|job| job.seq);
    jobs
}

fn persist_jobs(state: &Arc<State>) {
    if let Err(e) = state.background_store.save(&snapshot_jobs(state)) {
        tracing::warn!("#water-tools: 后台任务记录落盘失败: {e}");
    }
}

/// 只淘汰最老的已投递终态记录；活跃任务与未 ACK 终态都必须保留。
/// 活跃任务即使数量异常超限也绝不在这里 kill/移除。
pub fn prune_completed(state: &Arc<State>) {
    let mut completed: Vec<_> = state
        .background_jobs
        .iter()
        .filter(|entry| {
            let job = entry.value();
            !job.running() && job.state.lock().unwrap().notification_sent
        })
        .map(|entry| (entry.key().clone(), entry.value().seq))
        .collect();
    completed.sort_by_key(|(_, seq)| *seq);
    let excess = completed.len().saturating_sub(COMPLETED_JOB_LIMIT);
    for (job_id, _) in completed.into_iter().take(excess) {
        state.background_jobs.remove(&job_id);
    }
}

fn begin_stop(job: &BackgroundJob, reason: StopReason) -> bool {
    let mut state = job.state.lock().unwrap();
    if state.status != JobStatus::Running || state.finalizing {
        return false;
    }
    state.status = JobStatus::Stopping;
    state.stop_reason = Some(reason);
    drop(state);
    job.signal();
    true
}

fn stop_failed(job: &BackgroundJob, reason: StopReason) {
    let mut state = job.state.lock().unwrap();
    if state.status == JobStatus::Stopping && state.stop_reason == Some(reason) {
        state.status = JobStatus::Running;
        state.stop_reason = None;
        drop(state);
        job.signal();
    }
}

async fn kill_terminal(state: &Arc<State>, term_id: &str) -> Result<(), String> {
    call_plugin_rpc(
        state,
        "#core-terminal",
        "terminal/kill",
        json!({ "sessionId": term_id }),
        5,
    )
    .await
    .map(|_| ())
}

#[allow(clippy::too_many_arguments)]
pub async fn launch(
    ctx: &ToolContext,
    term_id: String,
    events: TerminalEventStream,
    out: OutputBuffer,
    spill: SpillStream,
    hard_deadline: tokio::time::Instant,
    resume_on_complete: bool,
    reservation: BackgroundReservation,
) -> ToolOutput {
    let state = &ctx.state;
    let job_id = format!("bg-{}", uuid::Uuid::new_v4());
    let metadata = JobMetadata::from_ctx(ctx);
    let next = out.total_seen();
    let job = Arc::new(BackgroundJob::new(
        term_id.clone(),
        out,
        spill,
        chrono::Utc::now().timestamp_millis(),
        state.background_job_seq.fetch_add(1, Ordering::SeqCst),
        metadata.session_id,
        metadata.turn_id,
        metadata.call_id,
        metadata.caller,
        metadata.root_path,
        resume_on_complete,
        JobStatus::Running,
        None,
        None,
        false,
    ));
    state.background_jobs.insert(job_id.clone(), job.clone());
    reservation.commit();
    prune_completed(state);
    persist_jobs(state);

    let st = state.clone();
    let pump_id = job_id.clone();
    tokio::spawn(async move { run_job(st, pump_id, job, events, Some(hard_deadline)).await });
    tracing::info!("#water-tools: 后台任务启动 jobId={job_id} term={term_id}");
    ToolOutput::ok(
        format!(
            "后台任务已启动（jobId: {job_id}），running: true，next: {next}。后台执行中；用 bash_output 取增量输出（记住返回的 next 游标），bash_stop 终止。"
        ),
        "bash 后台启动 ✓",
    )
}

async fn run_job(
    state: Arc<State>,
    job_id: String,
    job: Arc<BackgroundJob>,
    mut events: TerminalEventStream,
    mut hard_deadline: Option<tokio::time::Instant>,
) {
    loop {
        tokio::select! {
            ev = events.recv() => {
                match ev {
                    Some(TermEvent::Data(data)) => {
                        let drained = {
                            let mut buf = job.buf.lock().unwrap();
                            buf.push(&data);
                            buf.take_drained()
                        };
                        if !data.is_empty() {
                            job.signal();
                        }
                        if !drained.is_empty() {
                            let mut spill = job.spill.lock().await;
                            spill.push(&drained);
                            spill.flush(&state, false).await;
                            *job.spill_path.lock().unwrap() = spill.path();
                        }
                    }
                    Some(TermEvent::Exit(code)) => {
                        finalize(&state, &job_id, &job, Some(code)).await;
                        break;
                    }
                    None => {
                        finalize(&state, &job_id, &job, None).await;
                        break;
                    }
                }
            }
            _ = tokio::time::sleep_until(hard_deadline.unwrap_or_else(tokio::time::Instant::now)), if hard_deadline.is_some() => {
                if !begin_stop(&job, StopReason::Timeout) {
                    // 用户 kill 已请求但尚未回执时保持 Stopping/User，绝不能用 Timeout
                    // 覆盖 reason；到期检查短退避，避免 expired deadline 造成紧循环。
                    // 用户 kill 失败会回到 Running，下一窗口仍会执行硬超时 kill。
                    if job.status() == JobStatus::Stopping {
                        hard_deadline = Some(
                            tokio::time::Instant::now()
                                + std::time::Duration::from_secs(STOPPING_TIMEOUT_BACKOFF_SECS),
                        );
                    }
                    continue;
                }
                match kill_terminal(&state, &job.term_id).await {
                    Ok(()) => hard_deadline = None,
                    Err(e) => {
                        tracing::warn!("#water-tools: 后台硬超时 kill 失败 job={job_id}: {e}；保持非终态并重试");
                        stop_failed(&job, StopReason::Timeout);
                        hard_deadline = Some(tokio::time::Instant::now() + std::time::Duration::from_secs(1));
                    }
                }
            }
        }
    }
    state.close_terminal(&job.term_id).await;
}

async fn finalize(
    state: &Arc<State>,
    job_id: &str,
    job: &Arc<BackgroundJob>,
    exit_code: Option<i32>,
) {
    let reason = {
        let mut current = job.state.lock().unwrap();
        if current.status.terminal() || current.finalizing {
            return;
        }
        current.finalizing = true;
        current.stop_reason
    };

    // 先完成附件，再公开终态；通知消费者看到状态时，final cursor/路径均已稳定。
    let (drained, tail, next) = {
        let mut buf = job.buf.lock().unwrap();
        let drained = buf.take_drained();
        let (tail, next) = buf.read_from(0);
        (drained, tail, next)
    };
    {
        let mut spill = job.spill.lock().await;
        spill.finish(state, drained, &tail).await;
        *job.spill_path.lock().unwrap() = spill.path();
    }
    let status = match reason {
        Some(StopReason::User) => JobStatus::Stopped,
        Some(StopReason::Timeout) => JobStatus::Timeout,
        None if exit_code == Some(0) => JobStatus::Succeeded,
        None if exit_code.is_some() => JobStatus::Failed,
        None => JobStatus::Lost,
    };
    if let Some(code) = exit_code {
        job.exit_code.store(code, Ordering::SeqCst);
    }
    {
        let mut current = job.state.lock().unwrap();
        current.status = status;
        current.stop_reason = None;
        current.finalizing = false;
    }
    job.done.store(true, Ordering::SeqCst);
    job.signal();
    prune_completed(state);
    persist_jobs(state);
    emit_completed(state, job_id, job, next).await;
}

async fn emit_completed(state: &Arc<State>, job_id: &str, job: &Arc<BackgroundJob>, next: u64) {
    {
        let mut current = job.state.lock().unwrap();
        if current.notification_sent || current.notification_in_flight || !current.status.terminal()
        {
            return;
        }
        current.notification_in_flight = true;
    }
    let status = job.status();
    let exit = job.exit_code.load(Ordering::SeqCst);
    let payload = json!({
        "jobId": job_id,
        "sessionId": job.session_id,
        "turnId": job.turn_id,
        "callId": job.call_id,
        "rootPath": job.root_path,
        "status": status.as_str(),
        "exitCode": (exit != EXIT_UNSET).then_some(exit),
        "next": next,
        "resumeOnComplete": job.resume_on_complete,
        "attachmentPath": job.spill_path.lock().unwrap().clone(),
    });

    let delivered = if job.session_id.is_some() {
        // 有会话时以 Request/ACK 为投递边界：agent 只有在 bashJobDone 落轨且
        // known/pending 登记完成后才应答。超时或 Err 均保持未发送，由周期任务重试。
        match call_plugin_rpc(
            state,
            "#water-agent",
            "agent/onBackgroundJobCompleted",
            payload.clone(),
            15,
        )
        .await
        {
            Ok(v) if v["ok"].as_bool() == Some(true) => Ok(()),
            Ok(v) => Err(format!("agent ACK 缺少 ok=true: {v}")),
            Err(e) => Err(e),
        }
    } else {
        // 无会话没有 agent 持久队列可接入，保留原有 QoS-0 通知语义。
        crate::chain::emit_to_caller(
            state,
            &job.caller,
            "tools/onBackgroundJobCompleted",
            payload.clone(),
        )
        .await;
        Ok(())
    };

    // 原调用方不是 agent（例如直接 tools/call 的客户端）时，agent 的可靠 ACK
    // 负责持久化，原 QoS-0 通知负责保持既有调用方可见性，两者不可互相替代。
    if delivered.is_ok() && job.session_id.is_some() && job.caller != "#water-agent" {
        crate::chain::emit_to_caller(
            state,
            &job.caller,
            "tools/onBackgroundJobCompleted",
            payload,
        )
        .await;
    }

    let mut current = job.state.lock().unwrap();
    current.notification_in_flight = false;
    match delivered {
        Ok(()) => {
            current.notification_sent = true;
            drop(current);
            // 只有成功 ACK 后才持久化 notification_sent=true。
            persist_jobs(state);
        }
        Err(e) => {
            current.notification_sent = false;
            tracing::warn!("#water-tools: 后台完成通知未获 ACK job={job_id}，保留待重试: {e}");
        }
    }
}

/// 只补投未 ACK 的终态记录；不 attach、不 create，也绝不重新执行原命令。
pub async fn retry_unsent_notifications(state: &Arc<State>) {
    let pending: Vec<(String, Arc<BackgroundJob>)> = state
        .background_jobs
        .iter()
        .filter_map(|entry| {
            let job = entry.value();
            let current = job.state.lock().unwrap();
            (current.status.terminal()
                && !current.notification_sent
                && !current.notification_in_flight)
                .then(|| (entry.key().clone(), job.clone()))
        })
        .collect();
    for (job_id, job) in pending {
        let next = job.cursor();
        emit_completed(state, &job_id, &job, next).await;
    }
}

pub async fn notification_retry_loop(state: Arc<State>) {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(
        NOTIFICATION_RETRY_INTERVAL_SECS,
    ));
    loop {
        interval.tick().await;
        retry_unsent_notifications(&state).await;
    }
}

/// 重启只恢复记录：Running/Stopping 一律 lost，不 attach、不 create、不重新执行命令。
pub async fn restore_background_jobs(state: &Arc<State>) {
    let stored = state.background_store.load();
    let mut max_seq = 0;
    for saved in stored {
        max_seq = max_seq.max(saved.seq);
        let lost = matches!(saved.status, JobStatus::Running | JobStatus::Stopping);
        let status = if lost { JobStatus::Lost } else { saved.status };
        let next = saved.next;
        let job = Arc::new(BackgroundJob::new(
            saved.term_id,
            OutputBuffer::at_cursor(BUF_CAP, next),
            SpillStream::restored(
                saved.session_id.as_deref(),
                format!("bash-{}.log", saved.call_id),
                saved.attachment_path.clone(),
            ),
            saved.started_at,
            saved.seq,
            saved.session_id,
            saved.turn_id,
            saved.call_id,
            saved.caller,
            saved.root_path,
            saved.resume_on_complete,
            status,
            saved.exit_code,
            saved.attachment_path,
            if lost { false } else { saved.notification_sent },
        ));
        state
            .background_jobs
            .insert(saved.job_id.clone(), job.clone());
        if lost || !saved.notification_sent {
            // restore 在主读循环启动前运行，不能同步等 ACK（响应也靠该读循环处理）。
            // 异步补投与周期任务共用 in_flight 闸，且只发送、不重跑命令。
            let st = state.clone();
            let restored_id = saved.job_id.clone();
            tokio::spawn(async move {
                emit_completed(&st, &restored_id, &job, next).await;
            });
        }
    }
    state
        .background_job_seq
        .store(max_seq.saturating_add(1), Ordering::SeqCst);
    prune_completed(state);
    persist_jobs(state);
}

fn output_json(job: &BackgroundJob, from: u64, wait_cancelled: bool) -> Value {
    let (output, next, dropped) = {
        let buf = job.buf.lock().unwrap();
        let (output, next) = buf.read_from(from);
        (output, next, buf.dropped())
    };
    let exit_code = job.exit_code.load(Ordering::SeqCst);
    let mut head_note = String::new();
    if from < dropped {
        head_note = match job.spill_path.lock().unwrap().clone() {
            Some(path) => format!(
                "[早期输出 {dropped}B 已转存完整附件：{path}。定位：grep <关键词> \"{path}\" 拿行号，read \"{path}\" offset=<行号> 续读]\n"
            ),
            None => format!("[早期输出因缓冲上限被丢弃 {dropped}B（无会话附件可转存）]\n"),
        };
    }
    let status = job.status();
    let mut content = json!({
        "output": format!("{head_note}{output}"),
        "next": next,
        "running": !status.terminal(),
        "status": status.as_str(),
        "exitCode": (exit_code != EXIT_UNSET).then_some(exit_code),
        "attachmentPath": job.spill_path.lock().unwrap().clone(),
    });
    if wait_cancelled {
        content["waitCancelled"] = json!(true);
    }
    content
}

/// 读取后台任务增量输出
pub struct BashOutputTool;

#[async_trait]
impl Tool for BashOutputTool {
    fn name(&self) -> &str {
        "bash_output"
    }
    fn risk_level(&self) -> Risk {
        Risk::B
    }

    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "bash_output".into(),
            effect: Effect::ReadOnly,
            description: "读取后台 bash 任务的增量输出。from 传上次 next；waitSecs=0..60 事件驱动等待新输出或退出，等待超时 running=true 仍为非错误。".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "jobId": { "type": "string", "description": "后台任务 id（启动返回的 jobId）" },
                    "from": { "type": "integer", "description": "起始游标（上次返回的 next；缺省 0 从头取）" },
                    "waitSecs": { "type": "integer", "minimum": 0, "maximum": 60, "description": "等待新输出/退出的秒数；取消等待不 kill job" },
                },
                "required": ["jobId"],
            }),
        }
    }

    async fn execute(&self, args: Value, ctx: &ToolContext) -> ToolOutput {
        let job_id = args["jobId"].as_str().unwrap_or("").to_string();
        if job_id.is_empty() {
            return ToolOutput::err("缺少 jobId 参数。");
        }
        let wait_secs = match args.get("waitSecs") {
            None => 0,
            Some(value) => match value.as_u64().filter(|secs| *secs <= 60) {
                Some(secs) => secs,
                None => return ToolOutput::err_invalid_input("waitSecs 须为 0..60 的整数秒。"),
            },
        };
        let Some(job) = ctx.state.background_jobs.get(&job_id).map(|j| j.clone()) else {
            return ToolOutput::err(format!(
                "后台任务不存在或已清理（jobId: {job_id}）。仅保留最近 {JOB_LIMIT} 个已完成记录。"
            ));
        };
        let from = args["from"].as_u64().unwrap_or(0);
        if wait_secs == 0 {
            return ToolOutput::ok(
                serde_json::to_string(&output_json(&job, from, false)).unwrap_or_default(),
                "bash_output ✓",
            );
        }

        // subscribe 先于快照：事件发生在两者之间时，changed() 也会立即返回。
        let mut changes = job.changes.subscribe();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(wait_secs);
        let mut wait_cancelled = false;
        loop {
            let (next, running) = {
                let buf = job.buf.lock().unwrap();
                (buf.total_seen(), job.running())
            };
            if next != from || !running {
                break;
            }
            tokio::select! {
                _ = ctx.cancel.cancelled() => {
                    wait_cancelled = true;
                    break;
                }
                _ = tokio::time::sleep_until(deadline) => break,
                _ = changes.changed() => continue,
            }
        }
        ToolOutput::ok(
            serde_json::to_string(&output_json(&job, from, wait_cancelled)).unwrap_or_default(),
            if wait_cancelled {
                "bash_output（等待已取消，job 未终止）"
            } else {
                "bash_output ✓"
            },
        )
    }
}

/// 终止后台任务：Running→Stopping→实际 Exit；kill 失败回 Running，可重试且不置 done。
pub struct BashStopTool;

#[async_trait]
impl Tool for BashStopTool {
    fn name(&self) -> &str {
        "bash_stop"
    }
    fn risk_level(&self) -> Risk {
        Risk::B
    }

    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "bash_stop".into(),
            effect: Effect::Mutating,
            description: "请求终止后台 bash 任务；成功回执表示 Stopping，实际退出后状态才收敛。kill 失败不置 done，可重试。".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "jobId": { "type": "string", "description": "后台任务 id" },
                },
                "required": ["jobId"],
            }),
        }
    }

    async fn execute(&self, args: Value, ctx: &ToolContext) -> ToolOutput {
        let job_id = args["jobId"].as_str().unwrap_or("").to_string();
        if job_id.is_empty() {
            return ToolOutput::err("缺少 jobId 参数。");
        }
        let Some(job) = ctx.state.background_jobs.get(&job_id).map(|j| j.clone()) else {
            return ToolOutput::err(format!(
                "后台任务不存在或已清理（jobId: {job_id}）。仅保留最近 {JOB_LIMIT} 个已完成记录。"
            ));
        };
        if !job.running() {
            let exit_code = job.exit_code.load(Ordering::SeqCst);
            let exit_note = if exit_code == EXIT_UNSET {
                "exitCode 未回填".to_string()
            } else {
                format!("exitCode={exit_code}")
            };
            return ToolOutput::ok(
                format!(
                    "后台任务 {job_id} 已结束（{}，{exit_note}）。",
                    job.status().as_str()
                ),
                "bash_stop 幂等 ✓",
            );
        }
        if job.status() == JobStatus::Stopping {
            return ToolOutput::ok(
                format!("后台任务 {job_id} 正在停止（stopping），等待实际退出。"),
                "bash_stop（stopping）",
            );
        }
        if !begin_stop(&job, StopReason::User) {
            return ToolOutput::ok(
                format!("后台任务 {job_id} 正在输出收尾，无需重复 kill。"),
                "bash_stop（finalizing）",
            );
        }
        match kill_terminal(&ctx.state, &job.term_id).await {
            Ok(()) => ToolOutput::ok(
                format!("后台任务 {job_id} 已请求停止（stopping）；实际退出后经 bash_output/完成通知查询。"),
                "bash_stop（stopping）",
            ),
            Err(e) => {
                stop_failed(&job, StopReason::User);
                ToolOutput::from_rpc_error(
                    format!("后台任务 {job_id} kill 未确认（{e}）；任务未标 done，可重试 bash_stop。"),
                    &e,
                )
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builtin::bash::BashTool;
    use crate::persist::CustomStore;
    use crate::registry::Registry;
    use dashmap::DashMap;
    use melon_protocol::{Frame, Message};
    use tokio_util::sync::CancellationToken;

    use crate::protocol::Posture;

    /// 最小 State（含 background_jobs 面）
    fn bg_test_state(tag: &str) -> (Arc<State>, tokio::sync::mpsc::Receiver<Frame>) {
        let (tx, rx) = tokio::sync::mpsc::channel(32);
        let dir = std::env::temp_dir().join(format!("water-tools-bg-{tag}-{}", std::process::id()));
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
            background_store: BackgroundStore::new(&dir),
            truncation: std::sync::RwLock::new(crate::config::TruncationConfig::default()),
        });
        (state, rx)
    }

    fn tool_ctx(state: &Arc<State>) -> ToolContext {
        ToolContext {
            root_path: "D:/p".into(),
            session_id: None,
            turn_id: Some("t1".into()),
            call_id: "wt-bg-test".into(),
            caller: "#water-agent".into(),
            posture: Posture::Agent,
            state: state.clone(),
            cancel: CancellationToken::new(),
            delta_seq: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }

    /// 拦截 #core-terminal terminal/create，返回调用 id（稍后经 `state.rpc.reply_for_test` 回执，
    /// 可先注入 early 事件再回执）。
    async fn take_terminal_create(
        _state: &Arc<State>,
        rx: &mut tokio::sync::mpsc::Receiver<Frame>,
    ) -> String {
        let frame = loop {
            let f = rx.recv().await.expect("应发 terminal/create");
            // 跳过调用放弃路径的 cancel 意图帧（未公开的设计文档 §3.6）
            if f.header.mode != Some(melon_protocol::FrameMode::Cancel) {
                break f;
            }
        };
        assert_eq!(frame.header.target.as_deref(), Some("#core-terminal"));
        let Message::Request(req) = Message::from_bytes(&frame.body).unwrap() else {
            panic!("应是 Request");
        };
        assert_eq!(req.method, "terminal/create");
        req.id.as_str().expect("call id 应为字符串").to_string()
    }

    async fn reply_terminal_create(
        state: &Arc<State>,
        rx: &mut tokio::sync::mpsc::Receiver<Frame>,
        term_id: &str,
    ) {
        let id = take_terminal_create(state, rx).await;
        assert!(state.rpc.reply_for_test(&id, Ok(json!({ "sessionId": term_id }))).await);
    }

    async fn reply_terminal_kill(
        state: &Arc<State>,
        rx: &mut tokio::sync::mpsc::Receiver<Frame>,
        result: Result<Value, String>,
    ) {
        let frame = loop {
            let f = rx.recv().await.expect("应发 terminal/kill");
            // 跳过调用放弃路径的 cancel 意图帧（未公开的设计文档 §3.6）
            if f.header.mode != Some(melon_protocol::FrameMode::Cancel) {
                break f;
            }
        };
        assert_eq!(frame.header.target.as_deref(), Some("#core-terminal"));
        let Message::Request(req) = Message::from_bytes(&frame.body).unwrap() else {
            panic!("kill 应是 Request")
        };
        assert_eq!(req.method, "terminal/kill");
        let id = req.id.as_str().expect("call id 应为字符串").to_string();
        let _ = state.rpc.reply_for_test(&id, result).await;
    }

    async fn take_background_completed(rx: &mut tokio::sync::mpsc::Receiver<Frame>) -> Value {
        let frame = loop {
            let f = rx.recv().await.expect("应发后台完成通知");
            // 跳过调用放弃路径的 cancel 意图帧（未公开的设计文档 §3.6）
            if f.header.mode != Some(melon_protocol::FrameMode::Cancel) {
                break f;
            }
        };
        let Message::Notification(notification) = Message::from_bytes(&frame.body).unwrap() else {
            panic!("无会话后台完成应是 Notification")
        };
        assert_eq!(notification.method, "tools/onBackgroundJobCompleted");
        notification.params
    }

    async fn take_background_completed_request(
        state: &Arc<State>,
        rx: &mut tokio::sync::mpsc::Receiver<Frame>,
        ack: Result<Value, String>,
    ) -> Value {
        let frame = loop {
            let f = rx.recv().await.expect("应发后台完成可靠投递请求");
            // 跳过调用放弃路径的 cancel 意图帧（未公开的设计文档 §3.6）
            if f.header.mode != Some(melon_protocol::FrameMode::Cancel) {
                break f;
            }
        };
        assert_eq!(frame.header.target.as_deref(), Some("#water-agent"));
        let Message::Request(request) = Message::from_bytes(&frame.body).unwrap() else {
            panic!("有会话后台完成应是 Request")
        };
        assert_eq!(request.method, "agent/onBackgroundJobCompleted");
        let id = request.id.as_str().expect("call id 应为字符串").to_string();
        assert!(state.rpc.reply_for_test(&id, ack).await);
        request.params
    }

    async fn notify_data(state: &Arc<State>, term_id: &str, data: &[u8]) {
        use base64::Engine;
        crate::handle_notification(
            "terminal/onData",
            json!({
                "sessionId": term_id,
                "data": base64::engine::general_purpose::STANDARD.encode(data),
            }),
            state,
        )
        .await;
    }

    async fn notify_exit(state: &Arc<State>, term_id: &str, exit_code: i32) {
        crate::handle_notification(
            "terminal/onExit",
            json!({ "sessionId": term_id, "exitCode": exit_code }),
            state,
        )
        .await;
    }

    /// 等待条件成立（事件泵异步消费，轮询收敛）
    async fn wait_for(mut cond: impl FnMut() -> bool) {
        for _ in 0..400 {
            if cond() {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        panic!("等待条件超时（事件泵未收敛）");
    }

    /// paused-time 测试专用：只让出执行权，不让 Tokio 自动推进到硬超时。
    async fn wait_for_yield(mut cond: impl FnMut() -> bool) {
        for _ in 0..1000 {
            if cond() {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("事件泵未收敛");
    }

    /// 从启动返回 content 中提取 jobId（分隔符与 launch() 文案强耦合——全角括号）
    fn job_id_of(content: &str) -> String {
        content
            .split("jobId: ")
            .nth(1)
            .unwrap()
            .split('）')
            .next()
            .unwrap()
            .to_string()
    }

    fn assert_data(event: Option<TermEvent>, expected: &[u8]) {
        match event {
            Some(TermEvent::Data(data)) => assert_eq!(data, expected),
            other => panic!("期望 Data({:?})，实际 {other:?}", expected),
        }
    }

    fn fake_job(state: &Arc<State>, id: &str, status: JobStatus) -> Arc<BackgroundJob> {
        Arc::new(BackgroundJob::new(
            format!("t-{id}"),
            OutputBuffer::new(BUF_CAP),
            SpillStream::new(None, format!("bash-{id}.log")),
            0,
            state.background_job_seq.fetch_add(1, Ordering::SeqCst),
            None,
            Some("t1".into()),
            format!("call-{id}"),
            "#water-agent".into(),
            "D:/p".into(),
            false,
            status,
            status.terminal().then_some(0),
            None,
            status.terminal(),
        ))
    }

    /// background:true 立即返回：jobId 入表、is_ok、content 含用法提示
    #[tokio::test]
    async fn background_bash_returns_immediately_with_job_id() {
        let (state, mut rx) = bg_test_state("launch");
        let ctx = tool_ctx(&state);
        let task = tokio::spawn(async move {
            BashTool
                .execute(
                    json!({
                        "command": "echo hi", "background": true,
                    }),
                    &ctx,
                )
                .await
        });
        reply_terminal_create(&state, &mut rx, "t-bg-1").await;
        let out = task.await.unwrap();
        assert!(!out.is_error, "后台启动应成功: {}", out.content);
        assert!(
            out.content.contains("jobId"),
            "content 须含 jobId: {}",
            out.content
        );
        assert!(
            out.content.contains("bash_output"),
            "content 须含 bash_output 用法提示"
        );
        assert!(out.content.contains("bash_stop"));
        assert_eq!(state.background_jobs.len(), 1);
        let job_id = job_id_of(&out.content);
        assert!(
            !state
                .background_jobs
                .get(&job_id)
                .unwrap()
                .resume_on_complete
        );
    }

    /// create 回执前已 Data + Exit(23)：前台 attach 后仍须完整收到，退出码不丢。
    #[tokio::test]
    async fn foreground_consumes_early_data_and_exit_23_before_create_response() {
        let (state, mut rx) = bg_test_state("early-foreground");
        let mut ctx = tool_ctx(&state);
        ctx.session_id = None; // 路由单测不进入既有会话附件收尾 RPC
        let task =
            tokio::spawn(
                async move { BashTool.execute(json!({ "command": "early" }), &ctx).await },
            );
        let create = take_terminal_create(&state, &mut rx).await;
        notify_data(&state, "t-early-foreground", b"early-before-create").await;
        notify_exit(&state, "t-early-foreground", 23).await;
        assert!(state.rpc.reply_for_test(&create, Ok(json!({ "sessionId": "t-early-foreground" }))).await);

        let out = tokio::time::timeout(std::time::Duration::from_secs(2), task)
            .await
            .expect("early 回放不得阻塞前台完成")
            .unwrap();
        assert!(out.is_error, "Exit(23) 应保留为非零退出: {}", out.content);
        assert!(
            out.content.contains("early-before-create"),
            "early Data 丢失: {}",
            out.content
        );
        assert!(
            out.content.contains("退出码 23"),
            "early Exit 丢失: {}",
            out.content
        );

        // onExit 已关闭路由，晚到事件不得重新缓存。
        notify_data(&state, "t-early-foreground", b"late").await;
        let terminals = state.terminals.lock().await;
        assert!(terminals.closed.contains("t-early-foreground"));
        assert!(!terminals.early.contains_key("t-early-foreground"));
        assert!(!terminals.live.contains_key("t-early-foreground"));
    }

    /// early 超过 live channel 的 256 容量：attach 不回放进 channel，全部按序直读。
    #[tokio::test]
    async fn more_than_256_early_events_attach_without_deadlock() {
        let (state, _rx) = bg_test_state("early-many");
        for i in 0..300 {
            notify_data(&state, "t-early-many", i.to_string().as_bytes()).await;
        }
        let mut events = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            state.attach_terminal("t-early-many"),
        )
        .await
        .expect("attach 不得向 256 channel 回放 early");
        for i in 0..300 {
            let event = tokio::time::timeout(std::time::Duration::from_secs(2), events.recv())
                .await
                .expect("early 读取不得等待 live channel");
            assert_data(event, i.to_string().as_bytes());
        }
        state.close_terminal("t-early-many").await;
    }

    /// attach 切换边界：early A 必须先于 live B，不能因通道就绪而反超。
    #[tokio::test]
    async fn early_a_is_consumed_before_live_b() {
        let (state, _rx) = bg_test_state("early-order");
        notify_data(&state, "t-early-order", b"A").await;
        let mut events = state.attach_terminal("t-early-order").await;
        notify_data(&state, "t-early-order", b"B").await;
        assert_data(events.recv().await, b"A");
        assert_data(events.recv().await, b"B");
        state.close_terminal("t-early-order").await;
    }

    /// 后台进程在 create 回执前秒退：launch 正常返回，事件泵随后落 done/exitCode/output。
    #[tokio::test]
    async fn background_early_exit_marks_done_and_exit_code() {
        let (state, mut rx) = bg_test_state("early-background");
        let mut ctx = tool_ctx(&state);
        ctx.session_id = None; // 秒退路由测试不依赖会话附件 RPC
        let task = tokio::spawn(async move {
            BashTool
                .execute(
                    json!({
                        "command": "instant", "background": true,
                    }),
                    &ctx,
                )
                .await
        });
        let create = take_terminal_create(&state, &mut rx).await;
        notify_data(&state, "t-early-background", b"instant-output").await;
        notify_exit(&state, "t-early-background", 0).await;
        assert!(state.rpc.reply_for_test(&create, Ok(json!({ "sessionId": "t-early-background" }))).await);
        let out = tokio::time::timeout(std::time::Duration::from_secs(2), task)
            .await
            .expect("后台启动不得等待 early 事件泵")
            .unwrap();
        let job_id = job_id_of(&out.content);
        wait_for(|| {
            state
                .background_jobs
                .get(&job_id)
                .map(|j| j.done.load(Ordering::SeqCst))
                .unwrap_or(false)
        })
        .await;

        let out = BashOutputTool
            .execute(json!({ "jobId": job_id }), &tool_ctx(&state))
            .await;
        let v: Value = serde_json::from_str(&out.content).unwrap();
        assert_eq!(v["output"], "instant-output");
        assert_eq!(v["running"], false);
        assert_eq!(v["exitCode"], 0);
    }

    /// 显式关闭（取消/超时/淘汰同路径）后的晚到通知直接丢弃，不重建 early。
    #[tokio::test]
    async fn late_events_after_close_are_not_recached() {
        let (state, _rx) = bg_test_state("closed-late");
        let mut events = state.attach_terminal("t-closed-late").await;
        state.close_terminal("t-closed-late").await;
        notify_data(&state, "t-closed-late", b"late-data").await;
        notify_exit(&state, "t-closed-late", 9).await;
        assert!(events.recv().await.is_none(), "关闭后 live 不应再收到事件");
        let terminals = state.terminals.lock().await;
        assert!(terminals.closed.contains("t-closed-late"));
        assert!(!terminals.early.contains_key("t-closed-late"));
        assert!(!terminals.live.contains_key("t-closed-late"));
    }

    #[tokio::test]
    async fn early_overflow_is_bounded_and_closed() {
        let (state, _rx) = bg_test_state("early-overflow");
        notify_data(&state, "t-overflow", &vec![b'x'; 4 * 1024 * 1024 + 1]).await;
        let terminals = state.terminals.lock().await;
        assert!(terminals.closed.contains("t-overflow"));
        assert!(!terminals.early.contains_key("t-overflow"));
        assert_eq!(terminals.early_bytes, 0);
    }

    #[tokio::test]
    async fn orphan_ttl_reclaims_early_events() {
        let (state, _rx) = bg_test_state("early-ttl");
        notify_data(&state, "t-ttl", b"orphan").await;
        state
            .terminals
            .lock()
            .await
            .early
            .get_mut("t-ttl")
            .unwrap()
            .last_event = Some(std::time::Instant::now() - crate::EARLY_TERMINAL_TTL);
        state.reap_terminal_orphans().await;
        let terminals = state.terminals.lock().await;
        assert!(terminals.closed.contains("t-ttl"));
        assert!(!terminals.early.contains_key("t-ttl"));
        assert_eq!(terminals.early_bytes, 0);
    }

    #[tokio::test]
    async fn closed_terminal_tombstones_are_lru_bounded() {
        let (state, _rx) = bg_test_state("closed-lru");
        for i in 0..=crate::CLOSED_TERMINALS_MAX {
            state.close_terminal(&format!("t-closed-{i}")).await;
        }
        let terminals = state.terminals.lock().await;
        assert_eq!(terminals.closed.len(), crate::CLOSED_TERMINALS_MAX);
        assert_eq!(terminals.closed_order.len(), crate::CLOSED_TERMINALS_MAX);
        assert!(!terminals.closed.contains("t-closed-0"));
        assert!(terminals
            .closed
            .contains(&format!("t-closed-{}", crate::CLOSED_TERMINALS_MAX)));
    }

    /// 事件泵进缓冲 + bash_output 游标增量与 running/exitCode
    #[tokio::test]
    async fn bash_output_cursor_incremental_and_exit_code() {
        let (state, mut rx) = bg_test_state("cursor");
        let ctx = tool_ctx(&state);
        let task = tokio::spawn(async move {
            BashTool
                .execute(
                    json!({
                        "command": "long job", "background": true,
                    }),
                    &ctx,
                )
                .await
        });
        reply_terminal_create(&state, &mut rx, "t-bg-2").await;
        let out = task.await.unwrap();
        let job_id = job_id_of(&out.content);

        // 模拟 PTY 通知：Data ×2 → Exit(0)，经真实 terminal router 投递。
        notify_data(&state, "t-bg-2", b"hello ").await;
        notify_data(&state, "t-bg-2", b"world").await;
        wait_for(|| {
            state
                .background_jobs
                .get(&job_id)
                .map(|j| j.buf.lock().unwrap().buf_len() == 11)
                .unwrap_or(false)
        })
        .await;

        // from=0 全量：running=true、exitCode=null
        let out = BashOutputTool
            .execute(json!({ "jobId": job_id }), &tool_ctx(&state))
            .await;
        assert!(!out.is_error);
        let v: Value = serde_json::from_str(&out.content).unwrap();
        assert_eq!(v["output"], "hello world");
        assert_eq!(v["next"], 11);
        assert_eq!(v["running"], true);
        assert!(v["exitCode"].is_null(), "未退出时 exitCode 为 null");

        // from=6 增量：只取 "world"
        let out = BashOutputTool
            .execute(json!({ "jobId": job_id, "from": 6 }), &tool_ctx(&state))
            .await;
        let v: Value = serde_json::from_str(&out.content).unwrap();
        assert_eq!(v["output"], "world");
        assert_eq!(v["next"], 11);

        // Exit(0)：running=false、exitCode=0
        notify_exit(&state, "t-bg-2", 0).await;
        wait_for(|| {
            state
                .background_jobs
                .get(&job_id)
                .map(|j| j.done.load(Ordering::SeqCst))
                .unwrap_or(false)
        })
        .await;
        let out = BashOutputTool
            .execute(json!({ "jobId": job_id, "from": 11 }), &tool_ctx(&state))
            .await;
        let v: Value = serde_json::from_str(&out.content).unwrap();
        assert_eq!(v["output"], "");
        assert_eq!(v["next"], 11);
        assert_eq!(v["running"], false);
        assert_eq!(v["exitCode"], 0);
    }

    /// P0 遗留清偿红线：完整流 = 已取走 spill（按序）+ 当前环——逐字节重建一致
    #[test]
    fn job_buffer_spill_plus_ring_reconstructs_full_stream() {
        let cap = 64;
        let mut b = OutputBuffer::new(cap);
        let mut complete = Vec::new();
        for chunk in [
            "a".repeat(30),
            "b".repeat(50),
            "c".repeat(40),
            "d".repeat(20),
            "e".repeat(10),
        ] {
            let bytes = chunk.into_bytes();
            b.push(&bytes);
            complete.extend_from_slice(&bytes);
        }
        assert!(b.dropped() > 0, "已发生丢头");
        let mut got = b.take_drained();
        got.extend_from_slice(&b.buf_bytes());
        assert_eq!(got, complete);
        assert!(b.take_drained().is_empty(), "二次取走为空");
    }

    /// cap 丢头：超 1MB 丢头部，next 前移，from=0 只能取到尾部 1MB
    #[tokio::test]
    async fn buffer_cap_drops_head_and_advances_next() {
        let (state, mut rx) = bg_test_state("cap");
        let ctx = tool_ctx(&state);
        let task = tokio::spawn(async move {
            BashTool
                .execute(json!({ "command": "big", "background": true }), &ctx)
                .await
        });
        reply_terminal_create(&state, &mut rx, "t-bg-3").await;
        let out = task.await.unwrap();
        let job_id = job_id_of(&out.content);

        notify_data(&state, "t-bg-3", &vec![b'x'; BUF_CAP + 300 * 1024]).await;
        wait_for(|| {
            state
                .background_jobs
                .get(&job_id)
                .map(|j| j.buf.lock().unwrap().dropped() == 300 * 1024 as u64)
                .unwrap_or(false)
        })
        .await;
        let out = BashOutputTool
            .execute(json!({ "jobId": job_id, "from": 0 }), &tool_ctx(&state))
            .await;
        let v: Value = serde_json::from_str(&out.content).unwrap();
        let dropped = 300 * 1024;
        assert_eq!(v["next"], (BUF_CAP + dropped) as u64, "next=累计写入量");
        let text = v["output"].as_str().unwrap();
        let (note, rest) = text.split_once('\n').expect("丢头时首行须为提示");
        assert!(
            note.contains("早期输出因缓冲上限被丢弃"),
            "丢头须提示: {note}"
        );
        assert_eq!(rest.len(), BUF_CAP, "丢头后仅剩尾部 1MB");
        // 游标从丢头处继续：from=next-10 只取尾部 10B
        let from = (BUF_CAP + dropped - 10) as u64;
        let out = BashOutputTool
            .execute(json!({ "jobId": job_id, "from": from }), &tool_ctx(&state))
            .await;
        let v: Value = serde_json::from_str(&out.content).unwrap();
        assert_eq!(v["output"].as_str().unwrap(), "xxxxxxxxxx");
        assert_eq!(v["next"], (BUF_CAP + dropped) as u64);
    }

    /// bash_stop 幂等：运行中 → kill+置 done；已结束 → 直接成功；不存在 → 报错
    #[tokio::test]
    async fn bash_stop_idempotent_and_missing_job() {
        let (state, mut rx) = bg_test_state("stop");
        let ctx = tool_ctx(&state);
        let task = tokio::spawn(async move {
            BashTool
                .execute(json!({ "command": "loop", "background": true }), &ctx)
                .await
        });
        reply_terminal_create(&state, &mut rx, "t-bg-4").await;
        let out = task.await.unwrap();
        let job_id = job_id_of(&out.content);

        // 不存在的 job：报错提示已清理/不存在
        let out = BashStopTool
            .execute(json!({ "jobId": "bg-none" }), &tool_ctx(&state))
            .await;
        assert!(out.is_error);
        assert!(out.content.contains("不存在"));

        // 第一次 stop：拦截 terminal/kill 回执 → 成功
        let stop_task = {
            let st = state.clone();
            let jid = job_id.clone();
            tokio::spawn(async move {
                BashStopTool
                    .execute(json!({ "jobId": jid }), &tool_ctx(&st))
                    .await
            })
        };
        let frame = loop {
            let f = rx.recv().await.expect("应发 terminal/kill");
            // 跳过调用放弃路径的 cancel 意图帧（未公开的设计文档 §3.6）
            if f.header.mode != Some(melon_protocol::FrameMode::Cancel) {
                break f;
            }
        };
        assert_eq!(frame.header.target.as_deref(), Some("#core-terminal"));
        let Message::Request(req) = Message::from_bytes(&frame.body).unwrap() else {
            panic!()
        };
        assert_eq!(req.method, "terminal/kill");
        let id = req.id.as_str().expect("call id 应为字符串").to_string();
        assert!(state.rpc.reply_for_test(&id, Ok(json!({ "ok": true }))).await);
        let out = stop_task.await.unwrap();
        assert!(!out.is_error, "首次 stop 应成功: {}", out.content);

        // kill 回执只到 Stopping，不到 done；重复 stop 不重发 kill。
        let job = state.background_jobs.get(&job_id).unwrap();
        assert_eq!(job.status(), JobStatus::Stopping);
        assert!(job.running(), "实际 Exit 前不得置 done");
        drop(job);
        let out = BashStopTool
            .execute(json!({ "jobId": job_id }), &tool_ctx(&state))
            .await;
        assert!(!out.is_error, "重复 stop 幂等成功: {}", out.content);
        assert!(out.content.contains("stopping"));
        assert!(rx.try_recv().is_err(), "stopping 路径不得再发 kill");
    }

    /// 已完成保留与活跃并发分离：只清最老终态，绝不 kill/移除活跃任务。
    #[tokio::test]
    async fn completed_retention_never_evicts_active_jobs() {
        let (state, mut rx) = bg_test_state("retention");
        for i in 0..MAX_RUNNING_JOBS {
            let id = format!("active-{i}");
            state
                .background_jobs
                .insert(id.clone(), fake_job(&state, &id, JobStatus::Running));
        }
        let unsent = fake_job(&state, "done-unsent", JobStatus::Succeeded);
        unsent.state.lock().unwrap().notification_sent = false;
        state.background_jobs.insert("done-unsent".into(), unsent);
        for i in 0..=COMPLETED_JOB_LIMIT {
            let id = format!("done-{i}");
            state
                .background_jobs
                .insert(id.clone(), fake_job(&state, &id, JobStatus::Succeeded));
        }
        prune_completed(&state);
        assert_eq!(
            state.background_jobs.len(),
            MAX_RUNNING_JOBS + COMPLETED_JOB_LIMIT + 1,
            "未 ACK 终态不占可淘汰名额，也不得被清理"
        );
        assert!(
            state.background_jobs.get("done-0").is_none(),
            "最老已投递终态被保留策略清理"
        );
        assert!(
            state.background_jobs.get("done-unsent").is_some(),
            "未 ACK 终态必须保留给周期重试"
        );
        for i in 0..MAX_RUNNING_JOBS {
            assert!(state.background_jobs.get(&format!("active-{i}")).is_some());
        }
        assert!(rx.try_recv().is_err(), "保留策略不得发 terminal/kill");
    }

    /// JobBuffer 纯单元：push/read_from 游标语义
    #[test]
    fn job_buffer_cursor_semantics() {
        let mut b = OutputBuffer::new(10);
        assert_eq!(b.read_from(0), (String::new(), 0));
        b.push(b"abc".as_slice());
        b.push(b"def".as_slice());
        assert_eq!(b.read_from(0).0, "abcdef");
        assert_eq!(b.read_from(3).0, "def");
        assert_eq!(b.read_from(3).1, 6);
        // 超前游标：空输出不回退
        assert_eq!(b.read_from(100), (String::new(), 6));
        // 丢头：dropped 前移 next
        b.push(b"0123456789".as_slice()); // "abcdef0123456789" 16B > 10B
        assert_eq!(b.dropped(), 6);
        let (out, next) = b.read_from(0);
        assert_eq!(next, 16);
        assert_eq!(out, "0123456789", "from=0 只能取到丢头后的尾部");
        assert_eq!(b.read_from(6).0, "0123456789");
    }

    #[tokio::test(start_paused = true)]
    async fn soft_wait_reuses_stream_cursor_and_resume_metadata() {
        let (state, mut rx) = bg_test_state("soft-wait");
        let ctx = tool_ctx(&state);
        let task = tokio::spawn(async move {
            BashTool
                .execute(
                    json!({
                        "command": "soft", "timeoutSecs": 10,
                        "foregroundWaitSecs": 1, "resumeOnComplete": true,
                    }),
                    &ctx,
                )
                .await
        });
        reply_terminal_create(&state, &mut rx, "t-soft").await;
        notify_data(&state, "t-soft", b"A").await;
        let delta = rx.recv().await.expect("前台 Data 应继续走 onToolDelta");
        let Message::Notification(delta) = Message::from_bytes(&delta.body).unwrap() else {
            panic!("delta 应为通知")
        };
        assert_eq!(delta.method, "tools/onToolDelta");
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        let out = task.await.unwrap();
        assert!(!out.is_error, "软等待转后台是成功型结果: {}", out.content);
        assert!(out.content.contains("running: true"));
        let job_id = job_id_of(&out.content);
        let job = state.background_jobs.get(&job_id).unwrap().clone();
        assert_eq!(job.cursor(), 1, "软等待前输出必须留在原 OutputBuffer");
        assert!(job.resume_on_complete);
        assert!(rx.try_recv().is_err(), "转后台不得二次 terminal/create");

        notify_data(&state, "t-soft", b"B").await;
        wait_for_yield(|| {
            state
                .background_jobs
                .get(&job_id)
                .map(|j| j.cursor() == 2)
                .unwrap_or(false)
        })
        .await;
        let out = BashOutputTool
            .execute(json!({"jobId": job_id, "from": 0}), &tool_ctx(&state))
            .await;
        let value: Value = serde_json::from_str(&out.content).unwrap();
        assert_eq!(value["output"], "AB", "软等待前后游标与输出必须连续");
        assert_eq!(value["next"], 2);

        notify_exit(&state, "t-soft", 0).await;
        wait_for_yield(|| {
            state
                .background_jobs
                .get(&job_id)
                .map(|j| !j.running())
                .unwrap_or(false)
        })
        .await;
        let completed = take_background_completed(&mut rx).await;
        assert_eq!(completed["status"], "succeeded");
        assert_eq!(completed["resumeOnComplete"], true);
        assert_eq!(completed["next"], 2);
    }

    #[tokio::test(start_paused = true)]
    async fn background_explicit_timeout_is_hard_deadline_from_process_start() {
        let (state, mut rx) = bg_test_state("hard-timeout");
        let ctx = tool_ctx(&state);
        let task = tokio::spawn(async move {
            BashTool
                .execute(
                    json!({
                        "command": "hard", "background": true, "timeoutSecs": 2,
                    }),
                    &ctx,
                )
                .await
        });
        let create = take_terminal_create(&state, &mut rx).await;
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        assert!(state.rpc.reply_for_test(&create, Ok(json!({"sessionId": "t-hard"}))).await);
        let out = task.await.unwrap();
        let job_id = job_id_of(&out.content);
        // create 耗时也计入进程启动后的硬窗口，只再推进 1s 即到期。
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        reply_terminal_kill(&state, &mut rx, Ok(json!({"ok": true}))).await;
        wait_for_yield(|| {
            state
                .background_jobs
                .get(&job_id)
                .map(|j| j.status() == JobStatus::Stopping)
                .unwrap_or(false)
        })
        .await;
        assert!(
            state.background_jobs.get(&job_id).unwrap().running(),
            "kill ACK 不等于退出"
        );
        notify_data(&state, "t-hard", b"tail").await;
        notify_exit(&state, "t-hard", 143).await;
        wait_for_yield(|| {
            state
                .background_jobs
                .get(&job_id)
                .map(|j| !j.running())
                .unwrap_or(false)
        })
        .await;
        let completed = take_background_completed(&mut rx).await;
        assert_eq!(completed["status"], "timeout");
        assert_eq!(completed["exitCode"], 143);
        assert_eq!(completed["next"], 4);
        assert_eq!(completed["resumeOnComplete"], false);
        assert!(completed.get("output").is_none(), "通知不得携带整份输出");
    }

    #[tokio::test(start_paused = true)]
    async fn soft_and_hard_deadline_race_transitions_once_then_times_out() {
        let (state, mut rx) = bg_test_state("deadline-race");
        let ctx = tool_ctx(&state);
        let task = tokio::spawn(async move {
            BashTool
                .execute(
                    json!({
                        "command": "race", "timeoutSecs": 1, "foregroundWaitSecs": 1,
                    }),
                    &ctx,
                )
                .await
        });
        reply_terminal_create(&state, &mut rx, "t-race").await;
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        let out = task.await.unwrap();
        assert!(!out.is_error, "同 tick 时软等待优先返回 running job");
        let job_id = job_id_of(&out.content);
        reply_terminal_kill(&state, &mut rx, Ok(json!({"ok": true}))).await;
        notify_exit(&state, "t-race", 137).await;
        wait_for_yield(|| {
            state
                .background_jobs
                .get(&job_id)
                .map(|j| !j.running())
                .unwrap_or(false)
        })
        .await;
        assert_eq!(
            state.background_jobs.len(),
            1,
            "只能复用原终端，不得创建第二 job"
        );
        let completed = take_background_completed(&mut rx).await;
        assert_eq!(completed["status"], "timeout");
        assert!(
            rx.try_recv().is_err(),
            "竞态不得产生第二次 create/kill/通知"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn foreground_without_soft_wait_keeps_timeout_kill_behavior() {
        let (state, mut rx) = bg_test_state("foreground-old-timeout");
        let ctx = tool_ctx(&state);
        let task = tokio::spawn(async move {
            BashTool
                .execute(json!({"command": "old", "timeoutSecs": 1}), &ctx)
                .await
        });
        reply_terminal_create(&state, &mut rx, "t-old-timeout").await;
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        reply_terminal_kill(&state, &mut rx, Ok(json!({"ok": true}))).await;
        let out = task.await.unwrap();
        assert!(out.is_error && out.content.contains("命令超时"));
        assert!(state.background_jobs.is_empty(), "未提供软等待不得转后台");
    }

    #[tokio::test]
    async fn completion_notification_after_attachment_is_single_and_complete() {
        let (state, mut rx) = bg_test_state("notify-once");
        let mut ctx = tool_ctx(&state);
        ctx.session_id = Some("s-notify".into());
        let task = tokio::spawn(async move {
            BashTool
                .execute(
                    json!({
                        "command": "notify", "background": true, "resumeOnComplete": true,
                    }),
                    &ctx,
                )
                .await
        });
        reply_terminal_create(&state, &mut rx, "t-notify").await;
        let out = task.await.unwrap();
        let job_id = job_id_of(&out.content);
        notify_data(&state, "t-notify", b"Z").await;
        wait_for(|| {
            state
                .background_jobs
                .get(&job_id)
                .map(|j| j.cursor() == 1)
                .unwrap_or(false)
        })
        .await;
        notify_exit(&state, "t-notify", 0).await;

        let frame = loop {
            let f = rx.recv().await.expect("收尾应先写会话附件");
            // 跳过调用放弃路径的 cancel 意图帧（未公开的设计文档 §3.6）
            if f.header.mode != Some(melon_protocol::FrameMode::Cancel) {
                break f;
            }
        };
        assert_eq!(frame.header.target.as_deref(), Some("#water-session"));
        let Message::Request(req) = Message::from_bytes(&frame.body).unwrap() else {
            panic!("附件写入应是 Request")
        };
        assert_eq!(req.method, "session/attachment/append");
        assert_eq!(req.params["chunk"], "Z");
        let id = req.id.as_str().expect("call id 应为字符串").to_string();
        assert!(state
            .rpc
            .reply_for_test(&id, Ok(json!({"path": "D:/att/background.log", "capped": false})))
            .await);
        wait_for(|| {
            state
                .background_jobs
                .get(&job_id)
                .map(|j| !j.running())
                .unwrap_or(false)
        })
        .await;

        let completed = take_background_completed_request(
            &state,
            &mut rx,
            Ok(json!({"ok": true, "jobId": job_id.clone(), "duplicate": false})),
        )
        .await;
        assert_eq!(completed["jobId"], job_id);
        assert_eq!(completed["sessionId"], "s-notify");
        assert_eq!(completed["turnId"], "t1");
        assert_eq!(completed["callId"], "wt-bg-test");
        assert_eq!(completed["status"], "succeeded");
        assert_eq!(completed["exitCode"], 0);
        assert_eq!(completed["next"], 1);
        assert_eq!(completed["attachmentPath"], "D:/att/background.log");
        assert_eq!(completed["resumeOnComplete"], true);
        assert!(completed.get("output").is_none());
        assert!(!state.background_jobs.get(&job_id).unwrap().running());

        // 重复 Exit 与重复收尾均不得再次发通知。
        notify_exit(&state, "t-notify", 0).await;
        let job = state.background_jobs.get(&job_id).unwrap().clone();
        finalize(&state, &job_id, &job, Some(0)).await;
        assert!(rx.try_recv().is_err(), "完成通知只能发一次");
        wait_for(|| {
            state
                .background_store
                .load()
                .first()
                .map(|job| job.notification_sent)
                .unwrap_or(false)
        })
        .await;
        let stored = state.background_store.load();
        assert_eq!(stored.len(), 1);
        assert!(stored[0].resume_on_complete);
        assert!(stored[0].notification_sent);
    }

    #[tokio::test(start_paused = true)]
    async fn bash_output_wait_wakes_times_out_and_cancels_without_kill() {
        let (state, mut rx) = bg_test_state("output-wait");
        let ctx = tool_ctx(&state);
        let task = tokio::spawn(async move {
            BashTool
                .execute(json!({"command": "wait", "background": true}), &ctx)
                .await
        });
        reply_terminal_create(&state, &mut rx, "t-wait").await;
        let job_id = job_id_of(&task.await.unwrap().content);

        let wait_task = {
            let state = state.clone();
            let job_id = job_id.clone();
            tokio::spawn(async move {
                BashOutputTool
                    .execute(
                        json!({"jobId": job_id, "from": 0, "waitSecs": 30}),
                        &tool_ctx(&state),
                    )
                    .await
            })
        };
        tokio::task::yield_now().await;
        assert!(!wait_task.is_finished());
        notify_data(&state, "t-wait", b"new").await;
        let out = wait_task.await.unwrap();
        let value: Value = serde_json::from_str(&out.content).unwrap();
        assert!(!out.is_error && value["output"] == "new" && value["running"] == true);

        let timeout_wait = {
            let state = state.clone();
            let job_id = job_id.clone();
            tokio::spawn(async move {
                BashOutputTool
                    .execute(
                        json!({"jobId": job_id, "from": 3, "waitSecs": 1}),
                        &tool_ctx(&state),
                    )
                    .await
            })
        };
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        let out = timeout_wait.await.unwrap();
        let value: Value = serde_json::from_str(&out.content).unwrap();
        assert!(!out.is_error, "等待超时 running 不是错误");
        assert_eq!(value["running"], true);
        assert_eq!(value["next"], 3);

        let cancel = CancellationToken::new();
        let cancel_wait = {
            let state = state.clone();
            let job_id = job_id.clone();
            let mut ctx = tool_ctx(&state);
            ctx.cancel = cancel.clone();
            tokio::spawn(async move {
                BashOutputTool
                    .execute(json!({"jobId": job_id, "from": 3, "waitSecs": 60}), &ctx)
                    .await
            })
        };
        tokio::task::yield_now().await;
        cancel.cancel();
        let out = cancel_wait.await.unwrap();
        let value: Value = serde_json::from_str(&out.content).unwrap();
        assert_eq!(value["waitCancelled"], true);
        assert_eq!(value["running"], true);
        assert!(rx.try_recv().is_err(), "取消等待不得 terminal/kill");

        let exit_wait = {
            let state = state.clone();
            let job_id = job_id.clone();
            tokio::spawn(async move {
                BashOutputTool
                    .execute(
                        json!({"jobId": job_id, "from": 3, "waitSecs": 60}),
                        &tool_ctx(&state),
                    )
                    .await
            })
        };
        tokio::task::yield_now().await;
        notify_exit(&state, "t-wait", 0).await;
        let out = exit_wait.await.unwrap();
        let value: Value = serde_json::from_str(&out.content).unwrap();
        assert_eq!(value["running"], false, "退出须立即唤醒等待");
        let _ = take_background_completed(&mut rx).await;

        let invalid = BashOutputTool
            .execute(json!({"jobId": job_id, "waitSecs": 61}), &tool_ctx(&state))
            .await;
        assert!(invalid.is_error && invalid.content.contains("0..60"));
    }

    #[tokio::test(start_paused = true)]
    async fn stopping_user_kill_timeout_backoff_then_recovers_after_kill_failure() {
        let (state, mut rx) = bg_test_state("stopping-timeout-backoff");
        let ctx = tool_ctx(&state);
        let launch_task = tokio::spawn(async move {
            BashTool
                .execute(
                    json!({"command": "stop-race", "background": true, "timeoutSecs": 1}),
                    &ctx,
                )
                .await
        });
        reply_terminal_create(&state, &mut rx, "t-stop-race").await;
        let job_id = job_id_of(&launch_task.await.unwrap().content);

        let st = state.clone();
        let jid = job_id.clone();
        let stop_task = tokio::spawn(async move {
            BashStopTool
                .execute(json!({"jobId": jid}), &tool_ctx(&st))
                .await
        });
        let user_kill = rx.recv().await.expect("用户 stop 应发 terminal/kill");
        let Message::Request(request) = Message::from_bytes(&user_kill.body).unwrap() else {
            panic!("用户 kill 应是 Request")
        };
        assert_eq!(request.method, "terminal/kill");
        let user_kill_id = request.id.as_str().expect("call id 应为字符串").to_string();

        // 用户 kill 未回时硬超时到期：保留 User reason，1s 退避，不并发重发 kill。
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        let job = state.background_jobs.get(&job_id).unwrap().clone();
        assert_eq!(job.status(), JobStatus::Stopping);
        assert_eq!(
            job.state.lock().unwrap().stop_reason,
            Some(StopReason::User)
        );
        assert!(rx.try_recv().is_err(), "Stopping/User 不得紧循环重发 kill");
        // 保持在 kill RPC 自身 5s 超时之前，验证多个退避周期。
        tokio::time::advance(std::time::Duration::from_secs(2)).await;
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert!(rx.try_recv().is_err(), "多次退避检查仍不得重发 kill");

        // 用户 kill 失败回到 Running 后，下一硬超时窗口仍必须生效。
        assert!(state.rpc.reply_for_test(&user_kill_id, Err("user kill failed".into())).await);
        assert!(stop_task.await.unwrap().is_error);
        assert_eq!(job.status(), JobStatus::Running);
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        reply_terminal_kill(&state, &mut rx, Ok(json!({"ok": true}))).await;
        assert_eq!(job.status(), JobStatus::Stopping);
        assert_eq!(
            job.state.lock().unwrap().stop_reason,
            Some(StopReason::Timeout)
        );
        notify_exit(&state, "t-stop-race", 143).await;
        wait_for_yield(|| !job.running()).await;
        assert_eq!(
            take_background_completed(&mut rx).await["status"],
            "timeout"
        );
    }

    #[tokio::test]
    async fn bash_stop_kill_failure_stays_retryable_then_stops_on_exit() {
        let (state, mut rx) = bg_test_state("kill-retry");
        let ctx = tool_ctx(&state);
        let task = tokio::spawn(async move {
            BashTool
                .execute(json!({"command": "retry", "background": true}), &ctx)
                .await
        });
        reply_terminal_create(&state, &mut rx, "t-retry").await;
        let job_id = job_id_of(&task.await.unwrap().content);

        let first = {
            let state = state.clone();
            let job_id = job_id.clone();
            tokio::spawn(async move {
                BashStopTool
                    .execute(json!({"jobId": job_id}), &tool_ctx(&state))
                    .await
            })
        };
        reply_terminal_kill(&state, &mut rx, Err("call channel closed".into())).await;
        let out = first.await.unwrap();
        assert!(out.is_error);
        assert_eq!(out.outcome, crate::protocol::ToolOutcome::OutcomeUnknown);
        let job = state.background_jobs.get(&job_id).unwrap().clone();
        assert_eq!(job.status(), JobStatus::Running);
        assert!(job.running(), "kill 失败不得 done");

        let second = {
            let state = state.clone();
            let job_id = job_id.clone();
            tokio::spawn(async move {
                BashStopTool
                    .execute(json!({"jobId": job_id}), &tool_ctx(&state))
                    .await
            })
        };
        reply_terminal_kill(&state, &mut rx, Ok(json!({"ok": true}))).await;
        assert!(!second.await.unwrap().is_error);
        assert_eq!(job.status(), JobStatus::Stopping);
        assert!(job.running());
        notify_exit(&state, "t-retry", 137).await;
        wait_for(|| !job.running()).await;
        let completed = take_background_completed(&mut rx).await;
        assert_eq!(completed["status"], "stopped");
        assert_eq!(completed["exitCode"], 137);
    }

    #[tokio::test]
    async fn concurrency_limit_rejects_before_create_and_ignores_completed_records() {
        let (state, mut rx) = bg_test_state("admission");
        for i in 0..MAX_RUNNING_JOBS {
            let id = format!("active-{i}");
            state
                .background_jobs
                .insert(id.clone(), fake_job(&state, &id, JobStatus::Running));
        }
        let out = BashTool
            .execute(
                json!({"command": "must-not-create", "background": true}),
                &tool_ctx(&state),
            )
            .await;
        assert!(out.is_error && out.content.contains("terminal/create 前拒绝"));
        assert!(rx.try_recv().is_err(), "达到活跃上限不得 create/kill 最老");
        assert_eq!(state.background_pending.load(Ordering::SeqCst), 0);

        for entry in state.background_jobs.iter() {
            entry.state.lock().unwrap().status = JobStatus::Succeeded;
            entry.done.store(true, Ordering::SeqCst);
            entry.exit_code.store(0, Ordering::SeqCst);
        }
        let task = {
            let state = state.clone();
            tokio::spawn(async move {
                BashTool
                    .execute(
                        json!({"command": "allowed", "background": true}),
                        &tool_ctx(&state),
                    )
                    .await
            })
        };
        reply_terminal_create(&state, &mut rx, "t-admitted").await;
        assert!(!task.await.unwrap().is_error, "已完成记录不占活跃并发槽");
        assert_eq!(state.background_jobs.len(), MAX_RUNNING_JOBS + 1);
        assert!(rx.try_recv().is_err(), "准入不得 kill 旧任务");
    }

    #[tokio::test(start_paused = true)]
    async fn background_default_runtime_uses_configured_maximum() {
        let (state, mut rx) = bg_test_state("configured-timeout");
        state
            .background_config
            .write()
            .unwrap()
            .max_background_runtime_secs = 1;
        let ctx = tool_ctx(&state);
        let task = tokio::spawn(async move {
            BashTool
                .execute(json!({"command": "configured", "background": true}), &ctx)
                .await
        });
        reply_terminal_create(&state, &mut rx, "t-configured").await;
        let job_id = job_id_of(&task.await.unwrap().content);
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        reply_terminal_kill(&state, &mut rx, Ok(json!({"ok": true}))).await;
        notify_exit(&state, "t-configured", 137).await;
        wait_for_yield(|| {
            state
                .background_jobs
                .get(&job_id)
                .map(|j| !j.running())
                .unwrap_or(false)
        })
        .await;
        assert_eq!(
            take_background_completed(&mut rx).await["status"],
            "timeout"
        );
    }

    #[tokio::test]
    async fn completion_ack_failure_retries_and_restore_resends_only_unsent() {
        let tag = "reliable-notification-retry";
        let (state, mut rx) = bg_test_state(tag);
        let mut job = fake_job(&state, "retry", JobStatus::Succeeded);
        Arc::get_mut(&mut job).unwrap().session_id = Some("s-reliable".into());
        job.state.lock().unwrap().notification_sent = false;
        state.background_jobs.insert("bg-retry".into(), job.clone());
        persist_jobs(&state);

        let st = state.clone();
        let j = job.clone();
        let first = tokio::spawn(async move {
            emit_completed(&st, "bg-retry", &j, 0).await;
        });
        let request =
            take_background_completed_request(&state, &mut rx, Err("simulated lost ACK".into()))
                .await;
        assert_eq!(request["jobId"], "bg-retry");
        first.await.unwrap();
        assert!(!job.state.lock().unwrap().notification_sent);
        assert!(!state.background_store.load()[0].notification_sent);

        let st = state.clone();
        let retry = tokio::spawn(async move { retry_unsent_notifications(&st).await });
        let request = take_background_completed_request(
            &state,
            &mut rx,
            Ok(json!({"ok": true, "jobId": "bg-retry", "duplicate": true})),
        )
        .await;
        assert_eq!(request["jobId"], "bg-retry");
        retry.await.unwrap();
        assert!(job.state.lock().unwrap().notification_sent);
        assert!(state.background_store.load()[0].notification_sent);
        retry_unsent_notifications(&state).await;
        assert!(rx.try_recv().is_err(), "已 ACK 终态不得周期重发");

        // 另一条未 ACK 记录用于验证重启恢复：只补投它，已 ACK 的 job 不重发。
        let mut restored_job = fake_job(&state, "restore", JobStatus::Failed);
        Arc::get_mut(&mut restored_job).unwrap().session_id = Some("s-reliable".into());
        restored_job.state.lock().unwrap().notification_sent = false;
        state
            .background_jobs
            .insert("bg-restore".into(), restored_job);
        persist_jobs(&state);
        drop(state);

        let (restored, mut rx) = bg_test_state(tag);
        restore_background_jobs(&restored).await;
        let request = take_background_completed_request(
            &restored,
            &mut rx,
            Ok(json!({"ok": true, "jobId": "bg-restore", "duplicate": false})),
        )
        .await;
        assert_eq!(request["jobId"], "bg-restore");
        wait_for(|| {
            restored
                .background_store
                .load()
                .iter()
                .find(|job| job.job_id == "bg-restore")
                .map(|job| job.notification_sent)
                .unwrap_or(false)
        })
        .await;
        assert!(rx.try_recv().is_err(), "恢复不得重发已 ACK 记录或重跑命令");
        drop(restored);

        let (third, mut rx) = bg_test_state(tag);
        restore_background_jobs(&third).await;
        assert!(rx.try_recv().is_err(), "全部 ACK 后重启保持静默");
    }

    #[tokio::test]
    async fn restart_marks_unresolved_jobs_lost_without_rerun_or_duplicate_notice() {
        let tag = "restart-lost";
        let (state, _rx) = bg_test_state(tag);
        let mut job = fake_job(&state, "persisted", JobStatus::Running);
        Arc::get_mut(&mut job).unwrap().resume_on_complete = true;
        job.buf.lock().unwrap().push(b"lost");
        state.background_jobs.insert("bg-persisted".into(), job);
        persist_jobs(&state);
        drop(state);

        let (restored, mut rx) = bg_test_state(tag);
        restore_background_jobs(&restored).await;
        let job = restored
            .background_jobs
            .get("bg-persisted")
            .unwrap()
            .clone();
        assert_eq!(job.status(), JobStatus::Lost);
        assert_eq!(job.cursor(), 4);
        assert!(job.resume_on_complete);
        let completed = take_background_completed(&mut rx).await;
        assert_eq!(completed["status"], "lost");
        assert_eq!(completed["next"], 4);
        assert_eq!(completed["resumeOnComplete"], true);
        assert!(
            rx.try_recv().is_err(),
            "恢复不得 terminal/create 或自动重跑"
        );
        drop(restored);

        let (third, mut rx) = bg_test_state(tag);
        restore_background_jobs(&third).await;
        assert_eq!(
            third.background_jobs.get("bg-persisted").unwrap().status(),
            JobStatus::Lost
        );
        assert!(rx.try_recv().is_err(), "已通知的 lost 记录重启不得重复通知");
    }

    #[tokio::test]
    async fn resume_on_complete_rejects_non_boolean_before_create() {
        let (state, mut rx) = bg_test_state("resume-invalid");
        let out = BashTool
            .execute(
                json!({"command": "invalid", "background": true, "resumeOnComplete": "true"}),
                &tool_ctx(&state),
            )
            .await;
        assert!(out.is_error && out.content.contains("boolean"));
        assert!(rx.try_recv().is_err());
    }

    /// bash_output 缺参数校验
    #[tokio::test]
    async fn bash_output_requires_job_id() {
        let (state, _rx) = bg_test_state("noargs");
        let out = BashOutputTool.execute(json!({}), &tool_ctx(&state)).await;
        assert!(out.is_error);
        assert!(out.content.contains("jobId"));
    }
}
