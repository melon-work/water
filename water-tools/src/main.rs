// #water-tools — 工具注册表 + guard 委托链 + 执行语义（写串行）+ #core-* 桥
// 协议栈同构 water-llm/water-guard/water-session（手写 stdio 帧；melon 帧 JSON-RPC）。
// 同步 RPC 的调用核心与响应侧上下文是 melon-rpc（State.rpc）；收帧循环见 main 末尾。
//
// 插件间 pending 表两类：
//   approvals   — guard/onApprovalResolved → oneshot（执行链挂起等待）
//   terminals   — terminal/onData|onExit → mpsc 流（bash 工具收集 + onToolDelta 转发）

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use futures::{SinkExt, StreamExt};
use melon_protocol::{Codec, Frame};
use melon_rpc::Inbound;
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot};
use tokio_util::codec::{FramedRead, FramedWrite};

mod builtin;
mod chain;
mod checkpoint;
mod config;
mod contrib;
mod persist;
mod protocol;
mod registry;
mod rpc;
mod world_state;

use protocol::{TermEvent, ToolsError};
use registry::Registry;

// libgit2-sys 0.17（git2 0.19）在 Windows MSVC 下未链接 advapi32
// （GetNamedSecurityInfoW / RegOpenKeyExW / CryptoAPI 均位于该库），此处补齐。
// 2026-11-05 checkpoint 重构：引擎整体迁 #water-agent，本插件保留 git2 仅为
// git/init 工具的 init_baseline_repo 落点——链接补丁随之保留
#[cfg(all(windows, target_env = "msvc"))]
#[link(name = "advapi32")]
extern "C" {}

const EARLY_TERMINAL_TTL: Duration = Duration::from_secs(60);
const EARLY_MAX_SESSIONS: usize = 64;
const EARLY_MAX_EVENTS_PER_TERMINAL: usize = 4096;
const EARLY_MAX_BYTES_PER_TERMINAL: usize = 4 * 1024 * 1024;
const EARLY_MAX_TOTAL_BYTES: usize = 16 * 1024 * 1024;
const CLOSED_TERMINALS_MAX: usize = 1024;

#[derive(Default)]
struct EarlyEvents {
    events: VecDeque<TermEvent>,
    bytes: usize,
    last_event: Option<Instant>,
}

#[derive(Default)]
pub struct TerminalRouter {
    live: HashMap<String, mpsc::Sender<TermEvent>>,
    early: HashMap<String, EarlyEvents>,
    early_bytes: usize,
    closed: HashSet<String>,
    closed_order: VecDeque<String>,
}

impl TerminalRouter {
    fn mark_closed(&mut self, term_id: &str) {
        if self.closed.insert(term_id.to_string()) {
            self.closed_order.push_back(term_id.to_string());
            while self.closed_order.len() > CLOSED_TERMINALS_MAX {
                if let Some(oldest) = self.closed_order.pop_front() {
                    self.closed.remove(&oldest);
                }
            }
        }
    }

    fn take_early(&mut self, term_id: &str) -> VecDeque<TermEvent> {
        let early = self.early.remove(term_id).unwrap_or_default();
        self.early_bytes = self.early_bytes.saturating_sub(early.bytes);
        early.events
    }
}

/// 单个终端的有序事件流：create 返回前缓存的事件必须先于 live 通道消费。
/// early 不经过 256 容量的 live 通道，避免 attach 回放时把通知读循环堵死。
pub struct TerminalEventStream {
    early: VecDeque<TermEvent>,
    live: mpsc::Receiver<TermEvent>,
}

impl TerminalEventStream {
    pub async fn recv(&mut self) -> Option<TermEvent> {
        if let Some(event) = self.early.pop_front() {
            return Some(event);
        }
        self.live.recv().await
    }
}

pub struct State {
    pub tx: mpsc::Sender<Frame>,
    /// 同步 RPC 的调用核心：挂起表、两级匹配、超时与取消守卫都在 melon-rpc 里
    pub rpc: rpc::PluginRpc,
    pub approvals: DashMap<String, oneshot::Sender<Value>>,
    /// live / early / closed 必须由同一把锁切换，杜绝 attach 与通知之间的丢事件窗口。
    pub terminals: tokio::sync::Mutex<TerminalRouter>,
    pub write_locks: DashMap<String, Arc<tokio::sync::Semaphore>>, // rootPath → 写串行
    pub calls: DashMap<String, chain::CallRecord>,
    pub registry: Registry,
    /// 自定义工具快照（data/water/tools/custom.json；rpc 透传绑定，2026-10-13）
    pub custom_store: persist::CustomStore,
    /// 后台 bash 活跃 + 已完成记录；清理只针对已完成，不占活跃并发槽。
    pub background_jobs: DashMap<String, Arc<builtin::background::BackgroundJob>>,
    pub background_job_seq: std::sync::atomic::AtomicU64,
    /// create 前原子准入：active + pending 不得超活跃上限。
    pub background_admission: std::sync::Mutex<()>,
    pub background_pending: std::sync::atomic::AtomicUsize,
    pub background_config: std::sync::RwLock<crate::config::BackgroundConfig>,
    pub background_store: builtin::background::BackgroundStore,
    /// 截断阈值（P0 工具截断；config.rs load_disabled 启动装载，缺省对齐 ZCode 范式）
    pub truncation: std::sync::RwLock<crate::config::TruncationConfig>,
}

impl State {
    /// create 返回后的原子 attach：取走全部 early，并为仍在运行的终端装上 live route。
    /// 若 early 已含 Exit，closed 已置位，不再安装 live；tx 随作用域释放让通道收尾。
    pub async fn attach_terminal(&self, term_id: &str) -> TerminalEventStream {
        let (tx, rx) = mpsc::channel::<TermEvent>(256);
        let mut terminals = self.terminals.lock().await;
        let early = terminals.take_early(term_id);
        if !terminals.closed.contains(term_id) {
            terminals.live.insert(term_id.to_string(), tx);
        }
        TerminalEventStream { early, live: rx }
    }

    /// 关闭后保留 tombstone；晚到的 Data/Exit 不得重新建立 early 缓存。
    pub async fn close_terminal(&self, term_id: &str) {
        let mut terminals = self.terminals.lock().await;
        terminals.live.remove(term_id);
        terminals.take_early(term_id);
        terminals.mark_closed(term_id);
    }

    fn kill_orphan_terminal(self: &Arc<Self>, term_id: String) {
        let state = self.clone();
        tokio::spawn(async move {
            tracing::warn!("terminal orphan cleanup: kill {term_id}");
            let _ = rpc::call_plugin_rpc(
                &state,
                "#core-terminal",
                "terminal/kill",
                json!({ "sessionId": term_id }),
                5,
            )
            .await;
        });
    }

    async fn reap_terminal_orphans(self: &Arc<Self>) {
        let stale: Vec<String> = {
            let mut terminals = self.terminals.lock().await;
            let now = Instant::now();
            let ids = terminals
                .early
                .iter()
                .filter(|(_, early)| {
                    early
                        .last_event
                        .map(|last| now.duration_since(last) >= EARLY_TERMINAL_TTL)
                        .unwrap_or(true)
                })
                .map(|(id, _)| id.clone())
                .collect::<Vec<_>>();
            for id in &ids {
                terminals.take_early(id);
                terminals.mark_closed(id);
            }
            ids
        };
        if !stale.is_empty() {
            tracing::warn!("terminal orphan TTL cleanup: {} session(s)", stale.len());
        }
        for id in stale {
            self.kill_orphan_terminal(id);
        }
    }

    async fn route_terminal(self: &Arc<Self>, term_id: &str, event: TermEvent) {
        enum Delivery {
            Live(mpsc::Sender<TermEvent>, TermEvent),
            Buffered,
        }

        let is_exit = matches!(&event, TermEvent::Exit(_));
        let data_len = match &event {
            TermEvent::Data(data) => data.len(),
            TermEvent::Exit(_) => 0,
        };
        let mut orphan = false;
        let delivery = {
            let mut terminals = self.terminals.lock().await;
            if terminals.closed.contains(term_id) {
                return;
            }
            if let Some(tx) = terminals.live.get(term_id).cloned() {
                if is_exit {
                    terminals.live.remove(term_id);
                    terminals.mark_closed(term_id);
                }
                Delivery::Live(tx, event)
            } else {
                let now = Instant::now();
                let stale = terminals
                    .early
                    .get(term_id)
                    .and_then(|early| early.last_event)
                    .map(|last| now.duration_since(last) >= EARLY_TERMINAL_TTL)
                    .unwrap_or(false);
                let too_many_sessions = !terminals.early.contains_key(term_id)
                    && terminals.early.len() >= EARLY_MAX_SESSIONS;
                let too_many_bytes =
                    terminals.early_bytes.saturating_add(data_len) > EARLY_MAX_TOTAL_BYTES;
                let terminal_overflow = data_len > EARLY_MAX_BYTES_PER_TERMINAL
                    || terminals
                        .early
                        .get(term_id)
                        .map(|early| {
                            early.events.len() >= EARLY_MAX_EVENTS_PER_TERMINAL
                                || early.bytes.saturating_add(data_len)
                                    > EARLY_MAX_BYTES_PER_TERMINAL
                        })
                        .unwrap_or(false);
                if stale || too_many_sessions || too_many_bytes || terminal_overflow {
                    terminals.take_early(term_id);
                    terminals.mark_closed(term_id);
                    orphan = true;
                    tracing::warn!(
                        "terminal early buffer overflow/TTL: {term_id} (stale={stale}, sessions={too_many_sessions}, totalBytes={too_many_bytes}, terminal={terminal_overflow})"
                    );
                } else {
                    let early = terminals.early.entry(term_id.to_string()).or_default();
                    early.events.push_back(event);
                    early.bytes = early.bytes.saturating_add(data_len);
                    early.last_event = Some(now);
                    terminals.early_bytes = terminals.early_bytes.saturating_add(data_len);
                    if is_exit {
                        terminals.mark_closed(term_id);
                    }
                }
                Delivery::Buffered
            }
        };

        // 与原有 live 投递一致：锁内只做路由切换，channel 背压不阻塞其他终端。
        if let Delivery::Live(tx, event) = delivery {
            let _ = tx.send(event).await;
        }
        if orphan {
            self.kill_orphan_terminal(term_id.to_string());
        }
    }

    pub fn write_lock(&self, root: &str) -> Arc<tokio::sync::Semaphore> {
        self.write_locks
            .entry(root.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(1)))
            .clone()
    }
}

const METHODS: &[&str] = &[
    "tools/list",
    "tools/call",
    "tools/callStatus",
    "tools/cancel",
    "tools/register",
    "tools/unregister",
    "tools/refreshRegistry",
    "tools/status",
    "tools/setDisabled",
    "contextSection/render",
];

#[tokio::main]
async fn main() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .with_env_filter(filter)
        .try_init();

    let data_dir = std::env::var("WATER_DATA_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| std::path::PathBuf::from("data/water"));
    if let Err(e) = std::fs::create_dir_all(&data_dir) {
        tracing::error!("create data dir failed: {}", e);
    }

    let stdin = tokio::io::stdin();
    let mut reader = FramedRead::new(stdin, Codec);
    let (tx, rx) = mpsc::channel::<Frame>(512);

    let state = Arc::new(State {
        tx: tx.clone(),
        rpc: rpc::new_rpc(tx.clone()),
        approvals: DashMap::new(),
        terminals: Default::default(),
        write_locks: DashMap::new(),
        calls: DashMap::new(),
        registry: Registry::new(),
        custom_store: persist::CustomStore::new(&data_dir),
        background_jobs: DashMap::new(),
        background_job_seq: std::sync::atomic::AtomicU64::new(0),
        background_admission: std::sync::Mutex::new(()),
        background_pending: std::sync::atomic::AtomicUsize::new(0),
        background_config: std::sync::RwLock::new(crate::config::BackgroundConfig::default()),
        background_store: builtin::background::BackgroundStore::new(&data_dir),
        truncation: std::sync::RwLock::new(crate::config::TruncationConfig::default()),
    });

    {
        let stdout = tokio::io::stdout();
        let writer = FramedWrite::new(stdout, Codec);
        tokio::spawn(stdout_writer(writer, rx));
    }

    // 仅恢复生命周期记录；未决任务标 lost，绝不自动重跑原命令。
    builtin::background::restore_background_jobs(&state).await;
    // 有会话的完成通知必须收到 agent ACK 才标 sent；失败记录由这里持续补投。
    {
        let st = state.clone();
        tokio::spawn(builtin::background::notification_retry_loop(st));
    }

    tracing::info!(
        "#water-tools started (v{}, registryVersion={})",
        env!("CARGO_PKG_VERSION"),
        state.registry.version()
    );

    // 静态贡献基线（未公开的设计文档 批1）：contributes/tools/*.json 经
    // info/contributions 聚合装载，收敛 registryVersion=1（builtin 无特权路径）
    contrib::spawn_baseline(&state);
    // 按实现条目开关镜像（贡献化第二批：#core-config private section "tools"）
    {
        let st = state.clone();
        tokio::spawn(async move { config::load_disabled(&st).await });
    }

    // 自定义工具通道启动重放（2026-10-13）：custom.json 快照 → register("custom", tools)。
    // registry 是进程内存态（重启即空）——重放即恢复；无依赖其他插件（自身就绪即可，
    // 不需要 water-mcp 式 health/ping 探活），失败 warn 不阻塞主链路
    {
        let st = state.clone();
        tokio::spawn(async move {
            let tools = st.custom_store.load();
            if tools.is_empty() {
                return; // 无快照/空集——不注册（register 拒空列表）
            }
            match st.registry.register("custom", tools) {
                Ok(v) => {
                    tracing::info!("#water-tools: 自定义工具重放完成（registryVersion={}）", v);
                    publish_registry_changed(&st, "custom", v).await;
                }
                Err(e) => tracing::warn!(
                    "#water-tools: 自定义工具重放失败（快照与当前校验口径不符，逐条见 register 规则）: {}", e),
            }
        });
    }

    // 启动对账：guard 侧残留 pending 中 requester=#water-tools 的全部以 cancelled 收敛
    // （本进程崩溃重启后，所有指向已死执行链的审批均属孤儿；沿 water-agent 既有恢复模式）
    {
        let st = state.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_secs(2)).await; // 等 guard 就绪
            match rpc::call_plugin_rpc(&st, "#water-guard", "guard/listPending", json!({}), 10)
                .await
            {
                Ok(v) => {
                    let items = v["items"].as_array().cloned().unwrap_or_default();
                    let mut orphan_count = 0usize;
                    for item in items {
                        let requester = item["requester"].as_str().unwrap_or("#water-agent");
                        if requester != rpc::SELF_ID {
                            continue; // 只收敛本插件等待的审批（agent 等待方已随拆分移除）
                        }
                        if let Some(aid) = item["approvalId"].as_str() {
                            let _ = rpc::call_plugin_rpc(&st, "#water-guard", "guard/resolve",
                                json!({"approvalId": aid, "decision": "cancelled", "by": "#water-tools:startup"}), 10).await;
                            orphan_count += 1;
                        }
                    }
                    if orphan_count > 0 {
                        tracing::info!(
                            "startup reconcile: {} orphan approvals cancelled",
                            orphan_count
                        );
                    }
                }
                Err(e) => tracing::warn!("startup reconcile failed (guard 未就绪?): {}", e),
            }
        });
    }

    // create 回执丢失时永远无法 attach；TTL 定期回收这类孤儿 early，并关闭对应 PTY。
    {
        let st = state.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(30));
            loop {
                interval.tick().await;
                st.reap_terminal_orphans().await;
            }
        });
    }

    while let Some(frame_result) = reader.next().await {
        let frame = match frame_result {
            Ok(f) => f,
            Err(e) => {
                tracing::warn!("frame decode error: {}", e);
                continue;
            }
        };
        // 收帧循环模板（melon-rpc::plugin）：所有帧先经核心分诊，Mode 先于 body。
        // 响应投递给在途调用；不合法的入站消息由核心回协议错误或按规则丢弃。
        match state.rpc.on_frame(frame).await {
            Inbound::Consumed => {}
            Inbound::Request(ctx) => {
                if ctx.method() == "shutdown" {
                    tracing::info!("#water-tools shutdown requested");
                    let _ = ctx.respond(json!({ "ok": true })).await;
                    break;
                }
                let st = state.clone();
                tokio::spawn(async move {
                    let source = ctx.source().map(str::to_string);
                    let result =
                        handle_request(ctx.method(), ctx.params().clone(), source, &st).await;
                    // 终态恰好一次由核心记账（规范 RE-2）；回复带显式 Mode: final（RE-3）
                    let sent = match result {
                        Ok(value) => ctx.respond(value).await,
                        Err(e) => ctx.respond_error(e.code(), e.to_string(), None).await,
                    };
                    if let Err(e) = sent {
                        tracing::debug!(route = ctx.route_id(), error = %e, "reply not sent");
                    }
                });
            }
            // 通知按到达顺序串行处理（terminal/onData→onExit 保序是 bash 完成判定的前提）
            Inbound::Notification(notification) => {
                let method = notification.method().to_string();
                let params = notification.params().clone();
                handle_notification(&method, params, &state).await;
            }
            // cancel 意图已由核心标到在途请求上下文上（ctx.is_cancelled()）；本插件暂不据此中止
            Inbound::CancelRequested(route_id) => {
                tracing::debug!(route = %route_id, "cancel received for an in-flight request");
            }
            Inbound::Unmatched(frame) => {
                tracing::debug!(
                    target = ?frame.header.target,
                    route = ?frame.header.route_id,
                    "unmatched inbound frame dropped"
                );
            }
        }
    }

    tracing::info!("#water-tools shutting down");
    // 读循环结束即断连：在途调用收敛为 closed，不发 cancel（规范 LI-1）
    state.rpc.on_disconnected();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
}

/// 插件间通知分发：guard 决议 / PTY 流（由读循环串行调用，保序）
async fn handle_notification(method: &str, params: Value, state: &Arc<State>) {
    match method {
        "initialized" => tracing::info!("#water-tools initialized"),
        "guard/onApprovalResolved" => {
            if let Some(aid) = params["approvalId"].as_str() {
                if let Some((_, sender)) = state.approvals.remove(aid) {
                    let _ = sender.send(params);
                }
            }
        }
        "terminal/onData" => {
            if let Some(sid) = params["sessionId"].as_str() {
                use base64::Engine;
                let data = base64::engine::general_purpose::STANDARD
                    .decode(params["data"].as_str().unwrap_or(""))
                    .unwrap_or_default();
                state.route_terminal(sid, TermEvent::Data(data)).await;
            }
        }
        "terminal/onExit" => {
            if let Some(sid) = params["sessionId"].as_str() {
                state
                    .route_terminal(
                        sid,
                        TermEvent::Exit(params["exitCode"].as_i64().unwrap_or(-1) as i32),
                    )
                    .await;
            }
        }
        // 贡献目录重聚（未公开的设计文档 §5.1）：插件上下线改变 tools 贡献面；
        // contributionsChanged（M4 复评拍板 #4 框架根源开关）变更同触发重聚
        //（供给层已滤除被关条目——重拉即消失）。通知在串行读循环处理——
        // 重聚是异步 IO，spawn 不阻塞保序路径
        "plugin/stateChanged" | "contributionsChanged" => {
            let st = state.clone();
            tokio::spawn(async move {
                if let Err(e) = contrib::reaggregate(&st).await {
                    tracing::warn!("#water-tools: 贡献重聚失败，注册表保持现状: {}", e);
                }
            });
        }
        other => tracing::debug!("unhandled notification: {}", other),
    }
}

async fn handle_request(
    method: &str,
    params: Value,
    source: Option<String>,
    state: &Arc<State>,
) -> Result<Value, ToolsError> {
    match method {
        "initialize" => Ok(json!({
            "name": "Water Tools",
            "version": env!("CARGO_PKG_VERSION"),
            "capabilities": { "methods": METHODS }
        })),

        "health/ping" => Ok(json!({ "status": "ok" })),

        "tools/list" => {
            let sources: Option<Vec<String>> = params["sources"].as_array().map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(String::from))
                    .collect()
            });
            let tools = state.registry.descriptors(sources.as_deref());
            Ok(json!({ "tools": tools, "registryVersion": state.registry.version() }))
        }

        "tools/call" => chain::handle_call(state, params, source).await,

        // M2.5 第二步（未公开的设计文档 §3.2/§3.3）：tools:world-state 注册段的 render
        // 回调——入参 render_request.fileOps（context 合并 turn 内 + trace 提取的
        // 写操作清单），产出当前日期行 + 已改文件列表（world_state.rs）
        "contextSection/render" => {
            let file_ops: Vec<String> = params["fileOps"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default();
            Ok(json!({
                "content": world_state::world_state_section(&file_ops),
                "degraded": false,
            }))
        }

        "tools/callStatus" => {
            let call_id = params["callId"].as_str().unwrap_or("");
            let rec = state
                .calls
                .get(call_id)
                .ok_or_else(|| ToolsError::CallNotFound(call_id.into()))?;
            let mut resp = json!({
                "callId": call_id,
                "tool": rec.tool,
                "status": rec.status,
                "elapsedMs": (chrono::Utc::now().timestamp_millis() - rec.accepted_at).max(0),
            });
            // 终态补投 result/durationMs（批2 §3.1 重放补投——与 tools/call
            // 幂等重放分支同构，对账方可一次查询拿到完整终态载荷）
            if chain::is_terminal_status(&rec.status) {
                if let Some(r) = &rec.result {
                    resp["result"] = r.clone();
                }
                if let Some(d) = rec.duration_ms {
                    resp["durationMs"] = json!(d);
                }
            }
            if let Some(aid) = &rec.approval_id {
                resp["approval"] = json!({ "approvalId": aid });
            }
            Ok(resp)
        }

        "tools/cancel" => {
            let call_id = params["callId"].as_str().unwrap_or("");
            let rec = state
                .calls
                .get(call_id)
                .ok_or_else(|| ToolsError::CallNotFound(call_id.into()))?;
            let cancel = rec.cancel.clone();
            let status = rec.status.clone();
            drop(rec);
            cancel.cancel(); // 取消树入口：执行链 select! 收敛（PTY kill + 写锁释放 + cancelled 回执）
            Ok(json!({ "ok": true, "status": status }))
        }

        "tools/register" => {
            let caller = source.clone(); // 帧调用方实体（遮蔽前捕获——C3 身份绑定）
            let source = params["source"].as_str().unwrap_or("").to_string();
            // 注入通道身份绑定（M4 复评 Phase 0 C3）：source 与调用方实体一一对应，
            // 防跨 source 注册混入信任待遇（如第三方以 source="skill" 注入）
            if let Some(e) = registry::check_source_caller(&source, caller.as_deref()) {
                return Err(e);
            }
            let tools: Vec<protocol::ToolDescriptor> = params["tools"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|v| serde_json::from_value(v.clone()).ok())
                        .collect()
                })
                .unwrap_or_default();
            if params["tools"].as_array().map(|a| a.len()) != Some(tools.len()) {
                return Err(ToolsError::RegisterInvalid("工具条目反序列化失败".into()));
            }
            // custom 组注册成功后落盘（快照=整组替换后的当前组；失败告警不回滚——
            // 内存注册表是运行时事实来源，落盘只影响重启恢复）
            let snapshot = if source == "custom" {
                Some(tools.clone())
            } else {
                None
            };
            let version = state.registry.register(&source, tools)?;
            if let Some(tools) = snapshot {
                if let Err(e) = state.custom_store.save(&tools) {
                    tracing::error!("#water-tools: 自定义工具落盘失败（重启后不恢复）: {}", e);
                }
            }
            publish_registry_changed(state, &source, version).await;
            Ok(json!({ "registryVersion": version }))
        }

        "tools/unregister" => {
            let source = params["source"].as_str().unwrap_or("").to_string();
            let version = state.registry.unregister(&source);
            // custom 组注销写空集（快照清空，重启后不恢复；删盘与空集等价，取空集
            // 保持 tmp+rename 原子写一致性）
            if source == "custom" {
                if let Err(e) = state.custom_store.save(&[]) {
                    tracing::warn!("#water-tools: 自定义工具快照清空失败: {}", e);
                }
            }
            publish_registry_changed(state, &source, version).await;
            Ok(json!({ "registryVersion": version }))
        }

        // 手动重聚兜底（未公开的设计文档 §5.1：开发期热载走此入口；v1 不做 watch）
        "tools/refreshRegistry" => {
            let version = contrib::reaggregate(state)
                .await
                .map_err(ToolsError::Internal)?;
            Ok(json!({ "registryVersion": version }))
        }

        // 治理面（贡献化第二批）：全部实现条目投影（被替代/被禁可见；动态条目随附）
        "tools/status" => {
            let impls = state.registry.status_impls();
            Ok(json!({ "impls": impls, "registryVersion": state.registry.version() }))
        }

        // 按实现条目开关（写面）：先持久化（#core-config）后改内存镜像；
        // 变更即 mq registryChanged（生效面可能变化——胜者被禁链上下一个顶上）
        "tools/setDisabled" => {
            let name = params["name"].as_str().unwrap_or("").trim().to_string();
            let contributor = params["contributor"]
                .as_str()
                .unwrap_or("")
                .trim()
                .to_string();
            let Some(disable) = params["disabled"].as_bool() else {
                return Err(ToolsError::RegisterInvalid(
                    "缺少 disabled（boolean）".into(),
                ));
            };
            if name.is_empty() || contributor.is_empty() {
                return Err(ToolsError::RegisterInvalid("缺少 name/contributor".into()));
            }
            if !state.registry.has_static(&name, &contributor) {
                return Err(ToolsError::RegisterInvalid(format!(
                    "实现条目 '{name}@{contributor}' 不存在（静态通道条目才可开关）"
                )));
            }
            let key = registry::impl_key(&name, &contributor);
            config::set_disabled(state, &key, disable)
                .await
                .map_err(ToolsError::Internal)?;
            let (changed, version) = state.registry.set_disabled(&key, disable);
            if changed {
                publish_registry_changed(state, "static", version).await;
            }
            tracing::info!(
                "#water-tools: 实现条目 '{key}' {}（{}）",
                if disable { "已禁用" } else { "已恢复" },
                if changed {
                    "生效面变化，registryChanged 已广播"
                } else {
                    "生效面不变"
                }
            );
            Ok(
                json!({ "name": name, "contributor": contributor, "disabled": disable, "registryVersion": version }),
            )
        }

        other => Err(ToolsError::Internal(format!("unknown method: {other}"))),
    }
}

pub(crate) async fn publish_registry_changed(state: &Arc<State>, source: &str, version: u64) {
    let res = rpc::call_plugin_rpc(
        state,
        "#core-mq",
        "mq/publish",
        json!({
            "topic": "#water-tools/registryChanged",
            "payload": { "source": source, "registryVersion": version },
        }),
        10,
    )
    .await;
    if let Err(e) = res {
        tracing::warn!("#water-tools: registryChanged 发布失败: {}", e);
    }
}

async fn stdout_writer(
    mut writer: FramedWrite<tokio::io::Stdout, Codec>,
    mut rx: mpsc::Receiver<Frame>,
) {
    while let Some(frame) = rx.recv().await {
        if let Err(e) = writer.send(frame).await {
            tracing::error!("stdout write failed: {}", e);
            break;
        }
    }
    let _ = writer.close().await;
}
