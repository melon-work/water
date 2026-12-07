// #water-context — 每会话上下文窗口 + 组装 + 压缩（SP3）
// 协议栈同构 water 族（手写 stdio 帧；melon 帧 JSON-RPC）。
// 窗口 = 可丢弃缓存（权威账本在 #water-session）；组装内容段入参化（memory/skills
// 内容由调用方提供，SP4 拆出后换 provider）；压缩直连 #water-llm。
//
// 同步 RPC 的调用核心与响应侧上下文是 melon-rpc（State.rpc，挂起表在核心里）；
// 收帧循环见 main 末尾。
//
// 插件间 pending 表一类：
//   llm_streams — llm/onDelta|onFinal|onError → mpsc 流（摘要收集消费）

use std::sync::Arc;

use dashmap::DashMap;
use futures::{SinkExt, StreamExt};
use melon_protocol::{Codec, Frame};
use melon_rpc::{Inbound, IncomingRequest};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio_util::codec::{FramedRead, FramedWrite};

mod aggregate;
mod assembly;
mod budget;
mod caliber;
mod compact;
mod facade;
mod ledger;
mod llm_client;
mod presets;
mod project_instructions;
mod protocol;
mod registry;
mod repomap;
mod rpc;
mod window;

pub struct State {
    pub tx: mpsc::Sender<Frame>,
    /// 同步 RPC 的调用核心：挂起表、匹配、超时与取消守卫都在 melon-rpc 里
    pub rpc: rpc::PluginRpc,
    pub llm_streams: DashMap<String, mpsc::Sender<protocol::LlmStreamEvent>>,
    /// 段注册表（未公开的设计文档 §3.1）：RwLock<BTreeMap>——写锁内整表
    /// 原子替换（无 clear/insert 撕裂窗口）；读锁内只克隆快照、不跨 await 持锁。
    /// 组装排序键 (order, id)，不依赖注册先后
    pub sections: std::sync::RwLock<std::collections::BTreeMap<String, crate::registry::SectionMeta>>,
    pub registry_version: std::sync::atomic::AtomicU64,
    /// M2.5（未公开的设计文档 §4.2/§5）：preset 注册表（presets/ 贡献点聚合装载——
    /// code preset 已迁 water-agent 贡献，context 侧零预设）。与段表同一存储纪律：
    /// RwLock<BTreeMap>，写锁内整表原子替换，读锁内只克隆快照
    pub presets: std::sync::RwLock<std::collections::BTreeMap<String, crate::presets::PresetEntry>>,
    /// 聚合重聚串行化锁（未公开的设计文档 §3.1）：覆盖「拉取 → 解析 → 替换」
    /// 完整临界区，消除并发重聚的 ABA 乱序（旧快照晚到覆盖新快照、复活僵尸条目）。
    /// tokio Mutex——临界区内有 await（info/contributions RPC）
    pub reaggregate_lock: tokio::sync::Mutex<()>,
    /// 首次聚合是否已完成（presets / sections 各一）：区分「尚未就绪」与「已聚合但
    /// 合法为空」——懒兜底只在未就绪时触发一次，避免全部条目被禁用后每次请求
    /// 都同步阻塞打 #core-info
    pub presets_hydrated: std::sync::atomic::AtomicBool,
    pub sections_hydrated: std::sync::atomic::AtomicBool,
    /// 会话窗口统计缓存（context/status 数据源；可丢弃）
    pub windows: window::WindowStore,
    /// P1 缓存修订：老化/图片折叠 turn 定格快照（session → 冻结边界）——
    /// 同 turn 各采样轮复用，消除逐轮推进的缓存前缀分叉（可丢弃，miss 退化为现算）
    pub aging_freeze: std::sync::Mutex<std::collections::HashMap<String, crate::compact::AgingFreeze>>,
    /// P1 门控混合口径（caliber.rs）：session → pending/anchor（可丢弃——
    /// 丢锚退化为纯估算门控；observeUsage 实测回填滚动校准）
    pub caliber: dashmap::DashMap<String, crate::caliber::SessionCaliber>,
    /// ② 自动压缩持久化配额（facade auto_persist_quota）：session →
    /// (turn_key, 已落边界次数)——每 turn 至多 2 次防病态循环；turn 切换重置
    /// （可丢弃——丢失仅失去配额保护，语义安全）
    pub auto_persist: std::sync::Mutex<std::collections::HashMap<String, (String, u32)>>,
}

#[tokio::main]
async fn main() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .with_env_filter(filter)
        .try_init();

    let stdin = tokio::io::stdin();
    let mut reader = FramedRead::new(stdin, Codec);
    let (tx, rx) = mpsc::channel::<Frame>(512);

    let state = Arc::new(State {
        tx: tx.clone(),
        rpc: rpc::new_rpc(tx.clone()),
        llm_streams: DashMap::new(),
        sections: std::sync::RwLock::new(std::collections::BTreeMap::new()),
        registry_version: std::sync::atomic::AtomicU64::new(0),
        presets: std::sync::RwLock::new(std::collections::BTreeMap::new()),
        reaggregate_lock: tokio::sync::Mutex::new(()),
        presets_hydrated: std::sync::atomic::AtomicBool::new(false),
        sections_hydrated: std::sync::atomic::AtomicBool::new(false),
        windows: window::WindowStore::new(),
        aging_freeze: std::sync::Mutex::new(std::collections::HashMap::new()),
        caliber: dashmap::DashMap::new(),
        auto_persist: std::sync::Mutex::new(std::collections::HashMap::new()),
    });

    {
        let stdout = tokio::io::stdout();
        let writer = FramedWrite::new(stdout, Codec);
        tokio::spawn(stdout_writer(writer, rx));
    }

    // M2.5：preset 贡献基线（contributes/presets/ 聚合装载——启动 5 次退避
    // + 10s 延迟兜底，照 water-tools contrib.rs 先例）
    presets::spawn_baseline(&state);

    tracing::info!("#water-context started (v{}, strategy={})", env!("CARGO_PKG_VERSION"), protocol::STRATEGY_VERSION);

    while let Some(frame_result) = reader.next().await {
        let frame = match frame_result {
            Ok(f) => f,
            Err(e) => { tracing::warn!("frame decode error: {}", e); continue; }
        };
        // 收帧循环模板（melon-rpc::plugin）：所有帧先经核心分诊，Mode 先于 body。
        // 响应投递给在途调用；progress / heartbeat 被忽略；不合法的入站消息由核心回协议错误。
        match state.rpc.on_frame(frame).await {
            Inbound::Consumed => {}
            Inbound::Request(ctx) => {
                if ctx.method() == "shutdown" {
                    tracing::info!("#water-context shutdown requested");
                    let _ = ctx.respond(json!({ "ok": true })).await;
                    break;
                }
                let st = state.clone();
                tokio::spawn(async move { serve(ctx, st).await });
            }
            // 通知按到达顺序串行处理（llm/onDelta→onFinal 保序是流收集正确性前提）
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

    tracing::info!("#water-context shutting down");
    // 读循环结束即断连：在途调用收敛为 closed，不发 cancel（规范 LI-1）
    state.rpc.on_disconnected();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
}

/// 入站请求的处理与回执：处理完恰好回一次。终态恰好一次由核心记账（规范 RE-2），
/// 回复带显式 Mode: final（RE-3）。
async fn serve(ctx: IncomingRequest, st: Arc<State>) {
    let source = ctx.source().map(str::to_string);
    let result = facade::handle_request(ctx.method(), ctx.params().clone(), source, &st).await;
    let sent = match result {
        Ok(v) => ctx.respond(v).await,
        Err(e) => ctx.respond_error(e.code(), e.to_string(), None).await,
    };
    if let Err(e) = sent {
        tracing::debug!(route = ctx.route_id(), error = %e, "reply not sent");
    }
}

/// 插件间通知分发：llm 流（由读循环串行调用，保序）
async fn handle_notification(method: &str, params: Value, state: &Arc<State>) {
    match method {
        "initialized" => tracing::info!("#water-context initialized"),
        "llm/onDelta" => {
            if let Some(sid) = params["streamId"].as_str() {
                if let Some(tx) = state.llm_streams.get(sid).map(|r| r.clone()) {
                    let _ = tx.send(protocol::LlmStreamEvent::Delta {
                        seq: params["seq"].as_u64().unwrap_or(0),
                        event: params["event"].clone(),
                    }).await;
                }
            }
        }
        "llm/onFinal" => {
            if let Some(sid) = params["streamId"].as_str() {
                if let Some((_, tx)) = state.llm_streams.remove(sid) {
                    let _ = tx.send(protocol::LlmStreamEvent::Final {
                        message: params["message"].clone(),
                        usage: params["usage"].clone(),
                        stop_reason: params["stopReason"].as_str().unwrap_or("endTurn").to_string(),
                    }).await;
                }
            }
        }
        "llm/onError" => {
            if let Some(sid) = params["streamId"].as_str() {
                if let Some((_, tx)) = state.llm_streams.remove(sid) {
                    let _ = tx.send(protocol::LlmStreamEvent::Error {
                        code: params["code"].as_i64().unwrap_or(-32088),
                        message: params["message"].as_str().unwrap_or("llm error").to_string(),
                    }).await;
                }
            }
        }
        // 贡献重聚（未公开的设计文档 §3.1）：插件上下线 / 根源开关改变
        // presets 与 sections 两张贡献面——同一任务串行重聚（共享 reaggregate_lock）。
        // 通知在串行读循环处理——重聚是异步 IO，spawn 不阻塞保序路径
        "plugin/stateChanged" | "contributionsChanged" => {
            let st = state.clone();
            tokio::spawn(async move {
                if let Err(e) = crate::aggregate::reaggregate_all(&st).await {
                    tracing::warn!("#water-context: 贡献重聚失败，注册表保持现状: {}", e);
                }
            });
        }
        other => tracing::debug!("unhandled notification: {}", other),
    }
}

/// 单测用 State 构造（registry/presets 层纯内存测试——无 IO 通道消费）
#[cfg(test)]
pub(crate) mod test_support {
    pub(crate) fn new_state() -> std::sync::Arc<crate::State> {
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        std::sync::Arc::new(crate::State {
            rpc: crate::rpc::new_rpc(tx.clone()),
            tx,
            llm_streams: dashmap::DashMap::new(),
            sections: std::sync::RwLock::new(std::collections::BTreeMap::new()),
            registry_version: std::sync::atomic::AtomicU64::new(0),
            presets: std::sync::RwLock::new(std::collections::BTreeMap::new()),
            reaggregate_lock: tokio::sync::Mutex::new(()),
            presets_hydrated: std::sync::atomic::AtomicBool::new(false),
            sections_hydrated: std::sync::atomic::AtomicBool::new(false),
            windows: crate::window::WindowStore::new(),
            aging_freeze: std::sync::Mutex::new(std::collections::HashMap::new()),
            caliber: dashmap::DashMap::new(),
            auto_persist: std::sync::Mutex::new(std::collections::HashMap::new()),
        })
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
