// #water-llm - LLM provider 服务插件（协议栈参照 ai-claude stdio 模式）
//
// 同步 RPC 的调用核心与响应侧上下文是 melon-rpc（State.rpc，挂起表在核心里）；
// stdin FramedRead 读帧 -> 经 rpc.on_frame 分诊 -> dispatch；
// stdout 单 writer 任务串行化所有出帧，杜绝帧交错。
// 宿主 recv_loop 为本进程所有出帧注入 Source=#water-llm。
//
// 持久化经 #core-config private（source=#water-llm）：
// llm/config、llm/providers、llm/credentials/<id>；
// 惰性 init：宿主 initialized 通知后迁移存量 + 装载（重试退避，失败降级为空表）。

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use melon_protocol::{Codec, Frame};
use melon_rpc::Inbound;
use serde_json::json;
use tokio::sync::mpsc;
use tokio_util::codec::{FramedRead, FramedWrite};

mod handlers;
mod instances;
mod credentials;
mod migrate;
mod model;
mod presets;
mod providers;
mod rpc;
mod sse;
mod streams;
mod usage;
#[cfg(test)]
mod test_util;

pub struct State {
    /// stdout 写端
    pub tx: mpsc::Sender<Frame>,
    /// 同步 RPC 的调用核心：挂起表、匹配、超时与取消守卫都在 melon-rpc 里
    /// （#core-config config/get|set|delete 的应答由收帧循环投递）
    pub rpc: rpc::PluginRpc,
    pub pool: instances::InstancePool,
    pub creds: credentials::CredentialStore,
    pub streams: streams::StreamTable,
    pub usage: usage::UsageLedger,
    pub config: tokio::sync::Mutex<instances::LlmConfig>,
    /// 旧自管数据目录（迁移期读旧文件；usage 台账仍在其下）
    pub data_dir: std::path::PathBuf,
    /// init（迁移 + #core-config 装载）完成标志
    pub loaded_tx: tokio::sync::watch::Sender<bool>,
    /// 宿主 initialized 通知锚点（触发 init task）
    pub init_notify: Arc<tokio::sync::Notify>,
    /// init 防重跑
    pub init_done: std::sync::atomic::AtomicBool,
}

impl State {
    /// 等待 init 完成；超时放行走降级数据（返回 false——provider 表为空）
    pub async fn wait_loaded(&self, timeout: Duration) -> bool {
        let mut rx = self.loaded_tx.subscribe();
        if *rx.borrow() { return true; }
        matches!(tokio::time::timeout(timeout, rx.changed()).await, Ok(Ok(_)))
    }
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

    // 数据目录：WATER_DATA_DIR 覆盖（测试），缺省宿主 CWD 下 data/water
    let data_dir = std::env::var("WATER_DATA_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| std::path::PathBuf::from("data/water"));
    if let Err(e) = std::fs::create_dir_all(&data_dir) {
        tracing::error!("create data dir {} failed: {}", data_dir.display(), e);
    }

    let stdin = tokio::io::stdin();
    let mut reader = FramedRead::new(stdin, Codec);
    let (tx, rx) = mpsc::channel::<Frame>(256);
    let (loaded_tx, loaded_rx) = tokio::sync::watch::channel(false);
    let init_notify = Arc::new(tokio::sync::Notify::new());

    let state = Arc::new(State {
        tx: tx.clone(),
        rpc: rpc::new_rpc(tx.clone()),
        pool: instances::InstancePool::new(),
        creds: credentials::CredentialStore::with_dir(data_dir.join("credentials")),
        streams: streams::StreamTable::new(),
        usage: usage::UsageLedger::new(&data_dir),
        config: tokio::sync::Mutex::new(instances::LlmConfig::default()),
        data_dir: data_dir.clone(),
        loaded_tx,
        init_notify: init_notify.clone(),
        init_done: std::sync::atomic::AtomicBool::new(false),
    });

    {
        let stdout = tokio::io::stdout();
        let writer = FramedWrite::new(stdout, Codec);
        tokio::spawn(stdout_writer(writer, rx));
    }
    // usage 周期落盘
    usage::spawn_flush_task(state.usage.clone());

    // init task：宿主 initialized 通知后 迁移存量 + 装载 #core-config 配置。
    // 重试 5 次 × 1s 线性退避；仍失败 warn 后置 loaded=true 降级（provider 表为空，配置页可重新添加）。
    {
        let st = state.clone();
        let notify = init_notify.clone();
        tokio::spawn(async move {
            let _keep_rx_alive = loaded_rx; // 防 watch sender 因无 receiver 拒绝更新
            notify.notified().await;
            if st.init_done.swap(true, Ordering::SeqCst) { return; }
            let mut loaded = false;
            for attempt in 1..=5u32 {
                match init_once(&st).await {
                    Ok(()) => { loaded = true; break; }
                    Err(e) => {
                        tracing::warn!("water-llm init attempt {} failed: {}", attempt, e);
                        if attempt < 5 { tokio::time::sleep(Duration::from_secs(1)).await; }
                    }
                }
            }
            if !loaded {
                tracing::warn!("water-llm init degraded: providers/llm config unavailable (empty table)");
            }
            let _ = st.loaded_tx.send(true);
        });
    }

    tracing::info!("#water-llm started (v{}), data_dir={}", env!("CARGO_PKG_VERSION"), data_dir.display());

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
                    tracing::info!("#water-llm shutdown requested");
                    let _ = ctx.respond(json!({ "ok": true })).await;
                    break;
                }
                let st = state.clone();
                tokio::spawn(async move { handlers::serve(ctx, st).await });
            }
            // 通知仍在独立任务里处理（与迁移前一致：由 spawn 的任务分流，不占读循环；
            // initialized 触发 init task）
            Inbound::Notification(notification) => {
                let method = notification.method().to_string();
                let st = state.clone();
                tokio::spawn(async move { handlers::handle_notification(&method, &st) });
            }
            // cancel 意图已由核心标到在途请求上下文上（ctx.is_cancelled()）；本插件暂不据此中止
            // （llm/chatCancel 是方法面，不走 cancel 帧）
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

    tracing::info!("#water-llm shutting down");
    // 读循环结束即断连：在途调用收敛为 closed，不发 cancel（规范 LI-1）
    state.rpc.on_disconnected();
    state.streams.abort_all().await;
    state.usage.flush_now();
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
}

/// 一次完整 init：迁移存量 → 装载 custom providers → 回填 llm/config。
/// 幂等（config/set 整体覆盖 / load 逐个 insert），重试安全。
async fn init_once(state: &Arc<State>) -> Result<(), String> {
    migrate::run_migration(state).await?;
    state.pool.load_custom(state).await?;
    let v = rpc::call_config_get(state, instances::LLM_CONFIG_SECTION).await?;
    if !v.is_null() {
        if let Some(cfg) = serde_json::from_value::<instances::LlmConfig>(v).ok() {
            *state.config.lock().await = cfg;
        }
    }
    Ok(())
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
