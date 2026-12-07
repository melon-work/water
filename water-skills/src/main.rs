// #water-skills — 状态化知识（SP4 → v2 批1 → v1.1 贡献化）：
// 三级来源链（project/user/contributed——contributed 为贡献目录树形条目，
// contrib.rs 从 info/contributions 聚合，取代编译内置）+ 同名遮蔽 +
// 按名禁用（#core-config 落盘）+ skills/status 状态面 + skill_use 工具。
// 协议栈同构 water 族（手写 stdio 帧）；数据目录自持（WATER_DATA_DIR，缺省
// data/water，用户级技能目录 = <data_dir>/skills）。
// 启动注册：延迟向 #water-context 注册 skills:catalog 段；贡献基线/禁用名单
// 各自独立 spawn（失败 warn 降级，不互相阻塞）。
// 同步 RPC 的调用核心与响应侧上下文是 melon-rpc（State.rpc）；收帧循环见 main 末尾。

use std::sync::Arc;

use futures::{SinkExt, StreamExt};
use melon_protocol::{Codec, Frame};
use melon_rpc::{Inbound, IncomingRequest};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio_util::codec::{FramedRead, FramedWrite};

mod catalog;
mod config;
mod contrib;
mod facade;
mod rpc;

// 批3（未公开的设计文档 §9）：贡献技能评测样例入库——仅测试编译（静态校验随
// cargo test 跑，正式构建零开销；样例本体 include_str! 嵌在模块内）
#[cfg(test)]
mod eval_samples;

pub struct State {
    pub tx: mpsc::Sender<Frame>,
    /// 同步 RPC 的调用核心：挂起表、匹配、超时与取消守卫都在 melon-rpc 里
    pub rpc: rpc::PluginRpc,
    pub data_dir: std::path::PathBuf,
    /// recentEvents 环形缓冲（未公开的设计文档 §4：容量 100，进程内存，重启即清）
    pub recent_events: std::sync::Mutex<std::collections::VecDeque<Value>>,
    /// contributed 级技能集（contrib.rs 重聚全量换；空表 = 贡献面未就位或无贡献）
    pub contributed: std::sync::Mutex<Vec<catalog::ContributedSkill>>,
    /// 按名禁用名单（#core-config private section "skills" 内存镜像；启动
    /// 加载 + skills/setDisabled 写透——config.rs）
    pub disabled: std::sync::Mutex<std::collections::HashSet<String>>,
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
        data_dir,
        recent_events: std::sync::Mutex::new(std::collections::VecDeque::new()),
        contributed: std::sync::Mutex::new(Vec::new()),
        disabled: std::sync::Mutex::new(std::collections::HashSet::new()),
    });

    {
        let stdout = tokio::io::stdout();
        let writer = FramedWrite::new(stdout, Codec);
        tokio::spawn(stdout_writer(writer, rx));
    }

    tracing::info!("#water-skills started (v{})", env!("CARGO_PKG_VERSION"));

    // 批2（未公开的设计文档 §4.2）：skill_use 定义迁 contributes/tools/（静态贡献
    // 通道，water-tools 聚合装载）——本进程不再 tools/register 注入

    // v1.1 贡献化：contributed 级基线（自贡献两技能经 info/contributions 装载，
    // 含 10s 延迟兜底）+ 禁用名单加载（#core-config）——各自独立 spawn
    contrib::spawn_baseline(&state);
    {
        let st = state.clone();
        tokio::spawn(async move { config::load_disabled(&st).await });
    }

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
                    tracing::info!("#water-skills shutdown requested");
                    let _ = ctx.respond(json!({ "ok": true })).await;
                    break;
                }
                let st = state.clone();
                // caller = 帧来源实体（recentEvents 记账；工具链回时为 #water-tools，
                // 直调时为调用方实体）
                let caller = ctx.source().unwrap_or_default().to_string();
                tokio::spawn(async move { serve(ctx, &caller, st).await });
            }
            // 通知在读循环内处理（与迁移前一致）
            Inbound::Notification(notification) => {
                if notification.method() == "initialized" {
                    tracing::info!("#water-skills initialized");
                } else if notification.method() == "plugin/stateChanged" || notification.method() == "contributionsChanged" {
                    // 贡献面随插件上下线变化 → 重聚（照 #water-tools 先例；
                    // 重聚是异步 IO，spawn 不阻塞读循环保序路径）
                    let st = state.clone();
                    tokio::spawn(async move {
                        if let Err(e) = contrib::reaggregate(&st).await {
                            tracing::warn!("#water-skills: 贡献重聚失败，保持现状: {}", e);
                        }
                    });
                }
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

    tracing::info!("#water-skills shutting down");
    // 读循环结束即断连：在途调用收敛为 closed，不发 cancel（规范 LI-1）
    state.rpc.on_disconnected();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
}

/// 入站请求的处理与回执：处理完恰好回一次。终态恰好一次由核心记账（规范 RE-2），
/// 回复带显式 Mode: final（RE-3）。`caller` 是帧来源实体（recentEvents 记账）。
async fn serve(ctx: IncomingRequest, caller: &str, st: Arc<State>) {
    let result = facade::handle_request(ctx.method(), ctx.params().clone(), &st, caller).await;
    let sent = match result {
        Ok(v) => ctx.respond(v).await,
        Err(e) => ctx.respond_error(e.code(), e.to_string(), None).await,
    };
    if let Err(e) = sent {
        tracing::debug!(route = ctx.route_id(), error = %e, "reply not sent");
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
