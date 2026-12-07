// #water-memory — 状态化知识（SP4）：四类记忆 CRUD + 关键词召回 + memory_save 工具注入
// 协议栈同构 water 族（手写 stdio 帧）；数据目录自持（WATER_DATA_DIR，缺省 data/water）。
// 启动注册：延迟向 #water-tools 注入 memory_save 工具（source=memory）。
// 同步 RPC 的调用核心与响应侧上下文是 melon-rpc（State.rpc）；收帧循环见 main 末尾。

use std::sync::Arc;

use futures::{SinkExt, StreamExt};
use melon_protocol::{Codec, Frame};
use melon_rpc::{Inbound, IncomingRequest};
use serde_json::json;
use tokio::sync::mpsc;
use tokio_util::codec::{FramedRead, FramedWrite};

mod facade;
mod rpc;
mod store;

pub struct State {
    pub tx: mpsc::Sender<Frame>,
    /// 同步 RPC 的调用核心：挂起表、匹配、超时与取消守卫都在 melon-rpc 里
    pub rpc: rpc::PluginRpc,
    pub data_dir: std::path::PathBuf,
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
    });

    {
        let stdout = tokio::io::stdout();
        let writer = FramedWrite::new(stdout, Codec);
        tokio::spawn(stdout_writer(writer, rx));
    }

    tracing::info!("#water-memory started (v{})", env!("CARGO_PKG_VERSION"));

    // 批2（未公开的设计文档 §4.2）：memory_save 定义迁 contributes/tools/（静态贡献
    // 通道，water-tools 聚合装载）——本进程不再 tools/register 注入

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
                    tracing::info!("#water-memory shutdown requested");
                    let _ = ctx.respond(json!({ "ok": true })).await;
                    break;
                }
                let st = state.clone();
                tokio::spawn(async move { serve(ctx, st).await });
            }
            // 通知在读循环内处理（与迁移前一致：只记 initialized）
            Inbound::Notification(notification) => {
                if notification.method() == "initialized" {
                    tracing::info!("#water-memory initialized");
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

    tracing::info!("#water-memory shutting down");
    // 读循环结束即断连：在途调用收敛为 closed，不发 cancel（规范 LI-1）
    state.rpc.on_disconnected();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
}

/// 入站请求的处理与回执：处理完恰好回一次。终态恰好一次由核心记账（规范 RE-2），
/// 回复带显式 Mode: final（RE-3）。
async fn serve(ctx: IncomingRequest, st: Arc<State>) {
    let result = facade::handle_request(ctx.method(), ctx.params().clone(), &st).await;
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
