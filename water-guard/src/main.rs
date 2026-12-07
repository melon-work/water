// #water-guard - 权限引擎 + 审批 broker + 审计（协议栈同构 water-llm）
//
// 同步 RPC 的调用核心与响应侧上下文是 melon-rpc（State.rpc，挂起表在核心里）；
// stdin FramedRead 读帧 -> 经 rpc.on_frame 分诊 -> dispatch；stdout 单 writer 串行化。
// 跨插件调用 #core-config 经 State.rpc（ai-claude 同款适配器）。
// 宿主 recv_loop 为本进程所有出帧注入 Source=#water-guard。

use std::sync::Arc;

use futures::{SinkExt, StreamExt};
use melon_protocol::{Codec, Frame};
use melon_rpc::Inbound;
use serde_json::json;
use tokio::sync::mpsc;
use tokio_util::codec::{FramedRead, FramedWrite};

mod audit;
mod broker;
mod engine;
mod handlers;
mod model;
mod rpc;
mod rules;

pub struct State {
    pub tx: mpsc::Sender<Frame>,
    /// 同步 RPC 的调用核心：挂起表、匹配、超时与取消守卫都在 melon-rpc 里
    pub rpc: rpc::PluginRpc,
    pub rules: rules::RulesManager,
    pub broker: broker::Broker,
    pub auditor: audit::Auditor,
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
        .unwrap_or_else(|_| std::path::PathBuf::from("data/water/guard"));
    if let Err(e) = std::fs::create_dir_all(&data_dir) {
        tracing::error!("create data dir {} failed: {}", data_dir.display(), e);
    }

    let stdin = tokio::io::stdin();
    let mut reader = FramedRead::new(stdin, Codec);
    let (tx, rx) = mpsc::channel::<Frame>(256);

    let state = Arc::new(State {
        tx: tx.clone(),
        rpc: rpc::new_rpc(tx.clone()),
        rules: rules::RulesManager::new(),
        broker: broker::Broker::new(&data_dir),
        auditor: audit::Auditor::new(&data_dir),
        data_dir,
    });

    {
        let stdout = tokio::io::stdout();
        let writer = FramedWrite::new(stdout, Codec);
        tokio::spawn(stdout_writer(writer, rx));
    }
    // 审批 pending 超时扫描（fail-closed：过期 -> Deny 双发——控制面回执 +
    // session publish，见 broker::expire_once）
    broker::spawn_expiry_task(state.clone());

    // 未公开的设计文档 §7：启动重放发现的孤儿审批（停机期已过期且从未决议）——终态已由
    // replay 登记内存 resolved 表，此处补发 session publish（reason=orphan，
    // QoS-0 best-effort）；不补控制面回执（维持既有"agent 启动对账兜底"语义）
    for pending in state.broker.take_startup_orphans() {
        let st = state.clone();
        tokio::spawn(async move {
            handlers::publish_approval_resolved(
                &st, &pending, model::ResolveDecision::Deny, "guard-orphan", "orphan",
            ).await;
        });
    }

    tracing::info!("#water-guard started (v{})", env!("CARGO_PKG_VERSION"));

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
                    tracing::info!("#water-guard shutdown requested");
                    let _ = ctx.respond(json!({ "ok": true })).await;
                    break;
                }
                let st = state.clone();
                tokio::spawn(async move { handlers::serve(ctx, st).await });
            }
            // 通知仍在独立任务里处理（与迁移前一致：由 spawn 的任务分流，不占读循环）
            Inbound::Notification(notification) => {
                let method = notification.method().to_string();
                tokio::spawn(async move { handlers::handle_notification(&method) });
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

    tracing::info!("#water-guard shutting down");
    // 读循环结束即断连：在途调用收敛为 closed，不发 cancel（规范 LI-1）
    state.rpc.on_disconnected();
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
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
