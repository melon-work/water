// #water-mcp — MCP server 子进程管理 + 第三方工具注入（SP5）
// 崩溃隔离：kill server 只影响该 server 的工具（failed 回执 reason=serverDown），
// 不波及宿主与其他插件；stderr 泵/杀进程树/超时自担。
// 同步 RPC 的调用核心与响应侧上下文是 melon-rpc（State.rpc）；收帧循环见 main 末尾。

use std::sync::Arc;

use dashmap::DashMap;
use futures::{SinkExt, StreamExt};
use melon_protocol::{Codec, Frame};
use melon_rpc::{Inbound, IncomingRequest};
use serde_json::json;
use tokio::sync::mpsc;
use tokio_util::codec::{FramedRead, FramedWrite};

mod facade;
mod http;
mod images;
mod process;
mod protocol;
mod rpc;

pub struct State {
    pub tx: mpsc::Sender<Frame>,
    /// 同步 RPC 的调用核心：挂起表、匹配、超时与取消守卫都在 melon-rpc 里
    pub rpc: rpc::PluginRpc,
    pub config: process::ConfigStore,
    /// 运行中的 server（serverId → McpServer）
    pub servers: DashMap<String, process::McpServer>,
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

    // 图片缓存 TTL 清理（设计 §2.6 M8 堵漏）：启动扫描，mtime 超 24h 的
    // mcp/images/ 图片删除（best-effort，失败仅记日志）
    {
        let dir = images::image_cache_dir(&data_dir);
        let removed = images::cleanup_expired(&dir, images::IMAGE_TTL);
        if removed > 0 {
            tracing::info!("[mcp] 图片缓存清理：删除 {} 个超期文件（TTL 24h）", removed);
        }
    }

    let stdin = tokio::io::stdin();
    let mut reader = FramedRead::new(stdin, Codec);
    let (tx, rx) = mpsc::channel::<Frame>(512);

    let state = Arc::new(State {
        tx: tx.clone(),
        rpc: rpc::new_rpc(tx.clone()),
        config: process::ConfigStore::new(&data_dir),
        servers: DashMap::new(),
        data_dir,
    });

    {
        let stdout = tokio::io::stdout();
        let writer = FramedWrite::new(stdout, Codec);
        tokio::spawn(stdout_writer(writer, rx));
    }

    tracing::info!("#water-mcp started (v{})", env!("CARGO_PKG_VERSION"));

    // 启动装载：配置 server 逐个拉起注入（best-effort，不阻塞主链路——start_order 125）
    {
        let st = state.clone();
        tokio::spawn(async move {
            facade::startup_boot(st).await;
        });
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
                    tracing::info!("#water-mcp shutdown requested");
                    let _ = ctx.respond(json!({ "ok": true })).await;
                    // 退出前杀全部 server 子进程
                    let killers: Vec<()> = Vec::new();
                    let _ = killers;
                    {
                        let mut tasks = Vec::new();
                        let handles: Vec<std::sync::Arc<tokio::sync::Mutex<process::McpServer>>> = Vec::new();
                        let _ = (&handles,);
                        for entry in state.servers.iter() {
                            tasks.push(entry.value().pid());
                        }
                        // 同步杀（taskkill 即杀进程树，无需等待句柄）
                        for pid in tasks.into_iter().flatten() {
                            let _ = std::process::Command::new("cmd")
                                .args(["/c", &format!("taskkill /PID {pid} /T /F")])
                                .stdout(std::process::Stdio::null()).stderr(std::process::Stdio::null())
                                .status();
                        }
                    }
                    break;
                }
                let st = state.clone();
                tokio::spawn(async move { serve(ctx, st).await });
            }
            // 通知在读循环内处理（与迁移前一致：只记 initialized）
            Inbound::Notification(notification) => {
                if notification.method() == "initialized" {
                    tracing::info!("#water-mcp initialized");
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

    tracing::info!("#water-mcp shutting down");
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
