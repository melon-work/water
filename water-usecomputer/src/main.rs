// #water-usecomputer — AI 计算机控制（P1 插件本体，设计 §3）
// 截图（DXGI 主路 + GDI 兜底）→ 视觉模型看图决策 → 注入（enigo）→ 再截图 循环的
// "看"与"手"。协议栈同构 water 族（stdio 帧 + JSON-RPC）；无外呼方法面
//（静态贡献经 contributes/ 目录由 #core-info 供给，本进程不主动注册）。

use std::sync::Arc;

use futures::{SinkExt, StreamExt};
use melon_protocol::{Codec, Frame, Message};
use serde_json::json;
use tokio::sync::mpsc;
use tokio_util::codec::{FramedRead, FramedWrite};

mod cache;
mod capture;
mod coords;
mod exec;
mod inject;
mod keys;
mod latch;
mod live;
mod overlay;
mod protocol;

#[tokio::main]
async fn main() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .with_env_filter(filter)
        .try_init();

    // 数据目录：WATER_DATA_DIR env + data/water 回落（族内既有机制，对齐 water-mcp）
    let data_dir = std::env::var("WATER_DATA_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| std::path::PathBuf::from("data/water"));
    if let Err(e) = std::fs::create_dir_all(&data_dir) {
        tracing::error!("create data dir failed: {}", e);
    }

    // DPI awareness（Windows）：进程启动即 PER_MONITOR_AWARE_V2——绝对坐标注入
    // 与显示器枚举必须工作在物理像素系（设计 §3.3）
    #[cfg(windows)]
    {
        if !inject::set_dpi_awareness() {
            tracing::warn!("[usecomputer] SetProcessDpiAwarenessContext(PER_MONITOR_AWARE_V2) 失败（旧系统/已被设定），坐标按当前进程 DPI 系运作");
        }
    }

    // 启动 TTL 清理（24h，与 mcp 图片缓存同口径；运行期每次截图再顺带清理）
    {
        let root = cache::screenshots_root(&data_dir);
        let removed = cache::cleanup_ttl(&root, cache::SHOT_TTL, std::time::SystemTime::now());
        if removed > 0 {
            tracing::info!("[usecomputer] 截图缓存清理：删除 {} 个超期文件（TTL 24h）", removed);
        }
    }

    let stdin = tokio::io::stdin();
    let mut reader = FramedRead::new(stdin, Codec);
    let (tx, rx) = mpsc::channel::<Frame>(512);

    let state = Arc::new(exec::State {
        tx: tx.clone(),
        data_dir,
        sessions: std::sync::Mutex::new(std::collections::HashMap::new()),
        latch: latch::InputLatch::new(),
    });

    {
        let stdout = tokio::io::stdout();
        let writer = FramedWrite::new(stdout, Codec);
        tokio::spawn(stdout_writer(writer, rx));
    }

    tracing::info!("#water-usecomputer started (v{})", env!("CARGO_PKG_VERSION"));

    while let Some(frame_result) = reader.next().await {
        let frame = match frame_result {
            Ok(f) => f,
            Err(e) => {
                tracing::warn!("frame decode error: {}", e);
                continue;
            }
        };
        let msg = match Message::from_bytes(&frame.body) {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!("message parse error: {}", e);
                continue;
            }
        };
        let route_id = frame.header.route_id.clone();

        if let Message::Request(ref req) = msg {
            if req.method == "shutdown" {
                tracing::info!("#water-usecomputer shutdown requested");
                let resp = Message::response_ok(req.id.clone(), json!({ "ok": true }));
                if let Some(rid) = route_id {
                    let _ = state.tx.send(Frame::with_route_id(rid, resp.to_bytes())).await;
                }
                // 无子进程/外设句柄待收——直接退出
                break;
            }
        }

        if let Message::Notification(notif) = msg {
            if notif.method == "initialized" {
                tracing::info!("#water-usecomputer initialized");
            }
            continue;
        }

        let st = state.clone();
        tokio::spawn(async move {
            match msg {
                Message::Request(req) => {
                    let id = req.id.clone();
                    let result = exec::handle_request(&req.method, req.params, &st).await;
                    let resp = match result {
                        Ok(v) => Message::response_ok(id, v),
                        Err(e) => Message::response_err(id, e.code(), e.to_string()),
                    };
                    if let Some(rid) = route_id {
                        let _ = st.tx.send(Frame::with_route_id(rid, resp.to_bytes())).await;
                    }
                }
                // 本插件无外呼 RPC（requires=[]），Response 分支理论不可达
                Message::Response(_) => {}
                Message::Notification(_) => unreachable!(),
            }
        });
    }

    tracing::info!("#water-usecomputer shutting down");
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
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
