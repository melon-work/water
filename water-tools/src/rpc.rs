// ── 跨插件同步 RPC：调用核心是 melon-rpc（规范《协议适配规范》§4 的 stdio 插件适配）──
//
// 本文件只剩插件自己的调用入口与端点常量。挂起表、两级匹配、超时与取消守卫都在
// `melon-rpc` 里，由共享测试向量锁定；收帧循环见 main.rs（所有帧先经 `rpc.on_frame` 分诊）。

use std::sync::Arc;

use melon_protocol::Frame;
use serde_json::Value;
use tokio::sync::mpsc;

use crate::State;

/// 本插件端点 id
pub const SELF_ID: &str = "#water-tools";

pub use melon_rpc::plugin::PluginRpc;

/// 调用 id 前缀：id 与 raw 同值，形如 `wtool-{uuid}`
const RPC_ID_PREFIX: &str = "wtool";

/// 构造调用侧入口：包住写端通道（State.rpc）
pub fn new_rpc(tx: mpsc::Sender<Frame>) -> PluginRpc {
    PluginRpc::new(tx, RPC_ID_PREFIX)
}

/// 同步 RPC 调用（未公开的设计文档 §5）：错误是字符串，取值与此前逐字一致。
/// `timeout_secs = 0` 表示**不限总时长**（长调用形态，未公开的设计文档 §4.1：等待多久由调用方
/// 显式决定；空闲判死由框架各跳 idle TTL + heartbeat 负责）。超时与 future 被 drop
/// （select 竞争失败 / 上层放弃）都会发 best-effort cancel 防响应方白干；
/// progress / heartbeat 由收帧循环分诊忽略。
pub async fn call_plugin_rpc(
    state: &Arc<State>,
    target: &str,
    method: &str,
    params: Value,
    timeout_secs: u64,
) -> Result<Value, String> {
    state.rpc.call(target, method, params, timeout_secs).await
}

// ════════ 长调用形态（架构 09）批次4：调用侧 cancel ════════
#[cfg(test)]
mod longcall_tests {
    use super::*;
    use dashmap::DashMap;
    use melon_protocol::{FrameMode, Message};
    use std::sync::Arc;

    fn make_tx_state() -> (Arc<State>, tokio::sync::mpsc::Receiver<Frame>) {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let dir = std::env::temp_dir().join(format!("water-tools-rpc-lc-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let st = Arc::new(State {
            rpc: new_rpc(tx.clone()),
            tx,
            approvals: DashMap::new(),
            terminals: Default::default(),
            write_locks: DashMap::new(),
            calls: DashMap::new(),
            registry: crate::registry::Registry::new(),
            custom_store: crate::persist::CustomStore::new(&dir),
            background_jobs: DashMap::new(),
            background_job_seq: std::sync::atomic::AtomicU64::new(0),
            background_admission: std::sync::Mutex::new(()),
            background_pending: std::sync::atomic::AtomicUsize::new(0),
            background_config: std::sync::RwLock::new(crate::config::BackgroundConfig::default()),
            background_store: crate::builtin::background::BackgroundStore::new(&dir),
            truncation: std::sync::RwLock::new(crate::config::TruncationConfig::default()),
        });
        (st, rx)
    }

    /// 超时放弃 → 发 cancel 意图帧（Mode:cancel + raw Route-Id）
    #[tokio::test]
    async fn timeout_sends_cancel_frame() {
        let (st, mut rx) = make_tx_state();
        let r = call_plugin_rpc(&st, "#target", "m", serde_json::json!({}), 1).await;
        assert_eq!(r, Err("call timeout".to_string()), "无人回包应超时");
        // 第一帧是请求本身；cancel 在超时后到达
        let _req = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .expect("request frame");
        let cancel = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .expect("cancel frame after timeout");
        assert_eq!(cancel.header.mode, Some(FrameMode::Cancel));
        assert!(cancel.header.route_id.is_some(), "cancel 携带 raw");
        assert_eq!(cancel.header.target.as_deref(), Some("#target"));
    }

    /// 成功路径守卫解除，不误发 cancel；错误终态同样是终态，也不补发（架构 09 的 G6）
    #[tokio::test]
    async fn terminal_replies_send_no_cancel() {
        for (reply, expected) in [
            (Ok(serde_json::json!({"ok": 1})), Ok(serde_json::json!({"ok": 1}))),
            (Err("-32001: Target not found".to_string()), Err("-32001: Target not found".to_string())),
        ] {
            let (st, mut rx) = make_tx_state();
            let st2 = st.clone();
            let task = tokio::spawn(async move {
                call_plugin_rpc(&st2, "#target", "m", serde_json::json!({}), 5).await
            });
            let frame = rx.recv().await.expect("request");
            let Message::Request(req) = Message::from_bytes(&frame.body).unwrap() else {
                panic!("应是 Request");
            };
            let id = req.id.as_str().unwrap().to_string();
            assert!(st.rpc.reply_for_test(&id, reply).await);
            assert_eq!(task.await.unwrap(), expected);
            // 回执之后线上不该再有第二帧（误发的 cancel）
            for _ in 0..20 {
                tokio::task::yield_now().await;
            }
            assert!(rx.try_recv().is_err(), "terminal reply must not be followed by a cancel");
        }
    }
}
