// ── 测试基建：mock 宿主（模拟 #core-config 应答，经真实终态帧回注）──
// mock_state 每次调用创建独立 channel + 消费循环（模拟一次插件进程），
// 多次调用共享同一 MockCore 的 sections（模拟 #core-config 持久化跨重启）。

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use melon_protocol::{Frame, Message, Request};
use serde_json::{json, Value};
use tokio::sync::mpsc;

use crate::{instances, streams, usage, State};

pub(crate) struct MockCore {
    /// 模拟 #core-config 的 private/#water-llm 存储（跨 mock_state 重启共享）
    sections: Mutex<HashMap<String, Value>>,
    /// config/set 调用计数（迁移幂等断言用）
    pub set_calls: AtomicUsize,
    /// true = 不应答任何请求（RPC 走超时路径）
    pub black_hole: AtomicBool,
}

impl MockCore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            sections: Mutex::new(HashMap::new()),
            set_calls: AtomicUsize::new(0),
            black_hole: AtomicBool::new(false),
        })
    }

    /// 读 section 当前值（测试断言用；None = 未写入）
    pub fn section(&self, name: &str) -> Option<Value> {
        self.sections.lock().unwrap().get(name).cloned()
    }

    /// 预置 section 值（测试铺底用，等价一次 config/set）
    pub fn set_section(&self, name: &str, value: Value) {
        self.sections.lock().unwrap().insert(name.to_string(), value);
    }

    /// 模拟 #core-config dispatch（method 面：config/get|set|delete）。给出调用侧
    /// 会拿到的结果：失败写成 `"{code}: {message}"`，reply_for_test 据此还原成
    /// 真实的 JSON-RPC error 帧。
    fn handle(&self, req: &Request) -> Result<Value, String> {
        match req.method.as_str() {
            "config/get" => {
                let section = req.params["section"].as_str().unwrap_or_default();
                Ok(self.sections.lock().unwrap().get(section).cloned().unwrap_or(Value::Null))
            }
            "config/set" => {
                let section = req.params["section"].as_str().unwrap_or_default().to_string();
                let value = req.params.get("value").cloned().unwrap_or(Value::Null);
                self.sections.lock().unwrap().insert(section, value);
                self.set_calls.fetch_add(1, Ordering::SeqCst);
                Ok(json!({}))
            }
            "config/delete" => {
                let section = req.params["section"].as_str().unwrap_or_default();
                match self.sections.lock().unwrap().remove(section) {
                    Some(_) => Ok(json!({})),
                    // 与 plugin-config 对齐：删除不存在的 section 报 -32001（rpc 层容忍为 Ok）
                    None => Err("-32001: section not found".into()),
                }
            }
            other => Err(format!("-32601: mock core-config: no method {other}")),
        }
    }
}

/// 构造测试 State：消费 state.tx 出帧 → 模拟 #core-config 应答 →
/// 经 rpc.reply_for_test 以真实终态帧回注（在途调用被唤醒）。
/// 每次调用模拟"一次进程重启"（共享 core 的 sections）。
pub(crate) fn mock_state(data_dir: PathBuf, core: &Arc<MockCore>) -> Arc<State> {
    let (tx, mut rx) = mpsc::channel::<Frame>(256);
    let (loaded_tx, _loaded_rx) = tokio::sync::watch::channel(false);
    let state = Arc::new(State {
        rpc: crate::rpc::new_rpc(tx.clone()),
        tx,
        pool: instances::InstancePool::new(),
        creds: crate::credentials::CredentialStore::with_dir(data_dir.join("credentials")),
        streams: streams::StreamTable::new(),
        usage: usage::UsageLedger::new(&data_dir),
        config: tokio::sync::Mutex::new(instances::LlmConfig::default()),
        data_dir,
        loaded_tx,
        init_notify: Arc::new(tokio::sync::Notify::new()),
        init_done: std::sync::atomic::AtomicBool::new(false),
    });

    let core = core.clone();
    let st = state.clone();
    tokio::spawn(async move {
        let _keep_rx_alive = _loaded_rx; // 防 watch sender 因无 receiver 拒绝更新 loaded 标志
        while let Some(frame) = rx.recv().await {
            if core.black_hole.load(Ordering::SeqCst) { continue; }
            let Ok(Message::Request(req)) = Message::from_bytes(&frame.body) else { continue };
            let Some(id) = req.id.as_str() else { continue };
            // 回注走真实终态帧（reply_for_test → rpc.on_frame），与收帧循环投递响应同路
            let _ = st.rpc.reply_for_test(id, core.handle(&req)).await;
        }
    });
    state
}
