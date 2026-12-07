// ── 跨插件 RPC：#core-config 调用（providers / llm-config / 凭证存储）──
// 调用核心是 melon-rpc（规范《协议适配规范》§4 的 stdio 插件适配）：挂起表、匹配、
// 超时与取消守卫都在 `melon-rpc` 里，由共享测试向量锁定；本文件只剩调用入口与
// #core-config 便利层。收帧循环见 main.rs（所有帧先经 `rpc.on_frame` 分诊）。

use std::sync::Arc;

use melon_protocol::Frame;
use serde_json::{json, Value};
use tokio::sync::mpsc;

use crate::State;

pub use melon_rpc::plugin::PluginRpc;

/// 调用 id 前缀：id 与 raw 同值，形如 `wl-{uuid}`
const RPC_ID_PREFIX: &str = "wl";

/// 构造调用侧入口：包住写端通道（State.rpc）
pub fn new_rpc(tx: mpsc::Sender<Frame>) -> PluginRpc {
    PluginRpc::new(tx, RPC_ID_PREFIX)
}

/// 通用跨插件 RPC：发送请求到 target，等待响应（超时 secs）。错误是字符串，
/// 取值与此前逐字一致。超时与 future 被 drop 都会发 best-effort cancel 防响应方白干；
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

/// #core-config: config/get（private scope 按 source=#water-llm 隔离）
pub async fn call_config_get(state: &Arc<State>, section: &str) -> Result<Value, String> {
    call_plugin_rpc(state, "#core-config", "config/get",
        json!({ "section": section, "scope": "private" }), 5).await
}

/// #core-config: config/set（整体覆盖）
pub async fn call_config_set(state: &Arc<State>, section: &str, value: Value) -> Result<(), String> {
    call_plugin_rpc(state, "#core-config", "config/set",
        json!({ "section": section, "scope": "private", "value": value }), 5).await?;
    Ok(())
}

/// #core-config: config/delete（-32001 NOT_FOUND 容忍为 Ok——幂等删除语义）
pub async fn call_config_delete(state: &Arc<State>, section: &str) -> Result<(), String> {
    match call_plugin_rpc(state, "#core-config", "config/delete",
        json!({ "section": section, "scope": "private" }), 5).await
    {
        Ok(_) => Ok(()),
        // section 本就不存在视作已删除（调用侧把对端错误拼为 "{code}: {message}"）
        Err(e) if e.starts_with("-32001") => Ok(()),
        Err(e) => Err(e),
    }
}
