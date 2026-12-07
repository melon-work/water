// ── 跨插件同步 RPC：调用核心是 melon-rpc（规范《协议适配规范》§4 的 stdio 插件适配）──
//
// 本文件只剩插件自己的调用入口与端点常量。挂起表、匹配、超时与取消守卫都在
// `melon-rpc` 里，由共享测试向量锁定；收帧循环见 main.rs（所有帧先经 `rpc.on_frame` 分诊）。

use std::sync::Arc;

use melon_protocol::Frame;
use serde_json::Value;
use tokio::sync::mpsc;

use crate::State;

/// 本插件端点 id。调用核心迁入 melon-rpc 后生产代码不再引用它，只剩 contrib 的
/// 测试拿它断言贡献者——仅测试编译，免得正式构建报 dead_code。
#[cfg(test)]
pub const SELF_ID: &str = "#water-skills";

pub use melon_rpc::plugin::PluginRpc;

/// 调用 id 前缀：id 与 raw 同值，形如 `wskl-{uuid}`
const RPC_ID_PREFIX: &str = "wskl";

/// 构造调用侧入口：包住写端通道（State.rpc）
pub fn new_rpc(tx: mpsc::Sender<Frame>) -> PluginRpc {
    PluginRpc::new(tx, RPC_ID_PREFIX)
}

/// 同步 RPC 调用：错误是字符串，取值与此前逐字一致。
/// 超时与 future 被 drop 都会发 best-effort cancel 防响应方白干；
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
