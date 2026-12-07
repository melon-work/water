// ── 定向直发（未公开的设计文档 §8.1）：详情集合订阅者按 clientId 直投，不经 #core-workspace ──
//
// 旧 workspace/notifySession（watchSession 订阅者 ∪ 打开 rootPath 工作区客户端）
// 投递路径随本次改造退役，不做双写：接收者 = 详情集合包含该会话的客户端
//（未公开的设计文档
// §3 决策 1 / §8.1）。rootPath 不再参与投递资格（仅客户端显式列表过滤用）。

use std::sync::Arc;

use melon_protocol::{Frame, Message};
use serde_json::Value;

use crate::protocol::{TimelineEvent, TimelinePhase};
use crate::subscriptions;
use crate::State;
use crate::rpc::SELF_ID;

/// 会话详情事件直发：对详情集合包含 session_id 的每个客户端构造
/// Frame { source: SELF_ID, target: clientId } 逐个发送。QoS-0——发送失败
/// 仅 warn，不阻断账本/时间线写入（客户端由快照与游标对账收敛）。
pub async fn emit_detail(state: &Arc<State>, session_id: &str, method: &str, params: Value) {
    let body = Message::notification(method, params).to_bytes();
    for client_id in subscriptions::subscribers_of(state, session_id) {
        let frame = Frame::with_source_and_target(SELF_ID, &client_id, body.clone()).with_mode(melon_protocol::FrameMode::Notify);
        if let Err(e) = state.tx.send(frame).await {
            tracing::warn!("emit_detail({method} → {client_id}) failed: {e}");
        }
    }
}

/// 权威时间线通知：params 直接采用统一 TimelineEvent，直发该会话的详情订阅者。
pub async fn emit_timeline(
    state: &Arc<State>,
    event: &TimelineEvent,
) {
    let method = match (event.kind.as_str(), event.phase) {
        (_, TimelinePhase::Snapshot) => return,
        ("turn", TimelinePhase::Started) => "water/onTurnStarted",
        ("turn", TimelinePhase::Completed) => "water/onTurnCompleted",
        // turn delta 暂无生产者；若未来引入，沿用通用增量通知面。
        ("turn", TimelinePhase::Delta) => "water/onItemDelta",
        (_, TimelinePhase::Started) => "water/onItemStarted",
        (_, TimelinePhase::Delta) => "water/onItemDelta",
        (_, TimelinePhase::Completed) => "water/onItemCompleted",
    };
    let params = match serde_json::to_value(event) {
        Ok(value) => value,
        Err(err) => {
            tracing::warn!("serialize timeline notification failed: {}", err);
            return;
        }
    };
    emit_detail(state, &event.session_id, method, params).await;
}
