// ── 会话 live 事件投递（未公开的设计文档 §7）：统一经 #water-session session/publish ──
// 契约（water-session publish.rs 已落地）：向 #water-session 发 Notification
// （QoS-0，Message::notification，非 Request），method="session/publish"，
// params={routeSessionId:<父会话id>, method:"water/onSessionEvent", params:<原载荷原样>}。
// routeSessionId 与载荷内 sessionId 不得混用（§7）：子代理事件按父会话投递，
// 载荷携带子会话 id。session 按 watchSession 详情订阅表定向投递——无目录会话、
// 跨项目查看者均可达（原经 workspace 的项目级直发按 rootPath 投递，在此场景
// 静默丢弃，todos 存量缺陷即由此修复）。B+ T2 起时间线内容（onItem*/onTurn*）
// 由 #water-session 权威时间线通知（timeline_client），不走本入口。

use std::sync::Arc;

use melon_protocol::{Frame, Message};
use serde_json::{json, Value};

use crate::State;

/// water/onSessionEvent 会话 live 事件投递（subagentSpawned/Done、taskDone、
/// queueEvicted、todos 等；QoS-0 失败仅 warn 丢弃）
pub async fn publish_session_event(state: &Arc<State>, route_session_id: &str, payload: Value) {
    let msg = Message::notification(
        "session/publish",
        json!({
            "routeSessionId": route_session_id,
            "method": "water/onSessionEvent",
            "params": payload,
        }),
    );
    let frame = Frame::with_source_and_target("#water-agent", "#water-session", msg.to_bytes()).with_mode(melon_protocol::FrameMode::Notify);
    if let Err(e) = state.tx.send(frame).await {
        tracing::warn!("publish_session_event failed: {}", e);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_state() -> (Arc<State>, tokio::sync::mpsc::Receiver<melon_protocol::Frame>) {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let st = Arc::new(State {
            agents: dashmap::DashMap::new(),
            task_routes: dashmap::DashMap::new(),
            task_cancels: dashmap::DashMap::new(),
            rpc: crate::rpc::new_rpc(tx.clone()),
            tx,
            llm_streams: dashmap::DashMap::new(),
            tool_calls: dashmap::DashMap::new(),
            pending_writes: dashmap::DashMap::new(),
            builds: dashmap::DashMap::new(),
            sessions: dashmap::DashMap::new(),
            session_dirs: dashmap::DashMap::new(),
            turns: dashmap::DashMap::new(),
            turns_by_call: dashmap::DashMap::new(),
            todos: dashmap::DashMap::new(),
            background_tasks: dashmap::DashMap::new(),
            data_dir: std::env::temp_dir(),
        });
        (st, rx)
    }

    /// 帧形态锚点（未公开的设计文档 §7 契约）：Notification（非 Request）→ #water-session，
    /// method=session/publish，params={routeSessionId, method=water/onSessionEvent,
    /// params=原载荷原样}——routeSessionId 与载荷内子会话 id 各归各位不混用
    #[tokio::test]
    async fn publish_session_event_frame_shape() {
        let (st, mut rx) = make_state();
        let payload = json!({
            "sessionId": "sub-1", "kind": "subagentSpawned", "parentId": "s1",
        });
        publish_session_event(&st, "s1", payload.clone()).await;
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await.expect("等出站帧超时").expect("通道关闭");
        assert_eq!(frame.header.source.as_deref(), Some("#water-agent"));
        assert_eq!(frame.header.target.as_deref(), Some("#water-session"));
        let melon_protocol::Message::Notification(n) =
            melon_protocol::Message::from_bytes(&frame.body).unwrap()
            else { panic!("应是 Notification（QoS-0 无响应面）") };
        assert_eq!(n.method, "session/publish");
        assert_eq!(n.params["routeSessionId"], "s1", "按父会话路由");
        assert_eq!(n.params["method"], "water/onSessionEvent");
        assert_eq!(n.params["params"], payload, "载荷原样透传（不增删字段）");
        // 单帧后无多余出站
        assert!(rx.try_recv().is_err());
    }

    /// 未公开的设计文档 §7 收口锚点：全 crate 源码零残留旧 workspace 会话/项目直发方法名——
    /// 出站帧构造与注释均不容（回退 workspace 直发属设计漂移，session/publish 收口）。
    /// needle 拼接构造避免本测试源码自匹配
    #[test]
    fn no_workspace_direct_notify_left_in_crate() {
        let needles = [
            format!("workspace/{}ession", "notifyS"),
            format!("workspace/{}roject", "notifyP"),
        ];
        let src_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut stack = vec![src_root];
        let mut offenders: Vec<String> = Vec::new();
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    stack.push(path);
                    continue;
                }
                if path.extension().and_then(|e| e.to_str()) != Some("rs") {
                    continue;
                }
                let content = std::fs::read_to_string(&path).unwrap();
                for needle in &needles {
                    if content.contains(needle.as_str()) {
                        offenders.push(format!("{} 含 {}", path.display(), needle));
                    }
                }
            }
        }
        assert!(offenders.is_empty(), "残留 workspace 直发引用: {offenders:?}");
    }
}
