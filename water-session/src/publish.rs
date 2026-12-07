// ── 生产者客户端事件统一入口（未公开的设计文档 §7/§7.1；未公开的设计文档
//    内部计划）──
//
// 契约（后续 guard/agent/tools 按此对接）：插件生产者向 #water-session 发
// **Notification**（非 Request——QoS-0 无响应面，也防 guard→session 同步
// 等待回环）：
//   method="session/publish"
//   params={ routeSessionId: string(必填，实际被订阅的会话),
//            method: string(必填), params: object(必填) }
//
// - routeSessionId 与 params.sessionId 不得混用（§7）：子代理事件可按父会话
//   投递，而载荷携带子会话 ID。
// - method 白名单 = M2 三条客户端 live 通知；其余（timeline 写入、tools 控制
//   面、任意未知）一律拒绝——该入口不得变成任意 RPC 代理。
// - source 缺失或客户端实体（伪造执行/审批事件）拒绝；按"安装即信任"允许
//   已安装插件生产者，不设插件白名单。
// - 一切校验失败与目标会话不存在**仅 warn 丢弃**（QoS-0，无响应可回）。

use std::sync::Arc;

use melon_protocol::entity::is_client_entity;
use serde_json::Value;

use crate::notify;
use crate::projection;
use crate::State;

/// M2 method 白名单（§7：只允许明确的客户端 live 通知集合）
pub const ALLOWED_METHODS: &[&str] = &[
    // agent：subagent/task/todos 等 live 会话事件（params 原样）
    "water/onSessionEvent",
    // tools：审批 waiter 就绪后发布（params={sessionId,approvalId,tool,argsSummary,risk}）
    "water/onApprovalRequested",
    // guard：批准/拒绝/超时等权威终态（params={sessionId,approvalId,decision,by,reason,ts?}）
    "water/onApprovalResolved",
];

/// session/publish 分发（main.rs 通知循环 spawn 调用；失败仅 warn 丢弃）：
/// - water/onSessionEvent → emit_detail(routeSessionId, method, params)；
/// - water/onApprovalRequested → emit_detail + 列表 approvalChanged
///   (pending=true, reason="approvalRequested")；
/// - water/onApprovalResolved → emit_detail + 列表 approvalChanged
///   (pending=false, reason 取 params.reason 缺省 "approvalResolved")。
///
/// 目标会话软删（meta 存在 state=deleted）不在此拦截：详情订阅者已在删除时
/// 剥离、列表投影已移除——分发自然零帧零事件（QoS-0 竞态下安全）。
pub async fn handle_publish(state: &Arc<State>, source: Option<String>, params: Value) {
    // source 校验（§7）：缺失 / 客户端实体（含 #client-*、#key-* 保留前缀）/
    // 空串 → 伪造执行/审批事件，warn 丢弃
    let src = match source.as_deref() {
        None => {
            tracing::warn!("session/publish 拒绝：缺少 source");
            return;
        }
        Some(s) if s.is_empty() => {
            tracing::warn!("session/publish 拒绝：source 为空");
            return;
        }
        Some(s) if is_client_entity(s) => {
            tracing::warn!("session/publish 拒绝：客户端实体不得伪造执行/审批事件: {s}");
            return;
        }
        Some(s) => s,
    };

    // 形态校验：routeSessionId / method / params 均必填且形态正确
    let Some(route_sid) = params.get("routeSessionId").and_then(Value::as_str)
        .filter(|s| !s.is_empty()) else {
        tracing::warn!("session/publish 拒绝（source={src}）：routeSessionId 必填非空字符串");
        return;
    };
    let Some(method) = params.get("method").and_then(Value::as_str)
        .filter(|s| !s.is_empty()) else {
        tracing::warn!("session/publish 拒绝（source={src}）：method 必填非空字符串");
        return;
    };
    if !ALLOWED_METHODS.contains(&method) {
        tracing::warn!("session/publish 拒绝（source={src}）：method 不在白名单: {method}");
        return;
    }
    let Some(payload) = params.get("params") else {
        tracing::warn!("session/publish 拒绝（source={src}）：params 必填对象");
        return;
    };
    if !payload.is_object() {
        tracing::warn!("session/publish 拒绝（source={src}）：params 必须是对象");
        return;
    }
    // 目标会话须存在（QoS-0：不存在仅 warn 丢弃，无响应可回）
    if state.meta.get(route_sid).is_none() {
        tracing::warn!("session/publish 丢弃（source={src}）：会话不存在 {route_sid}");
        return;
    }

    match method {
        // 详情订阅者收原样载荷；无列表事件
        "water/onSessionEvent" => {
            notify::emit_detail(state, route_sid, method, payload.clone()).await;
        }
        // 详情 + 列表 approvalChanged（§6.1：审批事实归 guard/tools，列表只
        // 传 pending 翻转；快照恢复走 session/list/approvals）
        "water/onApprovalRequested" | "water/onApprovalResolved" => {
            let Some(approval_id) = payload.get("approvalId").and_then(Value::as_str)
                .filter(|s| !s.is_empty()) else {
                tracing::warn!(
                    "session/publish 拒绝（source={src}）：{method} 缺 approvalId 非空字符串");
                return;
            };
            notify::emit_detail(state, route_sid, method, payload.clone()).await;
            let (pending, reason) = if method == "water/onApprovalRequested" {
                (true, "approvalRequested")
            } else {
                (false, payload.get("reason").and_then(Value::as_str)
                    .unwrap_or("approvalResolved"))
            };
            projection::approval_changed(state, route_sid, approval_id, pending, reason);
        }
        _ => unreachable!("白名单已过滤 method"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{Posture, SessionMeta};
    use crate::rpc::SELF_ID;
    use crate::subscriptions::{self, RootFilter};
    use melon_protocol::{Frame, Message};
    use serde_json::json;

    fn make_state(tag: &str) -> (Arc<State>, tokio::sync::mpsc::Receiver<Frame>) {
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let dir = std::env::temp_dir().join(format!(
            "water-session-publish-{}-{}", std::process::id(), tag));
        std::fs::create_dir_all(&dir).unwrap();
        let st = Arc::new(State::new(tx, dir));
        projection::start_drain(&st);
        (st, rx)
    }

    fn test_meta(root: &str, sid: &str) -> SessionMeta {
        SessionMeta {
            session_id: sid.into(), root_path: root.into(), additional_roots: Vec::new(),
            title: "t".into(),
            posture: Posture::Agent, model: "mock/m".into(),
            agent_target: "#water-agent".into(), approval_mode: None,
            created_at: 1, last_active_at: 1, state: "active".into(),
            is_subagent: false, parent_id: None, capability_pin: None,
            forked_from_turn_seq: None, forked_from_turn_id: None,
        }
    }

    /// 收一帧通知（method, params, frame）；非通知帧即失败
    async fn recv_notification(
        rx: &mut tokio::sync::mpsc::Receiver<Frame>,
    ) -> (String, Value, Frame) {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await.expect("等通知超时").expect("通道关闭");
        match Message::from_bytes(&frame.body).unwrap() {
            Message::Notification(n) => (n.method, n.params, frame),
            other => panic!("未预期的帧: {other:?}"),
        }
    }

    /// 短时间窗内断言零通知帧（本模块测试路径不发出站 Request，无需回执）
    async fn assert_no_notification(rx: &mut tokio::sync::mpsc::Receiver<Frame>) {
        match tokio::time::timeout(std::time::Duration::from_millis(150), rx.recv()).await {
            Err(_) => return,
            Ok(None) => panic!("通道关闭"),
            Ok(Some(frame)) => {
                if let Message::Notification(n) = Message::from_bytes(&frame.body).unwrap() {
                    panic!("不应有通知帧: {} {}", n.method, n.params);
                }
            }
        }
    }

    // 校验矩阵：客户端/缺失 source 拒；白名单外拒；形态非法拒；会话不存在仅
    // warn 不 panic——全部零帧零投影副作用（seq 不动）
    #[tokio::test]
    async fn publish_rejects_client_source_bad_method_shape_and_missing_session() {
        let (st, mut rx) = make_state("validate");
        st.meta.upsert(test_meta("D:\\A", "s1"));

        // 客户端实体 / 缺失 / 空 source（含 #client-*、#key-* 保留前缀）→ 拒
        for source in [None, Some("alice".into()), Some("#client-stdio".into()),
                       Some("#key-x".into()), Some("".into())] {
            handle_publish(&st, source, json!({
                "routeSessionId": "s1", "method": "water/onSessionEvent", "params": {},
            })).await;
        }
        // 白名单外（timeline 写入 / tools 控制面 / 未知 / 普通 RPC）→ 拒
        for method in ["session/append", "session/timeline/start", "session/timeline/delta",
                       "tools/onToolDelta", "tools/onToolCompleted", "water/onUnknown",
                       "session/get", "session/onSessionEvent"] {
            handle_publish(&st, Some("#water-agent".into()), json!({
                "routeSessionId": "s1", "method": method, "params": {},
            })).await;
        }
        // 形态非法：缺/空/非字符串 routeSessionId；缺 method；缺 params / 非对象
        for params in [
            json!({ "method": "water/onSessionEvent", "params": {} }),
            json!({ "routeSessionId": "", "method": "water/onSessionEvent", "params": {} }),
            json!({ "routeSessionId": 42, "method": "water/onSessionEvent", "params": {} }),
            json!({ "routeSessionId": "s1", "params": {} }),
            json!({ "routeSessionId": "s1", "method": "water/onSessionEvent" }),
            json!({ "routeSessionId": "s1", "method": "water/onSessionEvent", "params": "str" }),
            json!({ "routeSessionId": "s1", "method": "water/onSessionEvent", "params": [1] }),
        ] {
            handle_publish(&st, Some("#water-tools".into()), params).await;
        }
        // 会话不存在：合法插件 source + 白名单方法 → 仅 warn 丢弃不 panic
        handle_publish(&st, Some("#water-guard".into()), json!({
            "routeSessionId": "nope", "method": "water/onApprovalRequested",
            "params": { "sessionId": "nope", "approvalId": "a1" },
        })).await;
        // 审批方法缺 approvalId / 空串 → 拒
        for payload in [json!({ "sessionId": "s1" }), json!({ "sessionId": "s1", "approvalId": "" })] {
            handle_publish(&st, Some("#water-tools".into()), json!({
                "routeSessionId": "s1", "method": "water/onApprovalRequested", "params": payload,
            })).await;
        }

        assert_no_notification(&mut rx).await;
        let (seq, _) = projection::snapshot(&st, &RootFilter::All);
        assert_eq!(seq, 0, "全部拒绝后投影 seq 不动");
    }

    // onSessionEvent：详情订阅者收原样载荷（方法名与 params 逐字段相同），
    // 非订阅者零帧
    #[tokio::test]
    async fn publish_on_session_event_passthrough_to_detail_subscribers() {
        let (st, mut rx) = make_state("sessionevent");
        st.meta.upsert(test_meta("D:\\A", "s1"));
        subscriptions::apply_detail_subscribe(&st, Some("alice".into()),
            json!({ "subscriptionId": 1, "sessionIds": ["s1"] })).unwrap();

        // 子代理事件按父会话 routeSessionId 投递、载荷携子会话 ID（§7 不混用）
        let payload = json!({
            "sessionId": "sub-1", "kind": "todos",
            "items": [{ "id": "t1", "text": "x", "done": false }],
        });
        handle_publish(&st, Some("#water-agent".into()), json!({
            "routeSessionId": "s1", "method": "water/onSessionEvent", "params": payload.clone(),
        })).await;

        let (method, params, frame) = recv_notification(&mut rx).await;
        assert_eq!(method, "water/onSessionEvent");
        assert_eq!(params, payload, "载荷原样透传（不增删字段）");
        assert_eq!(frame.header.target.as_deref(), Some("alice"));
        assert_eq!(frame.header.source.as_deref(), Some(SELF_ID));
        // bob 未订阅该会话 → 零帧
        assert_no_notification(&mut rx).await;

        // 无任何详情订阅者时同样零帧零崩溃
        subscriptions::apply_detail_subscribe(&st, Some("alice".into()),
            json!({ "subscriptionId": 2, "sessionIds": [] })).unwrap();
        handle_publish(&st, Some("#water-agent".into()), json!({
            "routeSessionId": "s1", "method": "water/onSessionEvent", "params": payload,
        })).await;
        assert_no_notification(&mut rx).await;
    }

    // 审批请求/决议：详情收方法+载荷；列表订阅者收 approvalChanged——pending
    // 翻转、reason 缺省与显式、信封字段全（无 session 字段）、listSeq 与 touch
    // 事件同一序列严格保序
    #[tokio::test]
    async fn publish_approval_events_drive_detail_and_ordered_list_events() {
        let (st, mut rx) = make_state("approval");
        st.meta.upsert(test_meta("D:\\A", "s1"));
        // 直插 idle 确认集（模拟启动投影已解析——touch 不触发懒加载嵌套 touch）
        st.exec_idle_confirmed.insert("s1".to_string(), ());
        subscriptions::apply_detail_subscribe(&st, Some("alice".into()),
            json!({ "subscriptionId": 1, "sessionIds": ["s1"] })).unwrap();
        subscriptions::apply_list_subscribe(&st, Some("alice".into()),
            json!({ "viewKey": "v", "subscriptionId": 1, "rootPath": "D:\\A" })).unwrap();
        // 不匹配过滤的列表订阅者（Root D:\B）——全程零投递
        subscriptions::apply_list_subscribe(&st, Some("bob".into()),
            json!({ "viewKey": "v", "subscriptionId": 1, "rootPath": "D:\\B" })).unwrap();

        // s1 进列表投影（upsert created；请求→触发→决议与 touch 交错验证同序列保序）
        projection::touch_summary(&st, "s1", "created");

        // onApprovalRequested（tools）：详情 + 列表 approvalChanged(pending=true)
        handle_publish(&st, Some("#water-tools".into()), json!({
            "routeSessionId": "s1", "method": "water/onApprovalRequested",
            "params": { "sessionId": "s1", "approvalId": "a1", "tool": "bash",
                        "argsSummary": { "cmd": "rm -rf" }, "risk": "high" },
        })).await;
        // 中途一次摘要 touch（列表 upsert）——与 approvalChanged 同一 listSeq 序列
        projection::touch_summary(&st, "s1", "updated");
        // onApprovalResolved（guard，显式 reason）
        handle_publish(&st, Some("#water-guard".into()), json!({
            "routeSessionId": "s1", "method": "water/onApprovalResolved",
            "params": { "sessionId": "s1", "approvalId": "a1", "decision": "allow",
                        "by": "alice", "reason": "userAllowed", "ts": 1731500000 },
        })).await;
        // 再来一次决议（reason 缺省）验证缺省值
        handle_publish(&st, Some("#water-guard".into()), json!({
            "routeSessionId": "s1", "method": "water/onApprovalResolved",
            "params": { "sessionId": "s1", "approvalId": "a2", "decision": "deny", "by": "timer" },
        })).await;

        // 收集 5 条列表事件 + 3 条详情事件（直发与 drain 转发顺序不保证，按方法区分）
        let mut list_events: Vec<Value> = Vec::new();
        let mut detail_events: Vec<Value> = Vec::new();
        while list_events.len() < 5 || detail_events.len() < 3 {
            let (method, params, frame) = recv_notification(&mut rx).await;
            match method.as_str() {
                "session/onListEvent" => {
                    assert_eq!(frame.header.target.as_deref(), Some("alice"), "仅 alice 过滤匹配");
                    list_events.push(params);
                }
                "water/onApprovalRequested" | "water/onApprovalResolved" => {
                    assert_eq!(frame.header.target.as_deref(), Some("alice"));
                    detail_events.push(params);
                }
                other => panic!("未预期通知: {other} {params}"),
            }
        }

        // listSeq 与 touch 同一序列：5 条列表事件严格升序
        let seqs: Vec<u64> = list_events.iter().map(|e| e["listSeq"].as_u64().unwrap()).collect();
        assert!(seqs.windows(2).all(|w| w[0] < w[1]), "listSeq 严格升序: {seqs:?}");
        // kind/reason/pending 交错序列：created → requested(pending 翻转 true) →
        // touch upsert → resolved(显式 reason) → resolved(缺省 reason)
        let krp: Vec<(String, String, Option<bool>)> = list_events.iter().map(|e| (
            e["kind"].as_str().unwrap().to_string(),
            e["reason"].as_str().unwrap().to_string(),
            e.get("pending").and_then(Value::as_bool),
        )).collect();
        assert_eq!(krp, vec![
            ("upsert".into(), "created".into(), None),
            ("approvalChanged".into(), "approvalRequested".into(), Some(true)),
            ("upsert".into(), "updated".into(), None),
            ("approvalChanged".into(), "userAllowed".into(), Some(false)),
            ("approvalChanged".into(), "approvalResolved".into(), Some(false)),
        ]);
        // 缺省 reason 的决议事件：approvalId 对应 a2、pending=false
        assert_eq!(list_events[4]["approvalId"], json!("a2"));

        // approvalChanged 信封字段全（§6.1：无 session 字段，尾字段 approvalId/pending）
        let ev = &list_events[1];
        for field in ["viewKey", "subscriptionId", "epoch", "listSeq", "kind",
                      "reason", "sessionId", "approvalId", "pending"] {
            assert!(ev.get(field).is_some(), "approvalChanged 缺 {field}: {ev:?}");
        }
        assert_eq!(ev["viewKey"], json!("v"));
        assert_eq!(ev["subscriptionId"], json!(1));
        assert_eq!(ev["epoch"], json!(st.epoch));
        assert_eq!(ev["sessionId"], json!("s1"));
        assert_eq!(ev["approvalId"], json!("a1"));
        assert!(ev.get("session").is_none(), "approvalChanged 不携带 session 字段");

        // 详情事件：方法名正确且载荷原样（approvalId/decision 等字段保留）
        assert_eq!(detail_events.len(), 3);
        assert_eq!(detail_events[0]["approvalId"], json!("a1"));
        assert_eq!(detail_events[0]["tool"], json!("bash"));
        assert_eq!(detail_events[1]["decision"], json!("allow"));
        assert_eq!(detail_events[1]["reason"], json!("userAllowed"));

        assert_no_notification(&mut rx).await; // bob（过滤不匹配）全程零投递
    }

    // 已删会话：meta 软删 + 详情剥离 + 投影移除（delete 处理器同三步）后，
    // publish 分发自然零详情帧零列表事件、seq 不动、不崩溃
    #[tokio::test]
    async fn publish_to_deleted_session_is_silent_noop() {
        let (st, mut rx) = make_state("deleted");
        st.meta.upsert(test_meta("D:\\A", "s1"));
        st.exec_idle_confirmed.insert("s1".to_string(), ());
        subscriptions::apply_detail_subscribe(&st, Some("alice".into()),
            json!({ "subscriptionId": 1, "sessionIds": ["s1"] })).unwrap();
        subscriptions::apply_list_subscribe(&st, Some("alice".into()),
            json!({ "viewKey": "v", "subscriptionId": 1 })).unwrap();
        projection::touch_summary(&st, "s1", "created");

        // 删除三步（session/delete 处理器在 interrupt 转发后的落点）：
        // 软删 meta → 详情集合剥离该 sid → 列表投影移除（remove 事件走 drain）
        let mut m = test_meta("D:\\A", "s1");
        m.state = "deleted".into();
        st.meta.upsert(m);
        subscriptions::remove_session_from_all(&st, "s1");
        projection::remove_summary(&st, "s1", "deleted");
        // 消费删除前列表事件（drain 转发异步：created upsert 与 remove 都在途，
        // 依序收至 remove 为止，避免污染后续零帧断言）
        let mut saw_remove = false;
        while !saw_remove {
            let (method, ev, _) = recv_notification(&mut rx).await;
            assert_eq!(method, "session/onListEvent");
            match ev["kind"].as_str() {
                Some("upsert") => assert_eq!(ev["reason"], json!("created")),
                Some("remove") => saw_remove = true,
                other => panic!("删除窗口不应有其他列表事件: {other:?} {ev}"),
            }
        }
        let (seq_before, _) = projection::snapshot(&st, &RootFilter::All);

        // 软删会话仍在 meta——存在性检查通过，但分发零帧零事件
        assert!(st.meta.get("s1").is_some());
        handle_publish(&st, Some("#water-tools".into()), json!({
            "routeSessionId": "s1", "method": "water/onApprovalRequested",
            "params": { "sessionId": "s1", "approvalId": "a1", "tool": "bash",
                        "argsSummary": {}, "risk": "high" },
        })).await;
        handle_publish(&st, Some("#water-agent".into()), json!({
            "routeSessionId": "s1", "method": "water/onSessionEvent", "params": { "kind": "todos" },
        })).await;
        assert_no_notification(&mut rx).await;

        let (seq_after, _) = projection::snapshot(&st, &RootFilter::All);
        assert_eq!(seq_after, seq_before, "已删会话不推进列表 seq");
    }
}
