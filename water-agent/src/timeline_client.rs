// ── agent → #water-session 权威时间线生产客户端（B+ T2）──
// 所有前端时间线事件经 session 注册/排序/通知（未公开的设计文档 §2/§6）：agent 不再经
// workspace 定向通知直发 water/onItem*|onTurn*。错误显式返回——禁止
// .ok() 吞错、禁止回退 workspace 直发；session 不可用时按调用方（turn 流）
// 既有错误路径处理（未公开的设计文档 §5.2），本模块只负责如实上报。
//
// revision 语义（未公开的设计文档 §5.1 + 任务书）：单调 attempted counter——每次内容变更
// 先递增 revision 再发送；RPC 失败后同一 revision 不得携带不同内容（重试须
// 复用当前 revision 并携带当前完整 payload），下一份不同内容再递增。
// delta.payload 始终是当前完整载荷而非增量片段，任一后续 revision 都能收敛
// 此前丢失的 delta（未公开的设计文档 §6.2）。

use std::sync::Arc;

use serde_json::{json, Value};

use crate::rpc::call_plugin_rpc;
use crate::State;

const SESSION: &str = "#water-session";

/// agent 侧时间线条目句柄：eventSeq/revision 由 session 分配与校验；
/// payload 始终保存"当前完整载荷"（delta/completed 覆写）
pub struct TimelineItem {
    pub event_seq: u64,
    pub revision: u64,
    pub turn_id: Option<String>,
    pub kind: String,
    pub payload: Value,
}

impl TimelineItem {
    /// session/timeline/start 应答 → 句柄（应答为 session 侧 TimelineEvent）
    fn from_start_response(v: &Value, fallback_kind: &str, fallback_payload: Value) -> Result<Self, String> {
        Ok(Self {
            event_seq: v["eventSeq"].as_u64()
                .ok_or_else(|| "session/timeline/start 应答缺 eventSeq".to_string())?,
            revision: v["revision"].as_u64().unwrap_or(0),
            turn_id: v["turnId"].as_str().map(String::from),
            kind: v["kind"].as_str().unwrap_or(fallback_kind).to_string(),
            payload: v.get("payload").cloned().unwrap_or(fallback_payload),
        })
    }
}

/// 新条目 started：session 分配 eventSeq 并持久化分配记录后才返回（未公开的设计文档 §6.1）
pub async fn start(
    state: &Arc<State>,
    session_id: &str,
    turn_id: Option<&str>,
    kind: &str,
    payload: Value,
) -> Result<TimelineItem, String> {
    let mut params = json!({ "sessionId": session_id, "kind": kind, "payload": payload });
    if let Some(t) = turn_id {
        params["turnId"] = json!(t);
    }
    let v = call_plugin_rpc(state, SESSION, "session/timeline/start", params, 15).await?;
    TimelineItem::from_start_response(&v, kind, json!({}))
}

/// 增量：发送当前完整载荷。revision 先递增（attempted counter）——失败后
/// 调用方重试同内容复用同一 revision，不同内容自然再递增，不违反单调约束。
pub async fn delta(
    state: &Arc<State>,
    session_id: &str,
    item: &mut TimelineItem,
    full_payload: Value,
) -> Result<(), String> {
    item.revision += 1;
    let v = call_plugin_rpc(state, SESSION, "session/timeline/delta", json!({
        "sessionId": session_id,
        "eventSeq": item.event_seq,
        "revision": item.revision,
        "payload": full_payload,
    }), 15).await?;
    // 以 session 权威应答同步（重复/迟到时为 session 当前值，防本地漂移）
    if let Some(r) = v["revision"].as_u64() {
        item.revision = item.revision.max(r);
    }
    item.payload = full_payload;
    Ok(())
}

/// 终态：最终内容先可读取、completed 后可见由 session 保证（未公开的设计文档 §6.3）。
/// 失败显式返回——调用方不得据此宣称前端已 completed。
pub async fn complete(
    state: &Arc<State>,
    session_id: &str,
    item: &mut TimelineItem,
    final_payload: Value,
) -> Result<(), String> {
    item.revision += 1;
    let v = call_plugin_rpc(state, SESSION, "session/timeline/complete", json!({
        "sessionId": session_id,
        "eventSeq": item.event_seq,
        "revision": item.revision,
        "payload": final_payload,
    }), 15).await?;
    if let Some(r) = v["revision"].as_u64() {
        item.revision = item.revision.max(r);
    }
    item.payload = final_payload;
    Ok(())
}

/// 一次性 completed 条目（error/compaction/notice 等）：start 携完整载荷
/// （complete 失败时 live 条目也已可见最终内容），再 complete 定终态。
pub async fn completed(
    state: &Arc<State>,
    session_id: &str,
    turn_id: Option<&str>,
    kind: &str,
    payload: Value,
) -> Result<TimelineItem, String> {
    let mut item = start(state, session_id, turn_id, kind, payload.clone()).await?;
    complete(state, session_id, &mut item, payload).await?;
    Ok(item)
}

#[cfg(test)]
mod tests {
    use super::*;
    use dashmap::DashMap;
    use melon_protocol::Message as WireMessage;

    fn make_state(tag: &str) -> (Arc<State>, tokio::sync::mpsc::Receiver<melon_protocol::Frame>) {
        let (tx, rx) = tokio::sync::mpsc::channel(32);
        let dir = std::env::temp_dir().join(format!(
            "water-agent-tlclient-tests-{}-{}", std::process::id(), tag));
        std::fs::create_dir_all(&dir).unwrap();
        (Arc::new(State {
            session_dirs: DashMap::new(),
            agents: DashMap::new(),
            task_routes: DashMap::new(),
            task_cancels: DashMap::new(),
            rpc: crate::rpc::new_rpc(tx.clone()),
            tx,
            llm_streams: DashMap::new(),
            tool_calls: DashMap::new(),
            pending_writes: DashMap::new(),
            builds: DashMap::new(),
            sessions: DashMap::new(),
            turns: DashMap::new(),
            turns_by_call: DashMap::new(),
            todos: DashMap::new(),
            background_tasks: DashMap::new(),
            data_dir: dir,
        }), rx)
    }

    /// 等下一帧 agent → session RPC：断言 target，回执由调用方给定，返回 (method, params)
    async fn next_rpc(
        state: &Arc<State>,
        rx: &mut tokio::sync::mpsc::Receiver<melon_protocol::Frame>,
        result: Result<Value, String>,
    ) -> (String, Value) {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await.expect("等 session RPC 超时").expect("通道关闭");
        assert_eq!(frame.header.target.as_deref(), Some("#water-session"));
        let WireMessage::Request(req) = WireMessage::from_bytes(&frame.body).unwrap()
            else { panic!("应是 Request") };
        let id = req.id.as_str().expect("id 应为字符串").to_string();
        assert!(state.rpc.reply_for_test(&id, result).await, "应有待回执的调用");
        (req.method.clone(), req.params.clone())
    }

    fn started_event(event_seq: u64, revision: u64, text: &str) -> Value {
        json!({
            "sessionId": "s1", "eventSeq": event_seq, "turnId": "t1", "kind": "text",
            "phase": "started", "revision": revision,
            "payload": {"status": "streaming", "content": {"text": text}}, "ts": 1,
        })
    }

    // start/delta/complete wire 契约：start 不带 itemId；delta 带全量 payload 与
    // 单调 revision；complete 不伪造 phase（session 侧设置）
    #[tokio::test]
    async fn start_delta_complete_wire_contract() {
        let (state, mut rx) = make_state("wire");
        let st = state.clone();
        let task = tokio::spawn(async move {
            let mut item = start(&st, "s1", Some("t1"), "text",
                json!({"status":"streaming","content":{"text":""}})).await.unwrap();
            delta(&st, "s1", &mut item,
                json!({"status":"streaming","content":{"text":"完整累计文本"}})).await.unwrap();
            assert_eq!(item.revision, 1);
            delta(&st, "s1", &mut item,
                json!({"status":"streaming","content":{"text":"完整累计文本!"}})).await.unwrap();
            assert_eq!(item.revision, 2);
            complete(&st, "s1", &mut item,
                json!({"status":"completed","content":{"text":"完整累计文本!"}})).await.unwrap();
            assert_eq!(item.revision, 3);
            item
        });

        let (m, p) = next_rpc(&state, &mut rx, Ok(started_event(41, 0, ""))).await;
        assert_eq!(m, "session/timeline/start");
        assert_eq!(p["kind"], "text");
        assert_eq!(p["turnId"], "t1");
        assert!(p.get("itemId").is_none());

        let (m, p) = next_rpc(&state, &mut rx, Ok(started_event(41, 1, "完整累计文本"))).await;
        assert_eq!(m, "session/timeline/delta");
        assert_eq!(p["eventSeq"], 41);
        assert_eq!(p["revision"], 1);
        assert_eq!(p["payload"]["content"]["text"], "完整累计文本");

        let (m, p) = next_rpc(&state, &mut rx, Ok(started_event(41, 2, "完整累计文本!"))).await;
        assert_eq!(m, "session/timeline/delta");
        assert_eq!(p["revision"], 2);

        let (m, p) = next_rpc(&state, &mut rx, Ok(json!({
            "sessionId":"s1","eventSeq":41,"turnId":"t1","kind":"text",
            "phase":"completed","revision":3,
            "payload":{"status":"completed","content":{"text":"完整累计文本!"}},"ts":2,
        }))).await;
        assert_eq!(m, "session/timeline/complete");
        assert_eq!(p["eventSeq"], 41);
        assert!(p.get("phase").is_none(), "phase 由 session 设置，agent 不得伪造");

        let item = task.await.unwrap();
        assert_eq!(item.event_seq, 41);
        assert_eq!(item.kind, "text");
        assert_eq!(item.turn_id.as_deref(), Some("t1"));
    }

    // 失败语义：delta RPC 失败显式返回 Err；同一 revision 不得携带不同内容——
    // 失败后的不同内容必须递增 revision（attempted counter 单调）
    #[tokio::test]
    async fn delta_failure_never_reuses_revision_for_new_content() {
        let (state, mut rx) = make_state("fail");
        let st = state.clone();
        let task = tokio::spawn(async move {
            let mut item = start(&st, "s1", Some("t1"), "text", json!({})).await.unwrap();
            assert_eq!(item.revision, 0);
            let err = delta(&st, "s1", &mut item, json!({"v": "A"})).await.unwrap_err();
            assert!(!err.is_empty());
            assert_eq!(item.revision, 1, "失败也消耗 revision（同 revision 不得换内容）");
            let err = delta(&st, "s1", &mut item, json!({"v": "B"})).await.unwrap_err();
            assert!(!err.is_empty());
            assert_eq!(item.revision, 2, "不同内容必须递增 revision");
            item
        });

        next_rpc(&state, &mut rx, Ok(started_event(41, 0, ""))).await;
        let (m, p) = next_rpc(&state, &mut rx, Err("call timeout".into())).await;
        assert_eq!(m, "session/timeline/delta");
        assert_eq!(p["revision"], 1);
        assert_eq!(p["payload"]["v"], "A");
        let (m, p) = next_rpc(&state, &mut rx, Err("call timeout".into())).await;
        assert_eq!(m, "session/timeline/delta");
        assert_eq!(p["revision"], 2, "不同内容 revision 递增");
        assert_eq!(p["payload"]["v"], "B");
        task.await.unwrap();
    }

    // complete 失败显式返回 Err（调用方不得宣称前端 completed）；
    // completed 一次性条目 = start（携完整载荷）+ complete 两笔 RPC
    #[tokio::test]
    async fn complete_failure_explicit_and_completed_is_start_then_complete() {
        let (state, mut rx) = make_state("complete");
        let st = state.clone();
        let task = tokio::spawn(async move {
            let mut item = start(&st, "s1", Some("t1"), "error", json!({"content":{"code":-32085}})).await.unwrap();
            let err = complete(&st, "s1", &mut item, json!({"content":{"code":-32085,"retryable":true}}))
                .await.unwrap_err();
            assert!(!err.is_empty(), "complete 失败必须显式返回");
            item
        });
        next_rpc(&state, &mut rx, Ok(started_event(9, 0, ""))).await;
        let (m, p) = next_rpc(&state, &mut rx, Err("session down".into())).await;
        assert_eq!(m, "session/timeline/complete");
        assert_eq!(p["eventSeq"], 9);
        task.await.unwrap();

        // completed：start 载荷即最终内容 → complete 定终态
        let st2 = state.clone();
        let task2 = tokio::spawn(async move {
            completed(&st2, "s1", Some("t1"), "notice",
                json!({"status":"completed","content":{"noticeKind":"llmRetry"}})).await.unwrap()
        });
        let (m, p) = next_rpc(&state, &mut rx, Ok(json!({
            "sessionId":"s1","eventSeq":10,"turnId":"t1","kind":"notice",
            "phase":"started","revision":0,
            "payload":{"status":"completed","content":{"noticeKind":"llmRetry"}},"ts":1,
        }))).await;
        assert_eq!(m, "session/timeline/start");
        assert_eq!(p["payload"]["content"]["noticeKind"], "llmRetry", "start 已携完整载荷");
        let (m, p) = next_rpc(&state, &mut rx, Ok(json!({
            "sessionId":"s1","eventSeq":10,"turnId":"t1","kind":"notice",
            "phase":"completed","revision":1,
            "payload":{"status":"completed","content":{"noticeKind":"llmRetry"}},"ts":1,
        }))).await;
        assert_eq!(m, "session/timeline/complete");
        assert_eq!(p["eventSeq"], 10);
        assert_eq!(p["revision"], 1);
        assert!(p.get("phase").is_none());
        let item = task2.await.unwrap();
        assert_eq!(item.event_seq, 10);
        assert_eq!(item.revision, 1);
    }
}
