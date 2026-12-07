// ── 列表投影唯一所有者（未公开的设计文档 §6.4；未公开的设计文档
//    未公开的设计文档 §5.4/§6.1/§6.2/§6.4）──
//
// 一致性切面（§6.4-1/2）：摘要变更、listSeq 分配、各订阅 upsert/remove 帧
// 计算与入队都在 list_proj 临界区内一次完成；快照在同一线性化点取得
// (snapshotSeq, 恰好位于该序号的一致条目集)——不允许先取序号再无锁读取。
//
// 锁选型说明：临界区内**零 await 点**——事件帧经无界通道批量入队
//（UnboundedSender::send 同步不阻塞，锁内调用安全），摘要构建纯内存
//（execution 已在锁外预解析，见 touch_summary）。而变更入口
// mark_busy/mark_idle 深处同步临界区（apply_append/apply_relay/apply_turn_end
// 在会话锁内是同步函数，且被 6 个基线同步测试直接调用），std::sync::Mutex
// 即 §6.4 的"等价 Mutex 临界区"——tokio Mutex 会迫使整条链 async 化。
//
// 有序发送（§6.4-3）：锁内按 seq 顺序入无界通道 → 唯一 drain 任务
//（main 与测试经 start_drain 启动）按序转发 state.tx——并发 request 任务
// 不得绕过该队列直接发送列表事件。seq 顺序 = 入队顺序 = 发送顺序。
//
// 投影是 meta/busy 面向列表的内存只读视图（§6.4-4）：持久化与执行仍归
// 原模块；进程崩溃后的不一致由重启 seed（seed_from_meta）重建恢复。

use std::collections::HashMap;

use melon_protocol::{Frame, Message};
use serde_json::{json, Value};

use crate::protocol::SessionMeta;
use crate::rpc::SELF_ID;
use crate::subscriptions::RootFilter;
use crate::State;

/// 列表投影内部状态（外层 std::sync::Mutex<State.list_proj> 串行化访问）
#[derive(Default)]
pub struct ProjInner {
    /// 进程内全局序号（§6.4：过滤后的序号空洞正常，不作丢帧判据）
    pub seq: u64,
    /// sessionId → SessionSummary（§5.4：meta 全字段 + execution 计算字段）
    pub summaries: HashMap<String, Value>,
}

/// 列表摘要（未公开的设计文档 §5.4）：meta_to_json + execution——与
/// session/list 条目**同形**（execution_of 唯一事实源；纯内存读取）
fn summary_of(state: &State, meta: &SessionMeta) -> Value {
    let mut v = crate::facade::meta_to_json(meta);
    v["execution"] = crate::facade::execution_of(state, meta);
    v
}

/// 锁外预解析执行投影：两集皆无（该会话从未 ensure 过）时补一次懒加载。
/// 此后锁内 execution_of 纯内存——避免锁内嵌套 touch 自锁
///（懒加载 → mark_busy/mark_idle → touch_summary → 再取本锁）。
/// mark_busy/mark_idle 嵌套路径必先落 busy/idle 集，此处零额外扫描。
fn ensure_exec_resolved(state: &State, meta: &SessionMeta) {
    let sid = meta.session_id.as_str();
    if state.busy.get(sid).is_some() || state.exec_idle_confirmed.contains_key(sid) {
        return;
    }
    crate::facade::ensure_busy_loaded(state, &meta.root_path, sid);
}

/// 匹配槽位的 onListEvent 帧（§6.1 信封：viewKey/subscriptionId/epoch/
/// listSeq/kind/reason/sessionId[+session]；remove 无 session 字段）。
/// upsert/remove/approvalChanged 共用；帧 target=clientId、source=#water-session
///（§8.1 直发）。approval 尾字段 (approvalId, pending) 仅 approvalChanged 携带
///（§6.1：该 kind 无 session 字段，末尾摘要字段换成 approvalId/pending）。
fn list_event_frames(
    state: &State,
    root_path: &str,
    kind: &str,
    reason: &str,
    seq: u64,
    session_id: &str,
    session: Option<&Value>,
    approval: Option<(&str, bool)>,
) -> Vec<Frame> {
    let mut frames = Vec::new();
    for e in state.list_subs.iter() {
        let ((client, view_key), sub) = e.pair();
        if !sub.root_filter.matches(root_path) {
            continue;
        }
        let mut params = json!({
            "viewKey": view_key,
            "subscriptionId": sub.subscription_id,
            "epoch": state.epoch,
            "listSeq": seq,
            "kind": kind,
            "reason": reason,
            "sessionId": session_id,
        });
        if let Some(summary) = session {
            params["session"] = summary.clone();
        }
        if let Some((approval_id, pending)) = approval {
            params["approvalId"] = json!(approval_id);
            params["pending"] = json!(pending);
        }
        let body = Message::notification("session/onListEvent", params).to_bytes();
        frames.push(Frame::with_source_and_target(SELF_ID, client, body).with_mode(melon_protocol::FrameMode::Notify));
    }
    frames
}

/// 摘要变更入口（§6.2 全覆盖的公共落点）：锁内重建 summary → seq+=1 →
/// 对每个 root 过滤匹配的列表槽产 upsert 帧批量入队（每次 upsert 携完整
/// 摘要，避免前端理解字段级补丁）。QoS-0：无匹配订阅者零帧零入队；
/// 会话不存在或已删除不进投影（remove_summary 负责）。
pub fn touch_summary(state: &State, sid: &str, reason: &str) {
    let Some(meta) = state.meta.get(sid) else { return; };
    if meta.state == "deleted" {
        return;
    }
    ensure_exec_resolved(state, &meta);
    let mut inner = state.list_proj.lock().unwrap();
    let summary = summary_of(state, &meta);
    inner.summaries.insert(sid.to_string(), summary.clone());
    inner.seq += 1;
    let seq = inner.seq;
    let frames = list_event_frames(state, &meta.root_path, "upsert", reason, seq, sid, Some(&summary), None);
    if !frames.is_empty() {
        if let Err(e) = state.list_tx.send(frames) {
            tracing::warn!("列表事件入队失败（{sid}/{reason}）: {e}");
        }
    }
}

/// 摘要移除（§6.2 deleted）：投影内存在才计变更（幂等）——seq+=1 → 对每个
/// root 过滤匹配的槽产 remove 帧（无 session 字段）批量入队。
pub fn remove_summary(state: &State, sid: &str, reason: &str) {
    let mut inner = state.list_proj.lock().unwrap();
    if inner.summaries.remove(sid).is_none() {
        return;
    }
    inner.seq += 1;
    let seq = inner.seq;
    // 软删 meta 仍可读（root_path 保留）——remove 事件的过滤口径取原目录
    let root = state.meta.get(sid).map(|m| m.root_path).unwrap_or_default();
    let frames = list_event_frames(state, &root, "remove", reason, seq, sid, None, None);
    if !frames.is_empty() {
        if let Err(e) = state.list_tx.send(frames) {
            tracing::warn!("列表事件入队失败（{sid}/{reason}）: {e}");
        }
    }
}

/// 审批状态变化（未公开的设计文档 §6.1/§7：session/publish 分发 onApprovalRequested →
/// pending=true / onApprovalResolved → pending=false 时调用）：审批事实归
/// guard/tools，session 不复制台账——只产 kind="approvalChanged" 列表事件
///（§6.1 信封 + approvalId/pending 尾字段，无 session 字段），快照恢复走
/// session/list/approvals。会话在投影（=存活：seed/created 入、deleted 出）
/// 才计变更——锁内 seq+=1 → 对匹配该会话 root 的列表槽产帧批量入队（与
/// touch_summary 同一保序路径，listSeq 同一序列）。会话不在投影（不存在/
/// 已删）→ 无列表事件仅 debug 日志。
pub fn approval_changed(
    state: &State,
    session_id: &str,
    approval_id: &str,
    pending: bool,
    reason: &str,
) {
    let mut inner = state.list_proj.lock().unwrap();
    if !inner.summaries.contains_key(session_id) {
        tracing::debug!(
            "approvalChanged 会话不在列表投影（不存在/已删），跳过: {session_id}/{approval_id}");
        return;
    }
    // 投影内会话 meta 必在；防御性缺 meta 时按无目录口径过滤
    let root = state.meta.get(session_id).map(|m| m.root_path).unwrap_or_default();
    inner.seq += 1;
    let seq = inner.seq;
    let frames = list_event_frames(
        state, &root, "approvalChanged", reason, seq, session_id, None,
        Some((approval_id, pending)),
    );
    if !frames.is_empty() {
        if let Err(e) = state.list_tx.send(frames) {
            tracing::warn!("列表事件入队失败（{session_id}/{reason}）: {e}");
        }
    }
}

/// 一致快照（§6.4-2）：同一线性化点取 (snapshotSeq, 过滤后条目集)——客户端
/// 以快照替换 <=S 的基础视图，再按序应用缓存中 >S 的事件。排序
/// lastActiveAt 倒序（次按 sessionId 稳定），与列表展示序一致。
pub fn snapshot(state: &State, filter: &RootFilter) -> (u64, Vec<Value>) {
    let inner = state.list_proj.lock().unwrap();
    let seq = inner.seq;
    let mut sessions: Vec<Value> = inner.summaries.values()
        .filter(|s| s["rootPath"].as_str().map(|r| filter.matches(r)).unwrap_or(false))
        .cloned()
        .collect();
    drop(inner);
    sessions.sort_by(|a, b| {
        let la = a["lastActiveAt"].as_i64().unwrap_or(0);
        let lb = b["lastActiveAt"].as_i64().unwrap_or(0);
        lb.cmp(&la).then_with(|| {
            a["sessionId"].as_str().unwrap_or("").cmp(b["sessionId"].as_str().unwrap_or(""))
        })
    });
    (seq, sessions)
}

/// 启动种子（§5.4/§11 M1b）：startup 在 build_exec_projection 后锁内填全部
/// 存量 summaries——**不发事件、不增 seq**（此后快照含存量会话且 execution
/// 正确；对账关账等增量变更经 touch_summary 正常走事件）。
/// 生产路径 build_exec_projection 已把全部会话解析进两集（预解析为空转）；
/// 独立调用（测试/防御）时先锁外补解析——execution_of 的懒加载分支会经
/// mark_busy/mark_idle → touch_summary 再取本锁，锁内调用将自锁。
pub fn seed_from_meta(state: &State) {
    let metas = state.meta.list(None);
    for meta in &metas {
        ensure_exec_resolved(state, meta);
    }
    let mut inner = state.list_proj.lock().unwrap();
    for meta in metas {
        let summary = summary_of(state, &meta);
        inner.summaries.insert(meta.session_id.clone(), summary);
    }
}

/// 列表事件唯一 drain 任务（§6.4-3）：按入队顺序把批量帧逐个转发出站
/// 通道——序号顺序=发送顺序；出站关闭即退出（QoS-0，不重投）。
pub async fn drain_task(
    mut rx: tokio::sync::mpsc::UnboundedReceiver<Vec<Frame>>,
    tx: tokio::sync::mpsc::Sender<Frame>,
) {
    while let Some(batch) = rx.recv().await {
        for frame in batch {
            if tx.send(frame).await.is_err() {
                return;
            }
        }
    }
}

/// 启动 drain 任务（幂等：接收端被取走后再次调用为 no-op）。main 与测试
/// 都经此启动——不经此启动时事件只在无界通道累积，不影响其余逻辑。
pub fn start_drain(state: &State) {
    if let Some(rx) = state.list_rx.lock().unwrap().take() {
        let tx = state.tx.clone();
        tokio::spawn(drain_task(rx, tx));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::facade;
    use crate::protocol::{Posture, SessionMeta};
    use std::sync::Arc;

    fn make_state(tag: &str) -> (Arc<State>, tokio::sync::mpsc::Receiver<Frame>) {
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let dir = std::env::temp_dir().join(format!(
            "water-session-proj-{}-{}", std::process::id(), tag));
        std::fs::create_dir_all(&dir).unwrap();
        let st = Arc::new(State::new(tx, dir));
        start_drain(&st);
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

    /// 列表订阅助手：root=None → 键缺省（All）；Some("") → NoRoot；Some(r) → Root
    async fn subscribe_list(
        st: &Arc<State>, client: &str, view: &str, id: u64, root: Option<&str>,
    ) -> Value {
        let mut p = json!({ "viewKey": view, "subscriptionId": id });
        if let Some(r) = root {
            p["rootPath"] = json!(r);
        }
        facade::handle_request("session/list/subscribe", p, Some(client.into()), st)
            .await.expect("list subscribe 应成功")
    }

    /// 收集一条发给 client 的 session/onListEvent（途中出站 Request 帧顺带回
    /// 执 Ok——mq/publish、agent/turn/start 等；收到其他通知即失败）
    async fn next_list_event(
        st: &Arc<State>,
        rx: &mut tokio::sync::mpsc::Receiver<Frame>,
        client: &str,
    ) -> Value {
        loop {
            let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
                .await.expect("等列表事件超时").expect("通道关闭");
            let message = Message::from_bytes(&frame.body).unwrap();
            match message {
                Message::Request(req) => {
                    if let Some(id) = req.id.as_str() {
                        let _ = st.rpc.reply_for_test(id, Ok(json!(true))).await;
                    }
                }
                Message::Notification(n) => {
                    assert_eq!(n.method, "session/onListEvent", "只应收到列表事件: {}", n.params);
                    assert_eq!(frame.header.target.as_deref(), Some(client), "直发帧目标");
                    assert_eq!(frame.header.source.as_deref(), Some(SELF_ID));
                    return n.params;
                }
                _ => panic!("未预期的帧类型"),
            }
        }
    }

    /// 短时间窗内断言不再有任何通知帧（途中 Request 顺带回执，防调用方悬挂）
    async fn assert_no_list_event(st: &Arc<State>, rx: &mut tokio::sync::mpsc::Receiver<Frame>) {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(150);
        loop {
            match tokio::time::timeout_at(deadline, rx.recv()).await {
                Err(_) => return,
                Ok(None) => panic!("通道关闭"),
                Ok(Some(frame)) => {
                    if let Message::Request(req) = Message::from_bytes(&frame.body).unwrap() {
                        if let Some(id) = req.id.as_str() {
                            let _ = st.rpc.reply_for_test(id, Ok(json!(true))).await;
                        }
                    } else if let Message::Notification(n) =
                        Message::from_bytes(&frame.body).unwrap() {
                        panic!("不应有通知帧: {} {}", n.method, n.params);
                    }
                }
            }
        }
    }

    fn sorted_ids(sessions: &[Value]) -> Vec<&str> {
        let mut v: Vec<&str> = sessions.iter()
            .map(|s| s["sessionId"].as_str().unwrap()).collect();
        v.sort();
        v
    }

    async fn new_session(st: &Arc<State>, root: &str) -> String {
        let r = facade::handle_request("session/new", json!({ "rootPath": root, "title": "t" }),
            None, st).await.unwrap();
        r["sessionId"].as_str().unwrap().to_string()
    }

    // 快照三态过滤（跨 root + 无目录混布）+ snapshotSeq 单调 + seed 不含已删除
    #[tokio::test]
    async fn snapshot_filters_three_states_with_monotonic_seq() {
        let (st, mut rx) = make_state("snap3");
        for (root, sid) in [("D:\\A", "sa"), ("D:\\B", "sb"), ("", "sn")] {
            st.meta.upsert(test_meta(root, sid));
        }
        let mut del = test_meta("D:\\A", "sdel");
        del.state = "deleted".into();
        st.meta.upsert(del);
        seed_from_meta(&st);
        assert_no_list_event(&st, &mut rx).await; // 种子零事件

        // All → 跨目录 + 无目录（不含已删除）；execution 为 busy trace 派生
        let (seq_all, all) = snapshot(&st, &RootFilter::All);
        assert_eq!(sorted_ids(&all), vec!["sa", "sb", "sn"]);
        assert!(all.iter().all(|s| s["execution"] == json!({ "status": "idle" })),
            "无 trace 会话 seed 后纯内存 idle");

        // Root(A) → 仅 sa；NoRoot → 仅 sn
        let (_, ra) = snapshot(&st, &RootFilter::Root("D:\\A".into()));
        assert_eq!(sorted_ids(&ra), vec!["sa"]);
        let (_, nr) = snapshot(&st, &RootFilter::NoRoot);
        assert_eq!(sorted_ids(&nr), vec!["sn"]);

        // snapshotSeq 单调：touch（含无订阅者——seq 仍推进，过滤空洞正常）后递增
        touch_summary(&st, "sa", "updated");
        let (seq2, _) = snapshot(&st, &RootFilter::All);
        assert!(seq2 > seq_all, "seq 须单调（{seq_all} → {seq2}）");
        assert_no_list_event(&st, &mut rx).await; // 无订阅者零投递
    }

    // 与事件衔接：先订阅 → 建会话收 upsert → snapshot 含之且 seq ≥ 事件 seq
    //（同点线性化：事件 seq ≤ 快照 seq；upsert 携完整摘要与快照条目同形）
    #[tokio::test]
    async fn event_then_snapshot_consistency() {
        let (st, mut rx) = make_state("evt-snap");
        seed_from_meta(&st);
        subscribe_list(&st, "alice", "v", 1, None).await;

        let sid = new_session(&st, "D:\\A").await;
        let ev = next_list_event(&st, &mut rx, "alice").await;
        assert_eq!(ev["kind"], json!("upsert"));
        assert_eq!(ev["reason"], json!("created"));
        assert_eq!(ev["sessionId"], json!(sid));
        let event_seq = ev["listSeq"].as_u64().unwrap();

        let snap = facade::handle_request("session/list/snapshot", json!({
            "viewKey": "v", "subscriptionId": 1,
        }), Some("alice".into()), &st).await.unwrap();
        let snap_seq = snap["snapshotSeq"].as_u64().unwrap();
        assert!(snap_seq >= event_seq, "快照 seq 须 ≥ 事件 seq（{snap_seq} vs {event_seq}）");
        let sessions = snap["sessions"].as_array().unwrap();
        assert_eq!(sessions.len(), 1, "快照含新会话");
        assert_eq!(sessions[0]["sessionId"], json!(sid));
        assert_eq!(sessions[0]["execution"], json!({ "status": "idle" }));
        assert_eq!(ev["session"], sessions[0].clone(), "upsert 与快照条目同形（完整摘要）");
    }

    // 事件信封字段完整（§6.1）+ 只达匹配过滤订阅者 + 不匹配过滤零投递
    #[tokio::test]
    async fn envelope_fields_and_filtered_delivery() {
        let (st, mut rx) = make_state("envelope");
        subscribe_list(&st, "alice", "v", 1, Some("D:\\A")).await;
        subscribe_list(&st, "bob", "v", 7, Some("D:\\B")).await;   // 同 viewKey 不同过滤
        subscribe_list(&st, "carl", "w", 2, Some("")).await;        // 无目录过滤

        let sid = new_session(&st, "D:\\A").await;
        // 只有 alice（Root D:\A）收到——bob 订 B、carl 订 NoRoot 均不匹配
        let ev = next_list_event(&st, &mut rx, "alice").await;
        assert_eq!(ev["viewKey"], json!("v"));
        assert_eq!(ev["subscriptionId"], json!(1));
        assert_eq!(ev["epoch"], json!(st.epoch));
        assert!(ev["listSeq"].as_u64().is_some(), "listSeq 数值");
        assert_eq!(ev["kind"], json!("upsert"));
        assert_eq!(ev["sessionId"], json!(sid));
        let session = ev["session"].as_object().expect("upsert 携完整摘要");
        for field in ["sessionId", "rootPath", "title", "state", "lastActiveAt",
                      "isSubagent", "execution"] {
            assert!(session.contains_key(field), "SessionSummary 缺 {field}: {session:?}");
        }
        assert_eq!(ev["session"]["rootPath"], json!("D:\\A"));
        assert_eq!(ev["session"]["execution"], json!({ "status": "idle" }));
        assert_no_list_event(&st, &mut rx).await; // bob / carl 零投递（过滤不匹配）

        // 无目录会话 → 仅 carl 收（经 meta 直建——session/new 空目录需 agent/list
        // 资格 RPC，此处只验投影投递口径；直插 idle 确认集模拟已解析会话，
        // touch 不触发懒加载嵌套 touch）
        st.meta.upsert(test_meta("", "sn"));
        st.exec_idle_confirmed.insert("sn".to_string(), ());
        touch_summary(&st, "sn", "created");
        let ev = next_list_event(&st, &mut rx, "carl").await;
        assert_eq!(ev["viewKey"], json!("w"));
        assert_eq!(ev["session"]["rootPath"], json!(""));
        assert_no_list_event(&st, &mut rx).await;
    }

    /// 泵单帧处理：回执出站 Request（agent/turn/status 按 status_reply，其余
    /// Ok(true)）；session/onListEvent 通知入缓存（其余通知即失败）
    async fn pump_frame(
        st: &Arc<State>,
        frame: Frame,
        status_reply: &Value,
        notifications: &mut Vec<Value>,
    ) {
        match Message::from_bytes(&frame.body).unwrap() {
            Message::Request(req) => {
                if let Some(id) = req.id.as_str() {
                    let reply = if req.method == "agent/turn/status" {
                        Ok(status_reply.clone())
                    } else {
                        Ok(json!(true))
                    };
                    let _ = st.rpc.reply_for_test(id, reply).await;
                }
            }
            Message::Notification(n) => {
                assert_eq!(n.method, "session/onListEvent", "泵只应见列表事件: {}", n.params);
                notifications.push(n.params);
            }
            _ => {}
        }
    }

    /// 应答泵：持有 rx 并发回执全部出站 Request（submit/delete 等在途 RPC 不
    /// 悬挂），缓存列表事件；stop 信号后排干余量帧，交还 (通知缓存, rx)
    /// ——供需要与 handle_request 并发应答的测试（submit/startup 链）使用。
    fn answering_pump(
        st: Arc<State>,
        rx: tokio::sync::mpsc::Receiver<Frame>,
        status_reply: Value,
    ) -> (tokio::sync::oneshot::Sender<()>,
          tokio::task::JoinHandle<(Vec<Value>, tokio::sync::mpsc::Receiver<Frame>)>) {
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            let mut rx = rx;
            let mut stop = stop_rx;
            let mut notifications: Vec<Value> = Vec::new();
            loop {
                tokio::select! {
                    _ = &mut stop => break,
                    maybe = rx.recv() => {
                        let Some(frame) = maybe else { break };
                        pump_frame(&st, frame, &status_reply, &mut notifications).await;
                    }
                }
            }
            // 停止分支与就绪帧的 select 随机选择可能漏帧——排干余量
            while let Ok(frame) = rx.try_recv() {
                pump_frame(&st, frame, &status_reply, &mut notifications).await;
            }
            (notifications, rx)
        });
        (stop_tx, handle)
    }

    // 变更入口全覆盖（§6.2）：new/rename/configure/submit/turn end/delete 全
    // 产生对应 upsert/remove；received 帧按 listSeq 严格升序；remove 无 session
    #[tokio::test]
    async fn change_entries_produce_ordered_upserts_and_remove() {
        let (st, rx) = make_state("entries");
        seed_from_meta(&st);
        subscribe_list(&st, "alice", "v", 1, None).await;
        // 应答泵：submit 的 mq/publish + agent/turn/start、delete 的
        // agent/turn/interrupt 等在途 RPC 都由泵并发回执
        let (stop_tx, pump) = answering_pump(st.clone(), rx, json!({ "status": "running" }));

        // new → created
        let sid = new_session(&st, "D:\\A").await;
        // rename → renamed
        facade::handle_request("session/rename", json!({ "sessionId": sid, "title": "新名" }),
            None, &st).await.unwrap();
        // configure（仅 model——不触发 posture 转发）→ updated
        facade::handle_request("session/configure", json!({ "sessionId": sid, "model": "mock/x" }),
            None, &st).await.unwrap();
        // submit → mark_busy(turnStarted) + lastActiveAt 变化(updated)
        let resp = facade::handle_request("session/submit", json!({
            "sessionId": sid, "text": "你好",
        }), None, &st).await.unwrap();
        let turn_id = resp["turnId"].as_str().unwrap().to_string();
        // turn/end → mark_idle(turnEnd) + lastActiveAt 变化(updated)
        facade::handle_request("session/turn/end", json!({
            "sessionId": sid, "turnId": turn_id, "status": "completed", "stopReason": "end_turn",
        }), None, &st).await.unwrap();
        // delete → remove（detail deleted 无订阅者零帧；agent/turn/interrupt 泵回执）
        facade::handle_request("session/delete", json!({ "sessionId": sid }),
            None, &st).await.unwrap();

        stop_tx.send(()).expect("泵停止信号");
        let (mut events, mut rx) = pump.await.unwrap();
        // drain 任务转发是异步的——泵停止时末尾事件可能仍在途，补齐至 8 条
        while events.len() < 8 {
            events.push(next_list_event(&st, &mut rx, "alice").await);
        }
        let seqs: Vec<u64> = events.iter().map(|e| e["listSeq"].as_u64().unwrap()).collect();
        assert!(seqs.windows(2).all(|w| w[0] < w[1]), "listSeq 严格升序: {seqs:?}");
        let krs: Vec<(String, String)> = events.iter().map(|e| (
            e["kind"].as_str().unwrap().to_string(),
            e["reason"].as_str().unwrap().to_string(),
        )).collect();
        assert_eq!(krs, vec![
            ("upsert".into(), "created".into()),
            ("upsert".into(), "renamed".into()),
            ("upsert".into(), "updated".into()),
            ("upsert".into(), "turnStarted".into()),
            ("upsert".into(), "updated".into()),
            ("upsert".into(), "turnEnd".into()),
            ("upsert".into(), "updated".into()),
            ("remove".into(), "deleted".into()),
        ]);
        // submit 置忙 → running 携 turnId；turn/end → idle
        assert_eq!(events[3]["session"]["execution"],
            json!({ "status": "running", "turnId": turn_id }));
        assert_eq!(events[5]["session"]["execution"], json!({ "status": "idle" }));
        // rename 摘要可见
        assert_eq!(events[1]["session"]["title"], json!("新名"));
        // remove 无 session 字段
        assert!(events[7].get("session").is_none(), "remove 不携带 session");

        // 删除后快照为空（投影已移除）
        let snap = facade::handle_request("session/list/snapshot", json!({
            "viewKey": "v", "subscriptionId": 1,
        }), Some("alice".into()), &st).await.unwrap();
        assert_eq!(snap["sessions"].as_array().unwrap().len(), 0);
        assert_no_list_event(&st, &mut rx).await;
    }

    // approvals：槽校验 stale（无槽/旧 id/非客户端 source）+ 过滤三态 + 条目
    // 原形透传（mock guard——缺 rootPath 条目经 sessionId 反查 meta.root_path）
    #[tokio::test]
    async fn approvals_slot_validation_and_three_state_filter() {
        let (st, rx) = make_state("approvals");
        // sx 会话缺 rootPath 的审批条目反查用
        st.meta.upsert(test_meta("D:\\A", "sx"));
        seed_from_meta(&st);
        subscribe_list(&st, "alice", "v", 5, Some("D:\\A")).await; // Root(A)
        subscribe_list(&st, "bob", "v", 1, None).await;            // All
        subscribe_list(&st, "carl", "v", 1, Some("")).await;       // NoRoot

        // 槽校验：viewKey 无槽 / 旧 id / 非 client source → -32120（current 内嵌）
        for (params, source) in [
            (json!({ "viewKey": "nope", "subscriptionId": 5 }), Some("alice".to_string())),
            (json!({ "viewKey": "v", "subscriptionId": 4 }), Some("alice".to_string())),
            (json!({ "viewKey": "v", "subscriptionId": 5 }), None),
        ] {
            let err = facade::handle_request("session/list/approvals", params, source, &st)
                .await.unwrap_err();
            assert_eq!(err.code(), -32120, "槽校验: {err:?}");
        }
        let err = facade::handle_request("session/list/approvals", json!({
            "viewKey": "v", "subscriptionId": 4,
        }), Some("alice".into()), &st).await.unwrap_err();
        assert_eq!(err.to_string(), "stale subscription: current=5");

        // guard mock：循环应答 guard/listPending 全量四条（A / B / 无目录 /
        // 缺 rootPath → 反查 sx 的 D:\A）；其余出站 Request 回执 Ok
        let st2 = st.clone();
        let guard = tokio::spawn(async move {
            let mut rx = rx;
            while let Some(frame) = rx.recv().await {
                let Ok(Message::Request(req)) = Message::from_bytes(&frame.body) else { continue };
                let Some(id) = req.id.as_str() else { continue };
                let reply = if req.method == "guard/listPending" {
                    Ok(json!({ "items": [
                        { "approvalId": "a1", "sessionId": "s1", "rootPath": "D:\\A",
                          "tool": "bash", "risk": "high", "argsSummary": { "cmd": "ls" } },
                        { "approvalId": "b1", "sessionId": "s2", "rootPath": "D:\\B",
                          "tool": "bash", "risk": "high", "argsSummary": { "cmd": "ls" } },
                        { "approvalId": "n1", "sessionId": "s3", "rootPath": "",
                          "tool": "bash", "risk": "high", "argsSummary": { "cmd": "ls" } },
                        { "approvalId": "a2", "sessionId": "sx",
                          "tool": "read", "risk": "low", "argsSummary": {} },
                    ]}))
                } else {
                    Ok(json!(true))
                };
                let _ = st2.rpc.reply_for_test(id, reply).await;
            }
        });

        let ids_of = |v: &Value| -> Vec<String> {
            v["pending"].as_array().unwrap().iter()
                .map(|i| i["approvalId"].as_str().unwrap().to_string()).collect()
        };
        // Root(D:\A)：条目自身 rootPath 命中 a1 + 缺 rootPath 反查 sx→A 命中 a2
        let r = facade::handle_request("session/list/approvals", json!({
            "viewKey": "v", "subscriptionId": 5,
        }), Some("alice".into()), &st).await.unwrap();
        assert_eq!(ids_of(&r), ["a1", "a2"]);
        // 条目原形透传（字段完整）
        assert_eq!(r["pending"][0]["tool"], json!("bash"));
        assert_eq!(r["pending"][0]["argsSummary"]["cmd"], json!("ls"));
        assert_eq!(r["pending"][1]["sessionId"], json!("sx"), "反查条目原样保留 sessionId");
        // All：全部四条（顺序=guard 返回条目原序——条目原形透传）
        let r = facade::handle_request("session/list/approvals", json!({
            "viewKey": "v", "subscriptionId": 1,
        }), Some("bob".into()), &st).await.unwrap();
        assert_eq!(ids_of(&r), ["a1", "b1", "n1", "a2"]);
        // NoRoot：仅无目录条目
        let r = facade::handle_request("session/list/approvals", json!({
            "viewKey": "v", "subscriptionId": 1,
        }), Some("carl".into()), &st).await.unwrap();
        assert_eq!(ids_of(&r), ["n1"]);

        guard.abort();
    }

    // snapshot RPC 槽校验：无槽 current=0 / 旧 id stale / 当前 id 通过 / viewKey
    // 形态非法 InvalidConfig
    #[tokio::test]
    async fn snapshot_rpc_validates_slot() {
        let (st, _rx) = make_state("snap-valid");
        seed_from_meta(&st);
        subscribe_list(&st, "alice", "v", 3, None).await;

        let err = facade::handle_request("session/list/snapshot", json!({
            "viewKey": "v", "subscriptionId": 2,
        }), Some("alice".into()), &st).await.unwrap_err();
        assert_eq!(err.code(), -32120);
        assert_eq!(err.to_string(), "stale subscription: current=3");

        let err = facade::handle_request("session/list/snapshot", json!({
            "viewKey": "v", "subscriptionId": 3,
        }), Some("dave".into()), &st).await.unwrap_err();
        assert_eq!(err.to_string(), "stale subscription: current=0");

        for bad in [json!({ "subscriptionId": 3 }), json!({ "viewKey": "", "subscriptionId": 3 })] {
            let err = facade::handle_request("session/list/snapshot", bad,
                Some("alice".into()), &st).await.unwrap_err();
            assert_eq!(err.code(), -32112);
        }

        // 当前 id → 通过并回显槽与 epoch
        let r = facade::handle_request("session/list/snapshot", json!({
            "viewKey": "v", "subscriptionId": 3,
        }), Some("alice".into()), &st).await.unwrap();
        assert_eq!(r["viewKey"], json!("v"));
        assert_eq!(r["subscriptionId"], json!(3));
        assert_eq!(r["epoch"], json!(st.epoch));
        assert_eq!(r["snapshotSeq"], json!(0));
        assert_eq!(r["sessions"].as_array().unwrap().len(), 0);

        // 退订后旧句柄读取 → stale（current=0）
        facade::handle_request("session/list/unsubscribe", json!({
            "viewKey": "v", "subscriptionId": 3,
        }), Some("alice".into()), &st).await.unwrap();
        let err = facade::handle_request("session/list/snapshot", json!({
            "viewKey": "v", "subscriptionId": 3,
        }), Some("alice".into()), &st).await.unwrap_err();
        assert_eq!(err.to_string(), "stale subscription: current=0");
    }

    // 启动种子：重启（重建 State + startup_reconcile）后 snapshot 含存量会话
    // 且 execution 正确（busy 自 trace 派生；seed 零事件零 seq）
    #[tokio::test]
    async fn restart_seed_contains_existing_sessions_with_derived_execution() {
        let tmp = tempfile::tempdir().unwrap();
        // 进程 A：s1 在跑（trace 尾 turnStart 无 turnEnd）；s2 已终态
        {
            let (tx, _rx) = tokio::sync::mpsc::channel(16);
            let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
            st.meta.upsert(test_meta("D:\\p", "s1"));
            st.ledger.append_trace("D:\\p", "s1",
                &json!({ "op": "turnStart", "turnId": "t1", "ts": 1 }));
            st.meta.upsert(test_meta("D:\\p", "s2"));
            st.ledger.append_trace("D:\\p", "s2",
                &json!({ "op": "turnStart", "turnId": "t1", "ts": 1 }));
            st.ledger.append_trace("D:\\p", "s2",
                &json!({ "op": "turnEnd", "turnId": "t1", "status": "completed", "ts": 2 }));
        } // drop：模拟进程退出（meta/账本落盘；订阅仅内存不持久）

        // 进程 B：重建 State（同 data_dir——重启形态）→ startup：**同步种子**
        // （build_exec_projection 派生 busy/idle → seed 填 summaries，服务前
        // 完成——快照就绪闸）→ 异步对账探测 s1 running 保持（泵应答探测 RPC）
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let st = Arc::new(State::new(tx, tmp.path().to_path_buf()));
        start_drain(&st);
        assert!(st.meta.get("s1").is_some(), "存量 meta 读回");
        facade::startup_seed(&st);
        let (stop_tx, pump) = answering_pump(st.clone(), rx, json!({ "status": "running" }));
        facade::startup_reconcile(&st).await;
        stop_tx.send(()).expect("泵停止信号");
        let (notifications, mut rx) = pump.await.unwrap();

        subscribe_list(&st, "alice", "v", 1, None).await;
        let snap = facade::handle_request("session/list/snapshot", json!({
            "viewKey": "v", "subscriptionId": 1,
        }), Some("alice".into()), &st).await.unwrap();
        let sessions = snap["sessions"].as_array().unwrap();
        assert_eq!(sorted_ids(sessions), vec!["s1", "s2"], "种子含全部存量会话");
        let by = |sid: &str| sessions.iter()
            .find(|s| s["sessionId"] == json!(sid)).unwrap().clone();
        assert_eq!(by("s1")["execution"], json!({ "status": "running", "turnId": "t1" }),
            "在跑会话 busy 自 trace 派生");
        assert_eq!(by("s2")["execution"], json!({ "status": "idle" }));
        // 启动阶段（订阅建立前）零事件——seed 不发事件；running 对账不迁移
        assert!(notifications.is_empty(), "种子零事件: {notifications:?}");
        assert_no_list_event(&st, &mut rx).await;
    }
}
