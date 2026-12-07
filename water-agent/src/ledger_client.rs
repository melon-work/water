// ── 账本客户端：agent → #water-session 受控读写（SP1 拆分后账本唯一权威在 session）──
// 写路径单一（决策 11）：本模块是 agent 侧全部账本访问的收口；
// seq 由 session 分配（entries 不携 seq）；"先落盘后发通知"不变量由调用方保持。

use std::sync::Arc;

use serde_json::{json, Value};

use crate::protocol::MessageLine;
use crate::rpc::call_plugin_rpc;
use crate::State;

const SESSION: &str = "#water-session";

/// 受控写入：一批消息行 + 执行轨事件（单 RPC 原子提交；assistant 行 turn 归属由 session 校验）
pub async fn append(
    state: &Arc<State>,
    sid: &str,
    messages: &[MessageLine],
    traces: &[Value],
) -> Result<Value, String> {
    let mut entries = Vec::with_capacity(messages.len() + traces.len());
    for m in messages {
        entries.push(json!({ "rail": "message", "line": m }));
    }
    for t in traces {
        entries.push(json!({ "rail": "trace", "event": t }));
    }
    if entries.is_empty() {
        return Ok(json!({ "fromSeq": 0, "toSeq": 0 }));
    }
    call_plugin_rpc(
        state,
        SESSION,
        "session/append",
        json!({ "sessionId": sid, "entries": entries }),
        15,
    )
    .await
}

/// 后台完成注入专用：消息 entry 带内部 bashJobId 关联键（不写入消息行本身）。
/// session 在 bashJobInjected 已存在但响应丢失时，可同时过滤 trace 与对应 user 行。
pub async fn append_background_injections(
    state: &Arc<State>,
    sid: &str,
    messages: &[(String, MessageLine)],
    traces: &[Value],
) -> Result<Value, String> {
    let mut entries = Vec::with_capacity(messages.len() + traces.len());
    for (job_id, message) in messages {
        entries.push(json!({
            "rail": "message", "line": message, "bashJobId": job_id,
        }));
    }
    for trace in traces {
        entries.push(json!({ "rail": "trace", "event": trace }));
    }
    if entries.is_empty() {
        return Ok(json!({ "fromSeq": 0, "toSeq": 0 }));
    }
    call_plugin_rpc(
        state,
        SESSION,
        "session/append",
        json!({ "sessionId": sid, "entries": entries }),
        15,
    )
    .await
}

/// 全量消息轨读取（上下文组装 / 末条 assistant 提取）。
/// 重放为类型往返（jsonl → MessageLine）：ToolResult.images 随类型面自然投影
///（usecomputer P0——账本行带图读回不丢，llm 消息投影在 #water-context 侧）。
pub async fn get_messages(state: &Arc<State>, sid: &str) -> Vec<MessageLine> {
    let Ok(v) = call_plugin_rpc(
        state,
        SESSION,
        "session/getEntries",
        json!({ "sessionId": sid, "fromSeq": 1, "limit": 1_000_000_000 }),
        30,
    )
    .await
    else {
        tracing::warn!("账本读取失败（session/getEntries {sid}）——按空历史降级");
        return Vec::new();
    };
    v["entries"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|e| {
                    let mut line = e.clone();
                    line.as_object_mut().map(|o| o.remove("seq")); // seq 为读侧注入，非行格式
                    serde_json::from_value::<MessageLine>(line).ok()
                })
                .collect()
        })
        .unwrap_or_default()
}

/// 全量执行轨读取（compaction 摘要 / FileOperations 提取）
pub async fn get_trace(state: &Arc<State>, sid: &str) -> Vec<Value> {
    let Ok(v) = call_plugin_rpc(
        state,
        SESSION,
        "session/getEntries",
        json!({ "sessionId": sid, "rail": "trace" }),
        30,
    )
    .await
    else {
        tracing::warn!("执行轨读取失败（session/getEntries trace {sid}）——按空降级");
        return Vec::new();
    };
    v["entries"].as_array().cloned().unwrap_or_default()
}

/// 执行轨按 op 过滤读取（session 侧 kinds 过滤——对账只拉目标 op，不全量搬运执行轨）。
/// 失败返回 Err（区别于 get_trace 的按空降级：对账方不能把「读不到」当「无记录」）
pub async fn get_trace_ops(
    state: &Arc<State>,
    sid: &str,
    ops: &[&str],
) -> Result<Vec<Value>, String> {
    let v = call_plugin_rpc(
        state,
        SESSION,
        "session/getEntries",
        json!({ "sessionId": sid, "rail": "trace", "kinds": ops }),
        30,
    )
    .await?;
    Ok(v["entries"].as_array().cloned().unwrap_or_default())
}

/// 子代理会话创建（isSubagent + parentId 显式；插件间 rootPath 必传——评审 C2）。
/// posture 必传：water-tools 执行链查档制（M4 拍板 #5）只认 #water-session 档位，
/// 不传则档上默认 Agent——fullAccess 主会话的子代理照样出审批卡，300s 空转
/// （2026-11-05 实锤：subagent 内存态继承 parent.posture 但断在持久档）。
/// model / additionalRoots 随档（内部计划 M1）：此前档上是全局默认模型、
/// 附加目录为空——仅凭 session 侧记录还原不了子代理实际用的模型与可访问目录。
/// agentTarget 不随档：session/new 对无目录会话有「仅限对话型 agent」闸门
/// （is_workspace_free_agent），带 water-agent:<name> 会让无目录父会话派生不出
/// 项目型子代理；且 valid_agent_target 两段式无法表示项目域定义。子代理跑的是
/// 哪份定义以父会话执行轨 subagentSpawn op 的 kind 为准
#[allow(clippy::too_many_arguments)]
pub async fn new_subagent_session(
    state: &Arc<State>,
    root: &str,
    parent_id: &str,
    title: &str,
    posture: &crate::protocol::Posture,
    model: &str,
    additional_roots: &[String],
) -> Result<String, String> {
    let v = call_plugin_rpc(
        state,
        SESSION,
        "session/new",
        subagent_new_params(root, parent_id, title, posture, model, additional_roots),
        10,
    )
    .await?;
    v["sessionId"]
        .as_str()
        .map(String::from)
        .ok_or_else(|| "session/new 未返回 sessionId".to_string())
}

/// 子代理 session/new 载荷（纯函数供回归测试）
fn subagent_new_params(
    root: &str,
    parent_id: &str,
    title: &str,
    posture: &crate::protocol::Posture,
    model: &str,
    additional_roots: &[String],
) -> Value {
    json!({
        "rootPath": root, "isSubagent": true, "parentId": parent_id, "title": title,
        "posture": posture, "model": model, "additionalRoots": additional_roots,
    })
}

/// 子代理 fork 派生（内部计划 M2）：经 session/fork 从父会话派生快照子会话——
/// 只复制父会话**已完成** turn 的消息轨（排除在途 turn），连带继承可继承的压缩边界记录，
/// 复制时保证工具调用配对。根/附加目录/姿态继承父会话在 session 侧的真实 meta（不经
/// 调用方转述）；agentTarget 显式传 #water-agent，与 session/new 建的子会话同口径。
/// 返回 (子会话 id, 快照边界 turn id——复制进来的最后一个 turn；None = 无历史被复制)
pub async fn fork_subagent_session(
    state: &Arc<State>,
    parent_id: &str,
    title: &str,
    model: &str,
) -> Result<(String, Option<String>), String> {
    // 逐行复制整条消息轨（session 侧 fork 逐行追加），长会话给足余量
    let v = call_plugin_rpc(
        state,
        SESSION,
        "session/fork",
        fork_subagent_params(parent_id, title, model),
        30,
    )
    .await?;
    let sid = v["newSessionId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(String::from)
        .ok_or_else(|| "session/fork 未返回 newSessionId".to_string())?;
    let source_turn = v["sourceTurnId"].as_str().filter(|s| !s.is_empty()).map(String::from);
    Ok((sid, source_turn))
}

/// 子代理 session/fork 载荷（纯函数供回归测试）
fn fork_subagent_params(parent_id: &str, title: &str, model: &str) -> Value {
    json!({
        "sessionId": parent_id, "isSubagent": true, "title": title, "model": model,
        "agentTarget": "#water-agent",
        "excludeActiveTurn": true, "copyCompactionBoundary": true,
    })
}

/// 会话 meta 读取（session/get → {session, lastSeq}）。三态：
/// Ok(Some(meta))=在档；Ok(None)=会话不存在（-32110）；Err=其它失败（读不到≠不存在，
/// 调用方不得当成不存在）
pub async fn get_session_meta(state: &Arc<State>, sid: &str) -> Result<Option<Value>, String> {
    match call_plugin_rpc(state, SESSION, "session/get", json!({ "sessionId": sid }), 10).await {
        Ok(v) => Ok(v.get("session").cloned()),
        Err(e) if e.starts_with("-32110") => Ok(None),
        Err(e) => Err(e),
    }
}

/// 会话 meta 中的附加目录（缺省/非数组 → 空）
pub fn additional_roots_of(meta: &Value) -> Vec<String> {
    meta["additionalRoots"]
        .as_array()
        .map(|a| a.iter().filter_map(|v| v.as_str().map(String::from)).collect())
        .unwrap_or_default()
}

/// 子会话首条消息文本（消息轨 seq=1 那一行；分页读一行，不搬运整条轨）。
/// 续作据此判别建档年代（M1 起首行带父会话指针）。读不到/空轨/首行非 user → None
pub async fn first_message_text(state: &Arc<State>, sid: &str) -> Option<String> {
    let v = call_plugin_rpc(
        state,
        SESSION,
        "session/getEntries",
        json!({ "sessionId": sid, "fromSeq": 1, "limit": 1 }),
        10,
    )
    .await
    .ok()?;
    v["entries"].as_array()?.first()?["text"].as_str().map(String::from)
}

/// 上下文投影存档（方案 C' 内部计划）：build 完成后把**实际发进 llm/chat 的
/// 终值投影**（含 vision 降级与 persona 覆盖后的形态）转发 #water-session 落投影轨
/// （data/water/projections/<sid>/<buildId>.json，条目内容寻址去重）。纯搬运——
/// agent 不加工；best-effort（失败仅告警不阻塞 turn，设计稿验收 3）。
pub async fn save_projection(
    state: &Arc<State>,
    sid: &str,
    build_id: &str,
    turn_id: &str,
    system: &str,
    messages: &[crate::protocol::Message],
) -> Result<Value, String> {
    call_plugin_rpc(
        state,
        SESSION,
        "session/saveProjection",
        projection_payload(sid, build_id, turn_id, system, messages),
        30,
    )
    .await
}

/// 存档载荷（纯函数供回归测试）：messages 走 serde camelCase wire 形态——
/// session 侧原样存 Value，读出即写入（字节透明）
fn projection_payload(
    sid: &str,
    build_id: &str,
    turn_id: &str,
    system: &str,
    messages: &[crate::protocol::Message],
) -> Value {
    json!({
        "sessionId": sid, "buildId": build_id, "turnId": turn_id,
        "system": system,
        "messages": serde_json::to_value(messages).unwrap_or_else(|_| json!([])),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{ContentBlock, Message, Posture, Role};

    #[test]
    fn projection_payload_wire_format() {
        // 方案 C'：终值投影存档载荷——messages 为 camelCase wire 形态（role/content 块
        // type 标签），session 侧按 Value 原样存读（写入什么读出什么）
        let msgs = vec![Message {
            role: Role::User,
            content: vec![ContentBlock::ToolResult {
                tool_use_id: "tu1".into(),
                content: "done".into(),
                images: vec![],
                is_error: false,
                metadata: Default::default(),
            }],
        }];
        let v = projection_payload("s1", "wb-1", "t1", "SYS", &msgs);
        assert_eq!(v["sessionId"], "s1");
        assert_eq!(v["buildId"], "wb-1");
        assert_eq!(v["turnId"], "t1");
        assert_eq!(v["system"], "SYS");
        assert_eq!(v["messages"][0]["role"], "user");
        assert_eq!(v["messages"][0]["content"][0]["type"], "toolResult");
        assert_eq!(
            v["messages"][0]["content"][0]["toolUseId"], "tu1",
            "camelCase 字段名"
        );
    }

    #[test]
    fn subagent_new_params_carries_posture_model_and_roots() {
        // posture 随档传入（查档制）：四姿态 wire 值与 #water-session serde（camelCase）对齐；
        // model/additionalRoots 随档（M1）；agentTarget 不随档（无目录闸门+两段式格式）
        for (p, wire) in [
            (Posture::Ask, "ask"),
            (Posture::Agent, "agent"),
            (Posture::EditAll, "editAll"),
            (Posture::FullAccess, "fullAccess"),
        ] {
            let roots = vec!["E:/docs".to_string()];
            let v = subagent_new_params("D:/p", "parent-1", "t", &p, "mock/m", &roots);
            assert_eq!(v["posture"], json!(wire), "{wire} wire 不匹配");
            assert_eq!(v["isSubagent"], true);
            assert_eq!(v["parentId"], "parent-1");
            assert_eq!(v["model"], "mock/m");
            assert_eq!(v["additionalRoots"], json!(["E:/docs"]));
            assert!(v.get("agentTarget").is_none(), "agentTarget 不随档");
        }
        // 无附加目录：显式空数组
        assert_eq!(subagent_new_params("D:/p", "p", "t", &Posture::Ask, "m", &[])["additionalRoots"], json!([]));
    }

    /// M2 子代理 fork 载荷：排除在途 turn + 继承压缩边界 + 子会话形态；agentTarget 显式
    /// #water-agent（与 session/new 建的子会话同口径）；根/附加目录/姿态不传（继承源会话）
    #[test]
    fn fork_subagent_params_shape() {
        let v = fork_subagent_params("parent-1", "general-purpose: 实现方案", "mock/child");
        assert_eq!(v, json!({
            "sessionId": "parent-1", "isSubagent": true,
            "title": "general-purpose: 实现方案", "model": "mock/child",
            "agentTarget": "#water-agent",
            "excludeActiveTurn": true, "copyCompactionBoundary": true,
        }));
    }

    /// 拦截一条发往 #water-session 的同步 RPC 并回执，返回 (method, params)
    async fn reply_session_rpc(
        st: &Arc<State>,
        rx: &mut tokio::sync::mpsc::Receiver<melon_protocol::Frame>,
        reply: Result<Value, String>,
    ) -> (String, Value) {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await.expect("等 session RPC 超时").expect("通道关闭");
        assert_eq!(frame.header.target.as_deref(), Some("#water-session"));
        let melon_protocol::Message::Request(req) = melon_protocol::Message::from_bytes(&frame.body).unwrap()
            else { panic!("应是 Request") };
        let id = req.id.as_str().expect("RPC id 应为字符串").to_string();
        assert!(st.rpc.reply_for_test(&id, reply).await, "应有待回执的调用");
        (req.method.clone(), req.params.clone())
    }

    fn rpc_state() -> (Arc<State>, tokio::sync::mpsc::Receiver<melon_protocol::Frame>) {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        (Arc::new(State {
            agents: dashmap::DashMap::new(),
            rpc: crate::rpc::new_rpc(tx.clone()),
            tx,
            llm_streams: dashmap::DashMap::new(),
            tool_calls: dashmap::DashMap::new(),
            pending_writes: dashmap::DashMap::new(),
            builds: dashmap::DashMap::new(),
            sessions: dashmap::DashMap::new(),
            task_routes: dashmap::DashMap::new(),
            task_cancels: dashmap::DashMap::new(),
            session_dirs: dashmap::DashMap::new(),
            turns: dashmap::DashMap::new(),
            turns_by_call: dashmap::DashMap::new(),
            todos: dashmap::DashMap::new(),
            background_tasks: dashmap::DashMap::new(),
            data_dir: std::env::temp_dir(),
        }), rx)
    }

    /// 会话 meta 读取三态：在档 → Some(session)；不存在（-32110）→ None；其它失败 → Err
    #[tokio::test]
    async fn get_session_meta_three_states() {
        let (st, mut rx) = rpc_state();
        let s2 = st.clone();
        let h = tokio::spawn(async move { get_session_meta(&s2, "s1").await });
        let (m, p) = reply_session_rpc(&st, &mut rx,
            Ok(json!({"session": {"sessionId": "s1", "additionalRoots": ["E:/docs"]}, "lastSeq": 4}))).await;
        assert_eq!(m, "session/get");
        assert_eq!(p, json!({"sessionId": "s1"}));
        assert_eq!(h.await.unwrap().unwrap().unwrap()["additionalRoots"], json!(["E:/docs"]));

        let s2 = st.clone();
        let h = tokio::spawn(async move { get_session_meta(&s2, "ghost").await });
        reply_session_rpc(&st, &mut rx, Err("-32110: session not found".to_string())).await;
        assert!(h.await.unwrap().unwrap().is_none(), "不存在不是错误");

        let s2 = st.clone();
        let h = tokio::spawn(async move { get_session_meta(&s2, "s1").await });
        reply_session_rpc(&st, &mut rx, Err("call timeout".to_string())).await;
        assert_eq!(h.await.unwrap().unwrap_err(), "call timeout", "读不到不得当成不存在");
    }

    #[test]
    fn additional_roots_of_tolerates_missing_and_malformed() {
        assert_eq!(additional_roots_of(&json!({"additionalRoots": ["E:/a", "F:/b"]})), vec!["E:/a", "F:/b"]);
        assert!(additional_roots_of(&json!({})).is_empty(), "session 侧空目录不出字段");
        assert!(additional_roots_of(&json!({"additionalRoots": "x"})).is_empty());
        assert_eq!(additional_roots_of(&json!({"additionalRoots": ["E:/a", 1, null]})), vec!["E:/a"]);
    }
}
