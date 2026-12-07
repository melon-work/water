// ── todo_write / todo_read 执行体（批2 能力路线图：AI 自我任务清单，ZCode TodoWrite 对位）──
// 定义数据在 contributes/tools/todo_{write,read}.json（静态贡献通道入 #water-tools
// 注册表）；water-tools chain 按 source "#water-agent" 统一回调 task/executeTool，
// task_exec.rs 按工具名分发到本模块。会话态内存存储（sessionId → 全量清单，
// 全量覆写语义），变更经 water/onSessionEvent kind=todos 推送前端 TodoBar；
// 重启不持久化（ZCode 会话态 todo 同语义）。

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::State;

/// 清单项（wire camelCase；status/priority 可缺省——pending/medium）
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TodoItem {
    pub content: String,
    /// pending | in_progress | completed
    pub status: String,
    /// high | medium | low
    pub priority: String,
}

/// 单项解析校验（拒绝消息面向模型，给修正方向）
fn parse_item(idx: usize, v: &Value) -> Result<TodoItem, String> {
    let content = v["content"].as_str().unwrap_or("").trim().to_string();
    if content.is_empty() {
        return Err(format!("items[{idx}].content 不能为空。"));
    }
    if content.chars().count() > 200 {
        return Err(format!("items[{idx}].content 过长（≤200 字符）——任务项应是一句话。"));
    }
    let status = v["status"].as_str().unwrap_or("pending").to_string();
    if !matches!(status.as_str(), "pending" | "in_progress" | "completed") {
        return Err(format!("items[{idx}].status '{status}' 未知（pending/in_progress/completed）。"));
    }
    let priority = v["priority"].as_str().unwrap_or("medium").to_string();
    if !matches!(priority.as_str(), "high" | "medium" | "low") {
        return Err(format!("items[{idx}].priority '{priority}' 未知（high/medium/low）。"));
    }
    Ok(TodoItem { content, status, priority })
}

/// 全量校验（纯函数）：非空 ≤50 项 + 至多一项 in_progress（同一时刻聚焦一步）
fn normalize_items(raw: &[Value]) -> Result<Vec<TodoItem>, String> {
    if raw.len() > 50 {
        return Err(format!("items 过多（{}，≤50）——任务清单应聚焦当前任务的主要步骤。", raw.len()));
    }
    let mut items = Vec::with_capacity(raw.len());
    for (idx, v) in raw.iter().enumerate() {
        items.push(parse_item(idx, v)?);
    }
    let in_prog = items.iter().filter(|i| i.status == "in_progress").count();
    if in_prog > 1 {
        return Err(format!("同时有 {in_prog} 项 in_progress——同一时刻至多一项进行中。"));
    }
    Ok(items)
}

/// AI 侧文本形态（todo_read 回喂）：`- [ ]/[~]/[x] content（priority）`
fn item_line(it: &TodoItem) -> String {
    let mark = match it.status.as_str() {
        "completed" => "[x]",
        "in_progress" => "[~]",
        _ => "[ ]",
    };
    format!("- {mark} {}（{}）", it.content, it.priority)
}

fn summary_line(items: &[TodoItem]) -> String {
    let done = items.iter().filter(|i| i.status == "completed").count();
    let in_prog = items.iter().filter(|i| i.status == "in_progress").count();
    format!("任务清单已更新：{} 项（{} 进行中 / {} 已完成）", items.len(), in_prog, done)
}

pub async fn execute(state: &std::sync::Arc<State>, params: Value) -> Value {
    let name = params["name"].as_str().unwrap_or("");
    let session_id = params["sessionId"].as_str().unwrap_or("").to_string();
    if session_id.is_empty() {
        return err_content("todo 工具缺少 sessionId（链透传异常）。");
    }
    match name {
        "todo_write" => {
            let raw = params["args"]["items"].as_array().cloned().unwrap_or_default();
            // 显式空数组 = 清空清单（任务全部收尾后模型主动清）
            let items = if raw.is_empty() {
                Vec::new()
            } else {
                match normalize_items(&raw) {
                    Ok(v) => v,
                    Err(e) => return err_content(&e),
                }
            };
            state.todos.insert(session_id.clone(), items.clone());
            notify(&state, &session_id, &items).await;
            let content = if items.is_empty() {
                "任务清单已清空。".to_string()
            } else {
                summary_line(&items)
            };
            json!({ "content": content, "isError": false, "summary": format!("todo {} 项", items.len()) })
        }
        "todo_read" => {
            let items = state.todos.get(&session_id).map(|r| r.value().clone()).unwrap_or_default();
            let content = if items.is_empty() {
                "（当前会话无任务清单——todo_write 可建立。）".to_string()
            } else {
                format!("当前任务清单：\n{}", items.iter().map(item_line).collect::<Vec<_>>().join("\n"))
            };
            json!({ "content": content, "isError": false, "summary": format!("todo {} 项", items.len()) })
        }
        other => err_content(&format!("todo 执行体不服务工具 '{other}'。")),
    }
}

/// 前端推送（TodoBar 数据源）：全量清单快照。未公开的设计文档 §7 经 session/publish 按会话
/// 路由——顺带修复存量缺陷：原走 workspace notifyProject 按 rootPath 投递，
/// 无目录会话的 todos 通知被静默丢弃；按会话路由后详情订阅者有无目录均可达
async fn notify(state: &std::sync::Arc<State>, session_id: &str, items: &[TodoItem]) {
    crate::notify::publish_session_event(state, session_id, json!({
        "sessionId": session_id, "kind": "todos", "todos": items,
    })).await;
}

fn err_content(msg: &str) -> Value {
    json!({ "content": msg, "isError": true, "summary": "error" })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(content: &str, status: &str) -> Value {
        json!({ "content": content, "status": status })
    }

    #[test]
    fn parse_item_defaults_and_rejects() {
        // 缺省：status=pending / priority=medium
        let it = parse_item(0, &json!({ "content": "修复登录" })).unwrap();
        assert_eq!(it.status, "pending");
        assert_eq!(it.priority, "medium");
        // 显式值保留
        let it2 = parse_item(1, &json!({ "content": "重构", "status": "in_progress", "priority": "high" })).unwrap();
        assert_eq!((it2.status.as_str(), it2.priority.as_str()), ("in_progress", "high"));
        // 拒绝族：空 content / 未知枚举 / 超长
        assert!(parse_item(0, &json!({ "content": "  " })).is_err());
        assert!(parse_item(2, &json!({ "content": "x", "status": "done" })).is_err());
        assert!(parse_item(3, &json!({ "content": "x", "priority": "urgent" })).is_err());
        assert!(parse_item(4, &json!({ "content": "x".repeat(201) })).is_err());
    }

    #[test]
    fn normalize_caps_and_single_in_progress() {
        let raw: Vec<Value> = (0..51).map(|i| item(&format!("t{i}"), "pending")).collect();
        assert!(normalize_items(&raw).is_err(), "≤50 项上限");
        let two_prog = vec![item("a", "in_progress"), item("b", "in_progress")];
        let err = normalize_items(&two_prog).unwrap_err();
        assert!(err.contains("至多一项"), "约束消息引导：{err}");
        let ok = normalize_items(&vec![item("a", "in_progress"), item("b", "pending")]).unwrap();
        assert_eq!(ok.len(), 2);
    }

    #[test]
    fn line_and_summary_formats() {
        let items = vec![
            TodoItem { content: "摸底".into(), status: "completed".into(), priority: "high".into() },
            TodoItem { content: "实现".into(), status: "in_progress".into(), priority: "medium".into() },
            TodoItem { content: "验证".into(), status: "pending".into(), priority: "low".into() },
        ];
        let lines: Vec<String> = items.iter().map(item_line).collect();
        assert!(lines[0].starts_with("- [x] 摸底（high）"));
        assert!(lines[1].starts_with("- [~] 实现（medium）"));
        assert!(lines[2].starts_with("- [ ] 验证（low）"));
        assert_eq!(summary_line(&items), "任务清单已更新：3 项（1 进行中 / 1 已完成）");
    }

    fn make_state_with_rx()
        -> (std::sync::Arc<State>, tokio::sync::mpsc::Receiver<melon_protocol::Frame>) {
        let (tx, rx) = tokio::sync::mpsc::channel(16);
        let st = std::sync::Arc::new(State {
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

    /// 未公开的设计文档 §7 收口：todo_write 变更经 session/publish（Notification → #water-session，
    /// 按会话路由）；无目录会话（无 rootPath）同样送达——存量缺陷修复锚点：原经
    /// workspace notifyProject 按 rootPath 投递，无目录会话通知被静默丢弃
    #[tokio::test]
    async fn todo_write_publishes_session_event_for_rooted_and_rootless_sessions() {
        for rooted in [true, false] {
            let (st, mut rx) = make_state_with_rx();
            let mut params = json!({
                "name": "todo_write", "sessionId": "s1",
                "args": { "items": [ item("修复登录", "in_progress") ] },
            });
            if rooted {
                params["rootPath"] = json!("D:/proj");
            }
            let r = execute(&st, params).await;
            assert!(!r["isError"].as_bool().unwrap(), "rooted={rooted}");

            let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
                .await.expect("等 todos publish 超时").expect("通道关闭");
            assert_eq!(frame.header.target.as_deref(), Some("#water-session"), "rooted={rooted}");
            let melon_protocol::Message::Notification(n) =
                melon_protocol::Message::from_bytes(&frame.body).unwrap()
                else { panic!("应是 Notification") };
            assert_eq!(n.method, "session/publish", "rooted={rooted}");
            assert_eq!(n.params["routeSessionId"], "s1", "按会话路由（非 rootPath）");
            assert_eq!(n.params["method"], "water/onSessionEvent");
            assert_eq!(n.params["params"], json!({
                "sessionId": "s1", "kind": "todos",
                "todos": [{ "content": "修复登录", "status": "in_progress", "priority": "medium" }],
            }), "载荷原样（全量清单快照）");
            // 唯一出站帧——无 workspace 项目级直发旁路
            assert!(rx.try_recv().is_err(), "rooted={rooted}：不应有第二帧");
            // 清单已入会话态
            assert_eq!(st.todos.get("s1").map(|r| r.value().len()), Some(1));
        }
    }

    /// todo_read 不推送（只读回喂）；todo_write 显式空数组清空也照发全量快照
    #[tokio::test]
    async fn todo_read_no_push_and_clear_still_publishes() {
        let (st, mut rx) = make_state_with_rx();
        execute(&st, json!({
            "name": "todo_read", "sessionId": "s1", "rootPath": "D:/p", "args": {},
        })).await;
        assert!(rx.try_recv().is_err(), "todo_read 不产生出站帧");

        execute(&st, json!({
            "name": "todo_write", "sessionId": "s1",
            "args": { "items": [] },
        })).await;
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await.expect("等清空 publish 超时").expect("通道关闭");
        assert_eq!(frame.header.target.as_deref(), Some("#water-session"));
        let melon_protocol::Message::Notification(n) =
            melon_protocol::Message::from_bytes(&frame.body).unwrap()
            else { panic!("应是 Notification") };
        assert_eq!(n.method, "session/publish");
        assert_eq!(n.params["routeSessionId"], "s1");
        assert_eq!(n.params["params"]["kind"], "todos");
        assert_eq!(n.params["params"]["todos"], json!([]), "清空 = 空清单快照");
    }
}
