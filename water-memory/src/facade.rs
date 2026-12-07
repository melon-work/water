// ── #water-memory RPC 面：recall/write/update/list/delete + executeTool（tools 回调）──
// memory_save 工具经 tools/register 注入（source=memory，前缀规则强制 memory_ 前缀——
// 由单体期裸名 memory 更名，LLM 契约变更随 SP4 设计落盘）。
// 写入端优化（2026-10-12）：反面清单公共校验、memory/update、executeTool 失败 3 次暂停。

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use serde_json::{json, Value};

use crate::store::{MemoryStore, MemoryType};
use crate::State;

#[derive(Debug)]
pub enum MemoryError {
    Invalid(String),    // -32140 参数非法
    SaveFailed(String), // -32141 保存失败
    NotFound(String),   // -32142 条目不存在
    ToolFailed(String), // -32143 executeTool 失败
    Internal(String),   // -32149
}

impl MemoryError {
    pub fn code(&self) -> i64 {
        match self {
            MemoryError::Invalid(_) => -32140,
            MemoryError::SaveFailed(_) => -32141,
            MemoryError::NotFound(_) => -32142,
            MemoryError::ToolFailed(_) => -32143,
            MemoryError::Internal(_) => -32149,
        }
    }
}

impl std::fmt::Display for MemoryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MemoryError::Invalid(m) => write!(f, "invalid: {m}"),
            MemoryError::SaveFailed(m) => write!(f, "save failed: {m}"),
            MemoryError::NotFound(m) => write!(f, "not found: {m}"),
            MemoryError::ToolFailed(m) => write!(f, "tool failed: {m}"),
            MemoryError::Internal(m) => write!(f, "internal: {m}"),
        }
    }
}

// 批2：memory_save 定义数据迁 contributes/tools/memory_save.json（静态贡献通道）；
// 本文件只保留 memory/executeTool 执行回调

/// 写入端公共结构校验（memory/write、memory/update 与 executeTool 共用）。
/// 只拒绝 trim 后的空参数和会破坏单行 frontmatter 的标题，不判断内容价值或长度。
pub fn validate_memory_input(title: &str, content: &str) -> Result<(), MemoryError> {
    let title = title.trim();
    if title.is_empty() || content.trim().is_empty() {
        return Err(MemoryError::Invalid("title 与 content 均不能为空".into()));
    }
    if title.contains('\r') || title.contains('\n') {
        return Err(MemoryError::Invalid(
            "title 必须为单行，不能包含 CR/LF 换行符".into(),
        ));
    }
    Ok(())
}

// ── 失败 3 次暂停门（写入端护栏）：key=(sessionId, turnId)，空串兜底 ──
// 进程内存态（重启即清，可接受——护栏目标是防单进程内写入循环；turn 更换 key 即自动恢复）。
// 成功不清零：按"累计失败 3 次"口径，避免失败-成功-失败反复横跳绕过护栏。
static FAIL_GATE: OnceLock<Mutex<HashMap<(String, String), u32>>> = OnceLock::new();

fn fail_gate() -> &'static Mutex<HashMap<(String, String), u32>> {
    FAIL_GATE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn turn_write_paused(key: &(String, String)) -> bool {
    fail_gate()
        .lock()
        .unwrap()
        .get(key)
        .map(|&n| n >= 3)
        .unwrap_or(false)
}

fn record_write_failure(key: &(String, String)) {
    let mut m = fail_gate().lock().unwrap();
    // 容量护栏：>4096 直接清空。取舍：泄漏防护优先于暂停语义的绝对连续——
    // 正常会话 turn 数远小于该阈值，触发清空只会丢护栏（回到可写），不会丢数据。
    if m.len() > 4096 {
        m.clear();
    }
    *m.entry(key.clone()).or_insert(0) += 1;
}

pub async fn handle_request(
    method: &str,
    params: Value,
    state: &Arc<State>,
) -> Result<Value, MemoryError> {
    let root = params["rootPath"].as_str().unwrap_or("").to_string();
    let store = MemoryStore::new(&state.data_dir, &root);
    match method {
        "initialize" => Ok(json!({
            "name": "Water Memory",
            "version": env!("CARGO_PKG_VERSION"),
            "capabilities": { "methods": [
                "memory/recall", "memory/write", "memory/update", "memory/list", "memory/delete", "memory/executeTool",
                "contextSection/render"
            ]}
        })),

        "health/ping" => Ok(json!({ "status": "ok" })),

        // 批1（未公开的设计文档 §1.5 决议2）：recall 语义改为索引行数组（确定性召回，正文 read 自取）；
        // texts 入参保留可选兼容（不再参与——关键词召回算法已删）
        "memory/recall" => {
            // 空 root（无目录会话/未开工作区）合法：store 读侧跳过 project 域，
            // 用户级索引行照常返回（工作会话模式设计——守卫唯一裁决在 store 层）
            Ok(json!({ "items": store.index_lines() }))
        }

        "memory/write" => {
            // 空 root 合法：project 类由 store 显式报错（无域可落），用户级三类照常
            let t: MemoryType = serde_json::from_value(json!(params["type"]
                .as_str()
                .unwrap_or("user")))
            .map_err(|_| {
                MemoryError::Invalid("非法 type（枚举：user/feedback/project/reference）".into())
            })?;
            let title = params["title"].as_str().unwrap_or("");
            let content = params["content"].as_str().unwrap_or("");
            validate_memory_input(title, content)?;
            let title = title.trim();
            let content = content.trim();
            // 同 type+title 命中 → 覆写（updated=true）；否则新建
            let (m, updated) = store
                .save(t, title, content)
                .map_err(MemoryError::SaveFailed)?;
            Ok(
                json!({ "id": m.id, "memoryType": m.memory_type, "title": m.title, "updatedAt": m.updated_at, "updated": updated }),
            )
        }

        // 按 id 精修（写入端优化 2026-10-12）：title/content 提供才更新，updated_at 刷新
        "memory/update" => {
            let id = params["id"].as_str().unwrap_or("");
            if id.is_empty() {
                return Err(MemoryError::Invalid("缺少 id".into()));
            }
            let title = params["title"].as_str();
            let content = params["content"].as_str();
            if title.is_none() && content.is_none() {
                return Err(MemoryError::Invalid("title 与 content 至少提供其一".into()));
            }
            let mut entry = match store.get(id) {
                Some(e) => e,
                None => return Err(MemoryError::NotFound(id.into())),
            };
            // 合并后的最终值只做结构校验，落盘前沿用 trim 契约
            let new_title = title
                .map(str::to_string)
                .unwrap_or_else(|| entry.title.clone());
            let new_content = content
                .map(str::to_string)
                .unwrap_or_else(|| entry.content.clone());
            validate_memory_input(&new_title, &new_content)?;
            entry.title = new_title.trim().to_string();
            entry.content = new_content.trim().to_string();
            entry.updated_at = chrono::Utc::now().timestamp();
            store.write_entry(&entry).map_err(MemoryError::SaveFailed)?;
            Ok(json!({ "ok": true, "entry": entry }))
        }

        "memory/list" => {
            // 空 root 合法（前端记忆面板契约：无目录会话/未开工作区照拉用户级；
            // 此前 facade 整体拒绝与 store 设计相悖，曾致前端未捕获 -32140）
            Ok(json!({ "entries": store.list_all() }))
        }

        "memory/delete" => {
            let id = params["id"].as_str().unwrap_or("");
            if id.is_empty() {
                return Err(MemoryError::Invalid("缺少 id".into()));
            }
            if !store.delete(id) {
                return Err(MemoryError::NotFound(id.into()));
            }
            Ok(json!({ "ok": true }))
        }

        // tools 执行链回调（guard 委托/审批已在 #water-tools 链内——本插件无安全逻辑）
        // M2（context 分册 §3.3）：memory:index 注册段的 render 回调——
        // 返回索引行（context 拼 <memory> 段壳；cap/截断归 context）
        "contextSection/render" => {
            // 空 root（无目录会话）合法：store 跳过 project 域，用户级索引照常注入
            //（此前整体拒绝会令无目录会话的 memory:index 段持续降级）
            let items = store.index_lines();
            Ok(json!({
                "content": items.join("
            "),
                "degraded": false,
            }))
        }

        "memory/executeTool" => {
            let name = params["name"].as_str().unwrap_or("");
            if name != "memory_save" {
                return Err(MemoryError::ToolFailed(format!("未知工具 {name}")));
            }
            // 失败 3 次暂停门：同 (sessionId, turnId) 累计失败 ≥3 后本 turn 不再执行
            let session_id = params["sessionId"].as_str().unwrap_or("").to_string();
            let turn_id = params["turnId"].as_str().unwrap_or("").to_string();
            let gate_key = (session_id, turn_id);
            if turn_write_paused(&gate_key) {
                return Ok(json!({
                    "content": "本 turn 记忆写入已暂停（累计失败3次），下一用户turn自动恢复",
                    "isError": true,
                    "summary": "paused",
                }));
            }
            let args = params["args"].clone();
            // 复用 write 的校验/保存路径（同步调用避免 async 递归）
            let write_result: Result<Value, MemoryError> = (|| {
                let t: MemoryType =
                    serde_json::from_value(json!(args["type"].as_str().unwrap_or("user")))
                        .map_err(|_| {
                            MemoryError::Invalid(
                                "非法 type（枚举：user/feedback/project/reference）".into(),
                            )
                        })?;
                let title = args["title"].as_str().unwrap_or("");
                let content = args["content"].as_str().unwrap_or("");
                validate_memory_input(title, content)?;
                let title = title.trim();
                let content = content.trim();
                // 空 root 合法：project 类由 store 报"无域可落"，用户级三类照常
                let store2 = MemoryStore::new(&state.data_dir, &root);
                let (m, updated) = store2
                    .save(t, title, content)
                    .map_err(MemoryError::SaveFailed)?;
                Ok(json!({ "id": m.id, "updated": updated }))
            })();
            match write_result {
                Ok(v) => Ok(json!({
                    "content": format!("记忆已{}（{}，id {}）。后续会话将自动召回。",
                        if v["updated"].as_bool().unwrap_or(false) { "更新既有记忆" } else { "新建" },
                        args["type"].as_str().unwrap_or("user"), v["id"]),
                    "isError": false,
                    "summary": format!("memory_save [{}] {}", args["type"].as_str().unwrap_or("user"),
                        args["title"].as_str().unwrap_or("")),
                })),
                Err(e) => {
                    record_write_failure(&gate_key);
                    let guidance = match &e {
                        MemoryError::Invalid(_) => "请修正参数后重试。",
                        MemoryError::SaveFailed(message)
                            if message.contains("project 类记忆不可写") =>
                        {
                            "请先绑定项目目录或改用 user/feedback/reference 类型，不要重复调用。"
                        }
                        MemoryError::SaveFailed(_) => "不要盲重试，请先检查存储。",
                        _ => "请检查参数后重试。",
                    };
                    Ok(json!({
                        "content": format!("记忆保存失败（{e}）。{guidance}"),
                        "isError": true,
                        "summary": "error",
                    }))
                }
            }
        }

        other => Err(MemoryError::Internal(format!("unknown method: {other}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_state(data_dir: &std::path::Path) -> Arc<State> {
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        Arc::new(State {
            rpc: crate::rpc::new_rpc(tx.clone()),
            tx,
            data_dir: data_dir.to_path_buf(),
        })
    }

    fn write_params(title: &str, content: &str) -> Value {
        json!({ "rootPath": "D:\\proj", "type": "user", "title": title, "content": content })
    }

    fn multiline_content(char_count: usize) -> String {
        "0123456789\n"
            .repeat(char_count / 11 + 1)
            .chars()
            .take(char_count)
            .collect()
    }

    /// 空 root 契约（工作会话模式 + 前端记忆面板）：list/recall/render 照常
    /// 返回用户级（store 跳过 project 域）；write 用户类照常、project 类由
    /// store 显式报"无域可落"——facade 不再整体拒绝（曾致前端未捕获 -32140）
    #[tokio::test]
    async fn empty_root_allows_user_level_and_store_guards_project() {
        let tmp = tempfile::tempdir().unwrap();
        let st = test_state(tmp.path());
        // write 用户类（空 root）成功
        let v = handle_request(
            "memory/write",
            json!({
                "rootPath": "", "type": "user", "title": "偏好",
                "content": "用户偏好简洁回复，不要长篇大论。",
            }),
            &st,
        )
        .await
        .unwrap();
        assert!(v["id"].is_string(), "空 root 用户类可写：{v}");
        // list（空 root）含刚写条目（用户级照拉）
        let l = handle_request("memory/list", json!({ "rootPath": "" }), &st)
            .await
            .unwrap();
        let titles: Vec<&str> = (l["entries"].as_array().unwrap())
            .iter()
            .map(|e| e["title"].as_str().unwrap())
            .collect();
        assert!(
            titles.contains(&"偏好"),
            "空 root list 含用户级：{titles:?}"
        );
        // recall（空 root）含用户级索引行
        let r = handle_request("memory/recall", json!({ "rootPath": "" }), &st)
            .await
            .unwrap();
        assert!(
            !r["items"].as_array().unwrap().is_empty(),
            "空 root recall 非空"
        );
        // write project 类（空 root）→ store 显式报错（非 facade 笼统拒绝）
        let e = handle_request(
            "memory/write",
            json!({
                "rootPath": "", "type": "project", "title": "架构",
                "content": "项目采用 rust workspace 与插件化架构组织。",
            }),
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(e.code(), -32141);
        assert!(e.to_string().contains("project 类记忆不可写"), "{e}");
        // contextSection/render（空 root）用户级照常（无目录会话记忆段不降级）
        let c = handle_request("contextSection/render", json!({ "rootPath": "" }), &st)
            .await
            .unwrap();
        assert_eq!(c["degraded"], false, "空 root render 不降级：{c}");
    }

    #[tokio::test]
    async fn mature_policy_allows_short_same_title_and_505_char_body() {
        let tmp = tempfile::tempdir().unwrap();
        let st = test_state(tmp.path());
        let store = MemoryStore::new(tmp.path(), "D:\\proj");

        let short = handle_request("memory/write", write_params("短正文", "短"), &st)
            .await
            .unwrap();
        assert_eq!(short["updated"], false);
        assert_eq!(
            store.get(short["id"].as_str().unwrap()).unwrap().content,
            "短"
        );

        let same = handle_request("memory/write", write_params("同文", "同文"), &st)
            .await
            .unwrap();
        assert_eq!(
            store.get(same["id"].as_str().unwrap()).unwrap().content,
            "同文"
        );

        let body = multiline_content(505);
        assert_eq!(body.chars().count(), 505);
        assert!(body.contains('\n'));
        let long = handle_request("memory/write", write_params("长文505", &body), &st)
            .await
            .unwrap();
        assert_eq!(
            store.get(long["id"].as_str().unwrap()).unwrap().content,
            body,
            "505 字多行正文完整 roundtrip"
        );
    }

    #[tokio::test]
    async fn empty_params_and_multiline_title_are_invalid() {
        let tmp = tempfile::tempdir().unwrap();
        let st = test_state(tmp.path());
        for (title, content) in [("", "正文"), ("标题", ""), ("  ", "\n\t")] {
            let e = handle_request("memory/write", write_params(title, content), &st)
                .await
                .unwrap_err();
            assert_eq!(e.code(), -32140);
            assert!(e.to_string().contains("不能为空"), "{e}");
        }

        // 首尾换行随 trim 归一；只有标题内部的换行会破坏单行 frontmatter。
        for title in ["坏\n标题", "坏\r标题"] {
            let e = handle_request("memory/write", write_params(title, "正文"), &st)
                .await
                .unwrap_err();
            assert_eq!(e.code(), -32140);
            assert!(e.to_string().contains("单行"), "{e}");
        }
        let normalized =
            handle_request("memory/write", write_params("\n单行标题\r\n", "正文"), &st)
                .await
                .unwrap();
        assert_eq!(normalized["title"], "单行标题");
    }

    #[tokio::test]
    async fn write_response_updated_flag() {
        let tmp = tempfile::tempdir().unwrap();
        let st = test_state(tmp.path());
        let v = handle_request(
            "memory/write",
            write_params("偏好", "用户偏好简洁回复，不要长篇大论。"),
            &st,
        )
        .await
        .unwrap();
        assert_eq!(v["updated"], false, "首次写入：{v}");
        let v2 = handle_request(
            "memory/write",
            write_params("偏好", "用户偏好详细解释，附带代码示例。"),
            &st,
        )
        .await
        .unwrap();
        assert_eq!(v2["updated"], true, "同 type+title 二次写入：{v2}");
        assert_eq!(v2["id"], v["id"]);
        assert!(v2["updatedAt"].is_i64());
    }

    #[tokio::test]
    async fn three_write_paths_roundtrip_1091_char_multiline_body() {
        let tmp = tempfile::tempdir().unwrap();
        let st = test_state(tmp.path());
        let store = MemoryStore::new(tmp.path(), "D:\\proj");
        let body = multiline_content(1091);
        assert_eq!(body.chars().count(), 1091);
        assert!(body.contains('\n'));

        // 路径 1：memory/write 新建并完整读回。
        let written = handle_request("memory/write", write_params("三路径 roundtrip", &body), &st)
            .await
            .unwrap();
        let id = written["id"].as_str().unwrap();
        assert_eq!(store.get(id).unwrap().content, body);

        // 路径 2：memory/update 覆写同一条并完整读回。
        let updated_body = body.replace('0', "更");
        assert_eq!(updated_body.chars().count(), 1091);
        let updated = handle_request(
            "memory/update",
            json!({ "rootPath": "D:\\proj", "id": id, "content": updated_body }),
            &st,
        )
        .await
        .unwrap();
        assert_eq!(updated["ok"], true);
        assert_eq!(store.get(id).unwrap().content, updated_body);

        // 路径 3：executeTool 新建另一条，成功文案保留 id，正文完整落盘。
        let tool = handle_request(
            "memory/executeTool",
            json!({
                "name": "memory_save",
                "args": { "type": "user", "title": "工具路径", "content": body },
                "rootPath": "D:\\proj", "sessionId": "roundtrip", "turnId": "t1",
            }),
            &st,
        )
        .await
        .unwrap();
        assert_eq!(tool["isError"], false, "{tool}");
        let tool_entry = store
            .list_all()
            .into_iter()
            .find(|e| e.title == "工具路径")
            .unwrap();
        assert_eq!(tool_entry.content, body);
        assert!(tool["content"].as_str().unwrap().contains(&tool_entry.id));
    }

    #[tokio::test]
    async fn update_by_id_changes_title() {
        let tmp = tempfile::tempdir().unwrap();
        let st = test_state(tmp.path());
        let w = handle_request(
            "memory/write",
            write_params("原标题", "原正文内容，足够十个字。"),
            &st,
        )
        .await
        .unwrap();
        let id = w["id"].as_str().unwrap().to_string();

        let u = handle_request(
            "memory/update",
            json!({ "rootPath": "D:\\proj", "id": id, "title": "新标题" }),
            &st,
        )
        .await
        .unwrap();
        assert_eq!(u["ok"], true);
        assert_eq!(u["entry"]["title"], "新标题");
        assert_eq!(
            u["entry"]["content"], "原正文内容，足够十个字。",
            "未提供 content 保持不变"
        );

        let list = handle_request("memory/list", json!({ "rootPath": "D:\\proj" }), &st)
            .await
            .unwrap();
        assert_eq!(list["entries"].as_array().unwrap().len(), 1);
        assert_eq!(list["entries"][0]["title"], "新标题");

        // 两者都缺 → -32140
        let e = handle_request(
            "memory/update",
            json!({ "rootPath": "D:\\proj", "id": id }),
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(e.code(), -32140);
        // 不存在 → -32142
        let e = handle_request(
            "memory/update",
            json!({ "rootPath": "D:\\proj", "id": "no-such", "title": "x" }),
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(e.code(), -32142);
        // 短正文允许精修；空白正文仍属于结构错误
        let short = handle_request(
            "memory/update",
            json!({ "rootPath": "D:\\proj", "id": id, "content": "短" }),
            &st,
        )
        .await
        .unwrap();
        assert_eq!(short["entry"]["content"], "短");
        let e = handle_request(
            "memory/update",
            json!({ "rootPath": "D:\\proj", "id": id, "content": "   " }),
            &st,
        )
        .await
        .unwrap_err();
        assert_eq!(e.code(), -32140);
    }

    // FAIL_GATE 是进程级 static，测试并行运行——各测试用唯一 sessionId 避免串扰
    fn tool_call(session: &str, turn: &str, content: &str) -> Value {
        json!({
            "name": "memory_save",
            "args": { "type": "user", "title": "偏好", "content": content },
            "rootPath": "D:\\proj", "sessionId": session, "turnId": turn,
        })
    }

    #[tokio::test]
    async fn execute_tool_same_title_reports_update_and_keeps_id() {
        let tmp = tempfile::tempdir().unwrap();
        let st = test_state(tmp.path());
        let store = MemoryStore::new(tmp.path(), "D:\\proj");
        let session = format!("feedback-{}", uuid::Uuid::new_v4());

        let created = handle_request(
            "memory/executeTool",
            tool_call(&session, "t1", "第一版"),
            &st,
        )
        .await
        .unwrap();
        assert_eq!(created["isError"], false);
        assert!(created["content"].as_str().unwrap().contains("新建"));
        let first = store.list_all().pop().unwrap();

        let updated = handle_request(
            "memory/executeTool",
            tool_call(&session, "t1", "第二版"),
            &st,
        )
        .await
        .unwrap();
        assert_eq!(updated["isError"], false);
        let message = updated["content"].as_str().unwrap();
        assert!(message.contains("更新既有记忆"), "{updated}");
        assert!(message.contains(&first.id), "反馈保留原 id：{updated}");
        let all = store.list_all();
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].id, first.id);
        assert_eq!(all[0].content, "第二版");
    }

    #[tokio::test]
    async fn execute_tool_error_guidance_distinguishes_invalid_and_save_failed() {
        let tmp = tempfile::tempdir().unwrap();
        let st = test_state(tmp.path());
        let session = format!("guidance-{}", uuid::Uuid::new_v4());
        let invalid = handle_request(
            "memory/executeTool",
            tool_call(&session, "invalid", ""),
            &st,
        )
        .await
        .unwrap();
        assert_eq!(invalid["isError"], true);
        assert!(invalid["content"].as_str().unwrap().contains("invalid:"));
        assert!(invalid["content"].as_str().unwrap().contains("修正参数"));

        // data_dir 是普通文件，create_dir_all(data_dir/memory) 必失败，模拟存储故障。
        let blocked = tmp.path().join("blocked-data-dir");
        std::fs::write(&blocked, "not a directory").unwrap();
        let broken_state = test_state(&blocked);
        let failed = handle_request(
            "memory/executeTool",
            tool_call(&session, "save-failed", "可保存正文"),
            &broken_state,
        )
        .await
        .unwrap();
        assert_eq!(failed["isError"], true);
        let message = failed["content"].as_str().unwrap();
        assert!(message.contains("save failed:"), "{failed}");
        assert!(message.contains("不要盲重试"), "{failed}");
        assert!(message.contains("先检查存储"), "{failed}");
        assert!(!message.contains("修正参数"), "{failed}");

        let no_root = handle_request(
            "memory/executeTool",
            json!({
                "name": "memory_save",
                "args": { "type": "project", "title": "项目事实", "content": "正文" },
                "rootPath": "", "sessionId": session, "turnId": "no-root",
            }),
            &st,
        )
        .await
        .unwrap();
        let message = no_root["content"].as_str().unwrap();
        assert!(message.contains("绑定项目目录"), "{no_root}");
        assert!(!message.contains("检查存储"), "{no_root}");
    }

    #[tokio::test]
    async fn execute_tool_pauses_after_three_failures() {
        let tmp = tempfile::tempdir().unwrap();
        let st = test_state(tmp.path());
        let session = format!("pause-{}", uuid::Uuid::new_v4());
        // 3 次失败（空正文）
        for _ in 0..3 {
            let v = handle_request("memory/executeTool", tool_call(&session, "t1", ""), &st)
                .await
                .unwrap();
            assert_eq!(v["isError"], true);
        }
        // 第 4 次即使参数有效也不执行（同 turn 拦截）
        let v = handle_request(
            "memory/executeTool",
            tool_call(&session, "t1", "用户偏好简洁回复，不要长篇大论。"),
            &st,
        )
        .await
        .unwrap();
        assert_eq!(v["isError"], true, "{v}");
        let pause_message = v["content"].as_str().unwrap();
        assert!(pause_message.contains("已暂停"), "{v}");
        assert!(pause_message.contains("累计失败3次"), "{v}");
        assert!(pause_message.contains("下一用户turn"), "{v}");
        let list = handle_request("memory/list", json!({ "rootPath": "D:\\proj" }), &st)
            .await
            .unwrap();
        assert_eq!(list["entries"].as_array().unwrap().len(), 0, "拦截后未落盘");
        // 下一轮（key 变化）自动恢复
        let v = handle_request(
            "memory/executeTool",
            tool_call(&session, "t2", "用户偏好简洁回复，不要长篇大论。"),
            &st,
        )
        .await
        .unwrap();
        assert_eq!(v["isError"], false, "新 turn 自动恢复：{v}");
    }

    #[tokio::test]
    async fn execute_tool_success_does_not_reset_failures() {
        let tmp = tempfile::tempdir().unwrap();
        let st = test_state(tmp.path());
        let session = format!("reset-{}", uuid::Uuid::new_v4());
        let _ = handle_request("memory/executeTool", tool_call(&session, "t1", ""), &st)
            .await
            .unwrap(); // 失败 1
        let ok = handle_request(
            "memory/executeTool",
            tool_call(&session, "t1", "用户偏好简洁回复，不要长篇大论。"),
            &st,
        )
        .await
        .unwrap();
        assert_eq!(ok["isError"], false);
        let _ = handle_request("memory/executeTool", tool_call(&session, "t1", ""), &st)
            .await
            .unwrap(); // 失败 2
        let _ = handle_request("memory/executeTool", tool_call(&session, "t1", ""), &st)
            .await
            .unwrap(); // 失败 3
        let v = handle_request(
            "memory/executeTool",
            tool_call(&session, "t1", "用户偏好详细解释，附带代码示例。"),
            &st,
        )
        .await
        .unwrap();
        assert_eq!(v["isError"], true, "成功不清零，累计 3 次后仍暂停：{v}");
        let pause_message = v["content"].as_str().unwrap();
        assert!(pause_message.contains("已暂停"), "{v}");
        assert!(pause_message.contains("累计失败3次"), "{v}");
        assert!(pause_message.contains("下一用户turn"), "{v}");
    }
}
