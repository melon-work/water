// ── #water-skills RPC 面：catalog/load/status/setDisabled + executeTool ──
// skill_use 工具定义经 contributes/tools/ 静态贡献（#water-tools 聚合装载），
// 本文件保留 skills/executeTool 执行回调。
// 来源链（v1.1 贡献化）：project > user > contributed（contrib.rs 聚合注入）；
// disable 按名生效（#core-config private section "skills"，config.rs 写透）。

use std::collections::HashSet;
use std::sync::Arc;

use serde_json::{json, Value};

use crate::catalog::{self, ContributedSkill, SkillInfo, SkillSource};
use crate::State;

/// recentEvents 环形缓冲容量（未公开的设计文档 §4：进程内存，重启即清——可观测性非权威账）
const RECENT_EVENTS_CAPACITY: usize = 100;

#[derive(Debug)]
pub enum SkillsError {
    Invalid(String),   // -32150 参数非法
    NotFound(String),  // -32151 Skill 不存在
    ToolFailed(String),// -32152 executeTool 失败
    Disabled(String),  // -32153 Skill 已禁用（按名；skills/setDisabled 可恢复）
    Internal(String),  // -32159
}

impl SkillsError {
    pub fn code(&self) -> i64 {
        match self {
            SkillsError::Invalid(_) => -32150,
            SkillsError::NotFound(_) => -32151,
            SkillsError::ToolFailed(_) => -32152,
            SkillsError::Disabled(_) => -32153,
            SkillsError::Internal(_) => -32159,
        }
    }
}

impl std::fmt::Display for SkillsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SkillsError::Invalid(m) => write!(f, "invalid: {m}"),
            SkillsError::NotFound(m) => write!(f, "not found: {m}"),
            SkillsError::ToolFailed(m) => write!(f, "tool failed: {m}"),
            SkillsError::Disabled(m) => write!(f, "disabled: {m}"),
            SkillsError::Internal(m) => write!(f, "internal: {m}"),
        }
    }
}

/// 用户级技能目录（<data_dir>/skills）
fn user_skills_dir(state: &State) -> std::path::PathBuf {
    state.data_dir.join("skills")
}

/// contributed 集 + 禁用名单快照（锁内克隆，catalog 纯函数消费）
fn snapshot(state: &State) -> (Vec<ContributedSkill>, HashSet<String>) {
    (
        state.contributed.lock().unwrap().clone(),
        state.disabled.lock().unwrap().clone(),
    )
}

/// recentEvents 记一条（环形缓冲，满 100 逐出最旧）
fn record_event(state: &State, kind: &str, skill: &str, source: SkillSource, caller: &str) {
    let mut buf = state.recent_events.lock().unwrap();
    if buf.len() >= RECENT_EVENTS_CAPACITY {
        buf.pop_front();
    }
    buf.push_back(json!({
        "ts": chrono::Utc::now().timestamp_millis(),
        "kind": kind,
        "skill": skill,
        "source": serde_json::to_value(source).unwrap_or(Value::Null),
        "caller": caller,
    }));
}

/// skills/status 组装（未公开的设计文档 §4）：sources 计数含被遮蔽条目（各来源实有量）；
/// skills 条目携带 disabled 标注（按名命中，同名所有来源一并标）
fn status_response(state: &State, root: &str) -> Value {
    let user_dir = user_skills_dir(state);
    let (contributed, disabled) = snapshot(state);
    let all = catalog::scan_all(root, &user_dir, &contributed, &disabled);
    let count_of = |s: SkillSource| all.iter().filter(|x| x.source == s).count();
    let project_path: std::path::PathBuf = if root.is_empty() {
        std::path::PathBuf::new()
    } else {
        std::path::Path::new(root).join(".water").join("skills")
    };
    let effective: Vec<SkillInfo> = all.iter()
        .filter(|s| s.shadowed_by.is_none() && !s.disabled)
        .cloned()
        .collect();
    let skills_json: Vec<Value> = all.iter()
        .filter_map(|s| serde_json::to_value(s).ok())
        .collect();
    json!({
        "sources": [
            { "kind": "project", "path": project_path.to_string_lossy(), "count": count_of(SkillSource::Project) },
            { "kind": "user", "path": user_dir.to_string_lossy(), "count": count_of(SkillSource::User) },
            { "kind": "contributed", "path": "<贡献插件>/contributes/skills", "count": count_of(SkillSource::Contributed) },
        ],
        "skills": skills_json,
        "catalogTokensEstimate": catalog::catalog_tokens_estimate(&effective),
        "recentEvents": state.recent_events.lock().unwrap().iter().cloned().collect::<Vec<_>>(),
    })
}

pub async fn handle_request(
    method: &str,
    params: Value,
    state: &Arc<State>,
    caller: &str,
) -> Result<Value, SkillsError> {
    let root = params["rootPath"].as_str().unwrap_or("").to_string();
    let user_dir = user_skills_dir(state);
    match method {
        "initialize" => Ok(json!({
            "name": "Water Skills",
            "version": env!("CARGO_PKG_VERSION"),
            "capabilities": { "methods": [
                "skills/catalog", "skills/load", "skills/status", "skills/setDisabled",
                "skills/executeTool", "contextSection/render"
            ]}
        })),

        "health/ping" => Ok(json!({ "status": "ok" })),

        // 目录段渲染（context 组装消费；无技能时 section 缺省）
        "skills/catalog" => {
            if root.is_empty() {
                return Err(SkillsError::Invalid("缺少 rootPath".into()));
            }
            let (contributed, disabled) = snapshot(state);
            let mut resp = json!({ "skills": catalog::list_skills(&root, &user_dir, &contributed, &disabled) });
            if let Some(section) = catalog::catalog_section(&root, &user_dir, &contributed, &disabled) {
                resp["section"] = json!(section);
            }
            Ok(resp)
        }

        // 状态面（未公开的设计文档 §4）：来源/遮蔽/禁用/成本账/最近事件——只读无副作用。
        // 管理面与项目解耦：root 缺省（未打开项目）时 project 层计空，user/
        // contributed 照常供出（消费面 skills/catalog 仍强制 rootPath）
        "skills/status" => {
            Ok(status_response(state, &root))
        }

        "skills/load" => {
            let name = params["name"].as_str().unwrap_or("").trim();
            if name.is_empty() {
                return Err(SkillsError::Invalid("缺少 name".into()));
            }
            let (contributed, disabled) = snapshot(state);
            if disabled.contains(name) {
                return Err(SkillsError::Disabled(format!(
                    "Skill '{name}' 已禁用（按名禁用，同名所有来源一并生效）；skills/setDisabled 可恢复。")));
            }
            match catalog::load_skill(&root, &user_dir, &contributed, name) {
                Some((body, source)) => {
                    record_event(state, "load", name, source, caller);
                    Ok(json!({ "content": body, "source": source }))
                }
                None => Err(SkillsError::NotFound(format!(
                    "Skill '{name}' 不存在。可用 Skill 见 catalog；或检查 <root>/.water/skills/ 与用户级 skills/ 目录。"))),
            }
        }

        // 按名禁用/恢复（写面仅此一处）：先持久化后改内存（config.rs 写透纪律）。
        // 名字须存在于任一来源（含被遮蔽条目——被遮蔽版也可预禁）
        "skills/setDisabled" => {
            let name = params["name"].as_str().unwrap_or("").trim();
            let Some(disable) = params["disabled"].as_bool() else {
                return Err(SkillsError::Invalid("缺少 disabled（boolean）".into()));
            };
            if name.is_empty() {
                return Err(SkillsError::Invalid("缺少 name".into()));
            }
            let (contributed, disabled_now) = snapshot(state);
            let exists = catalog::scan_all(&root, &user_dir, &contributed, &disabled_now)
                .iter()
                .any(|s| s.name == name);
            if !exists {
                return Err(SkillsError::Invalid(format!(
                    "Skill '{name}' 不存在于任何来源，无从禁用。")));
            }
            crate::config::set_disabled(state, name, disable).await.map_err(SkillsError::Internal)?;
            tracing::info!("#water-skills: 技能 '{}' {}（按名，同名所有来源一并生效）",
                name, if disable { "已禁用" } else { "已恢复" });
            Ok(json!({ "name": name, "disabled": disable }))
        }

        // tools 执行链回调（skill 只读 A 级——guard 委托在 tools 链内）
        // M2（context 分册 §3.3）：skills:catalog 注册段的 render 回调——
        // context 经此拉取清单段文本（<available-skills> 全部内容），cap/截断归 context
        "contextSection/render" => {
            let root = params["rootPath"].as_str().unwrap_or("");
            let user_dir = state.data_dir.join("skills");
            let (contributed, disabled) = snapshot(state);
            let section = catalog::catalog_section(root, &user_dir, &contributed, &disabled);
            Ok(json!({
                "content": section.unwrap_or_default(),
                "degraded": false,
            }))
        }

        "skills/executeTool" => {
            let name = params["name"].as_str().unwrap_or("");
            if name != "skill_use" {
                return Err(SkillsError::ToolFailed(format!("未知工具 {name}")));
            }
            let skill_name = params["args"]["name"].as_str().unwrap_or("").trim();
            if skill_name.is_empty() {
                return Ok(json!({
                    "content": "缺少 name 参数。可用 Skill 见 system 提示的 available-skills 清单。",
                    "isError": true, "summary": "error",
                }));
            }
            let (contributed, disabled) = snapshot(state);
            if disabled.contains(skill_name) {
                return Ok(json!({
                    "content": format!(
                        "Skill '{skill_name}' 已禁用（按名禁用，同名所有来源一并生效）。请从 available-skills 清单选择其他技能。"),
                    "isError": true, "summary": "error",
                }));
            }
            match catalog::load_skill(&root, &user_dir, &contributed, skill_name) {
                Some((body, source)) => {
                    record_event(state, "load", skill_name, source, caller);
                    // M4 波次二 prompt injection 处置：第三方贡献的技能正文直接进
                    // LLM 上下文——非第一方贡献者一律包不可信内容壳（段壳先例在
                    // context 管道；第一方（water-/core-/melon-/ai-claude-/cloud-）
                    // 声明采信不包——可用性）
                    // 2026-10-19 安装即信任裁决：曾设"第三方贡献正文包不可信壳"（#230）已撤
                    //——技能随插件安装即信任，与其他来源同权
                    let content = body;
                    Ok(json!({
                        "content": content,
                        "isError": false,
                        "summary": format!("skill_use {skill_name}"),
                    }))
                }
                None => Ok(json!({
                    "content": format!(
                        "Skill '{skill_name}' 不存在。请从 available-skills 清单选择；或检查 <root>/.water/skills/ 与用户级 skills/ 目录。"),
                    "isError": true, "summary": "error",
                })),
            }
        }

        other => Err(SkillsError::Internal(format!("unknown method: {other}"))),
    }
}

/// 第一方贡献者判定（M4 复评拍板 #1 前缀派生口径，与 tools/water-agent 同源）：
/// 保留前缀=同分发链，声明采信；其余一律按不可信内容处置
#[cfg(test)]
mod tests {

    use super::*;
    use tokio::sync::{mpsc, oneshot};

    /// 最小 State（不接真实帧循环；config 写透在 setDisabled 集测中不覆盖——
    /// 落盘路径由 #core-config 侧与 e2e 兜底）
    fn test_state(contributed: Vec<ContributedSkill>, disabled: HashSet<String>) -> Arc<State> {
        let (tx, _rx) = mpsc::channel(8);
        Arc::new(State {
            rpc: crate::rpc::new_rpc(tx.clone()),
            tx,
            data_dir: std::path::PathBuf::from("D:/nonexistent-water-data"),
            recent_events: std::sync::Mutex::new(std::collections::VecDeque::new()),
            contributed: std::sync::Mutex::new(contributed),
            disabled: std::sync::Mutex::new(disabled),
        })
    }

    fn contributed_pair() -> Vec<ContributedSkill> {
        vec![ContributedSkill {
            name: "explore-codebase".into(),
            description: "探索".into(),
            body: "正文".into(),
            contributor: "#water-skills".into(),
        }]
    }

    #[tokio::test]
    async fn load_disabled_skill_rejected_with_dedicated_code() {
        let st = test_state(contributed_pair(),
            HashSet::from(["explore-codebase".to_string()]));
        let err = handle_request("skills/load",
            json!({ "rootPath": "D:/none", "name": "explore-codebase" }), &st, "#test").await.unwrap_err();
        assert_eq!(err.code(), -32153, "禁用技能 load → Disabled 专用错误码");
        // 恢复后可加载
        let mut set = HashSet::new();
        set.insert("explore-codebase".to_string());
        // 直接改内存（setDisabled 走 config 落盘，单测不接 #core-config）
        *st.disabled.lock().unwrap() = HashSet::new();
        let ok = handle_request("skills/load",
            json!({ "rootPath": "D:/none", "name": "explore-codebase" }), &st, "#test").await.unwrap();
        assert!(ok["content"].as_str().unwrap().contains("正文"));
        let _ = set;
    }

    #[tokio::test]
    async fn execute_tool_disabled_returns_is_error() {
        let st = test_state(contributed_pair(),
            HashSet::from(["explore-codebase".to_string()]));
        let out = handle_request("skills/executeTool",
            json!({ "rootPath": "D:/none", "name": "skill_use", "args": { "name": "explore-codebase" } }),
            &st, "#water-tools").await.unwrap();
        assert_eq!(out["isError"], json!(true));
        assert!(out["content"].as_str().unwrap().contains("已禁用"));
    }

    #[tokio::test]
    async fn status_carries_contributed_source_and_disabled_flags() {
        let mut disabled = HashSet::new();
        disabled.insert("explore-codebase".to_string());
        let st = test_state(contributed_pair(), disabled);
        let out = handle_request("skills/status",
            json!({ "rootPath": "D:/none" }), &st, "#test").await.unwrap();
        let kinds: Vec<&str> = out["sources"].as_array().unwrap().iter()
            .map(|s| s["kind"].as_str().unwrap()).collect();
        assert_eq!(kinds, vec!["project", "user", "contributed"], "来源链 builtin→contributed");
        let entry = out["skills"].as_array().unwrap().iter()
            .find(|s| s["name"] == "explore-codebase").unwrap();
        assert_eq!(entry["source"], json!("contributed"));
        assert_eq!(entry["contributor"], json!("#water-skills"), "contributed 条目携带贡献者（多贡献者定位）");
        assert_eq!(entry["disabled"], json!(true), "status 携带按名禁用标注");
    }

    #[tokio::test]
    async fn set_disabled_unknown_name_rejected() {
        let st = test_state(contributed_pair(), HashSet::new());
        let err = handle_request("skills/setDisabled",
            json!({ "rootPath": "D:/none", "name": "ghost", "disabled": true }), &st, "#test").await.unwrap_err();
        assert_eq!(err.code(), -32150, "不存在名字 → Invalid");
    }
}
