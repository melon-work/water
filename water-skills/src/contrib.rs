// ── skills 贡献目录聚合（未公开的设计文档 v1.1 树形条目 / contribution-points
//    未公开的设计文档 §3.3 同款循环）──
// 启动基线 + plugin/stateChanged 重聚 → #core-info info/contributions
// {extensionPoint:"skills"} → 任意 Running 贡献者吸收 + 树形条目域校验 →
// 全量换 contributed 集（catalog 三级链第三级，取代编译内置）。
//
// 无域白名单（与 agents json / context presets 同口径）：技能为内容型贡献面，
// 信任边界 = 插件安装（melon-sys 目录信任——装什么插件是管理员决策）；
// 运行时关闭手段 = 按名 disable（config.rs）。tools 的贡献者白名单保留——
// 那里闸的是执行绑定（带副作用），风险类不同。

use std::sync::Arc;

use serde_json::{json, Value};

use crate::catalog::{parse_frontmatter, ContributedSkill};
use crate::rpc;
use crate::State;

/// 解析 info/contributions 响应为 contributed 技能集（纯函数，单测可注入合成响应）。
/// 返回 (skills, skipped)：
/// - 仅吸收 state==Running 的贡献者（声明≠存活——disable/unload 随重聚移除）；
///   任意 Running 贡献者均可贡献（无域白名单，见模块注释）；
/// - 树形条目域校验：files 含根 SKILL.md、frontmatter name 非空且 == 条目 id
///   （主干一致，同 tools 域）；同轮同名先到者胜（供给按注册序排列——跨贡献者
///   的遮蔽语义归 catalog 链，这里是"同集合内不重名"的装载约束）。
/// - eval.md 等附加文件随树形条目携带（域内运行时不消费，评测侧经贡献目录读取）。
pub fn parse_contributions(resp: &Value) -> (Vec<ContributedSkill>, usize) {
    let contribs = resp.get("contributions").and_then(|v| v.as_array()).cloned().unwrap_or_default();
    let mut skills: Vec<ContributedSkill> = Vec::new();
    let mut skipped = 0usize;
    for c in &contribs {
        let contributor = c.get("contributor").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let state = c.get("state").and_then(|v| v.as_str()).unwrap_or("");
        if contributor.is_empty() {
            continue;
        }
        if state != "Running" {
            tracing::debug!("#water-skills: 贡献者 {} 非 Running（{}），条目随重聚移除", contributor, state);
            continue;
        }
        for e in c.get("entries").and_then(|v| v.as_array()).cloned().unwrap_or_default() {
            let id = e.get("id").and_then(|v| v.as_str()).unwrap_or("");
            let files = e.get("files").and_then(|v| v.as_array()).cloned().unwrap_or_default();
            let Some(skill_md) = files.iter().find(
                |f| f.get("path").and_then(|p| p.as_str()) == Some("SKILL.md"),
            ) else {
                tracing::warn!(
                    "#water-skills: 条目 '{}' 无根 SKILL.md（树形条目须含），跳过", id);
                skipped += 1;
                continue;
            };
            let content = skill_md.get("content").and_then(|v| v.as_str()).unwrap_or("");
            let Some((name, description)) = parse_frontmatter(content) else {
                tracing::warn!("#water-skills: 条目 '{}' SKILL.md frontmatter 缺 name，跳过", id);
                skipped += 1;
                continue;
            };
            if name != id {
                tracing::warn!("#water-skills: 条目主干不一致（id={id}, name={name}），跳过");
                skipped += 1;
                continue;
            }
            if skills.iter().any(|s| s.name == name) {
                tracing::warn!("#water-skills: 同轮同名 '{}' 先到者胜，后到跳过", name);
                skipped += 1;
                continue;
            }
            skills.push(ContributedSkill {
                name,
                description,
                body: content.to_string(),
                contributor: contributor.clone(),
            });
        }
    }
    (skills, skipped)
}

/// 重聚一次：拉取 → 解析 → 全量换 contributed 集。Err = 供给失败（保留现表，
/// warn 降级不阻塞——照 #water-tools reaggregate 先例）。
pub async fn reaggregate(state: &Arc<State>) -> Result<usize, String> {
    let resp = rpc::call_plugin_rpc(
        state, "#core-info", "info/contributions",
        json!({ "extensionPoint": "skills" }), 3,
    ).await?;
    let (skills, skipped) = parse_contributions(&resp);
    if skipped > 0 {
        tracing::warn!("#water-skills: 本轮聚合跳过 {} 条技能条目（见上）", skipped);
    }
    let count = skills.len();
    *state.contributed.lock().unwrap() = skills;
    Ok(count)
}

/// 启动基线 + 延迟兜底（照 #water-tools spawn_baseline 先例——#core-info
/// start_order=1 远早于本插件 112，首试即成的预期路径；10s 兜底补
/// stateChanged 通知竞态窗口）。
pub fn spawn_baseline(state: &Arc<State>) {
    let st = state.clone();
    tokio::spawn(async move {
        for attempt in 0..5 {
            tokio::time::sleep(std::time::Duration::from_secs(1 + attempt)).await;
            match reaggregate(&st).await {
                Ok(n) => {
                    tracing::info!("#water-skills: 贡献技能基线就位（{} 条）", n);
                    break;
                }
                Err(e) => tracing::warn!("贡献技能基线重试 {}/5: {}", attempt + 1, e),
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        match reaggregate(&st).await {
            Ok(n) => tracing::info!("#water-skills: 延迟兜底重聚完成（{} 条）", n),
            Err(e) => tracing::warn!("#water-skills: 延迟兜底重聚失败: {}", e),
        }
    });
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// 真实贡献目录（contributes/skills/<name>/ 树形条目）构造 info/contributions
    /// 供给响应（与宿主装载器同输出形态；eval_samples 测试共用）。
    pub(crate) fn real_dir_response() -> Value {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "\\contributes\\skills");
        let mut entries = Vec::new();
        for e in std::fs::read_dir(dir).unwrap().flatten() {
            let path = e.path();
            if !path.is_dir() {
                continue;
            }
            let id = path.file_name().unwrap().to_string_lossy().to_string();
            let mut files = Vec::new();
            for f in std::fs::read_dir(&path).unwrap().flatten() {
                let fp = f.path();
                if !fp.is_file() {
                    continue;
                }
                files.push(json!({
                    "path": fp.file_name().unwrap().to_string_lossy(),
                    "content": std::fs::read_to_string(&fp).unwrap(),
                }));
            }
            entries.push(json!({ "id": id, "content": "", "files": files }));
        }
        json!({ "contributions": [
            { "contributor": rpc::SELF_ID, "state": "Running", "entries": entries },
        ]})
    }

    /// 真实贡献目录过解析管线：explore-codebase / code-review / contribute-water-skills
    /// 各一条收敛，SKILL.md 原文（含 frontmatter）入 body
    #[test]
    fn parse_contributions_from_real_dir() {
        let resp = real_dir_response();
        let (skills, skipped) = parse_contributions(&resp);
        assert_eq!(skipped, 0);
        assert_eq!(skills.len(), 3);
        assert!(skills.iter().all(|s| s.contributor == rpc::SELF_ID));
        assert!(skills.iter().any(|s| s.name == "explore-codebase"));
        assert!(skills.iter().any(|s| s.name == "code-review"));
        assert!(skills.iter().any(|s| s.name == "contribute-water-skills"));
        for s in &skills {
            assert!(s.body.starts_with("---"), "SKILL.md 原文入 body（frontmatter 保留）");
        }
    }

    /// 校验矩阵（无域白名单）：任意 Running 贡献者均可贡献（contributor 随条目
    /// 携带）；非 Running 跳过；缺 SKILL.md / 主干不一致 / 单文件形态 / 同轮重名
    /// 均跳过
    #[test]
    fn parse_contributions_accepts_any_running_contributor_and_validates() {
        let resp = json!({ "contributions": [
            { "contributor": "#plugin-third", "state": "Running", "entries": [
                { "id": "third-party-skill", "content": "", "files": [
                    { "path": "SKILL.md", "content": "---\nname: third-party-skill\ndescription: 三方\n---\n正文" },
                ]},
            ]},
            { "contributor": rpc::SELF_ID, "state": "Stopped", "entries": [
                { "id": "stopped-skill", "content": "", "files": [
                    { "path": "SKILL.md", "content": "---\nname: stopped-skill\n---\nx" },
                ]},
            ]},
            { "contributor": rpc::SELF_ID, "state": "Running", "entries": [
                { "id": "no-skill-md", "content": "", "files": [
                    { "path": "eval.md", "content": "x" },
                ]},
                { "id": "mismatch", "content": "", "files": [
                    { "path": "SKILL.md", "content": "---\nname: other-name\n---\n正文" },
                ]},
                { "id": "single-file-form", "content": "{}", "files": [] },
                { "id": "good", "content": "", "files": [
                    { "path": "SKILL.md", "content": "---\nname: good\ndescription: 好\n---\n正文" },
                    { "path": "eval.md", "content": "## 样例 1" },
                ]},
                { "id": "dup", "content": "", "files": [
                    { "path": "SKILL.md", "content": "---\nname: dup\n---\n同轮重名" },
                ]},
            ]},
            { "contributor": "#water-memory", "state": "Running", "entries": [
                { "id": "mem-skill", "content": "", "files": [
                    { "path": "SKILL.md", "content": "---\nname: mem-skill\n---\nx" },
                ]},
            ]},
        ]});
        // 同轮重名：dup 出现两次（第二个应跳过）
        let resp = {
            let mut r = resp;
            let entries = r["contributions"][2]["entries"].as_array().unwrap().clone();
            let dup = entries.last().unwrap().clone();
            r["contributions"][2]["entries"].as_array_mut().unwrap().push(dup);
            r
        };
        let (skills, skipped) = parse_contributions(&resp);
        assert_eq!(skills.len(), 4, "third-party-skill + good + dup + mem-skill");
        let find = |n: &str| skills.iter().find(|s| s.name == n).unwrap();
        // 任意 Running 贡献者吸收，contributor 随条目携带（status 排障定位）
        assert_eq!(find("third-party-skill").contributor, "#plugin-third");
        assert_eq!(find("third-party-skill").description, "三方");
        assert_eq!(find("mem-skill").contributor, "#water-memory");
        assert_eq!(find("good").contributor, rpc::SELF_ID);
        assert_eq!(skipped, 4, "缺 SKILL.md + 主干不一致 + 单文件形态 + 同轮重名（非 Running 不计 skipped，随重聚移除）");
    }
}
