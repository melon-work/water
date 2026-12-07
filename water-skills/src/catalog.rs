// ── Skill 系统（未公开的设计文档 §7.4 + 未公开的设计文档 §3）：三级来源链 +
//    同名遮蔽 + 按需加载 + 清单段预算降级 ──
//
// 来源链（优先级 1→3）：project <root>/.water/skills/ > user <data_dir>/skills/
// > contributed 贡献目录树形条目（contributes/skills/<name>/SKILL.md——v1.1 起
// 取代编译内置，去 include_str!；contributed 条目由 contrib.rs 从
// info/contributions 聚合并注入，任意 Running 贡献者可贡献——无域白名单，
// 信任边界 = 插件安装）。同名技能高优先级覆盖低优先级；被遮蔽条目不消失
// ——scan_all 保留并标注 shadowed_by（status 可见），有效目录
//（list_skills/catalog/skill_use）只见最高优先级命中。
//
// disable 按技能名生效（#core-config private section "skills" 落盘，经
// skills/setDisabled 写入）：同名所有来源一并禁出有效目录/加载/执行——
// 禁用胜者不让被遮蔽条目复活；要只禁某一来源，用改名副本遮蔽。

use std::collections::HashSet;
use std::path::Path;

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillInfo {
    pub name: String,
    pub description: String,
    pub source: SkillSource,
    /// 被更高优先级来源遮蔽时的胜出来源（仅 status 视图携带；有效目录不含此字段）
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shadowed_by: Option<SkillSource>,
    /// 按名禁用命中（status 可见；有效目录/加载/执行全部禁出）
    pub disabled: bool,
    /// 贡献者实体 ID（仅 contributed 条目携带——多贡献者定位/排障用）
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contributor: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub enum SkillSource { Project, User, Contributed }

/// 贡献目录树形条目解析产物（contrib.rs parse_contributions 输出；catalog
/// 只消费不构造——contributed 级内容随贡献者插件分发，对管理器只读）
#[derive(Debug, Clone)]
pub struct ContributedSkill {
    pub name: String,
    pub description: String,
    pub body: String,
    /// 贡献者实体 ID（status 展示与白名单审计用）
    pub contributor: String,
}

/// description 质量上限（未公开的设计文档 §7：超限 warn 不拒载——降级风险可见于 status）
const MAX_DESCRIPTION_CHARS: usize = 250;

/// frontmatter 解析（name/description）
pub fn parse_frontmatter(content: &str) -> Option<(String, String)> {
    let mut parts = content.splitn(3, "---");
    parts.next()?;
    let fm = parts.next()?;
    let mut name = String::new();
    let mut desc = String::new();
    for line in fm.lines() {
        let line = line.trim();
        if let Some(v) = line.strip_prefix("name:") { name = v.trim().to_string(); }
        if let Some(v) = line.strip_prefix("description:") { desc = v.trim().to_string(); }
    }
    if name.is_empty() { return None; }
    Some((name, desc))
}

/// 单目录扫描：<dir>/<name>/SKILL.md 逐条解析（目录不可达 = 空清单，不报错）。
/// P1 缓存修订：read_dir 枚举序无契约保证（文件系统实现相关），显式按名排序——
/// 枚举序漂移会改写 system 的 skills 段使缓存全灭
fn scan_dir(dir: &Path) -> Vec<(String, String)> {
    let mut out = Vec::new();
    if let Ok(rd) = std::fs::read_dir(dir) {
        for e in rd.flatten() {
            let skill_md = e.path().join("SKILL.md");
            if let Ok(content) = std::fs::read_to_string(&skill_md) {
                if let Some((n, d)) = parse_frontmatter(&content) {
                    out.push((n, d));
                }
            }
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

/// 三级链全量扫描（含被遮蔽/被禁用条目，status 视图）。
/// 输出顺序：project → user → contributed；同名低优先级条目带 shadowed_by =
/// 胜出来源（如 contributed 同时被 project/user 遮蔽时标注 project——胜者）；
/// disabled 按名标注同名所有条目。
pub fn scan_all(
    root: &str,
    user_dir: &Path,
    contributed: &[ContributedSkill],
    disabled: &HashSet<String>,
) -> Vec<SkillInfo> {
    // (name, description, contributor)——contributor 仅 contributed 级携带。
    // project 层守卫：root 为空（未打开项目——status 管理面容许）时跳过，
    // 不得退化为 `.water/skills` 相对路径误扫进程 CWD。
    let tiers: Vec<(Vec<(String, String, Option<String>)>, SkillSource)> = vec![
        (if root.is_empty() { Vec::new() } else { scan_dir(&Path::new(root).join(".water").join("skills")) }
            .into_iter().map(|(n, d)| (n, d, None)).collect(), SkillSource::Project),
        (scan_dir(user_dir)
            .into_iter().map(|(n, d)| (n, d, None)).collect(), SkillSource::User),
        (contributed.iter()
            .map(|c| (c.name.clone(), c.description.clone(), Some(c.contributor.clone())))
            .collect(), SkillSource::Contributed),
    ];
    let mut winner: std::collections::HashMap<String, SkillSource> = std::collections::HashMap::new();
    let mut out: Vec<SkillInfo> = Vec::new();
    for (entries, source) in tiers {
        for (name, desc, contributor) in entries {
            if desc.chars().count() > MAX_DESCRIPTION_CHARS {
                tracing::warn!(
                    "#water-skills: 技能 '{}'（{:?}）description 超 {} 字符——降级风险可见于 skills/status",
                    name, source, MAX_DESCRIPTION_CHARS
                );
            }
            let shadowed_by = winner.get(&name).copied();
            let is_disabled = disabled.contains(&name);
            out.push(SkillInfo { name, description: desc, source, shadowed_by, disabled: is_disabled, contributor });
            if shadowed_by.is_none() {
                winner.insert(out.last().unwrap().name.clone(), source);
            }
        }
    }
    out
}

/// 有效目录（遮蔽 + 禁用过滤后；catalog 段与 skill_use 的可见面）
pub fn list_skills(
    root: &str,
    user_dir: &Path,
    contributed: &[ContributedSkill],
    disabled: &HashSet<String>,
) -> Vec<SkillInfo> {
    scan_all(root, user_dir, contributed, disabled)
        .into_iter()
        .filter(|s| s.shadowed_by.is_none() && !s.disabled)
        .collect()
}

/// 加载 Skill 正文（skill 工具调用）：project → user → contributed，返回命中来源。
/// 禁用检查归调用方（facade：load/executeTool 先查禁用名单再回落到此）
pub fn load_skill(
    root: &str,
    user_dir: &Path,
    contributed: &[ContributedSkill],
    name: &str,
) -> Option<(String, SkillSource)> {
    // 与 scan_all 同款守卫：root 空时不做 project 查找（防相对路径误读 CWD）
    if !root.is_empty() {
        let proj = Path::new(root).join(".water").join("skills").join(name).join("SKILL.md");
        if let Ok(content) = std::fs::read_to_string(&proj) {
            return Some((content, SkillSource::Project));
        }
    }
    let user = user_dir.join(name).join("SKILL.md");
    if let Ok(content) = std::fs::read_to_string(&user) {
        return Some((content, SkillSource::User));
    }
    contributed.iter()
        .find(|c| c.name == name)
        .map(|c| (c.body.clone(), SkillSource::Contributed))
}

/// token 估算（与 water-context budget.rs 同源双比率：CJK×1.2 + 其他×0.35——
/// 与 context 侧同口径才可比，status 的 catalogTokensEstimate 对齐同一刻度）
fn estimate_tokens(text: &str) -> usize {
    let mut cjk = 0usize;
    let mut other = 0usize;
    for ch in text.chars() {
        if ('\u{4E00}'..='\u{9FFF}').contains(&ch) || ('\u{3000}'..='\u{303F}').contains(&ch) {
            cjk += 1;
        } else {
            other += 1;
        }
    }
    (cjk as f64 * 1.2 + other as f64 * 0.35).ceil() as usize
}

/// 有效目录 metadata 合计 token 估算（未公开的设计文档 §4：status 的成本账——
/// 不变量 catalogTokensEstimate > 500（context v2 预算）时 status 可见）
pub fn catalog_tokens_estimate(skills: &[SkillInfo]) -> usize {
    let mut text = String::new();
    for sk in skills {
        text.push_str(&format!("- {}（{:?}）: {}\n", sk.name, sk.source, sk.description));
    }
    estimate_tokens(&text)
}

/// system prompt 的 Skill 清单段（有效目录）
/// 批1（未公开的设计文档 §1.4，ZCode 式预算降级）：description ≤250 字符截断 + 全段共享
/// 预算（≈500 token，chars/3 保守口径）；超预算降级为仅技能名（保触发省元数据——
/// ZCode 实测教训：超预算不降级则自动触发率骤降）
pub fn catalog_section(
    root: &str,
    user_dir: &Path,
    contributed: &[ContributedSkill],
    disabled: &HashSet<String>,
) -> Option<String> {
    const SECTION_CHAR_BUDGET: usize = 1_500;
    let skills = list_skills(root, user_dir, contributed, disabled);
    if skills.is_empty() { return None; }
    let mut full = String::from("<available-skills>\n当任务匹配以下 Skill 场景时，调用 skill_use 工具加载对应操作手册：\n");
    for sk in &skills {
        let desc: String = sk.description.chars().take(MAX_DESCRIPTION_CHARS).collect();
        let desc = if sk.description.chars().count() > MAX_DESCRIPTION_CHARS {
            format!("{desc}…")
        } else { desc };
        full.push_str(&format!("- {}（{:?}）: {}\n", sk.name, sk.source, desc));
    }
    full.push_str("</available-skills>");
    if full.chars().count() <= SECTION_CHAR_BUDGET {
        return Some(full);
    }
    let mut s = String::from("<available-skills>\n当任务匹配以下 Skill 场景时，调用 skill_use 工具加载对应操作手册：\n（清单超预算，仅列名称——用 skill_use 按名加载）\n");
    for sk in &skills {
        s.push_str(&format!("- {}（{:?}）\n", sk.name, sk.source));
    }
    s.push_str("</available-skills>");
    Some(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 空 user 目录（不存在路径）——只测 project/contributed 两级行为
    fn no_user(root: &std::path::Path) -> std::path::PathBuf {
        root.join("no-user-skills")
    }

    fn no_disabled() -> HashSet<String> { HashSet::new() }

    /// 测试用贡献集：镜像真实自贡献两技能（explore-codebase / code-review）
    fn test_contributed() -> Vec<ContributedSkill> {
        vec![
            ContributedSkill {
                name: "explore-codebase".into(),
                description: "系统性探索陌生代码区域".into(),
                body: "# 探索代码库\n正文".into(),
                contributor: "#water-skills".into(),
            },
            ContributedSkill {
                name: "code-review".into(),
                description: "审查代码变更".into(),
                body: "# 代码审查\n正文".into(),
                contributor: "#water-skills".into(),
            },
        ]
    }

    #[test]
    fn frontmatter_parse() {
        let (n, d) = parse_frontmatter("---\nname: x\ndescription: 描述 y\n---\n\n正文").unwrap();
        assert_eq!(n, "x");
        assert_eq!(d, "描述 y");
        assert!(parse_frontmatter("没有 frontmatter").is_none());
    }

    #[test]
    fn contributed_skills_listed_and_loadable() {
        let root = "D:\\nonexistent-root";
        let contributed = test_contributed();
        let skills = list_skills(root, &no_user(Path::new(root)), &contributed, &no_disabled());
        assert!(skills.iter().any(|s| s.name == "explore-codebase" && s.source == SkillSource::Contributed));
        assert!(skills.iter().any(|s| s.name == "code-review"));
        let (body, source) = load_skill(root, &no_user(Path::new(root)), &contributed, "explore-codebase").unwrap();
        assert!(body.contains("探索代码库"));
        assert_eq!(source, SkillSource::Contributed);
        assert!(load_skill(root, &no_user(Path::new(root)), &contributed, "ghost").is_none());
    }

    #[test]
    fn empty_root_skips_project_tier_but_keeps_user_and_contributed() {
        // 管理面无项目（root=""）：project 层必须为空（不得退化为相对路径
        // 误扫进程 CWD），user/contributed 照常供出与加载
        let tmp = tempfile::tempdir().unwrap();
        let user_dir = tmp.path().join("user-skills");
        write_skill(&user_dir, "commit-style", "提交风格", "# 提交\n用户正文");
        let contributed = test_contributed();
        let all = scan_all("", &user_dir, &contributed, &no_disabled());
        assert!(all.iter().all(|s| s.source != SkillSource::Project), "root 空时不得出现 project 条目");
        assert!(all.iter().any(|s| s.name == "commit-style" && s.source == SkillSource::User));
        assert!(all.iter().any(|s| s.name == "explore-codebase" && s.source == SkillSource::Contributed));
        let (body, source) = load_skill("", &user_dir, &contributed, "commit-style").unwrap();
        assert!(body.contains("用户正文"));
        assert_eq!(source, SkillSource::User);
        assert!(load_skill("", &user_dir, &contributed, "my-skill").is_none());
    }

    #[test]
    fn project_skill_overrides_and_catalog() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join(".water").join("skills").join("my-skill");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("SKILL.md"), "---\nname: my-skill\ndescription: 项目自定义\n---\n\n项目正文").unwrap();
        let contributed = test_contributed();
        let skills = list_skills(tmp.path().to_str().unwrap(), &no_user(tmp.path()), &contributed, &no_disabled());
        assert!(skills.iter().any(|s| s.name == "my-skill" && s.source == SkillSource::Project));
        let (body, source) = load_skill(tmp.path().to_str().unwrap(), &no_user(tmp.path()), &contributed, "my-skill").unwrap();
        assert!(body.contains("项目正文"));
        assert_eq!(source, SkillSource::Project);
        let catalog = catalog_section(tmp.path().to_str().unwrap(), &no_user(tmp.path()), &contributed, &no_disabled()).unwrap();
        assert!(catalog.contains("my-skill"));
        assert!(catalog.contains("explore-codebase"));
    }

    #[test]
    fn catalog_description_truncated_and_budget_degrades() {
        // 批1：单条 description 超 250 字符 → 截断加省略号
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join(".water").join("skills").join("long-skill");
        std::fs::create_dir_all(&dir).unwrap();
        let long_desc = "描".repeat(400);
        std::fs::write(dir.join("SKILL.md"),
            format!("---\nname: long-skill\ndescription: {long_desc}\n---\n\n正文")).unwrap();
        let contributed = test_contributed();
        let catalog = catalog_section(tmp.path().to_str().unwrap(), &no_user(tmp.path()), &contributed, &no_disabled()).unwrap();
        assert!(catalog.contains("…"), "超长 description 应截断");
        assert!(!catalog.contains(&"描".repeat(300)), "不应包含完整超长描述");

        // 全段超预算（多条长描述挤爆 1500 字符）→ 降级仅名字
        for i in 0..8 {
            let d = tmp.path().join(".water").join("skills").join(format!("s{i}"));
            std::fs::create_dir_all(&d).unwrap();
            std::fs::write(d.join("SKILL.md"),
                format!("---\nname: s{i}\ndescription: {}\n---\n\n正文", "很长".repeat(200))).unwrap();
        }
        let degraded = catalog_section(tmp.path().to_str().unwrap(), &no_user(tmp.path()), &contributed, &no_disabled()).unwrap();
        assert!(degraded.contains("仅列名称"), "超预算应降级：{}", &degraded[..120.min(degraded.len())]);
        assert!(degraded.contains("- s0（Project）"));
        assert!(!degraded.contains("很长".repeat(100).as_str()));
    }

    // ── design-v2 批1：三级来源链 + 遮蔽 + source 返回 + 成本估算 ──

    fn write_skill(base: &Path, name: &str, desc: &str, body: &str) {
        let dir = base.join(name);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("SKILL.md"),
            format!("---\nname: {name}\ndescription: {desc}\n---\n\n{body}")).unwrap();
    }

    #[test]
    fn three_level_shadowing() {
        let root_tmp = tempfile::tempdir().unwrap();
        let user_tmp = tempfile::tempdir().unwrap();
        let root = root_tmp.path().to_str().unwrap();
        let user_dir = user_tmp.path();
        let contributed = test_contributed();

        // 三级同名：project/user 各建 explore-codebase（遮蔽 contributed）；user 独有 u1
        write_skill(&root_tmp.path().join(".water").join("skills"), "explore-codebase", "项目版探索", "项目正文");
        write_skill(user_dir, "explore-codebase", "用户版探索", "用户正文");
        write_skill(user_dir, "u1", "用户独有", "u1 正文");

        let all = scan_all(root, user_dir, &contributed, &no_disabled());
        let find = |n: &str, s: SkillSource| all.iter().find(|x| x.name == n && x.source == s);

        // project explore-codebase 有效（最高优先级胜出）
        let proj = find("explore-codebase", SkillSource::Project).unwrap();
        assert!(proj.shadowed_by.is_none());
        // user/contributed 同名条目被遮蔽，标注胜者 = project
        assert_eq!(find("explore-codebase", SkillSource::User).unwrap().shadowed_by, Some(SkillSource::Project));
        assert_eq!(find("explore-codebase", SkillSource::Contributed).unwrap().shadowed_by, Some(SkillSource::Project));
        // 独有条目无遮蔽
        assert!(find("u1", SkillSource::User).unwrap().shadowed_by.is_none());
        // 未遮蔽的 contributed 正常
        assert_eq!(find("code-review", SkillSource::Contributed).unwrap().shadowed_by, None);

        // 有效目录：同名只留 project 版（catalog 可见面）
        let eff = list_skills(root, user_dir, &contributed, &no_disabled());
        assert_eq!(eff.iter().filter(|s| s.name == "explore-codebase").count(), 1);
        assert_eq!(eff[0].source, SkillSource::Project);
        assert!(eff.iter().any(|s| s.name == "u1"));

        // load 按链回落并报来源
        let (body, s) = load_skill(root, user_dir, &contributed, "explore-codebase").unwrap();
        assert_eq!(s, SkillSource::Project);
        assert!(body.contains("项目正文"));

        // user 遮蔽 contributed（无 project 参与时）
        let root2 = tempfile::tempdir().unwrap();
        let user2 = tempfile::tempdir().unwrap();
        write_skill(user2.path(), "code-review", "用户版审查", "用户审查正文");
        let all2 = scan_all(root2.path().to_str().unwrap(), user2.path(), &contributed, &no_disabled());
        assert_eq!(
            all2.iter().find(|x| x.name == "code-review" && x.source == SkillSource::Contributed).unwrap().shadowed_by,
            Some(SkillSource::User));
        let (body, s) = load_skill(root2.path().to_str().unwrap(), user2.path(), &contributed, "code-review").unwrap();
        assert_eq!(s, SkillSource::User);
        assert!(body.contains("用户审查正文"));
    }

    // ── disable 按名生效：同名所有来源一并禁出；胜者被禁不让被遮蔽条目复活 ──

    #[test]
    fn disable_is_name_scoped_and_blocks_resurrection() {
        let root_tmp = tempfile::tempdir().unwrap();
        let user_tmp = tempfile::tempdir().unwrap();
        let root = root_tmp.path().to_str().unwrap();
        let contributed = test_contributed();
        // project 遮蔽 contributed（同名 explore-codebase）
        write_skill(&root_tmp.path().join(".water").join("skills"), "explore-codebase", "项目版探索", "项目正文");

        let mut disabled = HashSet::new();
        disabled.insert("explore-codebase".to_string());

        // status 视图：同名两条目均标 disabled（可见性保留）
        let all = scan_all(root, user_tmp.path(), &contributed, &disabled);
        for x in all.iter().filter(|s| s.name == "explore-codebase") {
            assert!(x.disabled, "同名所有来源一并标注（source={:?}）", x.source);
        }
        assert!(!all.iter().find(|s| s.name == "code-review").unwrap().disabled);

        // 有效目录：被禁名字整体缺席——被遮蔽的 contributed 版不得复活
        let eff = list_skills(root, user_tmp.path(), &contributed, &disabled);
        assert!(eff.iter().filter(|s| s.name == "explore-codebase").count() == 0, "禁用胜者不让被遮蔽条目复活");
        assert!(eff.iter().any(|s| s.name == "code-review"));

        // catalog 段同样禁出
        let catalog = catalog_section(root, user_tmp.path(), &contributed, &disabled).unwrap();
        assert!(!catalog.contains("explore-codebase"));
        assert!(catalog.contains("code-review"));
    }

    #[test]
    fn catalog_tokens_estimate_counts_effective_metadata() {
        assert_eq!(catalog_tokens_estimate(&[]), 0);
        // 纯 ASCII metadata：估算 ≈ chars×0.35（与 context 双比率同口径）
        let skills = vec![SkillInfo {
            name: "aaaa".into(), description: "bbbb".into(),
            source: SkillSource::Project, shadowed_by: None, disabled: false, contributor: None,
        }];
        assert!(catalog_tokens_estimate(&skills) > 0);
        // 更多条目 → 估算单调不减
        let more = vec![skills[0].clone(), SkillInfo {
            name: "cccc".into(), description: "dddd".into(),
            source: SkillSource::Contributed, shadowed_by: None, disabled: false,
            contributor: Some("#water-skills".into()),
        }];
        assert!(catalog_tokens_estimate(&more) > catalog_tokens_estimate(&skills));
    }

    #[test]
    fn description_over_limit_warns_but_loads() {
        // 未公开的设计文档 §7：description >250 字符 → warn 不拒载（仍列出、仍可加载）
        let tmp = tempfile::tempdir().unwrap();
        write_skill(&tmp.path().join(".water").join("skills"), "big", &"字".repeat(300), "正文");
        let skills = list_skills(tmp.path().to_str().unwrap(), &no_user(tmp.path()), &test_contributed(), &no_disabled());
        assert!(skills.iter().any(|s| s.name == "big"), "超限 warn 不拒载");
        assert!(load_skill(tmp.path().to_str().unwrap(), &no_user(tmp.path()), &test_contributed(), "big").is_some());
    }
}
