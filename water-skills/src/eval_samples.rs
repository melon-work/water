//! 贡献技能评测样例（未公开的设计文档 §7 评测样例 / §9 批3）：欠触发回归用例入库。
//!
//! 样例 = "给定中文提示词，期望模型读 system `<available-skills>` 段的 description
//! 后首选 `skill_use{name=<技能>}`"。欠触发（under-trigger）是这类机制的主要
//! 失效模式，故样例提示词一律不出现技能名字面（真实欠触发场景：用户说事不说
//! 机制）。eval.md 随 SKILL.md 同目录存放（contributes/skills/<name>/ 树形条目
//! 内），include_str! 编译期嵌入——仅测试编译，文件缺失/改名直接编译失败。
//!
//! 本模块只做入库与静态校验（格式齐全 / 名单一致 / 欠触发约束 / 条数 2–3）；
//! 触发命中本身的评判属于真模型评测 harness（仿 test-tools/
//! test_water_context_v2_ab.py 的 A/B 形态）——mock 关键词路由按"技能"关键词
//! 回放 skill_use，对欠触发回归无评判力，不做 planc 扩展（取舍见 design-v2
//! §9 批3 注记）。

/// 样例文件清单（技能名 → eval.md）。新增贡献技能时须同步登记——
/// 漏登记/错登记由 eval_files_cover_contributed_catalog 测试兜底（与贡献
/// catalog 名单双向一致）。
const EVAL_FILES: &[(&str, &str)] = &[
    ("code-review", include_str!("../contributes/skills/code-review/eval.md")),
    ("contribute-water-skills", include_str!("../contributes/skills/contribute-water-skills/eval.md")),
    ("explore-codebase", include_str!("../contributes/skills/explore-codebase/eval.md")),
];

/// 单条评测样例（eval.md 中一个 `## 样例 N` 小节）
#[derive(Debug)]
struct EvalSample {
    prompt: String,
    expect_skill: String,
    note: String,
}

/// eval.md 解析：`## ` 起一个小节；节内字段行以 `- 提示词：` / `- 期望技能：` /
/// `- 写法指引：`（全角冒号）开头取值，其余行（含文件头说明）忽略。
/// 字段缺失以空串占位，由测试校验兜底。
fn parse_eval_md(md: &str) -> Vec<EvalSample> {
    let mut out = Vec::new();
    let mut cur: Option<EvalSample> = None;
    for line in md.lines() {
        if line.starts_with("## ") {
            if let Some(s) = cur.take() { out.push(s); }
            cur = Some(EvalSample { prompt: String::new(), expect_skill: String::new(), note: String::new() });
        } else if let Some(s) = cur.as_mut() {
            let t = line.trim();
            if let Some(v) = t.strip_prefix("- 提示词：") { s.prompt = v.trim().to_string(); }
            if let Some(v) = t.strip_prefix("- 期望技能：") { s.expect_skill = v.trim().to_string(); }
            if let Some(v) = t.strip_prefix("- 写法指引：") { s.note = v.trim().to_string(); }
        }
    }
    if let Some(s) = cur.take() { out.push(s); }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 贡献技能名单（真实贡献目录 → info/contributions 合成响应 →
    /// parse_contributions 同管线；名单即各 SKILL.md frontmatter name 集合）
    fn contributed_catalog_names() -> Vec<String> {
        let resp = crate::contrib::tests::real_dir_response();
        let (skills, _) = crate::contrib::parse_contributions(&resp);
        skills.into_iter().map(|s| s.name).collect()
    }

    /// 名单双向一致：贡献 catalog 每个技能都有 eval.md 入库；EVAL_FILES
    /// 不指向非贡献技能。新增贡献技能忘配样例 → 此测试红。
    #[test]
    fn eval_files_cover_contributed_catalog() {
        let catalog = contributed_catalog_names();
        let files: Vec<&str> = EVAL_FILES.iter().map(|(n, _)| *n).collect();
        for name in &catalog {
            assert!(
                files.contains(&name.as_str()),
                "贡献技能 '{}' 缺 eval.md 入库（在 EVAL_FILES 登记 contributes/skills/{}/eval.md）",
                name, name
            );
        }
        for name in &files {
            assert!(
                catalog.iter().any(|c| c == name),
                "EVAL_FILES 指向非贡献技能 '{}'（样例只覆盖 contributed 级，见 未公开的设计文档 §7）",
                name
            );
        }
    }

    /// 样例静态校验（未公开的设计文档 §7 / §9 批3 验收）：
    /// 字段齐全（提示词/期望技能/写法指引非空）、期望技能 = 所在文件技能且
    /// ∈ 贡献 catalog（与 SKILL.md frontmatter name 一致）、欠触发约束
    /// （提示词不含技能名字面）、条数 2–3。
    #[test]
    fn eval_samples_wellformed_and_under_trigger() {
        let catalog = contributed_catalog_names();
        assert!(!EVAL_FILES.is_empty(), "贡献技能样例清单为空");
        for (skill, md) in EVAL_FILES {
            let samples = parse_eval_md(md);
            assert!(
                (2..=3).contains(&samples.len()),
                "技能 '{}' 样例数 {} 不在 2–3 区间（未公开的设计文档 §7）",
                skill, samples.len()
            );
            for (i, s) in samples.iter().enumerate() {
                assert!(
                    !s.prompt.trim().is_empty(),
                    "技能 '{}' 样例 {} 缺提示词（字段行 `- 提示词：…`）",
                    skill, i + 1
                );
                assert!(
                    !s.expect_skill.trim().is_empty(),
                    "技能 '{}' 样例 {} 缺期望技能字段（字段行 `- 期望技能：…`）",
                    skill, i + 1
                );
                assert!(
                    !s.note.trim().is_empty(),
                    "技能 '{}' 样例 {} 缺写法指引（字段行 `- 写法指引：…`——写法指引随样例沉淀）",
                    skill, i + 1
                );
                assert!(
                    catalog.contains(&s.expect_skill),
                    "技能 '{}' 样例 {} 期望技能 '{}' 不在贡献 catalog（须与 SKILL.md frontmatter name 一致）",
                    skill, i + 1, s.expect_skill
                );
                assert_eq!(
                    s.expect_skill, *skill,
                    "技能 '{}' 的 eval.md 样例 {} 期望技能应为 '{}' 本身（样例按技能分文件）",
                    skill, i + 1, skill
                );
                assert!(
                    !s.prompt.contains(s.expect_skill.as_str()),
                    "技能 '{}' 样例 {} 提示词含技能名字面 '{}'——违反欠触发约束（真实场景用户说事不说机制）",
                    skill, i + 1, s.expect_skill
                );
            }
        }
    }

    /// 解析器冒烟：小节切分与字段提取（含文件头非样例行被忽略）
    #[test]
    fn parse_eval_md_smoke() {
        let md = "# 头部说明\n\n- 用途：说明行不进样例\n\n## 样例 1\n\n- 提示词：甲\n- 期望技能：乙\n- 写法指引：丙\n\n## 样例 2\n\n- 提示词：\n- 期望技能：乙\n";
        let s = parse_eval_md(md);
        assert_eq!(s.len(), 2);
        assert_eq!(s[0].prompt, "甲");
        assert_eq!(s[0].expect_skill, "乙");
        assert_eq!(s[0].note, "丙");
        assert_eq!(s[1].prompt, "", "缺失字段空串占位，由 wellformed 校验兜底");
        assert_eq!(s[1].note, "");
    }
}
