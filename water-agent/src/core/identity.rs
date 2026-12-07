// ── agent:identity 注册段内容（M2.5 第二步：逐字迁自 water-context budget.rs）──
// 身份是 agent 域数据（未公开的设计文档 §3.2 迁移清单——"budget.rs 身份段文案迁
// agent"）；context 只管段壳/排序/cap。等价性红线：context/build 产出的 system
// 首段与迁移前逐字一致（快照测试锁定）。
//
// 2026-11-25（persona 只替换身份句，内部计划）：
// 定义 persona 非空时只替换本段的身份句；目录说明/运行环境/规则行对所有 agent
// 保留。此前 persona 在 loop 侧整体覆盖 context 产出的 system，身份段与其后的
// AGENTS.md/skills/memory 段一并不达模型。其余段自本修订起由各定义
// context.params 的装配开关决定（skillsEnabled/memoryEnabled/agentsMdCap）。

/// 缺省身份句（persona 为空时的可替换头部）
const DEFAULT_IDENTITY_SENTENCE: &str =
    "你是 Melon Work 内置的 AI 编程助手 water。你可以使用工具读取/编辑工作区代码、执行命令。";

/// 身份段可替换头部：turn 开始时写入会话句柄，render 回调按会话取。
/// persona=定义手册（空=缺省身份句）；spawned=子代理——规则行不引导派 task
/// 诊断（diagnose 自动派发仅主 turn；子代理派生深度=1，task 入口即拒）
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct IdentityPrompt {
    pub persona: String,
    pub spawned: bool,
}

/// bash 工具实际 shell 的提示词描述（与 #water-tools builtin/bash.rs shell_wrap 同源，防漂移）
fn shell_description() -> &'static str {
    if cfg!(windows) {
        "Windows（bash 工具经 cmd.exe /c 执行，命令需用 cmd 语法）"
    } else {
        "Unix（bash 工具经 bash -c 执行）"
    }
}

/// 目录说明：主目录（相对路径基准）/ 无目录（绝对路径可用，相对路径需先设目录）/
/// 附加目录（仅绝对路径）。无目录文案与 #water-tools rootless 行为同口径
/// （2026-11-02 可用性第一：fs_tools 绝对路径透传、query_tools 须显式作用域参数）
fn dir_line(root_path: &str) -> String {
    if root_path.is_empty() {
        "本会话未绑定项目目录：read/write/edit 请用绝对路径；glob/grep 须给出 path、git 须给出 repo（绝对路径）；bash 照常可用。需要以相对路径操作时，请先为会话设置项目目录。\n".to_string()
    } else {
        format!("当前工作区根目录：{root}（read/write/edit/glob/grep 的相对路径均以此为基准）。\n", root = root_path)
    }
}

fn extra_line(additional_roots: &[String]) -> String {
    if additional_roots.is_empty() {
        String::new()
    } else {
        format!("附加可访问目录（仅绝对路径访问）：{list}。\n", list = additional_roots.join("、"))
    }
}

/// 规则行：三层错误处理协议（2026-10-14 死锁复盘：错误必须被处理，不允许静默绕过）。
/// 子代理变体不引导 [diagnose]/task——诊断报告不会投给子代理；并补「上下文不足」
/// 处理顺序（内部计划 M1）：先自行查阅（工作区文件；工具面含会话工具时可读
/// 父会话——任务书首行给了指针），仍不足在报告里写明缺什么，由主代理续作补充
fn rules_line(spawned: bool) -> &'static str {
    if spawned {
        "规则：写操作前确保已理解现有代码；工具失败按分类处理——普通失败读错误提示自行修正，\
         无法自愈时在报告里如实写明并交回主代理，禁止静默跳过；\
         上下文不足时先自行查阅，仍不足则在报告里写明缺什么，不要凭空假设；完成时用简洁中文总结改动。"
    } else {
        "规则：写操作前确保已理解现有代码；工具失败按分类处理——普通失败读错误提示自行修正，\
         【环境缺失】或机制类失败参考 [diagnose] 诊断报告修复（无报告时可派 task 工具诊断），\
         无法自愈时向用户明确提出方案，禁止静默跳过；完成时用简洁中文总结改动。"
    }
}

fn compose(head: &str, spawned: bool, root_path: &str, additional_roots: &[String]) -> String {
    format!(
        "{head}\n{dir_line}{extra_line}运行环境：{env}\n{rules}",
        dir_line = dir_line(root_path),
        extra_line = extra_line(additional_roots),
        env = shell_description(),
        rules = rules_line(spawned),
    )
}

/// 身份段文案（context system 首段内容）：身份句 + 目录说明 + 运行环境 + 规则行。
/// persona 为空时的形态；主目录存在且无附加目录时文案与历史逐字一致（快照红线）。
pub fn identity_section(root_path: &str, additional_roots: &[String]) -> String {
    compose(DEFAULT_IDENTITY_SENTENCE, false, root_path, additional_roots)
}

/// 身份段文案（定义驱动）：persona 非空替换身份句，其余三部分不变
pub fn identity_section_for(prompt: &IdentityPrompt, root_path: &str, additional_roots: &[String]) -> String {
    let persona = prompt.persona.trim();
    let head = if persona.is_empty() { DEFAULT_IDENTITY_SENTENCE } else { persona };
    compose(head, prompt.spawned, root_path, additional_roots)
}

/// contextSection/render 回调产出（context → 本插件拉取身份段内容）。
/// identity=None（会话无在执 turn 的句柄或尚未写入）回落缺省身份句
pub fn render_response(
    root_path: &str,
    additional_roots: &[String],
    identity: Option<&IdentityPrompt>,
) -> serde_json::Value {
    let content = match identity {
        Some(prompt) => identity_section_for(prompt, root_path, additional_roots),
        None => identity_section(root_path, additional_roots),
    };
    serde_json::json!({
        "content": content,
        "degraded": false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 迁移等价性红线：快照字符串硬编码——不复用 format 机器，防文案漂移。
    /// 2026-10-14 规则行更新（三层错误处理协议）——快照同步演进。
    /// 2026-11-25 persona 只替换身份句：persona 为空的有目录形态逐字不变。
    #[test]
    fn identity_section_snapshot_equivalence() {
        let s = identity_section("F:/learn/rust/learn1", &[]);
        let expected = if cfg!(windows) {
            "你是 Melon Work 内置的 AI 编程助手 water。你可以使用工具读取/编辑工作区代码、执行命令。\n\
             当前工作区根目录：F:/learn/rust/learn1（read/write/edit/glob/grep 的相对路径均以此为基准）。\n\
             运行环境：Windows（bash 工具经 cmd.exe /c 执行，命令需用 cmd 语法）\n\
             规则：写操作前确保已理解现有代码；工具失败按分类处理——普通失败读错误提示自行修正，\
             【环境缺失】或机制类失败参考 [diagnose] 诊断报告修复（无报告时可派 task 工具诊断），\
             无法自愈时向用户明确提出方案，禁止静默跳过；完成时用简洁中文总结改动。"
        } else {
            "你是 Melon Work 内置的 AI 编程助手 water。你可以使用工具读取/编辑工作区代码、执行命令。\n\
             当前工作区根目录：F:/learn/rust/learn1（read/write/edit/glob/grep 的相对路径均以此为基准）。\n\
             运行环境：Unix（bash 工具经 bash -c 执行）\n\
             规则：写操作前确保已理解现有代码；工具失败按分类处理——普通失败读错误提示自行修正，\
             【环境缺失】或机制类失败参考 [diagnose] 诊断报告修复（无报告时可派 task 工具诊断），\
             无法自愈时向用户明确提出方案，禁止静默跳过；完成时用简洁中文总结改动。"
        };
        assert_eq!(s, expected);
        // rootPath 插值 + render 回调形状（identity 缺席回落缺省身份句）
        let s2 = identity_section("/home/u/proj", &[]);
        assert!(s2.contains("当前工作区根目录：/home/u/proj"));
        let resp = render_response("/r", &[], None);
        assert_eq!(resp["degraded"], serde_json::json!(false));
        assert_eq!(resp["content"], serde_json::json!(identity_section("/r", &[])));
    }

    /// persona 只替换身份句：目录说明/运行环境/规则行照旧跟在手册之后
    #[test]
    fn persona_replaces_only_identity_sentence() {
        let prompt = IdentityPrompt { persona: "你是 water 的协调 agent。".into(), spawned: false };
        let s = identity_section_for(&prompt, "D:/proj", &["E:/docs".into()]);
        assert!(s.starts_with("你是 water 的协调 agent。\n当前工作区根目录：D:/proj"), "{s}");
        assert!(s.contains("附加可访问目录（仅绝对路径访问）：E:/docs"));
        assert!(s.contains("运行环境："));
        // 主 turn 规则行不变（diagnose 协议照旧）
        assert!(s.contains("参考 [diagnose] 诊断报告修复（无报告时可派 task 工具诊断）"));
        assert!(!s.contains("Melon Work 内置的 AI 编程助手"), "缺省身份句被手册取代");
        // 手册尾部空白不产生空行
        let trailing = IdentityPrompt { persona: "手册。\n".into(), spawned: false };
        let s2 = identity_section_for(&trailing, "D:/proj", &[]);
        assert!(s2.starts_with("手册。\n当前工作区根目录"), "{s2:?}");
        // 空 persona 等价缺省形态
        assert_eq!(identity_section_for(&IdentityPrompt::default(), "D:/proj", &[]), identity_section("D:/proj", &[]));
    }

    /// 子代理规则行：不引导 [diagnose]/task（诊断报告不投子代理、task 入口即拒），
    /// 「禁止静默跳过」协议保留
    #[test]
    fn spawned_rules_do_not_direct_task_dispatch() {
        let prompt = IdentityPrompt { persona: "探索手册".into(), spawned: true };
        let s = identity_section_for(&prompt, "D:/proj", &[]);
        assert!(s.starts_with("探索手册\n当前工作区根目录：D:/proj"));
        assert!(!s.contains("task 工具诊断"));
        assert!(!s.contains("[diagnose]"));
        assert!(s.contains("无法自愈时在报告里如实写明并交回主代理，禁止静默跳过"));
        // 「上下文不足」处理顺序（M1）：子代理规则行有，主 turn 没有
        assert!(s.contains("上下文不足时先自行查阅，仍不足则在报告里写明缺什么，不要凭空假设"));
        // 主 turn 形态不受影响
        let main = identity_section_for(&IdentityPrompt { persona: "主手册".into(), spawned: false }, "D:/proj", &[]);
        assert!(main.contains("可派 task 工具诊断") && !main.contains("交回主代理"));
        assert!(!main.contains("上下文不足时先自行查阅"), "主 turn 规则行不变");
    }

    /// 工作会话模式：无目录文案与 #water-tools rootless 行为同口径（绝对路径可用，
    /// 非旧「文件类工具不可用」）与附加目录行
    #[test]
    fn identity_section_workspace_free_and_additional_roots() {
        // 无目录：不出现根目录行，说明绝对路径可用与显式作用域参数
        let s = identity_section("", &[]);
        assert!(!s.contains("当前工作区根目录"));
        assert!(s.contains("未绑定项目目录"));
        assert!(s.contains("read/write/edit 请用绝对路径"));
        assert!(!s.contains("文件类工具不可用"), "旧文案与 2026-11-02 rootless 放行矛盾");
        assert!(s.contains("运行环境"), "其余段落保留");
        // persona 形态下无目录文案同样生效
        let p = identity_section_for(&IdentityPrompt { persona: "手册".into(), spawned: false }, "", &[]);
        assert!(p.starts_with("手册\n本会话未绑定项目目录"));
        // 有目录 + 附加目录：根目录行照旧 + 附加目录行（仅绝对路径）
        let s2 = identity_section("D:/proj", &["E:/docs".into(), "F:/refs/api".into()]);
        assert!(s2.contains("当前工作区根目录：D:/proj"));
        assert!(s2.contains("附加可访问目录（仅绝对路径访问）：E:/docs、F:/refs/api"));
        // 无目录 + 附加目录是非法组合（session/new 已拦），文案上附加行仍会拼出（防御不误导）
        let s3 = identity_section("", &["E:/x".into()]);
        assert!(s3.contains("附加可访问目录"));
    }
}
