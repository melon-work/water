// ── 装配（Assembly）：显式装配二选一的参数载体（未公开的设计文档 §4.1/§4.3）──
// M1（§10）：现 pipeline 常量参数化——段落开关/caps/keepLast/老化 K/门控全部
// 收敛为本结构的字段；`code` preset 默认值逐字对齐原写死常量（等价性锚点）。
// M2.5 搬家完成：code preset 归 water-agent 贡献（contributes/presets/code.json），
// context 侧零预设——preset 名查注册表（presets.rs 聚合装载），params 覆写由
// preset 自带的 tunables 声明驱动（未声明键拒绝，§6 规则 5）。

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// 段落开关与 cap（§4.1 sections 的 M1 参数化投影）
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct SectionsConfig {
    /// AGENTS.md 段（token cap；0=停用段）
    pub agents_md_cap: usize,
    /// 项目指令文件候选（按序首次命中；未公开的设计文档 §4.2）。
    /// 每项须为词法相对路径（平台无关校验见 project_instructions::validate_instruction_rel_path）；
    /// 空数组合法 = 不加载任何指令文件（跳过该段）
    #[serde(default = "default_instruction_files")]
    pub instruction_files: Vec<String>,
    /// skill 目录段（由 skillCatalog 入参驱动；false=强制不拼）
    pub skills: bool,
    /// `<memory>` 索引段（无条件渲染→false 可停用）
    pub memory: bool,
}

fn default_instruction_files() -> Vec<String> {
    vec!["AGENTS.md".to_string()]
}

impl Default for SectionsConfig {
    fn default() -> Self {
        Self {
            agents_md_cap: 1_000,
            instruction_files: default_instruction_files(),
            skills: true,
            memory: true,
        }
    }
}

/// session:replay 段参数（压缩器行为；§4.1 keepLast/summarizer/aging）
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ReplayConfig {
    /// keep_last = (len / keep_last_div).max(keep_last_min).min(len)
    pub keep_last_div: usize,
    pub keep_last_min: usize,
    /// false=停用 Summarizing（仅 Truncate）
    pub summarizer: bool,
    /// 老化：K 轮前的白名单工具结果清洗
    pub aging_k: usize,
    pub aging_min_tokens: usize,
    pub aging_tools: Vec<String>,
}

impl Default for ReplayConfig {
    fn default() -> Self {
        Self {
            keep_last_div: 3,
            keep_last_min: 2,
            summarizer: true,
            aging_k: 3,
            aging_min_tokens: 256,
            aging_tools: vec!["read".into(), "glob".into(), "grep".into()],
        }
    }
}

/// 预算分配（§4.1 budget）
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct BudgetConfig {
    pub system: usize,
    pub history_floor: usize,
}

impl Default for BudgetConfig {
    fn default() -> Self {
        Self { system: 3_500, history_floor: 1_000 }
    }
}

/// 门控（§4.1 gate：usage 锚点阈值 + 收缩系数）
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct GateConfig {
    /// 锚点阈值（百分比整数：85 = 85%）
    pub anchor_threshold_pct: u64,
    /// 锚点触发后的窗口收缩（千分比整数：800 = ×0.8）
    pub shrink_per_mille: u64,
}

impl Default for GateConfig {
    fn default() -> Self {
        Self { anchor_threshold_pct: 85, shrink_per_mille: 800 }
    }
}

/// 完整装配（§4.1 Assembly 的 M1 参数化形态）
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Assembly {
    pub sections: SectionsConfig,
    pub replay: ReplayConfig,
    pub budget: BudgetConfig,
    pub gate: GateConfig,
}

/// 装配二选一解析（§4.3 + 校验规则 #6）：
/// - `preset` 与 `assembly` 同给 → 拒绝；
/// - 均缺 → "assembly not specified"（缺省即错误——显式装配是 M1 起的硬约束）；
/// - `preset: <name>` → 查 preset 注册表（M2.5 起由 presets/ 贡献点装载；
///   未注册名 → -32133 附在册列表），条目装配 + `params` 按 tunables 声明覆写
///   （未声明键拒绝——M1 白名单 warn 忽略已收紧，§6 规则 5）；
/// - `assembly: {...}` → 原始方式整结构反序列化（未知字段丢弃，serde 默认宽容）。
pub fn parse_assembly(
    presets: &std::collections::BTreeMap<String, crate::presets::PresetEntry>,
    params: &Value,
) -> Result<Assembly, (i64, String)> {
    const ERR_CODE: i64 = -32133; // ContextError::AssemblyInvalid
    let has_preset = params.get("preset").map_or(false, |v| !v.is_null());
    let has_assembly = params.get("assembly").map_or(false, |v| !v.is_null());
    if has_preset && has_assembly {
        return Err((ERR_CODE, "preset 与 assembly 二选一，同给拒绝（未公开的设计文档 §6 规则 6）".into()));
    }
    if !has_preset && !has_assembly {
        return Err((ERR_CODE, "assembly not specified：context/build 须显式携带 preset 或 assembly（未公开的设计文档 §4.3）".into()));
    }
    if has_preset {
        let name = params["preset"].as_str().unwrap_or("");
        let entry = presets.get(name).ok_or_else(|| {
            let listed: Vec<String> = presets.keys().cloned().collect();
            let listed = if listed.is_empty() { "空".to_string() } else { listed.join(", ") };
            (ERR_CODE, format!("未知 preset '{name}'（在册: {listed}——presets/ 贡献点装载，未公开的设计文档 §5）"))
        })?;
        let mut asm = entry.assembly.clone();
        if let Some(p) = params.get("params").and_then(|v| v.as_object()) {
            apply_params(&mut asm, p, &entry.tunables, name).map_err(|msg| (ERR_CODE, msg))?;
        }
        validate_assembly(&asm).map_err(|msg| (ERR_CODE, msg))?;
        return Ok(asm);
    }
    // 原始方式：整结构反序列化（serde default 填充缺省——与出厂 code preset 默认值一致）
    let asm = serde_json::from_value::<Assembly>(params["assembly"].clone())
        .map_err(|e| (ERR_CODE, format!("assembly 结构非法: {e}")))?;
    validate_assembly(&asm).map_err(|msg| (ERR_CODE, msg))?;
    Ok(asm)
}

/// 装配出参校验（两条入参路径统一出口）：项目指令文件候选路径合法性。
/// preset 自带的非法路径同样在此拒绝——装载期已跳过坏 preset，这里是兜底。
fn validate_assembly(asm: &Assembly) -> Result<(), String> {
    crate::project_instructions::validate_instruction_files(&asm.sections.instruction_files)
        .map_err(|e| format!("assembly.sections.instructionFiles {e}（未公开的设计文档 §4.2）"))
}

/// 内联段（§4.3 inlineSections——M2.5 第三步）：免注册的一次性内容段，调用方
/// 自带 content——不注册、不出现在 capabilities（父 agent 派生子 agent 时传
/// 任务书/当前发现/文件清单，agent 分册 §3 context 字段透传）。同受 cap/排序
/// 校验：超 cap truncate-tail、system 区 order 恒 150（注册 stable 段之后——
/// "不得排入 stable 段之前"）；injection 拒绝 "body"（body 区是 session:replay
/// 原子段专属，§6 规则 1 粒度红线——body 段 ≤1 且限 session:replay）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InlineSection {
    /// system | messages_head | messages_tail（body → -32133 拒绝）
    pub injection: String,
    /// stable | dynamic（缓存语义标注——不改变 inline 恒排注册段后的落位规则）
    pub cache_hint: String,
    /// token cap（缺省 800——defaultCap 口径的宽松值；0=停用段，注册段同语义）
    #[serde(default = "default_inline_cap")]
    pub cap: u32,
    /// 段内容（必填非空）
    pub content: String,
}

fn default_inline_cap() -> u32 { 800 }

/// build 顶层可选入参 `inlineSections` 解析（§4.3）：与 preset|assembly 装配
/// 选择**独立并存**（inlineSections 不参与二选一）。缺/null → 空 Vec（零默认）；
/// 非数组 / 条目结构非法（未知字段、类型不符）/ 枚举外值 / content 空 /
/// injection=body → -32133（AssemblyInvalid 同码——装配面校验统一出口）。
pub fn parse_inline_sections(params: &Value) -> Result<Vec<InlineSection>, (i64, String)> {
    const ERR_CODE: i64 = -32133; // ContextError::AssemblyInvalid
    let Some(arr) = params.get("inlineSections").filter(|v| !v.is_null()) else {
        return Ok(Vec::new());
    };
    let Some(arr) = arr.as_array() else {
        return Err((ERR_CODE, "inlineSections 须为数组（未公开的设计文档 §4.3）".into()));
    };
    let mut out = Vec::with_capacity(arr.len());
    for (i, item) in arr.iter().enumerate() {
        let s: InlineSection = serde_json::from_value(item.clone())
            .map_err(|e| (ERR_CODE, format!("inlineSections[{i}] 结构非法（四字段 injection/cacheHint/cap/content）: {e}")))?;
        if s.injection == "body" {
            return Err((ERR_CODE, format!(
                "inlineSections[{i}].injection 'body' 拒绝：body 区是 session:replay 原子段专属（未公开的设计文档 §6 规则 1——body 段 ≤1 且限 session:replay）")));
        }
        if !matches!(s.injection.as_str(), "system" | "messages_head" | "messages_tail") {
            return Err((ERR_CODE, format!(
                "inlineSections[{i}].injection '{}': 须为 system|messages_head|messages_tail", s.injection)));
        }
        if !matches!(s.cache_hint.as_str(), "stable" | "dynamic") {
            return Err((ERR_CODE, format!(
                "inlineSections[{i}].cacheHint '{}': 须为 stable|dynamic", s.cache_hint)));
        }
        if s.content.trim().is_empty() {
            return Err((ERR_CODE, format!("inlineSections[{i}].content 必填非空")));
        }
        out.push(s);
    }
    Ok(out)
}

/// preset params 覆写（§4.2 tunables 槽位——M2.5 起由 preset 声明驱动）：
/// 白名单 = 当前 preset 的 tunables 声明 name 集合；**未声明键拒绝**（M1 白名单
/// 外键 warn 忽略的行为已收紧为 -32133——未公开的设计文档 §6 规则 5）。setter 逻辑
/// 保留 M1 13 键实现（声明 name 与 setter 一一对应——装载期校验见 presets.rs）。
fn apply_params(
    asm: &mut Assembly,
    p: &serde_json::Map<String, Value>,
    tunables: &[crate::presets::TunableDecl],
    preset: &str,
) -> Result<(), String> {
    for (k, v) in p {
        let Some(t) = tunables.iter().find(|t| t.name == *k) else {
            let declared: Vec<&str> = tunables.iter().map(|t| t.name.as_str()).collect();
            let declared = if declared.is_empty() { "无".to_string() } else { declared.join(", ") };
            return Err(format!(
                "tunables 未声明键 '{k}'（preset '{preset}' 声明槽位: {declared}——未公开的设计文档 §6 规则 5，M2.5 起 warn 忽略收紧为拒绝）"));
        };
        let num = || -> Result<usize, String> {
            v.as_u64().map(|n| n as usize)
                .ok_or_else(|| format!("tunable '{k}' 须为非负整数（声明 type=number）"))
        };
        let boolean = || -> Result<bool, String> {
            v.as_bool().ok_or_else(|| format!("tunable '{k}' 须为布尔（声明 type=boolean）"))
        };
        match k.as_str() {
            "systemBudget" => asm.budget.system = num()?,
            "historyFloor" => asm.budget.history_floor = num()?,
            "agentsMdCap" => asm.sections.agents_md_cap = num()?,
            "keepLastDiv" => asm.replay.keep_last_div = num()?.max(1),
            "keepLastMin" => asm.replay.keep_last_min = num()?,
            "agingK" => asm.replay.aging_k = num()?,
            "agingMinTokens" => asm.replay.aging_min_tokens = num()?,
            "anchorThresholdPct" => asm.gate.anchor_threshold_pct = num()? as u64,
            "shrinkPerMille" => asm.gate.shrink_per_mille = num()? as u64,
            "skillsEnabled" => asm.sections.skills = boolean()?,
            "memoryEnabled" => asm.sections.memory = boolean()?,
            "summarizer" => asm.replay.summarizer = boolean()?,
            "agingTools" => {
                // 空数组=不覆写（既有语义：显式清空白名单无意义——老化关停走别的方式）
                let arr = v.as_array()
                    .ok_or_else(|| format!("tunable '{k}' 须为字符串数组（声明 type=string[]）"))?;
                let mut tools = Vec::with_capacity(arr.len());
                for x in arr {
                    tools.push(x.as_str()
                        .ok_or_else(|| format!("tunable '{k}' 数组元素须为字符串"))?
                        .to_string());
                }
                if !tools.is_empty() { asm.replay.aging_tools = tools; }
            }
            "instructionFiles" => {
                // 空数组合法 = 不加载任何指令文件（跳过该段）；路径合法性由
                // parse_assembly 出口统一校验
                let arr = v.as_array()
                    .ok_or_else(|| format!("tunable '{k}' 须为字符串数组（声明 type=string[]）"))?;
                let mut files = Vec::with_capacity(arr.len());
                for x in arr {
                    files.push(x.as_str()
                        .ok_or_else(|| format!("tunable '{k}' 数组元素须为字符串"))?
                        .to_string());
                }
                asm.sections.instruction_files = files;
            }
            other => return Err(format!(
                "tunable '{other}' 声明槽位无 setter 绑定（装载期校验漏网——内错；声明 type={}）", t.r#type)),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// M2.5 等价性红线：装载 water-agent 贡献的 code.json → 解析 → 与
    /// Assembly::default() 逐字段相等（原 code_preset() = Assembly::default()）。
    /// 默认值 = 原 pipeline 写死常量，逐字对齐——system 3_500 / AGENTS cap 1_000
    /// / keepLast len/3 max 2 / 老化 K=3 + 256 tok + read|glob|grep / 锚点 85% / 收缩 ×0.8
    #[test]
    fn contributed_code_preset_matches_assembly_default() {
        let reg = crate::presets::tests::code_preset_registry();
        let a = parse_assembly(&reg, &json!({"preset": "code"})).unwrap();
        assert_eq!(a, Assembly::default());
        assert_eq!(a.budget.system, 3_500);
        assert_eq!(a.budget.history_floor, 1_000);
        assert_eq!(a.sections.agents_md_cap, 1_000);
        assert!(a.sections.skills && a.sections.memory);
        assert_eq!(a.replay.keep_last_div, 3);
        assert_eq!(a.replay.keep_last_min, 2);
        assert!(a.replay.summarizer);
        assert_eq!(a.replay.aging_k, 3);
        assert_eq!(a.replay.aging_min_tokens, 256);
        assert_eq!(a.replay.aging_tools, vec!["read", "glob", "grep"]);
        assert_eq!(a.gate.anchor_threshold_pct, 85);
        assert_eq!(a.gate.shrink_per_mille, 800);
    }

    #[test]
    fn parse_requires_either_preset_or_assembly() {
        let reg = crate::presets::tests::code_preset_registry();
        // 均缺 → assembly not specified
        let e = parse_assembly(&reg, &json!({})).unwrap_err();
        assert_eq!(e.0, -32133);
        assert!(e.1.contains("assembly not specified"));
        // 同给 → 拒绝
        let e = parse_assembly(&reg, &json!({"preset": "code", "assembly": {}})).unwrap_err();
        assert_eq!(e.0, -32133);
        assert!(e.1.contains("二选一"));
    }

    /// 未注册 preset 名 → -32133 附在册列表（M2.5：注册表为空 = context 零预设）
    #[test]
    fn unregistered_preset_name_rejected_with_roster() {
        let empty = std::collections::BTreeMap::new();
        let e = parse_assembly(&empty, &json!({"preset": "code"})).unwrap_err();
        assert_eq!(e.0, -32133);
        assert!(e.1.contains("未知 preset 'code'"));
        assert!(e.1.contains("在册: 空"));
        // 注册表就位后非在册名拒绝并附在册列表
        let reg = crate::presets::tests::code_preset_registry();
        let e = parse_assembly(&reg, &json!({"preset": "review"})).unwrap_err();
        assert_eq!(e.0, -32133);
        assert!(e.1.contains("未知 preset 'review'"));
        assert!(e.1.contains("在册: code"));
    }

    /// 未声明 tunable 键拒绝（M2.5 行为变化：M1 warn 忽略 → -32133）
    #[test]
    fn undeclared_tunable_key_rejected() {
        let reg = crate::presets::tests::code_preset_registry();
        let e = parse_assembly(&reg, &json!({"preset": "code", "params": {"nonsense": 1}})).unwrap_err();
        assert_eq!(e.0, -32133);
        assert!(e.1.contains("未声明键 'nonsense'"), "msg={}", e.1);
        // 类型不符也拒（声明驱动的类型校验）
        let e = parse_assembly(&reg, &json!({"preset": "code", "params": {"systemBudget": true}})).unwrap_err();
        assert_eq!(e.0, -32133);
        assert!(e.1.contains("须为非负整数"));
    }

    /// 消费方兼容锚点：explore/review 定义的 params 覆写（关 skills/memory）仍走通
    #[test]
    fn explore_review_params_overrides_still_work() {
        let reg = crate::presets::tests::code_preset_registry();
        let a = parse_assembly(&reg, &json!({"preset": "code", "params": {
            "skillsEnabled": false, "memoryEnabled": false }})).unwrap();
        assert!(!a.sections.skills && !a.sections.memory);
        assert_eq!(a.replay.keep_last_div, 3, "未覆写字段保持 preset 默认");
    }

    #[test]
    fn parse_preset_code_with_params_overrides() {
        let reg = crate::presets::tests::code_preset_registry();
        let a = parse_assembly(&reg, &json!({"preset": "code", "params": {"systemBudget": 2000, "agingTools": ["git"]}})).unwrap();
        assert_eq!(a.budget.system, 2_000);
        assert_eq!(a.replay.aging_tools, vec!["git"]);
        assert_eq!(a.budget.history_floor, 1_000, "未覆写字段保持默认");
    }

    #[test]
    fn parse_raw_assembly_partial_fills_defaults() {
        let reg = crate::presets::tests::code_preset_registry();
        let a = parse_assembly(&reg, &json!({"assembly": {"budget": {"system": 2000}}})).unwrap();
        assert_eq!(a.budget.system, 2_000);
        assert_eq!(a.replay.keep_last_div, 3, "缺省部分=code preset 默认");
        assert_eq!(a.gate.anchor_threshold_pct, 85);
        assert_eq!(a.sections.instruction_files, vec!["AGENTS.md"], "缺省指令文件");
    }

    /// instructionFiles 三条入参路径的路径校验全闭合（未公开的设计文档 §4.2）
    #[test]
    fn instruction_files_validated_on_all_paths() {
        let reg = crate::presets::tests::code_preset_registry();
        // ① preset + params：合法覆写生效；空数组合法
        let a = parse_assembly(&reg, &json!({"preset": "code", "params": {"instructionFiles": ["CLAUDE.md", ".water/AGENTS.md"]}})).unwrap();
        assert_eq!(a.sections.instruction_files, vec!["CLAUDE.md", ".water/AGENTS.md"]);
        let a = parse_assembly(&reg, &json!({"preset": "code", "params": {"instructionFiles": []}})).unwrap();
        assert!(a.sections.instruction_files.is_empty(), "空数组合法=跳过该段");
        // ② preset + params：非法路径 → -32133
        let (code, msg) = parse_assembly(&reg, &json!({"preset": "code", "params": {"instructionFiles": ["../x.md"]}})).unwrap_err();
        assert_eq!(code, -32133);
        assert!(msg.contains("instructionFiles[0]"), "{msg}");
        // ③ 原始 assembly：非法路径 → -32133；元素非字符串 → 结构非法
        let (code, _) = parse_assembly(&reg, &json!({"assembly": {"sections": {"instructionFiles": ["/abs.md"]}}})).unwrap_err();
        assert_eq!(code, -32133);
        assert!(parse_assembly(&reg, &json!({"assembly": {"sections": {"instructionFiles": ["a", 1]}}})).is_err());
        // ④ preset 自带非法路径（装载期已拒，此处为出口兜底）：直接塞注册表模拟漏网
        let mut bad = crate::presets::PresetEntry {
            name: "bad".into(), version: "1".into(), description: String::new(),
            assembly: Assembly::default(), tunables: vec![], contributor: "#x".into(),
        };
        bad.assembly.sections.instruction_files = vec!["C:\\x.md".into()];
        let mut reg2 = reg.clone();
        reg2.insert("bad".into(), bad);
        let (_, msg) = parse_assembly(&reg2, &json!({"preset": "bad"})).unwrap_err();
        assert!(msg.contains("instructionFiles"), "{msg}");
    }

    /// M2.5 第三步：inlineSections 与 preset|assembly 装配选择独立并存——
    /// 同一 params 两者解析互不干扰（preset 正常解出、inline 正常解出）
    #[test]
    fn inline_sections_coexist_with_preset_and_assembly() {
        let reg = crate::presets::tests::code_preset_registry();
        let params = json!({
            "preset": "code",
            "inlineSections": [
                { "injection": "messages_head", "cacheHint": "dynamic", "cap": 500,
                  "content": "任务书：审查 src/auth 改动。" },
                { "injection": "system", "cacheHint": "stable", "content": "补充约束" },
            ],
        });
        assert!(parse_assembly(&reg, &params).is_ok(), "装配解析不受 inlineSections 影响");
        let inl = parse_inline_sections(&params).unwrap();
        assert_eq!(inl.len(), 2);
        assert_eq!(inl[0].injection, "messages_head");
        assert_eq!(inl[0].cap, 500);
        assert_eq!(inl[1].cap, 800, "cap 缺省=defaultCap 口径宽松值 800");
        assert_eq!(inl[1].cache_hint, "stable");
        // 缺/null → 空 Vec（零默认——与装配二选一的"缺省即错误"不同）
        assert!(parse_inline_sections(&json!({})).unwrap().is_empty());
        assert!(parse_inline_sections(&json!({"inlineSections": null})).unwrap().is_empty());
        // raw assembly 方式同样并存
        let params2 = json!({ "assembly": {}, "inlineSections": [
            { "injection": "messages_tail", "cacheHint": "dynamic", "content": "t" }] });
        assert!(parse_assembly(&reg, &params2).is_ok());
        assert_eq!(parse_inline_sections(&params2).unwrap().len(), 1);
    }

    /// M2.5 第三步校验矩阵：body 拒绝（§6 规则 1 粒度红线）/ 枚举外值 /
    /// 未知字段 / content 空 / 非数组——全部 -32133
    #[test]
    fn inline_sections_validation_matrix() {
        let ok = |injection: &str| json!([{ "injection": injection, "cacheHint": "dynamic", "content": "c" }]);
        // body 拒绝（附理由）
        let e = parse_inline_sections(&json!({"inlineSections": ok("body")})).unwrap_err();
        assert_eq!(e.0, -32133);
        assert!(e.1.contains("session:replay"), "msg={}", e.1);
        // injection 枚举外
        let e = parse_inline_sections(&json!({"inlineSections": ok("middle")})).unwrap_err();
        assert_eq!(e.0, -32133);
        assert!(e.1.contains("system|messages_head|messages_tail"));
        // cacheHint 枚举外
        let e = parse_inline_sections(&json!({"inlineSections": [
            { "injection": "system", "cacheHint": "hot", "content": "c" }]})).unwrap_err();
        assert_eq!(e.0, -32133);
        assert!(e.1.contains("stable|dynamic"));
        // 未知字段（deny_unknown_fields）
        let e = parse_inline_sections(&json!({"inlineSections": [
            { "injection": "system", "cacheHint": "stable", "content": "c", "id": "x:1" }]})).unwrap_err();
        assert_eq!(e.0, -32133);
        assert!(e.1.contains("结构非法"), "msg={}", e.1);
        // content 空/缺
        let e = parse_inline_sections(&json!({"inlineSections": [
            { "injection": "system", "cacheHint": "stable", "content": "  " }]})).unwrap_err();
        assert_eq!(e.0, -32133);
        assert!(e.1.contains("必填非空"));
        let e = parse_inline_sections(&json!({"inlineSections": [
            { "injection": "system", "cacheHint": "stable" }]})).unwrap_err();
        assert_eq!(e.0, -32133);
        // cap 类型错（负数/字符串）
        let e = parse_inline_sections(&json!({"inlineSections": [
            { "injection": "system", "cacheHint": "stable", "cap": -1, "content": "c" }]})).unwrap_err();
        assert_eq!(e.0, -32133);
        // 顶层非数组
        let e = parse_inline_sections(&json!({"inlineSections": "task"})).unwrap_err();
        assert_eq!(e.0, -32133);
        assert!(e.1.contains("须为数组"));
    }
}
