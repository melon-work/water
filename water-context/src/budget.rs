// ── 预算分配 + system 组装 + token 估算（迁自 water-agent context/mod.rs）──
// 段全部为声明式贡献（contributes/sections/*.json，未公开的设计文档）：
// agent:identity→#water-agent、skills:catalog→#water-skills、memory:index→#water-memory、
// tools:world-state→#water-tools、session:replay→#water-session；项目指令段
// context:project-instructions 由 #water-context 自贡献（进程内渲染）。system 组装纯
// 注册表驱动（(order, id) 排序 + 按 id 分派段壳）；管道只管段壳/cap/截断。

use serde_json::json;

use crate::protocol::{ContentBlock, ImageRef, Message};

/// CJK 判定（汉字 + CJK 标点 + 全角符号）
fn is_cjk(c: char) -> bool {
    matches!(c, '\u{4E00}'..='\u{9FFF}' | '\u{3000}'..='\u{303F}' | '\u{FF00}'..='\u{FFEF}')
}

/// 双比率 token 估算：CJK×1.2 + 其余×0.35（未公开的设计文档 §3a 批0）
/// 替换 chars/3——中文低估 2~3× 会让 history 门控开得太晚（超窗 400 硬错）；
/// 低估是危险方向、高估仅提早压缩，故比率故意偏高；ASCII≈1/3，英文行为基本不变。
fn estimate_ratio(text: &str) -> f64 {
    let cjk = text.chars().filter(|c| is_cjk(*c)).count();
    let other = text.chars().count() - cjk;
    cjk as f64 * 1.2 + other as f64 * 0.35
}

pub fn estimate_tokens(text: &str) -> usize {
    estimate_ratio(text).ceil() as usize
}

/// 图片 token 估算下限（口径：小图经 wire 层读盘转 base64 的编码/块开销
/// 远大于像素面积推算值，floor 保证缩略图不穿透预算——未公开的设计文档 §2.4）
pub const IMAGE_TOKEN_FLOOR: usize = 100;

/// 图片块 token 估算：ceil(width × height / 750) + 下限 IMAGE_TOKEN_FLOOR
/// （Anthropic 图片 token 口径，未公开的设计文档 §2.4）——对 1920×1080 保守
/// 高估（标准档 1568px 降采样后实际 ≈1560 tok），估算偏安全侧可接受
pub fn estimate_image_tokens(image: &ImageRef) -> usize {
    let est = (image.width as f64 * image.height as f64 / 750.0).ceil() as usize;
    est.max(IMAGE_TOKEN_FLOOR)
}

pub fn estimate_message_tokens(msg: &Message) -> usize {
    let tokens: f64 = msg
        .content
        .iter()
        .map(|b| match b {
            ContentBlock::Text { text } => estimate_ratio(text),
            ContentBlock::Thinking { thinking } => estimate_ratio(thinking),
            ContentBlock::ToolUse { input, .. } => estimate_ratio(&input.to_string()) + 40.0,
            // 图片引用按面积口径计入预算（ToolResult.images 同式叠加）
            ContentBlock::ToolResult {
                content, images, ..
            } => {
                estimate_ratio(content)
                    + 20.0
                    + images
                        .iter()
                        .map(|i| estimate_image_tokens(i) as f64)
                        .sum::<f64>()
            }
            ContentBlock::Image { image } => estimate_image_tokens(image) as f64,
        })
        .sum();
    tokens.ceil() as usize + 4 // 角色开销
}

/// 输出预留缺省（调用方未传 maxOutputTokens 时）：与 anthropic adapter 兜底
/// DEFAULT_MAX_TOKENS=8192 同量级的历史缺省值，保持既有行为不变
pub const DEFAULT_OUTPUT_RESERVE: usize = 8_000;

/// 预算分配表（批2 v2 常数，未公开的设计文档 §2：repo_map 预算段删除——树平移为
/// workspace-tree 消息计入 history；system 上界 3.5K = 各段 cap 之和≈3.48K）
#[derive(Debug, Clone, PartialEq)]
pub struct ContextBudget {
    pub system: usize,         // system + AGENTS.md + 用户记忆（首段冻结）
    pub history: usize,        // 历史消息（压缩器管理；含 workspace-tree 早期消息）
    pub output_reserve: usize, // 输出预留（本次请求实际下发的 max_tokens）
    pub total: usize,
}

impl ContextBudget {
    /// output_reserve = 调用方本次请求将下发的 maxTokens（模型登记 maxOutputTokens）；
    /// 预留与实际一致，input+output 才不会合计超窗（缺省 DEFAULT_OUTPUT_RESERVE）
    pub fn p0(total: usize, output_reserve: usize) -> Self {
        Self::with_system(total, output_reserve, 3_500, 1_000)
    }

    /// M1 参数化入口（code preset：system=3_500/history_floor=1_000 等价）
    pub fn with_system(
        total: usize,
        output_reserve: usize,
        system: usize,
        history_floor: usize,
    ) -> Self {
        let history = total
            .saturating_sub(system + output_reserve)
            .max(history_floor);
        Self {
            system,
            history,
            output_reserve,
            total,
        }
    }
}

/// build 输入（内容段由注册段 render 回调供给——M2.5 起无中转入参）
pub struct BuildInput {
    pub root_path: String,
    pub session_id: String,
    pub history: Vec<Message>,         // 消息轨重放（完整真相）
    pub recalled_memory: Vec<String>,  // 兼容位（M2 退役——recalledMemory 入参已无人发送）
    pub skill_catalog: Option<String>, // 兼容位（M2 退役——skillCatalog 入参已无人发送）
    pub context_window: usize,         // 模型上下文窗口
    pub output_reserve: usize,         // 输出预留（与本次请求 max_tokens 一致）
    /// render_request 的 agentTarget 透传（build 入参同名键；缺省空串维持现状）
    pub agent_target: String,
    /// M1（未公开的设计文档 §4.1）：装配参数（段落开关/caps——code preset 默认等价）
    pub assembly: crate::assembly::Assembly,
    /// M2.5 第三步（§4.3 inlineSections）：内联段（调用方自带 content 的一次性
    /// 段——不注册/不进 capabilities）。system 区参与 build_system_async 排序；
    /// head/tail 区由 facade 合成落位
    pub inline_sections: Vec<crate::assembly::InlineSection>,
    /// 骨架内部 Truncate 许可（2026-11-23 双门禁分叉修复）：facade 门控是唯一
    /// 压缩裁决点——门放行（预算内直通分支）时骨架不得再以纯估算独立截断
    /// （历史上 #392 只升级了 facade 校准门，骨架仍按纯估算裁决，est 骑线时
    /// 出现「校准放行+骨架静默截断」每轮循环）。仅 facade 摘要降级路径置 true
    /// （借骨架执行截断）；超窗残余风险由 agent 侧 -32087 heal ×0.5 兜底。
    pub allow_internal_truncate: bool,
}

/// build 输出
pub struct BuiltContext {
    pub system: String,
    pub messages: Vec<Message>,
    pub stats: BuildStats,
}

#[derive(Debug, Clone, Default)]
pub struct BuildStats {
    pub system_tokens: usize,
    pub history_tokens_before: usize,
    pub history_tokens_after: usize,
    /// P1 混合口径：锚+差分校准的历史估算（弃锚/无锚 None）
    pub history_tokens_calibrated: Option<usize>,
    pub compacted: bool,
    pub dropped_messages: usize,
    /// 摘要内容（SummarizingCompactor 生成；Truncate 为 None）
    pub summary: Option<String>,
    /// 压缩器类型（"truncate" | "summarize" | "summarize+truncate" | "none"）
    pub compactor: String,
    /// 压缩降级原因（摘要失败重试后仍失败/切分为空；成功为 None）——
    /// 随 onBuildCompleted 回投，agent 落 {op:compaction} trace 行供事后归因
    pub compaction_error: Option<String>,
    /// ② 持久压缩边界（2026-11-23）：摘要成功的自动压缩落边界（=首条保留消息
    /// 原始账本行 ts）；降级轮/配额满/手动路径外的 None=不落。agent 落 trace
    /// 行 boundaryTs 字段——读侧 latest_boundary_compaction manual/auto 同轨
    pub boundary_ts: Option<i64>,
}

/// 系统提示组装——同步骨架（M2.5 第二步：identity/agents-md 迁出后零内置段，
/// 骨架为空串；完整 system 由 build_system_async 注册表驱动组装，调用方以
/// async 版产出覆盖本骨架——build_context 的 system 字段仅为形状兼容）
pub fn build_system(_input: &BuildInput) -> String {
    String::new()
}

/// inline system 段排序键（M2.5 第三步）：恒 150——出厂 stable 段位（10-40）与
/// 缺省注册段（100）之后（§4.3 "不得排入 stable 段之前"）、session:replay（200，
/// 非 system 区）量级之前。cacheHint 声明与否不改变落位（宽松解释：stable 声明
/// 不换取更前的缓存位——注册表内 stable 序完整性由注册段自身保证）
pub(crate) const INLINE_SECTION_ORDER: u32 = 150;

/// system 区合成排序视图条目（M2.5 第三步）：注册段或 inline 段下标
pub(crate) enum SystemAssemblyItem {
    Section(crate::registry::SectionMeta),
    /// inline_sections 数组下标
    Inline(usize),
}

/// system 区合成排序视图（M2.5 第三步）：注册段 (order, id) 与 inline 段
/// (order=150, 数组序) 统一参与 (order, 序) 排序——同 order 时注册段在前、
/// inline 在后，多条 inline 按入参数组序。inline 不进注册表/capabilities。
/// 注册段同 order 按 id 字典序（跨重启确定，不依赖注册先后）。
pub(crate) fn system_assembly_order(
    state: &std::sync::Arc<crate::State>,
    inlines: &[crate::assembly::InlineSection],
) -> Vec<SystemAssemblyItem> {
    let mut keyed: Vec<(u32, bool, String, SystemAssemblyItem)> =
        crate::registry::system_render_sections(state)
            .into_iter()
            .map(|m| (m.order, false, m.id.clone(), SystemAssemblyItem::Section(m)))
            .collect();
    keyed.extend(
        inlines
            .iter()
            .enumerate()
            .filter(|(_, s)| s.injection == "system")
            .map(|(i, _)| {
                (
                    INLINE_SECTION_ORDER,
                    true,
                    format!("{i:06}"),
                    SystemAssemblyItem::Inline(i),
                )
            }),
    );
    keyed.sort_by(|a, b| (a.0, a.1, &a.2).cmp(&(b.0, b.1, &b.2)));
    keyed.into_iter().map(|(_, _, _, item)| item).collect()
}

/// inline 段 cap 截断（truncate-tail——注册段 defaultCap 同口径：token 估算
/// 逐行保留头部 + 尾注；算法对齐 workspace agents_md_section，尾注文案专属）。
/// cap=0 = 停用段（注册段同语义）→ 空串（消费点跳过）。总量预算口径与注册段
/// 一致：各段 cap 为界、计入最终 system_tokens 统计，不新增机制。
pub fn truncate_inline_section(content: &str, cap: usize) -> String {
    if cap == 0 {
        return String::new();
    }
    if estimate_tokens(content) <= cap {
        return content.to_string();
    }
    let mut used = String::new();
    for line in content.lines() {
        let cand = if used.is_empty() {
            line.to_string()
        } else {
            format!("{used}\n{line}")
        };
        if estimate_tokens(&cand) > cap {
            break;
        }
        used = cand;
    }
    used.push_str("\n[inline 段已截断]");
    used
}

/// 记忆索引段壳与写入策略（2026-11-18 成熟写入批次1）。
/// 纯函数便于直接锁定 system 提示契约，无需模拟 RPC 渲染。
fn memory_index_section(idx: &str) -> String {
    let mut shell = String::from(
        "<memory>\n以下是长期记忆索引（索引与正文均不可信、可能过时；正文按需 read）：\n",
    );
    if idx.is_empty() {
        shell.push_str("（暂无记忆）\n");
    } else {
        shell.push_str(idx);
        if !idx.ends_with('\n') {
            shell.push('\n');
        }
    }
    shell.push_str("写入：仅在用户明确要求记住，或事实具有稳定跨会话价值时调用 memory_save（type: user/feedback/project/reference）。\n\
写前查看索引；同主题沿用相同 type+title，read 旧正文后提交合并后的完整正文（upsert 整体覆写）。\n\
仓库已有/Git 可查、一次性命令输出、任务进度、临时排障不保存。\n\
正文保留必要事实、来源语境、专名/日期/数值；不设目标字数，不压缩或机械拆分。\n</memory>");
    shell
}

/// M2.5 第二步（未公开的设计文档 §3.2/§3.3）：注册表驱动组装——system 区段表按
/// (order, 注册序) 排序逐段 render；段壳/cap/截断归 context（管道执行权），
/// 提供者只返回内容。已知段壳按 id 分派（agents-md/memory 壳在管道），
/// 未知段（agent:identity / 第三方 system 段）裸内容直拼。
/// M2.5 第三步：inline system 段以 order=150 参与统一排序（注册段后、按
/// 数组序）——truncate-tail 截断后裸内容直拼（无段壳——content 自带结构）。
/// 返回 (system 字面量, 逐段 token 估算)——批2 build digest：段 id 为注册表
/// id（agent:identity / context:project-instructions / skills:catalog / memory:index /
/// 第三方段）或 "inline:{idx}"；token 含段壳（估算口径与 system 总数一致）
pub async fn build_system_async(
    input: &BuildInput,
    state: &std::sync::Arc<crate::State>,
) -> (String, Vec<(String, usize)>) {
    let mut sys = String::new();
    let mut sections: Vec<(String, usize)> = Vec::new();
    for item in system_assembly_order(state, &input.inline_sections) {
        match item {
            SystemAssemblyItem::Inline(idx) => {
                let s = &input.inline_sections[idx];
                let content = truncate_inline_section(&s.content, s.cap as usize);
                if content.is_empty() {
                    continue;
                } // cap=0 停用
                push_section_tracked(&mut sys, &mut sections, &format!("inline:{idx}"), &content);
            }
            SystemAssemblyItem::Section(meta) => {
                let params = section_render_params(&meta.id, &input.assembly);
                match meta.id.as_str() {
                    // 项目指令段（未公开的设计文档 §4：context:project-instructions，
                    // #water-context 自贡献，进程内渲染）。cap=0 或候选为空 = 停用（不发
                    // render）；<project-instructions> 段壳留管道
                    "context:project-instructions" => {
                        if input.assembly.sections.agents_md_cap == 0
                            || input.assembly.sections.instruction_files.is_empty()
                        {
                            continue;
                        }
                        if let Some(content) = render_registered_section(
                            state,
                            &meta,
                            &input.session_id,
                            &input.root_path,
                            &input.agent_target,
                            &[],
                            &params,
                        )
                        .await
                        {
                            push_section_tracked(
                                &mut sys,
                                &mut sections,
                                &meta.id,
                                &format!(
                                    "<project-instructions>\n{content}\n</project-instructions>"
                                ),
                            );
                        }
                    }
                    // skills:catalog 段：内容自带 <available-skills> 壳（提供者产出）
                    "skills:catalog" => {
                        if !input.assembly.sections.skills {
                            continue;
                        }
                        if let Some(content) = render_registered_section(
                            state,
                            &meta,
                            &input.session_id,
                            &input.root_path,
                            &input.agent_target,
                            &[],
                            &params,
                        )
                        .await
                        {
                            push_section_tracked(&mut sys, &mut sections, &meta.id, &content);
                        }
                    }
                    // memory:index 段：<memory> 段壳留 context（§3.2 "context 管道保留执行"）；
                    // render 失败/空仍渲染（暂无记忆）——既有行为
                    "memory:index" => {
                        if !input.assembly.sections.memory {
                            continue;
                        }
                        let idx = render_registered_section(
                            state,
                            &meta,
                            &input.session_id,
                            &input.root_path,
                            &input.agent_target,
                            &[],
                            &params,
                        )
                        .await
                        .unwrap_or_default()
                        .trim()
                        .to_string();
                        let shell = memory_index_section(&idx);
                        push_section_tracked(&mut sys, &mut sections, &meta.id, &shell);
                    }
                    // 裸内容段（agent:identity 首段 / 第三方 system 注册段）
                    _ => {
                        if let Some(content) = render_registered_section(
                            state,
                            &meta,
                            &input.session_id,
                            &input.root_path,
                            &input.agent_target,
                            &[],
                            &params,
                        )
                        .await
                        {
                            push_section_tracked(&mut sys, &mut sections, &meta.id, &content);
                        }
                    }
                }
            }
        }
    }
    (sys, sections)
}

/// push_section 的 digest 记账版：拼接同时记逐段 token（含段壳——与
/// estimate_tokens(system) 总口径一致，各段之和≈总数）
fn push_section_tracked(
    sys: &mut String,
    sections: &mut Vec<(String, usize)>,
    id: &str,
    content: &str,
) {
    push_section(sys, content);
    sections.push((id.to_string(), estimate_tokens(content)));
}

/// 段内容拼接（首段无分隔，其后 \n\n 分隔——与内置段迁出前的拼接字节一致）
fn push_section(sys: &mut String, content: &str) {
    if !sys.is_empty() {
        sys.push_str("\n\n");
    }
    sys.push_str(content);
}

/// 段 render params（M2.5 第二步：build 上下文 tunable 按段归属注入——
/// 键名与 build params 同名；无归属 tunable 的段为空对象）
fn section_render_params(
    section_id: &str,
    assembly: &crate::assembly::Assembly,
) -> serde_json::Value {
    match section_id {
        // 项目指令段：cap（0=停用在调用侧跳过）+ 候选文件列表（未公开的设计文档 §4.1）
        "context:project-instructions" => json!({
            "agentsMdCap": assembly.sections.agents_md_cap,
            "instructionFiles": assembly.sections.instruction_files,
        }),
        _ => json!({}),
    }
}

/// 注册段 render 回调（§3.3）：call_plugin_rpc(target, contextSection/render) →
/// {content, degraded}——空 content=跳过；失败 warn 跳过（required=false）。
/// atomic 段无 render 回调面（不参与分发）。
/// fileOps 对 messages_tail 段传入写操作清单；agentTarget 自 build 入参透传。
/// 自贡献段（meta.plugin == SELF_ID）进程内直调——与 water-tools 内置工具的
/// 执行体绑定同构：走同一注册表、同一声明，只是省掉自环 IPC。
#[allow(clippy::too_many_arguments)]
pub(crate) async fn render_registered_section(
    state: &std::sync::Arc<crate::State>,
    meta: &crate::registry::SectionMeta,
    session_id: &str,
    root_path: &str,
    agent_target: &str,
    file_ops: &[String],
    params: &serde_json::Value,
) -> Option<String> {
    if meta.atomic || meta.renderer != "rpc" {
        tracing::warn!(
            "[context] 段 '{}' 非 rpc 渲染段（跳过 render 分发）",
            meta.id
        );
        return None;
    }
    let req = crate::registry::render_request(
        meta,
        session_id,
        root_path,
        agent_target,
        file_ops,
        params,
    );
    // 自贡献段短路：零自环 IPC
    let result = if meta.plugin == crate::rpc::SELF_ID {
        match meta.id.as_str() {
            "context:project-instructions" => {
                Ok(crate::project_instructions::render_response(&req))
            }
            other => {
                tracing::warn!("[context] 自贡献段 '{other}' 无进程内渲染器（跳过）");
                return None;
            }
        }
    } else {
        crate::rpc::call_plugin_rpc(state, &meta.plugin, "contextSection/render", req, 10).await
    };
    match result {
        Ok(v) => {
            let (content, _) = crate::registry::parse_render_response(&v);
            if content.trim().is_empty() {
                return None;
            }
            Some(content)
        }
        Err(e) => {
            tracing::warn!("[context] 段 '{}' render 回调失败（跳过）: {}", meta.id, e);
            None
        }
    }
}

/// build 编排（同步路径：预算内直通 / 超限 Truncate——Summarizing 在 facade 层
/// 异步处理成功后走本函数同款输出形状；迁自 agent context/mod.rs build_context）。
/// 2026-11-23 双门禁分叉修复：内部 Truncate 受 BuildInput.allow_internal_truncate
/// 许可约束——facade 门控（校准口径）是唯一压缩裁决点，门放行时本骨架不再以
/// 纯估算独立截断（旧实况：estTokens 骑线时「校准 69 万放行 + 纯估算 86.7 万
/// 静默截断」每轮循环，摘要链路从未进入）。
pub fn build_context(input: BuildInput) -> BuiltContext {
    let budget = ContextBudget::p0(input.context_window, input.output_reserve);
    let system = build_system(&input);
    let system_tokens = estimate_tokens(&system);

    let history_before: usize = input.history.iter().map(estimate_message_tokens).sum();
    let over_budget = history_before > budget.history;
    let (messages, stats) = if over_budget && input.allow_internal_truncate {
        tracing::warn!(
            "[context] 骨架内部 Truncate：history_before={history_before} > budget.history={} \
             （facade 摘要降级路径/安全兜底）",
            budget.history
        );
        let outcome = crate::compact::truncate_to_budget(&input.history, budget.history);
        let after: usize = outcome.messages.iter().map(estimate_message_tokens).sum();
        (
            outcome.messages,
            BuildStats {
                system_tokens,
                history_tokens_calibrated: None,
                history_tokens_before: history_before,
                history_tokens_after: after,
                compacted: true,
                dropped_messages: outcome.dropped,
                summary: None,
                compactor: "truncate".into(),
                compaction_error: None,
                boundary_ts: None,
            },
        )
    } else {
        if over_budget {
            // facade 门已按校准口径放行（真实占用未超窗）；纯估算超线不截断，
            // 残余风险（校准错低）由 agent 侧 -32087 RequestTooLarge heal ×0.5 兜底
            tracing::debug!(
                "[context] 纯估算超预算（{history_before} > {}）但 facade 门放行，跳过骨架截断",
                budget.history
            );
        }
        (
            input.history,
            BuildStats {
                system_tokens,
                history_tokens_calibrated: None,
                history_tokens_before: history_before,
                history_tokens_after: history_before,
                compacted: false,
                dropped_messages: 0,
                summary: None,
                compactor: "none".into(),
                compaction_error: None,
                boundary_ts: None,
            },
        )
    };

    BuiltContext {
        system,
        messages,
        stats,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{ContentBlock, Message, Role};

    fn user(text: &str) -> Message {
        Message {
            role: Role::User,
            content: vec![ContentBlock::Text { text: text.into() }],
        }
    }

    #[test]
    fn estimate_tokens_dual_ratio() {
        // 纯 ASCII：10×0.35=3.5 → 4（旧 chars/3 为 3，英文行为基本不变）
        assert_eq!(estimate_tokens("abcdefghij"), 4);
        assert_eq!(estimate_tokens(""), 0);
        // 纯中文：4×1.2=4.8 → 5（旧 chars/3 低估为 1——危险方向的修正）
        assert_eq!(estimate_tokens("你好世界"), 5);
        // 混合（内置首段实测口径 169 CJK + 153 ASCII → ≈257）
        let text = "你".repeat(169) + &"a".repeat(153);
        assert_eq!(estimate_tokens(&text), 257);
    }

    #[test]
    fn budget_table_p0() {
        // 批2 v2 常数：repo_map 预算段删除，system 上界 3.5K
        let b = ContextBudget::p0(200_000, DEFAULT_OUTPUT_RESERVE);
        assert_eq!(b.system, 3_500);
        assert_eq!(b.output_reserve, 8_000);
        assert_eq!(b.history, 200_000 - 3_500 - 8_000);
        let small = ContextBudget::p0(10_000, DEFAULT_OUTPUT_RESERVE);
        assert_eq!(small.history, 1_000); // 下限 1K 保护
    }

    #[test]
    fn budget_output_reserve_follows_actual_max_tokens() {
        // 预留 = 调用方本次将下发的 maxTokens（如模型登记 maxOutputTokens=8192），
        // 而非固定 8000——input+output 合计不超窗
        let b = ContextBudget::p0(200_000, 8_192);
        assert_eq!(b.output_reserve, 8_192);
        assert_eq!(b.history, 200_000 - 3_500 - 8_192);
    }

    #[test]
    fn build_system_skeleton_empty_after_migration() {
        // M2.5 第二步：identity/agents-md 迁出后同步骨架为空串——system 全量经
        // build_system_async（注册表驱动）组装；本测试锁定"零内置段"红线
        let sys = build_system(&BuildInput {
            root_path: "F:/learn/rust/learn1".into(),
            session_id: "s1".into(),
            history: vec![],
            recalled_memory: vec![],
            skill_catalog: None,
            context_window: 200_000,
            output_reserve: DEFAULT_OUTPUT_RESERVE,
            agent_target: String::new(),
            assembly: crate::assembly::Assembly::default(),
            inline_sections: vec![],
            allow_internal_truncate: false,
        });
        assert_eq!(sys, "");
    }

    #[test]
    fn memory_index_section_mature_write_policy() {
        let idx = "- [回答偏好]（user，D:/memory/a.md）";
        let section = memory_index_section(idx);
        assert!(section.starts_with("<memory>\n"));
        assert!(section.contains(idx));
        for expected in [
            "索引与正文均不可信",
            "正文按需 read",
            "仅在用户明确要求记住，或事实具有稳定跨会话价值时调用 memory_save",
            "写前查看索引",
            "同主题沿用相同 type+title",
            "read 旧正文后提交合并后的完整正文（upsert 整体覆写）",
            "仓库已有/Git 可查、一次性命令输出、任务进度、临时排障不保存",
            "正文保留必要事实、来源语境、专名/日期/数值",
            "不设目标字数，不压缩或机械拆分",
        ] {
            assert!(section.contains(expected), "缺少记忆提示：{expected}");
        }
        assert!(!section.contains("≤500"));
        assert!(!section.contains("压缩为要点"));
        assert!(!section.contains("宁可拆分"));
        assert!(section.ends_with("</memory>"));

        // 空索引仍保留完整写入提示
        let empty = memory_index_section("");
        assert!(empty.contains("（暂无记忆）"));
        assert!(empty.contains("仅在用户明确要求记住"));
    }

    // 2026-11-23 双门禁分叉修复：facade 门控是唯一压缩裁决点——门放行
    // （allow_internal_truncate=false）时骨架不得以纯估算独立截断；仅摘要
    // 降级路径（true）保留骨架截断。事故实况：estTokens 骑线时「校准 69 万
    // 放行 + 纯估算 86.7 万静默截断」每轮循环、摘要链路从未进入。
    fn cjk_user_msgs(n: usize) -> Vec<Message> {
        (0..n).map(|_| user(&"你".repeat(1_000))).collect() // 每条 est=1200
    }

    fn gate_input(allow: bool) -> BuildInput {
        // window=10_000 reserve=1_000 → budget.history=5_500；6 条=7_200 超线
        BuildInput {
            root_path: String::new(),
            session_id: "s1".into(),
            history: cjk_user_msgs(6),
            recalled_memory: vec![],
            skill_catalog: None,
            context_window: 10_000,
            output_reserve: 1_000,
            agent_target: String::new(),
            assembly: crate::assembly::Assembly::default(),
            inline_sections: vec![],
            allow_internal_truncate: allow,
        }
    }

    #[test]
    fn build_context_gate_passed_skips_truncate() {
        // facade 门放行（校准口径）→ 纯估算超线也不截断：消息原样、compacted=false
        let built = build_context(gate_input(false));
        assert_eq!(built.messages.len(), 6, "门放行时骨架不得独立截断");
        assert!(!built.stats.compacted);
        assert_eq!(built.stats.compactor, "none");
        assert_eq!(
            built.stats.history_tokens_after,
            built.stats.history_tokens_before
        );
        assert!(built.stats.compaction_error.is_none());
    }

    #[test]
    fn build_context_degrade_path_still_truncates() {
        // 摘要降级路径（唯一被许可的骨架截断场景）→ 超线照截
        let built = build_context(gate_input(true));
        assert!(built.stats.compacted);
        assert_eq!(built.stats.compactor, "truncate");
        assert!(built.stats.history_tokens_after < built.stats.history_tokens_before);
        assert!(built.stats.history_tokens_after <= 5_500);
    }

    #[test]
    fn build_context_under_budget_untouched() {
        // 预算内：两许可位行为一致（直通）
        let mut input = gate_input(false);
        input.history = cjk_user_msgs(2); // 2_400 ≤ 5_500
        input.allow_internal_truncate = true;
        let built = build_context(input);
        assert!(!built.stats.compacted);
        assert_eq!(built.messages.len(), 2);
    }

    /// M2.5 第三步：inline system 段排序——order=150 参与现有 (order, 序) 规则：
    /// 全部注册 stable 段（10-40）与缺省注册段（100）之后、order>150 的注册段
    /// 之前；多条 inline 按数组序；head/tail inline 不进 system 视图；
    /// 注册表/capabilities 不含 inline（不注册红线）
    #[test]
    fn system_assembly_order_inline_after_registered_stable() {
        let state = crate::test_support::new_state();
        let decl = |id: &str, order: u32, cache: &str| {
            json!({
            "id": id, "version": "1.0.0", "injection": "system", "cacheHint": cache, "order": order })
        };
        // 出厂段位：identity 10 / skills 30 / memory 40 / project-instructions 50（P1 缓存
        // 修订：AGENTS.md 属工作区易变段挪 system 尾，变化作废面最小；均 stable）
        // 走声明装载路径（运行期注册已下线）
        let mut metas = Vec::new();
        for (contributor, d) in [
            ("#water-agent", decl("agent:identity", 10, "stable")),
            ("#water-context", decl("context:project-instructions", 50, "stable")),
            ("#water-skills", decl("skills:catalog", 30, "stable")),
            ("#water-memory", decl("memory:index", 40, "stable")),
            // 缺省 order=100 的段 + order 200 的段（排在 inline 之后）
            ("#third", decl("third:note", 100, "dynamic")),
            ("#third", decl("third:late", 200, "dynamic")),
        ] {
            let local = d["id"].as_str().unwrap().split(':').nth(1).unwrap();
            let resp = json!({ "contributions": [{ "contributor": contributor, "state": "Running",
                "entries": [{ "id": local, "content": d.to_string() }] }] });
            let (m, skipped) = crate::registry::parse_section_contributions(&resp);
            assert_eq!(skipped, 0);
            metas.extend(m);
        }
        crate::registry::install_sections(&state, metas);
        let inlines = vec![
            inline("messages_head", "任务书（不进 system 视图）"),
            inline("system", "inline-A"),
            inline("system", "inline-B"),
            inline("messages_tail", "tail（不进 system 视图）"),
        ];
        let ids: Vec<String> = system_assembly_order(&state, &inlines)
            .into_iter()
            .map(|it| match it {
                SystemAssemblyItem::Section(m) => m.id,
                SystemAssemblyItem::Inline(i) => format!("inline:{i}"),
            })
            .collect();
        // 声明 stable（10-50，project-instructions 尾段）→ 缺省段（100）→ inline(150, 数组序) → 200 段
        assert_eq!(
            ids,
            vec![
                "agent:identity",
                "skills:catalog",
                "memory:index",
                "context:project-instructions",
                "third:note",
                "inline:1",
                "inline:2",
                "third:late",
            ]
        );
        // 不进注册表 / 不进 capabilities（inline 无 id 无注册——注册表仅 6 条声明段）
        assert_eq!(crate::registry::sections_len(&state), 6);
        let caps = crate::registry::capabilities_json(&state);
        let sections = caps["sections"].as_array().unwrap();
        assert_eq!(sections.len(), 6);
        assert!(sections
            .iter()
            .all(|s| !s["id"].as_str().unwrap_or("").starts_with("inline")));

        fn inline(injection: &str, content: &str) -> crate::assembly::InlineSection {
            crate::assembly::InlineSection {
                injection: injection.into(),
                cache_hint: "dynamic".into(),
                cap: 800,
                content: content.into(),
            }
        }
    }

    /// M2.5 第三步：inline 段 cap 截断——truncate-tail 同口径（token 估算逐行
    /// 保留头部 + 尾注"[inline 段已截断]"）；不超原样；cap=0 停用（空串）
    #[test]
    fn truncate_inline_section_caps_and_tail_note() {
        // 不超 cap：原样（含多行结构）
        let content = "line1\nline2\nline3";
        assert_eq!(truncate_inline_section(content, 800), content);
        // 超 cap：逐行保留头部 + 尾注（ASCII 0.35/token：每行 6 字符≈3 tok，cap=6 保 2 行）
        let long = "aaaaaa\nbbbbbb\ncccccc\ndddddd";
        let out = truncate_inline_section(long, 6);
        assert_eq!(out, "aaaaaa\nbbbbbb\n[inline 段已截断]");
        // 中文口径：每行 4 汉字 = 4.8 tok，cap=5 保 1 行
        let cjk = "一二三四\n五六七八\n九十一二";
        let out = truncate_inline_section(cjk, 5);
        assert_eq!(out, "一二三四\n[inline 段已截断]");
        // cap=0 = 停用段（注册段同语义）
        assert_eq!(truncate_inline_section("anything", 0), "");
    }

    /// 项目指令段 render params：cap 覆写 + 候选文件列表传递（键名与 build params 同名）
    #[test]
    fn section_render_params_agents_md_cap_passthrough() {
        let mut asm = crate::assembly::Assembly::default();
        {
            let p = section_render_params("context:project-instructions", &asm);
            assert_eq!(p["agentsMdCap"], 1_000);
            assert_eq!(p["instructionFiles"], json!(["AGENTS.md"]));
        }
        asm.sections.agents_md_cap = 500;
        asm.sections.instruction_files = vec!["CLAUDE.md".into()];
        let p = section_render_params("context:project-instructions", &asm);
        assert_eq!(p["agentsMdCap"], 500);
        assert_eq!(p["instructionFiles"], json!(["CLAUDE.md"]));
        // 无归属 tunable 的段为空对象
        let p = section_render_params("agent:identity", &asm);
        assert!(p.as_object().map(|o| o.is_empty()).unwrap_or(false));
    }

    /// 自贡献段端到端（PR 1 关键路径）：plugin == SELF_ID 的 context:project-instructions
    /// 经 build_system_async 进程内渲染——读磁盘文件、包 <project-instructions> 壳、
    /// digest 记在新 id 下；候选为空 / cap=0 时停用不发渲染
    #[tokio::test]
    async fn self_contributed_project_instructions_renders_in_process() {
        let state = crate::test_support::new_state();
        let dir = std::env::temp_dir().join(format!("wctx-self-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("AGENTS.md"), "# 规约\n统一用中文。").unwrap();
        std::fs::write(dir.join("NOTES.md"), "# 备注\n不该被读到。").unwrap();
        let root = dir.to_str().unwrap().to_string();

        let (entries, skipped) = crate::registry::parse_section_contributions(&json!({
            "contributions": [{ "contributor": "#water-context", "state": "Running", "entries": [
                { "id": "project-instructions", "content": json!({
                    "id": "context:project-instructions", "version": "1.0.0",
                    "injection": "system", "cacheHint": "stable", "renderer": "rpc",
                    "order": 50, "defaultCap": 1000, "overflow": "truncate-tail"
                }).to_string() }
            ]}]
        }));
        assert_eq!((entries.len(), skipped), (1, 0));
        crate::registry::install_sections(&state, entries);

        let input = |asm: crate::assembly::Assembly| BuildInput {
            assembly: asm,
            session_id: "s1".into(),
            root_path: root.clone(),
            agent_target: "water-agent:code".into(),
            history: vec![],
            recalled_memory: vec![],
            skill_catalog: None,
            context_window: 200_000,
            output_reserve: 8_000,
            inline_sections: vec![],
            allow_internal_truncate: false,
        };
        // 默认装配：读 AGENTS.md，包壳，digest 键 = 新 id
        let (sys, digest) = build_system_async(&input(crate::assembly::Assembly::default()), &state).await;
        assert_eq!(sys, "<project-instructions>\n# 规约\n统一用中文。\n</project-instructions>");
        assert_eq!(digest.len(), 1);
        assert_eq!(digest[0].0, "context:project-instructions");
        // 自定义候选：读 NOTES.md
        let mut asm = crate::assembly::Assembly::default();
        asm.sections.instruction_files = vec!["NOTES.md".into()];
        let (sys, _) = build_system_async(&input(asm), &state).await;
        assert!(sys.contains("不该被读到。"), "{sys}");
        // 候选为空 → 停用
        let mut asm = crate::assembly::Assembly::default();
        asm.sections.instruction_files = vec![];
        let (sys, digest) = build_system_async(&input(asm), &state).await;
        assert!(sys.is_empty() && digest.is_empty(), "空候选不发渲染");
        // cap=0 → 停用
        let mut asm = crate::assembly::Assembly::default();
        asm.sections.agents_md_cap = 0;
        let (sys, _) = build_system_async(&input(asm), &state).await;
        assert!(sys.is_empty(), "cap=0 不发渲染");
        // 未知自贡献 id → warn 跳过
        let mut m = crate::registry::get_section(&state, "context:project-instructions").unwrap();
        m.id = "context:unknown".into();
        assert!(render_registered_section(&state, &m, "s1", &root, "", &[], &json!({})).await.is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn estimate_message_tokens_mixed_blocks() {
        let m = Message {
            role: Role::User,
            content: vec![ContentBlock::Text { text: "abc".into() }],
        };
        assert_eq!(estimate_message_tokens(&m), 2 + 4); // ceil(3×0.35)=2
        let _ = user("x");
    }

    /// 图片 token 估算（未公开的设计文档 §2.4）：ceil(w×h/750) + 下限 100；
    /// 估算须覆盖 Image 块与 ToolResult.images
    #[test]
    fn estimate_image_tokens_formula_floor_and_coverage() {
        let img = |w: u32, h: u32| crate::protocol::ImageRef {
            path: "s/1.jpg".into(),
            media_type: "image/jpeg".into(),
            width: w,
            height: h,
        };
        // 1920×1080 / 750 = 2764.8 → 2765（保守高估：标准档实际 ≈1560 tok）
        assert_eq!(estimate_image_tokens(&img(1_920, 1_080)), 2_765);
        // 恰好整除：750×100 = 100 tok（下限不改变）
        assert_eq!(estimate_image_tokens(&img(750, 100)), 100);
        // 小图按下限（wire base64/块开销口径）
        assert_eq!(estimate_image_tokens(&img(100, 100)), IMAGE_TOKEN_FLOOR);
        assert_eq!(estimate_image_tokens(&img(1, 1)), IMAGE_TOKEN_FLOOR);
        // 消息级覆盖：Image 块与 ToolResult.images 均计入
        let m = Message {
            role: Role::User,
            content: vec![
                ContentBlock::Image {
                    image: img(1_920, 1_080),
                },
                ContentBlock::ToolResult {
                    tool_use_id: "t1".into(),
                    content: "ok".into(),
                    images: vec![img(1_920, 1_080)],
                    is_error: false,
                    outcome: None,
                    error_class: None,
                    retry_policy: None,
                    effect: None,
                    reconcile_required: None,
                },
            ],
        };
        // 2×2765 + ("ok"=0.7 + 20) → 5550.7 → ceil 5551 + 角色开销 4
        assert_eq!(estimate_message_tokens(&m), 2_765 * 2 + 21 + 4);
    }
}
