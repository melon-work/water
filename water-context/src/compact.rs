// ── TruncateCompactor（未公开的设计文档 §7.2）──
// ① 单条超长 tool_result 头尾各留 800 token 中间截断
// ② 从最早丢弃整条消息保留最近；③ pinned 永不压缩（首条用户输入/最后输入）
// ④ tool_call/tool_result 配对完整性硬约束（丢弃 assistant 含 toolUse 必同步丢弃对应 toolResult 块）

use crate::budget::{estimate_message_tokens, estimate_tokens};
use crate::protocol::{ContentBlock, ImageRef, Message, Role};

const TOOL_RESULT_KEEP: usize = 800 * 3; // 800 token ≈ 2400 字符（头尾各留）

pub struct TruncateOutcome {
    pub messages: Vec<Message>,
    pub dropped: usize,
}

/// pinned 判定：首条 user 消息 / 最后一条消息
fn is_pinned(idx: usize, len: usize, msg: &Message) -> bool {
    (idx == 0 && msg.role == Role::User) || idx == len - 1
}

/// 单条消息内压缩：超长 tool_result 块头尾截断（不动结构；图片引用原样随块保留）
fn shrink_oversized_results(msg: &Message) -> Message {
    let content = msg.content.iter().map(|b| {
        if let ContentBlock::ToolResult {
            tool_use_id, content, images, is_error, outcome, error_class,
            retry_policy, effect, reconcile_required,
        } = b {
            if estimate_tokens(content) > 800 * 2 + 100 {
                let head: String = content.chars().take(TOOL_RESULT_KEEP).collect();
                let tail: String = content.chars().rev().take(TOOL_RESULT_KEEP).collect::<String>()
                    .chars().rev().collect();
                let omitted = content.chars().count() - head.chars().count() - tail.chars().count();
                return ContentBlock::ToolResult {
                    tool_use_id: tool_use_id.clone(),
                    content: format!("{head}\n\n[中间截断约 {omitted} 字符——可用 grep/read 精确查看需要区段]\n\n{tail}"),
                    images: images.clone(),
                    is_error: *is_error,
                    outcome: outcome.clone(),
                    error_class: error_class.clone(),
                    retry_policy: retry_policy.clone(),
                    effect: effect.clone(),
                    reconcile_required: *reconcile_required,
                };
            }
        }
        b.clone()
    }).collect();
    Message { role: msg.role, content }
}

/// 批3（未公开的设计文档 §1.9）：tool result 老化清理（第二档压缩，Anthropic "tool result
/// clearing" 原文背书）——最近 K 个 sampling 轮之外的 read/glob/grep **成功**结果
/// 替换为重取指针。约束决议：
/// - "轮" = sampling 轮（assistant 消息为界），跨 turn 累计，从消息序列重建轮界；
/// - 仅 read/glob/grep；write/edit/bash/git 等一律不清理（写副作用与失败证据依据）；
///   错误结果不清理；估算 <256 token 的小结果不清理（省不出意义却损失信息——§3b 体量门槛）；
/// - 配对天然保留（只改 result 内容不删消息）；pinned（首条/最后一条）除外；
/// - 仅改最终投影不改账本；调用方保证 Summarizing 摘要输入读未老化原文（管线顺序）。
pub fn age_tool_results(messages: &mut Vec<Message>) {
    // M1 参数化入口的默认值委托（code preset：K=3/256/只读三件）
    age_tool_results_with(messages, 3, 256, &["read".to_string(), "glob".to_string(), "grep".to_string()]);
}

/// P1 缓存修订：老化/图片折叠 turn 定格快照——同 turn 各采样轮复用同一边界，
/// 消除"边界随尾部增长逐轮推进 → 历史中间每轮改写一条 → 缓存前缀从该处分叉"。
/// turn 切换（turn_key 变）或消息行数回退（压缩/异常）时由调用方判定失效重算。
#[derive(Debug, Clone, PartialEq)]
pub struct AgingFreeze {
    pub turn_key: String,
    /// 老化保留区边界（messages 投影索引：[0, boundary) 老化，append-only 下同索引
    /// 同位置）。None = 轮数不足未定格——每轮现算直到轮数够（防哨兵值过度老化）
    pub boundary: Option<usize>,
    /// 图片折叠保留边界（第 img_keep_from 张起保留图片块）
    pub img_keep_from: usize,
    /// 冻结时账本行数（回退检测——压缩后投影索引体系全变，快照必须作废）
    pub lines_len: usize,
}

/// 保留区边界解析：从尾往前数第 keep_recent_rounds 个 assistant 消息索引
/// （轮数不足返回 None = 无老化对象）。P1 拆出：边界解析与内容改写分离，
/// 供 turn 定格（首轮解析后冻结，turn 内复用同值）
pub fn resolve_aging_boundary(messages: &[Message], keep_recent_rounds: usize) -> Option<usize> {
    let mut assistant_seen = 0;
    for i in (0..messages.len()).rev() {
        if messages[i].role == Role::Assistant {
            assistant_seen += 1;
            if assistant_seen == keep_recent_rounds {
                return Some(i);
            }
        }
    }
    None // 轮数不足，无老化对象
}

pub fn age_tool_results_with(
    messages: &mut Vec<Message>,
    keep_recent_rounds: usize,
    min_result_tokens: usize,
    aging_tools: &[String],
) {
    let Some(boundary) = resolve_aging_boundary(messages, keep_recent_rounds) else { return; };
    apply_aging(messages, boundary, min_result_tokens, aging_tools);
}

/// 老化执行（显式边界版）：[0, boundary) 内符合条件的 tool_result 替换为重取指针。
/// 边界由调用方给（turn 定格复用冻结值；None 走 age_tool_results_with 现算路径）
pub fn apply_aging(
    messages: &mut [Message],
    boundary: usize,
    min_result_tokens: usize,
    aging_tools: &[String],
) {
    // id → (工具名, 重取提示)：从 assistant ToolUse 块建立（input 取 path/pattern/query/command）；
    // 持 owned String——后续就地改写 messages 不能持有其借用
    let mut tool_hints: std::collections::HashMap<String, (String, String)> = std::collections::HashMap::new();
    for m in messages.iter() {
        if m.role != Role::Assistant { continue; }
        for b in &m.content {
            if let ContentBlock::ToolUse { id, name, input } = b {
                let hint = ["path", "pattern", "query", "command"].iter()
                    .find_map(|k| input[k].as_str().map(String::from))
                    .unwrap_or_default();
                tool_hints.insert(id.clone(), (name.clone(), hint));
            }
        }
    }

    let len = messages.len();
    let boundary = boundary.min(len);
    for i in 0..boundary {
        let pinned = (i == 0 && messages[i].role == Role::User) || i == len - 1;
        if pinned { continue; }
        for block in &mut messages[i].content {
            if let ContentBlock::ToolResult { tool_use_id, content, is_error, images, outcome, .. } = block {
                // 未知结果不是可安全重取的成功只读结果；即使工具名落入白名单也不得老化清除。
                if outcome.as_deref() == Some("outcomeUnknown") { continue; }
                // D3-② 截图类工具结果豁免老化：带非空 images 的 ToolResult 不替换为
                // 重取指针——"重取"语义对截图错误（屏幕已变，重取得到的不是当时的图）
                if !images.is_empty() { continue; }
                if *is_error { continue; }
                let Some((name, hint)) = tool_hints.get(tool_use_id.as_str()) else { continue };
                if !aging_tools.iter().any(|t| t == name) { continue; }
                if estimate_tokens(content) < min_result_tokens { continue; }
                *content = if hint.is_empty() {
                    format!("[结果已清理，可 {name} 重取]")
                } else {
                    format!("[结果已清理，可 {name} 重取: {hint}]")
                };
            }
        }
    }
}

/// tool_use ↔ tool_result 配对分析：返回每个 tool_use id 归属的消息索引组（assistant 消息 idx + 携带 result 块的 user 消息 idx 列表）
fn pair_groups(messages: &[Message]) -> Vec<(usize, Vec<usize>)> {
    let mut groups: Vec<(usize, Vec<usize>)> = Vec::new();
    let mut use_to_group: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    for (idx, msg) in messages.iter().enumerate() {
        for block in &msg.content {
            match block {
                ContentBlock::ToolUse { id, .. } => {
                    use_to_group.insert(id.clone(), groups.len());
                    groups.push((idx, Vec::new()));
                }
                ContentBlock::ToolResult { tool_use_id, .. } => {
                    if let Some(&g) = use_to_group.get(tool_use_id) {
                        groups[g].1.push(idx);
                    }
                }
                _ => {}
            }
        }
    }
    groups
}

/// 图片元数据占位正文（path + 像素尺寸）——K 折叠（ledger）/摘要剥图/预算逐出共用的降级形状
fn image_meta(img: &ImageRef) -> String {
    format!("{} {}x{}", img.path, img.width, img.height)
}

/// D3-③ 超预算图片逐出（truncate 级最前）：图片引用先于文本被逐出——最旧优先
/// 逐张替换为占位文本直到达标或无图可逐；只改投影不改账本。预算内零动作。
/// 独立 Image 块整块降级为 Text 占位；ToolResult.images 逐张摘除并在 content 追加占位。
fn evict_images_to_budget(messages: &mut [Message], budget: usize) {
    while messages.iter().map(estimate_message_tokens).sum::<usize>() > budget {
        // 时间序找最旧一张图：首个 Image 块或首个非空 images 的 ToolResult 的第 0 张
        let mut found = false;
        'find: for m in messages.iter_mut() {
            for b in &mut m.content {
                match b {
                    ContentBlock::Image { image } => {
                        let text = format!("[图片已逐出（超预算）: {}]", image_meta(image));
                        *b = ContentBlock::Text { text };
                        found = true;
                        break 'find;
                    }
                    ContentBlock::ToolResult { content, images, .. } if !images.is_empty() => {
                        let img = images.remove(0);
                        content.push_str(&format!("\n[图片已逐出（超预算）: {}]", image_meta(&img)));
                        found = true;
                        break 'find;
                    }
                    _ => {}
                }
            }
        }
        if !found { break; } // 无图可逐，交由后续文本级
    }
}

pub fn truncate_to_budget(history: &[Message], budget: usize) -> TruncateOutcome {
    // 第零步（D3-③）：超预算时图片引用先于文本被逐出（truncate 级最前）——
    // 任何文本截断/消息丢弃发生前先榨掉图片预算（旧截图是有毒资产，D17）
    let mut staged: Vec<Message> = history.to_vec();
    evict_images_to_budget(&mut staged, budget);

    // 第一步：单条超长 tool_result 头尾截断（始终执行，预算充足也做——单条巨块对模型是噪声）
    let messages: Vec<Message> = staged.iter().map(shrink_oversized_results).collect();
    let total: usize = messages.iter().map(estimate_message_tokens).sum();
    if total <= budget {
        return TruncateOutcome { messages, dropped: 0 };
    }

    // 第二步：从最早丢弃（pinned 除外），保持 tool 配对完整性
    let groups = pair_groups(&messages);
    // msg_idx → 必须同步丢弃的关联索引集合
    let mut linked: std::collections::HashMap<usize, Vec<usize>> = std::collections::HashMap::new();
    for (use_idx, result_idxs) in &groups {
        linked.entry(*use_idx).or_default().extend(result_idxs.iter().copied());
        for r in result_idxs {
            linked.entry(*r).or_default().push(*use_idx);
        }
    }

    let len = messages.len();
    let mut drop_set: std::collections::HashSet<usize> = std::collections::HashSet::new();
    let mut current = total;

    'outer: for idx in 0..len {
        if current <= budget { break; }
        if is_pinned(idx, len, &messages[idx]) || drop_set.contains(&idx) { continue; }
        // 连带组：本消息 + 关联消息全部可丢才丢（pinned 不可连带）
        let mut group = vec![idx];
        if let Some(extra) = linked.get(&idx) {
            group.extend(extra.iter().copied());
        }
        group.sort_unstable();
        group.dedup();
        if group.iter().any(|&i| is_pinned(i, len, &messages[i]) || drop_set.contains(&i)) {
            continue;
        }
        let saved: usize = group.iter().map(|&i| estimate_message_tokens(&messages[i])).sum();
        for i in group { drop_set.insert(i); }
        current = current.saturating_sub(saved);
        if current <= budget { break 'outer; }
    }

    let dropped = drop_set.len();
    let kept: Vec<Message> = messages.into_iter().enumerate()
        .filter(|(i, _)| !drop_set.contains(i))
        .map(|(_, m)| m)
        .collect();
    TruncateOutcome { messages: kept, dropped }
}

// ── SummarizingCompactor（六段式摘要压缩）──

pub const SIX_SECTIONS: [&str; 6] = ["Goal", "Constraints", "Progress", "Key Decisions", "Next Steps", "Critical Context"];
pub const SUMMARY_MARKER: &str = "<compaction-summary>";

/// 找到安全切点：从最新消息向前扫描，返回第一个"完整 turn 边界"的索引
/// 安全切点 = assistant 消息且不含 tool_use（turn 自然结束点），或含 tool_result 的消息（工具配对完整收尾）
/// 目标：保留 [cut_point..] 的消息，将 [0..cut_point] 压缩为摘要
pub fn find_cut_point(history: &[Message], keep_last: usize) -> usize {
    let len = history.len();
    if len <= keep_last {
        return 0;
    }
    let target = len - keep_last;
    for i in (0..=target).rev() {
        let msg = &history[i];
        let has_tool_use = msg.content.iter().any(|b| matches!(b, ContentBlock::ToolUse { .. }));
        let has_tool_result = msg.content.iter().any(|b| matches!(b, ContentBlock::ToolResult { .. }));
        if (msg.role == Role::Assistant && !has_tool_use) || has_tool_result {
            return i + 1;
        }
    }
    target
}

/// 构建六段式摘要 prompt（供 LLM 生成摘要）
pub fn build_summary_prompt(history: &[Message], previous_summary: Option<&str>) -> String {
    let mut prompt = String::from(
        "请将以下对话历史压缩为结构化摘要。严格按六段式输出，每段以 markdown 二级标题开头。\n\
         要求：保留所有关键决策、文件修改、代码片段引用、未解决问题；省略寒暄与重复内容。\n\n"
    );
    if let Some(prev) = previous_summary {
        prompt.push_str("【既有摘要】（在此基础上增量更新，不要重复已覆盖内容）:\n");
        prompt.push_str(prev);
        prompt.push_str("\n\n");
    }
    prompt.push_str("【待压缩对话】:\n");
    for msg in history {
        let role = match msg.role {
            Role::User => "User",
            Role::Assistant => "Assistant",
        };
        for block in &msg.content {
            match block {
                ContentBlock::Text { text } => {
                    prompt.push_str(&format!("{role}: {text}\n"));
                }
                ContentBlock::Thinking { thinking } => {
                    prompt.push_str(&format!("{role} [thinking]: {thinking}\n"));
                }
                ContentBlock::ToolUse { name, input, .. } => {
                    prompt.push_str(&format!("{role} [tool:{}]: {}\n", name, input));
                }
                ContentBlock::ToolResult { content, is_error, images, .. } => {
                    let status = if *is_error { "error" } else { "ok" };
                    prompt.push_str(&format!("{role} [tool_result:{}]: {}\n", status, content));
                    // D3-① 摘要前剥图：辅助模型无 vision 则含图请求必败——
                    // 图片引用一律降级为占位文本（元数据可溯源）
                    for img in images {
                        prompt.push_str(&format!(
                            "{role} [tool_result 附图已剥离: {}]\n", image_meta(img)));
                    }
                }
                // D3-① 同上：独立 Image 块在摘要输入中降级为占位文本
                ContentBlock::Image { image } => {
                    prompt.push_str(&format!(
                        "{role} [图片已剥离: {}]\n", image_meta(image)));
                }
            }
        }
    }
    prompt.push_str("\n【输出格式】:\n");
    for section in &SIX_SECTIONS {
        prompt.push_str(&format!("## {section}\n（内容）\n"));
    }
    prompt
}

/// 合并摘要：将新区段内容合并到既有摘要（按 section 匹配追加）
pub fn merge_summaries(existing: &str, new_section: &str) -> String {
    format!("{existing}\n\n---\n\n{new_section}")
}

/// 解析 LLM 返回的摘要文本（提取六段式结构，容错：缺失段落补空）
pub fn parse_summary_response(text: &str) -> String {
    let mut result = String::new();
    for section in &SIX_SECTIONS {
        let marker = format!("## {section}");
        if let Some(start) = text.find(&marker) {
            let end = text[start..].find("\n## ").map(|e| start + e).unwrap_or(text.len());
            result.push_str(&text[start..end]);
            result.push_str("\n\n");
        } else {
            result.push_str(&format!("## {section}\n（无）\n\n"));
        }
    }
    result.trim().to_string()
}

/// 摘要消息包装：将摘要文本包装为特殊 User 消息（带标记，供识别与排除）
pub fn wrap_summary_message(summary: &str, file_ops: &[String], tokens_before: usize, tokens_after: usize) -> Message {
    let mut text = format!(
        "{SUMMARY_MARKER}\n\
         本次压缩：{tokens_before} → {tokens_after} tokens\n\
         \n\
         {summary}"
    );
    if !file_ops.is_empty() {
        text.push_str("\n\n<file-operations>\n本周期已修改文件：\n");
        for f in file_ops {
            text.push_str(&format!("- {f}\n"));
        }
        text.push_str("</file-operations>");
    }
    Message {
        role: Role::User,
        content: vec![ContentBlock::Text { text }],
    }
}

/// 判断消息是否为摘要消息（排除重复压缩）
pub fn is_summary_message(msg: &Message) -> bool {
    msg.content.iter().any(|b| matches!(b, ContentBlock::Text { text } if text.contains(SUMMARY_MARKER)))
}

/// SummarizingCompactor 结果
pub struct SummarizeOutcome {
    pub messages: Vec<Message>,
    pub summary: Option<String>,
    pub dropped: usize,
    pub tokens_before: usize,
    pub tokens_after: usize,
}

/// SummarizingCompactor 主入口：LLM 摘要压缩（失败降级 Truncate）
/// previous_summary: 既有摘要（增量更新；None = 首次全量）
/// file_ops: 本周期文件操作列表（FileOperations 跨压缩追踪）
/// fetch_summary: 摘要获取策略（agent_loop 注入真实 LLM 调用；测试注入 mock）
pub async fn summarize_to_budget<F, Fut>(
    history: &[Message],
    budget: usize,
    previous_summary: Option<&str>,
    file_ops: &[String],
    keep_last_div: usize,
    keep_last_min: usize,
    fetch_summary: F,
) -> Result<SummarizeOutcome, String>
where
    F: FnOnce(String) -> Fut,
    Fut: std::future::Future<Output = Result<String, String>>,
{
    let tokens_before: usize = history.iter().map(estimate_message_tokens).sum();
    if tokens_before <= budget {
        return Ok(SummarizeOutcome {
            messages: history.to_vec(),
            summary: None,
            dropped: 0,
            tokens_before,
            tokens_after: tokens_before,
        });
    }

    // 1. 找切点：保留最近 N 条（M1 参数化：len/div 至少 min 条——code preset 默认 len/3 max 2）
    let keep_last = (history.len() / keep_last_div.max(1)).max(keep_last_min).min(history.len());
    let cut = find_cut_point(history, keep_last);
    let to_compress = &history[..cut];
    let to_keep = &history[cut..];

    if to_compress.is_empty() {
        return Ok(SummarizeOutcome {
            messages: history.to_vec(),
            summary: None,
            dropped: 0,
            tokens_before,
            tokens_after: tokens_before,
        });
    }

    // 2. 构建摘要 prompt + LLM 调用（kind=Compact，auxiliary model 槽）
    let prompt = build_summary_prompt(to_compress, previous_summary);
    let summary_result = fetch_summary(prompt).await;

    match summary_result {
        Ok(raw) => {
            // char 安全截断（字节切片切进多字节 CJK 会 panic——planc 报障）
            let head: String = raw.chars().take(100).collect();
            tracing::info!("[compact] LLM 摘要返回: len={} 前100字符={}", raw.len(), head);
            let summary = parse_summary_response(&raw);
            let summary_msg = wrap_summary_message(&summary, file_ops, tokens_before, 0);
            let mut messages = vec![summary_msg];
            messages.extend(to_keep.iter().cloned());
            let tokens_after: usize = messages.iter().map(estimate_message_tokens).sum();
            Ok(SummarizeOutcome {
                messages,
                summary: Some(summary),
                dropped: to_compress.len(),
                tokens_before,
                tokens_after,
            })
        }
        Err(e) => {
            // 降级：TruncateCompactor（可用性优先，未公开的设计文档 §13 风险缓解）
            tracing::warn!("[compact] LLM 摘要失败，降级 truncate: {e}");
            let outcome = truncate_to_budget(history, budget);
            let tokens_after: usize = outcome.messages.iter().map(estimate_message_tokens).sum();
            Ok(SummarizeOutcome {
                messages: outcome.messages,
                summary: None,
                dropped: outcome.dropped,
                tokens_before,
                tokens_after,
            })
        }
    }
}

// ── 手动压缩（context/compact：用户显式意图，无预算门控）──
// 与自动压缩的两点刻意差异：
// ① 无 budget early-return——用户点了就要压（自动压缩是 tokens_before<=budget 直通）；
// ② 摘要失败显式 Err，不降级 Truncate——持久边界下静默截断 = 永久丢头部投影，
//   违反用户预期（自动压缩的可用性优先降级保留：那是不可停的运行时场景）。

/// 手动压缩结果（facade 落 trace / timeline / 窗口统计）
#[derive(Debug)]
pub struct ManualOutcome {
    /// 摘要 idx0 + 保留尾部（投影形态，仅展示与统计用——权威投影仍由 build 产）
    pub messages: Vec<Message>,
    pub summary: String,
    pub dropped: usize,
    pub tokens_before: usize,
    pub tokens_after: usize,
    /// 保留尾部首行的账本 ts（build 持久边界锚点）
    pub boundary_ts: i64,
}

/// 手动压缩专用投影：messages + 每条消息首行 ts 平行数组（边界锚点）。
/// 并入规则与 as_llm_messages 一致（toolResult 并入上一条 user）；图片不折叠
/// （摘要 prompt 自剥图，保留区尾部交还 build 按原 keep_from 规则重投影）。
pub fn project_indexed(lines: &[crate::protocol::MessageLine]) -> (Vec<Message>, Vec<i64>) {
    use crate::protocol::MessageLine;
    let mut msgs: Vec<Message> = Vec::new();
    let mut heads: Vec<i64> = Vec::new();
    for line in lines {
        match line {
            MessageLine::User { ts, text, .. } => {
                msgs.push(Message { role: Role::User, content: vec![ContentBlock::Text { text: text.clone() }] });
                heads.push(*ts);
            }
            MessageLine::Assistant { ts, content, .. } => {
                msgs.push(Message { role: Role::Assistant, content: content.clone() });
                heads.push(*ts);
            }
            MessageLine::ToolResult {
                ts, tool_use_id, content, images, is_error, outcome, error_class,
                retry_policy, effect, reconcile_required,
            } => {
                let content = crate::ledger::render_tool_result_content(
                    content, outcome.as_deref(), error_class.as_deref(),
                    retry_policy.as_ref(), effect.as_deref(), *reconcile_required,
                );
                let block = ContentBlock::ToolResult {
                    tool_use_id: tool_use_id.clone(), content,
                    images: images.clone(), is_error: *is_error,
                    outcome: outcome.clone(), error_class: error_class.clone(),
                    retry_policy: retry_policy.clone(), effect: effect.clone(),
                    reconcile_required: *reconcile_required,
                };
                match msgs.last_mut() {
                    Some(m) if m.role == Role::User => m.content.push(block),
                    _ => {
                        msgs.push(Message { role: Role::User, content: vec![block] });
                        heads.push(*ts);
                    }
                }
            }
        }
    }
    (msgs, heads)
}

/// 手动压缩主入口：切点/摘要 prompt/包装与自动压缩同规则（find_cut_point 安全
/// 边界 + 六段式 + 增量合并既有摘要），产出持久边界 boundary_ts。
pub async fn manual_compact<F, Fut>(
    history: &[Message],
    head_ts: &[i64],
    previous_summary: Option<&str>,
    file_ops: &[String],
    keep_last_div: usize,
    keep_last_min: usize,
    fetch_summary: F,
) -> Result<ManualOutcome, String>
where
    F: FnOnce(String) -> Fut,
    Fut: std::future::Future<Output = Result<String, String>>,
{
    if history.len() <= keep_last_min || history.is_empty() {
        return Err("历史消息过少，无可压缩内容".into());
    }
    let tokens_before: usize = history.iter().map(estimate_message_tokens).sum();
    let keep_last = (history.len() / keep_last_div.max(1)).max(keep_last_min).min(history.len());
    let cut = find_cut_point(history, keep_last);
    let to_compress = &history[..cut];
    if to_compress.is_empty() {
        return Err("无可压缩历史（保留尾部已覆盖全部消息）".into());
    }
    let prompt = build_summary_prompt(to_compress, previous_summary);
    let raw = fetch_summary(prompt).await?;
    let summary = parse_summary_response(&raw);
    let summary_msg = wrap_summary_message(&summary, file_ops, tokens_before, 0);
    let mut messages = vec![summary_msg];
    messages.extend(history[cut..].iter().cloned());
    let tokens_after: usize = messages.iter().map(estimate_message_tokens).sum();
    Ok(ManualOutcome {
        messages,
        summary,
        dropped: to_compress.len(),
        tokens_before,
        tokens_after,
        boundary_ts: head_ts.get(cut).copied().unwrap_or(i64::MAX),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::*;

    fn user(text: &str) -> Message {
        Message { role: Role::User, content: vec![ContentBlock::Text { text: text.into() }] }
    }
    fn assistant_tool(id: &str) -> Message {
        Message { role: Role::Assistant, content: vec![ContentBlock::ToolUse {
            id: id.into(), name: "read".into(), input: serde_json::json!({"path":"a.rs"}) }] }
    }
    fn tool_result(id: &str, content: &str) -> Message {
        Message { role: Role::User, content: vec![ContentBlock::ToolResult {
            tool_use_id: id.into(), content: content.into(), images: vec![], is_error: false, outcome: None, error_class: None, retry_policy: None, effect: None, reconcile_required: None }] }
    }
    fn assistant_text(text: &str) -> Message {
        Message { role: Role::Assistant, content: vec![ContentBlock::Text { text: text.into() }] }
    }
    fn img(p: &str) -> ImageRef {
        ImageRef { path: p.into(), media_type: "image/jpeg".into(), width: 1_920, height: 1_080 }
    }

    #[test]
    fn age_tool_results_scopes_and_thresholds() {
        // 批3（§1.9）：5 个 sampling 轮——最近 3 轮（C/D/E）不动；更早轮里
        // 大 read 成功结果指针化，write/错误/小结果不动，配对与消息数不变
        let big = "x".repeat(1_200);   // ≈420 tok ≥ 256 门槛
        let small = "y".repeat(300);   // ≈105 tok < 256 门槛
        let tu = |id: &str, name: &str, path: &str| ContentBlock::ToolUse {
            id: id.into(), name: name.into(), input: serde_json::json!({ "path": path }) };
        let tr = |id: &str, content: &str, err: bool| ContentBlock::ToolResult {
            tool_use_id: id.into(), content: content.into(), images: vec![], is_error: err,
            outcome: None, error_class: None, retry_policy: None, effect: None,
            reconcile_required: None,
        };
        let asst = |blocks: Vec<ContentBlock>| Message { role: Role::Assistant, content: blocks };
        let ures = |blocks: Vec<ContentBlock>| Message { role: Role::User, content: blocks };

        let mut msgs = vec![user("首条任务")];
        // 轮 A（最老）：read 大 + read 小
        msgs.push(asst(vec![tu("r1", "read", "a.rs"), tu("r6", "read", "g.rs")]));
        msgs.push(ures(vec![tr("r1", &big, false), tr("r6", &small, false)]));
        // 轮 B：write 大 + read 大但错误
        msgs.push(asst(vec![tu("w1", "write", "b.rs"), tu("r3", "read", "d.rs")]));
        msgs.push(ures(vec![tr("w1", &big, false), tr("r3", &big, true)]));
        // 轮 C/D/E（最近 3 轮，保留区）
        for (id, p) in [("r2", "c.rs"), ("r4", "e.rs"), ("r5", "f.rs")] {
            msgs.push(asst(vec![tu(id, "read", p)]));
            msgs.push(ures(vec![tr(id, &big, false)]));
        }
        let len_before = msgs.len();
        age_tool_results(&mut msgs);

        assert_eq!(msgs.len(), len_before, "只改内容不删消息");
        let result_of = |mi: usize, bi: usize| -> (String, bool) {
            match &msgs[mi].content[bi] {
                ContentBlock::ToolResult { content, is_error, .. } => (content.clone(), *is_error),
                other => panic!("expected toolResult, got {other:?}"),
            }
        };
        // 轮 A：大 read → 指针；小 read → 原文
        assert_eq!(result_of(2, 0), ("[结果已清理，可 read 重取: a.rs]".into(), false));
        assert_eq!(result_of(2, 1), (small.clone(), false));
        // 轮 B：write 与错误 read → 原文
        assert_eq!(result_of(4, 0), (big.clone(), false));
        assert_eq!(result_of(4, 1), (big.clone(), true));
        // 保留区（轮 C/D/E）→ 原文
        assert_eq!(result_of(6, 0), (big.clone(), false));
        assert_eq!(result_of(8, 0), (big.clone(), false));
        assert_eq!(result_of(10, 0), (big.clone(), false));
    }

    #[test]
    fn age_tool_results_insufficient_rounds_noop() {
        let big = "x".repeat(1_200);
        let mut msgs = vec![
            user("首条"),
            assistant_tool("r1"),
            tool_result("r1", &big),
            assistant_tool("r2"),
            tool_result("r2", &big),
        ];
        age_tool_results(&mut msgs); // 仅 2 轮 < 3 → 无动作
        match &msgs[2].content[0] {
            ContentBlock::ToolResult { content, .. } => assert_eq!(content.len(), big.len()),
            other => panic!("{other:?}"),
        }
    }

    /// P1 缓存修订（turn 定格）：resolve/apply 拆分 + 边界冻结语义——
    /// 同一冻结边界对追加后的投影重复执行，旧区间字节与首轮完全一致（不产生
    /// 新的老化改写）；对照重算路径会随尾部推进老化新跨界条目（每轮分叉点）
    #[test]
    fn aging_frozen_boundary_keeps_prefix_stable() {
        let big = "x".repeat(1_200); // ≈420 tok ≥ 256 门槛
        // assistant_tool 的 input path 固定 a.rs → 指针文案均为 "可 read 重取: a.rs"
        let mk = |extra: &[&str]| -> Vec<Message> {
            let mut m = vec![user("任务")];
            // 轮 A（最老，可老化区）
            m.push(assistant_tool("r1"));
            m.push(tool_result("r1", &big));
            // 轮 B/C/D（首轮的最近 3 轮保留区）+ extra（后续轮追加）
            for id in ["r2", "r3", "r4"].iter().chain(extra.iter()) {
                m.push(assistant_tool(id));
                m.push(tool_result(id, &big));
            }
            m
        };

        // 轮 1 投影：resolve 边界并 apply（A 轮指针化，B/C/D 保留）
        let mut round1 = mk(&[]);
        let boundary = resolve_aging_boundary(&round1, 3).expect("4 轮 ≥ 3 应解析出边界");
        apply_aging(&mut round1, boundary, 256, &["read".to_string()]);
        match &round1[2].content[0] {
            ContentBlock::ToolResult { content, .. } =>
                assert_eq!(content, "[结果已清理，可 read 重取: a.rs]", "轮 A 大结果首轮即指针化"),
            other => panic!("{other:?}"),
        }
        // 首轮保留区原文（B 轮对照点）
        match &round1[4].content[0] {
            ContentBlock::ToolResult { content, .. } => assert_eq!(content.len(), big.len()),
            other => panic!("{other:?}"),
        }

        // 轮 2 投影（追加轮 E）：定格 apply 同一 boundary →
        // 旧区间字节与轮 1 完全一致（B 仍是原文，无新老化改写）
        let mut round2 = mk(&["r5"]);
        apply_aging(&mut round2, boundary, 256, &["read".to_string()]);
        for i in 0..round1.len() {
            assert_eq!(round1[i].content, round2[i].content,
                "定格边界下旧区间投影字节必须逐块一致（msg#{i}）");
        }
        // 追加的轮 E 保持原文（定格时在保留区）
        match &round2[round2.len() - 1].content[0] {
            ContentBlock::ToolResult { content, .. } => assert_eq!(content.len(), big.len()),
            other => panic!("{other:?}"),
        }

        // 对照：重算路径（旧行为）边界右移 → B 轮跨界被新指针化（历史中间改写 =
        // 缓存前缀分叉点，正是定格要消除的对象）
        let mut naive = mk(&["r5"]);
        age_tool_results_with(&mut naive, 3, 256, &["read".to_string()]);
        match &naive[4].content[0] {
            ContentBlock::ToolResult { content, .. } =>
                assert_eq!(content, "[结果已清理，可 read 重取: a.rs]",
                    "重算路径 B 轮新跨界被指针化（分叉点推进——对照成立）"),
            other => panic!("{other:?}"),
        }
    }

    /// P1 缓存修订：resolve 边界取值——倒数第 keep_recent_rounds 个 assistant 的索引；
    /// 轮数不足返回 None（快照 boundary=None 语义，每轮现算直到轮数够）
    #[test]
    fn resolve_aging_boundary_value_and_insufficient() {
        let msgs = vec![
            user("首条"),
            assistant_tool("r1"),           // assistant#1（idx 1）
            tool_result("r1", "x"),
            assistant_text("t"),            // assistant#2（idx 3）
            assistant_tool("r2"),           // assistant#3（idx 4）
            tool_result("r2", "y"),
            assistant_tool("r3"),           // assistant#4（idx 6，最后一个）
            tool_result("r3", "z"),
        ];
        assert_eq!(resolve_aging_boundary(&msgs, 1), Some(6), "K=1 → 最后一个 assistant idx");
        assert_eq!(resolve_aging_boundary(&msgs, 3), Some(3), "K=3 → 倒数第 3 个 assistant（含纯文本轮）idx");
        assert_eq!(resolve_aging_boundary(&msgs, 4), Some(1), "K=4 → 最早的 assistant idx");
        assert_eq!(resolve_aging_boundary(&msgs, 5), None, "仅 4 轮 < 5 → None");
    }

    /// D3-②：带非空 images 的 ToolResult 豁免老化——"重取指针"对截图语义错误
    /// （屏幕已变，重取得到的不是当时的图）；同轮同工具名（read）无图结果照常老化，
    /// 证明豁免来自 images 而非工具名白名单
    #[test]
    fn aging_exempts_image_carrying_tool_results() {
        let big = "x".repeat(1_200); // ≈420 tok ≥ 256 门槛
        let tu = |id: &str, path: &str| ContentBlock::ToolUse {
            id: id.into(), name: "read".into(), input: serde_json::json!({ "path": path }) };
        let tr_plain = |id: &str, content: &str| ContentBlock::ToolResult {
            tool_use_id: id.into(), content: content.into(), images: vec![], is_error: false, outcome: None, error_class: None, retry_policy: None, effect: None, reconcile_required: None };
        let tr_img = |id: &str, content: &str, p: &str| ContentBlock::ToolResult {
            tool_use_id: id.into(), content: content.into(), images: vec![img(p)], is_error: false, outcome: None, error_class: None, retry_policy: None, effect: None, reconcile_required: None };
        let asst = |blocks: Vec<ContentBlock>| Message { role: Role::Assistant, content: blocks };
        let ures = |blocks: Vec<ContentBlock>| Message { role: Role::User, content: blocks };

        let mut msgs = vec![user("任务")];
        // 轮 A（最老）：read 大结果带图（豁免）+ read 大结果无图（老化对照）
        msgs.push(asst(vec![tu("p1", "shot.png"), tu("p2", "b.txt")]));
        msgs.push(ures(vec![tr_img("p1", &big, "shot.png"), tr_plain("p2", &big)]));
        // 轮 B/C/D：凑满 3 轮保留区
        for id in ["r2", "r3", "r4"] {
            msgs.push(asst(vec![tu(id, "x.rs")]));
            msgs.push(ures(vec![tr_plain(id, &big)]));
        }
        age_tool_results_with(&mut msgs, 3, 256, &["read".to_string()]);

        // 带图结果：content 与 images 均原样（不老化、不丢引用）
        match &msgs[2].content[0] {
            ContentBlock::ToolResult { content, images, .. } => {
                assert_eq!(content.len(), big.len(), "带图 ToolResult 豁免老化");
                assert_eq!(images.len(), 1);
                assert_eq!(images[0].path, "shot.png");
            }
            other => panic!("{other:?}"),
        }
        // 同轮无图对照：照常指针化
        match &msgs[2].content[1] {
            ContentBlock::ToolResult { content, .. } =>
                assert_eq!(content, "[结果已清理，可 read 重取: b.txt]"),
            other => panic!("{other:?}"),
        }
    }

    /// D3-①：摘要输入纯文本化——发送辅助模型前图片一律占位文本
    /// （辅助模型无 vision 则含图请求必败），ToolResult.images 与独立 Image 块同规
    #[test]
    fn summary_prompt_strips_images_to_placeholders() {
        let history = vec![Message {
            role: Role::User,
            content: vec![
                ContentBlock::ToolResult {
                    tool_use_id: "t1".into(), content: "截图成功".into(),
                    images: vec![img("s/1.jpg")], is_error: false, outcome: None, error_class: None, retry_policy: None, effect: None, reconcile_required: None },
                ContentBlock::Image { image: img("s/2.jpg") },
            ],
        }];
        let prompt = build_summary_prompt(&history, None);
        assert!(prompt.contains("User [tool_result:ok]: 截图成功"));
        assert!(prompt.contains("[tool_result 附图已剥离: s/1.jpg 1920x1080]"));
        assert!(prompt.contains("[图片已剥离: s/2.jpg 1920x1080]"));
    }

    /// D3-③：超预算时图片引用先于文本被逐出（truncate 级最前）——逐图（占位替换）
    /// 达标则一条消息不丢；最旧优先逐张；预算内零动作
    #[test]
    fn over_budget_evicts_images_before_text_messages() {
        let with_img = |id: &str, p: &str| Message { role: Role::User, content: vec![
            ContentBlock::ToolResult {
                tool_use_id: id.into(), content: format!("结果 {id}"),
                images: vec![img(p)], is_error: false, outcome: None, error_class: None, retry_policy: None, effect: None, reconcile_required: None }] };
        let mut history = vec![user("首条需求")];
        for i in 0..4 {
            history.push(with_img(&format!("t{i}"), &format!("s/{i}.jpg")));
        }
        history.push(user("最后输入"));

        // 预算内：零动作（图片全保留）
        let rich = truncate_to_budget(&history, 1_000_000);
        assert_eq!(rich.dropped, 0);
        assert!(rich.messages.iter().any(|m| m.content.iter().any(|b|
            matches!(b, ContentBlock::ToolResult { images, .. } if !images.is_empty()))));

        // 预算取"逐完全部图后达标"区间（占位开销远小于单图 2765 tok，+500 容差仍在）
        let total_with: usize = history.iter().map(estimate_message_tokens).sum();
        let mut stripped = history.clone();
        for m in &mut stripped {
            for b in &mut m.content {
                if let ContentBlock::ToolResult { images, .. } = b { images.clear(); }
            }
        }
        let total_without: usize = stripped.iter().map(estimate_message_tokens).sum();
        let budget = total_without + 500;
        assert!(budget < total_with, "预算须确实触发逐出");
        let outcome = truncate_to_budget(&history, budget);
        assert_eq!(outcome.dropped, 0, "图片先于文本：逐图达标后不得丢消息");
        let mut placeholders = 0;
        for m in &outcome.messages {
            for b in &m.content {
                if let ContentBlock::ToolResult { content, images, .. } = b {
                    assert!(images.is_empty(), "图片应全部逐出");
                    if content.contains("[图片已逐出（超预算）: ") { placeholders += 1; }
                }
            }
        }
        assert_eq!(placeholders, 4);
        assert!(outcome.messages.iter().any(|m| matches!(&m.content[0],
            ContentBlock::Text { text } if text == "首条需求")));
        assert_eq!(outcome.messages.len(), history.len());

        // 最旧优先：预算只容逐一张（要求减量 1500 < 单图净省 ≈2745）时仅 t0 被逐
        let partial = truncate_to_budget(&history, total_with - 1_500);
        assert_eq!(partial.dropped, 0);
        match &partial.messages[1].content[0] {
            ContentBlock::ToolResult { content, images, .. } => {
                assert!(images.is_empty(), "最旧的 t0 图被逐");
                assert!(content.contains("[图片已逐出（超预算）: s/0.jpg 1920x1080]"));
            }
            other => panic!("{other:?}"),
        }
        for mi in 2..=4 {
            match &partial.messages[mi].content[0] {
                ContentBlock::ToolResult { images, .. } =>
                    assert_eq!(images.len(), 1, "较新图片保留"),
                other => panic!("{other:?}"),
            }
        }
    }

    #[test]
    fn pinned_first_user_never_dropped() {
        let mut history = vec![user("首条需求")];
        for i in 0..50 {
            history.push(user(&format!("填充消息 {i}，内容足够长以占用预算，").repeat(20)));
        }
        history.push(user("最后输入"));
        let outcome = truncate_to_budget(&history, 2_000);
        // 首条（pinned）保留
        assert!(outcome.messages.iter().any(|m| matches!(&m.content[0],
            ContentBlock::Text { text } if text == "首条需求")));
        // 末条（pinned）保留
        let last = outcome.messages.last().unwrap();
        assert!(matches!(&last.content[0], ContentBlock::Text { text } if text == "最后输入"));
        assert!(outcome.dropped > 0);
    }

    #[test]
    fn tool_pair_integrity() {
        // assistant(toolUse t1) + toolResult(t1) 必须成对保留/丢弃
        let mut history = vec![user("首条")];
        for i in 0..10 {
            history.push(assistant_tool(&format!("t{i}")));
            history.push(tool_result(&format!("t{i}"), &"结果内容".repeat(100)));
        }
        history.push(user("最后"));
        let outcome = truncate_to_budget(&history, 1_500);
        // 校验：任何 toolUse 都有对应 toolResult，反之亦然
        let mut use_ids: Vec<&str> = Vec::new();
        let mut result_ids: Vec<&str> = Vec::new();
        for m in &outcome.messages {
            for b in &m.content {
                match b {
                    ContentBlock::ToolUse { id, .. } => use_ids.push(id),
                    ContentBlock::ToolResult { tool_use_id, .. } => result_ids.push(tool_use_id),
                    _ => {}
                }
            }
        }
        for id in &use_ids {
            assert!(result_ids.contains(id), "toolUse {id} 缺 toolResult");
        }
        for id in &result_ids {
            assert!(use_ids.contains(id), "toolResult {id} 缺 toolUse");
        }
    }

    #[test]
    fn oversized_tool_result_head_tail_truncated() {
        let big = "x".repeat(30_000); // ~10K token > 800*2 头尾预算
        let history = vec![user("首条"), tool_result("t1", &big), user("最后")];
        let outcome = truncate_to_budget(&history, 100_000); // 预算充足也做单条截断
        let result = outcome.messages.iter().find_map(|m| m.content.iter().find_map(|b|
            if let ContentBlock::ToolResult { content, .. } = b { Some(content.clone()) } else { None })).unwrap();
        assert!(result.len() < big.len());
        assert!(result.contains("[中间截断"));
        assert!(result.starts_with("xxx"));
        assert!(result.ends_with("xxx"));
        assert_eq!(outcome.dropped, 0);
    }

    #[test]
    fn budget_met() {
        let mut history = vec![user("首条")];
        for i in 0..30 {
            history.push(user(&"长消息".repeat(200)));
            let _ = i;
        }
        history.push(user("最后"));
        let outcome = truncate_to_budget(&history, 2_000);
        let after: usize = outcome.messages.iter().map(crate::budget::estimate_message_tokens).sum();
        assert!(after <= 2_000 + 200, "压缩后应贴近预算（误差一条消息），实际 {after}");
    }

    #[test]
    fn find_cut_point_at_turn_boundary() {
        let history = vec![
            user("u1"),
            assistant_text("a1"),
            user("u2"),
            assistant_tool("t1"),
            tool_result("t1", "r1"),
            assistant_text("a2"),
            user("u3"),
            assistant_text("a3"),
        ];
        let cut = find_cut_point(&history, 4);
        assert_eq!(cut, 5);
    }

    #[test]
    fn find_cut_point_excludes_tool_use() {
        let history = vec![
            user("u1"),
            assistant_tool("t1"),
            tool_result("t1", "r1"),
            assistant_tool("t2"),
            tool_result("t2", "r2"),
            assistant_text("a1"),
        ];
        let cut = find_cut_point(&history, 2);
        assert_eq!(cut, 5);
    }

    #[test]
    fn six_section_prompt_structure() {
        let history = vec![user("需求"), assistant_text("回复")];
        let prompt = build_summary_prompt(&history, None);
        assert!(prompt.contains("## Goal"));
        assert!(prompt.contains("## Constraints"));
        assert!(prompt.contains("## Progress"));
        assert!(prompt.contains("## Key Decisions"));
        assert!(prompt.contains("## Next Steps"));
        assert!(prompt.contains("## Critical Context"));
        assert!(prompt.contains("需求"));
        assert!(prompt.contains("回复"));
    }

    #[test]
    fn incremental_summary_merges() {
        let old_summary = "## Goal\n完成用户认证模块\n\n## Progress\n已实现基础登录";
        let new_section = "## Progress\n新增 JWT 刷新逻辑";
        let merged = merge_summaries(old_summary, new_section);
        assert!(merged.contains("完成用户认证模块"));
        assert!(merged.contains("新增 JWT 刷新逻辑"));
    }

    #[tokio::test]
    async fn summarize_to_budget_fallback_on_llm_error() {
        let history = vec![
            user("首条"),
            assistant_text("a1"),
        ];
        let outcome = summarize_to_budget(&history, 1_000, None, &[], 3, 2, |_prompt| async {
            Err::<String, String>("mock llm unavailable".into())
        }).await;
        assert!(outcome.is_ok());
        let outcome = outcome.unwrap();
        assert!(outcome.summary.is_none());
        assert!(outcome.messages.len() <= history.len());
    }

    #[tokio::test]
    async fn summarize_to_budget_under_budget_passthrough() {
        let history = vec![user("短消息")];
        let outcome = summarize_to_budget(&history, 100_000, None, &[], 3, 2, |_prompt| async {
            Err::<String, String>("unreachable".into())
        }).await.unwrap();
        assert_eq!(outcome.messages.len(), 1);
        assert!(outcome.summary.is_none());
        assert_eq!(outcome.dropped, 0);
    }

    #[tokio::test]
    async fn summarize_to_budget_success_path() {
        // mock LLM 返回六段式摘要 → 摘要消息 + 保留尾部
        let mut history = vec![user("首条需求")];
        for i in 0..10 {
            history.push(assistant_text(&format!("中间回复 {i}，内容足够长以占用预算，").repeat(100)));
            history.push(user(&format!("中间追问 {i}")));
        }
        history.push(user("最后输入"));
        let mock_summary = "## Goal\n测试目标\n\n## Constraints\n约束\n\n## Progress\n进展\n\n## Key Decisions\n决策\n\n## Next Steps\n下一步\n\n## Critical Context\n关键上下文";
        let outcome = summarize_to_budget(&history, 2_000, None, &["src/a.rs".to_string()], 3, 2, |_prompt| {
            let s = mock_summary.to_string();
            async move { Ok::<String, String>(s) }
        }).await.unwrap();
        assert!(outcome.summary.is_some());
        let summary = outcome.summary.unwrap();
        assert!(summary.contains("## Goal"));
        assert!(summary.contains("## Critical Context"));
        // 首条是摘要消息（带标记 + file-operations）
        assert!(is_summary_message(&outcome.messages[0]));
        if let ContentBlock::Text { text } = &outcome.messages[0].content[0] {
            assert!(text.contains(SUMMARY_MARKER));
            assert!(text.contains("<file-operations>"));
            assert!(text.contains("src/a.rs"));
        } else {
            panic!("首条应为文本摘要消息");
        }
        // 尾部保留最近消息
        assert!(outcome.messages.len() > 1);
        assert!(outcome.dropped > 0);
    }

    /// 手动压缩：project_indexed 并入规则（toolResult 并入 user / 独立成条）与
    /// head_ts 锚点（并入时取首行 ts）；manual_compact 无门控压缩 + boundary_ts
    /// 落在保留尾部首行 + 增量合并既有摘要
    #[tokio::test]
    async fn manual_compact_and_project_indexed() {
        use crate::protocol::MessageLine;
        // 5 行账本：user(t=1) → toolResult(t=2, 并入 user) → assistant(t=3) →
        // user(t=4) → user(t=5)
        let lines = vec![
            MessageLine::User { ts: 1, text: "任务".into(), turn_id: None },
            MessageLine::ToolResult { ts: 2, tool_use_id: "t1".into(),
                content: "r1".into(), images: vec![], is_error: false, outcome: None, error_class: None, retry_policy: None, effect: None, reconcile_required: None },
            MessageLine::Assistant { ts: 3, turn_id: "turn-1".into(),
                content: vec![ContentBlock::Text { text: "回复".into() }] },
            MessageLine::User { ts: 4, text: "追问".into(), turn_id: None },
            MessageLine::User { ts: 5, text: "再问".into(), turn_id: None },
        ];
        let (msgs, heads) = project_indexed(&lines);
        assert_eq!(msgs.len(), 4, "toolResult 并入首条 user");
        assert_eq!(msgs[0].content.len(), 2, "Text + ToolResult 两块");
        assert_eq!(heads, vec![1, 3, 4, 5], "head_ts 取每条消息首行 ts");

        // toolResult 无前置 user → 独立成条（head_ts = 该行 ts）
        let (m2, h2) = project_indexed(&lines[1..2]);
        assert_eq!(m2.len(), 1);
        assert_eq!(h2, vec![2]);

        // manual_compact：mock 摘要成功 → 摘要 idx0 + 尾部；boundary = 尾部首行 ts
        let history = vec![
            user("首条需求"), assistant_text(&"中间回复".repeat(200)),
            assistant_text(&"再来一轮".repeat(200)), user("最后输入"),
        ];
        let head_ts = vec![10i64, 11, 12, 13];
        let mock = "## Goal\n手动压缩目标\n\n## Constraints\n无\n\n## Progress\n进展\n\n## Key Decisions\n决策\n\n## Next Steps\n无\n\n## Critical Context\n上下文";
        let out = manual_compact(&history, &head_ts, Some("## Goal\n既有摘要"), &[], 3, 2, |prompt| {
            assert!(prompt.contains("既有摘要"), "增量合并：既有摘要进 prompt");
            let s = mock.to_string();
            async move { Ok::<String, String>(s) }
        }).await.unwrap();
        assert!(out.summary.contains("## Goal"));
        assert!(is_summary_message(&out.messages[0]));
        // len=4 keep_last=2 → find_cut_point 向前找安全边界：history[2] 为无
        // tool_use 的 assistant（turn 自然结束点）→ cut=3，保留 [3..] 共 1 条
        assert_eq!(out.dropped, 3);
        assert_eq!(out.messages.len(), 2, "摘要 + 保留 1 条");
        assert_eq!(out.boundary_ts, head_ts[3], "边界 = 保留尾部首行 ts");
        assert!(out.tokens_after < out.tokens_before);

        // 历史过少（≤ keep_last_min）→ 显式拒绝（无门控也不压碎尾部）
        let err = manual_compact(&history[..2], &[10, 11], None, &[], 3, 2, |_| {
            let s = String::new();
            async move { Ok::<String, String>(s) }
        }).await.unwrap_err();
        assert!(err.contains("过少"));

        // 摘要失败 → 显式 Err（不降级 Truncate——持久边界下静默截断违反用户预期）
        let err = manual_compact(&history, &head_ts, None, &[], 3, 2, |_| {
            let e = "llm down".to_string();
            async move { Err::<String, String>(e) }
        }).await.unwrap_err();
        assert!(err.contains("llm down"));
    }
}
