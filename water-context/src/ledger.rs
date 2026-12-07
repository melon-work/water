// ── 账本客户端：context → #water-session 游标拉取（窗口是缓存，权威在 session）──

use std::sync::Arc;

use serde_json::{json, Value};

use crate::protocol::{ContentBlock, ImageRef, Message, MessageLine, Role};
use crate::rpc::call_plugin_rpc;
use crate::State;

const SESSION: &str = "#water-session";

/// D17 K 张质量性保留：投影时每个会话仅最近 K 张截图保留为图片块，更早的降级为
/// 文本元数据占位——旧截图是有毒资产（屏幕已变，模型照旧图点不存在的位置）。
/// K 与预算正交（预算逐出退居 truncate 级兜底）；实现期可调（设计建议 K≈2-4）
pub const IMAGE_KEEP_RECENT: usize = 3;

/// 全量消息轨读取 → llm messages（user/assistant 直通；toolResult 并入 user 角色）
pub async fn get_history(state: &Arc<State>, sid: &str) -> Result<Vec<Message>, String> {
    let lines = get_lines(state, sid).await?;
    Ok(as_llm_messages(lines))
}

/// 消息轨行拉取（不投影）——P1 缓存修订：拆出投影前一步，供 facade 在投影前
/// 做 turn 定格判定（图片保留边界冻结后再投影，轮间字节稳定）
pub async fn get_lines(state: &Arc<State>, sid: &str) -> Result<Vec<MessageLine>, String> {
    Ok(get_lines_with_seq(state, sid)
        .await?
        .into_iter()
        .map(|(_, l)| l)
        .collect())
}

/// 消息轨行拉取（带物理行号 seq）——批2 build digest：session 读侧注入的
/// seq 原先剥除，digest 的 fromSeq/toSeq（本次消费的账本行范围）需要它
pub async fn get_lines_with_seq(
    state: &Arc<State>,
    sid: &str,
) -> Result<Vec<(u64, MessageLine)>, String> {
    let v = call_plugin_rpc(
        state,
        SESSION,
        "session/getEntries",
        json!({ "sessionId": sid, "fromSeq": 1, "limit": 1_000_000_000 }),
        30,
    )
    .await?;
    let entries = v["entries"].as_array().cloned().unwrap_or_default();
    let mut lines: Vec<(u64, MessageLine)> = Vec::with_capacity(entries.len());
    for mut e in entries {
        let seq = if let Some(obj) = e.as_object_mut() {
            obj.remove("seq").and_then(|s| s.as_u64()).unwrap_or(0) // 读侧注入字段，非行格式
        } else {
            0
        };
        if let Ok(l) = serde_json::from_value::<MessageLine>(e) {
            lines.push((seq, l));
        }
    }
    Ok(lines)
}

/// 账本行内图片总数（D17 keep_from 计算与定格冻结共用）
pub fn count_images(lines: &[MessageLine]) -> usize {
    lines
        .iter()
        .map(|l| match l {
            MessageLine::ToolResult { images, .. } => images.len(),
            _ => 0,
        })
        .sum()
}

/// 执行轨读取（compaction 摘要 / FileOperations 提取）
pub async fn get_trace(state: &Arc<State>, sid: &str) -> Vec<Value> {
    match call_plugin_rpc(
        state,
        SESSION,
        "session/getEntries",
        json!({ "sessionId": sid, "rail": "trace" }),
        30,
    )
    .await
    {
        Ok(v) => v["entries"].as_array().cloned().unwrap_or_default(),
        Err(e) => {
            tracing::warn!("执行轨读取失败（{sid}）: {e}");
            Vec::new()
        }
    }
}

/// 从原始执行轨重建仍未对账的写调用。只认显式 outcomeResolved 解除；
/// 后续 read、确定结果或 compaction 都不能隐式清除未知写副作用。
pub fn pending_write_safety_section(trace: &[Value]) -> Option<String> {
    let mut pending: Vec<&Value> = Vec::new();
    for event in trace {
        match event["op"].as_str() {
            Some("toolResult") if event["outcome"].as_str() == Some("outcomeUnknown") => {
                let Some(id) = event["toolUseId"].as_str().filter(|id| !id.is_empty()) else {
                    continue;
                };
                let tool = event["tool"].as_str().unwrap_or("");
                let effect = event["effect"].as_str();
                let mutating = match effect {
                    Some("readOnly" | "readonly" | "read" | "none") => false,
                    Some(_) => true,
                    None => !matches!(
                        tool,
                        "read"
                            | "glob"
                            | "grep"
                            | "bash_output"
                            | "web_fetch"
                            | "task_output"
                            | "todo_read"
                            | "session_list"
                            | "session_search"
                            | "session_read"
                    ),
                };
                if !mutating {
                    continue;
                }
                if let Some(index) = pending.iter().position(|old| old["toolUseId"] == id) {
                    pending[index] = event;
                } else {
                    pending.push(event);
                }
            }
            Some("outcomeResolved") => {
                if let Some(id) = event["toolUseId"].as_str() {
                    pending.retain(|old| old["toolUseId"].as_str() != Some(id));
                }
            }
            _ => {}
        }
    }
    if pending.is_empty() {
        return None;
    }
    let mut text = String::from(
        "<unresolved-write-outcomes>\n\
         安全约束：以下写调用结果未知，可能已执行。必须先只读对账，禁止等价写重试；\
         只有对应 outcomeResolved 才可解除。\n",
    );
    for event in pending {
        text.push_str(&format!(
            "- toolUseId={} tool={}",
            event["toolUseId"].as_str().unwrap_or(""),
            event["tool"].as_str().unwrap_or("unknown"),
        ));
        text.push('\n');
    }
    text.push_str("</unresolved-write-outcomes>");
    Some(text)
}

/// 安全段进入 system 而非待压缩 history：原始 trace 每轮全量重算，压缩/手动边界均不能丢。
pub fn system_with_pending_write_safety(system: &str, trace: &[Value]) -> String {
    match pending_write_safety_section(trace) {
        Some(section) if system.is_empty() => section,
        Some(section) => format!("{system}\n\n{section}"),
        None => system.to_string(),
    }
}

/// 消息轨行 → llm messages（迁自 agent ledger_client as_llm_messages）
/// D17：ToolResult.images 投影为 ContentBlock 图片面（随 ToolResult 块内联），
/// 每会话仅最近 IMAGE_KEEP_RECENT 张保留，更早降级为文本元数据占位
pub fn as_llm_messages(lines: Vec<MessageLine>) -> Vec<Message> {
    let total_images = count_images(&lines);
    let keep_from = total_images.saturating_sub(IMAGE_KEEP_RECENT);
    as_llm_messages_with(lines, keep_from)
}

/// 将结构化结果元数据复制到模型一定可见的 content 前缀。
/// OpenAI 适配层只传 tool message content，不能只依赖 ToolResult 的可选字段。
pub fn render_tool_result_content(
    content: &str,
    outcome: Option<&str>,
    error_class: Option<&str>,
    retry_policy: Option<&Value>,
    effect: Option<&str>,
    reconcile_required: Option<bool>,
) -> String {
    if outcome.is_none()
        && error_class.is_none()
        && retry_policy.is_none()
        && effect.is_none()
        && reconcile_required.is_none()
    {
        return content.to_string();
    }
    let mut fields = Vec::new();
    if let Some(value) = outcome {
        fields.push(format!("outcome={value}"));
    }
    if let Some(value) = error_class {
        fields.push(format!("errorClass={value}"));
    }
    if let Some(value) = retry_policy {
        match value {
            Value::Object(policy) => {
                let fields_before = fields.len();
                for key in ["mode", "reason", "retryAfterMs"] {
                    if let Some(value) = policy.get(key) {
                        let value = value
                            .as_str()
                            .map(str::to_string)
                            .unwrap_or_else(|| value.to_string());
                        fields.push(format!("retryPolicy.{key}={value}"));
                    }
                }
                if fields.len() == fields_before {
                    fields.push(format!("retryPolicy={value}"));
                }
            }
            Value::String(legacy) => fields.push(format!("retryPolicy={legacy}")),
            other => fields.push(format!("retryPolicy={other}")),
        }
    }
    if let Some(value) = effect {
        fields.push(format!("effect={value}"));
    }
    if let Some(value) = reconcile_required {
        fields.push(format!("reconcileRequired={value}"));
    }
    let warning = if outcome == Some("outcomeUnknown") {
        "；结果未知，可能已执行；先只读对账；禁止等价写重试"
    } else {
        ""
    };
    format!(
        "[工具结果元数据：{}{}]\n{}",
        fields.join("；"),
        warning,
        content
    )
}

/// 显式 keep_from 投影（P1 缓存修订）——keep_from 冻结后同 turn 各轮投影字节
/// 完全一致：图片折叠边界随尾部增长逐轮推进是缓存前缀分叉点（第 4 张新图出现
/// 时最旧一张被改写为占位），定格为 turn 首轮值后 turn 内不再推进，turn 切换时
/// 调用方重算一次。keep_from > 总张数时安全退化为全折叠（调用方负责失效重算）。
pub fn as_llm_messages_with(lines: Vec<MessageLine>, keep_from: usize) -> Vec<Message> {
    as_llm_messages_with_ts(lines, keep_from)
        .into_iter()
        .map(|(m, _)| m)
        .collect()
}

/// as_llm_messages_with 的带 ts 版（② 自动压缩持久化）：每条投影消息附带其
/// **首个来源账本行**的 ts——tool_result 并入上一条 user 时归属该合并消息的
/// 首行 ts。压缩切点（保留尾段首消息）经此映射回账本行 ts 得 boundary_ts
/// （同秒碰撞多保留，与手动边界同语义）。
pub fn as_llm_messages_with_ts(lines: Vec<MessageLine>, keep_from: usize) -> Vec<(Message, i64)> {
    let mut imgs_seen = 0usize;
    let mut msgs: Vec<(Message, i64)> = Vec::new();
    for line in lines {
        let origin_ts = line_ts(&line);
        match line {
            MessageLine::User { text, .. } => msgs.push((
                Message {
                    role: Role::User,
                    content: vec![ContentBlock::Text { text }],
                },
                origin_ts,
            )),
            MessageLine::Assistant { content, .. } => msgs.push((
                Message {
                    role: Role::Assistant,
                    content,
                },
                origin_ts,
            )),
            MessageLine::ToolResult {
                tool_use_id,
                mut content,
                is_error,
                mut images,
                outcome,
                error_class,
                retry_policy,
                effect,
                reconcile_required,
                ..
            } => {
                content = render_tool_result_content(
                    &content,
                    outcome.as_deref(),
                    error_class.as_deref(),
                    retry_policy.as_ref(),
                    effect.as_deref(),
                    reconcile_required,
                );
                // D17：早于 keep_from 的图片折叠为占位文本（path + 像素尺寸元数据）
                let mut kept: Vec<ImageRef> = Vec::with_capacity(images.len());
                for img in images.drain(..) {
                    if imgs_seen >= keep_from {
                        kept.push(img);
                    } else {
                        content.push_str(&format!(
                            "\n[历史截图已折叠: {} {}x{}]",
                            img.path, img.width, img.height
                        ));
                    }
                    imgs_seen += 1;
                }
                // tool_result 属于 user 角色消息（Anthropic 语义）；并入上一条 user 或独立成条
                let block = ContentBlock::ToolResult {
                    tool_use_id,
                    content,
                    images: kept,
                    is_error,
                    outcome,
                    error_class,
                    retry_policy,
                    effect,
                    reconcile_required,
                };
                match msgs.last_mut() {
                    Some((m, _)) if m.role == Role::User => m.content.push(block),
                    _ => msgs.push((
                        Message {
                            role: Role::User,
                            content: vec![block],
                        },
                        origin_ts,
                    )),
                }
            }
        }
    }
    msgs
}

/// 从执行轨提取 FileOperations（write/edit 工具调用记录——跨压缩追踪）。
/// 并入 fork 继承记录（内部计划 M4；water-session 子会话 fork 写入的
/// {op:"fileOps", paths:[…]}）：子会话的消息轨是父会话的快照、执行轨是新的，父会话改过的
/// 文件只能由这条记录带出——摘要头与世界状态段由此与父会话口径衔接
pub fn extract_file_operations(trace: &[Value]) -> Vec<String> {
    trace
        .iter()
        .flat_map(|v| {
            if v["op"] == "toolResult" && (v["tool"] == "write" || v["tool"] == "edit") {
                v["args"]["path"].as_str().into_iter().collect::<Vec<_>>()
            } else if v["op"] == "fileOps" {
                v["paths"].as_array().into_iter().flatten().filter_map(Value::as_str).collect()
            } else {
                Vec::new()
            }
        })
        .map(|s| s.to_string())
        .collect::<std::collections::HashSet<_>>()
        .into_iter()
        .collect()
}

/// 既有摘要（上次压缩的摘要内容，供增量更新——从 trace 尾部找最近含摘要的 compaction）
pub fn previous_summary(trace: &[Value]) -> Option<String> {
    trace
        .iter()
        .rev()
        .find(|v| v["op"] == "compaction" && v["hasSummary"] == true)
        .and_then(|v| v["summary"].as_str().map(|s| s.to_string()))
}

/// 最近一次真实 usage 的上下文实耗 = input + cacheRead + cacheCreation
/// （未公开的设计文档 §3a 批0 usage 锚点与 context/status usedTokens 共用——agent 在每次
/// llm/onFinal 后落 {op:"usage"} trace；anthropic 协议 inputTokens 不含缓存命中，
/// 两 cache 字段并入才是真实请求上下文；无锚（首轮/旧会话）返回 None 走估算门控）
pub fn latest_usage_context(trace: &[Value]) -> Option<u64> {
    let v = trace.iter().rev().find(|v| v["op"] == "usage")?;
    let input = v["inputTokens"].as_u64()?;
    let cache =
        v["cacheReadTokens"].as_u64().unwrap_or(0) + v["cacheCreationTokens"].as_u64().unwrap_or(0);
    Some(input + cache)
}

/// 账本行时间戳（三变体行格式均有 ts；手动压缩边界过滤用）
pub fn line_ts(l: &MessageLine) -> i64 {
    match l {
        MessageLine::User { ts, .. }
        | MessageLine::Assistant { ts, .. }
        | MessageLine::ToolResult { ts, .. } => *ts,
    }
}

/// 压缩持久边界（trace 最新含 boundaryTs+summary 的 compaction 记录——
/// 2026-11-23 ② 自动压缩持久化起 manual/auto 同轨）：boundary_ts 之前的
/// 历史已被摘要替代——此后每轮 build 投影 = 摘要消息 + ts >= boundary_ts 的行。
/// ts 为秒级行时间戳：同秒多行碰撞时多保留（保守方向——多保留无损，少保留丢信息）。
/// 账本不删（完整真相原则不破）：fork/导出/回放仍走账本全量。
/// 降级轮（无摘要）与旧自动轮（无 boundaryTs）不落边界——读侧天然跳过。
pub struct CompactionBoundary {
    pub boundary_ts: i64,
    pub summary: String,
    pub tokens_before: usize,
    pub tokens_after: usize,
}

pub fn latest_boundary_compaction(trace: &[Value]) -> Option<CompactionBoundary> {
    let v = trace.iter().rev().find(|v| {
        v["op"] == "compaction"
            && v["boundaryTs"].is_i64()
            && v["summary"].as_str().is_some_and(|s| !s.is_empty())
    })?;
    Some(CompactionBoundary {
        boundary_ts: v["boundaryTs"].as_i64()?,
        summary: v["summary"].as_str()?.to_string(),
        tokens_before: v["tokensBefore"].as_u64().unwrap_or(0) as usize,
        tokens_after: v["tokensAfter"].as_u64().unwrap_or(0) as usize,
    })
}

/// 压缩历史（context/status 面板数据）
pub fn compaction_history(trace: &[Value]) -> Vec<Value> {
    trace
        .iter()
        .filter(|v| v["op"] == "compaction")
        .map(|v| {
            json!({
                "turnId": v["turnId"], "tokensBefore": v["tokensBefore"],
                "tokensAfter": v["tokensAfter"], "droppedMessages": v["droppedMessages"],
                "compactor": v["compactor"], "hasSummary": v["hasSummary"],
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 图片引用构造（1920×1080 jpeg）
    fn img(p: &str) -> ImageRef {
        ImageRef {
            path: p.into(),
            media_type: "image/jpeg".into(),
            width: 1_920,
            height: 1_080,
        }
    }

    /// D17 K 张质量性保留（§6 ⑦ context 侧）：仅最近 IMAGE_KEEP_RECENT 张保持
    /// 图片块；更早的降级为文本元数据占位；总数 ≤ K 时全保留
    #[test]
    fn as_llm_messages_k_retention() {
        let line = |id: &str, imgs: Vec<ImageRef>| MessageLine::ToolResult {
            ts: 1,
            tool_use_id: id.into(),
            content: format!("r-{id}"),
            images: imgs,
            is_error: false,
            outcome: None,
            error_class: None,
            retry_policy: None,
            effect: None,
            reconcile_required: None,
        };
        // K+2 张（单图/行）：最早 2 张折叠，最近 K 张保持图片块
        let lines = vec![
            MessageLine::User {
                ts: 0,
                text: "任务".into(),
                turn_id: None,
            },
            line("t1", vec![img("a1.jpg")]),
            line("t2", vec![img("a2.jpg")]),
            line("t3", vec![img("a3.jpg")]),
            line("t4", vec![img("a4.jpg")]),
            line("t5", vec![img("a5.jpg")]),
        ];
        let msgs = as_llm_messages(lines);
        assert_eq!(msgs.len(), 1); // toolResult 全并入首条 user 消息
        let blocks = &msgs[0].content;
        assert_eq!(blocks.len(), 1 + 5); // Text + 5 ToolResult
        for (bi, id) in [(1usize, "t1"), (2, "t2")] {
            match &blocks[bi] {
                ContentBlock::ToolResult {
                    content,
                    images,
                    tool_use_id,
                    ..
                } => {
                    assert_eq!(tool_use_id, id);
                    assert!(images.is_empty(), "{id} 旧图应折叠");
                    assert_eq!(
                        content,
                        &format!("r-{id}\n[历史截图已折叠: a{bi}.jpg 1920x1080]"),
                        "占位含 path 与 WxH 元数据"
                    );
                }
                other => panic!("{other:?}"),
            }
        }
        for (bi, id) in [(3usize, "t3"), (4, "t4"), (5, "t5")] {
            match &blocks[bi] {
                ContentBlock::ToolResult {
                    content, images, ..
                } => {
                    assert_eq!(images.len(), 1, "{id} 最近 K 张保持图片块");
                    assert_eq!(images[0].media_type, "image/jpeg");
                    assert_eq!(content, &format!("r-{id}"), "保留区内容不被追加占位");
                }
                other => panic!("{other:?}"),
            }
        }
    }

    /// D17 细粒度：K 计数按张不按行——单行多图时行内前段折叠后段保留；
    /// 总数 ≤ K 全保留
    #[test]
    fn as_llm_messages_k_counts_individual_images() {
        let line = |id: &str, imgs: Vec<ImageRef>| MessageLine::ToolResult {
            ts: 1,
            tool_use_id: id.into(),
            content: "meta".into(),
            images: imgs,
            is_error: false,
            outcome: None,
            error_class: None,
            retry_policy: None,
            effect: None,
            reconcile_required: None,
        };
        // 单行 4 图 + 后行 1 图 = 5 张（K=3）：前 2 张折叠（含行内第 1 张）
        let lines = vec![
            line(
                "t1",
                vec![img("b1.jpg"), img("b2.jpg"), img("b3.jpg"), img("b4.jpg")],
            ),
            line("t2", vec![img("b5.jpg")]),
        ];
        let msgs = as_llm_messages(lines);
        match &msgs[0].content[0] {
            ContentBlock::ToolResult {
                content, images, ..
            } => {
                assert_eq!(images.len(), 2, "行内仅后段（b3/b4）保留");
                assert_eq!(images[0].path, "b3.jpg");
                assert_eq!(images[1].path, "b4.jpg");
                assert!(content.contains("[历史截图已折叠: b1.jpg 1920x1080]"));
                assert!(content.contains("[历史截图已折叠: b2.jpg 1920x1080]"));
            }
            other => panic!("{other:?}"),
        }
        match &msgs[0].content[1] {
            ContentBlock::ToolResult {
                content, images, ..
            } => {
                assert_eq!(images.len(), 1);
                assert_eq!(images[0].path, "b5.jpg");
                assert_eq!(content, "meta");
            }
            other => panic!("{other:?}"),
        }

        // 总数 ≤ K：全保留、零占位
        let msgs2 = as_llm_messages(vec![
            line("t1", vec![img("c1.jpg"), img("c2.jpg")]),
            line("t2", vec![img("c3.jpg")]),
        ]);
        for m in &msgs2 {
            for b in &m.content {
                if let ContentBlock::ToolResult {
                    content, images, ..
                } = b
                {
                    assert!(!images.is_empty());
                    assert_eq!(content, "meta");
                }
            }
        }
    }

    /// P1 缓存修订（图片折叠 turn 定格）：keep_from 冻结后追加新图行——旧区间投影
    /// 字节不变（旧图折叠/保留状态不随新图出现而改写），新图保留；对照默认路径
    /// keep_from 随总数右移会把最早保留图改写为占位（历史中间分叉点）
    #[test]
    fn as_llm_messages_with_frozen_keep_from_stable() {
        let line = |id: &str, imgs: Vec<ImageRef>| MessageLine::ToolResult {
            ts: 1,
            tool_use_id: id.into(),
            content: format!("r-{id}"),
            images: imgs,
            is_error: false,
            outcome: None,
            error_class: None,
            retry_policy: None,
            effect: None,
            reconcile_required: None,
        };
        let mk = |extra: &[(&str, &str)]| -> Vec<MessageLine> {
            let mut lines = vec![MessageLine::User {
                ts: 0,
                text: "任务".into(),
                turn_id: None,
            }];
            // 4 张图：默认 keep_from = 4-3 = 1（a1 折叠，a2-a4 保留）
            for (id, p) in [("t1", "a1"), ("t2", "a2"), ("t3", "a3"), ("t4", "a4")] {
                lines.push(line(id, vec![img(&format!("{p}.jpg"))]));
            }
            for (id, p) in extra {
                lines.push(line(id, vec![img(&format!("{p}.jpg"))]));
            }
            lines
        };

        // 轮 1：默认投影（a1 折叠）
        let round1 = as_llm_messages(mk(&[]));
        match &round1[0].content[1] {
            ContentBlock::ToolResult {
                images, content, ..
            } => {
                assert!(images.is_empty(), "a1 折叠");
                assert!(content.contains("[历史截图已折叠: a1.jpg"));
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(imgs_of(&round1[0]), 3, "a2-a4 保留");

        // 轮 2（追加 a5）：定格 keep_from=1 → 旧区间投影与轮 1 完全一致，a5 也保留。
        // toolResult 并入同一条 user 消息 → 前缀对比按 content 块（round1 的全部块
        // 是 round2 同位置块的前缀）
        let round2 = as_llm_messages_with(mk(&[("t5", "a5")]), 1);
        assert_eq!(round1.len(), round2.len(), "消息条数一致（并入单条 user）");
        for (i, b) in round1[0].content.iter().enumerate() {
            assert_eq!(
                round2[0].content[i], *b,
                "冻结 keep_from 下旧区间投影块必须逐块一致（block#{i}）"
            );
        }
        assert_eq!(imgs_of(&round2[0]), 4, "a2-a4+a5 全保留（保留集只增不减）");

        // 对照：默认路径 keep_from 右移（5-3=2）→ a2 被新改写为占位（分叉点推进）
        let naive = as_llm_messages(mk(&[("t5", "a5")]));
        assert_eq!(imgs_of(&naive[0]), 3, "默认路径仍只保留 3 张");
        match &naive[0].content[2] {
            ContentBlock::ToolResult {
                images, content, ..
            } => {
                assert!(images.is_empty(), "默认路径 a2 新折叠");
                assert!(content.contains("[历史截图已折叠: a2.jpg"));
            }
            other => panic!("{other:?}"),
        }

        fn imgs_of(m: &Message) -> usize {
            m.content
                .iter()
                .map(|b| match b {
                    ContentBlock::ToolResult { images, .. } => images.len(),
                    _ => 0,
                })
                .sum()
        }
    }

    /// 旧格式（无 images 字段）账本行回放不破：serde default 补空 + 投影不产占位；
    /// 新格式带 images 行解析并投影为图片面
    #[test]
    fn as_llm_messages_old_format_replay() {
        let old = serde_json::json!({
            "type": "toolResult", "ts": 1, "toolUseId": "t1",
            "content": "legacy", "isError": false });
        let l: MessageLine = serde_json::from_value(old).unwrap();
        match &l {
            MessageLine::ToolResult { images, .. } => assert!(images.is_empty()),
            other => panic!("{other:?}"),
        }
        let msgs = as_llm_messages(vec![l]);
        match &msgs[0].content[0] {
            ContentBlock::ToolResult {
                content, images, ..
            } => {
                assert_eq!(content, "legacy");
                assert!(images.is_empty(), "旧格式投影零占位零引用");
            }
            other => panic!("{other:?}"),
        }

        // 新格式行（camelCase images）解析 → 投影为 ContentBlock 图片面
        let v = serde_json::json!({
            "type": "toolResult", "ts": 2, "toolUseId": "t2", "content": "shot",
            "isError": false,
            "images": [{ "path": "C:\\x\\a.jpg", "mediaType": "image/jpeg",
                          "width": 1_920, "height": 1_080 }] });
        let l2: MessageLine = serde_json::from_value(v).unwrap();
        let msgs2 = as_llm_messages(vec![l2]);
        match &msgs2[0].content[0] {
            ContentBlock::ToolResult { images, .. } => {
                assert_eq!(images.len(), 1);
                assert_eq!(images[0].path, "C:\\x\\a.jpg");
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn unknown_result_metadata_is_rendered_into_content_prefix() {
        let line: MessageLine = serde_json::from_value(json!({
            "type": "toolResult", "ts": 1, "toolUseId": "tu1", "content": "原始输出",
            "isError": true, "outcome": "outcomeUnknown", "errorClass": "timeout",
            "retryPolicy": {
                "mode": "reconcileRequired", "reason": "先只读对账", "retryAfterMs": 500,
            },
            "effect": "mutating", "reconcileRequired": true,
        }))
        .unwrap();
        let messages = as_llm_messages(vec![line]);
        match &messages[0].content[0] {
            ContentBlock::ToolResult {
                content,
                outcome,
                effect,
                reconcile_required,
                ..
            } => {
                assert!(
                    content.starts_with("[工具结果元数据："),
                    "prefix 必须在截断/老化前的头部"
                );
                assert!(content.contains("可能已执行"));
                assert!(content.contains("先只读对账"));
                assert!(content.contains("禁止等价写重试"));
                assert!(content.contains("errorClass=timeout"));
                assert!(content.contains("retryPolicy.mode=reconcileRequired"));
                assert!(content.contains("retryPolicy.reason=先只读对账"));
                assert!(content.contains("retryPolicy.retryAfterMs=500"));
                assert!(content.ends_with("原始输出"));
                assert_eq!(outcome.as_deref(), Some("outcomeUnknown"));
                assert_eq!(effect.as_deref(), Some("mutating"));
                assert_eq!(*reconcile_required, Some(true));
            }
            other => panic!("{other:?}"),
        }

        // 旧 JSONL 没有任何新字段：content 保持逐字不变，可选字段序列化仍为缺省。
        let legacy: MessageLine = serde_json::from_value(json!({
            "type": "toolResult", "ts": 1, "toolUseId": "old", "content": "legacy", "isError": false,
        })).unwrap();
        let messages = as_llm_messages(vec![legacy]);
        match &messages[0].content[0] {
            ContentBlock::ToolResult {
                content,
                outcome,
                error_class,
                retry_policy,
                effect,
                reconcile_required,
                ..
            } => {
                assert_eq!(content, "legacy");
                assert!(
                    outcome.is_none()
                        && error_class.is_none()
                        && retry_policy.is_none()
                        && effect.is_none()
                        && reconcile_required.is_none()
                );
            }
            other => panic!("{other:?}"),
        }

        // 旧字符串 retryPolicy 也可投影，content 适配层不依赖对象形状。
        let legacy_string: MessageLine = serde_json::from_value(json!({
            "type": "toolResult", "ts": 1, "toolUseId": "old-string", "content": "legacy",
            "isError": false, "retryPolicy": "allowAfterFix",
        }))
        .unwrap();
        let messages = as_llm_messages(vec![legacy_string]);
        match &messages[0].content[0] {
            ContentBlock::ToolResult {
                content,
                retry_policy,
                ..
            } => {
                assert!(content.contains("retryPolicy=allowAfterFix"));
                assert!(
                    matches!(retry_policy, Some(Value::String(mode)) if mode == "allowAfterFix")
                );
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn pending_write_safety_requires_explicit_resolution() {
        let mut trace = vec![
            json!({"op":"toolResult","toolUseId":"w1","tool":"write","args":{"path":"a"},
                   "outcome":"outcomeUnknown","effect":"mutating"}),
            json!({"op":"toolResult","toolUseId":"r1","tool":"read","outcome":"outcomeUnknown",
                   "effect":"readOnly"}),
            json!({"op":"toolResult","toolUseId":"g1","tool":"gitea_issue_create",
                   "outcome":"outcomeUnknown"}),
            json!({"op":"toolResult","toolUseId":"w2","tool":"edit","args":{"path":"b"},
                   "outcome":"outcomeUnknown","effect":"mutating"}),
            json!({"op":"compaction","hasSummary":true,"summary":"压缩不得清安全段"}),
            json!({"op":"toolResult","toolUseId":"r2","tool":"read","outcome":"success",
                   "effect":"readOnly"}),
            // 同 id 的确定结果也不能替代显式人工对账。
            json!({"op":"toolResult","toolUseId":"w1","tool":"write","outcome":"success",
                   "effect":"mutating"}),
        ];
        let system = system_with_pending_write_safety("base", &trace);
        assert!(system.starts_with("base\n\n<unresolved-write-outcomes>"));
        assert!(system.contains("toolUseId=w1") && system.contains("toolUseId=w2"));
        assert!(
            system.contains("toolUseId=g1"),
            "无 effect 的 Gitea/custom 缺省按写保护"
        );
        assert!(
            !system.contains("toolUseId=r1"),
            "readOnly 不进入未决写安全段"
        );
        assert!(system.contains("禁止等价写重试"));
        assert!(
            !system.contains("args=") && !system.contains("\"path\""),
            "安全段只保留短身份，不重复注入完整 args"
        );

        trace.push(json!({"op":"outcomeResolved","toolUseId":"w1","sessionId":"s1","ts":10}));
        let resolved_one = system_with_pending_write_safety("base", &trace);
        assert!(!resolved_one.contains("toolUseId=w1"));
        assert!(resolved_one.contains("toolUseId=w2"));
        trace.push(json!({"op":"outcomeResolved","toolUseId":"w2","sessionId":"s1","ts":11}));
        trace.push(json!({"op":"outcomeResolved","toolUseId":"g1","sessionId":"s1","ts":12}));
        assert_eq!(system_with_pending_write_safety("base", &trace), "base");
    }

    #[test]
    fn extract_and_summary_from_trace() {
        let trace = vec![
            json!({"op":"toolResult","tool":"write","args":{"path":"src/a.rs"}}),
            json!({"op":"compaction","hasSummary":false}),
            json!({"op":"toolResult","tool":"edit","args":{"path":"src/a.rs"}}),
            json!({"op":"compaction","hasSummary":true,"summary":"旧摘要","tokensBefore":100,"tokensAfter":20,"droppedMessages":5,"compactor":"summarize"}),
        ];
        assert_eq!(
            extract_file_operations(&trace),
            vec!["src/a.rs".to_string()]
        );
        assert_eq!(previous_summary(&trace).as_deref(), Some("旧摘要"));
        let hist = compaction_history(&trace);
        assert_eq!(hist.len(), 2);
        assert_eq!(hist[1]["compactor"], "summarize");
    }

    /// fork 继承记录并入 FileOperations（M4）：fileOps.paths 与本会话 toolResult 合并去重；
    /// 缺 paths / 非数组 / 非字符串条目容错跳过
    #[test]
    fn extract_file_operations_merges_inherited_file_ops() {
        let mut sorted = |trace: &[Value]| {
            let mut v = extract_file_operations(trace);
            v.sort();
            v
        };
        let trace = vec![
            json!({"op":"fileOps","inheritedFrom":"p1","paths":["src/a.rs","src/b.rs"],"ts":1}),
            json!({"op":"toolResult","tool":"write","args":{"path":"src/b.rs"}}),
            json!({"op":"toolResult","tool":"edit","args":{"path":"src/c.rs"}}),
            json!({"op":"compaction","hasSummary":true,"summary":"摘要","boundaryTs":1,"ts":2}),
        ];
        assert_eq!(sorted(&trace), vec!["src/a.rs", "src/b.rs", "src/c.rs"]);
        for bad in [
            json!({"op":"fileOps"}),
            json!({"op":"fileOps","paths":"src/a.rs"}),
            json!({"op":"fileOps","paths":[1, null, "src/z.rs"]}),
        ] {
            // 三条都只应留下 src/z.rs（前两条没有任何有效条目——合并进同一条 trace 断言）
            let got = sorted(&[bad.clone(), json!({"op":"fileOps","paths":["src/z.rs"]})]);
            assert_eq!(got, vec!["src/z.rs"], "只认字符串条目：{bad}");
        }
    }

    #[test]
    fn latest_usage_context_from_tail() {
        assert_eq!(latest_usage_context(&[]), None);
        assert_eq!(
            latest_usage_context(&vec![
                json!({"op":"usage","inputTokens":100,"outputTokens":5}),
                json!({"op":"compaction","hasSummary":true}),
                json!({"op":"usage","inputTokens":180,"outputTokens":9}),
            ]),
            Some(180)
        );
        // anthropic 协议：input 不含缓存，cache 两字段并入（旧条目缺字段按 0 容错）
        assert_eq!(
            latest_usage_context(&vec![
                json!({"op":"usage","inputTokens":30,"cacheReadTokens":150,"cacheCreationTokens":20}),
            ]),
            Some(200)
        );
        // 无 inputTokens 字段的 usage 条目跳过（容错）
        assert_eq!(latest_usage_context(&vec![json!({"op":"usage"})]), None);
    }

    /// 手动压缩边界解析：只认 manual==true 的最新记录；自动压缩记录（无 manual）
    /// 与缺字段记录不产边界；line_ts 三变体一致取 ts
    #[test]
    fn manual_boundary_and_line_ts() {
        let line = |ts: i64| MessageLine::User {
            ts,
            text: "x".into(),
            turn_id: None,
        };
        assert_eq!(line_ts(&line(7)), 7);
        assert_eq!(
            line_ts(&MessageLine::ToolResult {
                ts: 9,
                tool_use_id: "t".into(),
                content: "r".into(),
                images: vec![],
                is_error: false,
                outcome: None,
                error_class: None,
                retry_policy: None,
                effect: None,
                reconcile_required: None
            }),
            9
        );

        // 旧自动压缩（有摘要无 boundaryTs——② 之前的自动轮）→ 不构成边界
        assert!(latest_boundary_compaction(&[
            json!({"op":"compaction","hasSummary":true,"summary":"自动","tokensBefore":10,"tokensAfter":3}),
        ]).is_none());
        // ② 自动压缩持久化：含 boundaryTs+summary 的自动记录与 manual 同轨；
        // rev find 取最新——手动边界后更晚的自动边界接管
        let m = latest_boundary_compaction(&[
            json!({"op":"compaction","manual":true,"boundaryTs":100,"summary":"手动",
                   "tokensBefore":50,"tokensAfter":8,"droppedMessages":4}),
            json!({"op":"compaction","boundaryTs":200,"summary":"自动",
                   "tokensBefore":30,"tokensAfter":5,"hasSummary":true}),
        ])
        .expect("应命中最新边界（自动）");
        assert_eq!(m.boundary_ts, 200);
        assert_eq!(m.summary, "自动");
        assert_eq!(m.tokens_before, 30);
        assert_eq!(m.tokens_after, 5);
        // 反序：自动边界在前、手动在后 → 取手动
        let m2 = latest_boundary_compaction(&[
            json!({"op":"compaction","boundaryTs":200,"summary":"自动"}),
            json!({"op":"compaction","manual":true,"boundaryTs":300,"summary":"手动"}),
        ])
        .expect("应命中最新边界（手动）");
        assert_eq!(m2.boundary_ts, 300);
        // 降级轮（无摘要）与缺 boundaryTs 的记录 → 无边界（脏数据/降级安全跳过）
        assert!(latest_boundary_compaction(&[
            json!({"op":"compaction","manual":true,"summary":"缺 boundaryTs"}),
            json!({"op":"compaction","boundaryTs":400,"compactor":"truncate","hasSummary":false}),
        ])
        .is_none());
    }

    // ② 自动压缩持久化：as_llm_messages_with_ts 的行 ts 映射——
    // tool_result 并入上一条 user 时归属合并消息首行 ts（切点回映射的正确性前提）
    #[test]
    fn as_llm_messages_with_ts_origin_mapping() {
        use crate::protocol::Role;
        let lines = vec![
            MessageLine::User {
                ts: 1,
                text: "q".into(),
                turn_id: None,
            },
            MessageLine::Assistant {
                ts: 2,
                content: vec![],
                turn_id: String::new(),
            },
            MessageLine::ToolResult {
                ts: 3,
                tool_use_id: "t".into(),
                content: "r".into(),
                images: vec![],
                is_error: false,
                outcome: None,
                error_class: None,
                retry_policy: None,
                effect: None,
                reconcile_required: None,
            },
            MessageLine::User {
                ts: 4,
                text: "next".into(),
                turn_id: None,
            },
        ];
        let msgs = as_llm_messages_with_ts(lines, usize::MAX);
        // user(1) / assistant(2) / user(3——toolResult 并入独立 user 首行) / user(4)
        assert_eq!(msgs.len(), 4);
        assert_eq!(msgs[0].1, 1);
        assert_eq!(msgs[1].1, 2);
        assert_eq!(msgs[2].1, 3, "独立成条的 toolResult 消息 ts=其行 ts");
        assert!(matches!(
            msgs[2].0.content[0],
            crate::protocol::ContentBlock::ToolResult { .. }
        ));
        assert_eq!(msgs[3].1, 4);

        // 紧跟 user 的 toolResult 并入上一条 user → 消息 ts 保持该 user 的首行 ts
        let lines2 = vec![
            MessageLine::User {
                ts: 10,
                text: "q".into(),
                turn_id: None,
            },
            MessageLine::ToolResult {
                ts: 11,
                tool_use_id: "t".into(),
                content: "r".into(),
                images: vec![],
                is_error: false,
                outcome: None,
                error_class: None,
                retry_policy: None,
                effect: None,
                reconcile_required: None,
            },
            MessageLine::User {
                ts: 12,
                text: "tail".into(),
                turn_id: None,
            },
        ];
        let msgs2 = as_llm_messages_with_ts(lines2, usize::MAX);
        assert_eq!(msgs2.len(), 2, "toolResult 并入上一条 user");
        assert_eq!(msgs2[0].1, 10, "合并消息 ts=首行（user）ts");
        assert_eq!(msgs2[0].0.content.len(), 2, "text + toolResult 两块");
        assert_eq!(msgs2[1].1, 12);
        assert!(matches!(msgs2[1].0.role, Role::User));
    }
}
