// ── context/build 编排（句柄式）+ context/status ──
// build 含 LLM 摘要调用（120s 级），挂长 request 会撞 host call_timeout 30s——
// 立即返回 buildId，结果经 context/onBuildCompleted 权威全量回投（同 tools/call 模式）。
// SP3 首版无状态 build：每次全量拉账本（message+trace 轨），行为与拆分前逐字节等价。

use std::sync::Arc;

use melon_protocol::{Frame, Message};
use serde_json::{json, Value};

use crate::budget::{
    build_context, estimate_message_tokens, estimate_tokens, BuildInput, BuildStats,
};
use crate::compact;
use crate::ledger;
use crate::llm_client;
use crate::protocol::{ContextError, STRATEGY_NAME, STRATEGY_VERSION};
use crate::rpc::SELF_ID;
use crate::State;

const BUILD_TIMEOUT_HINT_SECS: u64 = 180; // 调用方等待上限建议（含压缩 LLM 调用）

async fn emit_to_caller(state: &Arc<State>, caller: &str, method: &str, params: Value) {
    let msg = Message::notification(method, params);
    let frame = Frame::with_source_and_target(SELF_ID, caller, msg.to_bytes()).with_mode(melon_protocol::FrameMode::Notify);
    if let Err(e) = state.tx.send(frame).await {
        tracing::warn!("emit_to_caller({}) failed: {}", method, e);
    }
}

pub async fn handle_request(
    method: &str,
    params: Value,
    source: Option<String>,
    state: &Arc<State>,
) -> Result<Value, ContextError> {
    match method {
        "initialize" => Ok(json!({
            "name": "Water Context",
            "version": env!("CARGO_PKG_VERSION"),
            "capabilities": { "methods": [
                "context/build", "context/status", "context/genRepoMap", "context/observeUsage",
                "context/capabilities", "context/compact", "context/refreshRegistry"
            ]}
        })),

        "health/ping" => Ok(json!({ "status": "ok" })),

        // 手动重聚（未公开的设计文档 §3.1 触发点 #3；对齐 tools/refreshRegistry）：
        // 同步执行 presets + sections 全量重聚；任一供给失败返回错误且不清空现表
        "context/refreshRegistry" => {
            let (presets, sections) = crate::aggregate::reaggregate_all(state)
                .await
                .map_err(ContextError::Internal)?;
            let (_, _, version) = crate::aggregate::registry_counts(state);
            Ok(json!({
                "presets": presets,
                "sections": sections,
                "registryVersion": version,
            }))
        },

        // P1 混合口径实测回填：llm/onFinal 的 inputTokens 把 pending 快照转为
        // 锚（模型切换由新锚自然接管；无 pending 静默忽略——重启丢态自愈路径）
        "context/observeUsage" => {
            let sid = params["sessionId"].as_str().unwrap_or("");
            let model = params["model"].as_str().unwrap_or("");
            let input_tokens = params["inputTokens"].as_u64().unwrap_or(0);
            if sid.is_empty() || input_tokens == 0 {
                return Err(ContextError::AssemblyInvalid(
                    "observeUsage 缺 sessionId/inputTokens".into(),
                ));
            }
            let mut entry = state.caliber.entry(sid.to_string()).or_default();
            if let Some(p) = entry.pending.take() {
                entry.anchor = Some(crate::caliber::Anchor {
                    model: model.to_string(),
                    total_input: input_tokens,
                    fixed_est: p.fixed_est,
                    window: p.window,
                });
            }
            Ok(json!({ "ok": true }))
        }

        "context/build" => {
            let sid = params["sessionId"].as_str().unwrap_or("").to_string();
            // rootPath 允许为空（无目录会话，工作会话模式——对话型 agent）：
            // 各段渲染按空 root 自行降级（identity 无目录文案 / agents-md 空 /
            // skills/memory project 层计空）；context/genRepoMap 仍强制 root
            let root = params["rootPath"].as_str().unwrap_or("").to_string();
            if sid.is_empty() {
                return Err(ContextError::Internal(
                    "context/build 缺少 sessionId".into(),
                ));
            }
            let model = params["model"].as_str().unwrap_or("").to_string();
            let context_window = params["contextWindow"].as_u64().unwrap_or(200_000) as usize;
            // 模型登记原始窗口（未含 heal/锚点收缩）：仅记录供 context/status 展示——
            // 窗口缓存此前记 budget_total（收缩后），状态条分母被缩窗污染；
            // 缺省回落 contextWindow（旧调用方不传时与既有行为一致）
            let model_window = params["modelWindow"]
                .as_u64()
                .unwrap_or(context_window as u64) as usize;
            // 输出预留 = 调用方本次请求将下发的 maxTokens（模型登记 maxOutputTokens）；
            // 未传/null 回落缺省（与既有 8000 行为一致）
            let output_reserve = params["maxOutputTokens"]
                .as_u64()
                .unwrap_or(crate::budget::DEFAULT_OUTPUT_RESERVE as u64)
                as usize;
            // 批2（§6.1）：includeRepoMap 保留入参但 v2 下忽略（演进纪律禁删参数；
            // 树注入改由 agent 首 turn 的 workspace-tree 消息承担）
            let _include_repo_map = params["includeRepoMap"].as_bool().unwrap_or(true);
            let caller = source
                .filter(|s| !s.is_empty() && s.starts_with('#'))
                .unwrap_or_else(|| "#water-agent".into());
            // 冷启动懒兜底（未公开的设计文档 §3.1 触发点 #4）：仅当入参带
            // preset 且 presets 尚未完成首次聚合时同步等待（保住即时句柄 ack——
            // 已就绪或入参用原始 assembly 时零开销）；sections 的兜底在 run_build 内。
            // 尽力而为：供给瞬时不可达不阻断 build——后续 parse_assembly 按现表给出
            // 准确错误（现表有则照常用、没有则 -32133 未知 preset）
            if params.get("preset").map_or(false, |v| !v.is_null()) {
                if let Err(e) = crate::aggregate::ensure_presets_hydrated(state).await {
                    tracing::warn!("#water-context: preset 懒兜底重聚失败（按现表继续）: {}", e);
                }
            }
            // M1（未公开的设计文档 §4.3/§6 规则 6）：装配二选一显式化——
            // preset|assembly 同给或均缺 → -32133（缺省即错误，显式优于隐式）；
            // M2.5：preset 名查注册表（water-agent 贡献 code，context 零预设）
            let assembly = crate::assembly::parse_assembly(&crate::presets::presets_snapshot(state), &params).map_err(
                |(code, msg)| ContextError::AssemblyInvalid(format!("{}（code={}）", msg, code)),
            )?;
            // M2.5 第三步（§4.3）：inlineSections 解析——与装配选择独立并存，
            // 快速失败同 -32133（body 拒绝/枚举/未知字段/content 空校验见 assembly.rs）
            let inline_sections =
                crate::assembly::parse_inline_sections(&params).map_err(|(code, msg)| {
                    ContextError::AssemblyInvalid(format!("{}（code={}）", msg, code))
                })?;
            let build_id = params["buildId"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(String::from)
                .unwrap_or_else(|| format!("wb-{}", uuid::Uuid::new_v4()));
            // P1 缓存修订：turn 标识（agent 传 turnId；turn 内所有采样轮相同）——
            // 老化/图片折叠边界按 turn 定格的冻结键。缺省不定格（行为兼容旧调用方）
            let turn_key = params["turnKey"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(String::from);

            let st = state.clone();
            let spawn_build_id = build_id.clone();
            let spawn_sid = sid.clone();
            let spawn_asm = assembly;
            let spawn_inline = inline_sections;
            tokio::spawn(async move {
                run_build(
                    st,
                    spawn_build_id,
                    spawn_sid,
                    root,
                    model,
                    context_window,
                    model_window,
                    output_reserve,
                    caller,
                    turn_key,
                    spawn_asm,
                    spawn_inline,
                    params,
                )
                .await;
            });
            Ok(
                json!({ "buildId": build_id, "acceptedAt": now_ms(), "waitHintSecs": BUILD_TIMEOUT_HINT_SECS }),
            )
        }

        // capabilities 列出全部在册段与 preset（冷启动懒兜底：两张表确保已聚合——
        // 未就绪时同步一次，已就绪或合法为空时零开销）
        "context/capabilities" => {
            crate::aggregate::ensure_presets_hydrated(state)
                .await
                .map_err(ContextError::Internal)?;
            crate::aggregate::ensure_sections_hydrated(state)
                .await
                .map_err(ContextError::Internal)?;
            Ok(crate::registry::capabilities_json(state))
        }

        "context/status" => {
            let sid = params["sessionId"].as_str().unwrap_or("");
            if sid.is_empty() {
                return Err(ContextError::Internal(
                    "context/status 缺少 sessionId".into(),
                ));
            }
            // 压缩历史从账本 trace 轨重建（权威）；预算段从窗口缓存（miss 降级骨架）；
            // usedTokens = 最近一次真实调用上下文实耗（含缓存；无 usage 条目为 null）
            let trace = ledger::get_trace(state, sid).await;
            let compactions = ledger::compaction_history(&trace);
            let used_tokens = ledger::latest_usage_context(&trace);
            Ok(state.windows.status_json(sid, compactions, used_tokens))
        }

        // 手动压缩（turn 空闲时由 session/compact 转发；用户显式意图，无预算门控）。
        // 句柄式：立即 ack，摘要（120s 级 LLM 调用）异步执行——成功落 trace 持久
        // 边界 + 时间线 compaction 卡，失败落 error 卡（不降级截断，见 manual_compact）
        "context/compact" => {
            let sid = params["sessionId"].as_str().unwrap_or("").to_string();
            if sid.is_empty() {
                return Err(ContextError::Internal(
                    "context/compact 缺少 sessionId".into(),
                ));
            }
            let model = params["model"].as_str().unwrap_or("").to_string();
            if model.is_empty() {
                return Err(ContextError::Internal(
                    "context/compact 缺少 model（摘要调用依赖）".into(),
                ));
            }
            let root = params["rootPath"].as_str().unwrap_or("").to_string();
            let st = state.clone();
            let spawn_sid = sid.clone();
            tokio::spawn(async move {
                run_compact(st, spawn_sid, model, root, params).await;
            });
            Ok(
                json!({ "accepted": true, "hint": "异步执行（含 LLM 摘要），结果经时间线 compaction/error 卡可见" }),
            )
        }

        // 批2（未公开的设计文档 §1.6）：树生成供 agent 首 turn 注入（workspace-tree 消息）——
        // repomap 生成函数与 mtime 缓存留驻本插件，system 常驻段已删
        "context/genRepoMap" => {
            let root = params["rootPath"].as_str().unwrap_or("").to_string();
            if root.is_empty() {
                return Err(ContextError::Internal(
                    "context/genRepoMap 缺少 rootPath".into(),
                ));
            }
            let files = crate::repomap::list_files(&root, 2_000);
            let tree = if files.is_empty() {
                String::new()
            } else {
                crate::repomap::cached_tree(&root, &files, 400)
            };
            Ok(json!({ "tree": tree }))
        }

        other => Err(ContextError::Internal(format!("unknown method: {other}"))),
    }
}

/// ② 自动压缩持久化：每 turn 落边界配额（防「摘要+尾段仍超预算→再压→再落」
/// 的病态循环——正常收敛 1 次、极端 2 次足够；turn 切换自动重置）
pub const AUTO_PERSIST_PER_TURN: u32 = 2;

/// ② 配额判定（纯函数便于单测）：命中即计入。turn_key 变化=新 turn 重置计数；
/// 无 turnKey（旧调用方）不设限（无 turn 身份无从配额）。
fn auto_persist_quota(
    map: &mut std::collections::HashMap<String, (String, u32)>,
    sid: &str,
    turn_key: Option<&str>,
    cap: u32,
) -> bool {
    let Some(tk) = turn_key else { return true };
    let e = map.entry(sid.to_string()).or_insert((tk.to_string(), 0));
    if e.0 != tk {
        *e = (tk.to_string(), 0);
    }
    if e.1 < cap {
        e.1 += 1;
        true
    } else {
        false
    }
}

/// build 主体（spawn 内）：拉账本 → 组装 →（超限）双压缩 → 回投
#[allow(clippy::too_many_arguments)]
async fn run_build(
    state: Arc<State>,
    build_id: String,
    sid: String,
    root: String,
    model: String,
    context_window: usize,
    model_window: usize,
    output_reserve: usize,
    caller: String,
    turn_key: Option<String>,
    assembly: crate::assembly::Assembly,
    inline_sections: Vec<crate::assembly::InlineSection>,
    params: Value,
) {
    let started = now_ms();
    // sections 懒兜底（未公开的设计文档 §3.1 触发点 #4）：在异步任务内做，
    // 不阻塞 context/build 入口的即时句柄 ack；未就绪时同步一次，已就绪零开销
    if let Err(e) = crate::aggregate::ensure_sections_hydrated(&state).await {
        tracing::warn!("#water-context: 段表懒兜底重聚失败（按现表继续）: {}", e);
    }
    // 1. 账本拉取（消息轨 + trace 轨；带物理行号——批2 digest 的消费范围）
    let lines_seq = match ledger::get_lines_with_seq(&state, &sid).await {
        Ok(h) => h,
        Err(e) => {
            let _ = emit_build_failed(
                &state,
                &caller,
                &build_id,
                &sid,
                format!("账本读取失败: {e}"),
            )
            .await;
            return;
        }
    };
    let lines: Vec<_> = lines_seq.iter().map(|(_, l)| l.clone()).collect();
    let trace = ledger::get_trace(&state, &sid).await;
    let trace_file_ops = ledger::extract_file_operations(&trace);
    let prev_summary = ledger::previous_summary(&trace);
    // 压缩持久边界（手动 context/compact + ② 自动摘要成功同轨落边界）：boundary_ts
    // 之前的行已被摘要替代——投影 = 摘要消息（idx0 头插）+ ts >= boundary_ts 的行；
    // 账本不动（完整真相）。freeze 回退检测仍用全量行数（压缩不改账本行数，边界应用不影响判定）
    let boundary = ledger::latest_boundary_compaction(&trace);
    let eff_lines: Vec<_> = match &boundary {
        Some(m) => lines
            .iter()
            .filter(|l| ledger::line_ts(l) >= m.boundary_ts)
            .cloned()
            .collect(),
        None => lines.clone(),
    };
    // 批2 digest：本次投影实际消费的账本行范围——手动边界过滤为后缀截取，
    // fromSeq=首条保留行的物理行号；无行（空账本/全被边界滤掉）=null
    let from_seq = if eff_lines.is_empty() {
        None
    } else {
        match &boundary {
            Some(m) => lines
                .iter()
                .position(|l| ledger::line_ts(l) >= m.boundary_ts),
            None => Some(0),
        }
        .and_then(|i| lines_seq.get(i).map(|(s, _)| *s))
    };
    let to_seq = if eff_lines.is_empty() {
        None
    } else {
        lines_seq.last().map(|(s, _)| *s)
    };
    // P1 缓存修订：turn 定格判定——同 turn_key 且账本行数未回退 → 复用冻结的
    // 图片保留边界（img_keep_from），turn 内各轮投影前缀字节完全一致；否则现算。
    // 行数回退（压缩截断后摘要重建/异常）即失效。压缩（Summarize/Truncate）在
    // 下游重写投影、索引体系全变，压缩路径不走定格（aging 现算，见汇合点）。
    let freeze_prev = state.aging_freeze.lock().unwrap().get(&sid).cloned();
    let frozen = match (&turn_key, &freeze_prev) {
        (Some(tk), Some(f)) if &f.turn_key == tk && lines.len() >= f.lines_len => Some(f.clone()),
        _ => None,
    };
    let img_keep_from = frozen.as_ref().map(|f| f.img_keep_from).unwrap_or_else(|| {
        ledger::count_images(&eff_lines).saturating_sub(ledger::IMAGE_KEEP_RECENT)
    });
    let lines_len = lines.len();
    // ② 平行 ts 向量：投影消息 → 首个来源账本行 ts（压缩切点回映射 boundary_ts 用）
    let (mut history, mut history_ts): (Vec<_>, Vec<_>) =
        ledger::as_llm_messages_with_ts(eff_lines, img_keep_from)
            .into_iter()
            .unzip();
    // 手动摘要头插（wrap 重包：file_ops/tokens 从 trace 记录还原，与压缩时同构）；
    // history_before 估算含摘要头（发给 LLM 的真实前缀）
    let boundary_summary_head = boundary.as_ref().map(|m| {
        compact::wrap_summary_message(&m.summary, &trace_file_ops, m.tokens_before, m.tokens_after)
    });
    if let Some(h) = &boundary_summary_head {
        history.insert(0, h.clone());
        history_ts.insert(0, 0); // 合成头占位——压缩分支内先移除，不参与边界映射
    }

    // 2. 组装入参（内容段由调用方提供；批2：repomap 常驻段已删——树经 genRepoMap
    //    由 agent 首 turn 注入 workspace-tree 消息，计入 history）
    let recalled: Vec<String> = params["recalledMemory"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    let skill_catalog = params["skillCatalog"].as_str().map(String::from);
    let turn_file_ops: Vec<String> = params["fileOps"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();
    // M2.5 第二步：render_request 的 agentTarget 透传（§4.3 信息性标注——
    // 不影响装配选择；缺省空串维持现状）
    let agent_target = params["agentTarget"].as_str().unwrap_or("").to_string();

    // usage 锚点门控（未公开的设计文档 §3a 批0）：上次请求真实 inputTokens ≥85% 有效输入容量
    // → 即使本地估算未超限也提前压缩（估算的兜底，首轮/旧会话无锚时纯走估算门控）；
    // 锚点触发时按 0.8× 窗口收紧预算保证压缩真实缩量（收敛：压缩后新 usage 回落，锚点解除）
    let capacity = context_window.saturating_sub(output_reserve);
    let anchor_input = ledger::latest_usage_context(&trace);
    // M1 参数化：锚点阈值/收缩系数来自 Assembly（code preset 默认 85%/×0.8 等价）
    let threshold = assembly.gate.anchor_threshold_pct.max(1);
    let shrink = assembly.gate.shrink_per_mille.clamp(1, 1000);
    let anchor_pressure =
        anchor_input.map_or(false, |u| u as usize >= capacity * threshold as usize / 100);
    let eff_window = if anchor_pressure {
        tracing::info!(
            "[context] usage 锚点 {} ≥{}% 容量 {capacity}，窗口 ×{} 提前压缩",
            anchor_input.unwrap_or(0),
            threshold,
            shrink as f64 / 1000.0
        );
        context_window * shrink as usize / 1000
    } else {
        context_window
    };
    let budget = crate::budget::ContextBudget::with_system(
        eff_window,
        output_reserve,
        assembly.budget.system,
        assembly.budget.history_floor,
    );
    let history_before: usize = history.iter().map(estimate_message_tokens).sum();
    // P1 门控混合口径（caliber.rs）：锚+条目级差分校准本次历史估算；弃锚/无锚
    // 回退纯估算（安全侧不变）。锚来自上次服务端实测（observeUsage 回填 pending）
    let cur_multiset = crate::caliber::window_multiset(&history);
    let fixed_est_now = {
        // 固定部（system+tools）估算：system 取上次 build 实测组装值（段表
        // 会话内逐字节稳定，上轮≈本轮；首轮无锚不消费本值）+ tools JSON 估算
        let sys_est = state
            .windows
            .get(&sid)
            .map(|w| w.system_tokens as u64)
            .unwrap_or(0);
        sys_est + crate::caliber::tools_est(&params["tools"])
    };
    let caliber_anchor = state.caliber.get(&sid).and_then(|c| c.anchor.clone());
    let caliber_report = crate::caliber::calibrate(
        caliber_anchor.as_ref(),
        fixed_est_now,
        &cur_multiset,
        history_before as u64,
    );
    let gate_tokens = caliber_report.calibrated.unwrap_or(history_before as u64) as usize;
    if let Some(cal) = caliber_report.calibrated {
        tracing::debug!("[context] 混合口径 gate={cal}（纯估算 {history_before}）");
    }
    // 双门禁分叉观测（2026-11-23 事故签名）：校准放行而纯估算超线——旧实现该
    // 形态会被同步骨架按纯估算静默截断（每轮循环+缓存前缀断裂）；现按校准
    // 放行（骨架跳过截断），分叉形态留痕便于观测
    if caliber_report.calibrated.is_some()
        && gate_tokens <= budget.history
        && history_before > budget.history
    {
        tracing::info!(
            "[context] 两口径分叉：校准 {gate_tokens} 放行 / 纯估算 {history_before} > budget.history {}——按校准放行，跳过截断",
            budget.history
        );
    }

    // system 字面量提前组装——段落字段（root/AGENTS/memory/skills）与压缩结果
    // 无关，三个分支共用同一份；摘要请求使用 main 修订后的自包含裸形状。
    let (system_literal, system_sections) = crate::budget::build_system_async(
        &BuildInput {
            root_path: root.clone(),
            session_id: sid.clone(),
            history: vec![],
            recalled_memory: recalled.clone(),
            skill_catalog: skill_catalog.clone(),
            context_window: eff_window,
            output_reserve,
            agent_target: agent_target.clone(),
            assembly: assembly.clone(),
            inline_sections: inline_sections.clone(),
            // 仅供 system 组装——history 为空，截断许可无意义
            allow_internal_truncate: false,
        },
        &state,
    )
    .await;
    // 未决写调用安全段不进 history：自动/手动压缩都从原始 trace 重建，
    // 直到 agent/resolveOutcome 写入 outcomeResolved 才消失。
    let system_literal = ledger::system_with_pending_write_safety(&system_literal, &trace);

    let (system, mut messages, stats, tail_file_ops) = if gate_tokens > budget.history {
        tracing::info!(
            "[context] 压缩分支触发：gate={gate_tokens}（纯估算 {history_before}）budget.history={}",
            budget.history
        );
        // 手动摘要头不进摘要输入（再摘要会丢六段式结构）——旧摘要内容经
        // prev_summary 增量合并（trace 最新含摘要 compaction 含手动记录，天然衔接）；
        // 新摘要已覆盖旧内容，投影不再插回旧头
        if boundary_summary_head.is_some()
            && history.first().is_some_and(compact::is_summary_message)
        {
            history.remove(0);
            history_ts.remove(0);
        }
        // 压缩分支：FileOperations 跨压缩合并（turn 内 + trace 提取）
        let mut all_file_ops = turn_file_ops.clone();
        for f in trace_file_ops {
            if !all_file_ops.contains(&f) {
                all_file_ops.push(f);
            }
        }
        // M2.5 第二步：world_state 文本迁 tools:world-state 段 render——此处只
        // 备料（合并清单），尾部合成在 aging 后统一走 messages_tail 段入口
        // Summarizing 首选（LLM 直连）；失败/无摘要降级 Truncate。
        // 摘要输入读未老化投影（§1.9 管线顺序——防指针被当正文摘要，信息双损）。
        // 摘要请求自包含裸形状（无 system/tools 前缀——2026-11-23 前缀复用撤销，
        // 与手动压缩同形；携带 tools 有摘要响应 tool_use 误发风险）
        let outcome = compact::summarize_to_budget(
            &history,
            budget.history,
            prev_summary.as_deref(),
            &all_file_ops,
            assembly.replay.keep_last_div,
            assembly.replay.keep_last_min,
            |prompt| {
                llm_client::summarize_with_llm(
                    state.clone(),
                    model.clone(),
                    sid.clone(),
                    prompt,
                    None,
                    vec![],
                )
            },
        )
        .await;
        match outcome {
            Ok(o) if o.summary.is_some() => {
                tracing::info!(
                    "[context] summarize 成功: dropped={} tokens {}→{}",
                    o.dropped,
                    o.tokens_before,
                    o.tokens_after
                );
                // ② 自动压缩持久化：摘要切点（to_compress.len()，消息级）经平行
                // ts 向量映射回首条保留消息的原始账本行 ts——此后每轮 build 投影
                // = 摘要 + ts>=boundary 的行（与手动同轨，读侧取最新边界）。
                // 每 turn 封顶 2 次（摘要+尾段仍超预算允许下轮再压推进边界，配额
                // 防病态循环）；配额满/映射越界 = 本轮仅临时生效（旧自动语义）
                let cut = o.dropped;
                let quota_ok = {
                    let mut m = state.auto_persist.lock().unwrap();
                    auto_persist_quota(&mut m, &sid, turn_key.as_deref(), AUTO_PERSIST_PER_TURN)
                };
                let boundary_ts = if quota_ok {
                    history_ts.get(cut).copied()
                } else {
                    None
                };
                match (&boundary_ts, quota_ok) {
                    (Some(bts), _) => tracing::info!("[context] 自动压缩落持久边界 boundary_ts={bts}（cut={cut}，此后投影=摘要+边界后行）"),
                    (None, false) => tracing::warn!("[context] 自动压缩摘要成功但本 turn 落边界配额已满（cap={AUTO_PERSIST_PER_TURN}）——本轮仅临时生效"),
                    (None, true) => tracing::debug!("[context] 边界映射越界（cut={cut} ≥ 消息数 {}）——本轮仅临时生效", history_ts.len()),
                }
                // planc A6 实测修正：Summarizing 保留尾段（keep_last）自身可超预算
                // （小窗口 + 大消息场景）——对结果再 Truncate 硬执行；摘要消息为 idx0
                // user pinned 不会被丢。达标则零动作。
                let after_est: usize = o.messages.iter().map(estimate_message_tokens).sum();
                let (messages, tokens_after, dropped, compactor) = if after_est > budget.history {
                    let t = compact::truncate_to_budget(&o.messages, budget.history);
                    let after: usize = t.messages.iter().map(estimate_message_tokens).sum();
                    tracing::warn!("[context] summarize 后仍超预算（{after_est} > {}），追加 Truncate 至 {after}", budget.history);
                    (
                        t.messages,
                        after,
                        o.dropped + t.dropped,
                        "summarize+truncate".into(),
                    )
                } else {
                    (o.messages, o.tokens_after, o.dropped, "summarize".into())
                };
                let system_tokens = estimate_tokens(&system_literal);
                let stats = BuildStats {
                    system_tokens,
                    history_tokens_before: o.tokens_before,
                    history_tokens_after: tokens_after,
                    // 压缩轮窗口重建：锚作废（caliber 状态在 build 末尾清理），
                    // 下一轮实测重新锚定
                    history_tokens_calibrated: None,
                    compacted: true,
                    dropped_messages: dropped,
                    summary: o.summary.clone(),
                    compactor,
                    compaction_error: None,
                    boundary_ts,
                };
                (system_literal.clone(), messages, stats, all_file_ops)
            }
            other => {
                // 降级原因记入 stats（随 onBuildCompleted 回投 → agent 落
                // {op:compaction} trace 行 error 字段，事后归因不再依赖日志）
                let degrade_reason = match &other {
                    Ok(o) => {
                        tracing::warn!(
                            "[context] summarize 降级: summary=None tokens_before={}",
                            o.tokens_before
                        );
                        "summarize 无摘要产出（压缩切分为空）".to_string()
                    }
                    Err(e) => {
                        tracing::warn!("[context] summarize 降级: error={e}");
                        format!("摘要失败（含重试）: {e}")
                    }
                };
                let input = BuildInput {
                    root_path: root.clone(),
                    session_id: sid.clone(),
                    history,
                    recalled_memory: recalled,
                    skill_catalog,
                    context_window: eff_window,
                    output_reserve,
                    agent_target: agent_target.clone(),
                    assembly: assembly.clone(),
                    inline_sections: inline_sections.clone(),
                    // 摘要降级路径：借骨架执行 Truncate（唯一被许可的骨架截断场景）
                    allow_internal_truncate: true,
                };
                let mut built = build_context(input); // 内部 Truncate（sync 骨架）
                                                      // M2.5：注册段并入 async 版——system tokens 以最终 system 计
                built.stats.system_tokens = estimate_tokens(&system_literal);
                built.stats.compaction_error = Some(degrade_reason);
                (
                    system_literal.clone(),
                    built.messages,
                    built.stats,
                    all_file_ops,
                )
            }
        }
    } else {
        // 预算内直通（WorldState 只记 turn 内 file_ops——与拆分前行为一致）。
        // facade 门（校准口径）已放行——骨架不得再以纯估算独立截断
        let input = BuildInput {
            root_path: root.clone(),
            session_id: sid.clone(),
            history,
            recalled_memory: recalled,
            skill_catalog,
            context_window: eff_window,
            output_reserve,
            agent_target: agent_target.clone(),
            assembly: assembly.clone(),
            inline_sections: inline_sections.clone(),
            allow_internal_truncate: false,
        };
        let mut built = build_context(input);
        // M2.5：注册段并入 async 版——system tokens 以最终 system 计
        built.stats.system_tokens = estimate_tokens(&system_literal);
        (
            system_literal.clone(),
            built.messages,
            built.stats,
            turn_file_ops,
        )
    };

    // 批3（§1.9）+ P1 缓存修订：tool result 老化清理——作用于最终发给 LLM 的投影
    // （不改账本）：最近 K 个 sampling 轮之外的 read/glob/grep 成功大结果（≥阈值）
    // 替换为重取指针；配对天然保留（只改 result 内容不删消息）；pinned 除外。
    // 边界 turn 定格：非压缩路径复用冻结边界——边界随尾部逐轮右移会使历史中间
    // 每轮改写一条（原文→指针），缓存前缀从该处分叉、尾部 K 轮永远无法命中；
    // 定格后 turn 内投影字节完全一致，turn 切换时一次性推进。
    // 压缩路径 messages 已被重写（索引体系全变），每轮现算。
    // M1 参数化：老化 K/阈值/白名单来自 Assembly（code preset 默认 K=3/256/只读三件）
    let compacted = history_before > budget.history;
    let aging_boundary: Option<usize> = if compacted {
        compact::resolve_aging_boundary(&messages, assembly.replay.aging_k)
    } else {
        frozen
            .as_ref()
            .and_then(|f| f.boundary)
            .or_else(|| compact::resolve_aging_boundary(&messages, assembly.replay.aging_k))
    };
    if let Some(b) = aging_boundary {
        compact::apply_aging(
            &mut messages,
            b,
            assembly.replay.aging_min_tokens,
            &assembly.replay.aging_tools,
        );
    }
    // 定格快照写回：本轮采用的 img_keep_from / aging 边界（下轮同 turn 复用）。
    // 压缩轮 aging 边界不冻结（None——同 turn 下轮仍走压缩现算；跨 turn 键变自然失效）
    if let Some(tk) = &turn_key {
        let stored_boundary = if compacted { None } else { aging_boundary };
        let _ = state.aging_freeze.lock().unwrap().insert(
            sid.clone(),
            compact::AgingFreeze {
                turn_key: tk.clone(),
                boundary: stored_boundary,
                img_keep_from,
                lines_len,
            },
        );
    }

    // 批1（§1.7 修订）→ M2.5 第二步：worldState 文本迁 tools:world-state 注册段
    // （messages_tail 区段统一入口——registry.tail_render_sections 按 (order,
    // 注册序) 排序）；尾部合成（恒独立成条——P1 缓存修订，见 append_tail_synthesis）
    // 与文案包装留 context（管道执行权）。不落账本（纯窗口态，决策 11）；独立
    // 尾条不参与下轮前缀，对 auto/explicit 两种缓存模式均零缓存伤害。
    // render 失败/段不在册 → 无尾不加（降级——提供者在册时尾部文本逐字一致）
    let mut tail_tokens = 0usize;
    for tail_meta in crate::registry::tail_render_sections(&state) {
        if let Some(ws_tail) = crate::budget::render_registered_section(
            &state,
            &tail_meta,
            &sid,
            &root,
            &agent_target,
            &tail_file_ops,
            &serde_json::json!({}),
        )
        .await
        {
            tail_tokens += crate::budget::estimate_tokens(&ws_tail);
            append_tail_synthesis(&mut messages, &ws_tail);
        }
    }

    // M2.5 第三步（§4.3 inlineSections）：免注册一次性段合成——tail 区在注册
    // tail 段之后按数组序经 append_tail_synthesis 统一入口落位；head 区按数组
    // 序合成为一条独立 user 消息插入 messages 头部（head 区现无注册段组装路径、
    // persistent 段亦无消费者——落点=现有 messages 投影头部，与 tail 对称的
    // 最小路径，不硬造新管道）。均不进注册表/capabilities，不落账本（纯窗口态）。
    let inline_tail = inline_region_text(&inline_sections, "messages_tail");
    if !inline_tail.is_empty() {
        append_tail_synthesis(&mut messages, &inline_tail);
    }
    let inline_head = inline_region_text(&inline_sections, "messages_head");
    if !inline_head.is_empty() {
        messages.insert(
            0,
            crate::protocol::Message {
                role: crate::protocol::Role::User,
                content: vec![crate::protocol::ContentBlock::Text { text: inline_head }],
            },
        );
    }

    // 3. 窗口统计留存（context/status 数据源）：model_window 为展示口径（原始窗口），
    //    budget_total 为执行口径（锚点/heal 收缩后）——两者分离，status 分母取前者
    // P1 混合口径回填：非压缩轮透传校准值（压缩轮 stats 为 None——锚已作废）；
    // 非压缩分支的 stats 来自 budget.rs build_context（calibrated 未设）→ 统一补
    let mut stats = stats;
    if !stats.compacted && stats.history_tokens_calibrated.is_none() {
        stats.history_tokens_calibrated = caliber_report.calibrated.map(|v| v as usize);
    }
    // pending 快照：等待下次实测回填——窗口取**最终发送 messages**（含压缩/
    // 老化/尾部合成结果，与 inputTokens 精确配对；门控差分的输入面/发送面
    // 间隙由 50% 安全带+逐轮重锚自愈）。fixed 用本轮真实 system+tools 组装值
    {
        let fixed = stats.system_tokens as u64 + crate::caliber::tools_est(&params["tools"]);
        let mut entry = state.caliber.entry(sid.clone()).or_default();
        entry.pending = Some(crate::caliber::PendingSnapshot {
            fixed_est: fixed,
            window: crate::caliber::window_multiset(&messages),
        });
        if stats.compacted {
            entry.anchor = None; // 压缩轮窗口重建：旧锚失配作废（下轮实测重锚）
        }
    }
    state.windows.record(
        &sid,
        crate::window::WindowStats {
            budget_total: budget.total,
            model_window,
            output_reserve: budget.output_reserve,
            system_tokens: stats.system_tokens,
            history_tokens_before: stats.history_tokens_before,
            history_tokens_after: stats.history_tokens_after,
            history_tokens_calibrated: stats.history_tokens_calibrated,
            message_count: messages.len(),
            compacted: stats.compacted,
            compactor: stats.compactor.clone(),
            built_at_ms: started,
        },
    );

    // 4. 权威全量回投（stats.digest=批2 per-call digest：消费账本范围/老化边界/
    //    分段 token——agent 顺路落 {op:"build"} trace，时间线投影不消费）
    let mut seg_system = serde_json::Map::new();
    for (id, tok) in &system_sections {
        seg_system.insert(id.clone(), json!(tok));
    }
    emit_to_caller(
        &state,
        &caller,
        "context/onBuildCompleted",
        json!({
            "buildId": build_id,
            "sessionId": sid,
            "system": system,
            "messages": messages,
            "stats": {
                "systemTokens": stats.system_tokens,
                "historyTokensBefore": stats.history_tokens_before,
                "historyTokensAfter": stats.history_tokens_after,
                "historyTokensCalibrated": stats.history_tokens_calibrated,
                "compacted": stats.compacted,
                "droppedMessages": stats.dropped_messages,
                "summary": stats.summary,
                "compactor": stats.compactor,
                "compactionError": stats.compaction_error,
                "boundaryTs": stats.boundary_ts,
                "digest": {
                    "fromSeq": from_seq,
                    "toSeq": to_seq,
                    "agingBoundary": aging_boundary,
                    "segments": {
                        "system": seg_system,
                        "messages": stats.history_tokens_after,
                        "tail": tail_tokens,
                    },
                },
            },
            "strategyName": STRATEGY_NAME,
            "strategyVersion": STRATEGY_VERSION,
            "durationMs": now_ms() - started,
        }),
    )
    .await;
}

async fn emit_build_failed(
    state: &Arc<State>,
    caller: &str,
    build_id: &str,
    sid: &str,
    reason: String,
) -> Result<(), ()> {
    emit_to_caller(
        state,
        caller,
        "context/onBuildCompleted",
        json!({
            "buildId": build_id,
            "sessionId": sid,
            "error": reason,
        }),
    )
    .await;
    Ok(())
}

/// 手动压缩主体（spawn 内）：账本 → 已有边界应用（重复手动压缩只压新历史）→
/// 摘要（失败落 error 卡返回，不降级截断）→ trace 落账（持久边界，此后每轮
/// build 投影=摘要+尾部）→ 时间线 compaction 卡 → 窗口统计更新（status 即时反映）
async fn run_compact(state: Arc<State>, sid: String, model: String, _root: String, params: Value) {
    let lines = match ledger::get_lines(&state, &sid).await {
        Ok(h) => h,
        Err(e) => {
            compact_failed_timeline(&state, &sid, &format!("账本读取失败: {e}")).await;
            return;
        }
    };
    let trace = ledger::get_trace(&state, &sid).await;
    let boundary = ledger::latest_boundary_compaction(&trace);
    let eff_lines: Vec<_> = match &boundary {
        Some(m) => lines
            .iter()
            .filter(|l| ledger::line_ts(l) >= m.boundary_ts)
            .cloned()
            .collect(),
        None => lines.clone(),
    };
    let (history, head_ts) = compact::project_indexed(&eff_lines);
    let prev_summary = ledger::previous_summary(&trace);
    let file_ops = ledger::extract_file_operations(&trace);
    // 装配参数（2026-11-23 统一压缩链路）：调用方显式携带（preset/assembly）优先；
    // 缺省回落 preset 注册表 code 基线（water-agent 每轮 build 实际发送的装配）；
    // 再缺回落 Assembly 缺省——keep_last 不再用 default 偷懒，与自动压缩同源。
    // 摘要调用裸 prompt（自动/手动同形，前缀复用已撤销）
    let assembly = crate::assembly::parse_assembly(&crate::presets::presets_snapshot(&state), &params).unwrap_or_else(|_| {
        crate::presets::get_preset(&state, "code")
            .map(|e| e.assembly)
            .unwrap_or_default()
    });
    let replay = assembly.replay;
    let st = state.clone();
    let m_sid = sid.clone();
    let out = compact::manual_compact(
        &history,
        &head_ts,
        prev_summary.as_deref(),
        &file_ops,
        replay.keep_last_div,
        replay.keep_last_min,
        |prompt| llm_client::summarize_with_llm(st, model.clone(), m_sid, prompt, None, vec![]),
    )
    .await;
    let out = match out {
        Ok(o) => o,
        Err(e) => {
            tracing::warn!("[context] 手动压缩失败（{sid}）: {e}");
            compact_failed_timeline(&state, &sid, &format!("上下文压缩失败: {e}")).await;
            return;
        }
    };
    tracing::info!(
        "[context] 手动压缩成功（{sid}）: dropped={} tokens {}→{} boundary_ts={}",
        out.dropped,
        out.tokens_before,
        out.tokens_after,
        out.boundary_ts
    );
    // 1. trace 落账（持久边界；prev_summary/compaction_history 消费方自动兼容）
    let ev = json!({
        "op": "compaction", "turnId": null, "manual": true,
        "boundaryTs": out.boundary_ts,
        "tokensBefore": out.tokens_before, "tokensAfter": out.tokens_after,
        "droppedMessages": out.dropped, "compactor": "manual",
        "hasSummary": true, "summary": out.summary, "ts": now_ms(),
    });
    if let Err(e) = crate::rpc::call_plugin_rpc(
        &state,
        "#water-session",
        "session/append",
        json!({ "sessionId": sid, "entries": [{ "rail": "trace", "event": ev }] }),
        15,
    )
    .await
    {
        tracing::warn!("[context] 手动压缩 trace 落账失败（{sid}）: {e}");
    }
    // 2. 时间线卡（start 携完整载荷 + complete 定终态——同 agent emit_compaction_item）
    let payload = json!({
        "status": "completed",
        "content": {
            "tokensBefore": out.tokens_before, "tokensAfter": out.tokens_after,
            "droppedMessages": out.dropped, "compactor": "manual",
            "hasSummary": true, "manual": true,
        },
    });
    if let Err(e) = timeline_completed(&state, &sid, "compaction", payload).await {
        tracing::warn!("[context] 手动压缩时间线登记失败（不旁路，{sid}）: {e}");
    }
    // 3. 窗口统计更新（context/status 数据源——前端环即时回落；estTokens 随之降）
    let prev = state.windows.get(&sid);
    state.windows.record(
        &sid,
        crate::window::WindowStats {
            budget_total: prev.as_ref().map(|w| w.budget_total).unwrap_or(0),
            model_window: prev
                .as_ref()
                .map(|w| {
                    if w.model_window > 0 {
                        w.model_window
                    } else {
                        w.budget_total
                    }
                })
                .unwrap_or(200_000),
            output_reserve: prev
                .as_ref()
                .map(|w| w.output_reserve)
                .unwrap_or(crate::budget::DEFAULT_OUTPUT_RESERVE),
            system_tokens: prev.as_ref().map(|w| w.system_tokens).unwrap_or(0),
            history_tokens_before: out.tokens_before,
            history_tokens_after: out.tokens_after,
            history_tokens_calibrated: None,
            message_count: out.messages.len(),
            compacted: true,
            compactor: "manual".into(),
            built_at_ms: now_ms(),
        },
    );
}

/// 一次性 completed 时间线条目（照 agent timeline_client::completed wire 契约：
/// start 携完整载荷 + complete 定终态；context 侧无句柄类型，扁平实现）
async fn timeline_completed(
    state: &Arc<State>,
    sid: &str,
    kind: &str,
    payload: Value,
) -> Result<(), String> {
    let started = crate::rpc::call_plugin_rpc(
        state,
        "#water-session",
        "session/timeline/start",
        json!({ "sessionId": sid, "kind": kind, "payload": payload }),
        15,
    )
    .await?;
    let seq = started["eventSeq"]
        .as_u64()
        .ok_or("timeline/start 应答缺 eventSeq")?;
    let revision = started["revision"].as_u64().unwrap_or(0) + 1;
    crate::rpc::call_plugin_rpc(
        state,
        "#water-session",
        "session/timeline/complete",
        json!({ "sessionId": sid, "eventSeq": seq, "revision": revision, "payload": payload }),
        15,
    )
    .await?;
    Ok(())
}

/// 手动压缩失败卡（kind=error，payload 形状同 agent emit_error_item——前端通用错误卡）
async fn compact_failed_timeline(state: &Arc<State>, sid: &str, message: &str) {
    let payload = json!({
        "status": "failed",
        "content": { "code": -32139, "message": message },
    });
    if let Err(e) = timeline_completed(state, sid, "error", payload).await {
        tracing::warn!("[context] 压缩失败卡登记失败（{sid}）: {e}");
    }
}

/// 尾部合成：恒独立成 user 消息（P1 缓存修订）。
/// 旧实现并入最后一条 user 消息的 content 尾部——合成不落账本，下轮该消息回落
/// 原始字节，同一消息在相邻请求间分叉：auto 缓存模式下写入前缀含末条 user
/// （常为最大 tool_result），每轮缓存作废面远超合成块本体。独立成条后历史消息
/// 字节轮间完全稳定，分叉只剩新增尾部（合成块自身几十 token 的写入浪费可忽略）。
/// 连续 user 消息是 Anthropic 合法形态（多连续同角色合并为单 turn）。
/// M2.5 第二步：文本内容迁 tools:world-state 段 render——本函数只管合成落位。
fn append_tail_synthesis(messages: &mut Vec<crate::protocol::Message>, tail: &str) {
    messages.push(crate::protocol::Message {
        role: crate::protocol::Role::User,
        content: vec![crate::protocol::ContentBlock::Text {
            text: tail.to_string(),
        }],
    });
}

/// inline 区段文本合成（M2.5 第三步）：按入参数组序截断（truncate-tail）后
/// \n\n 连接；cap=0 停用段跳过（注册段同语义）。供 head/tail 区消费——
/// system 区走 build_system_async 排序视图（order=150），不经本函数。
fn inline_region_text(
    inline_sections: &[crate::assembly::InlineSection],
    injection: &str,
) -> String {
    let mut out = String::new();
    for s in inline_sections.iter().filter(|s| s.injection == injection) {
        let content = crate::budget::truncate_inline_section(&s.content, s.cap as usize);
        if content.is_empty() {
            continue; // cap=0 停用
        }
        if !out.is_empty() {
            out.push_str("\n\n");
        }
        out.push_str(&content);
    }
    out
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// M2.5 第二步：world_state 文本函数已迁 #water-tools（world_state.rs——
    /// 等价性测试随迁）；此处只测尾部合成落位（context 管道保留的执行逻辑）。
    /// P1 缓存修订：恒独立成 user 消息（任何末条角色）——并入末条 user 会使该
    /// 消息在相邻请求间字节分叉，缓存写入前缀每轮作废
    #[test]
    fn append_tail_synthesis_placement() {
        use crate::protocol::{ContentBlock, Message, Role};
        let t = "<world-state>\n当前日期：2026-10-12。\n</world-state>";
        // 末条为 user → 独立成条（不并入 content 尾部，历史消息字节保持稳定）
        let mut msgs = vec![
            Message {
                role: Role::Assistant,
                content: vec![ContentBlock::Text { text: "hi".into() }],
            },
            Message {
                role: Role::User,
                content: vec![ContentBlock::Text { text: "q".into() }],
            },
        ];
        append_tail_synthesis(&mut msgs, t);
        assert_eq!(msgs.len(), 3, "独立成条：不追加进末条 user 的 content");
        assert!(matches!(msgs[2].role, Role::User));
        match &msgs[2].content[0] {
            ContentBlock::Text { text } => assert_eq!(text, t),
            other => panic!("expected text block, got {other:?}"),
        }
        // 末条 user 的原 content 不被改写（仍是单块原文）
        assert_eq!(msgs[1].content.len(), 1);

        // 末条为 assistant → 独立成 user 消息
        let mut msgs2 = vec![Message {
            role: Role::Assistant,
            content: vec![],
        }];
        append_tail_synthesis(&mut msgs2, t);
        assert_eq!(msgs2.len(), 2);
        assert!(matches!(msgs2[1].role, Role::User));
        match &msgs2[1].content[0] {
            ContentBlock::Text { text } => assert_eq!(text, t),
            other => panic!("expected text block, got {other:?}"),
        }
        // 历史为空 → 独立成 user 消息兜底
        let mut msgs3: Vec<Message> = vec![];
        append_tail_synthesis(&mut msgs3, t);
        assert_eq!(msgs3.len(), 1);
        assert!(matches!(msgs3[0].role, Role::User));
    }

    /// M2.5 第三步：inline head/tail 合成——数组序、\n\n 连接、cap=0 停用、
    /// head 独立成条插头部（与 tail 落位对称）
    #[test]
    fn inline_region_text_and_head_placement() {
        use crate::assembly::InlineSection;
        use crate::protocol::{ContentBlock, Message, Role};
        let mk = |injection: &str, cap: u32, content: &str| InlineSection {
            injection: injection.into(),
            cache_hint: "dynamic".into(),
            cap,
            content: content.into(),
        };
        let inlines = vec![
            mk("messages_head", 800, "任务书：审查 src/auth。"),
            mk("messages_head", 800, "父会话发现：超时在 session.rs。"),
            mk("messages_head", 0, "cap=0 停用段（跳过）"),
            mk("messages_tail", 800, "尾部补充"),
            mk("system", 800, "system 区不经本函数"),
        ];
        // head 文本：数组序 + \n\n 连接 + 停用段跳过；system 段不混入
        let head = inline_region_text(&inlines, "messages_head");
        assert_eq!(
            head,
            "任务书：审查 src/auth。\n\n父会话发现：超时在 session.rs。"
        );
        // tail 文本只含 tail 段；system 区 filter 可匹配但无调用方（走排序视图）
        assert_eq!(inline_region_text(&inlines, "messages_tail"), "尾部补充");
        // head 落位：独立 user 消息插 messages 头部（历史非空/空两态）
        let mut msgs = vec![Message {
            role: Role::User,
            content: vec![ContentBlock::Text { text: "q".into() }],
        }];
        let head_text = inline_region_text(&inlines, "messages_head");
        msgs.insert(
            0,
            Message {
                role: Role::User,
                content: vec![ContentBlock::Text { text: head_text }],
            },
        );
        assert_eq!(msgs.len(), 2);
        assert!(matches!(msgs[0].role, Role::User));
        match &msgs[0].content[0] {
            ContentBlock::Text { text } => assert!(text.starts_with("任务书：审查 src/auth。")),
            other => panic!("expected text block, got {other:?}"),
        }
    }

    /// 工作会话模式：context/build 入口 rootPath 允许为空（无目录会话——对话型
    /// agent）；仅 sessionId 必填。root 空的段渲染降级由各段自责（agents-md 空/
    /// identity 无目录文案/skills-memory project 层计空）
    #[tokio::test]
    async fn build_accepts_empty_root_rejects_empty_sid() {
        let state = crate::test_support::new_state();
        // 塞一条 code preset（presets/ 贡献点运行时由 #water-agent 提供——测试态注入）
        crate::presets::install(&state, vec![crate::presets::PresetEntry {
            name: "code".into(),
            version: "1".into(),
            description: String::new(),
            contributor: "#water-agent".into(),
            tunables: Vec::new(),
            assembly: crate::assembly::Assembly::default(),
        }]);
        // rootPath 空：不再报"缺少 sessionId/rootPath"（句柄式 ack——只要不是
        // 入口校验 Internal 错即视为放行；后续 build 异步对账不在本测范围）
        let r = handle_request(
            "context/build",
            serde_json::json!({
                "sessionId": "s1", "rootPath": "", "preset": "code", "model": "m/m",
            }),
            None,
            &state,
        )
        .await;
        assert!(r.is_ok(), "空 root 应放行（实际 {r:?}）");
        // sessionId 空：仍拒
        let r = handle_request(
            "context/build",
            serde_json::json!({
                "sessionId": "", "rootPath": "D:/p", "preset": "code",
            }),
            None,
            &state,
        )
        .await;
        assert!(r.is_err());
    }

    /// 手动压缩入口校验：缺 sessionId / 缺 model 拒绝；齐参受理（句柄式 ack——
    /// spawn 内摘要管线不在此验证，契约由 compact/ledger 单测覆盖）
    #[tokio::test]
    async fn compact_entry_validation() {
        let state = crate::test_support::new_state();
        let r = handle_request(
            "context/compact",
            serde_json::json!({
                "sessionId": "", "model": "m/m",
            }),
            None,
            &state,
        )
        .await;
        assert!(r.is_err(), "缺 sessionId 应拒绝");
        let r = handle_request(
            "context/compact",
            serde_json::json!({
                "sessionId": "s1", "model": "",
            }),
            None,
            &state,
        )
        .await;
        assert!(r.is_err(), "缺 model 应拒绝（摘要调用依赖）");
        let r = handle_request(
            "context/compact",
            serde_json::json!({
                "sessionId": "s1", "model": "g/g", "rootPath": "",
            }),
            None,
            &state,
        )
        .await;
        assert!(r.is_ok(), "齐参应受理（实际 {r:?}）");
    }

    // ② 自动压缩持久化配额：每 turn 至多 AUTO_PERSIST_PER_TURN 次、turn 切换
    // 重置、无 turnKey 不设限（防「摘要+尾段仍超预算→再压→再落」病态循环）
    #[test]
    fn auto_persist_quota_per_turn_cap_and_reset() {
        let mut m = std::collections::HashMap::new();
        assert!(auto_persist_quota(
            &mut m,
            "s1",
            Some("t1"),
            AUTO_PERSIST_PER_TURN
        ));
        assert!(
            auto_persist_quota(&mut m, "s1", Some("t1"), AUTO_PERSIST_PER_TURN),
            "第 2 次仍在配额内"
        );
        assert!(
            !auto_persist_quota(&mut m, "s1", Some("t1"), AUTO_PERSIST_PER_TURN),
            "第 3 次超配额"
        );
        // 新 turn → 重置
        assert!(
            auto_persist_quota(&mut m, "s1", Some("t2"), AUTO_PERSIST_PER_TURN),
            "turn 切换重置配额"
        );
        // 无 turnKey（旧调用方）→ 不设限
        for _ in 0..5 {
            assert!(auto_persist_quota(
                &mut m,
                "s2",
                None,
                AUTO_PERSIST_PER_TURN
            ));
        }
        // 多会话互不影响
        assert!(auto_persist_quota(
            &mut m,
            "s3",
            Some("t1"),
            AUTO_PERSIST_PER_TURN
        ));
    }
}
