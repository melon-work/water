// ── Agent Loop（双循环）：drain → context.build → llm 流 → tool 调度 → Stop 入轨 ──
// SP1 拆分后形态：账本读写经 #water-session（ledger_client 收口）；builtin 工具执行经
// #water-tools（tools/call 异步 + onToolCompleted 回投）；私有工具（task/memory/skill）
// 进程内执行（本地 guard 门）。turn 参数由 session 传入（agent 不再自持会话配置）。
// B+ 时间线（T2）：前端时间线生产统一经 #water-session（timeline_client 收口）——
// agent 不再经 workspace 定向通知直发 water/onItem*|water/onTurn*；
// turn started/user/usage/turnEnd 由 session 侧（submit/relay/turn/end）注册。
// 不变量：① timeline completed 与账本 append 同事务边界（先落盘后 complete）
//         ② guard 不可达 fail-closed（tools 执行链 / 本地门）
//         ③ max_turns=50 硬熔断
//         ④ turn 终态必关账（session/turn/end / session/relay——D1）
//         ⑤ session 不可用时不得旁路直发（timeline RPC 失败显式记日志，前端由快照收敛）

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;

use crate::checkpoint;
use crate::ledger_client;
use crate::protocol::*;
use crate::timeline_client::{self, TimelineItem};
use crate::tools::{self, ToolOutput};
use crate::State;

const MAX_TURNS: u32 = 50;
const SAMPLING_TIMEOUT_SECS: u64 = 300;
/// 只读工具并发上限（§4.3 buffer_unordered）
const READONLY_CONCURRENCY: usize = 8;
/// 对账 RPC 超时（tools 不可达判定窗；超时体系重构批2 §3.2）
const RECONCILE_RPC_TIMEOUT_SECS: u64 = 15;
/// 对账 RPC 连续不可达失败上限（达到即判 tools 崩溃，turn 收敛失败）
const RECONCILE_MISS_LIMIT: u32 = 3;
/// 对账续期窗口单窗上限（退避 ×2 后每窗最多 600s）
const RECONCILE_WINDOW_CAP_SECS: u64 = 600;
/// ack.maxDurationSecs 缺失兜底（旧版 tools / 未回带场景）
const MAX_DURATION_FALLBACK_SECS: u64 = 120;

/// tools 侧调用终态判定（completed/failed/cancelled——与 #water-tools
/// chain::is_terminal_status 同口径）
fn is_terminal_status(status: &str) -> bool {
    matches!(status, "completed" | "failed" | "cancelled")
}

/// 对账首窗 = max(maxDurationSecs, 60) + 60s 余量（§3.2：挂死判定靠信号不靠
/// 时长——窗口只是对账触发器，不是执行超时）
fn first_reconcile_window(max_duration_secs: u64) -> std::time::Duration {
    std::time::Duration::from_secs(max_duration_secs.max(60) + 60)
}

/// 对账窗口退避：×2、单窗上限 600s；首窗已超上限（长 bash 声明 86400）不收缩
fn next_reconcile_window(cur: std::time::Duration) -> std::time::Duration {
    let doubled = cur
        .saturating_mul(2)
        .min(std::time::Duration::from_secs(RECONCILE_WINDOW_CAP_SECS));
    cur.max(doubled)
}

/// promptCache 模式 → ChatRequest.extra 缓存标记组装（批0 §3a 缓存两步）：
/// - auto：顶层 `cache_control`（automatic caching）——断点自动打最后可缓存 block
///   并随对话前移，append-only 消息轨是理想场景；经 water-llm anthropic adapter
///   既有逃生舱透传，OpenAI 系不识别该字段无副作用；
/// - explicit：`cacheMode` 标记——adapter 据此布显式断点三层（tools 末/system 末/
///   倒数第二条消息），不再放顶层；
/// - off：零缓存标记（网关不兼容退路）
pub(crate) fn cache_extra(mode: crate::PromptCacheMode) -> serde_json::Map<String, Value> {
    let mut extra = serde_json::Map::new();
    match mode {
        crate::PromptCacheMode::Auto => {
            extra.insert("cache_control".into(), json!({ "type": "ephemeral" }));
        }
        crate::PromptCacheMode::Explicit => {
            extra.insert("cacheMode".into(), json!("explicit"));
        }
        crate::PromptCacheMode::Off => {}
    }
    extra
}

pub struct SessionHandle {
    /// 当前 turn 的 cancel token（每 turn 独立，未公开的设计文档 §3.6）
    pub turn_cancel: std::sync::Mutex<Option<CancellationToken>>,
    pub busy: std::sync::atomic::AtomicBool,
    /// 当前实际执行中的 turn（接力会切换）。后台完成仅在该字段等于原 turn 时
    /// 视为“原 turn 活跃”；busy 单独不能区分接力后的新 turn。
    pub active_turn: std::sync::Mutex<Option<String>>,
    /// 后台 bash 完成事件的持久队列镜像与 resume-once 状态。
    pub background_jobs: std::sync::Mutex<crate::core::background_jobs::BackgroundJobsState>,
    /// 同会话通知入口串行化：append → known/pending → ACK 不得被重复请求交叉。
    pub background_job_notifications: tokio::sync::Mutex<()>,
    pub inbox: std::sync::Mutex<crate::core::inbox::Inbox>,
    /// 生效 posture（即时生效通道）：#water-session session/configure 经
    /// agent/turn/configure 写入；dispatch_tool 每次工具调用现读——turn 进行中
    /// 切换，下一次调用即用新值。turn/start 与接力边界从 meta/relay 回写同步。
    pub posture: std::sync::RwLock<Posture>,
    /// D12 图片剥离一次性通知去重（每会话同类只发一次——会话生命周期跨 turn）
    pub vision_strip_notified: std::sync::atomic::AtomicBool,
    /// 身份段可替换头部（本会话当前 turn 的定义手册）：turn 开始写入，
    /// contextSection/render 按会话取——persona 只替换身份句（2026-11-25）。
    /// None=尚未执行过 turn，render 回落缺省身份句
    pub identity: std::sync::RwLock<Option<crate::core::identity::IdentityPrompt>>,
}

impl SessionHandle {
    pub fn new(posture: Posture) -> Self {
        Self {
            turn_cancel: std::sync::Mutex::new(None),
            busy: std::sync::atomic::AtomicBool::new(false),
            active_turn: std::sync::Mutex::new(None),
            background_jobs: std::sync::Mutex::new(
                crate::core::background_jobs::BackgroundJobsState::default(),
            ),
            background_job_notifications: tokio::sync::Mutex::new(()),
            inbox: std::sync::Mutex::new(crate::core::inbox::Inbox::new()),
            posture: std::sync::RwLock::new(posture),
            vision_strip_notified: std::sync::atomic::AtomicBool::new(false),
            identity: std::sync::RwLock::new(None),
        }
    }

    /// interrupt：取消当前 turn（token 在 run_turn 开始时存入)
    pub fn cancel_current_turn(&self) {
        if let Some(tok) = self.turn_cancel.lock().unwrap().as_ref() {
            tok.cancel();
        }
    }
}

// ── tool_use 分桶累积（§3.3）──

pub struct ToolCall {
    pub id: String,
    pub name: String,
    pub args: Value,
}

#[derive(Default)]
pub struct ToolUseBuckets {
    buckets: HashMap<String, (String, String)>, // id → (name, args_json)
    order: Vec<String>,
}

impl ToolUseBuckets {
    pub fn on_start(&mut self, id: &str, name: &str) {
        self.buckets.insert(id.into(), (name.into(), String::new()));
        self.order.push(id.into());
    }
    pub fn on_delta(&mut self, id: &str, frag: &str) {
        if let Some((_, buf)) = self.buckets.get_mut(id) {
            buf.push_str(frag);
        }
    }
    pub fn on_end(&mut self, id: &str) -> Result<ToolCall, String> {
        let (name, buf) = self.buckets.remove(id).ok_or("unknown tool_use id")?;
        let args: Value =
            serde_json::from_str(&buf).map_err(|e| format!("args JSON 解析失败: {e}"))?;
        Ok(ToolCall {
            id: id.into(),
            name,
            args,
        })
    }
    pub fn on_end_parse_err(&mut self, id: &str) -> Result<ToolCall, String> {
        self.on_end(id)
    }
    /// 流中断收尾：未完成桶全部构造 is_error ToolResult（§3.3）
    pub fn drain_interrupted(&mut self) -> Vec<(String, String)> {
        self.order
            .drain(..)
            .filter_map(|id| self.buckets.remove(&id).map(|(name, _)| (id, name)))
            .collect()
    }
}

// ── 本轮 llm 流失败形态（决定重试判定 / 收口动作 / 落账行为）──

enum StreamFailure {
    /// 用户取消（turn cancel token）
    Cancelled,
    /// water-llm 报错（llm/onError）：retryable 为其瞬态分类，retry_after_ms 为 429 退避提示
    LlmError {
        code: i64,
        message: String,
        retryable: bool,
        retry_after_ms: Option<u64>,
    },
    /// agent 侧自判停滞：300s 无事件 / 通道意外关闭——water-llm 侧流可能仍在跑，
    /// 需本地入口清除 + llm/chatCancel 收口；按瞬态处理（可重试）
    Stalled { message: String },
}

impl StreamFailure {
    /// (code, message, retryable, retry_after_ms)——统一喂给重试判定与 error item
    fn parts(self) -> (i64, String, bool, Option<u64>) {
        match self {
            StreamFailure::Cancelled => (0, "cancelled".into(), false, None),
            StreamFailure::LlmError {
                code,
                message,
                retryable,
                retry_after_ms,
            } => (code, message, retryable, retry_after_ms),
            StreamFailure::Stalled { message } => (
                crate::core::retry::AGENT_STREAM_FAILURE_CODE,
                message,
                true,
                None,
            ),
        }
    }
}

// ── 流式文本条目时间线状态机（B+ T2：text/thinking 生产统一走 session）──

/// 流式 text/thinking 条目的生产状态：Pending（未 start）→ Live | Failed。
/// start 失败后本逻辑条目停产（不旁路、不重试 start——session 恢复后由
/// 快照/Final 落账收敛）；delta 失败仅记日志，后续 revision 携全量文本自愈。
pub(crate) enum StreamTextItem {
    Pending,
    Failed,
    Live { item: TimelineItem, acc: String },
}

impl StreamTextItem {
    /// 追加片段：首个内容先 start（空载荷），随后 delta 携当前完整文本
    ///（session 不理解追加分词，任一后续 revision 都能收敛丢失的 delta）
    pub(crate) async fn push(
        &mut self,
        state: &Arc<State>,
        sid: &str,
        turn_id: &str,
        kind: &str,
        frag: &str,
    ) {
        match self {
            Self::Pending => {
                match timeline_client::start(
                    state,
                    sid,
                    Some(turn_id),
                    kind,
                    json!({"status":"streaming","content":{"text":""}}),
                )
                .await
                {
                    Ok(item) => {
                        *self = Self::Live {
                            item,
                            acc: String::new(),
                        }
                    }
                    Err(e) => {
                        tracing::warn!("timeline start({kind}) 失败（本条停产，不旁路）: {e}");
                        *self = Self::Failed;
                        return;
                    }
                }
            }
            Self::Failed => return,
            Self::Live { .. } => {}
        }
        if let Self::Live { item, acc } = self {
            acc.push_str(frag);
            let payload = json!({"status":"streaming","content":{"text": acc}});
            if let Err(e) = timeline_client::delta(state, sid, item, payload).await {
                tracing::warn!("timeline delta({kind}) 失败（后续 revision 收敛，不旁路）: {e}");
            }
        }
    }

    /// 终态收口：completed / failed / cancelled——已流出文本保留在 content，
    /// complete 失败仅记日志（不宣称前端 completed，快照收敛）
    pub(crate) async fn finish(&mut self, state: &Arc<State>, sid: &str, status: &str) {
        if let Self::Live { item, acc } = self {
            let payload = json!({"status": status, "content": {"text": acc}});
            if let Err(e) = timeline_client::complete(state, sid, item, payload).await {
                tracing::warn!("timeline complete 失败（不宣称前端 completed）: {e}");
            }
        }
        *self = Self::Pending;
    }
}

// ── turn 主流程 ──

pub struct TurnOutcome {
    pub stop_reason: String, // end_turn|max_turns|user_cancel|oscillation|error|needs_input
    pub usage: Value,
    /// 让渡负载（stop_reason=needs_input 时有值）：{summary, question}——子代理经
    /// subagent_request_input 请求人工确认（内部计划 §5.2）；run_child_turn
    /// 据此组装 SubagentOutcome 的 output/question，其余终态恒 None
    pub needs_input: Option<Value>,
}

/// context/build 结果（context/onBuildCompleted 的本地形状）
pub struct ContextBuildResult {
    pub system: String,
    pub messages: Vec<Message>,
    pub history_tokens_before: usize,
    pub history_tokens_after: usize,
    pub compacted: bool,
    pub dropped_messages: usize,
    pub summary: Option<Value>,
    pub compactor: String,
    /// 压缩降级原因（context stats.compactionError——摘要失败含重试后仍失败/
    /// 切分为空；成功为 None）。落 {op:compaction} trace 行 error 字段供归因
    pub compaction_error: Option<String>,
    /// ② 持久压缩边界（context stats.boundaryTs）：Some=本次自动压缩已落持久
    /// 边界（此后投影=摘要+边界后行）；None=临时生效（降级/配额满）。落 trace
    /// 行 boundaryTs 字段——ledger 读侧 manual/auto 同轨
    pub boundary_ts: Option<i64>,
    pub strategy_version: String,
    /// 批2 digest：本次 build 的句柄（wb-*，trace {op:"build"} 关联键）
    pub build_id: String,
    /// 批2 digest：context stats.digest 透传（fromSeq/toSeq/agingBoundary/
    /// segments）——agent 不消费，顺路落 trace 供审计（内部计划 §5）
    pub digest: Value,
}

/// 批2：{op:"build"} trace 行组装（纯函数便于单测）——digest 字段平铺并入
/// 顶层（与 compaction 行同构、可直接 grep）；旧 context 无 digest 时降级
/// 只落基础字段（fromSeq 等缺省不携带）
pub fn build_digest_row(turn_id: &str, b: &ContextBuildResult, ts: u64) -> Value {
    let mut row = json!({
        "op": "build", "turnId": turn_id, "buildId": b.build_id,
        "compacted": b.compacted,
        "tokensBefore": b.history_tokens_before,
        "tokensAfter": b.history_tokens_after,
        "strategyVersion": b.strategy_version, "ts": ts,
    });
    if let (Some(obj), Some(dig)) = (row.as_object_mut(), b.digest.as_object()) {
        for (k, v) in dig {
            obj.entry(k.clone()).or_insert_with(|| v.clone()); // digest 键不覆盖基础字段
        }
    }
    row
}

/// turn 级工具表快照（决策 13：turn 内不变——schema 已发给模型）
pub struct TurnSchema {
    pub definitions: Vec<ToolDefinition>,
    pub risk_map: HashMap<String, Risk>,
    /// 工具副作用声明（readOnly/write 等）。本地异常没有 provider result.effect，
    /// 必须从同一 turn 快照补齐；旧 tools/list 缺字段时由内建名单兜底。
    pub effect_map: HashMap<String, String>,
    /// 工具表快照版本（决策 13 三元组之一；tools/list 响应携带）
    pub registry_version: u64,
}

impl TurnSchema {
    fn effect_for(&self, tool: &str) -> String {
        self.effect_map
            .get(tool)
            .cloned()
            .unwrap_or_else(|| tools::fallback_effect(tool).into())
    }

    fn is_write(&self, tool: &str) -> bool {
        tools::is_write_effect(tool, self.effect_map.get(tool).map(String::as_str))
    }
}

/// 工具受众可见性（内部计划 §5.2）：audience=all（缺省）受定义 tools.allow
/// 裁剪；subagent / session 属**协议面**——只按受众可见，不被 allow 裁剪。出厂
/// explore / plan-spawned / review-spawned 都带显式白名单，若协议面工具也走 allow，
/// 它们永远拿不到 subagent_request_input，与「仅 spawned 子代理 schema 含」的声明
/// 语义不符（会话级 user_request 同理）。未知受众值保守不可见（#water-tools
/// 反序列化已拒绝非法值，此处仅防御）
pub(crate) fn tool_visible(tool: &Value, allow: &[String], subagent_mode: bool) -> bool {
    match tool["audience"].as_str().unwrap_or("all") {
        "all" => {
            let name = tool["name"].as_str().unwrap_or("");
            allow.is_empty() || allow.iter().any(|a| a == name)
        }
        "subagent" => subagent_mode,
        "session" => !subagent_mode,
        _ => false,
    }
}

/// 组装 turn 工具表：#water-tools tools/list 快照（M1 定义驱动：
/// tools.allow 空=全量（code 定义/主 turn 现行为）；白名单来自 AgentDefinition；
/// audience 协议面不受 allow 裁剪——见 tool_visible）。
/// 计划模式即 plan 定义（2026-11-02 归一重构）：只读面=定义数据，无代码特判）
pub async fn build_turn_schema(
    state: &Arc<State>,
    allow: &[String],
    subagent_mode: bool,
) -> TurnSchema {
    let mut definitions = Vec::new();
    let mut risk_map = HashMap::new();
    let mut effect_map = HashMap::new();
    let mut version = 0u64;
    match crate::rpc::call_plugin_rpc(state, "#water-tools", "tools/list", json!({}), 10).await {
        Ok(v) => {
            version = v["registryVersion"].as_u64().unwrap_or(0);
            if let Some(list) = v["tools"].as_array() {
                for t in list {
                    let Some(name) = t["name"].as_str() else {
                        continue;
                    };
                    if !tool_visible(t, allow, subagent_mode) {
                        continue; // 定义裁剪（tools.allow）/ 受众裁剪（audience）
                    }
                    definitions.push(ToolDefinition {
                        name: name.into(),
                        description: t["description"].as_str().unwrap_or("").into(),
                        input_schema: t["parametersSchema"].clone(),
                    });
                    let risk = serde_json::from_value::<Risk>(t["risk"]["level"].clone())
                        .unwrap_or(Risk::B);
                    risk_map.insert(name.to_string(), risk);
                    if let Some(effect) = t["effect"].as_str().filter(|e| !e.is_empty()) {
                        effect_map.insert(name.to_string(), effect.to_string());
                    }
                }
            }
        }
        Err(e) => tracing::warn!("tools/list 快照失败（本 turn 无 builtin 工具可用）: {}", e),
    }
    // 批2 起 task/memory_save/skill_use 全部经 #water-tools 注册表（静态贡献通道），
    // 无本地私有合并——task 风险来自贡献目录声明（b 级）
    TurnSchema {
        definitions,
        risk_map,
        effect_map,
        registry_version: version,
    }
}

/// 共享主体选项（同构复用：主 run_turn 与 run_turn_subagent 共用 run_turn_loop_body）
pub struct LoopBodyOptions {
    pub schema: TurnSchema,
    /// M1：agent 定义（persona/tools/loop 参数单一事实源——
    /// system_override/subagent_mode 两特例分支由此消亡）
    pub definition: crate::core::agent_registry::AgentDefinition,
    /// 审批挂起开关（M1：由 definition.approval 推导——"never"=false）
    pub allow_approval: bool,
    /// 子代理模式（trace 标注 + 裁剪行为声明——由 visibility=="spawned" 推导）
    pub subagent_mode: bool,
    /// 自记 user entry + turnStart（主 turn 由 session/submit 落，子代理自落）
    pub user_text: Option<String>,
    /// checkpoint 域会话 id（批1 §2.2 子代理接线）：Some=主会话 id——子代理
    /// turn 的点记到主会话域（回滚 UI 单入口）；None=自会话（主 turn）
    pub cp_session_id: Option<String>,
}

pub async fn run_turn(
    state: Arc<State>,
    session: SessionMeta,
    turn_id: String,
    definition: crate::core::agent_registry::AgentDefinition,
) -> TurnOutcome {
    let sid = session.session_id.clone();
    let handle = state
        .sessions
        .get(&sid)
        .map(|r| r.clone())
        .unwrap_or_else(|| Arc::new(SessionHandle::new(session.posture)));
    // 本 turn 独立 token（interrupt 只取消当前 turn，不影响后续接力）
    let cancel = CancellationToken::new();
    *handle.turn_cancel.lock().unwrap() = Some(cancel.clone());
    let allow = definition.allow_slice().to_vec();
    let subagent_mode = definition.visibility == "spawned";
    let schema = build_turn_schema(&state, &allow, subagent_mode).await;
    let mut outcome = run_turn_loop_body(
        &state,
        &session,
        turn_id.clone(),
        &cancel,
        LoopBodyOptions {
            schema,
            definition: definition.clone(),
            allow_approval: definition.allow_approval(),
            subagent_mode,
            user_text: None,     // session/submit 已落 user entry 与 turnStart
            cp_session_id: None, // 主 turn：checkpoint 域即自会话
        },
    )
    .await;
    // 契约收敛：只保留五个 usage 数值字段（input/output + cache 两字段——前端
    // 上下文实耗显示与 onTurnCompleted 透传用），其余 llm 侧附加字段剥除
    outcome.usage = json!({"inputTokens": outcome.usage["inputTokens"], "outputTokens": outcome.usage["outputTokens"],
        "cacheReadTokens": outcome.usage["cacheReadTokens"], "cacheCreationTokens": outcome.usage["cacheCreationTokens"]});
    *handle.turn_cancel.lock().unwrap() = None;
    outcome
}

/// 子代理 turn（同构 未公开的设计文档 §6.3）：与主 loop 同一套代码路径，配置差异经 LoopBodyOptions：
/// ① 工具表裁剪（只读 + skill；无 task——深度=1 不变量）
/// ② system prompt：手册只替换 agent:identity 段的身份句；AGENTS.md/skills/memory 段
///    由定义 context.params 的装配开关决定（2026-11-25 起——此前手册整体覆盖 system）
/// ③ 无审批挂起直通只读（guard 仍走——审计不变量；Prompt/Deny 按 is_error 回喂）
/// ④ 子代理会话无 session/submit——user entry 与 turnStart 由本 loop 自落
pub async fn run_turn_subagent(
    state: Arc<State>,
    session: SessionMeta,
    user_text: String,
    turn_id: String,
    definition: crate::core::agent_registry::AgentDefinition,
    cancel: CancellationToken,
) -> TurnOutcome {
    // M1 定义驱动：手册（persona）/白名单（tools.allow）/审批（never）/
    // loop 参数全部来自 AgentDefinition——system_override/subagent_mode 两特例分支消亡
    let allow = definition.allow_slice().to_vec();
    let schema = build_turn_schema(&state, &allow, true).await;
    let mut outcome = run_turn_loop_body(
        &state,
        &session,
        turn_id.clone(),
        &cancel,
        LoopBodyOptions {
            schema,
            definition,
            allow_approval: false,
            subagent_mode: true,
            user_text: Some(user_text),
            // 子代理 turn 的点记到主会话域（§2.2：同 dispatch 路径 blob 照做，
            // 域经 parent 覆盖——回滚 UI 单入口）
            cp_session_id: session.parent_id.clone(),
        },
    )
    .await;
    // 子代理 turn 终态自落 turnEnd（主 turn 由 relay 驱动经 session/turn/end 关账）
    ledger_client::append(&state, &session.session_id, &[], &[
        json!({"op":"turnEnd","turnId":turn_id,"stopReason":outcome.stop_reason,"subagent":true,"ts":now_ms()}),
    ]).await.ok();
    // 契约收敛：只保留五个 usage 数值字段（input/output + cache 两字段——前端
    // 上下文实耗显示与 onTurnCompleted 透传用），其余 llm 侧附加字段剥除
    outcome.usage = json!({"inputTokens": outcome.usage["inputTokens"], "outputTokens": outcome.usage["outputTokens"],
        "cacheReadTokens": outcome.usage["cacheReadTokens"], "cacheCreationTokens": outcome.usage["cacheCreationTokens"]});
    outcome
}

/// turn 级 checkpoint 预分配上下文（批1 §2.2）：turn 首个 mutating 派发前
/// 定 seq——mutating 工具入轨即可附 checkpointId；清单文件名即定
struct CheckpointCtx {
    seq: u64,
    checkpoint_id: String,
}

/// drain steer：插话作为追加 user 消息段打进当前 turn（§3.4）——账本 [steer] 行
/// + 时间线 user 条目（终审 Important#1 修复：此前只落账本，实时不可见且重开
/// 也不可见——旧模型经 getEntries 重建可见 = 回归）。payload 镜像 session/submit
/// 的 user 条目形状（status+content.text），content.source=steer 标注来源；
/// 不变量①：账本 append 成功后才登记时间线（append 失败不登记，快照收敛）。
async fn drain_steer(state: &Arc<State>, sid: &str, turn_id: &str, handle: &Arc<SessionHandle>) {
    let steered = handle.inbox.lock().unwrap().drain_steer();
    if steered.is_empty() {
        return;
    }
    let mut msgs = Vec::new();
    let mut traces = Vec::new();
    for text in &steered {
        msgs.push(MessageLine::User {
            ts: chrono::Utc::now().timestamp(),
            text: format!("[steer] {text}"),
            turn_id: Some(turn_id.to_string()),
        });
        traces.push(json!({"op":"steer","turnId":turn_id,"ts":now_ms()}));
    }
    if let Err(e) = ledger_client::append(state, sid, &msgs, &traces).await {
        tracing::warn!("steer 账本入轨失败（{turn_id}）: {e}");
        return;
    }
    for text in &steered {
        if let Err(e) = timeline_client::completed(
            state,
            sid,
            Some(turn_id),
            "user",
            json!({
                "status": "completed", "content": { "text": text, "source": "steer" },
            }),
        )
        .await
        {
            tracing::warn!("timeline steer user 条目登记失败（{turn_id}）: {e}");
        }
    }
}

/// turn 共享循环体：drain → context.build → llm 流 → tool 调度 → Stop 入轨
/// （options 参数化差异点：工具表快照/system 源/审批行为/subagent 标注）
async fn run_turn_loop_body(
    state: &Arc<State>,
    session: &SessionMeta,
    turn_id: String,
    cancel: &CancellationToken,
    options: LoopBodyOptions,
) -> TurnOutcome {
    // kind:plugin 守卫（M4 波次二）：程序式 agent 的执行体在贡献者插件内
    //（自带循环），water-agent 无定义可驱动——会话绑定/直跑此循环一律拒绝；
    // 正确调用面 = task 派生 / agent/invoke（run_subagent 委托回调）
    if options.definition.kind == "plugin" {
        tracing::warn!(
            "kind:plugin '{}' 不支持会话绑定（程序式 agent 经 task 派生或 agent/invoke 调用——执行体在贡献者插件内）",
            options.definition.name);
        return TurnOutcome {
            stop_reason: "error".into(),
            usage: serde_json::json!({}),
            needs_input: None,
        };
    }
    let root = session.root_path.clone();
    let sid = session.session_id.clone();
    let handle = state
        .sessions
        .entry(sid.clone())
        .or_insert_with(|| Arc::new(SessionHandle::new(session.posture)))
        .clone();
    let schema = options.schema; // 工具表快照；active_turn 标记须覆盖整个共享循环。
    *handle.active_turn.lock().unwrap() = Some(turn_id.clone());
    let allow_approval = options.allow_approval;
    let subagent_mode = options.subagent_mode;
    // 身份段头部（2026-11-25）：本 turn 的定义手册写入会话句柄——context 组装
    // agent:identity 段时经 contextSection/render 按会话取回。persona 只替换身份句，
    // 目录/环境/规则行与其后各段（装配开关决定）照常进入 system；须先于首次
    // context/build 写入
    *handle.identity.write().unwrap() = Some(crate::core::identity::IdentityPrompt {
        persona: options.definition.persona.clone(),
        spawned: subagent_mode,
    });
    let mut cumulative_usage = json!({"inputTokens": 0, "outputTokens": 0, "cacheReadTokens": 0, "cacheCreationTokens": 0});
    let mut oscillation = crate::core::breaker::OscillationDetector::new(
        options.definition.loop_.oscillation as usize,
    );
    let mut file_ops: Vec<String> = Vec::new(); // 本 turn 已变更文件（WorldState 注入用）
                                                // 批1 per-turn checkpoint（§2.2）：写前 blob 前态 + bash 轨迹聚合，turn 末
                                                // 建点；域会话 = 子代理传主会话 id（回滚 UI 单入口），主 turn 即自会话。
                                                // 无目录会话（root 空）不进 checkpoint 域
    let cp_sid = options.cp_session_id.clone().unwrap_or_else(|| sid.clone());
    let mut touches = checkpoint::TurnTouches::default();
    let mut cp_ctx: Option<CheckpointCtx> = None;

    // 子代理：user 消息 + turnStart 自落（主 turn 已由 session/submit 落）
    if let Some(text) = &options.user_text {
        ledger_client::append(state, &sid, &[
            MessageLine::User { ts: chrono::Utc::now().timestamp(), text: text.clone(), turn_id: Some(turn_id.clone()) },
        ], &[
            json!({"op":"turnStart","turnId":turn_id,"subagent":options.subagent_mode,"ts":now_ms()}),
        ]).await.ok();
    }

    let mut outcome = TurnOutcome {
        stop_reason: "end_turn".into(),
        usage: cumulative_usage.clone(),
        needs_input: None,
    };
    let mut exhausted = true; // 外循环未被 break 而耗尽 → max_turns 硬熔断（不变量③）

    // 模型限额（每 turn 解析一次，配置页改动下一 turn 生效）：模型登记表
    // contextWindow/maxOutputTokens 优先；未配/RPC 失败回落 agent-config 全局
    // contextWindow（默认 200K），maxOutputTokens None 则不设 maxTokens（adapter 兜底）
    let model_limits = crate::core::model_limits::resolve(state, &session.model).await;
    let context_window = model_limits
        .context_window
        .map(|v| v as usize)
        .unwrap_or_else(|| state.context_window());

    // M2（context 分册 §3.2）：memory/skills 内容中转退役——清单与索引改经
    // context 注册段 render 回调拉取（#water-context 从 #water-skills/#water-memory
    // 拉），agent 不再逐 turn 调 skills/catalog 与 memory/recall（memoize 随之消亡）
    // 批0（§3a）：RequestTooLarge（-32087）自愈——重试上限 2、窗口逐次 ×0.5（0.5→0.25）
    // 触发更激进压缩，Truncate 为确定性终态兜底；重试上限即熔断，无需独立断路器
    let mut heal_attempts: u32 = 0;
    let mut heal_scale: f64 = 1.0;
    // 瞬态错误有界重试（2026-11-02）：网络抖动/429/超时/流中断不再一击必杀整轮——
    // 消费 water-llm 的 retryable 位（P1 failover 钩子落地）。预算按连续失败计，
    // 收到 Final 即重置；退避可被 cancel 打断
    let mut retry = crate::core::retry::TransientRetryPolicy::new();

    // 环境级/机制级失败 → diagnose 修复诊断子代理（2026-10-14 死锁复盘）：
    // 每 turn 至多一次（防抖：重复失败不重复派发，报告已含失败清单）
    let mut diagnose_fired = false;

    // D12 turn 级缓存：视觉模型解析结果 + 图片转述文本（同一 turn 内不重复
    // RPC——vision 位本身随上方 model_limits 的 model/info 每 turn 一次解析）
    let mut vision_ctx = crate::core::vision::VisionTurnCtx::default();

    // M1 定义驱动：loop 上界来自 definition.loop（出厂等价值 50）
    // while 形态：瞬态重试同轮重入（continue 不计轮），heal 与正常推进显式 round += 1——
    // 网络抖动不消耗 max_turns 预算；首轮一次性动作（capabilityPin/交接信封）改用标志位
    // 防同轮重入重复落账
    let max_turns = options.definition.loop_.max_turns;
    let mut round: u32 = 0;
    let mut capability_pinned = false;
    let mut handoff_injected = false;
    while round < max_turns {
        if cancel.is_cancelled() {
            outcome.stop_reason = "user_cancel".into();
            exhausted = false;
            break;
        }

        // drain steer：插话作为追加 user 消息段打进当前 turn（§3.4；子代理无 inbox 写入方，循环天然空转）
        drain_steer(state, &sid, &turn_id, &handle).await;
        // 后台 bash 完成事件：恰在下一次 context.build/llm sampling 前注入一次。
        // 独立系统事件消息 + bashJobInjected 轨，不伪造第二个原 ToolResult。
        crate::core::background_jobs::inject_before_sampling(state, &sid, &turn_id, &handle).await;

        // 80% 软交接：恰达阈值轮注入交接信封（§3.5）；标志位防同轮重试重入重复注入
        if !handoff_injected && crate::core::breaker::should_inject_handoff(round, max_turns) {
            handoff_injected = true;
            ledger_client::append(
                state,
                &sid,
                &[MessageLine::User {
                    ts: chrono::Utc::now().timestamp(),
                    text: crate::core::breaker::handoff_envelope(round, max_turns),
                    turn_id: Some(turn_id.clone()),
                }],
                &[],
            )
            .await
            .ok();
        }

        // 2026-09-22 决议（未公开的设计文档 §1.6 修订二）：workspace-tree 首 turn 注入移除——
        // 实测主检出树被未跟踪垃圾目录撑爆（LIFO DFS 反向深潜 + 无 git 过滤 +
        // 字母序 take(400) 三重偏差，渲染仅含 _test-artifacts/tmp），且 A/B 定位任务
        // 持平证明模型靠 glob/grep 不依赖树；仓库导览由 AGENTS.md 人工承担。
        // context/genRepoMap RPC 留驻 water-context（休眠，未来 git 感知重做的入口）。

        // context.build（SP3：经 #water-context 句柄式——组装/预算/双压缩/repomap 迁出；
        // M2：memory/skills 内容段改经 context 注册段 render 回调（agent 零内容中转），
        // worldState 素材仍为 turn 内 file_ops）
        let (system, messages, built_stats) = match crate::core::context_client::build(
            state,
            &sid,
            &root,
            &session.model,
            (context_window as f64 * heal_scale) as usize,
            context_window,
            model_limits.max_output_tokens,
            !options.subagent_mode,
            &file_ops,
            serde_json::to_value(&schema.definitions).unwrap_or(serde_json::json!([])),
            &turn_id,
            &options.definition,
        )
        .await
        {
            Ok(r) => r,
            Err(e) => {
                outcome.stop_reason = "error".into();
                exhausted = false;
                emit_error_item(
                    state,
                    session,
                    &turn_id,
                    -32096,
                    &format!("context/build 失败: {e}"),
                    false,
                )
                .await;
                break;
            }
        };

        // 批2（内部计划 §5）：逐 build digest 落执行轨——审计每次调用的
        // 上下文构成（消费账本范围/老化边界/分段 token/是否压缩）。时间线 legacy
        // 投影 op 白名单不含 build → 静默忽略零 UI 影响；前端 usage 卡展开直拉
        // trace 轨消费。每次采样各落一行（含瞬态重试重入——重入投影可能不同）
        ledger_client::append(
            state,
            &sid,
            &[],
            &[build_digest_row(&turn_id, &built_stats, now_ms() as u64)],
        )
        .await
        .ok();
        // capabilityPin 落账本（决策 13 三元组：agent 版本+context 策略版本+registryVersion）
        // ——每 turn 一次（标志位：首轮瞬态重试重入不重复落）
        if !capability_pinned {
            capability_pinned = true;
            let reg_ver = schema.registry_version;
            ledger_client::append(
                state,
                &sid,
                &[],
                &[json!({"op":"capabilityPin","turnId":turn_id,
                       "pin":capability_pin(&built_stats.strategy_version, reg_ver),
                       "agentVersion":AGENT_VERSION,"strategyVersion":built_stats.strategy_version,
                       "registryVersion":reg_ver,"ts":now_ms()})],
            )
            .await
            .ok();
        }
        if built_stats.compacted {
            ledger_client::append(
                state,
                &sid,
                &[],
                &[json!({
                    "op":"compaction","turnId":turn_id,
                    "tokensBefore":built_stats.history_tokens_before,
                    "tokensAfter":built_stats.history_tokens_after,
                    "droppedMessages":built_stats.dropped_messages,
                    "compactor":built_stats.compactor,
                    "hasSummary":built_stats.summary.is_some(),
                    "error":built_stats.compaction_error,
                    "boundaryTs":built_stats.boundary_ts,
                    "summary":built_stats.summary,"ts":now_ms(),
                })],
            )
            .await
            .ok();
            emit_compaction_item(state, session, &turn_id, &built_stats).await;
        }
        let messages = messages;
        // D12 预判 + 降级（设计 §2.3）：vision 位随 model_limits 的同一次
        // llm/model/info 每 turn 解析一次；模型无视觉能力而上下文含图 →
        // 视觉转述/占位降级。只改本轮发出的 messages——账本保持原始 images
        //（后续换 vision 模型的 turn 仍可用原图）；转述/视觉模型解析 turn 内缓存
        let messages = crate::core::vision::adapt_for_vision(
            state,
            session,
            &turn_id,
            messages,
            model_limits.vision,
            &mut vision_ctx,
        )
        .await;
        // system 为 context 产出原值（persona 已在 agent:identity 段内生效，
        // 2026-11-25 起不再整体覆盖；未决写安全段由 context 追加在 system 末尾）。

        // 方案 C'（内部计划 §2）：投影存档转发——此处 system/messages 即
        // 发进 llm/chat 的终值（vision 降级之后），session 落投影轨
        // 供历史逐调用追溯（usage 卡「查看上下文/对比」消费）。best-effort：失败
        // 仅告警不阻塞 turn；同 buildId 重复写入 session 侧幂等跳过
        if let Err(e) = ledger_client::save_projection(
            state,
            &sid,
            &built_stats.build_id,
            &turn_id,
            &system,
            &messages,
        )
        .await
        {
            tracing::warn!("投影存档转发失败（{}/{}）：{e}", sid, built_stats.build_id);
        }

        let stream_id = uuid::Uuid::new_v4().to_string();
        let (stream_tx, mut stream_rx) = tokio::sync::mpsc::channel::<LlmStreamEvent>(512);
        state.llm_streams.insert(stream_id.clone(), stream_tx);
        // 批0（§3a 缓存两步）：promptCache 模式枚举 auto|explicit|off——
        // auto=顶层 cache_control（automatic caching，断点自动打最后可缓存 block 并随
        // 对话前移，append-only 消息轨是理想场景）经 anthropic adapter 逃生舱透传；
        // explicit=cacheMode 标记（adapter 据此布显式断点三层：tools 末/system 末/
        // 倒数第二条消息）；off=零缓存标记（网关不兼容退路）。
        // OpenAI 系自动缓存不识别该字段无副作用；旧 bool 配置兼容映射 auto/off。
        let extra = cache_extra(state.prompt_cache_mode());
        let mut chat_req = ChatRequest {
            stream_id: stream_id.clone(),
            model: session.model.clone(),
            system: Some(system),
            messages,
            tools: schema.definitions.clone(),
            // 模型登记 maxOutputTokens 显式下发（预算 output_reserve 与此一致；
            // None 时不设——anthropic adapter 必填项兜底 8192）
            params: ChatParams {
                max_tokens: model_limits.max_output_tokens,
                ..Default::default()
            },
            caller: "#water-agent".into(),
            session_ref: Some(sid.clone()),
            kind: ChatKind::Main,
            extra,
        };
        let ack =
            crate::core::vision::chat_with_vision_fallback(state, session, &turn_id, &mut chat_req)
                .await;
        if let Err(e) = ack {
            state.llm_streams.remove(&stream_id);
            outcome.stop_reason = "error".into();
            exhausted = false;
            emit_error_item(
                state,
                session,
                &turn_id,
                -32096,
                &format!("llm/chat 调用失败: {e}"),
                false,
            )
            .await;
            break;
        }

        // M2 single-shot：一次调用取果——无工具分发直接 end_turn（title/risk 类辅助）
        if options.definition.loop_.mode == "single-shot" {
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => {
                        outcome.stop_reason = "user_cancel".into();
                        exhausted = false;
                        break;
                    }
                    r = tokio::time::timeout(
                        std::time::Duration::from_secs(SAMPLING_TIMEOUT_SECS), stream_rx.recv()) => {
                        match r {
                            Err(_) => {
                                outcome.stop_reason = "error".into();
                                break;
                            }
                            Ok(None) => {
                                outcome.stop_reason = "error".into();
                                break;
                            }
                            Ok(Some(crate::protocol::LlmStreamEvent::Final { stop_reason, .. })) => {
                                outcome.stop_reason = if stop_reason.is_empty() {
                                    "end_turn".into()
                                } else {
                                    stop_reason
                                };
                                break;
                            }
                            Ok(Some(crate::protocol::LlmStreamEvent::Error { .. })) => {
                                outcome.stop_reason = "error".into();
                                break;
                            }
                            Ok(Some(_)) => {} // Delta 跳过
                        }
                    }
                }
            }
            break; // single-shot 不进工具循环
        }

        // sampling 内循环：消费 StreamEvent
        let mut text_item = StreamTextItem::Pending;
        let mut thinking_item = StreamTextItem::Pending;
        let mut buckets = ToolUseBuckets::default();
        let mut tool_calls: Vec<ToolCall> = Vec::new();
        let mut final_message: Option<Message> = None;
        let mut stream_failed: Option<StreamFailure> = None;
        let mut heal_requested = false; // 批0：RequestTooLarge 自愈标记（本轮内循环后 continue 重建）

        loop {
            let ev = tokio::select! {
                _ = cancel.cancelled() => { stream_failed = Some(StreamFailure::Cancelled); break; }
                r = tokio::time::timeout(std::time::Duration::from_secs(SAMPLING_TIMEOUT_SECS), stream_rx.recv()) => {
                    match r {
                        Ok(Some(ev)) => ev,
                        Ok(None) => {
                            stream_failed = Some(StreamFailure::Stalled { message: "llm 流通道意外关闭".into() });
                            break;
                        }
                        Err(_) => {
                            stream_failed = Some(StreamFailure::Stalled {
                                message: format!("llm 流超时（{SAMPLING_TIMEOUT_SECS}s 无事件）") });
                            break;
                        }
                    }
                }
            };
            match ev {
                LlmStreamEvent::Delta { event, .. } => {
                    let ty = event["type"].as_str().unwrap_or("");
                    match ty {
                        "textDelta" => {
                            let t = event["text"].as_str().unwrap_or("").to_string();
                            text_item.push(state, &sid, &turn_id, "text", &t).await;
                        }
                        "thinkingDelta" => {
                            let t = event["text"].as_str().unwrap_or("").to_string();
                            thinking_item
                                .push(state, &sid, &turn_id, "thinking", &t)
                                .await;
                        }
                        "toolUseStart" => {
                            buckets.on_start(
                                event["id"].as_str().unwrap_or(""),
                                event["name"].as_str().unwrap_or(""),
                            );
                        }
                        "toolUseDelta" => {
                            buckets.on_delta(
                                event["id"].as_str().unwrap_or(""),
                                event["argsJsonFragment"].as_str().unwrap_or(""),
                            );
                        }
                        "toolUseEnd" => {
                            let id = event["id"].as_str().unwrap_or("").to_string();
                            match buckets.on_end(&id) {
                                Ok(tc) => tool_calls.push(tc),
                                Err(e) => {
                                    // parse 失败 → _parse_error 占位 ToolResult 回喂
                                    ledger_client::append(
                                        state,
                                        &sid,
                                        &[MessageLine::ToolResult {
                                            ts: chrono::Utc::now().timestamp(),
                                            tool_use_id: id.clone(),
                                            content: format!(
                                                "_parse_error: {e}。请重新发出参数合法的工具调用。"
                                            ),
                                            images: Vec::new(),
                                            is_error: true,
                                            metadata: ToolResultMetadata {
                                                outcome: Some(tools::OUTCOME_FAILURE.into()),
                                                effect: Some(tools::EFFECT_UNKNOWN.into()),
                                                ..Default::default()
                                            },
                                        }],
                                        &[],
                                    )
                                    .await
                                    .ok();
                                }
                            }
                        }
                        "usageUpdate" => {
                            cumulative_usage["inputTokens"] = event["inputTokens"].clone();
                            cumulative_usage["outputTokens"] = event["outputTokens"].clone();
                        }
                        _ => {}
                    }
                }
                LlmStreamEvent::Final {
                    message,
                    usage,
                    stop_reason,
                } => {
                    cumulative_usage = usage.clone();
                    let msg: Option<Message> = serde_json::from_value(message.clone()).ok();
                    final_message = msg;
                    // text/thinking item 完结（先落盘后通知——不变量①）
                    if let Some(m) = &final_message {
                        ledger_client::append(state, &sid, &[
                            MessageLine::Assistant {
                                ts: chrono::Utc::now().timestamp(), turn_id: turn_id.clone(),
                                content: m.content.clone(),
                            },
                        ], &[
                            // 批0（§3a usage 锚点）：真实 usage 落 trace——
                            // water-context 门控读最近一条做 85% 提前压缩判定；
                            // cache 两字段一并落账（anthropic 协议 input 不含缓存，
                            // 上下文实耗 = input + cacheRead + cacheCreation）
                            json!({"op":"usage","turnId":turn_id,
                                   "inputTokens": cumulative_usage["inputTokens"].as_u64().unwrap_or(0),
                                   "outputTokens": cumulative_usage["outputTokens"].as_u64().unwrap_or(0),
                                   "cacheReadTokens": cumulative_usage["cacheReadTokens"].as_u64().unwrap_or(0),
                                   "cacheCreationTokens": cumulative_usage["cacheCreationTokens"].as_u64().unwrap_or(0),
                                   "ts": now_ms()}),
                        ]).await.ok();
                    }
                    // P1 门控混合口径实测回填：全量上下文（input+cacheRead+
                    // cacheCreation，anthropic 协议 input 不含缓存）+ 模型名
                    // → #water-context pending 快照转锚（压缩轮/模型切换由
                    // context 侧作废重建；失败静默——丢锚退化纯估算门控）
                    {
                        let total = cumulative_usage["inputTokens"].as_u64().unwrap_or(0)
                            + cumulative_usage["cacheReadTokens"].as_u64().unwrap_or(0)
                            + cumulative_usage["cacheCreationTokens"]
                                .as_u64()
                                .unwrap_or(0);
                        if total > 0 {
                            let _ = crate::rpc::call_plugin_rpc(
                                state,
                                "#water-context",
                                "context/observeUsage",
                                json!({
                                    "sessionId": sid, "model": session.model,
                                    "inputTokens": total }),
                                5,
                            )
                            .await;
                        }
                    }
                    text_item.finish(state, &sid, "completed").await;
                    thinking_item.finish(state, &sid, "completed").await;
                    if stop_reason == "maxTokens" {
                        // 输出截断：作为普通轮继续（LLM 下轮续写）
                        tracing::info!("turn {} hit maxTokens, continue", turn_id);
                    }
                    break;
                }
                LlmStreamEvent::Error {
                    code,
                    message,
                    retryable,
                    retry_after_ms,
                } => {
                    // 批0（§3a）：请求超窗自愈——不失败 turn，缩窗重建（更激进压缩）后重发；
                    // 请求在生成前被拒、无部分 tool_use 需回喂。上限 2 次后走常规错误路径
                    if code == -32087 && heal_attempts < 2 {
                        heal_attempts += 1;
                        heal_scale *= 0.5;
                        tracing::warn!("turn {turn_id} 请求超窗（-32087），自愈重试 {heal_attempts}/2（窗口 ×{heal_scale}）");
                        heal_requested = true;
                        break;
                    }
                    // 其余错误交内循环后统一裁决：瞬态且有预算 → 重试；否则 §3.3 回喂 + error item
                    stream_failed = Some(StreamFailure::LlmError {
                        code,
                        message,
                        retryable,
                        retry_after_ms,
                    });
                    break;
                }
            }
        }

        if heal_requested {
            round += 1; // heal 维持原计轮语义（上限 2 次自带熔断）
            continue; // 批0：缩窗重建重试（usage 锚点/估算门控在更小预算下必然触发压缩）
        }

        if let Some(failure) = stream_failed {
            if matches!(failure, StreamFailure::Cancelled) {
                outcome.stop_reason = "user_cancel".into();
                exhausted = false;
                break;
            }
            // agent 自判停滞：本地入口仍在（handler 未 remove）→ 清除；water-llm 侧流可能
            // 仍活 → chatCancel 收口（best-effort），否则重发后双流并行白烧 token
            if matches!(failure, StreamFailure::Stalled { .. }) {
                state.llm_streams.remove(&stream_id);
                cancel_llm_stream(state, &stream_id).await;
            }
            let (code, message, retryable, retry_after_ms) = failure.parts();
            // 瞬态错误有界重试：本轮部分产物整段丢弃、不落账（孤儿 ToolResult 会让重发被
            // provider 拒绝）；悬空 text/thinking item 以 cancelled 收口（前端去光标、文本保留）；
            // 可取消退避后同轮重入——重建上下文重发（已执行工具结果在账本，模型可见）
            if let Some(delay) = retry.schedule(retryable, code, retry_after_ms) {
                let attempt = retry.attempts();
                tracing::warn!(
                    "turn {turn_id} llm 流瞬态失败（{code}: {message}），{}ms 后重试 {attempt}/{}",
                    delay.as_millis(),
                    crate::core::retry::MAX_ATTEMPTS
                );
                text_item.finish(state, &sid, "cancelled").await;
                thinking_item.finish(state, &sid, "cancelled").await;
                emit_retry_notice(state, session, &turn_id, attempt, code, &message, delay).await;
                let cancelled = tokio::select! {
                    _ = cancel.cancelled() => true,
                    _ = tokio::time::sleep(delay) => false,
                };
                if cancelled {
                    outcome.stop_reason = "user_cancel".into();
                    exhausted = false;
                    break;
                }
                continue; // 同轮重入（round 不变）
            }
            // 预算耗尽 / 不可重试：§3.3 未完成 tool_use is_error 回喂 + error item（retryable 如实）
            let interrupted = buckets.drain_interrupted();
            if !interrupted.is_empty() {
                let msgs: Vec<MessageLine> = interrupted
                    .into_iter()
                    .map(|(id, _)| MessageLine::ToolResult {
                        ts: chrono::Utc::now().timestamp(),
                        tool_use_id: id,
                        content: "llm 流中断，工具参数未完整接收。请重新调用该工具。".into(),
                        images: Vec::new(),
                        is_error: true,
                        metadata: ToolResultMetadata {
                            outcome: Some(tools::OUTCOME_FAILURE.into()),
                            effect: Some(tools::EFFECT_UNKNOWN.into()),
                            ..Default::default()
                        },
                    })
                    .collect();
                ledger_client::append(state, &sid, &msgs, &[]).await.ok();
            }
            // 悬空 item 收口（此前错误路径不收口→前端光标常亮；流超时路径连 error item 都不发）
            text_item.finish(state, &sid, "failed").await;
            thinking_item.finish(state, &sid, "failed").await;
            let attempts = retry.attempts();
            let final_msg = if attempts > 0 {
                format!("{message}（已自动重试 {attempts} 次仍失败）")
            } else {
                message
            };
            emit_error_item(state, session, &turn_id, code, &final_msg, retryable).await;
            outcome.stop_reason = "error".into();
            exhausted = false;
            break;
        }

        // 本轮成功收到 Final：连续失败计数归零（预算按连续失败计，长 turn 每轮各享）
        retry.reset();

        // end_turn：无工具调用 → turn 完成
        if tool_calls.is_empty() {
            outcome.stop_reason = "end_turn".into();
            outcome.usage = cumulative_usage.clone();
            exhausted = false;
            break;
        }

        // 工具调度（§4.3）：振荡检测统一 record → partition mutating/readonly →
        // mutating 串行（tools 写锁语义），readonly buffer_unordered(8) 并发 →
        // 消息轨按声明顺序统一入轨
        // 振荡检测：两组执行前按声明顺序统一 record，触发即熔断（不执行任何工具）
        let oscillated = tool_calls
            .iter()
            .any(|tc| oscillation.record(&tc.name, &tc.args.to_string()));
        if oscillated {
            outcome.stop_reason = "oscillation".into();
            exhausted = false;
            emit_error_item(
                state,
                session,
                &turn_id,
                -32099,
                "检测到振荡：连续 5 轮相同工具调用（参数一致），任务已熔断。请调整策略后重试。",
                false,
            )
            .await;
            break;
        }

        // 时间线条目调度前按声明顺序 start（B+ T2）；start 失败 → None（工具照常执行，
        // 仅该条目不进时间线——不旁路、不阻塞执行）
        let mut indexed: Vec<(usize, ToolCall, Option<TimelineItem>)> =
            Vec::with_capacity(tool_calls.len());
        for (idx, tc) in tool_calls.into_iter().enumerate() {
            let risk = *schema.risk_map.get(&tc.name).unwrap_or(&Risk::B);
            let started = match timeline_client::start(
                state,
                &sid,
                Some(&turn_id),
                "toolCall",
                json!({"status":"streaming","content":{
                    "toolUseId": tc.id, "tool": tc.name, "args": tc.args, "risk": risk,
                }}),
            )
            .await
            {
                Ok(item) => Some(item),
                Err(e) => {
                    tracing::warn!(
                        "timeline start(toolCall {}) 失败（条目停产，不旁路）: {}",
                        tc.name,
                        e
                    );
                    None
                }
            };
            indexed.push((idx, tc, started));
        }

        // partition：mutating / readonly（各组保持相对声明顺序）
        let (mutating, readonly): (Vec<_>, Vec<_>) = indexed
            .into_iter()
            .partition(|(_, tc, _)| tools::is_mutating(&tc.name));

        let mut done: Vec<(usize, ToolCall, Option<TimelineItem>, OneToolResult)> = Vec::new();

        // mutating 组：顺序执行（tools 写锁语义不变；批1 起 checkpoint 是 agent
        // 侧穿行阶段——写前 blob + turn 末建点，链内 per-call 点已退役）
        let mut cancel_hit = false;
        for (idx, tc, item) in mutating {
            if !root.is_empty() {
                // seq 预分配（§2.2）：turn 首个 mutating 派发前定号——工具入轨
                // 即可附 checkpointId（tools 侧 per-call 点退役后载荷恒空，
                // agent 侧入轨附为本来源）
                if cp_ctx.is_none() {
                    let seq =
                        checkpoint::next_seq(std::path::Path::new(&root), &state.data_dir, &cp_sid)
                            .await;
                    cp_ctx = Some(CheckpointCtx {
                        seq,
                        checkpoint_id: format!("{}/{}", cp_sid, seq),
                    });
                }
                // 写前 blob（§2.1 blob 层）：write/edit 取 args.path 现内容入
                // 影子 ODB 一次（每文件基线=首次写前 blob；重复触碰不覆盖前态）；
                // 失败/超限降级 skipped——告警不拦截（§1.8）；bash 不 blob
                // （盲写不做文件快照，命令轨迹记入点清单）
                if matches!(tc.name.as_str(), "write" | "edit") {
                    if let Some(p) = tc.args["path"].as_str().filter(|s| !s.is_empty()) {
                        // 去重键与清单存储同归一（rel_path）：同一文件混用绝对/
                        // 相对路径只记首个前态基线
                        let rel = checkpoint::rel_path(std::path::Path::new(&root), p);
                        if !touches.already_touched(&rel) {
                            match checkpoint::blob_file(
                                std::path::Path::new(&root),
                                &state.data_dir,
                                p,
                            )
                            .await
                            {
                                checkpoint::BlobOutcome::Saved(rec) => touches.files.push(rec),
                                checkpoint::BlobOutcome::Skipped(rec) => {
                                    tracing::warn!(
                                        "checkpoint blob 跳过（{}）: {}",
                                        rec.path,
                                        rec.reason
                                    );
                                    touches.skipped.push(rec);
                                }
                            }
                        }
                    }
                }
            }
            let mut result = dispatch_tool(
                state,
                session,
                &turn_id,
                &tc,
                cancel,
                &schema,
                allow_approval,
                subagent_mode,
            )
            .await;
            if !result.output.is_error {
                record_file_op(&mut file_ops, &tc.name, &tc.args, &root);
            }
            if !root.is_empty() {
                // bash 命令轨迹（§1.4）：结果返回后记 command+isOk 供回溯分析
                if tc.name == "bash" {
                    if let Some(cmd) = tc.args["command"].as_str().filter(|s| !s.is_empty()) {
                        touches.bash_commands.push(checkpoint::BashTrace {
                            command: cmd.to_string(),
                            is_ok: !result.output.is_error,
                        });
                    }
                }
                // mutating 工具入轨附带 checkpointId（前端 ToolCard/TimelineItem
                // v-if 消费，缺失即不显示——天然兼容）
                if let Some(cp) = &cp_ctx {
                    result.checkpoint_id = Some(cp.checkpoint_id.clone());
                }
            }
            done.push((idx, tc, item, result));
            if cancel.is_cancelled() {
                cancel_hit = true;
                break;
            }
        }

        // readonly 组：buffer_unordered(8) 并发（tools/call 异步天然并发；guard 仍在 tools 链内）
        if !cancel_hit && !readonly.is_empty() {
            use futures::stream::{self, StreamExt};
            let schema_ref = &schema; // 引用 Copy——async move 闭包按引用捕获快照
            let ro_results: Vec<(usize, ToolCall, Option<TimelineItem>, OneToolResult)> =
                stream::iter(readonly.into_iter().map(|(idx, tc, item)| {
                    let turn_id = &turn_id;
                    async move {
                        let r = dispatch_tool(
                            state,
                            session,
                            turn_id,
                            &tc,
                            cancel,
                            schema_ref,
                            allow_approval,
                            subagent_mode,
                        )
                        .await;
                        (idx, tc, item, r)
                    }
                }))
                .buffer_unordered(READONLY_CONCURRENCY)
                .collect()
                .await;
            done.extend(ro_results);
        }

        // 统一入轨（按声明顺序交错合并回；先落盘后通知——不变量①）
        done.sort_by_key(|(idx, ..)| *idx);
        // 先收集环境级/机制级失败（done 在入轨循环中被消费）
        let env_failures: Vec<(String, String)> = done
            .iter()
            .filter(|(_, _, _, r)| {
                matches!(
                    r.output.error_class.as_deref(),
                    Some("environment") | Some("mechanism")
                )
            })
            .map(|(_, tc, _, r)| {
                (
                    tc.name.clone(),
                    format!(
                        "{}｜{}",
                        r.output.summary,
                        r.output.content.chars().take(400).collect::<String>()
                    ),
                )
            })
            .collect();
        // 让渡信号（内部计划 §5.2 步骤 4）：本轮有工具结果携带 yield.needsInput
        // ——本轮全部结果照常入轨（toolUse/toolResult 配对合法，模型语料完整）后不再
        // 发起下一次 sampling，本 turn 以 needs_input 收敛。done 在入轨循环中被消费，
        // 先于此取出（同轮多个让渡取声明序首个）
        let yielded = yielded_needs_input(done.iter().map(|(_, _, _, r)| r));
        for (_, tc, mut item, result) in done {
            emit_tool_result(state, session, &turn_id, &tc, &mut item, &result).await;
        }
        // 环境级/机制级失败 → 派 diagnose 修复诊断子代理（主代理专属：子代理
        // 深度=1 双保险 + 无人审批上下文；每 turn 一次防抖；产出落轨注入下一轮）
        if !env_failures.is_empty() && !subagent_mode && !diagnose_fired && !cancel.is_cancelled() {
            diagnose_fired = true;
            spawn_diagnose_and_inject(state, session, &turn_id, &env_failures, cancel).await;
        }
        if cancel.is_cancelled() {
            outcome.stop_reason = "user_cancel".into();
        }
        if outcome.stop_reason == "user_cancel" || outcome.stop_reason == "oscillation" {
            exhausted = false;
            break;
        }
        // 让渡收敛：用户取消已优先于上方处理（终态仍是 user_cancel，不把已收回的
        // 任务报成待确认）；仅子代理 turn 生效（见 yield_converges）
        if let Some(need) = yield_converges(subagent_mode, yielded) {
            outcome.stop_reason = "needs_input".into();
            outcome.needs_input = Some(need);
            outcome.usage = cumulative_usage.clone();
            exhausted = false;
            break;
        }
        outcome.usage = cumulative_usage.clone();
        round += 1; // 正常推进（工具已调度，下一轮）
    }

    // turn 末建点（§2.1 点层，各 break 路径收敛于此）：touches 非空才建——
    // 把本 turn 触碰清单 + 前态 blob 引用 + bash 轨迹写成一个清单 JSON。
    // 失败告警不拦截（不影响 turn 终态——§1.8 可用性第一）；save_point 内部
    // spawn_blocking + per-root 互斥，量级 O(触碰文件) 与工作区规模无关
    if !touches.is_empty() {
        if let Some(cp) = &cp_ctx {
            if let Err(e) = checkpoint::save_point(
                std::path::Path::new(&root),
                &state.data_dir,
                &cp_sid,
                cp.seq,
                &turn_id,
                std::mem::take(&mut touches),
            )
            .await
            {
                tracing::warn!("turn 末建点失败（{turn_id}）: {e}");
            }
        }
    }

    // max_turns 硬熔断（不变量③）：外循环耗尽（最后一轮仍在调工具）→ max_turns
    if exhausted {
        outcome.stop_reason = "max_turns".into();
        outcome.usage = cumulative_usage.clone();
    }
    // turnEnd 终态条目不在此落——主 turn 由 relay 驱动经 session/turn/end|session/relay
    // 关账（D1：session 忙碌态从账本派生）；子代理在 run_turn_subagent 尾部落。
    // 只清自己的 active_turn，防御异常接力重叠，不误清后续 turn。
    if handle.active_turn.lock().unwrap().as_deref() == Some(turn_id.as_str()) {
        *handle.active_turn.lock().unwrap() = None;
    }
    outcome
}

/// onToolCompleted 载荷附图解析（usecomputer 未公开的设计文档 §2.3）：images 与 #water-tools
/// ToolOutput 镜像同位（payload.result.images），顶层兼容位兜底。逐条容忍解析
///（畸形条目跳过）——权威装载校验（mediaType 白名单/文件存在/≤4 张）在
/// water-tools 出口，本侧不重复。
fn parse_result_images(payload: &Value) -> Vec<ImageRef> {
    payload["result"]["images"]
        .as_array()
        .or_else(|| payload["images"].as_array())
        .map(|a| {
            a.iter()
                .filter_map(|v| serde_json::from_value::<ImageRef>(v.clone()).ok())
                .collect()
        })
        .unwrap_or_default()
}

/// water-tools 与 agent/session/context 统一使用 {mode,reason,retryAfterMs?}。
/// 旧字符串由 RetryPolicy 的兼容反序列化读取；缺失时按 outcome 补默认值。
fn normalize_retry_policy(value: &Value, outcome: &str, effect: &str) -> RetryPolicy {
    let mut policy =
        serde_json::from_value::<RetryPolicy>(value.clone()).unwrap_or_else(|_| match outcome {
            tools::OUTCOME_SUCCESS => RetryPolicy::task("success"),
            tools::OUTCOME_UNKNOWN => RetryPolicy::reconcile(if effect == tools::EFFECT_WRITE {
                "mutatingOutcomeUnknown"
            } else {
                "outcomeUnknown"
            }),
            _ => RetryPolicy::task("toolFailure"),
        });
    if outcome == tools::OUTCOME_UNKNOWN {
        policy.mode = RetryMode::ReconcileRequired;
        if policy.reason.trim().is_empty() {
            policy.reason = if effect == tools::EFFECT_WRITE {
                "mutatingOutcomeUnknown".into()
            } else {
                "outcomeUnknown".into()
            };
        }
    }
    policy
}

fn rpc_error_code(error: &str) -> Option<i64> {
    let token = error
        .trim()
        .split_whitespace()
        .next()?
        .trim_end_matches(':');
    token.strip_prefix('-')?.parse::<i64>().ok()
}

/// 规范化 JSON 参数用于未决写重放指纹：对象键递归排序、数组顺序保留。
/// 仅识别相同规范 JSON，不宣称识别路径别名等所有语义等价变体。
fn canonical_args(args: &Value) -> String {
    fn normalize(v: &Value) -> Value {
        match v {
            Value::Object(map) => {
                let mut keys: Vec<_> = map.keys().collect();
                keys.sort();
                let mut out = serde_json::Map::new();
                for key in keys {
                    out.insert(key.clone(), normalize(&map[key]));
                }
                Value::Object(out)
            }
            Value::Array(items) => Value::Array(items.iter().map(normalize).collect()),
            _ => v.clone(),
        }
    }
    serde_json::to_string(&normalize(args)).unwrap_or_else(|_| "null".into())
}

struct PendingWriteGuard {
    state: Arc<State>,
    key: String,
    tool_use_id: String,
    clear_on_drop: bool,
}

impl PendingWriteGuard {
    fn keep_pending(mut self) {
        self.clear_on_drop = false;
    }
}

impl Drop for PendingWriteGuard {
    fn drop(&mut self) {
        if self.clear_on_drop {
            self.state.clear_pending_write(&self.key, &self.tool_use_id);
        }
    }
}

fn begin_write_guard(
    state: &Arc<State>,
    session: &SessionMeta,
    turn_id: &str,
    tc: &ToolCall,
    call_id: &str,
    schema: &TurnSchema,
    risk: Risk,
) -> Result<Option<PendingWriteGuard>, OneToolResult> {
    if !schema.is_write(&tc.name) {
        return Ok(None); // 只读工具不需要重放闸
    }
    let canonical = canonical_args(&tc.args);
    let key = serde_json::to_string(&json!([session.session_id, tc.name, canonical]))
        .unwrap_or_else(|_| format!("{}:{}:{}", session.session_id, tc.name, canonical));
    let effect = schema.effect_for(&tc.name);
    match state.pending_writes.entry(key.clone()) {
        dashmap::mapref::entry::Entry::Occupied(existing) => {
            let pending = existing.get();
            return Err(OneToolResult::from_output(ToolOutput::outcome_unknown(
                format!(
                    "已硬拦相同写调用重放：原调用仍未决（toolUseId={}，callId={}）。请先对账原调用；确认需要重放后，由用户调用 agent/resolveOutcome{{sessionId,toolUseId}} 显式解除，禁止直接重试。",
                    pending.tool_use_id, pending.call_id,
                ),
                effect,
            )).with_risk(risk));
        }
        dashmap::mapref::entry::Entry::Vacant(slot) => {
            slot.insert(crate::tools::PendingWrite {
                session_id: session.session_id.clone(),
                turn_id: turn_id.into(),
                tool_use_id: tc.id.clone(),
                call_id: call_id.into(),
                tool: tc.name.clone(),
                canonical_args: canonical,
            });
        }
    }
    Ok(Some(PendingWriteGuard {
        state: state.clone(),
        key,
        tool_use_id: tc.id.clone(),
        clear_on_drop: true,
    }))
}

fn finish_dispatch_result(
    result: OneToolResult,
    pending: &mut Option<PendingWriteGuard>,
) -> OneToolResult {
    if result.output.is_outcome_unknown() {
        if let Some(guard) = pending.take() {
            guard.keep_pending(); // 未决写指纹保留到 agent/resolveOutcome
        }
    }
    result
}

fn unknown_tool_result(message: impl Into<String>, effect: &str, risk: Risk) -> OneToolResult {
    OneToolResult::from_output(ToolOutput::outcome_unknown(message, effect)).with_risk(risk)
}

/// 单工具调度：所有工具经 #water-tools 异步执行。首投 ACK 传输失败不代表
/// 工具未接收；保留 callId 并立即 probeOnly，复用正常等待/退避收敛。
async fn dispatch_tool(
    state: &Arc<State>,
    session: &SessionMeta,
    turn_id: &str,
    tc: &ToolCall,
    cancel: &CancellationToken,
    schema: &TurnSchema,
    allow_approval: bool,
    subagent_mode: bool,
) -> OneToolResult {
    let risk = *schema.risk_map.get(&tc.name).unwrap_or(&Risk::B);
    let effect = schema.effect_for(&tc.name);

    // posture 即时生效：活读共享单元（turn 中 configure → 下一次调用用新值）；
    // 句柄缺失（理论不可达——主 turn/子代理 spawn 均先建句柄）回退 turn 快照
    let posture = state
        .sessions
        .get(&session.session_id)
        .map(|h| *h.posture.read().unwrap())
        .unwrap_or(session.posture);

    // callId 全局唯一：tool_use id 仅会话内唯一；拼会话维度。ACK 失败与 probe
    // 始终沿用同一 callId，绝不能通过重投执行来“对账”。
    let call_id = format!("wa-{}-{}", session.session_id, tc.id);
    let mut pending = match begin_write_guard(state, session, turn_id, tc, &call_id, schema, risk) {
        Ok(guard) => guard,
        Err(blocked) => return blocked,
    };

    let (tx, mut rx) = tokio::sync::oneshot::channel::<Value>();
    state.tool_calls.insert(call_id.clone(), tx);
    let ack = crate::rpc::call_plugin_rpc(
        state,
        "#water-tools",
        "tools/call",
        json!({
            "tool": tc.name, "args": tc.args,
            "posture": posture,
            "rootPath": session.root_path,
            "sessionId": session.session_id, "turnId": turn_id,
            "callId": call_id,
            "allowApproval": allow_approval,
            "model": session.model,
            "subagent": subagent_mode,
        }),
        15,
    )
    .await;
    let (ack, ack_transport_error) = match ack {
        Ok(v) => (Some(v), None),
        Err(e) => {
            if rpc_error_code(&e).is_some() {
                // 明确的应用层拒绝发生在执行前；不得制造假 unknown/pending。
                state.tool_calls.remove(&call_id);
                let permission = e.starts_with("-32003");
                let mut output = ToolOutput::err(format!(
                    "工具调用被明确拒绝（{e}）。请修正工具/参数或权限策略，不进行执行结果对账。"
                ))
                .with_effect(effect.clone());
                output.error_class = Some(
                    if permission {
                        "permissionDenied"
                    } else {
                        "invalidInput"
                    }
                    .into(),
                );
                output.retry_policy = if permission {
                    RetryPolicy {
                        mode: RetryMode::Forbid,
                        reason: "permissionDenied".into(),
                        retry_after_ms: None,
                    }
                } else {
                    RetryPolicy::task("callRejected")
                };
                return finish_dispatch_result(
                    OneToolResult::from_output(output).with_risk(risk),
                    &mut pending,
                );
            }
            tracing::warn!(
                "tools/call 首投 ACK 传输失败（callId={call_id}）：{e}；保留等待方并立即 probeOnly"
            );
            (None, Some(e))
        }
    };
    let _ = ack_transport_error; // 日志保留传输原因；调度只依据“ACK 未知”分支

    // 对账驱动等待：迟到完成通知优先；running 续等并退避；terminal 补投；
    // unknown/终态缺 result/通道关闭均为 outcomeUnknown + reconcileRequired。
    let mut max_secs = ack
        .as_ref()
        .and_then(|a| a["maxDurationSecs"].as_u64())
        .unwrap_or(MAX_DURATION_FALLBACK_SECS);
    if tc.name == "bash" {
        if let Some(declared) = tc.args["timeoutSecs"].as_u64() {
            max_secs = max_secs.max(declared);
        }
    }
    let mut window = first_reconcile_window(max_secs);
    let mut reconcile_misses = 0u32;
    let mut probe_now = ack.is_none();
    let resolved = 'wait: loop {
        let immediate_probe = probe_now;
        if !immediate_probe {
            tokio::select! {
                biased;
                r = &mut rx => break 'wait r,
                _ = cancel.cancelled() => {
                    let st = state.clone();
                    let cid = call_id.clone();
                    tokio::spawn(async move {
                        let _ = crate::rpc::call_plugin_rpc(&st, "#water-tools", "tools/cancel",
                            json!({ "callId": cid, "reason": "turn_cancelled" }), 10).await;
                    });
                    state.tool_calls.remove(&call_id);
                    let result = OneToolResult::from_output(
                        ToolOutput::err("操作已被用户取消。").with_effect(effect.clone()),
                    ).with_risk(risk);
                    return finish_dispatch_result(result, &mut pending);
                }
                _ = tokio::time::sleep(window) => {}
            }
        }
        probe_now = false;

        // probe 期间也监听完成回投，并置于 probe 响应之前：迟到完成永远优先。
        let probe = tokio::select! {
            biased;
            r = &mut rx => break 'wait r,
            _ = cancel.cancelled() => continue 'wait,
            r = crate::rpc::call_plugin_rpc(state, "#water-tools", "tools/call", json!({
                "tool": tc.name, "args": {}, "callId": call_id, "probeOnly": true,
            }), RECONCILE_RPC_TIMEOUT_SECS) => r,
        };
        // 响应到达与 match 之间也可能已有通知入队，再让一次优先权。
        if let Ok(payload) = rx.try_recv() {
            break 'wait Ok(payload);
        }
        match probe {
            Ok(v) if v["unknown"].as_bool() == Some(true) => {
                state.tool_calls.remove(&call_id);
                let result = unknown_tool_result(
                    "工具服务重启或调用记录丢失，实际执行结果未知。请先对账，不得据此直接重试；未决写调用须由用户通过 agent/resolveOutcome 显式解除后才可重放。",
                    &effect,
                    risk,
                );
                return finish_dispatch_result(result, &mut pending);
            }
            Ok(v) if is_terminal_status(v["status"].as_str().unwrap_or("")) => {
                match v.get("result").filter(|r| r.is_object()) {
                    Some(_) => {
                        state.tool_calls.remove(&call_id);
                        tracing::info!(
                            "工具完成通知迟到或丢失，对账补投自愈（callId={call_id}, status={}）",
                            v["status"].as_str().unwrap_or("")
                        );
                        break 'wait Ok(json!({
                            "callId": call_id,
                            "status": v["status"],
                            "result": v["result"],
                            "durationMs": v["durationMs"],
                            "approval": v["approval"],
                            "checkpointId": v["checkpointId"],
                        }));
                    }
                    None => {
                        state.tool_calls.remove(&call_id);
                        let result = unknown_tool_result(
                            "工具 provider 返回终态但缺少 result，实际执行结果未知。请先对账，不得直接重试。",
                            &effect,
                            risk,
                        );
                        return finish_dispatch_result(result, &mut pending);
                    }
                }
            }
            Ok(_) => {
                reconcile_misses = 0;
                // ACK 失败后的立即 probe 是额外首次探测；running 后先等待正常首窗，
                // 后续超窗再按原 ×2 退避，避免立即 probe 形成忙循环。
                if !immediate_probe {
                    window = next_reconcile_window(window);
                }
            }
            Err(e) => {
                reconcile_misses += 1;
                tracing::warn!("对账 RPC 不可达（{reconcile_misses}/{RECONCILE_MISS_LIMIT}）: {e}");
                if reconcile_misses >= RECONCILE_MISS_LIMIT {
                    state.tool_calls.remove(&call_id);
                    let result = unknown_tool_result(
                        "工具服务连续对账不可达，实际执行结果未知。请先检查 #water-tools 并对账，不得直接重试。",
                        &effect,
                        risk,
                    );
                    return finish_dispatch_result(result, &mut pending);
                }
                if !immediate_probe {
                    window = next_reconcile_window(window);
                }
            }
        }
    };
    let payload = match resolved {
        Ok(p) => p,
        Err(_) => {
            state.tool_calls.remove(&call_id);
            let result = unknown_tool_result(
                "工具执行等待通道关闭，实际执行结果未知。请先对账，不得直接重试。",
                &effect,
                risk,
            );
            return finish_dispatch_result(result, &mut pending);
        }
    };
    state.tool_calls.remove(&call_id);
    let Some(r) = payload.get("result").filter(|r| r.is_object()) else {
        let result = unknown_tool_result(
            "工具完成载荷缺少 result，实际执行结果未知。请先对账，不得直接重试。",
            &effect,
            risk,
        );
        return finish_dispatch_result(result, &mut pending);
    };
    let is_ok = r["isOk"].as_bool().unwrap_or(false);
    let outcome = r["outcome"]
        .as_str()
        .unwrap_or(if is_ok {
            tools::OUTCOME_SUCCESS
        } else {
            tools::OUTCOME_FAILURE
        })
        .to_string();
    let outcome_unknown = outcome == tools::OUTCOME_UNKNOWN
        || outcome == "unknown"
        || r["errorClass"].as_str() == Some(tools::ERROR_OUTCOME_UNKNOWN)
        || r["reconcileRequired"].as_bool() == Some(true);
    let outcome = if outcome_unknown {
        tools::OUTCOME_UNKNOWN.to_string()
    } else {
        outcome
    };
    let mut error_class = r["errorClass"].as_str().map(String::from);
    if outcome_unknown
        && (error_class.is_none() || error_class.as_deref() == Some(tools::ERROR_OUTCOME_UNKNOWN))
    {
        error_class = Some(tools::ERROR_TRANSPORT.into());
    }
    let result_effect = r["effect"]
        .as_str()
        .filter(|e| !e.is_empty())
        .unwrap_or(&effect)
        .to_string();
    let retry_policy = normalize_retry_policy(&r["retryPolicy"], &outcome, &result_effect);
    let output = ToolOutput {
        content: r["content"].as_str().unwrap_or("").to_string(),
        is_error: !is_ok || outcome_unknown,
        summary: r["summary"].as_str().unwrap_or("error").to_string(),
        truncated: r["truncated"].as_bool().unwrap_or(false),
        error_class,
        images: parse_result_images(&payload),
        outcome,
        retry_policy,
        effect: result_effect,
        reconcile_required: outcome_unknown,
        // 展示通道的结构化元数据（#water-tools 已按对象校验；此处再防一次坏形状）
        meta: r.get("meta").filter(|m| m.is_object()).cloned(),
        // 让渡信号（内部计划 §5.2）：result.yield.needsInput 对象——loop 据此
        // 在本轮结果入轨后以 needs_input 收敛；非对象忽略
        yld: r.get("yield").filter(|y| y.is_object()).cloned(),
    };
    let approval = payload.get("approval").filter(|v| v.is_object()).cloned();
    let checkpoint_id = payload["checkpointId"].as_str().map(String::from);
    finish_dispatch_result(
        OneToolResult {
            output,
            risk,
            approval,
            checkpoint_id,
        },
        &mut pending,
    )
}

/// diagnose 报告 → 注入主会话的正文（None=空产出不注入：下一轮 LLM 直接面对原始
/// 错误）。待确认（needs_input——诊断子代理同为 spawned 面，schema 可见
/// subagent_request_input）：报告正文只是请求摘要，问题块在此补齐；诊断是一次性
/// 只读派发、调用方不保留续作句柄——明确告知主代理「诊断在此暂停、裁决后自行
/// 推进」，不让待确认伪装成完整诊断报告
fn diagnose_inject_text(report: &crate::core::subagent::SubagentOutcome) -> Option<String> {
    if report.failed {
        return Some(format!(
            "[diagnose] 诊断子代理执行失败（{}）。请自行分析上方工具错误并修复；无法修复时向用户提出方案，禁止静默跳过。",
            report.output
        ));
    }
    if report.output.trim().is_empty() {
        return None;
    }
    if report.stop_reason == "needs_input" {
        let question = report
            .question
            .as_ref()
            .map(crate::core::subagent::question_block)
            .unwrap_or_default();
        return Some(format!(
            "[diagnose] 诊断子代理需要裁决（诊断在此暂停——诊断子代理为一次性只读派发，无续作句柄：请把问题转达用户确认，任务书已授权你自决时直接决定，随后自行继续诊断或修复）：\n{}\n{}",
            report.output, question
        ));
    }
    Some(format!(
        "[diagnose] 环境诊断报告（请按【推荐修复】执行；【需用户裁决】的方案先向用户明确提出，等待确认）：\n{}",
        report.output
    ))
}

/// 环境级/机制级失败自愈（2026-10-14 死锁复盘）：派 diagnose 只读诊断子代理，
/// 产出（根因/推荐修复/需用户裁决）以 [diagnose] user 消息落轨注入下一轮上下文——
/// 错误必须被处理，不允许静默绕过。诊断失败也落轨告知（不吞掉）
async fn spawn_diagnose_and_inject(
    state: &Arc<State>,
    session: &SessionMeta,
    turn_id: &str,
    failures: &[(String, String)],
    cancel: &CancellationToken,
) {
    let task = format!(
        "主代理的工具调用出现环境级/机制级失败，请诊断根因并给出修复方案（工作区根：{}）：\n{}",
        session.root_path,
        failures
            .iter()
            .take(3)
            .map(|(t, e)| format!("- 工具 {t}：{e}"))
            .collect::<Vec<_>>()
            .join("\n")
    );
    // Box::pin 断开编译期递归（loop_body → diagnose → agents/execute 执行端 → loop_body）；
    // 运行时由 subagent_mode 守卫保证深度=1，不会真正递归。无 task 卡——taskRef=None。
    // 内部计划 §3.2：调度点不再直调 run_subagent，统一自路由 agents/execute，
    // 长调用与 loop 的取消令牌竞争（interrupt 即收敛；Mode: cancel 由 melon-rpc 守卫
    // 补发给内层路由）。posture 显式随父会话（缺省会回归成 ask）
    let rpc_params = json!({
        "agent": "diagnose",
        "task": task,
        "contextMode": crate::core::subagent::CONTEXT_ISOLATED,
        "rootPath": session.root_path,
        "parentSessionId": session.session_id,
        "parentTurnId": turn_id,
        "model": session.model,
        "posture": serde_json::to_value(session.posture).unwrap_or(json!("agent")),
        "background": false,
    });
    let report = Box::pin(crate::task_exec::invoke_agents_execute(
        state,
        rpc_params,
        cancel,
    ))
    .await;
    // 报告注入主会话用正文（不接尾注——尾注是工具结果的文本约定）
    let Some(text) = diagnose_inject_text(&report) else {
        return; // 空产出：下一轮 LLM 直接面对原始错误，不注入空报告
    };
    ledger_client::append(
        state,
        &session.session_id,
        &[MessageLine::User {
            ts: chrono::Utc::now().timestamp(),
            text,
            turn_id: Some(turn_id.to_string()),
        }],
        &[json!({"op":"diagnose","turnId":turn_id,"ts":now_ms()})],
    )
    .await
    .ok();
}

/// 本轮工具结果里的让渡信号（内部计划 §5.2 步骤 4）：按传入序取首个形状
/// 完整的 yield.needsInput——对象、summary 为非空字符串、question 为对象
/// （run_child_turn 据此取请求摘要与问题，缺一则无处展示）；无让渡 / yield 非
/// 对象 / needsInput 形状不全 → None（执行端已按对象校验，此处仅防御坏形状不让
/// turn 误收敛）
fn yielded_needs_input<'a>(results: impl Iterator<Item = &'a OneToolResult>) -> Option<Value> {
    results
        .filter_map(|r| r.output.yld.as_ref())
        .filter_map(|y| y.get("needsInput"))
        .find(|n| {
            n.get("summary")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.trim().is_empty())
                && n.get("question").is_some_and(Value::is_object)
        })
        .cloned()
}

/// 让渡是否收敛本 turn：仅子代理 turn 生效——让渡是「子代理 → 主代理」的通道，
/// 会话级主 turn 没有可转达的上一级。仓内唯一 yield 源（subagent_request_input）
/// 已被执行端硬拒兜住；此为执行端之外的第二道闸：第三方 provider 回调工具在主
/// turn 回 yield.needsInput 时当普通结果处理（继续 sampling），不静默截断主 turn
fn yield_converges(subagent_mode: bool, yielded: Option<Value>) -> Option<Value> {
    yielded.filter(|_| subagent_mode)
}

/// 结果统一入轨 + 时间线完结（先落盘后 complete——不变量①）。
/// completed RPC 严格发生在账本 append 成功之后；append 失败则不 complete
///（条目保持 streaming，由快照/后续收敛——不旁路直发）。
async fn emit_tool_result(
    state: &Arc<State>,
    session: &SessionMeta,
    turn_id: &str,
    tc: &ToolCall,
    item: &mut Option<TimelineItem>,
    result: &OneToolResult,
) {
    // 结果入轨（先落盘）；附图引用随行落账本（usecomputer 未公开的设计文档 §2.3——
    // 账本是图片引用的持久层，context 投影/llm wire 转换从账本行取图）
    if let Err(e) = ledger_client::append(
        state,
        &session.session_id,
        &[MessageLine::ToolResult {
            ts: chrono::Utc::now().timestamp(),
            tool_use_id: tc.id.clone(),
            content: result.output.content.clone(),
            images: result.output.images.clone(),
            is_error: result.output.is_error,
            metadata: ToolResultMetadata::from_output(&result.output),
        }],
        &[json!({
            "op":"toolResult", "turnId":turn_id, "toolUseId":tc.id, "tool":tc.name,
            "args":tc.args, "isError":result.output.is_error, "outcome":result.output.outcome,
            "errorClass":result.output.error_class, "retryPolicy":result.output.retry_policy,
            "effect":result.output.effect, "reconcileRequired":result.output.reconcile_required,
            "ts":now_ms()
        })],
    )
    .await
    {
        tracing::error!(
            "工具结果入账失败（{}/{}）: {e}——跳过 timeline complete（不旁路）",
            session.session_id,
            tc.id
        );
        return;
    }

    // 时间线完结（start 失败 → 无条目；payload 保留工具关联字段：
    // toolUseId/tool/args/result/approval——不承担时间线身份，仅载荷）
    let Some(tl) = item else { return };
    let status = if result.output.is_error {
        "failed"
    } else {
        "completed"
    };
    let result_json = build_result_json(&result.output);
    let payload = json!({
        "status": status,
        "content": {
            "toolUseId": tc.id, "tool": tc.name, "args": tc.args, "risk": result.risk,
            "approval": result.approval,
            "result": result_json,
            "checkpointId": result.checkpoint_id,
        },
    });
    if let Err(e) = timeline_client::complete(state, &session.session_id, tl, payload).await {
        tracing::warn!(
            "timeline complete(toolCall {}) 失败（不宣称前端 completed）: {}",
            tc.name,
            e
        );
    }
}

/// item 通知载荷的 result 组装：基础字段（isOk/summary/truncated）+ 附图引用
/// （computer_*/mcp 截图类工具，路径引用无 base64，载荷极小；空时省略字段）。
/// 失败时补真实错误文本（截断 200 字符，chars 保 UTF-8 边界）——此前只送
/// summary 标记（error/bash ✗ 等），与前端头部行重复且无信息；账本里的完整
/// content 实时通知从未携带，前端失败卡拿不到可读错误。与 useWater 历史重建
/// 路径（toolResult.content 前 200 字）口径一致
fn build_result_json(output: &ToolOutput) -> Value {
    let mut v = json!({
        "isOk": !output.is_error, "summary": output.summary, "truncated": output.truncated,
        "outcome": output.outcome, "effect": output.effect,
        "reconcileRequired": output.reconcile_required,
    });
    if let Some(error_class) = &output.error_class {
        v["errorClass"] = json!(error_class);
    }
    v["retryPolicy"] = json!(output.retry_policy);
    // 结构化元数据（展示通道）：随时间线结果持久——刷新后的历史卡据此展示子会话
    // 入口/终止原因/上下文模式/快照边界；无则不出字段
    if let Some(meta) = &output.meta {
        v["meta"] = meta.clone();
    }
    // 让渡负载随时间线结果持久（刷新后子会话的工具卡仍可展示待确认问题）；
    // 无让渡不出字段
    if let Some(y) = &output.yld {
        v["yield"] = y.clone();
    }
    if !output.images.is_empty() {
        v["images"] = serde_json::to_value(&output.images).unwrap_or(json!([]));
    }
    if output.is_error {
        let err: String = output.content.chars().take(200).collect();
        if !err.trim().is_empty() {
            v["error"] = json!(err);
        }
    }
    v
}

struct OneToolResult {
    output: ToolOutput,
    risk: Risk,
    approval: Option<Value>,
    checkpoint_id: Option<String>,
}

impl OneToolResult {
    fn from_output(output: ToolOutput) -> Self {
        Self {
            output,
            risk: Risk::A,
            approval: None,
            checkpoint_id: None,
        }
    }
    fn with_risk(mut self, risk: Risk) -> Self {
        self.risk = risk;
        self
    }
}

// ── WorldState（未公开的设计文档 §7.3）：本轮 file_operations 的 diff 摘要注入 system 末段 ──

/// 本 turn 已变更文件（write/edit 成功后记录）
fn record_file_op(file_ops: &mut Vec<String>, tool: &str, args: &Value, root: &str) {
    let path = match tool {
        "write" | "edit" => args["path"].as_str().map(|s| s.to_string()),
        "bash" => None, // bash 的文件副作用不可预知——WorldState 只记显式写工具（保守声明）
        _ => None,
    };
    if let Some(p) = path {
        let rel = p.strip_prefix(root).unwrap_or(&p).to_string();
        if !file_ops.contains(&rel) {
            file_ops.push(rel);
        }
    }
}

// ── 时间线生产辅助（B+ T2：全部经 timeline_client，无 workspace 直发）──

/// error 条目（turn 失败卡）：retryable 如实透出——此前硬编码 false，瞬态错误
/// 耗尽预算后前端据此可区分「网络波动已自动重试仍失败」与配置类错误
async fn emit_error_item(
    state: &Arc<State>,
    session: &SessionMeta,
    turn_id: &str,
    code: i64,
    message: &str,
    retryable: bool,
) {
    let payload = json!({
        "status": "failed",
        "content": { "code": code, "message": message, "retryable": retryable },
    });
    if let Err(e) =
        timeline_client::completed(state, &session.session_id, Some(turn_id), "error", payload)
            .await
    {
        tracing::warn!("timeline error 条目登记失败（不旁路）: {e}");
    }
}

/// 瞬态重试通知（kind=notice，content.noticeKind=llmRetry）：前端合成提示条；
/// 与旧 water/onSessionEvent kind=llmRetry 载荷字段一致（noticeKind 前缀新增）
async fn emit_retry_notice(
    state: &Arc<State>,
    session: &SessionMeta,
    turn_id: &str,
    attempt: u32,
    code: i64,
    message: &str,
    delay: std::time::Duration,
) {
    let payload = json!({
        "status": "completed",
        "content": {
            "noticeKind": "llmRetry",
            "attempt": attempt, "maxAttempts": crate::core::retry::MAX_ATTEMPTS,
            "code": code, "message": message, "delayMs": delay.as_millis() as u64,
        },
    });
    if let Err(e) =
        timeline_client::completed(state, &session.session_id, Some(turn_id), "notice", payload)
            .await
    {
        tracing::warn!("timeline llmRetry 通知登记失败（不旁路）: {e}");
    }
}

/// agent 自判停滞后收口 water-llm 侧流（best-effort：流表无此 id 返回 ok:false 无害；
/// RPC 失败只记日志——收口失败不阻塞重试）
async fn cancel_llm_stream(state: &Arc<State>, stream_id: &str) {
    if let Err(e) = crate::rpc::call_plugin_rpc(
        state,
        "#water-llm",
        "llm/chatCancel",
        json!({ "streamId": stream_id }),
        5,
    )
    .await
    {
        tracing::debug!("llm/chatCancel({stream_id}) 收口失败（忽略）: {e}");
    }
}

/// 压缩事件条目（执行轨 compaction trace 的 UI 投影，参照 emit_error_item 模式）
async fn emit_compaction_item(
    state: &Arc<State>,
    session: &SessionMeta,
    turn_id: &str,
    stats: &ContextBuildResult,
) {
    let payload = json!({
        "status": "completed",
        "content": {
            "tokensBefore": stats.history_tokens_before,
            "tokensAfter": stats.history_tokens_after,
            "droppedMessages": stats.dropped_messages,
            "compactor": stats.compactor,
            "hasSummary": stats.summary.is_some(),
            "error": stats.compaction_error,
            "persisted": stats.boundary_ts.is_some(),
        },
    });
    if let Err(e) = timeline_client::completed(
        state,
        &session.session_id,
        Some(turn_id),
        "compaction",
        payload,
    )
    .await
    {
        tracing::warn!("timeline compaction 条目登记失败（不旁路）: {e}");
    }
}

// turn started/user/usage/turnEnd 时间线事件由 #water-session 注册（submit/relay/
// turn/end——B+ 未公开的设计文档 §5）：agent 不再直发 water/onTurnStarted|onTurnCompleted。
// 此处仅保留 14D flow 终态事件发布（#core-mq shape=water-v1，独立职责非旁路）。

/// turn 终态 mq 发布入口（仅 callId 关联的 turn 发布——flow 不消费普通会话 turn）
pub async fn publish_turn_terminal_for_call(
    state: &Arc<State>,
    session: &SessionMeta,
    turn_id: &str,
    outcome: &TurnOutcome,
    call_id: Option<&str>,
) {
    if let Some(cid) = call_id {
        publish_turn_terminal(state, session, turn_id, cid, outcome).await;
    }
}

/// turn 终态事件发布（#water-agent/events；适配在 #core-flow 侧）。
/// verdict 与 ai-task 同构（{status, output, summary} + usage/stopReason）——
/// output 取末条 assistant 文本（账本尾扫 best-effort，缺失为 null）。
async fn publish_turn_terminal(
    state: &Arc<State>,
    session: &SessionMeta,
    turn_id: &str,
    call_id: &str,
    outcome: &TurnOutcome,
) {
    // needs_input（子代理请求人工确认）是「终态但可续跑」：turn 正常收敛、结果已入轨，
    // 按 completed 发布（内部计划 §6.3）——stopReason 保留供消费方区分
    let status = match outcome.stop_reason.as_str() {
        "end_turn" | "needs_input" => "completed",
        "user_cancel" => "cancelled",
        _ => "failed",
    };
    // 让渡 turn 无末条 assistant 文本（模型以工具调用结束）：summary 给请求摘要，
    // 消费方不必回读子会话即可知 turn 为何停
    let summary = outcome
        .needs_input
        .as_ref()
        .and_then(|n| n["summary"].as_str())
        .map(|s| json!(s))
        .unwrap_or(Value::Null);
    let lines = ledger_client::get_messages(state, &session.session_id).await;
    let payload = json!({
        "kind": "turnCompleted",
        "shape": "water-v1",
        "callId": call_id,
        "sessionId": session.session_id,
        "turnId": turn_id,
        "verdict": {
            "status": status,
            "stopReason": outcome.stop_reason,
            "usage": outcome.usage,
            "output": last_assistant_text(&lines, turn_id),
            "summary": summary,
        },
    });
    let res = crate::rpc::call_plugin_rpc(
        state,
        "#core-mq",
        "mq/publish",
        json!({ "topic": "#water-agent/events", "payload": payload }),
        10,
    )
    .await;
    if let Err(e) = res {
        tracing::warn!(
            "#water-agent: turn 终态 mq 发布失败（callId={}）: {}",
            call_id,
            e
        );
    }
}

/// 末条 assistant 文本（本 turn 的 text 块拼接；无文本/压缩后缺失为 null）
fn last_assistant_text(lines: &[MessageLine], turn_id: &str) -> Value {
    lines
        .iter()
        .rev()
        .find_map(|l| match l {
            MessageLine::Assistant {
                turn_id: tid,
                content,
                ..
            } if tid == turn_id => {
                let blocks = serde_json::to_value(content).unwrap_or(Value::Null);
                let text: Vec<String> = blocks
                    .as_array()
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|b| {
                                b.get("text").and_then(|t| t.as_str()).map(str::to_string)
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                (!text.is_empty()).then(|| json!(text.join("\n")))
            }
            _ => None,
        })
        .unwrap_or(Value::Null)
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// agent loop 版本（决策 13 三元组之一）
pub const AGENT_VERSION: &str = "0.2.0";

/// 三元组快照 hash（capabilityPin）
fn capability_pin(strategy_version: &str, registry_version: u64) -> String {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    (AGENT_VERSION, strategy_version, registry_version).hash(&mut h);
    format!("{:016x}", h.finish())
}

/// 历史 user 文本（memory 召回关键词源——全量拉取后本地提取）
fn recent_user_texts_of(history: &[Message]) -> Vec<String> {
    history
        .iter()
        .rev()
        .filter(|m| m.role == Role::User)
        .filter_map(|m| {
            m.content.iter().find_map(|b| match b {
                ContentBlock::Text { text } if !text.trim().is_empty() => Some(text.clone()),
                _ => None,
            })
        })
        .take(3)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    // 批2：{op:"build"} digest 行组装——digest 字段平铺并入顶层、不覆盖基础
    // 字段；旧 context（digest=Null）降级只落基础字段
    #[test]
    fn build_digest_row_flattens_and_degrades() {
        let b = ContextBuildResult {
            system: String::new(),
            messages: vec![],
            history_tokens_before: 132_000,
            history_tokens_after: 96_000,
            compacted: true,
            dropped_messages: 5,
            summary: None,
            compactor: "llm".into(),
            compaction_error: None,
            boundary_ts: None,
            strategy_version: "code-v2".into(),
            build_id: "wb-x".into(),
            digest: serde_json::json!({
                "fromSeq": 1, "toSeq": 42, "agingBoundary": 38,
                "segments": { "system": { "agent:identity": 800 }, "messages": 66_000, "tail": 200 },
            }),
        };
        let row = build_digest_row("t1", &b, 1731);
        assert_eq!(row["op"], "build");
        assert_eq!(row["turnId"], "t1");
        assert_eq!(row["buildId"], "wb-x");
        assert_eq!(row["compacted"], true);
        assert_eq!(row["tokensBefore"], 132_000);
        assert_eq!(row["tokensAfter"], 96_000);
        assert_eq!(row["fromSeq"], 1, "digest 字段平铺并入顶层");
        assert_eq!(row["toSeq"], 42);
        assert_eq!(row["agingBoundary"], 38);
        assert_eq!(row["segments"]["system"]["agent:identity"], 800);
        // 旧 context：无 digest → 基础字段照落、无 digest 键
        let old = ContextBuildResult {
            digest: serde_json::Value::Null,
            ..b
        };
        let row2 = build_digest_row("t1", &old, 1731);
        assert_eq!(row2["op"], "build");
        assert!(
            row2.get("fromSeq").is_none(),
            "旧 context digest=Null 不产生空键"
        );
        // digest 键不得覆盖基础字段（防御——entry or_insert 语义）
        let evil = ContextBuildResult {
            digest: serde_json::json!({ "op": "evil", "turnId": "t9" }),
            ..old
        };
        let row3 = build_digest_row("t1", &evil, 1731);
        assert_eq!(row3["op"], "build", "digest 键不可覆盖基础字段");
        assert_eq!(row3["turnId"], "t1");
    }

    // item result 载荷组装：成功不带 error；失败补 content 截断 200 字（UTF-8 边界），
    // summary 标记原样保留；空白 content 不送（前端回退 summary）
    #[test]
    fn build_result_json_error_field() {
        let ok = ToolOutput {
            content: "done".into(),
            is_error: false,
            summary: "read ✔".into(),
            truncated: false,
            error_class: None,
            images: vec![],
            outcome: tools::OUTCOME_SUCCESS.into(),
            retry_policy: RetryPolicy::task("success"),
            effect: tools::EFFECT_UNKNOWN.into(),
            reconcile_required: false,
            meta: None,
            yld: None,
        };
        let v = build_result_json(&ok);
        assert!(v.get("error").is_none(), "成功载荷不带 error 字段");
        assert_eq!(v["isOk"], true);

        let long: String = "误".repeat(300);
        let err = ToolOutput {
            content: long,
            is_error: true,
            summary: "error".into(),
            truncated: true,
            error_class: None,
            images: vec![],
            outcome: tools::OUTCOME_FAILURE.into(),
            retry_policy: RetryPolicy::task("toolFailure"),
            effect: tools::EFFECT_UNKNOWN.into(),
            reconcile_required: false,
            meta: None,
            yld: None,
        };
        let v = build_result_json(&err);
        assert_eq!(
            v["error"].as_str().unwrap().chars().count(),
            200,
            "截断 200 字符"
        );
        assert_eq!(
            v["summary"], "error",
            "summary 标记原样保留（不破坏既有消费方）"
        );

        let blank = ToolOutput {
            content: "  ".into(),
            is_error: true,
            summary: "error(env)".into(),
            truncated: false,
            error_class: None,
            images: vec![],
            outcome: tools::OUTCOME_FAILURE.into(),
            retry_policy: RetryPolicy::task("toolFailure"),
            effect: tools::EFFECT_UNKNOWN.into(),
            reconcile_required: false,
            meta: None,
            yld: None,
        };
        assert!(
            build_result_json(&blank).get("error").is_none(),
            "空白 content 不送 error"
        );
        // 展示通道 meta：有则原样带出，无则不出字段
        assert!(v.get("meta").is_none(), "无 meta 不出字段");
        let mut with_meta = ToolOutput::ok("子会话产出", "task explore 完成");
        with_meta.meta = Some(json!({"subagent": {"subSessionId": "sub-1", "sourceTurnId": "p-turn-1"}}));
        assert_eq!(build_result_json(&with_meta)["meta"]["subagent"]["subSessionId"], "sub-1");
    }

    #[test]
    fn tool_use_bucket_accumulates() {
        let mut b = ToolUseBuckets::default();
        b.on_start("t1", "write");
        b.on_delta("t1", "{\"path\":\"a.rs\",");
        b.on_delta("t1", "\"content\":\"fn main(){}\"}");
        let calls = b.on_end("t1").unwrap();
        assert_eq!(calls.name, "write");
        assert_eq!(calls.args["path"], "a.rs");
        assert_eq!(calls.args["content"], "fn main(){}");
    }

    #[test]
    fn tool_use_parse_error_placeholder() {
        let mut b = ToolUseBuckets::default();
        b.on_start("t1", "write");
        b.on_delta("t1", "{not-json");
        let err = b.on_end_parse_err("t1");
        assert!(err.is_err()); // loop 侧据此构造 _parse_error ToolResult
    }

    // 只读组并发行为：锁定调度模式本身——buffer_unordered(8) 下多个慢任务并行完成。
    #[tokio::test]
    async fn readonly_group_runs_concurrently() {
        use futures::stream::{self, StreamExt};
        const SLOW_MS: u64 = 200;
        let start = std::time::Instant::now();
        let results: Vec<usize> = stream::iter((0..3).map(|i| async move {
            tokio::time::sleep(std::time::Duration::from_millis(SLOW_MS)).await;
            i
        }))
        .buffer_unordered(READONLY_CONCURRENCY)
        .collect()
        .await;
        let elapsed = start.elapsed();
        assert_eq!(results.len(), 3);
        assert!(
            elapsed < std::time::Duration::from_millis(3 * SLOW_MS - 100),
            "并发执行耗时 {:?}，疑似退化为串行",
            elapsed
        );
    }

    // partition + 按声明序合并：mutating/readonly 分组保持相对顺序，sort 回声明序
    #[test]
    fn partition_and_merge_declaration_order() {
        let calls = ["read", "write", "glob", "edit", "grep"];
        let indexed: Vec<(usize, String)> = calls
            .iter()
            .enumerate()
            .map(|(i, n)| (i, n.to_string()))
            .collect();
        let (mutating, readonly): (Vec<_>, Vec<_>) = indexed
            .into_iter()
            .partition(|(_, name)| tools::is_mutating(name));
        assert_eq!(
            mutating.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
            vec![1, 3]
        );
        assert_eq!(
            readonly.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
            vec![0, 2, 4]
        );
        let mut merged = mutating;
        merged.extend(readonly);
        merged.sort_by_key(|(i, _)| *i);
        let order: Vec<&str> = merged.iter().map(|(_, n)| n.as_str()).collect();
        assert_eq!(order, calls);
    }

    #[test]
    fn last_assistant_text_extracts_turn_blocks() {
        let lines = vec![
            MessageLine::User {
                ts: 1,
                text: "q".into(),
                turn_id: Some("t1".into()),
            },
            MessageLine::Assistant {
                ts: 2,
                turn_id: "t1".into(),
                content: vec![ContentBlock::Text {
                    text: "hello".into(),
                }],
            },
            MessageLine::User {
                ts: 3,
                text: "q2".into(),
                turn_id: Some("t2".into()),
            },
            MessageLine::Assistant {
                ts: 4,
                turn_id: "t2".into(),
                content: vec![
                    ContentBlock::Thinking {
                        thinking: "hmm".into(),
                    },
                    ContentBlock::Text {
                        text: "world".into(),
                    },
                ],
            },
        ];
        assert_eq!(
            last_assistant_text(&lines, "t2"),
            serde_json::json!("world")
        );
        assert_eq!(
            last_assistant_text(&lines, "t1"),
            serde_json::json!("hello")
        );
        assert_eq!(last_assistant_text(&lines, "t9"), serde_json::Value::Null);
    }

    // 批0 缓存两步：三模式 extra 组装形状（water-llm anthropic adapter 消费端约定）
    #[test]
    fn cache_extra_three_modes() {
        // auto：顶层 cache_control（现状默认——automatic caching 逃生舱透传）
        let auto = cache_extra(crate::PromptCacheMode::Auto);
        assert_eq!(auto.get("cache_control").unwrap()["type"], "ephemeral");
        assert!(auto.get("cacheMode").is_none());

        // explicit：仅 cacheMode 标记（adapter 布显式断点三层，顶层互斥不放）
        let explicit = cache_extra(crate::PromptCacheMode::Explicit);
        assert_eq!(explicit.get("cacheMode").unwrap(), "explicit");
        assert!(explicit.get("cache_control").is_none());

        // off：零缓存标记（网关不兼容退路）
        assert!(cache_extra(crate::PromptCacheMode::Off).is_empty());
    }

    #[tokio::test]
    async fn turn_schema_collects_effect_map_for_local_outcomes() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "schema-effects");
        let st = state.clone();
        let task = tokio::spawn(async move { build_turn_schema(&st, &[], false).await });
        let (method, _) = next_tools_rpc(&state, &mut rx, Ok(json!({
            "registryVersion": 7,
            "tools": [
                {"name":"read", "description":"r", "parametersSchema":{"type":"object"},
                 "risk":{"level":"a"}, "effect":"readOnly"},
                {"name":"custom_deploy", "description":"d", "parametersSchema":{"type":"object"},
                 "risk":{"level":"c"}, "effect":"mutating"}
            ]
        }))).await;
        assert_eq!(method, "tools/list");
        let schema = task.await.unwrap();
        assert_eq!(schema.registry_version, 7);
        assert_eq!(schema.effect_for("custom_deploy"), "mutating");
        assert!(schema.is_write("custom_deploy"));
        assert!(!schema.is_write("read"));
        assert_eq!(schema.effect_for("memory_save"), tools::EFFECT_WRITE);
        assert!(
            schema.is_write("memory_save"),
            "未声明新工具缺省保守 mutating"
        );
        assert!(schema.is_write("gitea_report"));
        assert!(!schema.is_write("task_output"));
        assert_eq!(
            schema.effect_for("bash"),
            tools::EFFECT_WRITE,
            "write/edit/bash 保持旧兼容"
        );
    }

    // posture 即时生效：dispatch_tool 活读共享单元——turn 中 configure 写入后，
    // 同一 turn 内下一次工具调用的 tools/call 载荷即用新值（而非 turn 开场快照）
    #[tokio::test]
    async fn dispatch_reads_live_posture_after_mid_turn_configure() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let dir =
            std::env::temp_dir().join(format!("water-agent-dispatch-tests-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let state = Arc::new(State {
            session_dirs: dashmap::DashMap::new(),
            agents: dashmap::DashMap::new(),
            task_routes: dashmap::DashMap::new(),
            task_cancels: dashmap::DashMap::new(),
            rpc: crate::rpc::new_rpc(tx.clone()),
            tx,
            llm_streams: dashmap::DashMap::new(),
            tool_calls: dashmap::DashMap::new(),
            pending_writes: dashmap::DashMap::new(),
            builds: dashmap::DashMap::new(),
            sessions: dashmap::DashMap::new(),
            turns: dashmap::DashMap::new(),
            turns_by_call: dashmap::DashMap::new(),
            todos: dashmap::DashMap::new(),
            background_tasks: dashmap::DashMap::new(),
            data_dir: dir,
        });
        let session = SessionMeta {
            session_id: "s1".into(),
            root_path: "D:/p".into(),
            additional_roots: Vec::new(),
            title: String::new(),
            posture: Posture::Agent,
            model: "mock/m".into(),
            created_at: 0,
            last_active_at: 0,
            state: "active".into(),
            is_subagent: false,
            parent_id: None,
            agent_target: "#water-agent".into(),
        };
        let handle = Arc::new(SessionHandle::new(Posture::Agent));
        state.sessions.insert("s1".into(), handle.clone());

        let make_schema = || TurnSchema {
            definitions: vec![],
            risk_map: HashMap::new(),
            effect_map: HashMap::new(),
            registry_version: 0,
        };
        let cancel = CancellationToken::new();
        let make_tc = |id: &str| ToolCall {
            id: id.into(),
            name: "read".into(),
            args: json!({"path": "a"}),
        };

        // 拦截 #water-tools tools/call：断言载荷 posture，回 ack + 工具完成回投
        //（真实链路里完成回投来自 onToolCompleted 通知，经 state.tool_calls 唤醒）
        async fn intercept(
            state: &Arc<State>,
            rx: &mut tokio::sync::mpsc::Receiver<melon_protocol::Frame>,
            expect: &str,
            tc_id: &str,
        ) {
            let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
                .await
                .expect("等帧超时")
                .expect("通道关闭");
            assert_eq!(frame.header.target.as_deref(), Some("#water-tools"));
            let msg = melon_protocol::Message::from_bytes(&frame.body).unwrap();
            let melon_protocol::Message::Request(req) = msg else {
                panic!("应是 Request")
            };
            assert_eq!(req.method, "tools/call");
            assert_eq!(
                req.params["posture"],
                json!(expect),
                "载荷 posture 应为 {expect}"
            );
            // rpc ack（call_plugin_rpc 的回执通道）
            let id = req.id.as_str().expect("id 应为字符串").to_string();
            assert!(state.rpc.reply_for_test(&id, Ok(json!(true))).await, "应有待回执的调用");
            // 工具完成回投（dispatch_tool 等待的 oneshot；callId = wa-<sid>-<toolUseId>）
            let (_, done) = state
                .tool_calls
                .remove(&format!("wa-s1-{tc_id}"))
                .expect("tool_calls 应有待回投项");
            done.send(json!({"result": {"isOk": true, "content": "ok", "summary": "ok"}}))
                .unwrap();
        }

        // ① turn 快照与共享单元一致（Agent）——载荷用快照值
        let st = state.clone();
        let sess = session.clone();
        let sch = make_schema();
        let tc = make_tc("c1");
        let c1 = cancel.clone();
        let task = tokio::spawn(async move {
            dispatch_tool(&st, &sess, "t1", &tc, &c1, &sch, true, false).await
        });
        intercept(&state, &mut rx, "agent", "c1").await;
        assert!(!task.await.unwrap().output.is_error);

        // ② 模拟 turn 中 configure（agent/turn/configure 直写共享单元）
        *handle.posture.write().unwrap() = Posture::FullAccess;

        // ③ 同一 turn 内下一次调用——载荷即用新值（快照仍是 Agent）
        assert_eq!(session.posture, Posture::Agent);
        let st = state.clone();
        let sess = session.clone();
        let sch = make_schema();
        let tc = make_tc("c2");
        let c2 = cancel.clone();
        let task = tokio::spawn(async move {
            dispatch_tool(&st, &sess, "t1", &tc, &c2, &sch, true, false).await
        });
        intercept(&state, &mut rx, "fullAccess", "c2").await;
        assert!(!task.await.unwrap().output.is_error);
    }

    // usecomputer 未公开的设计文档 §2.3：onToolCompleted 载荷附图解析（parse_result_images）
    // ——权威位 payload.result.images，顶层兼容位兜底；旧格式空、畸形条目容忍跳过
    #[test]
    fn parse_result_images_positions_and_legacy() {
        let p = json!({ "result": { "isOk": true, "content": "c",
            "images": [ { "path": "C:\\a.png", "mediaType": "image/png", "width": 800, "height": 600 } ] } });
        let imgs = parse_result_images(&p);
        assert_eq!(imgs.len(), 1);
        assert_eq!(imgs[0].path, "C:\\a.png");
        assert_eq!(imgs[0].media_type, "image/png");
        assert_eq!((imgs[0].width, imgs[0].height), (800, 600));
        // 顶层兼容位兜底
        let p2 = json!({ "images": [ { "path": "C:\\b.jpg", "mediaType": "image/jpeg", "width": 1, "height": 1 } ] });
        assert_eq!(parse_result_images(&p2).len(), 1);
        // 旧格式（无 images）→ 空 vec
        let p3 = json!({ "result": { "isOk": true, "content": "c" } });
        assert!(parse_result_images(&p3).is_empty());
        // 畸形条目跳过（缺 mediaType/宽高的不完整对象），合法条目保留
        let p4 = json!({ "result": { "images": [
            { "path": "x" },
            { "path": "C:\\y.jpg", "mediaType": "image/jpeg", "width": 2, "height": 2 },
        ] } });
        let imgs4 = parse_result_images(&p4);
        assert_eq!(imgs4.len(), 1);
        assert_eq!(imgs4[0].path, "C:\\y.jpg");
    }

    // usecomputer 未公开的设计文档 §2.3：onToolCompleted 载荷带 images → dispatch_tool 解析进
    // ToolOutput.images（emit_tool_result 落账本行的上游；截图工具回投实形）
    #[tokio::test]
    async fn dispatch_parses_images_from_ontoolcompleted_payload() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let dir =
            std::env::temp_dir().join(format!("water-agent-img-tests-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let state = Arc::new(State {
            session_dirs: dashmap::DashMap::new(),
            agents: dashmap::DashMap::new(),
            task_routes: dashmap::DashMap::new(),
            task_cancels: dashmap::DashMap::new(),
            rpc: crate::rpc::new_rpc(tx.clone()),
            tx,
            llm_streams: dashmap::DashMap::new(),
            tool_calls: dashmap::DashMap::new(),
            pending_writes: dashmap::DashMap::new(),
            builds: dashmap::DashMap::new(),
            sessions: dashmap::DashMap::new(),
            turns: dashmap::DashMap::new(),
            turns_by_call: dashmap::DashMap::new(),
            todos: dashmap::DashMap::new(),
            background_tasks: dashmap::DashMap::new(),
            data_dir: dir,
        });
        let session = SessionMeta {
            session_id: "s1".into(),
            root_path: "D:/p".into(),
            additional_roots: Vec::new(),
            title: String::new(),
            posture: Posture::Agent,
            model: "mock/m".into(),
            created_at: 0,
            last_active_at: 0,
            state: "active".into(),
            is_subagent: false,
            parent_id: None,
            agent_target: "#water-agent".into(),
        };
        state
            .sessions
            .insert("s1".into(), Arc::new(SessionHandle::new(Posture::Agent)));
        let schema = TurnSchema {
            definitions: vec![],
            risk_map: HashMap::new(),
            effect_map: HashMap::new(),
            registry_version: 0,
        };
        let cancel = CancellationToken::new();
        let tc = ToolCall {
            id: "img1".into(),
            name: "computer_screenshot".into(),
            args: json!({}),
        };

        let st = state.clone();
        let sess = session.clone();
        let sch = schema;
        let c1 = cancel.clone();
        let task = tokio::spawn(async move {
            dispatch_tool(&st, &sess, "t1", &tc, &c1, &sch, true, false).await
        });

        // 拦截 #water-tools tools/call：回 ack + 带 images 的完成回投（onToolCompleted 实形）
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("等帧超时")
            .expect("通道关闭");
        let msg = melon_protocol::Message::from_bytes(&frame.body).unwrap();
        let melon_protocol::Message::Request(req) = msg else {
            panic!("应是 Request")
        };
        assert_eq!(req.method, "tools/call");
        let id = req.id.as_str().expect("id 应为字符串").to_string();
        assert!(state.rpc.reply_for_test(&id, Ok(json!(true))).await, "应有待回执的调用");
        let (_, done) = state
            .tool_calls
            .remove("wa-s1-img1")
            .expect("tool_calls 应有待回投项");
        done.send(json!({
            "callId": "wa-s1-img1",
            "result": {
                "isOk": true, "content": "screenshot taken", "summary": "ok",
                "images": [ { "path": "C:\\shots\\0007.jpg", "mediaType": "image/jpeg",
                               "width": 1920, "height": 1080 } ],
            },
        }))
        .unwrap();

        let r = task.await.unwrap();
        assert!(!r.output.is_error);
        assert_eq!(r.output.images.len(), 1, "载荷 images 应解析进 ToolOutput");
        let img = &r.output.images[0];
        assert_eq!(img.path, "C:\\shots\\0007.jpg");
        assert_eq!(img.media_type, "image/jpeg");
        assert_eq!((img.width, img.height), (1920, 1080));
    }

    // ── 超时体系重构批2 §3.2：对账驱动等待（start_paused 快进定时器）──

    /// 拦截 agent → #water-tools 的同步 RPC 并按脚本回执，返回 (method, params)。
    /// 不加真实超时（start_paused 下 auto-advance 会先触发测试侧定时器——
    /// 被测方的窗口定时器才是快进目标；死锁即测试挂起，属测试缺陷显式暴露）
    async fn next_tools_rpc(
        state: &Arc<State>,
        rx: &mut tokio::sync::mpsc::Receiver<melon_protocol::Frame>,
        result: Result<Value, String>,
    ) -> (String, Value) {
        let frame = rx.recv().await.expect("通道关闭");
        assert_eq!(frame.header.target.as_deref(), Some("#water-tools"));
        let melon_protocol::Message::Request(req) =
            melon_protocol::Message::from_bytes(&frame.body).unwrap()
        else {
            panic!("应是 tools RPC Request")
        };
        let id = req.id.as_str().expect("RPC id 应为字符串").to_string();
        assert!(state.rpc.reply_for_test(&id, result).await, "应有待回执的调用");
        (req.method.clone(), req.params.clone())
    }

    fn spawn_dispatch_for_test(
        state: &Arc<State>,
        session: &SessionMeta,
        tc: ToolCall,
        schema: TurnSchema,
    ) -> tokio::task::JoinHandle<OneToolResult> {
        let st = state.clone();
        let sess = session.clone();
        let cancel = CancellationToken::new();
        tokio::spawn(async move {
            dispatch_tool(&st, &sess, "t1", &tc, &cancel, &schema, true, false).await
        })
    }

    fn empty_test_schema() -> TurnSchema {
        TurnSchema {
            definitions: vec![],
            risk_map: HashMap::new(),
            effect_map: HashMap::new(),
            registry_version: 0,
        }
    }

    /// 随后完成通知到达 → rx 结果正常返回。ack.maxDurationSecs=15 → 首窗 75s
    #[tokio::test(start_paused = true)]
    async fn dispatch_reconcile_running_renews_then_notification_arrives() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "reconcile-heal");
        let session = test_session();
        state
            .sessions
            .insert("s1".into(), Arc::new(SessionHandle::new(Posture::Agent)));
        let schema = TurnSchema {
            definitions: vec![],
            risk_map: HashMap::new(),
            effect_map: HashMap::new(),
            registry_version: 0,
        };
        let cancel = CancellationToken::new();
        let tc = ToolCall {
            id: "r1".into(),
            name: "read".into(),
            args: json!({"path": "a"}),
        };

        let st = state.clone();
        let sess = session.clone();
        let sch = schema;
        let c1 = cancel.clone();
        let task = tokio::spawn(async move {
            dispatch_tool(&st, &sess, "t1", &tc, &c1, &sch, true, false).await
        });

        // 首次 tools/call：回 ack（maxDurationSecs=15），此后暂不发 onToolCompleted
        let (m, _) = next_tools_rpc(
            &state,
            &mut rx,
            Ok(json!({
                "callId": "wa-s1-r1", "acceptedAt": 1, "maxDurationSecs": 15,
            })),
        )
        .await;
        assert_eq!(m, "tools/call");
        // 超窗（75s，paused 快进）→ 对账 probe：同 callId + probeOnly:true
        let (m, p) = next_tools_rpc(
            &state,
            &mut rx,
            Ok(json!({
                "callId": "wa-s1-r1", "acceptedAt": 1, "status": "running", "replayed": true,
            })),
        )
        .await;
        assert_eq!(m, "tools/call");
        assert_eq!(p["probeOnly"], true, "对账请求须带 probeOnly（防重建）");
        assert_eq!(p["callId"], "wa-s1-r1");
        // 仍在跑 → 续期；此刻补发完成通知（迟到的 onToolCompleted）→ rx 收敛
        let (_, done) = state
            .tool_calls
            .remove("wa-s1-r1")
            .expect("续期等待中应保留通道");
        done.send(json!({
            "callId": "wa-s1-r1",
            "result": { "isOk": true, "content": "late ok", "summary": "ok" },
        }))
        .unwrap();

        let r = task.await.unwrap();
        assert!(!r.output.is_error, "仍在跑 → 续期等待，通知到达即返回");
        assert_eq!(r.output.content, "late ok");
        assert!(state.tool_calls.is_empty(), "返回后 tool_calls 应清理");
    }

    /// 补投自愈三态之一（终态）：对账返回终态+result → 构造等价 payload 直接
    /// 当 rx 结果（result 部分同构；approval/checkpointId 无需）
    #[tokio::test(start_paused = true)]
    async fn dispatch_reconcile_terminal_result_self_heals() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "reconcile-terminal");
        let session = test_session();
        state
            .sessions
            .insert("s1".into(), Arc::new(SessionHandle::new(Posture::Agent)));
        let schema = TurnSchema {
            definitions: vec![],
            risk_map: HashMap::new(),
            effect_map: HashMap::new(),
            registry_version: 0,
        };
        let cancel = CancellationToken::new();
        let tc = ToolCall {
            id: "r2".into(),
            name: "bash".into(),
            args: json!({"command": "echo hi", "timeoutSecs": 300}),
        };

        let st = state.clone();
        let sess = session.clone();
        let sch = schema;
        let c1 = cancel.clone();
        let task = tokio::spawn(async move {
            dispatch_tool(&st, &sess, "t1", &tc, &c1, &sch, true, false).await
        });

        // ack（无 maxDurationSecs → 兜底 120；bash 特例取声明 300 → 首窗 360s）
        let (_, p) = next_tools_rpc(&state, &mut rx, Ok(json!({"callId": "wa-s1-r2"}))).await;
        assert_eq!(p["tool"], "bash");
        // 对账 → 终态 completed + result 载荷 → 补投自愈
        next_tools_rpc(&state, &mut rx, Ok(json!({
            "callId": "wa-s1-r2", "status": "completed", "replayed": true, "durationMs": 42,
            "result": { "isOk": true, "summary": "bash ✓（0）", "content": "退出码 0。输出：\nhi",
                        "truncated": false },
        }))).await;

        let r = task.await.unwrap();
        assert!(!r.output.is_error, "补投自愈不算失败");
        assert!(r.output.content.contains("hi"));
        assert_eq!(r.output.summary, "bash ✓（0）");
        assert!(state.tool_calls.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn legacy_unknown_markers_normalize_authoritative_outcome() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "legacy-unknown-normalize");
        let session = test_session();
        state
            .sessions
            .insert("s1".into(), Arc::new(SessionHandle::new(Posture::Agent)));
        let tc = ToolCall {
            id: "legacy-unknown".into(),
            name: "write".into(),
            args: json!({"path":"a", "content":"x"}),
        };
        let task = spawn_dispatch_for_test(&state, &session, tc, empty_test_schema());
        next_tools_rpc(
            &state,
            &mut rx,
            Ok(json!({"callId":"wa-s1-legacy-unknown"})),
        )
        .await;
        next_tools_rpc(
            &state,
            &mut rx,
            Ok(json!({
                "callId":"wa-s1-legacy-unknown", "status":"failed",
                "result": {
                    "isOk": false, "summary":"old", "content":"old unknown", "truncated":false,
                    "outcome":"failure", "errorClass":"outcomeUnknown", "reconcileRequired":true
                }
            })),
        )
        .await;
        let result = task.await.unwrap();
        assert_eq!(result.output.outcome, tools::OUTCOME_UNKNOWN);
        assert_eq!(result.output.error_class.as_deref(), Some("unavailable"));
        assert_eq!(
            result.output.retry_policy.mode,
            RetryMode::ReconcileRequired
        );
        assert_eq!(state.pending_writes.len(), 1);
    }

    /// 对账 unknown：tools 重启后也无法证明原调用未执行，绝不宣称可安全重试。
    #[tokio::test(start_paused = true)]
    async fn dispatch_reconcile_unknown_requires_reconcile_not_retry() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "reconcile-unknown");
        let session = test_session();
        state
            .sessions
            .insert("s1".into(), Arc::new(SessionHandle::new(Posture::Agent)));
        let schema = TurnSchema {
            definitions: vec![],
            risk_map: HashMap::new(),
            effect_map: HashMap::new(),
            registry_version: 0,
        };
        let cancel = CancellationToken::new();
        let tc = ToolCall {
            id: "r3".into(),
            name: "read".into(),
            args: json!({"path": "a"}),
        };

        let st = state.clone();
        let sess = session.clone();
        let sch = schema;
        let c1 = cancel.clone();
        let task = tokio::spawn(async move {
            dispatch_tool(&st, &sess, "t1", &tc, &c1, &sch, true, false).await
        });

        next_tools_rpc(
            &state,
            &mut rx,
            Ok(json!({
                "callId": "wa-s1-r3", "maxDurationSecs": 15,
            })),
        )
        .await;
        // 对账 → {"unknown": true}
        next_tools_rpc(&state, &mut rx, Ok(json!({ "unknown": true }))).await;

        let r = task.await.unwrap();
        assert!(r.output.is_error);
        assert!(
            r.output.content.contains("工具服务重启"),
            "unknown 须快速收敛: {}",
            r.output.content
        );
        assert_eq!(r.output.outcome, tools::OUTCOME_UNKNOWN);
        assert_eq!(
            r.output.error_class.as_deref(),
            Some(tools::ERROR_TRANSPORT)
        );
        assert_eq!(r.output.retry_policy.mode, RetryMode::ReconcileRequired);
        assert!(r.output.reconcile_required);
        assert!(!r.output.content.contains("可直接重试"));
        assert!(!r.output.content.contains("可安全重试"));
        assert!(state.tool_calls.is_empty());
    }

    /// 首投 ACK 传输失败：立即 probe 得 running，保留原等待方续等迟到完成。
    #[tokio::test(start_paused = true)]
    async fn dispatch_ack_failure_immediate_probe_running_then_late_completion() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "ack-probe-running");
        let session = test_session();
        state
            .sessions
            .insert("s1".into(), Arc::new(SessionHandle::new(Posture::Agent)));
        let tc = ToolCall {
            id: "ack-running".into(),
            name: "read".into(),
            args: json!({"path":"a"}),
        };
        let task = spawn_dispatch_for_test(&state, &session, tc, empty_test_schema());

        let (_, first) = next_tools_rpc(&state, &mut rx, Err("call timeout".into())).await;
        assert_eq!(first["callId"], "wa-s1-ack-running");
        assert_ne!(first["probeOnly"], true);
        let (_, probe) = next_tools_rpc(
            &state,
            &mut rx,
            Ok(json!({
                "callId":"wa-s1-ack-running", "status":"running",
            })),
        )
        .await;
        assert_eq!(probe["probeOnly"], true);
        assert_eq!(
            probe["callId"], first["callId"],
            "首投与 probe 必须复用 callId"
        );
        assert_eq!(probe["args"], json!({}));
        assert!(
            state.tool_calls.contains_key("wa-s1-ack-running"),
            "running 后续等，不清理等待方"
        );

        let (_, done) = state.tool_calls.remove("wa-s1-ack-running").unwrap();
        done.send(json!({"result":{"isOk":true,"content":"late ok","summary":"ok"}}))
            .unwrap();
        let result = task.await.unwrap();
        assert!(!result.output.is_error);
        assert_eq!(result.output.content, "late ok");
        assert_eq!(result.output.outcome, tools::OUTCOME_SUCCESS);
    }

    /// 首投 ACK 传输失败：立即 probe 得 terminal+result，补投而不是重试执行。
    #[tokio::test(start_paused = true)]
    async fn dispatch_ack_failure_immediate_probe_terminal_self_heals() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "ack-probe-terminal");
        let session = test_session();
        state
            .sessions
            .insert("s1".into(), Arc::new(SessionHandle::new(Posture::Agent)));
        let tc = ToolCall {
            id: "ack-terminal".into(),
            name: "read".into(),
            args: json!({"path":"a"}),
        };
        let task = spawn_dispatch_for_test(&state, &session, tc, empty_test_schema());

        next_tools_rpc(&state, &mut rx, Err("send to #water-tools failed".into())).await;
        let (_, probe) = next_tools_rpc(
            &state,
            &mut rx,
            Ok(json!({
                "callId":"wa-s1-ack-terminal", "status":"completed", "durationMs":9,
                "result":{
                    "isOk":true, "content":"recovered", "summary":"ok",
                    "outcome":"success", "effect":"readOnly",
                    "retryPolicy":{"mode":"task","reason":"success"},
                },
            })),
        )
        .await;
        assert_eq!(probe["probeOnly"], true);
        let result = task.await.unwrap();
        assert!(!result.output.is_error);
        assert_eq!(result.output.content, "recovered");
        assert_eq!(result.output.outcome, "success");
        assert_eq!(result.output.effect, "readOnly");
        assert_eq!(result.output.retry_policy.mode, RetryMode::AllowAfterFix);
        assert_eq!(result.output.retry_policy.reason, "success");
    }

    /// 首投 ACK 传输失败：立即 probe 得 unknown，返回 outcomeUnknown/reconcileRequired。
    #[tokio::test(start_paused = true)]
    async fn dispatch_ack_failure_immediate_probe_unknown_requires_reconcile() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "ack-probe-unknown");
        let session = test_session();
        state
            .sessions
            .insert("s1".into(), Arc::new(SessionHandle::new(Posture::Agent)));
        let tc = ToolCall {
            id: "ack-unknown".into(),
            name: "read".into(),
            args: json!({"path":"a"}),
        };
        let task = spawn_dispatch_for_test(&state, &session, tc, empty_test_schema());

        next_tools_rpc(&state, &mut rx, Err("call channel closed".into())).await;
        let (_, probe) = next_tools_rpc(&state, &mut rx, Ok(json!({"unknown":true}))).await;
        assert_eq!(probe["probeOnly"], true);
        assert_eq!(probe["callId"], "wa-s1-ack-unknown");
        let result = task.await.unwrap();
        assert!(result.output.is_error);
        assert_eq!(result.output.outcome, tools::OUTCOME_UNKNOWN);
        assert_eq!(
            result.output.error_class.as_deref(),
            Some(tools::ERROR_TRANSPORT)
        );
        assert_eq!(
            result.output.retry_policy.mode,
            RetryMode::ReconcileRequired
        );
        assert!(result.output.reconcile_required);
        assert!(state.pending_writes.is_empty(), "只读工具无需重放闸");
    }

    #[tokio::test(start_paused = true)]
    async fn dispatch_definite_rpc_rejection_skips_probe_and_pending_write() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "ack-definite-reject");
        let session = test_session();
        state
            .sessions
            .insert("s1".into(), Arc::new(SessionHandle::new(Posture::Agent)));
        let tc = ToolCall {
            id: "reject-write".into(),
            name: "write".into(),
            args: json!({"path":"a", "content":"x"}),
        };
        let task = spawn_dispatch_for_test(&state, &session, tc, empty_test_schema());
        next_tools_rpc(&state, &mut rx, Err("-32121: schema invalid".into())).await;
        let result = task.await.unwrap();
        assert_eq!(result.output.outcome, tools::OUTCOME_FAILURE);
        assert_eq!(result.output.error_class.as_deref(), Some("invalidInput"));
        assert_eq!(result.output.retry_policy.mode, RetryMode::AllowAfterFix);
        assert!(state.pending_writes.is_empty());
        assert!(rx.try_recv().is_err(), "明确拒绝不得再发 probeOnly");
    }

    /// 未决写按 session+tool+规范 JSON args 硬拦；解除后同指纹才允许再次首投。
    #[tokio::test(start_paused = true)]
    async fn pending_write_replay_gate_blocks_canonical_replay_and_releases() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "pending-write-gate");
        let session = test_session();
        state
            .sessions
            .insert("s1".into(), Arc::new(SessionHandle::new(Posture::Agent)));
        let first = ToolCall {
            id: "w1".into(),
            name: "write".into(),
            args: json!({"path":"a", "content":"x"}),
        };
        let task = spawn_dispatch_for_test(&state, &session, first, empty_test_schema());
        next_tools_rpc(
            &state,
            &mut rx,
            Ok(json!({"callId":"wa-s1-w1", "maxDurationSecs":15})),
        )
        .await;
        next_tools_rpc(&state, &mut rx, Ok(json!({"unknown":true}))).await;
        let unknown = task.await.unwrap();
        assert!(unknown.output.reconcile_required);
        assert_eq!(state.pending_writes.len(), 1);

        // 对象键顺序不同仍规范化为同一指纹；在 dispatch 内直接返回，绝不再发 tools/call。
        let replay = ToolCall {
            id: "w2".into(),
            name: "write".into(),
            args: json!({"content":"x", "path":"a"}),
        };
        let blocked = dispatch_tool(
            &state,
            &session,
            "t2",
            &replay,
            &CancellationToken::new(),
            &empty_test_schema(),
            true,
            false,
        )
        .await;
        assert!(blocked.output.is_error);
        assert_eq!(
            blocked.output.error_class.as_deref(),
            Some(tools::ERROR_TRANSPORT)
        );
        assert!(blocked.output.content.contains("w1"));
        assert!(blocked.output.content.contains("agent/resolveOutcome"));
        assert!(rx.try_recv().is_err(), "重放闸命中时不得再首投");
        assert_eq!(state.pending_writes.len(), 1);

        let (key, pending) = state.pending_outcome("s1", "w1").unwrap();
        assert_eq!(
            pending.canonical_args,
            canonical_args(&json!({"content":"x","path":"a"}))
        );
        assert!(state.resolve_pending_outcome(&key, "s1", "w1"));
        assert!(state.pending_writes.is_empty());

        // 解除只开放后续显式调用，不自动重放；这里由测试明确发起第三次调用。
        let retry = ToolCall {
            id: "w3".into(),
            name: "write".into(),
            args: json!({"path":"a", "content":"x"}),
        };
        let task = spawn_dispatch_for_test(&state, &session, retry, empty_test_schema());
        let (_, first) = next_tools_rpc(&state, &mut rx, Ok(json!({"callId":"wa-s1-w3"}))).await;
        assert_ne!(first["probeOnly"], true);
        let (_, done) = state.tool_calls.remove("wa-s1-w3").unwrap();
        done.send(json!({"result":{"isOk":true,"content":"ok","summary":"ok"}}))
            .unwrap();
        assert!(!task.await.unwrap().output.is_error);
        assert!(state.pending_writes.is_empty(), "确定成功会清除新指纹");
    }

    /// provider 终态缺 result 与完成通道关闭都不能被包装成可重试失败。
    #[tokio::test(start_paused = true)]
    async fn terminal_without_result_and_closed_channel_are_outcome_unknown() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "terminal-missing-result");
        let session = test_session();
        state
            .sessions
            .insert("s1".into(), Arc::new(SessionHandle::new(Posture::Agent)));
        let tc = ToolCall {
            id: "missing".into(),
            name: "read".into(),
            args: json!({}),
        };
        let task = spawn_dispatch_for_test(&state, &session, tc, empty_test_schema());
        next_tools_rpc(&state, &mut rx, Ok(json!({"callId":"wa-s1-missing"}))).await;
        next_tools_rpc(&state, &mut rx, Ok(json!({"status":"completed"}))).await;
        let missing = task.await.unwrap();
        assert_eq!(
            missing.output.error_class.as_deref(),
            Some(tools::ERROR_TRANSPORT)
        );
        assert!(missing.output.reconcile_required);

        let tc = ToolCall {
            id: "closed".into(),
            name: "read".into(),
            args: json!({}),
        };
        let task = spawn_dispatch_for_test(&state, &session, tc, empty_test_schema());
        next_tools_rpc(&state, &mut rx, Ok(json!({"callId":"wa-s1-closed"}))).await;
        drop(state.tool_calls.remove("wa-s1-closed"));
        let closed = task.await.unwrap();
        assert_eq!(
            closed.output.error_class.as_deref(),
            Some(tools::ERROR_TRANSPORT)
        );
        assert!(closed.output.reconcile_required);
    }

    /// 对账 RPC 连续 3 次不可达 → tools 判崩失败（每次 15s 超时 + 窗口退避）
    #[tokio::test(start_paused = true)]
    async fn dispatch_reconcile_unreachable_thrice_fails() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "reconcile-unreachable");
        let session = test_session();
        state
            .sessions
            .insert("s1".into(), Arc::new(SessionHandle::new(Posture::Agent)));
        let schema = TurnSchema {
            definitions: vec![],
            risk_map: HashMap::new(),
            effect_map: HashMap::new(),
            registry_version: 0,
        };
        let cancel = CancellationToken::new();
        let tc = ToolCall {
            id: "r4".into(),
            name: "read".into(),
            args: json!({"path": "a"}),
        };

        let st = state.clone();
        let sess = session.clone();
        let sch = schema;
        let c1 = cancel.clone();
        let task = tokio::spawn(async move {
            dispatch_tool(&st, &sess, "t1", &tc, &c1, &sch, true, false).await
        });
        // 首投 ack 正常；此后对账 probe 全部不回执 → oneshot 15s 超时 ×3（paused 快进）
        let mut acked = false;
        let mut probes = 0usize;
        while probes < 3 {
            let frame = rx.recv().await.expect("通道关闭");
            // 超时放弃路径发出的 cancel 意图帧（未公开的设计文档 §3.6，Notification 形态）
            // 不是探测请求，跳过
            if frame.header.mode == Some(melon_protocol::FrameMode::Cancel) {
                continue;
            }
            let melon_protocol::Message::Request(req) =
                melon_protocol::Message::from_bytes(&frame.body).unwrap()
            else {
                panic!()
            };
            if req.params.get("probeOnly").and_then(|v| v.as_bool()) == Some(true) {
                probes += 1;
                // 不回执 → oneshot 15s 超时（对账不可达）
            } else if !acked {
                acked = true;
                let id = req.id.as_str().unwrap().to_string();
                assert!(state.rpc.reply_for_test(&id, Ok(json!({"callId": "wa-s1-r4", "maxDurationSecs": 15}))).await);
            }
        }
        let r = task.await.unwrap();
        assert!(r.output.is_error);
        assert!(
            r.output.content.contains("连续对账不可达"),
            "实际: {}",
            r.output.content
        );
        assert_eq!(
            r.output.error_class.as_deref(),
            Some(tools::ERROR_TRANSPORT)
        );
        assert!(r.output.reconcile_required);
        assert!(state.tool_calls.is_empty());
    }

    /// 对账窗口数学：首窗 = max(maxDurationSecs,60)+60；退避 ×2 上限 600s 不收缩
    #[test]
    fn reconcile_window_math() {
        use std::time::Duration;
        // 短工具：15 → 首窗 120（60 兜底 + 60 余量）
        assert_eq!(first_reconcile_window(15), Duration::from_secs(120));
        assert_eq!(first_reconcile_window(120), Duration::from_secs(180));
        // 长 bash：86400 → 首窗 86460
        assert_eq!(first_reconcile_window(86400), Duration::from_secs(86460));
        // 退避：120 → 240 → 480 → 600（封顶）→ 600
        let w = Duration::from_secs(120);
        assert_eq!(next_reconcile_window(w), Duration::from_secs(240));
        assert_eq!(
            next_reconcile_window(Duration::from_secs(240)),
            Duration::from_secs(480)
        );
        assert_eq!(
            next_reconcile_window(Duration::from_secs(480)),
            Duration::from_secs(600)
        );
        assert_eq!(
            next_reconcile_window(Duration::from_secs(600)),
            Duration::from_secs(600)
        );
        // 首窗已超上限（长 bash）不收缩
        assert_eq!(
            next_reconcile_window(Duration::from_secs(86460)),
            Duration::from_secs(86460)
        );
    }

    fn test_state(tx: tokio::sync::mpsc::Sender<melon_protocol::Frame>, tag: &str) -> Arc<State> {
        let dir = std::env::temp_dir().join(format!("water-agent-{tag}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        Arc::new(State {
            session_dirs: dashmap::DashMap::new(),
            agents: dashmap::DashMap::new(),
            task_routes: dashmap::DashMap::new(),
            task_cancels: dashmap::DashMap::new(),
            rpc: crate::rpc::new_rpc(tx.clone()),
            tx,
            llm_streams: dashmap::DashMap::new(),
            tool_calls: dashmap::DashMap::new(),
            pending_writes: dashmap::DashMap::new(),
            builds: dashmap::DashMap::new(),
            sessions: dashmap::DashMap::new(),
            turns: dashmap::DashMap::new(),
            turns_by_call: dashmap::DashMap::new(),
            todos: dashmap::DashMap::new(),
            background_tasks: dashmap::DashMap::new(),
            data_dir: dir,
        })
    }

    fn test_session() -> SessionMeta {
        SessionMeta {
            session_id: "s1".into(),
            root_path: "D:/p".into(),
            additional_roots: Vec::new(),
            title: String::new(),
            posture: Posture::Agent,
            model: "mock/m".into(),
            created_at: 0,
            last_active_at: 0,
            state: "active".into(),
            is_subagent: false,
            parent_id: None,
            agent_target: "#water-agent".into(),
        }
    }

    /// 测试回执适配：Value/Result 直传、&str 视为错误串
    trait RpcReply {
        fn into_reply(self) -> Result<Value, String>;
    }
    impl RpcReply for Value {
        fn into_reply(self) -> Result<Value, String> {
            Ok(self)
        }
    }
    impl RpcReply for Result<Value, String> {
        fn into_reply(self) -> Result<Value, String> {
            self
        }
    }
    impl RpcReply for &str {
        fn into_reply(self) -> Result<Value, String> {
            Err(self.to_string())
        }
    }

    /// 拦截 agent → session 的同步 RPC，并按测试脚本回执，返回 (method, params)。
    /// 任何旧 workspace 直发都会在 target/Request 断言处显式失败。
    async fn next_session_rpc(
        state: &Arc<State>,
        rx: &mut tokio::sync::mpsc::Receiver<melon_protocol::Frame>,
        result: impl RpcReply,
    ) -> (String, Value) {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("等 session RPC 超时")
            .expect("通道关闭");
        assert_eq!(frame.header.target.as_deref(), Some("#water-session"));
        let melon_protocol::Message::Request(req) =
            melon_protocol::Message::from_bytes(&frame.body).unwrap()
        else {
            panic!("应是 session RPC Request")
        };
        let id = req.id.as_str().expect("RPC id 应为字符串").to_string();
        assert!(state.rpc.reply_for_test(&id, result.into_reply()).await, "应有待回执的调用");
        (req.method.clone(), req.params.clone())
    }

    // B+ T2：text 生产协议——首个内容 start（无 itemId），后续 delta 携当前完整
    // 文本（非片段），Final complete；全程无 workspace 直发
    #[tokio::test]
    async fn text_item_production_uses_session_timeline_rpc() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "text-timeline");
        let st = state.clone();
        let task = tokio::spawn(async move {
            let mut item = StreamTextItem::Pending;
            item.push(&st, "s1", "t1", "text", "完整").await;
            item.push(&st, "s1", "t1", "text", "累计文本").await;
            item.finish(&st, "s1", "completed").await;
        });

        let (start_method, start_params) = next_session_rpc(&state, &mut rx, json!({
            "sessionId":"s1","eventSeq":41,"turnId":"t1","kind":"text",
            "phase":"started","revision":0,"payload":{"status":"streaming","content":{"text":""}},"ts":1,
        })).await;
        assert_eq!(start_method, "session/timeline/start");
        assert_eq!(start_params["kind"], "text");
        assert!(start_params.get("itemId").is_none());

        let (delta_method, delta_params) = next_session_rpc(&state, &mut rx, json!({
            "sessionId":"s1","eventSeq":41,"turnId":"t1","kind":"text",
            "phase":"delta","revision":1,"payload":{"status":"streaming","content":{"text":"完整"}},"ts":1,
        })).await;
        assert_eq!(delta_method, "session/timeline/delta");
        assert_eq!(delta_params["eventSeq"], 41);
        assert_eq!(delta_params["revision"], 1);
        assert_eq!(
            delta_params["payload"]["content"]["text"], "完整",
            "首片 delta 即携带当前完整文本"
        );
        let (delta_method, delta_params) = next_session_rpc(&state, &mut rx, json!({
            "sessionId":"s1","eventSeq":41,"turnId":"t1","kind":"text",
            "phase":"delta","revision":2,"payload":{"status":"streaming","content":{"text":"完整累计文本"}},"ts":1,
        })).await;
        assert_eq!(delta_method, "session/timeline/delta");
        assert_eq!(delta_params["revision"], 2);
        assert_eq!(
            delta_params["payload"]["content"]["text"], "完整累计文本",
            "后续 delta 携带累计文本而非片段"
        );

        let (complete_method, complete_params) = next_session_rpc(&state, &mut rx, json!({
            "sessionId":"s1","eventSeq":41,"turnId":"t1","kind":"text",
            "phase":"completed","revision":3,"payload":{"status":"completed","content":{"text":"完整累计文本"}},"ts":1,
        })).await;
        assert_eq!(complete_method, "session/timeline/complete");
        assert_eq!(complete_params["eventSeq"], 41);
        assert_eq!(complete_params["revision"], 3, "completed 是最终 revision");
        assert!(complete_params.get("phase").is_none());
        task.await.unwrap();
        assert!(rx.try_recv().is_err(), "不得再直发旧 workspace 时间线通知");
    }

    // started 失败不生产后续 delta：start RPC 失败后本逻辑条目停产，
    // 后续片段不重试 start、不发 delta（不旁路）
    #[tokio::test]
    async fn stream_text_start_failure_stops_production() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "text-start-fail");
        let st = state.clone();
        let task = tokio::spawn(async move {
            let mut item = StreamTextItem::Pending;
            item.push(&st, "s1", "t1", "text", "第一段").await;
            item.push(&st, "s1", "t1", "text", "第二段").await;
            item.finish(&st, "s1", "completed").await;
        });
        let (m, _) = next_session_rpc(&state, &mut rx, Err("session down".into())).await;
        assert_eq!(m, "session/timeline/start");
        task.await.unwrap();
        assert!(
            rx.try_recv().is_err(),
            "start 失败后不得再有 delta/complete RPC"
        );
    }

    // 工具时间线：调度前 start（声明顺序由调用方保证）；completed RPC 严格发生在
    // 账本 append 成功之后；payload 保留 toolUseId/tool/args/result/approval/images
    #[tokio::test]
    async fn tool_item_completes_via_session_after_ledger_append() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "tool-timeline");
        let session = test_session();
        let st = state.clone();
        let sess = session.clone();
        let task = tokio::spawn(async move {
            let tc = ToolCall {
                id: "tool-use-1".into(),
                name: "computer_screenshot".into(),
                args: json!({"display":1}),
            };
            let started = timeline_client::start(
                &st,
                "s1",
                Some("t1"),
                "toolCall",
                json!({"status":"streaming","content":{
                    "toolUseId": tc.id, "tool": tc.name, "args": tc.args, "risk": "b",
                }}),
            )
            .await
            .unwrap();
            let result = OneToolResult {
                output: ToolOutput {
                    content: "截图完成".into(),
                    is_error: false,
                    summary: "ok".into(),
                    truncated: false,
                    error_class: None,
                    images: vec![ImageRef {
                        path: "C:\\shots\\1.png".into(),
                        media_type: "image/png".into(),
                        width: 800,
                        height: 600,
                    }],
                    outcome: tools::OUTCOME_SUCCESS.into(),
                    retry_policy: RetryPolicy::task("success"),
                    effect: tools::EFFECT_READ_ONLY.into(),
                    reconcile_required: false,
                    // 展示通道 meta（M4）：随时间线结果落进 result.meta；不进消息轨行
                    meta: Some(json!({"subagent": {"subSessionId": "sub-1", "sourceTurnId": "p-turn-1"}})),
                    yld: None,
                },
                risk: Risk::B,
                approval: Some(json!({"decision":"allow"})),
                checkpoint_id: Some("cp-1".into()),
            };
            let mut item = Some(started);
            emit_tool_result(&st, &sess, "t1", &tc, &mut item, &result).await;
        });

        let (start_method, start_params) = next_session_rpc(
            &state,
            &mut rx,
            json!({
                "sessionId":"s1","eventSeq":52,"turnId":"t1","kind":"toolCall",
                "phase":"started","revision":0,"payload":{},"ts":1,
            }),
        )
        .await;
        assert_eq!(start_method, "session/timeline/start");
        assert_eq!(start_params["kind"], "toolCall");
        assert!(start_params.get("itemId").is_none());

        let (append_method, append_params) =
            next_session_rpc(&state, &mut rx, json!({"fromSeq":3,"toSeq":3})).await;
        assert_eq!(append_method, "session/append");
        let message = &append_params["entries"][0]["line"];
        assert_eq!(message["outcome"], tools::OUTCOME_SUCCESS);
        assert_eq!(message["effect"], tools::EFFECT_READ_ONLY);
        assert_eq!(message["retryPolicy"]["mode"], "allowAfterFix");
        assert_eq!(message["reconcileRequired"], false);
        let trace = &append_params["entries"][1]["event"];
        assert_eq!(trace["op"], "toolResult");
        assert_eq!(trace["outcome"], tools::OUTCOME_SUCCESS);
        assert_eq!(trace["effect"], tools::EFFECT_READ_ONLY);
        assert_eq!(trace["retryPolicy"]["mode"], "allowAfterFix");
        assert_eq!(trace["reconcileRequired"], false);
        let (complete_method, complete_params) = next_session_rpc(
            &state,
            &mut rx,
            json!({
                "sessionId":"s1","eventSeq":52,"turnId":"t1","kind":"toolCall",
                "phase":"completed","revision":1,"payload":{},"ts":1,
            }),
        )
        .await;
        assert_eq!(
            complete_method, "session/timeline/complete",
            "completed 必须在账本 append 之后"
        );
        assert_eq!(complete_params["eventSeq"], 52);
        assert_eq!(
            complete_params["payload"]["content"]["toolUseId"],
            "tool-use-1"
        );
        assert_eq!(
            complete_params["payload"]["content"]["tool"],
            "computer_screenshot"
        );
        assert_eq!(complete_params["payload"]["content"]["args"]["display"], 1);
        assert_eq!(
            complete_params["payload"]["content"]["result"]["summary"],
            "ok"
        );
        assert_eq!(
            complete_params["payload"]["content"]["result"]["outcome"],
            tools::OUTCOME_SUCCESS
        );
        assert_eq!(
            complete_params["payload"]["content"]["result"]["effect"],
            tools::EFFECT_READ_ONLY
        );
        assert_eq!(
            complete_params["payload"]["content"]["approval"]["decision"],
            "allow"
        );
        assert_eq!(
            complete_params["payload"]["content"]["result"]["images"][0]["path"],
            "C:\\shots\\1.png"
        );
        // 结构化 meta 只进时间线结果（展示通道）；消息轨行（模型语料载体）不带
        assert_eq!(complete_params["payload"]["content"]["result"]["meta"],
            json!({"subagent": {"subSessionId": "sub-1", "sourceTurnId": "p-turn-1"}}));
        assert!(message.get("meta").is_none(), "消息轨行不得携带 meta");
        assert!(complete_params.get("phase").is_none());
        task.await.unwrap();
        assert!(rx.try_recv().is_err(), "工具时间线不得回退 workspace 直发");
    }

    // 账本 append 失败 → 不发 timeline complete（不旁路；条目保持 streaming 由快照收敛）
    #[tokio::test]
    async fn tool_item_ledger_failure_skips_timeline_complete() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "tool-append-fail");
        let session = test_session();
        let st = state.clone();
        let sess = session.clone();
        let task = tokio::spawn(async move {
            let tc = ToolCall {
                id: "tu9".into(),
                name: "read".into(),
                args: json!({"path":"a"}),
            };
            let started = timeline_client::start(&st, "s1", Some("t1"), "toolCall", json!({}))
                .await
                .unwrap();
            let result = OneToolResult::from_output(ToolOutput {
                content: "ok".into(),
                is_error: false,
                summary: "ok".into(),
                truncated: false,
                error_class: None,
                images: vec![],
                outcome: tools::OUTCOME_SUCCESS.into(),
                retry_policy: RetryPolicy::task("success"),
                effect: tools::EFFECT_READ_ONLY.into(),
                reconcile_required: false,
                meta: None,
                yld: None,
            });
            let mut item = Some(started);
            emit_tool_result(&st, &sess, "t1", &tc, &mut item, &result).await;
        });
        next_session_rpc(
            &state,
            &mut rx,
            json!({
                "sessionId":"s1","eventSeq":7,"turnId":"t1","kind":"toolCall",
                "phase":"started","revision":0,"payload":{},"ts":1,
            }),
        )
        .await;
        let (m, _) =
            next_session_rpc(&state, &mut rx, Err("-32110: session not found".into())).await;
        assert_eq!(m, "session/append");
        task.await.unwrap();
        assert!(
            rx.try_recv().is_err(),
            "append 失败后不得发 timeline complete"
        );
    }

    // 失败形态 → 重试判定输入：agent 自判停滞按瞬态（-32096 retryable）；
    // water-llm 错误原样透传 retryable/retry_after；取消不可重试
    #[test]
    fn stream_failure_parts_mapping() {
        let (code, msg, retryable, ra) = StreamFailure::Stalled {
            message: "llm 流超时（300s 无事件）".into(),
        }
        .parts();
        assert_eq!(code, crate::core::retry::AGENT_STREAM_FAILURE_CODE);
        assert!(retryable, "停滞按瞬态处理（可重试）");
        assert!(msg.contains("300s"));
        assert_eq!(ra, None);

        let (code, _, retryable, ra) = StreamFailure::LlmError {
            code: -32083,
            message: "rate limited".into(),
            retryable: true,
            retry_after_ms: Some(2500),
        }
        .parts();
        assert_eq!((code, retryable, ra), (-32083, true, Some(2500)));

        let (code, _, retryable, _) = StreamFailure::LlmError {
            code: -32082,
            message: "invalid credential".into(),
            retryable: false,
            retry_after_ms: None,
        }
        .parts();
        assert_eq!((code, retryable), (-32082, false), "鉴权失败不可重试");

        let (_, _, retryable, _) = StreamFailure::Cancelled.parts();
        assert!(!retryable);
    }

    // 悬空 item 收口：以给定终态 complete、已流出文本保留；Pending（无在途条目）
    // 不发任何 RPC（前端 status!=streaming 去光标）
    #[tokio::test]
    async fn close_partial_item_completes_with_status_and_keeps_text() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "close-partial");
        let st = state.clone();

        let mut idle = StreamTextItem::Pending;
        idle.finish(&st, "s1", "cancelled").await;
        assert!(rx.try_recv().is_err(), "无在途条目不发 RPC");

        let st2 = state.clone();
        let task = tokio::spawn(async move {
            let mut item = StreamTextItem::Pending;
            item.push(&st2, "s1", "t1", "thinking", "部分已流出的思考")
                .await;
            item.finish(&st2, "s1", "cancelled").await;
        });
        next_session_rpc(
            &state,
            &mut rx,
            json!({
                "sessionId":"s1","eventSeq":33,"turnId":"t1","kind":"thinking",
                "phase":"started","revision":0,"payload":{},"ts":1,
            }),
        )
        .await;
        let (m, _) = next_session_rpc(
            &state,
            &mut rx,
            json!({
                "sessionId":"s1","eventSeq":33,"turnId":"t1","kind":"thinking",
                "phase":"delta","revision":1,"payload":{},"ts":1,
            }),
        )
        .await;
        assert_eq!(m, "session/timeline/delta");
        let (m, p) = next_session_rpc(
            &state,
            &mut rx,
            json!({
                "sessionId":"s1","eventSeq":33,"turnId":"t1","kind":"thinking",
                "phase":"completed","revision":2,"payload":{},"ts":1,
            }),
        )
        .await;
        assert_eq!(m, "session/timeline/complete");
        assert_eq!(p["eventSeq"], 33);
        assert_eq!(p["payload"]["status"], "cancelled");
        assert_eq!(
            p["payload"]["content"]["text"], "部分已流出的思考",
            "已流出文本保留在终态载荷"
        );
        task.await.unwrap();
    }

    // 重试通知与 error 条目（B+ T2：kind=notice/error 一次性 completed 登记；
    // llmRetry 字段与旧 onSessionEvent 载荷一致 + noticeKind 前缀）；
    // error retryable 如实置位（此前硬编码 false）
    #[tokio::test]
    async fn retry_notice_and_error_item_wire_shape() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "retry-notice");
        let session = test_session();
        let st = state.clone();
        let sess = session.clone();
        let task = tokio::spawn(async move {
            emit_retry_notice(
                &st,
                &sess,
                "t1",
                1,
                -32085,
                "stream interrupted: HTTP 503",
                std::time::Duration::from_millis(1000),
            )
            .await;
            emit_error_item(
                &st,
                &sess,
                "t1",
                -32085,
                "stream interrupted（已自动重试 2 次仍失败）",
                true,
            )
            .await;
            emit_error_item(&st, &sess, "t1", -32096, "context/build 失败: x", false).await;
        });

        // llmRetry → kind=notice 一次性条目（start+complete）
        let (m, p) = next_session_rpc(
            &state,
            &mut rx,
            json!({
                "sessionId":"s1","eventSeq":61,"turnId":"t1","kind":"notice",
                "phase":"started","revision":0,"payload":{},"ts":1,
            }),
        )
        .await;
        assert_eq!(m, "session/timeline/start");
        assert_eq!(p["kind"], "notice");
        let (m, p) = next_session_rpc(
            &state,
            &mut rx,
            json!({
                "sessionId":"s1","eventSeq":61,"turnId":"t1","kind":"notice",
                "phase":"completed","revision":1,"payload":{},"ts":1,
            }),
        )
        .await;
        assert_eq!(m, "session/timeline/complete");
        assert_eq!(p["payload"]["content"]["noticeKind"], "llmRetry");
        assert_eq!(p["payload"]["content"]["attempt"], 1);
        assert_eq!(
            p["payload"]["content"]["maxAttempts"],
            crate::core::retry::MAX_ATTEMPTS
        );
        assert_eq!(p["payload"]["content"]["code"], -32085);
        assert_eq!(p["payload"]["content"]["delayMs"], 1000);
        assert!(p["payload"]["content"]["message"]
            .as_str()
            .unwrap()
            .contains("503"));

        // error 条目：code/message/retryable 如实
        next_session_rpc(
            &state,
            &mut rx,
            json!({
                "sessionId":"s1","eventSeq":62,"turnId":"t1","kind":"error",
                "phase":"started","revision":0,"payload":{},"ts":1,
            }),
        )
        .await;
        let (m, p) = next_session_rpc(
            &state,
            &mut rx,
            json!({
                "sessionId":"s1","eventSeq":62,"turnId":"t1","kind":"error",
                "phase":"completed","revision":1,"payload":{},"ts":1,
            }),
        )
        .await;
        assert_eq!(m, "session/timeline/complete");
        assert_eq!(p["payload"]["status"], "failed");
        assert_eq!(p["payload"]["content"]["code"], -32085);
        assert_eq!(
            p["payload"]["content"]["retryable"], true,
            "此前硬编码 false"
        );
        assert!(p["payload"]["content"]["message"]
            .as_str()
            .unwrap()
            .contains("已自动重试 2 次"));

        // 配置类错误仍 retryable=false
        next_session_rpc(
            &state,
            &mut rx,
            json!({
                "sessionId":"s1","eventSeq":63,"turnId":"t1","kind":"error",
                "phase":"started","revision":0,"payload":{},"ts":1,
            }),
        )
        .await;
        let (m, p) = next_session_rpc(
            &state,
            &mut rx,
            json!({
                "sessionId":"s1","eventSeq":63,"turnId":"t1","kind":"error",
                "phase":"completed","revision":1,"payload":{},"ts":1,
            }),
        )
        .await;
        assert_eq!(m, "session/timeline/complete");
        assert_eq!(p["payload"]["content"]["retryable"], false);
        task.await.unwrap();
        assert!(rx.try_recv().is_err(), "notice/error 不走 workspace 直发");
    }

    // 14D flow 终态发布保留（独立职责非旁路）：shape=water-v1 不变；
    // 无 callId 的普通会话 turn 不发布
    #[tokio::test]
    async fn turn_terminal_mq_publish_keeps_water_v1_shape() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "mq-shape");
        let session = test_session();
        let outcome = TurnOutcome {
            stop_reason: "end_turn".into(),
            usage: json!({"inputTokens": 10}),
            needs_input: None,
        };

        let st = state.clone();
        let sess = session.clone();
        let oc = TurnOutcome {
            stop_reason: outcome.stop_reason.clone(),
            usage: outcome.usage.clone(),
            needs_input: None,
        };
        let task = tokio::spawn(async move {
            publish_turn_terminal_for_call(&st, &sess, "t1", &oc, Some("flowrun-1:agent")).await;
        });
        // 末条 assistant 文本提取（session/getEntries）→ 空历史
        let (m, _) = next_session_rpc(&state, &mut rx, json!({"entries": []})).await;
        assert_eq!(m, "session/getEntries");
        // mq 发布帧定向 #core-mq
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("等 mq 帧超时")
            .expect("通道关闭");
        assert_eq!(frame.header.target.as_deref(), Some("#core-mq"));
        let melon_protocol::Message::Request(req) =
            melon_protocol::Message::from_bytes(&frame.body).unwrap()
        else {
            panic!("应是 Request")
        };
        assert_eq!(req.method, "mq/publish");
        assert_eq!(req.params["topic"], "#water-agent/events");
        assert_eq!(req.params["payload"]["shape"], "water-v1", "flow 契约不变");
        assert_eq!(req.params["payload"]["callId"], "flowrun-1:agent");
        assert_eq!(req.params["payload"]["verdict"]["status"], "completed");
        assert_eq!(req.params["payload"]["verdict"]["usage"]["inputTokens"], 10);
        let id = req.id.as_str().unwrap().to_string();
        assert!(state.rpc.reply_for_test(&id, Ok(json!(true))).await, "应有待回执的调用");
        task.await.unwrap();

        // 无 callId：不发布
        publish_turn_terminal_for_call(&state, &session, "t2", &outcome, None).await;
        assert!(rx.try_recv().is_err(), "无 callId 不发布 mq");
    }

    // 停滞收口：llm/chatCancel 定向 #water-llm 携 streamId；RPC 失败不 panic（best-effort）
    #[tokio::test]
    async fn cancel_llm_stream_targets_water_llm_and_tolerates_failure() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "cancel-stream");
        let st = state.clone();
        let task = tokio::spawn(async move { cancel_llm_stream(&st, "stream-x").await });
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("等帧超时")
            .expect("通道关闭");
        assert_eq!(frame.header.target.as_deref(), Some("#water-llm"));
        let melon_protocol::Message::Request(req) =
            melon_protocol::Message::from_bytes(&frame.body).unwrap()
        else {
            panic!("应是 Request")
        };
        assert_eq!(req.method, "llm/chatCancel");
        assert_eq!(req.params["streamId"], "stream-x");
        // 回一个错误：收口失败只记日志，调用方正常返回
        let id = req.id.as_str().unwrap().to_string();
        assert!(state.rpc.reply_for_test(&id, Err("boom".into())).await, "应有待回执的调用");
        task.await.unwrap();
    }

    // 终审 Important#1：steer 插话登记时间线——drain 循环内每条 steered 文本在
    // 账本 append 成功后登记 kind=user 的一次性 completed 条目（payload 镜像
    // session/submit 的 user 形状 + content.source=steer）。修复前只落账本：
    // 实时不可见、重开（getTimeline）也不可见。
    #[tokio::test]
    async fn steer_drain_registers_user_entries_in_timeline() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "steer-timeline");
        let handle = Arc::new(SessionHandle::new(Posture::Agent));
        handle.inbox.lock().unwrap().push_steer("补充要求甲".into());
        handle.inbox.lock().unwrap().push_steer("补充要求乙".into());

        let st = state.clone();
        let h = handle.clone();
        let task = tokio::spawn(async move {
            drain_steer(&st, "s1", "t1", &h).await;
        });

        // 账本先行（不变量①：append 成功后才登记时间线）
        let (append_method, append_params) =
            next_session_rpc(&state, &mut rx, json!({"fromSeq":4,"toSeq":5})).await;
        assert_eq!(append_method, "session/append");
        let entries = append_params["entries"].as_array().unwrap();
        let texts: Vec<&str> = entries
            .iter()
            .filter_map(|e| e["line"]["text"].as_str())
            .collect();
        assert_eq!(
            texts,
            vec!["[steer] 补充要求甲", "[steer] 补充要求乙"],
            "两条插话各一行（[steer] 前缀）"
        );
        assert!(
            entries.iter().any(|e| e["event"]["op"] == "steer"),
            "steer trace 随行"
        );

        // 每条插话一个 user 条目（start 携完整载荷 + complete 定终态）
        for (i, text) in ["补充要求甲", "补充要求乙"].iter().enumerate() {
            let (m, p) = next_session_rpc(
                &state,
                &mut rx,
                json!({
                    "sessionId":"s1","eventSeq":10 + i,"turnId":"t1","kind":"user",
                    "phase":"started","revision":0,"payload":{},"ts":1,
                }),
            )
            .await;
            assert_eq!(m, "session/timeline/start");
            assert_eq!(p["kind"], "user");
            assert_eq!(p["turnId"], "t1");
            assert_eq!(
                p["payload"]["status"], "completed",
                "start 已携完整载荷（user 一次性条目）"
            );
            assert_eq!(
                p["payload"]["content"]["text"], *text,
                "timeline 文本为插话原文"
            );
            assert_eq!(
                p["payload"]["content"]["source"], "steer",
                "source 标注来源"
            );
            let (m, p) = next_session_rpc(
                &state,
                &mut rx,
                json!({
                    "sessionId":"s1","eventSeq":10 + i,"turnId":"t1","kind":"user",
                    "phase":"completed","revision":1,"payload":{},"ts":1,
                }),
            )
            .await;
            assert_eq!(m, "session/timeline/complete");
            assert_eq!(p["eventSeq"], 10 + i);
            assert_eq!(p["revision"], 1, "completed 是最终 revision");
            assert_eq!(p["payload"]["content"]["source"], "steer");
        }
        task.await.unwrap();
        assert!(rx.try_recv().is_err(), "steer 登记后无多余 RPC");
    }

    // 终审 Important#1（账本失败分支）：append 失败不登记时间线（不变量①——
    // 不旁路、条目由快照收敛）
    #[tokio::test]
    async fn steer_drain_skips_timeline_when_ledger_append_fails() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "steer-append-fail");
        let handle = Arc::new(SessionHandle::new(Posture::Agent));
        handle.inbox.lock().unwrap().push_steer("插话".into());

        let st = state.clone();
        let h = handle.clone();
        let task = tokio::spawn(async move {
            drain_steer(&st, "s1", "t1", &h).await;
        });
        let (m, _) =
            next_session_rpc(&state, &mut rx, Err("-32110: session not found".into())).await;
        assert_eq!(m, "session/append");
        task.await.unwrap();
        assert!(rx.try_recv().is_err(), "append 失败后不得登记时间线条目");
    }

    // ── Phase 2a：受众可见性 / 让渡信号（内部计划 §5.2）──

    /// 受众可见性：audience=all 受 tools.allow 裁剪（空=全量；旧 tools/list 无字段=all）；
    /// subagent / session 属协议面——只按受众可见、不被 allow 裁剪（带显式白名单的
    /// spawned 定义照常拿到 subagent_request_input）；未知受众值保守不可见
    #[test]
    fn tool_visible_audience_matrix() {
        let ask = json!({"name": "subagent_request_input", "audience": "subagent"});
        let user_request = json!({"name": "user_request", "audience": "session"});
        let read = json!({"name": "read"});
        let bash = json!({"name": "bash", "audience": "all"});
        let odd = json!({"name": "x", "audience": "everyone"});
        let empty: Vec<String> = vec![];
        let ro: Vec<String> = vec!["read".into()];
        // 子代理（spawned 定义；含 explore / plan-spawned 这类带显式白名单的形态）
        assert!(tool_visible(&ask, &empty, true));
        assert!(tool_visible(&ask, &ro, true), "协议面不受 allow 裁剪");
        assert!(!tool_visible(&user_request, &empty, true), "会话级工具对子代理不可见");
        assert!(tool_visible(&read, &empty, true));
        assert!(!tool_visible(&bash, &ro, true), "all 仍受 allow 裁剪");
        // 会话级（主代理）：allow 为空=全量面，仍看不到 subagent 受众工具
        assert!(!tool_visible(&ask, &empty, false), "主代理不可见——allow 为空也拿不到");
        assert!(tool_visible(&user_request, &ro, false), "会话级协议面不受 allow 裁剪");
        assert!(!tool_visible(&bash, &ro, false));
        assert!(tool_visible(&read, &ro, false));
        assert!(tool_visible(&read, &empty, false));
        // 未知受众：两侧都不可见
        assert!(!tool_visible(&odd, &empty, false));
        assert!(!tool_visible(&odd, &empty, true));
    }

    /// turn 工具表按受众裁剪：会话级（allow 空）拿到 all + session 工具、拿不到
    /// subagent 工具；子代理（显式白名单 [read]）拿到 read + subagent 协议面工具，
    /// 拿不到 session 工具与其余 all 工具；registryVersion 照常带入
    #[tokio::test]
    async fn turn_schema_filters_by_audience() {
        let list = json!({
            "registryVersion": 3,
            "tools": [
                {"name":"read", "description":"r", "parametersSchema":{"type":"object"},
                 "risk":{"level":"a"}, "effect":"readOnly"},
                {"name":"subagent_request_input", "description":"q", "parametersSchema":{"type":"object"},
                 "risk":{"level":"a"}, "effect":"readOnly", "audience":"subagent"},
                {"name":"user_request", "description":"u", "parametersSchema":{"type":"object"},
                 "risk":{"level":"a"}, "audience":"session"},
                {"name":"bash", "description":"b", "parametersSchema":{"type":"object"},
                 "risk":{"level":"c"}},
            ],
        });
        let names = |schema: &TurnSchema| {
            schema.definitions.iter().map(|d| d.name.clone()).collect::<Vec<_>>()
        };
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "audience-session");
        let st = state.clone();
        let task = tokio::spawn(async move { build_turn_schema(&st, &[], false).await });
        next_tools_rpc(&state, &mut rx, Ok(list.clone())).await;
        let schema = task.await.unwrap();
        assert_eq!(names(&schema), vec!["read", "user_request", "bash"]);
        assert_eq!(schema.registry_version, 3);
        assert_eq!(schema.effect_map.get("read").map(String::as_str), Some("readOnly"));

        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "audience-subagent");
        let st = state.clone();
        let task = tokio::spawn(async move { build_turn_schema(&st, &["read".to_string()], true).await });
        next_tools_rpc(&state, &mut rx, Ok(list)).await;
        let schema = task.await.unwrap();
        assert_eq!(names(&schema), vec!["read", "subagent_request_input"]);
    }

    /// 让渡信号解析（§5.2 步骤 3）：onToolCompleted 载荷 result.yield.needsInput 对象进
    /// ToolOutput.yld——结果本身仍是成功（isError=false，toolUse/toolResult 配对合法）；
    /// 子代理标志随 tools/call 透传（执行端硬拒依据）；时间线结果 result.yield 随行持久
    #[tokio::test]
    async fn dispatch_result_yield_needs_input_parsed() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "yield-parse");
        let session = test_session();
        state
            .sessions
            .insert("s1".into(), Arc::new(SessionHandle::new(Posture::Agent)));
        let schema = empty_test_schema();
        let cancel = CancellationToken::new();
        let tc = ToolCall {
            id: "y1".into(),
            name: "subagent_request_input".into(),
            args: json!({}),
        };
        let st = state.clone();
        let sess = session.clone();
        let sch = schema;
        let c1 = cancel.clone();
        let task = tokio::spawn(async move {
            dispatch_tool(&st, &sess, "t1", &tc, &c1, &sch, false, true).await
        });
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("等帧超时")
            .expect("通道关闭");
        let melon_protocol::Message::Request(req) =
            melon_protocol::Message::from_bytes(&frame.body).unwrap()
        else {
            panic!("应是 Request")
        };
        assert_eq!(req.method, "tools/call");
        assert_eq!(req.params["subagent"], true, "子代理标志随链透传");
        let id = req.id.as_str().expect("id 应为字符串").to_string();
        assert!(state.rpc.reply_for_test(&id, Ok(json!(true))).await, "应有待回执的调用");
        let (_, done) = state
            .tool_calls
            .remove("wa-s1-y1")
            .expect("tool_calls 应有待回投项");
        let need = json!({
            "summary": "两种迁移方案需确认",
            "question": {"kind": "choice", "title": "采用哪种迁移方案？"},
        });
        done.send(json!({
            "callId": "wa-s1-y1",
            "result": {
                "isOk": true, "content": "已将待确认问题提交主代理", "summary": "等待主代理确认",
                "yield": {"needsInput": need},
            },
        }))
        .unwrap();
        let r = task.await.unwrap();
        assert!(!r.output.is_error, "让渡结果按成功回喂");
        assert_eq!(r.output.yld, Some(json!({"needsInput": need})));
        assert_eq!(
            build_result_json(&r.output)["yield"]["needsInput"]["summary"],
            "两种迁移方案需确认"
        );
    }

    /// 让渡提取：按声明序取首个形状完整的 needsInput（summary 非空字符串 + question
    /// 对象；坏形状跳过继续找）；yield 非对象 / needsInput 形状不全 / 无让渡 → None
    /// （坏形状不让 turn 误收敛）
    #[test]
    fn yielded_needs_input_picks_first_well_formed() {
        let with_yield = |yld: Option<Value>| OneToolResult::from_output(ToolOutput {
            yld,
            ..ToolOutput::ok("ok", "s")
        });
        let need = json!({"summary": "s", "question": {"kind": "confirm", "title": "继续？"}});
        assert_eq!(
            yielded_needs_input([with_yield(None), with_yield(Some(json!({"needsInput": need})))].iter()),
            Some(need.clone())
        );
        assert!(yielded_needs_input([with_yield(None)].iter()).is_none());
        assert!(yielded_needs_input([with_yield(Some(json!("not-object")))].iter()).is_none());
        assert!(yielded_needs_input([with_yield(Some(json!({"other": need})))].iter()).is_none());
        assert!(yielded_needs_input([with_yield(Some(json!({"needsInput": "x"})))].iter()).is_none());
        // 形状不全（summary 缺失/空白/非字符串，question 缺失/非对象）→ None
        for bad in [
            json!({"question": {"kind": "input", "title": "t"}}),
            json!({"summary": "   ", "question": {"kind": "input", "title": "t"}}),
            json!({"summary": 7, "question": {"kind": "input", "title": "t"}}),
            json!({"summary": "s"}),
            json!({"summary": "s", "question": "请选择"}),
        ] {
            assert!(yielded_needs_input([with_yield(Some(json!({"needsInput": bad})))].iter()).is_none(), "{bad}");
        }
        // 坏形状在前不遮挡后面的完整让渡
        assert_eq!(
            yielded_needs_input([
                with_yield(Some(json!({"needsInput": json!({"summary": "s"})}))),
                with_yield(Some(json!({"needsInput": need}))),
            ].iter()),
            Some(need)
        );
    }

    /// 让渡收敛闸（执行端硬拒之外的第二道）：仅子代理 turn 收敛；会话级主 turn 收到
    /// yield.needsInput（第三方 provider 回调工具）当普通结果——不截断主 turn
    #[test]
    fn yield_converges_only_in_subagent_turn() {
        let need = json!({"summary": "s", "question": {"kind": "confirm", "title": "继续？"}});
        assert_eq!(yield_converges(true, Some(need.clone())), Some(need.clone()));
        assert_eq!(yield_converges(false, Some(need)), None, "主 turn 不因让渡收敛");
        assert_eq!(yield_converges(true, None), None);
    }

    /// diagnose 注入正文：待确认报告 = 请求摘要 + 问题块 + 「无续作句柄」指引（不让
    /// 待确认伪装成完整诊断报告）；失败/空产出/正常报告三支既有行为不变
    #[test]
    fn diagnose_inject_text_handles_needs_input() {
        let outcome = |stop_reason: &str, output: &str, failed: bool, question: Option<Value>| {
            crate::core::subagent::SubagentOutcome {
                output: output.into(),
                stop_reason: stop_reason.into(),
                sub_session_id: None,
                failed,
                context_mode: crate::core::subagent::CONTEXT_ISOLATED.into(),
                source_turn_id: None,
                agent: "diagnose".into(),
                question,
            }
        };
        let text = diagnose_inject_text(&outcome(
            "needs_input", "需要确认是否清空 node_modules 重装", false,
            Some(json!({"kind": "confirm", "title": "删除 node_modules 并重装依赖？"})),
        ))
        .expect("待确认报告应注入");
        assert!(text.starts_with("[diagnose] 诊断子代理需要裁决"), "{text}");
        assert!(text.contains("需要确认是否清空 node_modules 重装"), "{text}");
        assert!(text.contains("问题（确认）：删除 node_modules 并重装依赖？"), "{text}");
        assert!(text.contains("无续作句柄"), "{text}");
        assert!(!text.contains("环境诊断报告"), "不伪装成完整诊断报告：{text}");
        // question 缺失（防御）：仍是指引 + 摘要，不 panic、不冒充完整报告
        let bare = diagnose_inject_text(&outcome("needs_input", "待确认", false, None)).unwrap();
        assert!(bare.contains("待确认") && bare.contains("无续作句柄"), "{bare}");
        // 既有三支不变
        assert!(diagnose_inject_text(&outcome("end_turn", "  ", false, None)).is_none(), "空产出不注入");
        assert!(diagnose_inject_text(&outcome("error", "回调失败", true, None)).unwrap().contains("诊断子代理执行失败"));
        assert!(diagnose_inject_text(&outcome("end_turn", "根因：…", false, None)).unwrap().contains("环境诊断报告"));
    }

    /// needs_input 的 mq verdict（§6.3）：终态但可续跑 → status=completed、stopReason
    /// 保留、summary=请求摘要（让渡 turn 无末条 assistant 文本）；shape 仍为 water-v1
    #[tokio::test]
    async fn turn_terminal_mq_needs_input_is_completed_with_summary() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let state = test_state(tx, "mq-needs-input");
        let session = test_session();
        let st = state.clone();
        let sess = session.clone();
        let oc = TurnOutcome {
            stop_reason: "needs_input".into(),
            usage: json!({"inputTokens": 10}),
            needs_input: Some(json!({
                "summary": "需要确认迁移方案",
                "question": {"kind": "choice", "title": "采用哪种迁移方案？"},
            })),
        };
        let task = tokio::spawn(async move {
            publish_turn_terminal_for_call(&st, &sess, "t1", &oc, Some("flowrun-2:agent")).await;
        });
        let (m, _) = next_session_rpc(&state, &mut rx, json!({"entries": []})).await;
        assert_eq!(m, "session/getEntries");
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("等 mq 帧超时")
            .expect("通道关闭");
        let melon_protocol::Message::Request(req) =
            melon_protocol::Message::from_bytes(&frame.body).unwrap()
        else {
            panic!("应是 Request")
        };
        assert_eq!(req.method, "mq/publish");
        assert_eq!(req.params["payload"]["shape"], "water-v1", "flow 契约不变");
        assert_eq!(req.params["payload"]["verdict"]["status"], "completed", "待确认不是失败");
        assert_eq!(req.params["payload"]["verdict"]["stopReason"], "needs_input");
        assert_eq!(req.params["payload"]["verdict"]["summary"], "需要确认迁移方案");
        let id = req.id.as_str().unwrap().to_string();
        assert!(state.rpc.reply_for_test(&id, Ok(json!(true))).await, "应有待回执的调用");
        task.await.unwrap();
    }
}
