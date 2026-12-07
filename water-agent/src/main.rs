// #water-agent - Agent Harness 核心（SP1 拆分后薄 loop 形态）
// 账本在 #water-session（经 ledger_client）；工具执行在 #water-tools（tools/call 异步）；
// 本进程留守：turn 状态机/双循环/熔断/子代理/时间线生产（经 timeline_client）+
// 私有工具（task/memory/skill）。B+ T2：前端时间线不再直发，统一经 session。
//
// 同步 RPC 的调用核心与响应侧上下文是 melon-rpc（State.rpc，挂起表在核心里）；
// 收帧循环见 main 末尾。
//
// 插件间 pending 表两类：
//   llm_streams — llm/onDelta|onFinal|onError → mpsc 流（loop sampling 内循环消费）
//   tool_calls  — tools/onToolCompleted → oneshot（builtin 工具完成等待）

use std::sync::Arc;

use dashmap::DashMap;
use futures::{SinkExt, StreamExt};
use melon_protocol::{Codec, Frame};
use melon_rpc::Inbound;
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot};
use tokio_util::codec::{FramedRead, FramedWrite};
use tokio_util::sync::CancellationToken;

mod checkpoint;
mod core;
mod handlers;
mod ledger_client;
mod notify;
mod protocol;
mod rpc;
mod task_exec;
mod timeline_client;
mod todo_exec;
mod tools;

// libgit2-sys 0.17（git2 0.19）在 Windows MSVC 下未链接 advapi32
// （GetNamedSecurityInfoW / RegOpenKeyExW / CryptoAPI 均位于该库），此处补齐
// （批1：checkpoint 引擎自 water-tools 迁入，同款补丁随迁）
#[cfg(all(windows, target_env = "msvc"))]
#[link(name = "advapi32")]
extern "C" {}

/// 本插件端点 id（rpc.rs 模板统一引用）
pub const SELF_ID: &str = "#water-agent";

pub struct State {
    /// agent 定义注册表（未公开的设计文档 M1：定义 id → AgentDefinition；
    /// 出厂定义经 contributes/agents/ 聚合装载，注册表是执行器唯一事实源）
    pub agents: dashmap::DashMap<String, crate::core::agent_registry::AgentDefinition>,
    pub tx: mpsc::Sender<Frame>,
    /// 同步 RPC 的调用核心：挂起表、两级匹配、超时与取消守卫都在 melon-rpc 里
    pub rpc: rpc::PluginRpc,
    pub llm_streams: DashMap<String, mpsc::Sender<protocol::LlmStreamEvent>>,
    pub tool_calls: DashMap<String, oneshot::Sender<Value>>,
    /// 未决写调用重放闸：key = [sessionId, tool, canonicalArgs] 的 JSON 指纹。
    /// 仅在 outcomeUnknown/reconcileRequired 后保留；进程内存态，不承诺跨重启去重。
    pub pending_writes: DashMap<String, crate::tools::PendingWrite>,
    /// context/build 完成等待（buildId → context/onBuildCompleted oneshot）
    pub builds: DashMap<String, oneshot::Sender<Value>>,
    pub sessions: DashMap<String, Arc<core::agent_loop::SessionHandle>>,
    /// 长调用任务路由表（未公开的设计文档 §4 响应方契约 4）：组装 Route-Id → 本跳取消令牌。
    /// cancel 帧按帧头 Route-Id 反查令牌取消该任务（帧 body 无 sessionId 也能关联）。
    /// 值是「本跳」令牌而非整个父 turn（内部计划 §4.7 两跳取消链：跳 ①
    /// task/executeTool、跳 ② agents/* 各自登记各自的令牌，粒度到任务）
    pub task_routes: DashMap<String, CancellationToken>,
    /// 后台在途子代理取消表（内部计划 §4.5 agents/cancel）：taskId → 取消令牌。
    /// 执行端收到带 taskRef.taskId 的派发请求时登记（后台派发的原路由已 final，
    /// Mode: cancel 无路由可走）；任务终了移除。Phase 1 与 task_routes 并行的第二张表
    pub task_cancels: DashMap<String, CancellationToken>,
    /// 会话附加目录 sidecar（sessionId → additionalRoots；turn/start upsert，
    /// identity 段 render 回调按 sessionId 取——context render params 只带 rootPath）
    pub session_dirs: DashMap<String, Vec<String>>,
    /// turn 运行记录（14D 前置契约缺口②：turn/status 查询数据源——
    /// 对账提取终态；callId 索引 = 流程引擎请求携带式关联 {flowRunId}:{nodeId} 反查）
    pub turns: DashMap<String, TurnRecord>,
    pub turns_by_call: DashMap<String, String>,
    /// 会话任务清单（todo_write/todo_read 工具态；sessionId → 全量清单。
    /// 内存态随进程——重启即清，与 ZCode 会话态 todo 同语义）
    pub todos: DashMap<String, Vec<todo_exec::TodoItem>>,
    /// 后台子代理任务表（批5：task background=true 派发；taskId → 状态/结果
    /// 快照。内存态随进程——重启即失效；模型侧 task_output 查询）
    pub background_tasks: DashMap<String, Value>,
    pub data_dir: std::path::PathBuf,
}

/// turn 生命周期记录（turn/start 登记 running；run_turn 收敛后回填终态）
#[derive(Clone, Debug)]
pub struct TurnRecord {
    pub session_id: String,
    /// 流程引擎等调用方的请求携带式关联（turn/start 透传；回传 turnId 应答与
    /// onTurnCompleted 载荷）
    pub call_id: Option<String>,
    /// running | completed | cancelled | failed（stop_reason 映射：
    /// end_turn→completed、user_cancel→cancelled、error/max_turns→failed）
    pub status: String,
    pub stop_reason: Option<String>,
    pub usage: Option<serde_json::Value>,
    pub updated_at: i64,
}

/// 单会话保留的 turn 记录条数（防长寿命会话内存无界）
const TURN_RECORDS_PER_SESSION: usize = 50;

// ── prompt cache 模式（未公开的设计文档 §3a 批0 缓存两步）──

/// promptCache 配置枚举：auto=顶层 cache_control（automatic caching，现状默认）；
/// explicit=显式断点三层（tools 末/system 末/倒数第二条消息，anthropic.rs 布点）；
/// off=零缓存标记。serde 向后兼容旧 bool 配置（true→auto、false→off）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromptCacheMode {
    Auto,
    Explicit,
    Off,
}

impl PromptCacheMode {
    /// wire 值解析："auto" | "explicit" | "off"（未知值 None → 配置缺省回落）
    pub fn from_str(s: &str) -> Option<PromptCacheMode> {
        match s {
            "auto" => Some(PromptCacheMode::Auto),
            "explicit" => Some(PromptCacheMode::Explicit),
            "off" => Some(PromptCacheMode::Off),
            _ => None,
        }
    }

    /// 规范字符串形（序列化/roundtrip 用）
    pub fn as_str(&self) -> &'static str {
        match self {
            PromptCacheMode::Auto => "auto",
            PromptCacheMode::Explicit => "explicit",
            PromptCacheMode::Off => "off",
        }
    }
}

impl serde::Serialize for PromptCacheMode {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> serde::Deserialize<'de> for PromptCacheMode {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = PromptCacheMode;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("promptCache: bool（旧形）或 \"auto\"|\"explicit\"|\"off\"")
            }
            // 旧 bool 配置兼容：批0 第一步形（默认 true 开顶层 automatic caching）
            fn visit_bool<E>(self, v: bool) -> Result<PromptCacheMode, E> {
                Ok(if v {
                    PromptCacheMode::Auto
                } else {
                    PromptCacheMode::Off
                })
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<PromptCacheMode, E> {
                PromptCacheMode::from_str(v).ok_or_else(|| {
                    serde::de::Error::unknown_variant(v, &["auto", "explicit", "off"])
                })
            }
        }
        deserializer.deserialize_any(V)
    }
}

impl State {
    /// 按用户可见 toolUseId 查未决写调用（返回指纹键与快照，解除在追踪入轨后提交）。
    pub fn pending_outcome(
        &self,
        session_id: &str,
        tool_use_id: &str,
    ) -> Option<(String, crate::tools::PendingWrite)> {
        self.pending_writes
            .iter()
            .find(|e| e.value().session_id == session_id && e.value().tool_use_id == tool_use_id)
            .map(|e| (e.key().clone(), e.value().clone()))
    }

    /// 终态确定时清理本次调用的指纹；remove_if 防止旧调用误删已解除后登记的新调用。
    pub fn clear_pending_write(&self, key: &str, tool_use_id: &str) {
        self.pending_writes
            .remove_if(key, |_, p| p.tool_use_id == tool_use_id);
    }

    /// resolveOutcome 提交解除；会话与 toolUseId 同时匹配，避免跨会话误解除。
    pub fn resolve_pending_outcome(&self, key: &str, session_id: &str, tool_use_id: &str) -> bool {
        self.pending_writes
            .remove_if(key, |_, p| {
                p.session_id == session_id && p.tool_use_id == tool_use_id
            })
            .is_some()
    }

    /// 登记 running turn（callId 索引同步建立；同 callId 重复登记 = 覆盖式重绑最新 turn）
    pub fn turn_register(&self, session_id: &str, turn_id: &str, call_id: Option<String>) {
        let now = chrono::Utc::now().timestamp_millis();
        self.turns.insert(
            turn_id.to_string(),
            TurnRecord {
                session_id: session_id.to_string(),
                call_id: call_id.clone(),
                status: "running".into(),
                stop_reason: None,
                usage: None,
                updated_at: now,
            },
        );
        if let Some(cid) = &call_id {
            self.turns_by_call.insert(cid.clone(), turn_id.to_string());
        }
        self.turn_prune(session_id);
    }

    /// 回填终态（stop_reason → status 映射；幂等——已终态的记录不回退）
    pub fn turn_finish(&self, turn_id: &str, stop_reason: &str, usage: serde_json::Value) {
        if let Some(mut rec) = self.turns.get_mut(turn_id) {
            if rec.status != "running" {
                return;
            }
            rec.status = match stop_reason {
                "end_turn" => "completed".into(),
                // needs_input（子代理请求人工确认）：终态但可续跑——turn 已正常收敛、
                // 结果已入轨，按 completed 登记，stop_reason 保留供对账区分（§6.3）
                "needs_input" => "completed".into(),
                "user_cancel" => "cancelled".into(),
                other => {
                    // error / max_turns / oscillation / 未知理由：按 failed（对账宁可失败重跑）
                    tracing::debug!(
                        "#water-agent: turn {} 非常规终态 {}（按 failed）",
                        turn_id,
                        other
                    );
                    "failed".into()
                }
            };
            rec.stop_reason = Some(stop_reason.to_string());
            rec.usage = Some(usage);
            rec.updated_at = chrono::Utc::now().timestamp_millis();
        }
    }

    fn turn_prune(&self, session_id: &str) {
        let mut same_session: Vec<(String, i64)> = self
            .turns
            .iter()
            .filter(|entry| entry.value().session_id == session_id)
            .map(|entry| (entry.key().clone(), entry.value().updated_at))
            .collect();
        if same_session.len() <= TURN_RECORDS_PER_SESSION {
            return;
        }
        same_session.sort_by_key(|(_, t)| *t);
        let drop_n = same_session.len() - TURN_RECORDS_PER_SESSION;
        for (key, _) in same_session.into_iter().take(drop_n) {
            if let Some((_, rec)) = self.turns.remove(&key) {
                if let Some(cid) = rec.call_id {
                    if self
                        .turns_by_call
                        .get(&cid)
                        .map(|t| *t == key)
                        .unwrap_or(false)
                    {
                        self.turns_by_call.remove(&cid);
                    }
                }
            }
        }
    }

    /// 模型上下文窗口（agent-config.json contextWindow，默认 200K）
    pub fn context_window(&self) -> usize {
        std::fs::read_to_string(self.data_dir.join("agent-config.json"))
            .ok()
            .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok())
            .and_then(|v| v["contextWindow"].as_u64())
            .unwrap_or(200_000) as usize
    }

    /// context 装配 preset（agent-config.json preset，默认 "code"——M1"一行配置"：
    /// 未公开的设计文档 §4.3"默认从 context 的隐式状态变成 agent 侧一行配置"）
    pub fn context_preset(&self) -> String {
        std::fs::read_to_string(self.data_dir.join("agent-config.json"))
            .ok()
            .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok())
            .and_then(|v| v["preset"].as_str().map(String::from))
            .unwrap_or_else(|| "code".into())
    }

    /// prompt cache 模式（agent-config.json promptCache，默认 auto——未公开的设计文档 §3a 批0
    /// 缓存两步：auto=顶层 cache_control automatic caching（第一步）；explicit=显式断点
    /// 三层（第二步，anthropic adapter 按 extra.cacheMode 标记布点）；off=网关不兼容退路。
    /// 旧 bool 配置经 PromptCacheMode serde 兼容映射（true→auto、false→off））
    pub fn prompt_cache_mode(&self) -> PromptCacheMode {
        std::fs::read_to_string(self.data_dir.join("agent-config.json"))
            .ok()
            .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok())
            .and_then(|v| serde_json::from_value::<PromptCacheMode>(v["promptCache"].clone()).ok())
            .unwrap_or(PromptCacheMode::Auto)
    }

    /// 辅助模型槽（agent-config.json subagentModel，空/缺省 None=继承主会话）——
    /// 子代理/视觉转述（D12）等辅助 LLM 调用的模型覆盖位。族内辅助模型配置的
    /// 实际落点：water-context 摘要压缩复用主会话模型无独立槽位，本键是
    /// agent 侧可直读的辅助模型槽先例（subagent_model 消费同一键）。
    pub fn aux_model_slot(&self) -> Option<String> {
        std::fs::read_to_string(self.data_dir.join("agent-config.json"))
            .ok()
            .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok())
            .and_then(|v| v["subagentModel"].as_str().map(String::from))
            .filter(|s| !s.is_empty())
    }
}

#[tokio::main]
async fn main() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .with_env_filter(filter)
        .try_init();

    let data_dir = std::env::var("WATER_DATA_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| std::path::PathBuf::from("data/water"));
    if let Err(e) = std::fs::create_dir_all(&data_dir) {
        tracing::error!("create data dir failed: {}", e);
    }

    let stdin = tokio::io::stdin();
    let mut reader = FramedRead::new(stdin, Codec);
    let (tx, rx) = mpsc::channel::<Frame>(512);

    let state = Arc::new(State {
        session_dirs: dashmap::DashMap::new(),
        agents: dashmap::DashMap::new(),
        tx: tx.clone(),
        rpc: rpc::new_rpc(tx.clone()),
        llm_streams: DashMap::new(),
        tool_calls: DashMap::new(),
        pending_writes: DashMap::new(),
        builds: DashMap::new(),
        sessions: DashMap::new(),
        task_routes: dashmap::DashMap::new(),
        task_cancels: dashmap::DashMap::new(),
        turns: DashMap::new(),
        turns_by_call: DashMap::new(),
        todos: DashMap::new(),
        background_tasks: DashMap::new(),
        data_dir,
    });

    {
        let stdout = tokio::io::stdout();
        let writer = FramedWrite::new(stdout, Codec);
        tokio::spawn(stdout_writer(writer, rx));
    }

    tracing::info!("#water-agent started (v{}, thin-loop)", env!("CARGO_PKG_VERSION"));

    // agent 定义基线（未公开的设计文档 M1）：contributes/agents/*.json 经
    // info/contributions 聚合装载（water-agent:code/explore/review/diagnose/office 出厂定义）
    crate::core::agent_registry::spawn_baseline(&state);

    // 批2（未公开的设计文档 §6）：task 收编后本插件不再持有审批等待方——
    // guard 挂起/决议/孤儿收敛全在 #water-tools 执行链（其启动对账覆盖 requester=tools）

    while let Some(frame_result) = reader.next().await {
        let frame = match frame_result {
            Ok(f) => f,
            Err(e) => {
                tracing::warn!("frame decode error: {}", e);
                continue;
            }
        };
        // 收帧循环模板（melon-rpc::plugin）：所有帧先经核心分诊，Mode 先于 body。
        // 响应投递给在途调用；progress / heartbeat 被忽略；不合法的入站消息由核心回协议错误。
        match state.rpc.on_frame(frame).await {
            Inbound::Consumed => {}
            Inbound::Request(ctx) => {
                if ctx.method() == "shutdown" {
                    tracing::info!("#water-agent shutdown requested");
                    let _ = ctx.respond(json!({ "ok": true })).await;
                    break;
                }
                let st = state.clone();
                tokio::spawn(async move { handlers::serve(ctx, st).await });
            }
            // 通知必须按到达顺序串行处理（llm/onDelta→onFinal、tools/onToolCompleted
            // 保序是 turn 流式状态机正确性的前提；spawn 并发曾致 onFinal 先于 delta
            // 被处理、流表项被提前移除，delta 静默丢弃 → 误 end_turn）。
            // 通知体均为快操作（查表 + mpsc/oneshot send），不阻塞读循环。
            Inbound::Notification(notification) => {
                let method = notification.method().to_string();
                let params = notification.params().clone();
                handlers::handle_notification(&method, params, &state).await;
            }
            // cancel 意图（规范 RE-5）：核心已把它标到在途请求上下文上；中止哪个 turn 是本插件的
            // 关联（未公开的设计文档 §4 契约 4：按组装 Route-Id 查任务路由表）。响应方契约：尽力收口，
            // 随后正常 Err 回包 = final 关联原调用。
            Inbound::CancelRequested(route_id) => abort_turn_on_route(&state, &route_id),
            Inbound::Unmatched(frame) => {
                tracing::debug!(
                    target = ?frame.header.target,
                    route = ?frame.header.route_id,
                    "unmatched inbound frame dropped"
                );
            }
        }
    }

    tracing::info!("#water-agent shutting down, cancelling all turns");
    for s in state.sessions.iter() {
        s.cancel_current_turn();
    }
    // 读循环结束即断连：在途调用收敛为 closed，不发 cancel（规范 LI-1）
    state.rpc.on_disconnected();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
}

async fn stdout_writer(
    mut writer: FramedWrite<tokio::io::Stdout, Codec>,
    mut rx: mpsc::Receiver<Frame>,
) {
    while let Some(frame) = rx.recv().await {
        if let Err(e) = writer.send(frame).await {
            tracing::error!("stdout write failed: {}", e);
            break;
        }
    }
    let _ = writer.close().await;
}

/// cancel 意图到达在途请求：按组装 Route-Id 查任务路由表（未公开的设计文档 §4 契约 4），取消该
/// 跳的取消令牌。路由表值是「本跳」令牌而非整个父 turn（内部计划 §4.7）：只中止
/// 该路任务，父 turn 与并行任务不受牵连。路由表只在同步派发 / 续作 / agent/invoke /
/// agents/* 执行期间有登记；没有登记说明这个请求上没有正在跑的任务——直接到达的
/// cancel 被静默丢弃会掩盖路由漏登记，从 debug 提升为 warn 以便观测。
pub(crate) fn abort_turn_on_route(state: &Arc<State>, route_id: &str) {
    match state.task_routes.get(route_id) {
        Some(entry) => {
            let token = entry.value().clone();
            drop(entry);
            tracing::info!("task cancel received (raw={}), cancelling route token", route_id);
            token.cancel();
        }
        None => {
            tracing::warn!(route = %route_id, "cancel for a request without a running task");
        }
    }
}

#[cfg(test)]
mod turn_status_tests {
    use super::*;
    use std::sync::Arc;

    fn make_state(tag: &str) -> Arc<State> {
        let (tx, _rx) = mpsc::channel(16);
        // unique dir per test to prevent parallel construction interfering
        let dir =
            std::env::temp_dir().join(format!("water-turn-tests-{}-{}", std::process::id(), tag));
        std::fs::create_dir_all(&dir).unwrap();
        Arc::new(State {
            session_dirs: dashmap::DashMap::new(),
            agents: dashmap::DashMap::new(),
            rpc: crate::rpc::new_rpc(tx.clone()),
            tx,
            llm_streams: DashMap::new(),
            tool_calls: DashMap::new(),
            pending_writes: DashMap::new(),
            builds: DashMap::new(),
            sessions: DashMap::new(),
        task_routes: dashmap::DashMap::new(),
        task_cancels: dashmap::DashMap::new(),
            turns: DashMap::new(),
            turns_by_call: DashMap::new(),
            todos: DashMap::new(),
            background_tasks: DashMap::new(),
            data_dir: dir,
        })
    }

    /// cancel 意图按组装 Route-Id 查任务路由表：命中则取消该跳的令牌（只中止该路任务，
    /// 不再取消整个父 turn）；没有登记时 warn 并不动任何令牌
    #[test]
    fn cancel_on_route_aborts_only_the_registered_task_token() {
        use tokio_util::sync::CancellationToken;

        let st = make_state("cancel-route");
        let registered = CancellationToken::new();
        let other = CancellationToken::new();
        st.task_routes.insert("caller:r1".into(), registered.clone());
        st.task_routes.insert("caller:r-other".into(), other.clone());

        abort_turn_on_route(&st, "caller:nobody");
        assert!(
            !registered.is_cancelled() && !other.is_cancelled(),
            "没有登记：不取消任何任务"
        );

        abort_turn_on_route(&st, "caller:r1");
        assert!(registered.is_cancelled(), "命中的任务令牌被取消");
        assert!(!other.is_cancelled(), "别的任务不受影响");
    }

    #[test]
    fn turn_record_lifecycle_and_status_mapping() {
        let st = make_state("lifecycle");
        st.turn_register("s1", "t1", Some("flowrun-x:agent".into()));
        assert_eq!(st.turns.get("t1").unwrap().status, "running");
        assert_eq!(
            st.turns_by_call.get("flowrun-x:agent").unwrap().value(),
            "t1"
        );

        st.turn_finish("t1", "end_turn", serde_json::json!({ "input": 10 }));
        let rec = st.turns.get("t1").unwrap();
        assert_eq!(rec.status, "completed");
        assert_eq!(rec.stop_reason.as_deref(), Some("end_turn"));
        drop(rec);

        // terminal-state idempotency: second finish does not regress the state
        st.turn_finish("t1", "user_cancel", serde_json::json!({}));
        assert_eq!(st.turns.get("t1").unwrap().status, "completed");

        // mapping: user_cancel -> cancelled; error/max_turns -> failed
        st.turn_register("s1", "t2", None);
        st.turn_finish("t2", "user_cancel", serde_json::json!({}));
        assert_eq!(st.turns.get("t2").unwrap().status, "cancelled");
        st.turn_register("s1", "t3", None);
        st.turn_finish("t3", "error", serde_json::json!({}));
        assert_eq!(st.turns.get("t3").unwrap().status, "failed");
        st.turn_register("s1", "t4", None);
        st.turn_finish("t4", "max_turns", serde_json::json!({}));
        assert_eq!(st.turns.get("t4").unwrap().status, "failed");
        // needs_input（子代理请求人工确认）：终态但可续跑 → completed，stopReason 保留
        //（对账探测按 Terminal 处理，不误判为僵尸/失败）
        st.turn_register("s1", "t5", None);
        st.turn_finish("t5", "needs_input", serde_json::json!({}));
        let rec = st.turns.get("t5").unwrap();
        assert_eq!(rec.status, "completed");
        assert_eq!(rec.stop_reason.as_deref(), Some("needs_input"));
    }

    #[test]
    fn turn_records_pruned_per_session_and_call_index_cleans() {
        let st = make_state("prune");
        for i in 0..(TURN_RECORDS_PER_SESSION + 5) {
            let tid = format!("t{}", i);
            // every 3rd record carries a callId (verify index cleanup on prune)
            let cid = (i % 3 == 0).then(|| format!("call-{}", i));
            st.turn_register("s1", &tid, cid);
            st.turn_finish(&tid, "end_turn", serde_json::json!({}));
        }
        let s1_count = st
            .turns
            .iter()
            .filter(|e| e.value().session_id == "s1")
            .count();
        assert_eq!(
            s1_count, TURN_RECORDS_PER_SESSION,
            "pruned to per-session cap"
        );
        // other sessions unaffected
        st.turn_register("s2", "other", None);
        assert!(st.turns.get("other").is_some());
        // pruned turns must not leave dangling callId entries
        let dangling = st
            .turns_by_call
            .iter()
            .filter(|e| st.turns.get(e.value()).is_none())
            .count();
        assert_eq!(dangling, 0, "callId index must not dangle");
    }

    #[test]
    fn call_id_rebinds_to_latest_turn() {
        let st = make_state("rebind");
        st.turn_register("s1", "t1", Some("cid".into()));
        st.turn_finish("t1", "end_turn", serde_json::json!({}));
        // same callId re-sent (reconcile retry): index points to the latest turn
        st.turn_register("s1", "t2", Some("cid".into()));
        assert_eq!(st.turns_by_call.get("cid").unwrap().value(), "t2");
        assert_eq!(st.turns.get("t1").unwrap().call_id.as_deref(), Some("cid"));
    }
}

#[cfg(test)]
mod prompt_cache_tests {
    use super::*;
    use serde_json::json;
    use std::sync::Arc;

    fn make_state(tag: &str) -> Arc<State> {
        let (tx, _rx) = mpsc::channel(16);
        let dir = std::env::temp_dir().join(format!(
            "water-promptcache-tests-{}-{}",
            std::process::id(),
            tag
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Arc::new(State {
            session_dirs: dashmap::DashMap::new(),
            agents: dashmap::DashMap::new(),
            rpc: crate::rpc::new_rpc(tx.clone()),
            tx,
            llm_streams: DashMap::new(),
            tool_calls: DashMap::new(),
            pending_writes: DashMap::new(),
            builds: DashMap::new(),
            sessions: DashMap::new(),
        task_routes: dashmap::DashMap::new(),
        task_cancels: dashmap::DashMap::new(),
            turns: DashMap::new(),
            turns_by_call: DashMap::new(),
            todos: DashMap::new(),
            background_tasks: DashMap::new(),
            data_dir: dir,
        })
    }

    #[test]
    fn prompt_cache_mode_serde_bool_legacy() {
        // 旧 bool 配置兼容（批0 第一步形）：true→auto、false→off
        assert_eq!(
            serde_json::from_value::<PromptCacheMode>(json!(true)).unwrap(),
            PromptCacheMode::Auto
        );
        assert_eq!(
            serde_json::from_value::<PromptCacheMode>(json!(false)).unwrap(),
            PromptCacheMode::Off
        );
    }

    #[test]
    fn prompt_cache_mode_serde_strings_roundtrip() {
        // 三字符串形：parse 与序列化 roundtrip（规范形为字符串）
        for (raw, expect) in [
            ("auto", PromptCacheMode::Auto),
            ("explicit", PromptCacheMode::Explicit),
            ("off", PromptCacheMode::Off),
        ] {
            let mode: PromptCacheMode = serde_json::from_value(json!(raw)).unwrap();
            assert_eq!(mode, expect);
            assert_eq!(serde_json::to_value(&mode).unwrap(), json!(raw));
        }
        // 未知字符串 / null 拒绝（配置读取侧回落缺省）
        assert!(serde_json::from_value::<PromptCacheMode>(json!("turbo")).is_err());
        assert!(serde_json::from_value::<PromptCacheMode>(Value::Null).is_err());
    }

    #[test]
    fn prompt_cache_mode_reads_agent_config() {
        // agent-config.json 读取链：字符串形 / 旧 bool 形 / 缺省回落 auto（批0 第一步默认 true）
        let st = make_state("cfg");
        assert_eq!(st.prompt_cache_mode(), PromptCacheMode::Auto); // 无配置文件

        std::fs::write(
            st.data_dir.join("agent-config.json"),
            r#"{"promptCache":"explicit","preset":"code"}"#,
        )
        .unwrap();
        assert_eq!(st.prompt_cache_mode(), PromptCacheMode::Explicit);

        std::fs::write(
            st.data_dir.join("agent-config.json"),
            r#"{"promptCache":false}"#,
        )
        .unwrap();
        assert_eq!(st.prompt_cache_mode(), PromptCacheMode::Off);

        std::fs::write(
            st.data_dir.join("agent-config.json"),
            r#"{"promptCache":true}"#,
        )
        .unwrap();
        assert_eq!(st.prompt_cache_mode(), PromptCacheMode::Auto);

        // promptCache 缺省（其余键在场）：保持现状默认 auto
        std::fs::write(
            st.data_dir.join("agent-config.json"),
            r#"{"preset":"code"}"#,
        )
        .unwrap();
        assert_eq!(st.prompt_cache_mode(), PromptCacheMode::Auto);
    }
}
