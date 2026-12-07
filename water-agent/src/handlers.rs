// ── 消息派发：薄 loop 方法面（SP1 拆分后）──
// agent/turn/start（session 调度）+ agent/turn/steer|queue|interrupt|status（门面转发）
// + water/turn/start 兼容 shim（flow 14D 存量契约 → session/submit）
// + water/config/get|set + water/context/status（agent 私有面）。
// 会话/账本/审批门面已在 #water-session；工具执行在 #water-tools；
// checkpoint 引擎批1 迁入本插件（agent/checkpoint/* 四方法，session 门面转发）。

use std::sync::Arc;

use melon_protocol::Message;
use melon_rpc::IncomingRequest;
use serde_json::{json, Value};

use crate::protocol::{AgentError, Posture, SessionMeta};
use crate::State;
use tokio_util::sync::CancellationToken;

/// 入站请求的处理与回执：处理完恰好回一次。终态恰好一次由核心记账（规范 RE-2），
/// 回复带显式 Mode: final（RE-3）。
pub async fn serve(ctx: IncomingRequest, state: Arc<State>) {
    let route_id = Some(ctx.route_id().to_string());
    let source = ctx.source().map(str::to_string);
    let result =
        handle_request(ctx.method(), route_id, ctx.params().clone(), source, &state).await;
    let sent = match result {
        Ok(value) => ctx.respond(value).await,
        Err(e) => ctx.respond_error(e.code(), e.to_string(), None).await,
    };
    if let Err(e) = sent {
        tracing::debug!(route = ctx.route_id(), error = %e, "reply not sent");
    }
}

/// 插件间通知分发：llm 流 / 私有工具审批 / tools 调用完成（由 main 读循环串行调用，保序）
pub async fn handle_notification(method: &str, params: Value, state: &Arc<State>) {
    match method {
        "initialized" => tracing::info!("#water-agent initialized"),
        "llm/onDelta" => {
            if let Some(sid) = params["streamId"].as_str() {
                if let Some(tx) = state.llm_streams.get(sid).map(|r| r.clone()) {
                    let _ = tx
                        .send(crate::protocol::LlmStreamEvent::Delta {
                            seq: params["seq"].as_u64().unwrap_or(0),
                            event: params["event"].clone(),
                        })
                        .await;
                }
            }
        }
        "llm/onFinal" => {
            if let Some(sid) = params["streamId"].as_str() {
                if let Some((_, tx)) = state.llm_streams.remove(sid) {
                    let _ = tx
                        .send(crate::protocol::LlmStreamEvent::Final {
                            message: params["message"].clone(),
                            usage: params["usage"].clone(),
                            stop_reason: params["stopReason"]
                                .as_str()
                                .unwrap_or("endTurn")
                                .to_string(),
                        })
                        .await;
                }
            }
        }
        "llm/onError" => {
            if let Some(sid) = params["streamId"].as_str() {
                if let Some((_, tx)) = state.llm_streams.remove(sid) {
                    let _ = tx
                        .send(crate::protocol::LlmStreamEvent::Error {
                            code: params["code"].as_i64().unwrap_or(-32088),
                            message: params["message"]
                                .as_str()
                                .unwrap_or("llm error")
                                .to_string(),
                            retryable: params["retryable"].as_bool().unwrap_or(false),
                            retry_after_ms: params["retryAfterMs"].as_u64(),
                        })
                        .await;
                }
            }
        }
        // 批2 起 task 审批等待方在 #water-tools 链内（guard/onApprovalResolved
        // 无本插件消费方，不再处理）
        "tools/onToolCompleted" => {
            if let Some(cid) = params["callId"].as_str() {
                if let Some((_, sender)) = state.tool_calls.remove(cid) {
                    let _ = sender.send(params);
                }
            }
        }
        // 批次4：后台 bash 的独立终态通知。原 tool_call 已在启动时完成，
        // 绝不走上面的 oneshot，也不生成第二个原 ToolResult。
        "tools/onBackgroundJobCompleted" => {
            // 不得在通知读循环内同步等待 session/append：回包仍需本循环处理，
            // 同步等待会自锁并令 tools 的可靠 ACK 超时。独立任务完成持久化后，
            // 才发布 UI/触发 resume；jobId 幂等由 background_jobs/session 双层保证。
            let state = state.clone();
            tokio::spawn(async move {
                if let Err(e) = crate::core::background_jobs::on_completed(&state, params).await {
                    tracing::warn!("处理 tools/onBackgroundJobCompleted 失败: {e}");
                }
            });
        }
        "context/onBuildCompleted" => {
            if let Some(bid) = params["buildId"].as_str() {
                if let Some((_, sender)) = state.builds.remove(bid) {
                    let _ = sender.send(params);
                }
            }
        }
        "tools/onToolDelta" => {
            // QoS-0 输出流（bash PTY 增量）——loop 侧暂不消费（权威结果在 onToolCompleted）
            tracing::debug!(
                "tools/onToolDelta callId={} seq={}",
                params["callId"],
                params["seq"]
            );
        }
        // agent 定义重聚（未公开的设计文档 M1）：插件上下线改变 agents/ 贡献面——
        // spawn 异步重聚（通知在串行读循环处理，勿阻塞）
        "plugin/stateChanged" | "contributionsChanged" => {
            let st = state.clone();
            tokio::spawn(async move {
                if let Err(e) = crate::core::agent_registry::reaggregate(&st).await {
                    tracing::warn!("#water-agent: agent 定义重聚失败，注册表保持现状: {}", e);
                }
            });
        }
        other => tracing::debug!("unhandled notification: {}", other),
    }
}

/// agent-config defaultModel 兜底（task_exec 同款——invoke/无显式 model 时）
fn default_agent_model(state: &std::sync::Arc<crate::State>) -> String {
    std::fs::read_to_string(state.data_dir.join("agent-config.json"))
        .ok()
        .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok())
        .and_then(|v| v["defaultModel"].as_str().map(String::from))
        .unwrap_or_default()
}

/// stopReason → 账本终态 status（与 session/turn/end 侧映射一致）。
/// needs_input（子代理请求人工确认）是终态但可续跑：按 completed 入账（§6.3）
fn stop_reason_status(reason: &str) -> &'static str {
    match reason {
        "end_turn" | "needs_input" => "completed",
        "user_cancel" => "interrupted",
        _ => "failed",
    }
}

pub(crate) async fn handle_request(
    method: &str,
    route_id: Option<String>,
    params: Value,
    _source: Option<String>,
    state: &Arc<State>,
) -> Result<Value, AgentError> {
    match method {
        "initialize" => Ok(json!({
            "name": "Water Agent",
            "version": env!("CARGO_PKG_VERSION"),
            "capabilities": { "methods": [
                "agent/turn/start", "agent/turn/steer", "agent/turn/queue", "agent/turn/queueRemove",
                "agent/turn/interrupt", "agent/turn/status", "agent/turn/configure", "agent/list", "agent/invoke",
                "agent/taskStatus", "agent/resolveOutcome", "agent/onBackgroundJobCompleted",
                "agents/execute", "agents/send", "agents/status", "agents/cancel",
                "water/session/new", "water/turn/start",
                "water/config/get", "water/config/set",
                "task/executeTool",
                "contextSection/render",
                "agent/checkpoint/list", "agent/checkpoint/diff", "agent/checkpoint/restore", "agent/checkpoint/fileContent"
            ]}
        })),
        "health/ping" => Ok(json!({ "status": "ok" })),

        // 有会话后台 bash 的可靠完成投递：只有执行轨 append 成功且 known/pending
        // 登记完成才返回 ok=true；重复 jobId 返回幂等成功。
        "agent/onBackgroundJobCompleted" => {
            crate::core::background_jobs::on_completed(state, params)
                .await
                .map_err(AgentError::Internal)
        }

        // M2.5 第二步（未公开的设计文档 §3.2/§3.3）：agent:identity 注册段的 render 回调——
        // context 经此拉取身份段文本（文案见 core/identity.rs）。
        // 2026-11-25：persona 只替换身份句——本 turn 的定义手册由 loop 写入会话句柄，
        // 此处按 sessionId 取回；目录/环境/规则行照常拼在手册之后
        "contextSection/render" => {
            let root = params["rootPath"].as_str().unwrap_or("");
            // 附加目录自 sidecar 按 sessionId 取（context render params 只带 rootPath；
            // turn/start 时 upsert——无目录/附加目录文案由此进身份段）
            let sid = params["sessionId"].as_str().unwrap_or("");
            let (additional, identity) = if sid.is_empty() {
                (Vec::new(), None)
            } else {
                let additional = state
                    .session_dirs
                    .get(sid)
                    .map(|e| e.value().clone())
                    .unwrap_or_default();
                let identity = state
                    .sessions
                    .get(sid)
                    .and_then(|h| h.identity.read().unwrap().clone());
                (additional, identity)
            };
            Ok(crate::core::identity::render_response(
                root,
                &additional,
                identity.as_ref(),
            ))
        }

        // M2（未公开的设计文档 §5）：程序化调用面——不经 task 工具直接派生 agent。
        // 内部计划 §3.2：改为自路由 agents/execute（不再进程内直调执行体），
        // 并为本路由补 RAII 心跳与 task_routes 登记（现状两者皆无，取消无对外句柄）
        "agent/invoke" => {
            let agent_id = params["agentId"].as_str().unwrap_or("").to_string();
            let sid = params["sessionId"].as_str().unwrap_or("").to_string();
            let root = params["rootPath"].as_str().unwrap_or("").to_string();
            if agent_id.is_empty() || params["task"].as_str().unwrap_or("").trim().is_empty() {
                return Err(AgentError::InvalidBoundary(
                    "agent/invoke 缺少 agentId/task".into(),
                ));
            }
            // 任务书（内部计划 M1）：与 task 工具同一解析——task + 可选 handoff，
            // 程序化调用面与工具调用面不分叉
            let brief = crate::core::brief::TaskBrief::parse(&params)
                .map_err(AgentError::InvalidBoundary)?;
            // 派生上下文模式（M2）：与 task 工具同一解析，缺省 isolated
            let context_mode = crate::core::subagent::parse_context_mode(&params["contextMode"])
                .map_err(AgentError::InvalidBoundary)?;
            let definition = crate::core::agent_registry::resolve_for_root(state, &agent_id, &root)
                .ok_or_else(|| {
                    AgentError::InvalidBoundary(format!("agent '{}' 无在册定义", agent_id))
                })?;
            let _ = definition; // 校验在册即可——执行端按定义执行（与 task 同一通道）
                                // model 链：params 显式 > definition.defaultModel > agent-config 兜底
            let model = {
                let explicit = params["model"]
                    .as_str()
                    .filter(|m| !m.is_empty())
                    .map(String::from);
                explicit
                    .or_else(|| {
                        if !definition.default_model.is_empty() {
                            Some(definition.default_model.clone())
                        } else {
                            None
                        }
                    })
                    .unwrap_or_else(|| default_agent_model(state))
            };
            // 无会话时父会话指针用瞬态 id（不写父指针、不落父执行轨——现状语义不变）
            let parent_session_id = if sid.is_empty() {
                format!("invoke-{}", uuid::Uuid::new_v4())
            } else {
                sid
            };
            // 本跳取消令牌 + RAII 心跳 + 路由登记（cancel 帧按帧头反查中止本调用；
            // 长调用无心跳会被 Router 空闲 TTL 判死；RAII 守卫确保早退/panic 自动注销）
            let route_key = route_id.filter(|r| !r.is_empty());
            let hop = CancellationToken::new();
            if let Some(rid) = &route_key {
                state.task_routes.insert(rid.clone(), hop.clone());
            }
            let _hb = route_key
                .clone()
                .map(|rid| crate::task_exec::spawn_heartbeat(state.tx.clone(), rid));
            let _cleanup = crate::task_exec::RouteCleanupGuard::new(state.clone(), route_key, None);
            // posture 显式传 "agent"（现状硬编码 Posture::Agent——缺省语义会回归成 ask）；
            // parentTurnId="invoke"（现状不变）
            let rpc_params = json!({
                "agent": &agent_id,
                "task": brief.task,
                "handoff": brief.handoff,
                "contextMode": &context_mode,
                "rootPath": &root,
                "parentSessionId": &parent_session_id,
                "parentTurnId": "invoke",
                "model": &model,
                "posture": "agent",
                "background": false,
            });
            // 自路由长调用：与本跳令牌竞争；取消即向内层 agents/execute 发 Mode: cancel
            let outcome = crate::task_exec::invoke_agents_execute(
                state, rpc_params, &hop,
            )
            .await;
            if outcome.failed {
                return Err(AgentError::Internal(outcome.output));
            }
            // output=报告正文（不带尾注——尾注是给模型的 ToolResult 文本约定，程序化
            // 调用方直接取结构化字段）；sourceTurnId=fork 快照边界（M4，与工具结果
            // result.meta.subagent 同一组字段）；question=待确认问题（needs_input 终态
            // 才有值，其余 null——程序化调用方据此决定是否续作）。响应形状与错误行为
            // 保持不变（仅新增 question 键）
            Ok(json!({
                "output": outcome.output,
                "subSessionId": outcome.sub_session_id,
                "stopReason": outcome.stop_reason,
                "contextMode": outcome.context_mode,
                "sourceTurnId": outcome.source_turn_id,
                "question": outcome.question,
            }))
        }

        // M1（未公开的设计文档 §5）：定义列表——会话页 agent 列表唯一数据源
        "agent/list" => {
            // M3 修正：注册表键（定义全 id）注入输出——AgentDefinition 无 id 字段
            let mut items: Vec<Value> = state
                .agents
                .iter()
                .map(|e| {
                    let mut v = serde_json::to_value(e.value()).unwrap_or(Value::Null);
                    if let Value::Object(ref mut obj) = v {
                        obj.insert("id".to_string(), json!(e.key()));
                        // 缺省标注（2026-11-02 无目录缺省修正）：facade 对话型资格
                        // 判定与前端「默认」项对齐用——缺省形态（#water-agent）经此
                        // 映射到具体定义的 requiresWorkspace
                        obj.insert(
                            "isDefault".to_string(),
                            json!(e.key() == crate::core::agent_registry::DEFAULT_AGENT_ID),
                        );
                    }
                    v
                })
                .collect();
            // 工作会话模式：项目域附加条目（rootPath 可选——面板全局视角不传则无；
            // id=project:<name>，origin 标记来源，前端切换器按会话根拉取）
            if let Some(root) = params["rootPath"].as_str().filter(|r| !r.is_empty()) {
                for (name, d) in crate::core::agent_registry::list_project_agents(root) {
                    let mut v = serde_json::to_value(&d).unwrap_or(Value::Null);
                    if let Value::Object(ref mut obj) = &mut v {
                        obj.insert("id".to_string(), json!(format!("project:{name}")));
                        obj.insert("origin".to_string(), json!("project"));
                    }
                    items.push(v);
                }
            }
            // 注册表空（基线未就绪）时回落内置缺省——面板不至于全空
            if items.is_empty() {
                if let Some(d) = crate::core::agent_registry::builtin_default("") {
                    let mut v = serde_json::to_value(&d).unwrap_or_default();
                    // 缺省回落条目（2026-11-02 修正过时硬编码 code）：
                    // builtin_default("") = orchestrator 定义，id/isDefault 对齐
                    v["id"] = json!(crate::core::agent_registry::DEFAULT_AGENT_ID);
                    v["isDefault"] = json!(true);
                    items.push(v);
                }
            }
            Ok(json!({ "agents": items }))
        }

        // 后台任务状态对账（前端重连/重载后收敛「执行中」任务卡）：内存表 →
        // 父会话账本 taskDone op → lost（查询体在 task_exec::task_status）
        "agent/taskStatus" => crate::task_exec::task_status(state, &params)
            .await
            .map_err(AgentError::Internal),

        // ── 子代理统一契约（内部计划 §4.2-§4.5；执行体在 task_exec）──
        // 调度层（task/invoke/diagnose）恒经 Router 自路由调这四个方法，json/plugin
        // 的区分只存在于执行端一处；复数 agents/* = Agent 提供方契约（任意贡献者
        // 可实现），与单数 agent/*（本插件管理与前端门面）区分
        "agents/execute" => crate::task_exec::agents_execute_handler(state, route_id, params).await,
        "agents/send" => crate::task_exec::agents_send_handler(state, route_id, params).await,
        "agents/status" => crate::task_exec::agents_status_handler(state, &params).await,
        "agents/cancel" => crate::task_exec::agents_cancel_handler(state, &params).await,

        // 用户对未知结果完成人工对账后，显式解除同参数写调用重放闸。
        // 本方法只解除闸，不伪造原调用成功/失败，也不自动重放。
        "agent/resolveOutcome" => {
            let sid = params["sessionId"].as_str().unwrap_or("");
            let tool_use_id = params["toolUseId"].as_str().unwrap_or("");
            if sid.is_empty() || tool_use_id.is_empty() {
                return Err(AgentError::InvalidBoundary(
                    "agent/resolveOutcome 缺少 sessionId/toolUseId".into(),
                ));
            }
            let pending = state.pending_outcome(sid, tool_use_id);
            let mut trace = json!({
                "op": "outcomeResolved",
                "sessionId": sid,
                "toolUseId": tool_use_id,
                "resolution": "allowReplay",
                "reason": "userExplicit",
                "ts": chrono::Utc::now().timestamp_millis(),
            });
            if let Some((_, pending)) = &pending {
                trace["turnId"] = json!(pending.turn_id);
                trace["callId"] = json!(pending.call_id);
                trace["tool"] = json!(pending.tool);
            }
            // 即使进程重启后内存 pending 已失，也必须持久化解除；否则 UI 显示已对账，
            // context 的持久安全段却永远存在。append 失败一律不得返回成功。
            crate::ledger_client::append(state, sid, &[], &[trace])
                .await
                .map_err(|e| {
                    AgentError::Internal(format!("outcomeResolved 入轨失败，重放闸未解除: {e}"))
                })?;
            let resolved = match pending {
                Some((key, _)) => state.resolve_pending_outcome(&key, sid, tool_use_id),
                None => false,
            };
            Ok(json!({
                "ok": true, "resolved": resolved, "persisted": true,
                "sessionId": sid, "toolUseId": tool_use_id,
            }))
        }

        // ── session 调度入口（立即返回；接力循环内 spawn）──
        "agent/turn/start" => {
            let sid = params["sessionId"].as_str().unwrap_or("").to_string();
            // rootPath 允许为空（无目录会话，工作会话模式）——对话型 agent 限定见下
            let root = params["rootPath"].as_str().unwrap_or("").to_string();
            let turn_id = params["turnId"].as_str().unwrap_or("").to_string();
            if sid.is_empty() || turn_id.is_empty() {
                return Err(AgentError::InvalidBoundary(
                    "agent/turn/start 缺少 sessionId/turnId".into(),
                ));
            }
            let call_id = params["callId"]
                .as_str()
                .filter(|c| !c.is_empty())
                .map(str::to_string);
            // 瞬态会话（durable meta 在 #water-session；turn 参数由此传入——不再自持配置）
            // M1（未公开的设计文档 §5）：agentTarget 定义 id 解析——session 绑定
            // （"#water-agent" 缺省/插件 id）或定义 id（"water-agent:code"）→ 注册表查定义
            let agent_target = params["agentTarget"].as_str().unwrap_or("").to_string();
            // 工作会话模式：会话根感知解析（项目域 .water/agents 短名/全 id）
            let definition =
                crate::core::agent_registry::resolve_for_root(state, &agent_target, &root)
                    .ok_or_else(|| {
                        AgentError::InvalidBoundary(format!(
                            "agentTarget '{}' 无在册定义（agent/list 可查）",
                            agent_target
                        ))
                    })?;
            // 无目录会话限定对话型 agent（requiresWorkspace=false 声明位）：
            // session/new 创建时已拦，此处兜底覆盖 configure 切换 agent 后的首个 submit
            if root.is_empty() && definition.requires_workspace {
                return Err(AgentError::InvalidBoundary(format!(
                    "会话未绑定项目目录，agent '{}' 需要工作区（requiresWorkspace）；请切换对话型 agent（如 water-agent:office）或为会话设置目录",
                    if agent_target.is_empty() { "water-agent:code" } else { &agent_target })));
            }
            let additional_roots: Vec<String> = params["additionalRoots"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(String::from))
                        .collect()
                })
                .unwrap_or_default();
            // 附加目录 sidecar：identity 段 render 回调按 sessionId 查（context 侧只传 rootPath）
            state
                .session_dirs
                .insert(sid.clone(), additional_roots.clone());
            let session = SessionMeta {
                session_id: sid.clone(),
                root_path: root,
                additional_roots,
                title: String::new(),
                posture: serde_json::from_value(json!(params["posture"])).unwrap_or(Posture::Agent),
                model: if definition.default_model.is_empty() {
                    params["model"].as_str().unwrap_or("").to_string()
                } else {
                    definition.default_model.clone()
                },
                created_at: 0,
                last_active_at: 0,
                state: "active".into(),
                is_subagent: false,
                parent_id: None,
                agent_target: if agent_target.is_empty() {
                    "water-agent:code".into()
                } else {
                    agent_target.clone()
                },
            };
            let handle = state
                .sessions
                .entry(sid.clone())
                .or_insert_with(|| {
                    Arc::new(crate::core::agent_loop::SessionHandle::new(session.posture))
                })
                .clone();
            // 会话级互斥（-32091；session 已保证单飞，此处双保险）
            if handle.busy.swap(true, std::sync::atomic::Ordering::SeqCst) {
                return Err(AgentError::SessionBusy(format!("turn 进行中（{sid}）")));
            }
            // posture 单元同步本 turn 参数（句柄跨 turn 复用，session/submit 已带最新值）
            *handle.posture.write().unwrap() = session.posture;
            state.turn_register(&sid, &turn_id, call_id.clone());
            // turn started 时间线事件由 session/submit 注册（B+ T2）——agent 不再直发
            let st = state.clone();
            let spawn_turn_id = turn_id.clone();
            let spawn_call_id = call_id.clone();
            tokio::spawn(async move {
                run_relay_chain(st, session, spawn_turn_id, spawn_call_id).await;
            });
            let mut resp = json!({ "turnId": turn_id });
            if let Some(cid) = &call_id {
                resp["callId"] = json!(cid);
            }
            Ok(resp)
        }

        // ── 门面转发目标（steer/queue/interrupt/status）──
        "agent/turn/status" => {
            // 14D 前置契约缺口②：turn 状态查询（session 僵尸核实也走此面）
            let sid = params["sessionId"].as_str().unwrap_or("");
            let turn_id: Option<String> =
                params["turnId"].as_str().map(str::to_string).or_else(|| {
                    params["callId"]
                        .as_str()
                        .and_then(|c| state.turns_by_call.get(c).map(|t| t.key().clone()))
                });
            let unknown = || Ok(json!({ "status": "unknown" }));
            let Some(tid) = turn_id else { return unknown() };
            let Some(rec) = state.turns.get(&tid) else {
                return unknown();
            };
            if sid.is_empty() || rec.session_id != sid {
                return unknown();
            }
            let mut resp = json!({
                "turnId": tid,
                "sessionId": rec.session_id,
                "status": rec.status,
            });
            if let Some(sr) = &rec.stop_reason {
                resp["stopReason"] = json!(sr);
            }
            if let Some(u) = &rec.usage {
                resp["usage"] = u.clone();
            }
            if let Some(cid) = &rec.call_id {
                resp["callId"] = json!(cid);
            }
            Ok(resp)
        }

        "agent/turn/interrupt" => {
            let sid = params["sessionId"].as_str().unwrap_or("");
            if let Some(h) = state.sessions.get(sid) {
                h.cancel_current_turn();
            }
            Ok(json!({ "ok": true }))
        }

        // posture 即时生效（#water-session session/configure 转发）：更新共享单元，
        // turn 进行中下一次工具调用即用新值；会话空闲无句柄——下 turn 自 meta 读取
        "agent/turn/configure" => {
            let sid = params["sessionId"].as_str().unwrap_or("");
            let posture: Posture =
                serde_json::from_value(json!(params["posture"])).map_err(|_| {
                    AgentError::InvalidBoundary(format!("非法 posture: {}", params["posture"]))
                })?;
            if let Some(h) = state.sessions.get(sid) {
                *h.posture.write().unwrap() = posture;
            }
            Ok(json!({ "ok": true }))
        }

        "agent/turn/steer" => {
            let sid = params["sessionId"].as_str().unwrap_or("");
            let text = params["text"].as_str().unwrap_or("").to_string();
            if text.is_empty() {
                return Err(AgentError::InvalidBoundary("empty steer text".into()));
            }
            let handle = state
                .sessions
                .get(sid)
                .ok_or_else(|| AgentError::SessionNotFound(sid.into()))?;
            if !handle.busy.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(AgentError::InvalidBoundary(
                    "会话空闲，steer 应走 submit".into(),
                ));
            }
            handle.inbox.lock().unwrap().push_steer(text);
            Ok(json!({ "ok": true }))
        }

        "agent/turn/queueRemove" => {
            let sid = params["sessionId"].as_str().unwrap_or("");
            let idx = params["index"].as_u64().unwrap_or(usize::MAX as u64) as usize;
            let handle = state
                .sessions
                .get(sid)
                .ok_or_else(|| AgentError::SessionNotFound(sid.into()))?;
            let removed = handle.inbox.lock().unwrap().remove_queue_at(idx);
            match removed {
                Some(text) => Ok(json!({ "ok": true, "removed": text })),
                None => Err(AgentError::InvalidBoundary(format!(
                    "队列第 {idx} 项不存在"
                ))),
            }
        }

        "agent/turn/queue" => {
            let sid = params["sessionId"].as_str().unwrap_or("");
            let items = params["items"].as_array().cloned().unwrap_or_default();
            if items.is_empty() {
                return Err(AgentError::InvalidBoundary("empty queue items".into()));
            }
            let handle = state
                .sessions
                .get(sid)
                .ok_or_else(|| AgentError::SessionNotFound(sid.into()))?;
            let mut queued = 0usize;
            let mut evicted_count = 0usize;
            {
                let mut inbox = handle.inbox.lock().unwrap();
                for item in items {
                    if let Some(text) = item["text"].as_str().filter(|s| !s.is_empty()) {
                        if inbox.push_queue(text.to_string()).is_some() {
                            evicted_count += 1;
                        }
                        queued += 1;
                    }
                }
            }
            // 未公开的设计文档 §7：queueEvicted 经 session/publish 按会话路由——无目录会话也送达
            // （原 workspace 直发按 rootPath 过滤，空 root 时被整体吞掉）
            if evicted_count > 0 {
                crate::notify::publish_session_event(
                    state,
                    sid,
                    json!({
                        "sessionId": sid, "kind": "queueEvicted", "count": evicted_count,
                    }),
                )
                .await;
            }
            Ok(json!({ "queued": queued }))
        }

        // ── 兼容 shim：flow 14D 存量契约（water/session/new + water/turn/start → session 门面）──
        "water/session/new" => {
            // 兼容 shim：客户端调用未显式携带 rootPath 键——先以原始客户端 routing_id
            // 反查注入，再转发 session（插件间转发后 source=agent，session 反查必得 null——
            // 评审 C2）。显式携带（含空串 = 无目录会话意图）一律透传不注入。
            let mut p = params;
            if p.get("rootPath").is_none() {
                if let Some(rid) = &_source {
                    if let Ok(ws) = crate::rpc::call_plugin_rpc(
                        state,
                        "#core-workspace",
                        "workspace/getClientWorkspace",
                        json!({ "routingId": rid }),
                        5,
                    )
                    .await
                    {
                        if let Some(root) = ws["rootPath"].as_str().filter(|s| !s.is_empty()) {
                            p["rootPath"] = json!(root);
                        }
                    }
                }
            }
            let v = crate::rpc::call_plugin_rpc(state, "#water-session", "session/new", p, 10)
                .await
                .map_err(|e| {
                    AgentError::Internal(format!("session/new 转发失败（flow 兼容 shim）: {e}"))
                })?;
            Ok(v)
        }

        "water/turn/start" => {
            let v = crate::rpc::call_plugin_rpc(
                state,
                "#water-session",
                "session/submit",
                json!({
                    "sessionId": params["sessionId"],
                    "text": params["text"],
                    "callId": params["callId"],
                }),
                20,
            )
            .await
            .map_err(|e| {
                AgentError::Internal(format!("session/submit 转发失败（flow 兼容 shim）: {e}"))
            })?;
            Ok(v)
        }

        // ── agent 私有面 ──

        // task 工具执行体（未公开的设计文档 §6 收编）：#water-tools 执行链回调。
        // guard/审批/取消发起在链内；本回调只负责派生（run_subagent）与产出回流。
        "task/executeTool" => {
            Ok(json!(crate::task_exec::execute(&state, params, route_id).await))
        }

        "water/config/get" => {
            let cfg = std::fs::read_to_string(state.data_dir.join("agent-config.json"))
                .ok()
                .and_then(|s| serde_json::from_str::<Value>(&s).ok())
                .unwrap_or_else(|| json!({}));
            Ok(cfg)
        }
        "water/config/set" => {
            let p = params;
            let path = state.data_dir.join("agent-config.json");
            let tmp = path.with_extension("tmp");
            std::fs::write(&tmp, serde_json::to_string_pretty(&p)?)
                .map_err(|e| AgentError::Internal(e.to_string()))?;
            std::fs::rename(&tmp, &path).map_err(|e| AgentError::Internal(e.to_string()))?;
            Ok(json!({ "ok": true }))
        }

        // ── checkpoint 面（批1 引擎自 water-tools 迁入；session 门面转发，
        //    rootPath 显式传入。参数/返回与旧 tools/checkpoint/* 完全同形——
        //    §2.4 前端零改动）──
        "agent/checkpoint/list" => {
            let root = params["rootPath"].as_str().unwrap_or("");
            let sid = params["sessionId"].as_str().unwrap_or("");
            let items =
                crate::checkpoint::list_points(std::path::Path::new(root), &state.data_dir, sid)
                    .await?;
            let v: Vec<_> = items
                .iter()
                .map(|c| {
                    json!({
                        "checkpointId": c.checkpoint_id, "seq": c.seq, "createdAt": c.created_at,
                    })
                })
                .collect();
            Ok(json!({ "items": v }))
        }

        "agent/checkpoint/diff" => {
            let root = params["rootPath"].as_str().unwrap_or("");
            let cp = params["checkpointId"].as_str().unwrap_or("");
            let files =
                crate::checkpoint::diff_point(std::path::Path::new(root), &state.data_dir, cp)
                    .await?;
            let v: Vec<_> = files
                .iter()
                .map(|f| json!({ "path": f.path, "diff": f.diff }))
                .collect();
            Ok(json!({ "files": v }))
        }

        "agent/checkpoint/restore" => {
            let root = params["rootPath"].as_str().unwrap_or("");
            let sid = params["sessionId"].as_str().unwrap_or("");
            let cp = params["checkpointId"].as_str().unwrap_or("");
            // restore 前自动安全点（平移旧 tools main.rs:493-496 语义）：先把目标
            // 清单内文件的现内容 blob 成 safety 点——restore 误操作可再回滚；
            // 安全点失败不拦截 restore 本体（best-effort）
            let seq =
                crate::checkpoint::next_seq(std::path::Path::new(root), &state.data_dir, sid).await;
            let touches =
                crate::checkpoint::safety_touches(std::path::Path::new(root), &state.data_dir, cp)
                    .await;
            if let Ok(t) = touches {
                if let Err(e) = crate::checkpoint::save_point(
                    std::path::Path::new(root),
                    &state.data_dir,
                    sid,
                    seq,
                    "safety",
                    t,
                )
                .await
                {
                    tracing::warn!("restore 前安全点建立失败（{sid}）: {e}");
                }
            }
            let outcome =
                crate::checkpoint::restore_point(std::path::Path::new(root), &state.data_dir, cp)
                    .await?;
            // 返回体与旧同形 {ok:true}；skipped 非空时附加提示（清单内未纳入
            // 恢复的文件——>20MB 等）
            let mut resp = json!({ "ok": true });
            if !outcome.skipped.is_empty() {
                resp["skipped"] = serde_json::to_value(&outcome.skipped).unwrap_or(json!([]));
            }
            Ok(resp)
        }

        "agent/checkpoint/fileContent" => {
            let root = params["rootPath"].as_str().unwrap_or("");
            let cp = params["checkpointId"].as_str().unwrap_or("");
            let path = params["path"].as_str().unwrap_or("");
            let content = crate::checkpoint::file_content(
                std::path::Path::new(root),
                &state.data_dir,
                cp,
                path,
            )
            .await?;
            Ok(json!({ "content": content }))
        }

        other => Err(AgentError::Internal(format!("unknown method: {other}"))),
    }
}

/// 接力链驱动（§3.4）：turn 完成 → 队首接力（session/relay 原子切换）→ 队空关账。
/// 退出路径必落 turn 终态（session/turn/end——D1 不变量④；relay 失败也关账防忙碌态悬挂）。
async fn run_relay_chain(
    state: Arc<State>,
    mut session: SessionMeta,
    mut turn_id: String,
    mut cur_call_id: Option<String>,
) {
    // M1：会话绑定的 agent 定义 id（session/submit 载荷透传；缺省 water-agent:code）
    let relay_agent_target = session.agent_target.clone();
    loop {
        // panic 防护：loop 内 panic（压缩/工具等）转 failed turn 关账，不悬挂会话忙碌态
        // M1：定义随链携带（每 turn 经 id 反查注册表——热更新生效）；
        // 工作会话模式：会话根感知（项目域短名/全 id，接力链同样生效）
        let definition = crate::core::agent_registry::resolve_for_root(
            &state,
            &relay_agent_target,
            &session.root_path,
        )
        .unwrap_or_else(|| crate::core::agent_registry::builtin_default("").expect("内置缺省恒在"));
        let outcome = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(
            crate::core::agent_loop::run_turn(
                state.clone(),
                session.clone(),
                turn_id.clone(),
                definition,
            ),
        ))
        .await
        .unwrap_or_else(|p| {
            let msg = if let Some(s) = p.downcast_ref::<&str>() {
                (*s).to_string()
            } else if let Ok(s) = p.downcast::<String>() {
                *s
            } else {
                "unknown panic".to_string()
            };
            tracing::error!("run_turn panicked: {}", msg);
            crate::core::agent_loop::TurnOutcome {
                stop_reason: "error".into(),
                usage: serde_json::json!({}),
                needs_input: None,
            }
        });
        state.turn_finish(&turn_id, &outcome.stop_reason, outcome.usage.clone());
        // turn 终态时间线（turnEnd/usage）由 session/relay|session/turn/end 注册（B+ T2）；
        // agent 仅保留 #core-mq flow 终态发布（shape=water-v1，独立职责非旁路）
        crate::core::agent_loop::publish_turn_terminal_for_call(
            &state,
            &session,
            &turn_id,
            &outcome,
            cur_call_id.as_deref(),
        )
        .await;
        cur_call_id = None; // 首 turn 关联调用方 callId；接力 turn 无外部关联
        let sid = session.session_id.clone();

        // 决策：user_cancel 的 turn 完成后不接力、清空队列——
        // interrupt 取消当前 turn，用户连按停止期望全停
        if outcome.stop_reason == "user_cancel" {
            if let Some(h) = state.sessions.get(&sid) {
                let mut inbox = h.inbox.lock().unwrap();
                while inbox.pop_queue().is_some() {}
            }
            close_turn(&state, &sid, &turn_id, &outcome).await;
            break;
        }

        let next = state
            .sessions
            .get(&sid)
            .and_then(|h| h.inbox.lock().unwrap().pop_queue());
        match next {
            Some(text) => {
                // 接力：turnEnd(prev) + user(next) + turnStart(next) 同锁一笔（session 原子切换）
                let relay = crate::rpc::call_plugin_rpc(
                    &state,
                    "#water-session",
                    "session/relay",
                    json!({
                        "sessionId": sid,
                        "prevTurnId": turn_id,
                        "terminal": {
                            "status": stop_reason_status(&outcome.stop_reason),
                            "stopReason": outcome.stop_reason,
                            "usage": outcome.usage,
                        },
                        "text": text,
                    }),
                    15,
                )
                .await;
                match relay {
                    Ok(v) => {
                        turn_id = v["turnId"].as_str().unwrap_or_default().to_string();
                        if turn_id.is_empty() {
                            tracing::error!("session/relay 未返回 turnId（{sid}）——关账停止接力");
                            close_turn(&state, &sid, &turn_id, &outcome).await;
                            break;
                        }
                        // 接力 turn 取最新配置（configure 下 turn 生效）
                        if let Some(m) = v["model"].as_str().filter(|s| !s.is_empty()) {
                            session.model = m.to_string();
                        }
                        if let Some(p) = v["posture"].as_str() {
                            if let Ok(posture) =
                                serde_json::from_str::<Posture>(&format!("\"{p}\""))
                            {
                                session.posture = posture;
                                // 共享单元同刷（dispatch_tool 活读源；空闲期 configure 已直写）
                                if let Some(h) = state.sessions.get(&sid) {
                                    *h.posture.write().unwrap() = posture;
                                }
                            }
                        }
                        state.turn_register(&sid, &turn_id, None);
                        // 接力 turn started 时间线事件由 session/relay 注册（B+ T2）
                    }
                    Err(e) => {
                        tracing::warn!("session/relay 失败（{sid}）: {e}——关账停止接力");
                        close_turn(&state, &sid, &turn_id, &outcome).await;
                        break;
                    }
                }
            }
            None => {
                close_turn(&state, &sid, &turn_id, &outcome).await;
                break;
            }
        }
    }
    // busy 复位（agent 侧 steer/queue 校验用；账本忙碌态以 session 为准）
    if let Some(h) = state.sessions.get(&session.session_id) {
        h.busy.store(false, std::sync::atomic::Ordering::SeqCst);
    }
    // 释放在途自动续跑并发闸；只有队列里显式 resume=true 的完成事件会被推进，
    // 普通后台完成仍只待下一用户 turn 注入。
    crate::core::background_jobs::turn_chain_finished(state, session.session_id).await;
}

/// turn 终态关账（幂等 best-effort；session 不可达时由僵尸核实兜底收敛）
async fn close_turn(
    state: &Arc<State>,
    sid: &str,
    turn_id: &str,
    outcome: &crate::core::agent_loop::TurnOutcome,
) {
    if turn_id.is_empty() {
        return;
    }
    let r = crate::rpc::call_plugin_rpc(
        state,
        "#water-session",
        "session/turn/end",
        json!({
            "sessionId": sid,
            "turnId": turn_id,
            "status": stop_reason_status(&outcome.stop_reason),
            "stopReason": outcome.stop_reason,
            "usage": outcome.usage,
        }),
        15,
    )
    .await;
    if let Err(e) = r {
        tracing::warn!("session/turn/end 失败（{sid}/{turn_id}）: {e}——账本忙碌态由僵尸核实收敛");
    }
}

#[cfg(test)]
mod configure_tests {
    use super::*;
    use crate::core::agent_loop::SessionHandle;
    use dashmap::DashMap;
    use std::sync::Arc;

    fn make_state(tag: &str) -> Arc<State> {
        let (tx, _rx) = tokio::sync::mpsc::channel(16);
        let dir = std::env::temp_dir().join(format!(
            "water-agent-configure-tests-{}-{}",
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

    // agent/turn/configure 直写共享单元——turn 中下一次工具调用即用新值
    #[tokio::test]
    async fn configure_updates_live_posture_cell() {
        let st = make_state("cell");
        let handle = Arc::new(SessionHandle::new(Posture::Agent));
        st.sessions.insert("s1".into(), handle.clone());

        handle_request(
            "agent/turn/configure",
            None,
            json!({"sessionId": "s1", "posture": "fullAccess"}),
            None,
            &st,
        )
        .await
        .unwrap();
        assert_eq!(*handle.posture.read().unwrap(), Posture::FullAccess);

        // 再切回 Ask（降级路径同通道）
        handle_request(
            "agent/turn/configure",
            None,
            json!({"sessionId": "s1", "posture": "ask"}),
            None,
            &st,
        )
        .await
        .unwrap();
        assert_eq!(*handle.posture.read().unwrap(), Posture::Ask);
    }

    // 非法 posture 拒绝；未知会话（空闲无句柄）best-effort 返回 ok
    #[tokio::test]
    async fn configure_rejects_invalid_and_tolerates_unknown_session() {
        let st = make_state("edge");
        let err = handle_request(
            "agent/turn/configure",
            None,
            json!({"sessionId": "s1", "posture": "yolo"}),
            None,
            &st,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, AgentError::InvalidBoundary(_)));

        let resp = handle_request(
            "agent/turn/configure",
            None,
            json!({"sessionId": "ghost", "posture": "ask"}),
            None,
            &st,
        )
        .await
        .unwrap();
        assert_eq!(resp["ok"], json!(true));
    }

    // 身份段 render（2026-11-25 persona 只替换身份句）：会话句柄里登记的本 turn 手册
    // 成为身份段首句，目录/环境/规则行照旧；未登记（无句柄或尚未执行 turn）回落
    // 缺省身份句
    #[tokio::test]
    async fn identity_render_uses_session_persona() {
        use crate::core::identity::IdentityPrompt;
        let st = make_state("identity-render");
        let req = json!({"sectionId": "agent:identity", "sessionId": "s1", "rootPath": "D:/proj"});
        // 无句柄：缺省身份句
        let resp = handle_request("contextSection/render", None, req.clone(), None, &st)
            .await
            .unwrap();
        let dflt = resp["content"].as_str().unwrap().to_string();
        assert!(dflt.starts_with("你是 Melon Work 内置的 AI 编程助手 water。"), "{dflt}");

        // 有句柄、尚未执行 turn：仍为缺省
        let handle = Arc::new(SessionHandle::new(Posture::Agent));
        st.sessions.insert("s1".into(), handle.clone());
        let resp = handle_request("contextSection/render", None, req.clone(), None, &st)
            .await
            .unwrap();
        assert_eq!(resp["content"], json!(dflt));

        // loop 写入手册（主 turn）：只换身份句，其余照旧
        *handle.identity.write().unwrap() = Some(IdentityPrompt {
            persona: "你是协调 agent。".into(),
            spawned: false,
        });
        let resp = handle_request("contextSection/render", None, req.clone(), None, &st)
            .await
            .unwrap();
        let c = resp["content"].as_str().unwrap();
        assert!(c.starts_with("你是协调 agent。\n当前工作区根目录：D:/proj"), "{c}");
        assert!(c.contains("可派 task 工具诊断"), "主 turn 规则行不变");
        assert!(!c.contains("Melon Work 内置的 AI 编程助手"), "缺省身份句被手册取代");
        assert_eq!(resp["degraded"], json!(false));

        // 子代理：规则行不引导派 task
        *handle.identity.write().unwrap() = Some(IdentityPrompt {
            persona: "探索手册".into(),
            spawned: true,
        });
        let resp = handle_request("contextSection/render", None, req, None, &st)
            .await
            .unwrap();
        let c = resp["content"].as_str().unwrap();
        assert!(c.starts_with("探索手册\n当前工作区根目录：D:/proj"), "{c}");
        assert!(!c.contains("task 工具诊断"));
    }

    // agent/taskStatus 路由登记：initialize 能力面列出；空请求防御式返回 tasks=[]
    #[tokio::test]
    async fn task_status_route_registered() {
        let st = make_state("task-status");
        let init = handle_request("initialize", None, json!({}), None, &st)
            .await
            .unwrap();
        assert!(init["capabilities"]["methods"]
            .as_array()
            .unwrap()
            .contains(&json!("agent/taskStatus")));
        assert!(init["capabilities"]["methods"]
            .as_array()
            .unwrap()
            .contains(&json!("agent/resolveOutcome")));
        let resp = handle_request(
            "agent/taskStatus",
            None,
            json!({"taskIds": [], "sessionId": "s1"}),
            None,
            &st,
        )
        .await
        .unwrap();
        assert_eq!(resp, json!({"tasks": []}));
    }

    /// 显式解除：先写 outcomeResolved 执行轨，再按 session+toolUseId 删除未决指纹。
    #[tokio::test]
    async fn resolve_outcome_records_trace_and_releases_pending_write() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let st = Arc::new(State {
            session_dirs: DashMap::new(),
            agents: DashMap::new(),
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
            data_dir: std::env::temp_dir(),
        });
        st.pending_writes.insert(
            "fingerprint-1".into(),
            crate::tools::PendingWrite {
                session_id: "s1".into(),
                turn_id: "t1".into(),
                tool_use_id: "w1".into(),
                call_id: "wa-s1-w1".into(),
                tool: "write".into(),
                canonical_args: "{\"content\":\"x\",\"path\":\"a\"}".into(),
            },
        );

        let task_state = st.clone();
        let task = tokio::spawn(async move {
            handle_request(
                "agent/resolveOutcome",
            None,
                json!({"sessionId":"s1", "toolUseId":"w1"}),
                None,
                &task_state,
            )
            .await
        });
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("等 outcomeResolved append 超时")
            .expect("通道关闭");
        assert_eq!(frame.header.target.as_deref(), Some("#water-session"));
        let Message::Request(req) = Message::from_bytes(&frame.body).unwrap() else {
            panic!("应是 session/append Request")
        };
        assert_eq!(req.method, "session/append");
        assert_eq!(req.params["sessionId"], "s1");
        let event = &req.params["entries"][0]["event"];
        assert_eq!(event["op"], "outcomeResolved");
        assert_eq!(event["toolUseId"], "w1");
        assert_eq!(event["callId"], "wa-s1-w1");
        assert_eq!(event["resolution"], "allowReplay");
        let id = req.id.as_str().unwrap().to_string();
        assert!(st.rpc.reply_for_test(&id, Ok(json!({"fromSeq":1,"toSeq":1}))).await, "应有待回执的调用");

        let response = task.await.unwrap().unwrap();
        assert_eq!(response["ok"], true);
        assert_eq!(response["resolved"], true);
        assert!(st.pending_writes.is_empty());

        // 重启后内存 pending 已失：仍须写持久解除，不得假成功。
        let task_state = st.clone();
        let second_task = tokio::spawn(async move {
            handle_request(
                "agent/resolveOutcome",
            None,
                json!({"sessionId":"s1", "toolUseId":"w1"}),
                None,
                &task_state,
            )
            .await
        });
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("等空 pending 的 outcomeResolved append 超时")
            .expect("通道关闭");
        let Message::Request(req) = Message::from_bytes(&frame.body).unwrap() else {
            panic!("应是 session/append Request")
        };
        let event = &req.params["entries"][0]["event"];
        assert_eq!(event["op"], "outcomeResolved");
        assert_eq!(event["sessionId"], "s1");
        assert_eq!(event["toolUseId"], "w1");
        let id = req.id.as_str().unwrap().to_string();
        assert!(st.rpc.reply_for_test(&id, Ok(json!({"fromSeq":2,"toSeq":2}))).await, "应有待回执的调用");
        let second = second_task.await.unwrap().unwrap();
        assert_eq!(second["resolved"], false);
        assert_eq!(second["persisted"], true);
    }

    /// 未公开的设计文档 §7 收口：queueEvicted 经 session/publish（Notification → #water-session，
    /// 按会话路由）——无 rootPath 的无目录会话也送达（原按 rootPath 直发被吞）
    #[tokio::test]
    async fn queue_evicted_publishes_via_session_publish_without_root() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(16);
        let dir = std::env::temp_dir().join(format!(
            "water-agent-configure-tests-{}-queue-evicted",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let st = Arc::new(State {
            session_dirs: DashMap::new(),
            agents: DashMap::new(),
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
        });
        // 预填满队列（容量 100）——下一次入队驱逐最旧一条
        let handle = Arc::new(SessionHandle::new(Posture::Agent));
        {
            let mut inbox = handle.inbox.lock().unwrap();
            for i in 0..crate::core::inbox::QUEUE_CAPACITY {
                let _ = inbox.push_queue(format!("q{i}"));
            }
        }
        st.sessions.insert("s1".into(), handle);

        // 无 rootPath（无目录会话）也应发出 queueEvicted
        let resp = handle_request(
            "agent/turn/queue",
            None,
            json!({"sessionId": "s1", "items": [{"text": "溢出项"}]}),
            None,
            &st,
        )
        .await
        .unwrap();
        assert_eq!(resp, json!({"queued": 1}));

        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .expect("等 queueEvicted publish 超时")
            .expect("通道关闭");
        assert_eq!(frame.header.target.as_deref(), Some("#water-session"));
        let Message::Notification(n) = Message::from_bytes(&frame.body).unwrap() else {
            panic!("应是 Notification")
        };
        assert_eq!(n.method, "session/publish");
        assert_eq!(
            n.params["routeSessionId"], "s1",
            "按会话路由（非 rootPath）"
        );
        assert_eq!(n.params["method"], "water/onSessionEvent");
        assert_eq!(
            n.params["params"],
            json!({
                "sessionId": "s1", "kind": "queueEvicted", "count": 1,
            })
        );
        // 唯一出站帧——无 workspace 项目级直发旁路
        assert!(rx.try_recv().is_err());
    }
}

/// 账本终态 status 映射（内部计划 §6.3）：needs_input 是「终态但可续跑」——
/// 按 completed 入账（与 session/turn/end 侧 map_stop_reason 一致），不落 failed
#[cfg(test)]
mod stop_reason_status_tests {
    use super::stop_reason_status;

    #[test]
    fn needs_input_maps_to_completed_not_failed() {
        assert_eq!(stop_reason_status("end_turn"), "completed");
        assert_eq!(stop_reason_status("needs_input"), "completed");
        assert_eq!(stop_reason_status("user_cancel"), "interrupted");
        assert_eq!(stop_reason_status("error"), "failed");
        assert_eq!(stop_reason_status("max_turns"), "failed");
    }
}
