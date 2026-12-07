// ── 消息派发 + guard/* 方法面 ──

use std::sync::Arc;

use melon_protocol::{Frame, Message};
use melon_rpc::IncomingRequest;
use serde_json::{json, Value};

use crate::audit::args_digest;
use crate::broker::PendingMeta;
use crate::engine;
use crate::model::*;
use crate::State;

/// 入站请求的处理与回执：处理完恰好回一次。终态恰好一次由核心记账（规范 RE-2），
/// 回复带显式 Mode: final（RE-3）。
pub async fn serve(ctx: IncomingRequest, state: Arc<State>) {
    let source = ctx.source().map(str::to_string);
    let result = handle_request(ctx.method(), ctx.params().clone(), source, &state).await;
    let sent = match result {
        Ok(v) => ctx.respond(v).await,
        // AlreadyResolved 携带真实终态时经 error.data 下发（未公开的设计文档 §7.1）
        Err(e) => match e.data() {
            Some(data) => ctx.respond_error(e.code(), e.to_string(), Some(data)).await,
            None => ctx.respond_error(e.code(), e.to_string(), None).await,
        },
    };
    if let Err(e) = sent {
        tracing::debug!(route = ctx.route_id(), error = %e, "reply not sent");
    }
}

/// 插件间通知分流（由 main 读循环派发；本插件只关心 initialized，其余记日志）
pub fn handle_notification(method: &str) {
    match method {
        "initialized" => tracing::info!("#water-guard initialized"),
        other => tracing::debug!("unhandled notification: {}", other),
    }
}

async fn handle_request(
    method: &str,
    params: Value,
    source: Option<String>,
    state: &Arc<State>,
) -> Result<Value, GuardError> {
    match method {
        "initialize" => Ok(json!({
            "name": "Water Guard",
            "version": env!("CARGO_PKG_VERSION"),
            "capabilities": { "methods": [
                "guard/evaluate", "guard/resolve", "guard/getResolution", "guard/listPending",
                "guard/sessionEnded", "guard/rules/list", "guard/rules/upsert",
                "guard/rules/delete", "guard/prompt"
            ]}
        })),
        "health/ping" => Ok(json!({ "status": "ok" })),
        "guard/evaluate" => handle_evaluate(params, source, state).await,
        "guard/resolve" => handle_resolve(params, state).await,
        "guard/prompt" => handle_prompt(params, source, state).await,
        "guard/getResolution" => {
            // 未公开的设计文档 §7.1：最终决议查询——tools 注册 waiter 后补查一次，关闭
            // "pending 已公开、waiter 尚未注册"的快速决议假等待窗口
            let approval_id = params["approvalId"].as_str().unwrap_or("");
            match state.broker.get_resolution(approval_id) {
                Some(rec) => Ok(json!({
                    "found": true,
                    "decision": rec.decision,
                    "by": rec.by,
                    "reason": rec.reason,
                    "ts": rec.ts,
                })),
                None => Ok(json!({ "found": false })),
            }
        }
        "guard/listPending" => {
            let root = params["rootPath"].as_str();
            let session = params["sessionId"].as_str();
            let items = state.broker.list(root, session);
            Ok(json!({ "items": items }))
        }
        "guard/sessionEnded" => {
            let session_id = params["sessionId"].as_str().unwrap_or("");
            state.rules.clear_session(session_id);
            for pending in state.broker.session_cleanup(session_id) {
                emit_approval_resolved(state, &pending, ResolveDecision::Cancelled,
                    "#water-guard:sessionEnded", Some("会话结束，挂起审批收敛")).await;
                publish_approval_resolved(state, &pending, ResolveDecision::Cancelled,
                    "#water-guard:sessionEnded", "sessionEnded").await;
            }
            Ok(json!({ "ok": true }))
        }
        "guard/rules/list" => handle_rules_list(params, state).await,
        "guard/rules/upsert" => handle_rules_upsert(params, state).await,
        "guard/rules/delete" => handle_rules_delete(params, state).await,
        other => Err(GuardError::Internal(format!("unknown method: {other}"))),
    }
}

/// guard/evaluate：决策管线 → Allow 直过 / Deny 附 reason / Prompt 建 pending
async fn handle_evaluate(params: Value, source: Option<String>, state: &Arc<State>) -> Result<Value, GuardError> {
    let start = std::time::Instant::now();
    let req: EvaluateRequest = serde_json::from_value(params)?;
    // 用户规则预取（TTL 缓存，#core-config 不可用时降级空）
    let user_rules = state.rules.user_rules(state).await;
    let outcome = engine::evaluate(&req, &state.rules, &user_rules);

    let resp = match outcome.decision {
        Decision::Allow => EvaluateResponse { decision: Decision::Allow, approval_id: None, reason: None },
        Decision::Deny => EvaluateResponse {
            decision: Decision::Deny, approval_id: None,
            reason: Some(outcome.reason.clone().unwrap_or_else(|| "规则拒绝".into())),
        },
        Decision::Prompt => {
            let justification = outcome.reason.clone()
                .or_else(|| outcome.matched_rules.first().cloned())
                .unwrap_or_else(|| "分级×姿态需审批".into());
            let pending = state.broker.create(&PendingMeta {
                session_id: req.session_id.clone(),
                tool_call_id: req.tool_call_id.clone(),
                root_path: req.root_path.clone(),
                tool: req.tool.clone(),
                args_summary: json!(args_digest(&req.args)),
                // 创建期从原始 args 推导（M4 复评波次二：原 resolve 期从 digest
                // 推导是 JSON 碎片永不命中——审批即授权形同虚设的根因）
                rule_pattern: derive_rule_pattern(&req.tool, &req.args),
                risk: outcome.final_risk,
                posture: req.posture,
                justification,
                requester: source.unwrap_or_else(|| "#water-agent".into()),
            });
            EvaluateResponse {
                decision: Decision::Prompt,
                approval_id: Some(pending.approval_id),
                reason: outcome.reason.clone(),
            }
        }
    };

    // 凡执行必留痕
    state.auditor.record(&AuditEntry {
        ts: chrono::Utc::now().timestamp(),
        session_id: req.session_id.clone(),
        root_path: req.root_path.clone(),
        tool: req.tool.clone(),
        args_digest: args_digest(&req.args),
        risk: outcome.final_risk,
        posture: req.posture,
        decision: outcome.decision,
        matched_rules: outcome.matched_rules.clone(),
        approval_id: resp.approval_id.clone(),
        by: None,
        duration_ms: start.elapsed().as_millis() as u64,
    });
    Ok(serde_json::to_value(resp)?)
}

/// guard/prompt：外部直接建 pending（机制降级确认——如快照建立失败后的无快照执行确认，
/// 2026-10-14 死锁复盘）。不走决策管线（调用方已知需人工裁决），
/// 但与常规审批同构：broker pending（TTL fail-closed / 落盘重放 / requester 定向回投）+ 审计留痕。
async fn handle_prompt(params: Value, source: Option<String>, state: &Arc<State>) -> Result<Value, GuardError> {
    let tool = params["tool"].as_str()
        .ok_or_else(|| GuardError::Internal("guard/prompt missing tool".into()))?
        .to_string();
    let args_summary = params["argsSummary"].as_str().unwrap_or("").to_string();
    let root_path = params["rootPath"].as_str().unwrap_or("").to_string();
    let session_id = params["sessionId"].as_str().unwrap_or("").to_string();
    let tool_call_id = params["toolCallId"].as_str().unwrap_or("").to_string();
    let justification = params["justification"].as_str()
        .unwrap_or("机制降级确认：需人工裁决是否放行").to_string();
    let risk: Risk = serde_json::from_value(params["risk"].clone())
        .unwrap_or(Risk::C); // 缺省最严档（降级确认本质是高风险放行）
    let posture: Posture = serde_json::from_value(params["posture"].clone())
        .unwrap_or(Posture::Ask);

    let pending = state.broker.create(&PendingMeta {
        session_id,
        tool_call_id,
        root_path,
        tool,
        args_summary: json!(args_summary),
        // 机制降级确认无原始 args——工具级放行（空 pattern，仅命中无 target 工具）
        rule_pattern: String::new(),
        risk,
        posture,
        justification,
        requester: source.unwrap_or_else(|| "#water-agent".into()),
    });
    // 凡执行必留痕（降级确认也是裁决点）
    state.auditor.record(&AuditEntry {
        ts: chrono::Utc::now().timestamp(),
        session_id: pending.session_id.clone(),
        root_path: pending.root_path.clone(),
        tool: pending.tool.clone(),
        args_digest: pending.args_summary.to_string(),
        risk,
        posture,
        decision: Decision::Prompt,
        matched_rules: vec!["机制降级确认（guard/prompt 直接建点）".into()],
        approval_id: Some(pending.approval_id.clone()),
        by: None,
        duration_ms: 0,
    });
    Ok(json!({ "approvalId": pending.approval_id }))
}

/// guard/resolve：决议去重 → 审计 → 通知 agent；allowForSession/always 生成规则
async fn handle_resolve(params: Value, state: &Arc<State>) -> Result<Value, GuardError> {
    let approval_id = params["approvalId"].as_str()
        .ok_or_else(|| GuardError::InvalidDecision("missing approvalId".into()))?;
    let decision: ResolveDecision = serde_json::from_value(params["decision"].clone())
        .map_err(|_| GuardError::InvalidDecision(params["decision"].to_string()))?;
    let by = params["by"].as_str().unwrap_or("unknown");

    let pending = state.broker.resolve(approval_id, decision, by, "resolved")?;

    // 规则生成：allowForSession → 会话规则；always → 用户规则（P0 直接 upsert，§6.4 前端 diff 确认属前端任务）
    match decision {
        ResolveDecision::AllowForSession => {
            state.rules.add_session_rule(&pending.session_id, Rule {
                tool: pending.tool.clone(),
                pattern: pending.rule_pattern.clone(),
                decision: RuleDecision::Allow,
                justification: Some(format!("本会话允许（from {by}）")),
            });
        }
        ResolveDecision::Always => {
            let _ = state.rules.upsert_user_rule(state, Rule {
                tool: pending.tool.clone(),
                pattern: pending.rule_pattern.clone(),
                decision: RuleDecision::Allow,
                justification: Some(format!("总是允许（from {by}）")),
            }).await;
        }
        _ => {}
    }

    state.auditor.record(&AuditEntry {
        ts: chrono::Utc::now().timestamp(),
        session_id: pending.session_id.clone(),
        root_path: pending.root_path.clone(),
        tool: pending.tool.clone(),
        args_digest: pending.args_summary.to_string(),
        risk: pending.risk,
        posture: pending.posture,
        decision: if decision.is_allow_family() { Decision::Allow } else { Decision::Deny },
        matched_rules: vec![format!("审批决议: {decision:?}")],
        approval_id: Some(approval_id.into()),
        by: Some(by.into()),
        duration_ms: 0,
    });

    emit_approval_resolved(state, &pending, decision, by, None).await;
    // 未公开的设计文档 §7 第 3 条：终态双发——控制面回执之外，再经 #water-session 发布
    // （best-effort，失败仅 warn，不影响上方已完成的决议副作用）
    publish_approval_resolved(state, &pending, decision, by, "resolved").await;
    Ok(json!({ "ok": true }))
}

/// 审批即授权 pattern 推导（evaluate 创建期，从原始 args——M4 复评波次二修复）：
/// - bash → 命令首词 + " *"（"cargo *" 前缀族——保留 M2 设计语义，两段确认卡可见）
/// - 文件工具（args.path 非空）→ 路径本身（同路径放行）
/// - 其余（无 command/path：mcp_\*/skill/memory/custom/task 注入与静态第三方）
///   → 空 pattern = 工具级放行（matcher：空 pattern 仅命中空 target）
pub fn derive_rule_pattern(tool: &str, args: &Value) -> String {
    if tool == "bash" {
        let cmd = args["command"].as_str().unwrap_or("");
        let first = cmd.split_whitespace().next().unwrap_or("");
        if first.is_empty() {
            return String::new();
        }
        return format!("{first} *");
    }
    let path = args["path"].as_str().unwrap_or("");
    if !path.is_empty() {
        return path.to_string();
    }
    String::new()
}

/// guard/onApprovalResolved 定向通知 → 等待方（evaluate 调用方插件；旧 pending 回 #water-agent）
pub async fn emit_approval_resolved(
    state: &Arc<State>,
    pending: &ApprovalPending,
    decision: ResolveDecision,
    by: &str,
    reason: Option<&str>,
) {
    let msg = Message::notification("guard/onApprovalResolved", json!({
        "approvalId": pending.approval_id,
        "toolCallId": pending.tool_call_id,
        "decision": decision,
        "by": by,
        "reason": reason,
    }));
    let target = if pending.requester.is_empty() { "#water-agent" } else { &pending.requester };
    let frame = Frame::with_source_and_target("#water-guard", target, msg.to_bytes()).with_mode(melon_protocol::FrameMode::Notify);
    if let Err(e) = state.tx.send(frame).await {
        tracing::warn!("emit onApprovalResolved failed: {}", e);
    }
}

/// 未公开的设计文档 §7 第 3 条：审批权威终态经 #water-session 发布（QoS-0 Notification，
/// 非 Request——防 guard→session 同步等待回环）。
/// 信封：session/publish { routeSessionId=该审批的 sessionId,
///   method="water/onApprovalResolved",
///   params={sessionId, approvalId, decision:"allow"|"deny", by, reason, ts} }；
/// reason 为终态路径（"resolved"/"timeout"/"sessionEnded"/"orphan"）。
/// 无 sessionId 的项目级审批跳过（无会话可路由，§5.3 走审批快照对账）；
/// best-effort——发送失败仅 warn，绝不影响决议本身。
pub async fn publish_approval_resolved(
    state: &Arc<State>,
    pending: &ApprovalPending,
    decision: ResolveDecision,
    by: &str,
    reason: &str,
) {
    if pending.session_id.is_empty() {
        return;
    }
    let msg = Message::notification("session/publish", json!({
        "routeSessionId": pending.session_id,
        "method": "water/onApprovalResolved",
        "params": {
            "sessionId": pending.session_id,
            "approvalId": pending.approval_id,
            // 契约 decision ∈ {"allow","deny"}：allow 族归 allow，Deny/Cancelled
            // 归 deny（fail-closed 收敛视作拒绝，与审计口径一致）
            "decision": if decision.is_allow_family() { "allow" } else { "deny" },
            "by": by,
            "reason": reason,
            "ts": chrono::Utc::now().timestamp(),
        },
    }));
    let frame = Frame::with_source_and_target("#water-guard", "#water-session", msg.to_bytes()).with_mode(melon_protocol::FrameMode::Notify);
    if let Err(e) = state.tx.send(frame).await {
        tracing::warn!("publish onApprovalResolved to #water-session failed: {}", e);
    }
}

/// guard/rules/list：三层合并（标注来源层）
async fn handle_rules_list(params: Value, state: &Arc<State>) -> Result<Value, GuardError> {
    let root = params["rootPath"].as_str().unwrap_or("");
    let mut out: Vec<Value> = Vec::new();
    let user = state.rules.user_rules(state).await;
    for r in user { out.push(json!({ "layer": "user", "rule": r })); }
    if !root.is_empty() {
        let (project, egress) = state.rules.try_project_rules(root)?;
        for r in project { out.push(json!({ "layer": "project", "rule": r })); }
        return Ok(json!({ "rules": out, "egressAllow": egress }));
    }
    Ok(json!({ "rules": out }))
}

async fn handle_rules_upsert(params: Value, state: &Arc<State>) -> Result<Value, GuardError> {
    let rule: Rule = serde_json::from_value(params["rule"].clone())?;
    state.rules.upsert_user_rule(state, rule).await?;
    Ok(json!({ "ok": true }))
}

async fn handle_rules_delete(params: Value, state: &Arc<State>) -> Result<Value, GuardError> {
    let tool = params["tool"].as_str().unwrap_or("");
    let pattern = params["pattern"].as_str().unwrap_or("");
    state.rules.delete_user_rule(state, tool, pattern).await?;
    Ok(json!({ "ok": true }))
}

#[cfg(test)]
mod derive_tests {
    use super::derive_rule_pattern;
    use serde_json::json;

    #[test]
    fn pattern_derivation_matrix() {
        // bash → 命令首词前缀族（保留 M2 "cargo *" 语义，数据源修复）
        assert_eq!(derive_rule_pattern("bash", &json!({"command": "cargo build --release"})), "cargo *");
        assert_eq!(derive_rule_pattern("bash", &json!({"command": ""})), "");
        // 文件工具 → 路径本身
        assert_eq!(derive_rule_pattern("write", &json!({"path": "src/a.rs"})), "src/a.rs");
        // 反斜杠路径同语义（正斜杠样本已覆盖推导逻辑）
        assert_eq!(derive_rule_pattern("mcp_zhipu_web_search", &json!({"query": "x"})), "");
        assert_eq!(derive_rule_pattern("skill_use", &json!({"name": "explore"})), "");
        assert_eq!(derive_rule_pattern("read", &json!({})), "");
    }
}

// ── 未公开的设计文档 §7/§7.1：终态双发 + 原子决议 + getResolution 集成测试 ──
#[cfg(test)]
mod m2_tests {
    use super::*;
    use crate::audit::Auditor;
    use crate::broker::{self, Broker, PendingMeta};
    use crate::rules::RulesManager;
    use melon_protocol::Frame;
    use melon_rpc::Inbound;
    use std::sync::Arc;

    fn make_state(tag: &str) -> (Arc<State>, tokio::sync::mpsc::Receiver<Frame>) {
        let (tx, rx) = tokio::sync::mpsc::channel::<Frame>(64);
        let dir = std::env::temp_dir().join(format!(
            "water-guard-m2-{}-{}", std::process::id(), tag));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let st = Arc::new(State {
            rpc: crate::rpc::new_rpc(tx.clone()),
            tx,
            rules: RulesManager::new(),
            broker: Broker::new(&dir),
            auditor: Auditor::new(&dir),
            data_dir: dir,
        });
        (st, rx)
    }

    fn meta_for(session: &str) -> PendingMeta {
        PendingMeta {
            session_id: session.into(),
            tool_call_id: "tc1".into(),
            root_path: "D:\\proj".into(),
            tool: "write".into(),
            args_summary: serde_json::json!({"path": "a.rs"}),
            rule_pattern: "a.rs".into(),
            risk: Risk::B,
            posture: Posture::Agent,
            justification: "写文件".into(),
            requester: "#water-tools".into(),
        }
    }

    fn expired_pending(broker: &Broker, session: &str) -> ApprovalPending {
        let mut p = broker.create(&meta_for(session));
        p.expires_at = chrono::Utc::now().timestamp() - 1;
        broker.insert_raw(p.clone());
        p
    }

    /// 收一帧通知（method, params, frame）；非通知帧即失败
    async fn recv_notification(rx: &mut tokio::sync::mpsc::Receiver<Frame>) -> (String, Value, Frame) {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await.expect("等帧超时").expect("通道关闭");
        match Message::from_bytes(&frame.body).unwrap() {
            Message::Notification(n) => (n.method, n.params, frame),
            other => panic!("未预期的帧: {other:?}"),
        }
    }

    /// 短时间窗内断言零通知帧
    async fn assert_no_notification(rx: &mut tokio::sync::mpsc::Receiver<Frame>) {
        match tokio::time::timeout(std::time::Duration::from_millis(150), rx.recv()).await {
            Err(_) => return,
            Ok(None) => panic!("通道关闭"),
            Ok(Some(frame)) => {
                if let Message::Notification(n) = Message::from_bytes(&frame.body).unwrap() {
                    panic!("不应有通知帧: {} {}", n.method, n.params);
                }
            }
        }
    }

    // decide 正常路径：控制回执 + session publish 双发，publish 信封逐字段正确
    #[tokio::test]
    async fn decide_normal_path_publish_envelope() {
        let (state, mut rx) = make_state("decide-envelope");
        let pending = state.broker.create(&meta_for("s9"));

        let resp = handle_request("guard/resolve", serde_json::json!({
            "approvalId": pending.approval_id, "decision": "allow", "by": "alice"
        }), None, &state).await.unwrap();
        assert_eq!(resp, serde_json::json!({ "ok": true }));

        // 帧一：控制面回执 → requester（tools 唤醒，保留不变）
        let (method, params, frame) = recv_notification(&mut rx).await;
        assert_eq!(method, "guard/onApprovalResolved");
        assert_eq!(frame.header.target.as_deref(), Some("#water-tools"));
        assert_eq!(params["approvalId"], serde_json::json!(pending.approval_id));
        assert_eq!(params["decision"], serde_json::json!("allow"));
        assert_eq!(params["by"], serde_json::json!("alice"));

        // 帧二：session publish → #water-session（Notification 信封）
        let (method, params, frame) = recv_notification(&mut rx).await;
        assert_eq!(method, "session/publish");
        assert_eq!(frame.header.target.as_deref(), Some("#water-session"));
        assert_eq!(frame.header.source.as_deref(), Some("#water-guard"));
        assert_eq!(params["routeSessionId"], serde_json::json!("s9"));
        assert_eq!(params["method"], serde_json::json!("water/onApprovalResolved"));
        assert_eq!(params["params"]["sessionId"], serde_json::json!("s9"));
        assert_eq!(params["params"]["approvalId"], serde_json::json!(pending.approval_id));
        assert_eq!(params["params"]["decision"], serde_json::json!("allow"));
        assert_eq!(params["params"]["by"], serde_json::json!("alice"));
        assert_eq!(params["params"]["reason"], serde_json::json!("resolved"));
        assert!(params["params"]["ts"].is_i64());

        assert_no_notification(&mut rx).await;

        // getResolution found:true 携带真实终态
        let q = handle_request("guard/getResolution", serde_json::json!({
            "approvalId": pending.approval_id
        }), None, &state).await.unwrap();
        assert_eq!(q["found"], serde_json::json!(true));
        assert_eq!(q["decision"], serde_json::json!("allow"));
        assert_eq!(q["by"], serde_json::json!("alice"));
        assert_eq!(q["reason"], serde_json::json!("resolved"));
    }

    // getResolution not-found
    #[tokio::test]
    async fn get_resolution_not_found() {
        let (state, _rx) = make_state("getres-notfound");
        let q = handle_request("guard/getResolution", serde_json::json!({
            "approvalId": "ghost"
        }), None, &state).await.unwrap();
        assert_eq!(q, serde_json::json!({ "found": false }));
    }

    // 并发决议竞争（handler 级）：仅一方写审计/规则/回执一次；败者
    // AlreadyResolved 含真实结果（含 RPC error.data 面）
    #[tokio::test]
    async fn concurrent_decide_single_side_effect_and_receipt() {
        let (state, mut rx) = make_state("decide-race");
        let pending = state.broker.create(&meta_for("s3"));

        let a = {
            let st = state.clone();
            let id = pending.approval_id.clone();
            tokio::spawn(async move {
                handle_request("guard/resolve", serde_json::json!({
                    "approvalId": id, "decision": "allowForSession", "by": "alice"
                }), None, &st).await
            })
        };
        let b = {
            let st = state.clone();
            let id = pending.approval_id.clone();
            tokio::spawn(async move {
                handle_request("guard/resolve", serde_json::json!({
                    "approvalId": id, "decision": "deny", "by": "bob"
                }), None, &st).await
            })
        };
        let (ra, rb) = (a.await.unwrap(), b.await.unwrap());

        // 恰一方胜出；败者 AlreadyResolved 携带胜者真实终态（胜者不定，先判定）
        let (winner_by, winner_decision) = if ra.is_ok() {
            ("alice", ResolveDecision::AllowForSession)
        } else {
            ("bob", ResolveDecision::Deny)
        };
        match (&ra, &rb) {
            (Ok(_), Err(e)) | (Err(e), Ok(_)) => match e {
                GuardError::AlreadyResolved { resolution: Some(rec), .. } => {
                    assert_eq!(rec.by, winner_by);
                    assert_eq!(rec.decision, winner_decision);
                    assert_eq!(rec.reason, "resolved");
                }
                other => panic!("败者应携带终态 AlreadyResolved，得到 {other:?}"),
            },
            _ => panic!("应恰有一方胜出：ra={ra:?} rb={rb:?}"),
        }

        // 审计恰一条（败者在 resolve? 早退，不写审计/规则/回执）
        let audit = std::fs::read_to_string(state.data_dir.join("audit.jsonl")).unwrap();
        let count = audit.lines()
            .filter(|l| l.contains(&pending.approval_id))
            .count();
        assert_eq!(count, 1, "审计应恰一条：{audit}");

        // 会话规则仅 allowForSession 胜者写一条；deny 胜者不写
        let matched = state.rules.match_session("s3", "write", "a.rs");
        if winner_decision == ResolveDecision::AllowForSession {
            assert_eq!(matched.len(), 1, "会话规则应恰一条：{matched:?}");
        } else {
            assert!(matched.is_empty(), "deny 胜者不应写会话规则：{matched:?}");
        }

        // 出站恰两帧：控制回执 ×1 + session publish ×1
        let mut saw_receipt = false;
        let mut saw_publish = false;
        for _ in 0..2 {
            let (method, params, frame) = recv_notification(&mut rx).await;
            match method.as_str() {
                "guard/onApprovalResolved" => {
                    saw_receipt = true;
                    assert_eq!(frame.header.target.as_deref(), Some("#water-tools"));
                    assert_eq!(params["by"], serde_json::json!(winner_by));
                }
                "session/publish" => {
                    saw_publish = true;
                    assert_eq!(frame.header.target.as_deref(), Some("#water-session"));
                    assert_eq!(params["params"]["by"], serde_json::json!(winner_by));
                }
                other => panic!("未预期通知: {other}"),
            }
        }
        assert!(saw_receipt && saw_publish);
        assert_no_notification(&mut rx).await;

        // RPC 面：重复决议经 serve → error.data 携带真实终态（-32102）。请求上下文由核心
        // 分诊产出（带 Route-Id、无 Mode 的请求帧），与真实收帧循环走同一条路径
        let mut dup = Frame::with_route_id("route-dup", Message::request_with_id("guard/resolve", serde_json::json!({
            "approvalId": pending.approval_id, "decision": "deny", "by": "bob"
        }), serde_json::json!(7)).to_bytes());
        dup.header.source = Some("#water-tools".into());
        let Inbound::Request(ctx) = state.rpc.on_frame(dup).await else {
            panic!("带 Route-Id 的请求帧应分诊为 Inbound::Request");
        };
        serve(ctx, state.clone()).await;
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await.expect("等重复决议响应超时").expect("通道关闭");
        // 回复带显式 Mode: final（规范 RE-3），Route-Id 原样回带；body 仍是 JSON-RPC error
        assert_eq!(frame.header.mode, Some(melon_protocol::FrameMode::Final));
        assert_eq!(frame.header.route_id.as_deref(), Some("route-dup"));
        match Message::from_bytes(&frame.body).unwrap() {
            Message::Response(resp) => {
                let err = resp.error.expect("应为错误响应");
                assert_eq!(err.code, -32102);
                let data = err.data.expect("AlreadyResolved 应携带 data");
                assert_eq!(data["by"], serde_json::json!(winner_by));
                assert_eq!(data["reason"], serde_json::json!("resolved"));
            }
            other => panic!("未预期的帧: {other:?}"),
        }
        assert_no_notification(&mut rx).await;
    }

    // 超时路径：publish 帧（reason=timeout）+ 控制回执各恰一次
    #[tokio::test]
    async fn timeout_path_publish_and_receipt_once() {
        let (state, mut rx) = make_state("timeout");
        let pending = expired_pending(&state.broker, "s7");

        broker::expire_once(&state).await;

        let (m1, p1, f1) = recv_notification(&mut rx).await;
        let (m2, p2, f2) = recv_notification(&mut rx).await;
        // 两帧：回执 → #water-tools；publish → #water-session
        let (receipt, publish) = if m1 == "guard/onApprovalResolved" {
            ((m1, p1, f1), (m2, p2, f2))
        } else {
            ((m2, p2, f2), (m1, p1, f1))
        };
        assert_eq!(receipt.0, "guard/onApprovalResolved");
        assert_eq!(receipt.2.header.target.as_deref(), Some("#water-tools"));
        assert_eq!(receipt.1["decision"], serde_json::json!("deny"));
        assert_eq!(receipt.1["by"], serde_json::json!("guard-timeout"));

        assert_eq!(publish.0, "session/publish");
        assert_eq!(publish.2.header.target.as_deref(), Some("#water-session"));
        assert_eq!(publish.1["routeSessionId"], serde_json::json!("s7"));
        assert_eq!(publish.1["method"], serde_json::json!("water/onApprovalResolved"));
        assert_eq!(publish.1["params"]["decision"], serde_json::json!("deny"));
        assert_eq!(publish.1["params"]["by"], serde_json::json!("guard-timeout"));
        assert_eq!(publish.1["params"]["reason"], serde_json::json!("timeout"));

        assert_no_notification(&mut rx).await;
        // 终态可查询
        let q = handle_request("guard/getResolution", serde_json::json!({
            "approvalId": pending.approval_id
        }), None, &state).await.unwrap();
        assert_eq!(q["found"], serde_json::json!(true));
        assert_eq!(q["reason"], serde_json::json!("timeout"));
    }

    // sessionEnded 路径：该会话每个 pending 双发（reason=sessionEnded），
    // 其他会话不受影响
    #[tokio::test]
    async fn session_ended_publishes_cancelled() {
        let (state, mut rx) = make_state("sessionended");
        let p1 = state.broker.create(&meta_for("s5"));
        let p2 = state.broker.create(&meta_for("s5"));
        let keep = state.broker.create(&meta_for("s6"));

        handle_request("guard/sessionEnded", serde_json::json!({ "sessionId": "s5" }),
            None, &state).await.unwrap();

        let mut receipts = 0;
        let mut publishes = 0;
        let mut ids = std::collections::HashSet::new();
        for _ in 0..4 {
            let (method, params, frame) = recv_notification(&mut rx).await;
            match method.as_str() {
                "guard/onApprovalResolved" => {
                    receipts += 1;
                    assert_eq!(frame.header.target.as_deref(), Some("#water-tools"));
                    assert_eq!(params["decision"], serde_json::json!("cancelled"));
                }
                "session/publish" => {
                    publishes += 1;
                    assert_eq!(frame.header.target.as_deref(), Some("#water-session"));
                    assert_eq!(params["routeSessionId"], serde_json::json!("s5"));
                    assert_eq!(params["params"]["decision"], serde_json::json!("deny"));
                    assert_eq!(params["params"]["by"], serde_json::json!("#water-guard:sessionEnded"));
                    assert_eq!(params["params"]["reason"], serde_json::json!("sessionEnded"));
                    ids.insert(params["params"]["approvalId"].as_str().unwrap().to_string());
                }
                other => panic!("未预期通知: {other}"),
            }
        }
        assert_eq!(receipts, 2);
        assert_eq!(publishes, 2);
        assert!(ids.contains(&p1.approval_id) && ids.contains(&p2.approval_id));
        assert_no_notification(&mut rx).await;
        // s6 不受影响
        let items = state.broker.list(None, Some("s6"));
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].approval_id, keep.approval_id);
    }

    // 无 sessionId 的项目级审批：决议只回控制面回执，不 publish
    #[tokio::test]
    async fn no_session_approval_skips_publish() {
        let (state, mut rx) = make_state("nosession");
        let pending = state.broker.create(&meta_for(""));

        handle_request("guard/resolve", serde_json::json!({
            "approvalId": pending.approval_id, "decision": "deny", "by": "alice"
        }), None, &state).await.unwrap();

        // 仅控制回执一帧，无 session/publish
        let (method, params, frame) = recv_notification(&mut rx).await;
        assert_eq!(method, "guard/onApprovalResolved");
        assert_eq!(frame.header.target.as_deref(), Some("#water-tools"));
        assert_eq!(params["decision"], serde_json::json!("deny"));
        assert_no_notification(&mut rx).await;

        // 终态仍登记（决议事实与通知解耦）
        let q = handle_request("guard/getResolution", serde_json::json!({
            "approvalId": pending.approval_id
        }), None, &state).await.unwrap();
        assert_eq!(q["found"], serde_json::json!(true));
    }
}
