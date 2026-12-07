// ── context/build 客户端（句柄式）：agent → #water-context，等 onBuildCompleted 回投 ──
// build 含压缩 LLM 调用（秒~分钟级），不挂长 request（host call_timeout 30s）；
// 180s 等待兜底——context 崩溃/通知丢失时 turn 以 error 收敛而非悬挂。

use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::oneshot;

use crate::core::agent_loop::ContextBuildResult;
use crate::protocol::Message;
use crate::rpc::call_plugin_rpc;
use crate::State;

const WAIT_SECS: u64 = 180;

/// build 入参组装（纯函数——M2.5 第三步抽出便于透传单测）：preset/params 自
/// definition.context 解析后传入（缺省回落 agent-config 全局在调用侧完成）；
/// definition.context.inlineSections 存在时并入顶层 inlineSections（schema
/// 修订①——agent 分册 §3；只走 definition→build 这条路，会话层 submit 无此通道）
#[allow(clippy::too_many_arguments)]
fn build_request_params(
    sid: &str,
    root: &str,
    model: &str,
    context_window: usize,
    model_window: usize,
    max_output_tokens: Option<u32>,
    include_repo_map: bool,
    file_ops: &[String],
    tools: &Value,
    build_id: &str,
    turn_key: &str,
    preset: &str,
    params: &Value,
    definition: &crate::core::agent_registry::AgentDefinition,
) -> Value {
    let mut req = json!({
        "sessionId": sid,
        "rootPath": root,
        // M3（未公开的设计文档 §6 定义驱动）：preset/params 优先取 definition.context
        //（review 关 skills/memory；code 缺省回落 agent-config 全局）
        "preset": preset,
        "params": params,
        "model": model,
        // contextWindow=本 turn 生效窗口（含 heal/锚点收缩）；modelWindow=模型登记
        // 原始窗口，仅供 context/status 展示侧使用（与压缩执行解耦，防缩窗污染显示）
        "contextWindow": context_window,
        "modelWindow": model_window,
        // 输出预留与本次 llm/chat 将下发的 maxTokens 保持一致（None 由 context 侧回落缺省）
        "maxOutputTokens": max_output_tokens,
        "includeRepoMap": include_repo_map,
        "fileOps": file_ops,
        // 批3（§1.10）：本 turn 工具表透传——Summarizing 摘要调用以它+system 作前缀，
        // 与主会话请求字节一致 → KV-cache 命中
        "tools": tools,
        "buildId": build_id,
        // P1 缓存修订：turn 标识（turn 内所有采样轮相同）——context 侧老化/图片
        // 折叠边界按它定格，turn 内投影前缀字节稳定 → 缓存命中
        "turnKey": turn_key,
    });
    // M2.5 第三步：inlineSections 透传（缺省不携带——零默认；校验归 context 侧）
    if let Some(inl) = &definition.context.inline_sections {
        req["inlineSections"] = inl.clone();
    }
    req
}

#[allow(clippy::too_many_arguments)]
pub async fn build(
    state: &Arc<State>,
    sid: &str,
    root: &str,
    model: &str,
    context_window: usize,
    model_window: usize,
    max_output_tokens: Option<u32>,
    include_repo_map: bool,
    file_ops: &[String],
    tools: Value,
    turn_key: &str,
    // M3（未公开的设计文档 §4.3/§6）：定义驱动的 context 装配——definition 的
    // preset/params 优先于 agent-config 全局（review 定义关 skills/memory）
    definition: &crate::core::agent_registry::AgentDefinition,
) -> Result<(String, Vec<Message>, ContextBuildResult), String> {
    let build_id = format!("wb-{}", uuid::Uuid::new_v4());
    let (tx, rx) = oneshot::channel::<Value>();
    state.builds.insert(build_id.clone(), tx);
    let req = build_request_params(
        sid, root, model, context_window, model_window, max_output_tokens, include_repo_map,
        file_ops, &tools, &build_id, turn_key,
        &definition.context.preset.clone().unwrap_or_else(|| state.context_preset()),
        &definition.context.params.clone().unwrap_or(serde_json::json!({})),
        definition,
    );
    let ack = call_plugin_rpc(state, "#water-context", "context/build", req, 15).await;
    if let Err(e) = ack {
        state.builds.remove(&build_id);
        return Err(format!("context/build 调用失败: {e}"));
    }
    let payload = match tokio::time::timeout(Duration::from_secs(WAIT_SECS), rx).await {
        Ok(Ok(p)) => p,
        Ok(Err(_)) => {
            state.builds.remove(&build_id);
            return Err("context/onBuildCompleted 通道关闭".into());
        }
        Err(_) => {
            state.builds.remove(&build_id);
            return Err(format!("context/build 等待超时（{WAIT_SECS}s）——#water-context 状态需检查"));
        }
    };
    if let Some(err) = payload["error"].as_str() {
        return Err(err.to_string());
    }
    let system = payload["system"].as_str().unwrap_or("").to_string();
    let messages: Vec<Message> = serde_json::from_value(payload["messages"].clone())
        .map_err(|e| format!("messages 反序列化失败: {e}"))?;
    let st = &payload["stats"];
    let result = ContextBuildResult {
        system: String::new(), // 调用方单独持 system（避免借用）
        messages: Vec::new(),
        history_tokens_before: st["historyTokensBefore"].as_u64().unwrap_or(0) as usize,
        history_tokens_after: st["historyTokensAfter"].as_u64().unwrap_or(0) as usize,
        compacted: st["compacted"].as_bool().unwrap_or(false),
        dropped_messages: st["droppedMessages"].as_u64().unwrap_or(0) as usize,
        summary: if st["summary"].is_null() { None } else { Some(st["summary"].clone()) },
        compactor: st["compactor"].as_str().unwrap_or("none").to_string(),
        compaction_error: st["compactionError"].as_str().map(String::from),
        boundary_ts: st["boundaryTs"].as_i64(),
        strategy_version: payload["strategyVersion"].as_str().unwrap_or("").to_string(),
        build_id: build_id.clone(),
        digest: st["digest"].clone(), // 旧 context 无此字段 → Null，digest 行降级只落基础字段
    };
    Ok((system, messages, result))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// M2.5 第三步（schema 修订①）：definition.context.inlineSections → build
    /// 入参组装透传——含定义时并入顶层 inlineSections（内容保真）；缺省不携带
    #[test]
    fn build_request_params_passthrough_inline_sections() {
        let definition = |inline: Option<Value>| crate::core::agent_registry::AgentDefinition {
            name: "explore".into(),
            context: crate::core::agent_registry::ContextSpec {
                preset: Some("code".into()),
                params: Some(json!({ "skillsEnabled": false })),
                inline_sections: inline,
            },
            ..Default::default()
        };
        // 与 build 同款解析：preset/params 缺省回落（params None → 空对象）
        let call = |d: &crate::core::agent_registry::AgentDefinition| build_request_params(
            "s1", "/r", "m/x", 200_000, 200_000, Some(8192), true,
            &["a.rs".into()], &json!([]), "wb-1", "t-1",
            &d.context.preset.clone().unwrap_or_default(),
            &d.context.params.clone().unwrap_or(json!({})),
            d,
        );
        // 含 inlineSections：数组逐字段保真透传
        let inline = json!([
            { "injection": "messages_head", "cacheHint": "dynamic", "cap": 500,
              "content": "任务书：审查 src/auth 改动。" },
            { "injection": "system", "cacheHint": "stable", "content": "补充约束" },
        ]);
        let req = call(&definition(Some(inline.clone())));
        assert_eq!(req["inlineSections"], inline, "定义携带的内联段须原样并入 build 入参");
        assert_eq!(req["preset"], "code");
        assert_eq!(req["params"], json!({ "skillsEnabled": false }));
        // 缺省：不携带（零默认——不出 null 字段）
        let req = call(&definition(None));
        assert!(req.get("inlineSections").is_none(), "未声明 inlineSections 的定义不携带该键");
    }
}
