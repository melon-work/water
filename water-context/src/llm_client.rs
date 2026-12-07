// ── LLM 摘要客户端（kind=Compact 直连 #water-llm；迁自 agent summarize_with_llm）──
// 非流式简版：收集 textDelta 至 onFinal（onFinal 权威）；120s 超时兜底。

use std::sync::Arc;

use serde_json::{json, Value};

use crate::protocol::{ChatKind, ChatParams, ChatRequest, ContentBlock, LlmStreamEvent, Message, Role};
use crate::rpc::call_plugin_rpc;
use crate::State;

/// 摘要调用（自动/手动压缩共用；2026-11-23 前缀复用撤销——摘要请求自包含
/// 裸形状，正确性优先：携带 tools 无任务价值且有摘要响应 tool_use 误发风险，
/// 携带主会话 system 使请求形状与主会话耦合。低频调用，KV-cache 复用收益趋零）。
/// 失败有界重试：非超时错误（ack 拒绝/流错误——通常快失败）退避 2s 重试 1 次；
/// 120s 超时不重试（累计 240s 会超出 agent onBuildCompleted 180s 等待预算）。
pub async fn summarize_with_llm(
    state: Arc<State>,
    model: String,
    sid: String,
    prompt: String,
    system: Option<String>,
    tools: Vec<Value>,
) -> Result<String, String> {
    match attempt_summarize(&state, model.clone(), sid.clone(), prompt.clone(), system.clone(), tools.clone()).await {
        Ok(text) => Ok(text),
        Err((e, false)) => Err(e),
        Err((e, true)) => {
            tracing::warn!("[context] 摘要调用失败（{e}），2s 后重试 1 次");
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            attempt_summarize(&state, model, sid, prompt, system, tools)
                .await
                .map_err(|(e, _)| e)
        }
    }
}

/// 单次尝试：Err 携带 (错误消息, 是否值得重试)
async fn attempt_summarize(
    state: &Arc<State>,
    model: String,
    sid: String,
    prompt: String,
    system: Option<String>,
    tools: Vec<Value>,
) -> Result<String, (String, bool)> {
    let stream_id = uuid::Uuid::new_v4().to_string();
    let (stream_tx, mut stream_rx) = tokio::sync::mpsc::channel::<LlmStreamEvent>(128);
    state.llm_streams.insert(stream_id.clone(), stream_tx);
    let chat_req = ChatRequest {
        stream_id: stream_id.clone(),
        model,
        system,
        tools,
        messages: vec![Message {
            role: Role::User,
            content: vec![ContentBlock::Text { text: prompt }],
        }],
        params: ChatParams { max_tokens: Some(2_000), ..Default::default() },
        caller: crate::rpc::SELF_ID.into(),
        session_ref: Some(sid),
        kind: ChatKind::Compact,
    };
    let ack = call_plugin_rpc(state, "#water-llm", "llm/chat",
        serde_json::to_value(&chat_req).map_err(|e| (e.to_string(), true))?, 15).await;
    if let Err(e) = &ack {
        state.llm_streams.remove(&stream_id);
        return Err((format!("llm/chat(Compact) 调用失败: {e}"), true));
    }

    // 收集至 onFinal/onError（120s 超时兜底——摘要调用应远快于主 loop）
    let mut acc = String::new();
    let collect = async {
        while let Some(ev) = stream_rx.recv().await {
            match ev {
                LlmStreamEvent::Delta { event, .. } => {
                    if event["type"].as_str() == Some("textDelta") {
                        acc.push_str(event["text"].as_str().unwrap_or(""));
                    }
                }
                LlmStreamEvent::Final { message, .. } => {
                    // onFinal 权威：优先取 final message 的 text 块
                    if let Some(m) = message.as_object() {
                        if let Some(content) = m["content"].as_array() {
                            let texts: Vec<&str> = content.iter()
                                .filter(|b| b["type"].as_str() == Some("text"))
                                .filter_map(|b| b["text"].as_str())
                                .collect();
                            if !texts.is_empty() {
                                return Ok(texts.join(""));
                            }
                        }
                    }
                    return Ok(acc.clone());
                }
                LlmStreamEvent::Error { code, message, .. } => {
                    return Err(format!("llm 摘要流错误 {code}: {message}"));
                }
            }
        }
        Err("llm 摘要流意外结束".into())
    };
    let result = tokio::time::timeout(std::time::Duration::from_secs(120), collect).await
        .map_err(|_| ("llm 摘要调用超时（120s）".to_string(), false))?;
    state.llm_streams.remove(&stream_id);
    result.map_err(|e| (e, true))
}

/// 兜底：llm 不可达时的空摘要（触发上游降级 Truncate）
pub async fn summarize_unreachable() -> Result<String, String> {
    let _ = json!({});
    Err("llm_unavailable".into())
}
