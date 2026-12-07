// ── OpenAI Responses API adapter（/responses 端点：gpt-5/o 系推理模型与新一代官方 API）──
// 与 openai.rs（/chat/completions）平级的第三族协议。要点：
// - input 是 item 平铺数组（message / function_call / function_call_output），
//   工具调用身份键为 call_id（非 chat completions 的 index 分桶）
// - SSE 事件面 response.*.delta / output_item.added|done / response.completed；
//   无 [DONE] 终止标记，completed 即终态（usage: input_tokens/output_tokens）
// - reasoning summary delta → ThinkingDelta 映射；历史 Thinking 块回传时静默丢弃
//   （官方 stateless 建议 include reasoning.encrypted_content，P0 简化不回放）

use futures::StreamExt;
use serde_json::{json, Map, Value};

use crate::model::*;
use crate::providers::acc::StreamAcc;
use crate::providers::anthropic::{map_http_error, retry_after_ms};
use crate::providers::{ProtocolAdapter, ProviderCtx, SseByteStream};

pub struct OpenAiResponsesAdapter;

/// 请求投影：内部块式 → Responses input item 平铺数组
pub fn build_request_body(req: &ChatRequest, model: &str) -> Value {
    let mut input: Vec<Value> = Vec::new();
    for m in &req.messages {
        project_message(&mut input, m);
    }

    let mut body = Map::new();
    body.insert("model".into(), json!(model));
    body.insert("input".into(), json!(input));
    body.insert("stream".into(), json!(true));
    if let Some(sys) = &req.system { body.insert("instructions".into(), json!(sys)); }
    if !req.tools.is_empty() {
        // Responses 工具定义是扁平结构（非 chat completions 的 function 嵌套）
        body.insert("tools".into(), json!(req.tools.iter().map(|t| json!({
            "type": "function", "name": t.name, "description": t.description, "parameters": t.input_schema,
        })).collect::<Vec<_>>()));
    }
    if let Some(t) = req.params.temperature { body.insert("temperature".into(), json!(t)); }
    if let Some(p) = req.params.top_p { body.insert("top_p".into(), json!(p)); }
    if let Some(n) = req.params.max_tokens { body.insert("max_output_tokens".into(), json!(n)); }
    // stop / top_k 无对应面，静默丢弃（caps 过滤同 openai 族）
    Value::Object(body)
}

fn project_message(out: &mut Vec<Value>, m: &Message) {
    match m.role {
        Role::Assistant => {
            let mut texts: Vec<&str> = Vec::new();
            for b in &m.content {
                match b {
                    ContentBlock::Text { text } => texts.push(text),
                    // thinking 块无回放面（见文件头注释）
                    ContentBlock::ToolUse { id, name, input } => {
                        if !texts.is_empty() {
                            out.push(message_item("assistant", &std::mem::take(&mut texts)));
                        }
                        out.push(json!({
                            "type": "function_call", "call_id": id, "name": name,
                            "arguments": serde_json::to_string(input).unwrap_or_default(),
                        }));
                    }
                    _ => {}
                }
            }
            if !texts.is_empty() {
                out.push(message_item("assistant", &texts));
            }
        }
        Role::User => {
            let mut texts: Vec<&str> = Vec::new();
            for b in &m.content {
                match b {
                    ContentBlock::Text { text } => texts.push(text),
                    ContentBlock::ToolResult { tool_use_id, content, .. } => {
                        if !texts.is_empty() {
                            out.push(message_item("user", &std::mem::take(&mut texts)));
                        }
                        out.push(json!({
                            "type": "function_call_output", "call_id": tool_use_id, "output": content,
                        }));
                    }
                    _ => {}
                }
            }
            if !texts.is_empty() {
                out.push(message_item("user", &texts));
            }
        }
    }
}

fn message_item(role: &str, texts: &[&str]) -> Value {
    let ty = if role == "assistant" { "output_text" } else { "input_text" };
    json!({
        "type": "message", "role": role,
        "content": texts.iter().map(|t| json!({"type": ty, "text": t})).collect::<Vec<_>>(),
    })
}

/// 终态 stop reason：incomplete(max_output_tokens) → MaxTokens；含 function_call → ToolUse
fn stop_reason_of(response: &Value) -> StopReason {
    if response["status"] == "incomplete"
        && response["incomplete_details"]["reason"].as_str() == Some("max_output_tokens")
    {
        return StopReason::MaxTokens;
    }
    let has_tool = response["output"].as_array()
        .map(|a| a.iter().any(|i| i["type"] == "function_call"))
        .unwrap_or(false);
    if has_tool { StopReason::ToolUse } else { StopReason::EndTurn }
}

#[async_trait::async_trait]
impl ProtocolAdapter for OpenAiResponsesAdapter {
    fn protocol(&self) -> &str { "openai-responses" }

    async fn chat_stream(&self, ctx: &ProviderCtx, req: &ChatRequest) -> Result<SseByteStream, LlmError> {
        // P0 延后（设计 §2.2）：本协议不投影图片（input_image 留 P2）——防御性显式
        // 拒绝；正常会被 llm/chat 的 vision 门先拦，此处兜 vision 已声明但协议无图面的组合
        if crate::providers::images::request_has_images(req) {
            return Err(LlmError::CapabilityUnsupported(
                "openai-responses protocol does not project image blocks yet".into()));
        }
        let model = req.model.rsplit('/').next().unwrap_or(&req.model);
        let body = build_request_body(req, model);
        let client = reqwest::Client::new();
        let mut rb = client
            .post(format!("{}/responses", ctx.base_url.trim_end_matches('/')))
            .header("content-type", "application/json")
            .json(&body);
        if let Some(key) = ctx.credential.as_deref().filter(|k| !k.is_empty()) {
            rb = rb.bearer_auth(key); // 本地兼容端点可无凭证
        }
        let resp = rb.send().await?;
        let status = resp.status();
        if !status.is_success() {
            let retry_after = retry_after_ms(resp.headers()); // 429 退避提示（读 body 前取头）
            let text = resp.text().await.unwrap_or_default();
            return Err(map_http_error(status.as_u16(), &text).with_retry_after(retry_after));
        }
        Ok(Box::pin(resp.bytes_stream().map(|r| r.map_err(LlmError::from))))
    }

    fn parse_event(&self, data: &str, acc: &mut StreamAcc) -> Result<Vec<StreamEvent>, LlmError> {
        let v: Value = serde_json::from_str(data)?;
        let ty = v["type"].as_str().unwrap_or("");
        let mut out = Vec::new();

        match ty {
            "response.output_item.added" => {
                let item = &v["item"];
                if item["type"] == "function_call" {
                    let id = item["call_id"].as_str().unwrap_or("").to_string();
                    let name = item["name"].as_str().unwrap_or("").to_string();
                    if !id.is_empty() {
                        acc.start_tool(id.clone(), name.clone());
                        out.push(StreamEvent::ToolUseStart { id, name });
                    }
                }
                // message / reasoning item 起始无事件（首个 delta 触发）
            }
            "response.output_text.delta" => {
                if let Some(t) = v["delta"].as_str().filter(|t| !t.is_empty()) {
                    acc.push_text(t);
                    out.push(StreamEvent::TextDelta { text: t.to_string() });
                }
            }
            "response.reasoning_summary_text.delta" | "response.reasoning_text.delta" => {
                if let Some(t) = v["delta"].as_str().filter(|t| !t.is_empty()) {
                    acc.push_thinking(t);
                    out.push(StreamEvent::ThinkingDelta { text: t.to_string() });
                }
            }
            "response.function_call_arguments.delta" => {
                if let Some(frag) = v["delta"].as_str().filter(|f| !f.is_empty()) {
                    acc.push_tool_args(frag);
                    if let Some(id) = acc.current_tool_id() {
                        out.push(StreamEvent::ToolUseDelta { id, args_json_fragment: frag.to_string() });
                    }
                }
            }
            "response.output_item.done" => {
                let item = &v["item"];
                if item["type"] == "function_call" {
                    if let Some(id) = acc.current_tool_id() {
                        // 防御：item.done 的 call_id 与当前装配工具不匹配时仅按序收尾
                        acc.end_tool();
                        out.push(StreamEvent::ToolUseEnd { id });
                    }
                }
            }
            "response.completed" | "response.incomplete" => {
                let response = &v["response"];
                // usage 入账（缺省保持；终块常同时携带）
                let mut usage_event = None;
                if let Some(u) = response.get("usage").filter(|u| !u.is_null()) {
                    acc.usage.0 = u["input_tokens"].as_u64().unwrap_or(acc.usage.0);
                    acc.usage.1 = u["output_tokens"].as_u64().unwrap_or(acc.usage.1);
                    // 批0 缓存命中观测：Responses API 命中形态 input_tokens_details.cached_tokens（取 max 防回退）
                    if let Some(n) = u["input_tokens_details"]["cached_tokens"].as_u64() {
                        acc.cache.0 = acc.cache.0.max(n);
                    }
                    usage_event = Some(StreamEvent::UsageUpdate { input_tokens: acc.usage.0, output_tokens: acc.usage.1 });
                }
                // 关闭未收尾的工具 item（异常截断防御）
                if let Some(id) = acc.current_tool_id() {
                    acc.end_tool();
                    out.push(StreamEvent::ToolUseEnd { id });
                }
                let saved_usage = acc.usage;
                let saved_cache = acc.cache;
                let msg = std::mem::take(acc).finish(Role::Assistant);
                acc.usage = saved_usage; // take 后写回（onFinal 载荷/记账依赖）
                acc.cache = saved_cache; // 缓存观测字段同步写回（记账依赖）
                out.push(StreamEvent::Stop { reason: stop_reason_of(response), final_message: msg });
                out.extend(usage_event);
            }
            "response.failed" | "error" => {
                let msg = v["response"]["error"]["message"]
                    .as_str()
                    .or_else(|| v["error"]["message"].as_str())
                    .or_else(|| v["message"].as_str())
                    .unwrap_or("provider error");
                return Err(LlmError::StreamInterrupted(msg.to_string()));
            }
            _ => {} // created / in_progress / content_part.* / *.done 文本面等
        }
        Ok(out)
    }

    async fn list_models(&self, ctx: &ProviderCtx) -> Result<Vec<ModelInfo>, LlmError> {
        // 与 chat/completions 族共用 GET /models
        crate::providers::openai::OpenAiAdapter.list_models(ctx).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::providers::acc::StreamAcc;

    fn parse_all(datas: &[&str]) -> Vec<StreamEvent> {
        let adapter = OpenAiResponsesAdapter;
        let mut acc = StreamAcc::default();
        let mut out = Vec::new();
        for d in datas {
            out.extend(adapter.parse_event(d, &mut acc).unwrap());
        }
        out
    }

    #[test]
    fn text_stream_until_completed() {
        let events = parse_all(&[
            r#"{"type":"response.created","response":{"id":"resp_1"}}"#,
            r#"{"type":"response.output_item.added","item":{"type":"message","id":"msg_1"}}"#,
            r#"{"type":"response.output_text.delta","delta":"Hi"}"#,
            r#"{"type":"response.output_text.delta","delta":"!"}"#,
            r#"{"type":"response.output_text.done","text":"Hi!"}"#,
            r#"{"type":"response.completed","response":{"status":"completed","output":[{"type":"message"}],"usage":{"input_tokens":5,"output_tokens":2}}}"#,
        ]);
        assert_eq!(events[0], StreamEvent::TextDelta { text: "Hi".into() });
        assert_eq!(events[1], StreamEvent::TextDelta { text: "!".into() });
        // openai 家族事件序：usage 延迟到 Stop 之后（终块常同时携带二者）
        let stop = events.iter().find(|e| matches!(e, StreamEvent::Stop { .. }))
            .expect("Stop event");
        match stop {
            StreamEvent::Stop { reason, final_message } => {
                assert_eq!(*reason, StopReason::EndTurn);
                assert_eq!(final_message.content[0], ContentBlock::Text { text: "Hi!".into() });
            }
            other => panic!("expected Stop, got {other:?}"),
        }
        assert!(events.iter().any(|e| matches!(e,
            StreamEvent::UsageUpdate { input_tokens: 5, output_tokens: 2 })));
    }

    // 批0：缓存命中观测——Responses API input_tokens_details.cached_tokens 入账（取 max 防回退）
    #[test]
    fn usage_cache_field_parsed_and_max_merged() {
        let adapter = OpenAiResponsesAdapter;
        let mut acc = StreamAcc::default();
        adapter.parse_event(
            r#"{"type":"response.completed","response":{"status":"completed","output":[],"usage":{"input_tokens":10,"output_tokens":2,"input_tokens_details":{"cached_tokens":100}}}}"#,
            &mut acc,
        ).unwrap();
        assert_eq!(acc.cache, (100, 0));
        // 缺字段/回退防御：无 input_tokens_details 不动，较小值不回退
        adapter.parse_event(
            r#"{"type":"response.completed","response":{"status":"completed","output":[],"usage":{"input_tokens":12,"output_tokens":3}}}"#,
            &mut acc,
        ).unwrap();
        adapter.parse_event(
            r#"{"type":"response.completed","response":{"status":"completed","output":[],"usage":{"input_tokens":14,"output_tokens":4,"input_tokens_details":{"cached_tokens":80}}}}"#,
            &mut acc,
        ).unwrap();
        assert_eq!(acc.cache, (100, 0));
    }

    #[test]
    fn function_call_three_phase() {
        let events = parse_all(&[
            r#"{"type":"response.output_item.added","item":{"type":"function_call","call_id":"call_1","name":"read","arguments":""}}"#,
            r#"{"type":"response.function_call_arguments.delta","delta":"{\"a\":"}"#,
            r#"{"type":"response.function_call_arguments.delta","delta":"1}"}"#,
            r#"{"type":"response.output_item.done","item":{"type":"function_call","call_id":"call_1","arguments":"{\"a\":1}"}}"#,
            r#"{"type":"response.completed","response":{"status":"completed","output":[{"type":"function_call","call_id":"call_1"}],"usage":{"input_tokens":9,"output_tokens":4}}}"#,
        ]);
        assert_eq!(events[0], StreamEvent::ToolUseStart { id: "call_1".into(), name: "read".into() });
        assert!(matches!(&events[1], StreamEvent::ToolUseDelta { id, args_json_fragment } if id == "call_1" && args_json_fragment == "{\"a\":"));
        assert!(matches!(&events[2], StreamEvent::ToolUseDelta { id, args_json_fragment } if id == "call_1" && args_json_fragment == "1}"));
        assert!(matches!(&events[3], StreamEvent::ToolUseEnd { id } if id == "call_1"));
        let stop = events.iter().find(|e| matches!(e, StreamEvent::Stop { .. }))
            .expect("Stop event");
        match stop {
            StreamEvent::Stop { reason, final_message } => {
                assert_eq!(*reason, StopReason::ToolUse);
                match &final_message.content[0] {
                    ContentBlock::ToolUse { id, input, .. } => {
                        assert_eq!(id, "call_1");
                        assert_eq!(input["a"], 1);
                    }
                    other => panic!("expected toolUse, got {other:?}"),
                }
            }
            other => panic!("expected Stop, got {other:?}"),
        }
    }

    #[test]
    fn reasoning_summary_maps_to_thinking() {
        let events = parse_all(&[
            r#"{"type":"response.output_item.added","item":{"type":"reasoning","id":"rs_1"}}"#,
            r#"{"type":"response.reasoning_summary_text.delta","delta":"thinking "}"#,
            r#"{"type":"response.reasoning_summary_text.delta","delta":"hard"}"#,
            r#"{"type":"response.completed","response":{"status":"completed","output":[],"usage":null}}"#,
        ]);
        assert_eq!(events[0], StreamEvent::ThinkingDelta { text: "thinking ".into() });
        match events.last().unwrap() {
            StreamEvent::Stop { final_message, .. } => {
                assert_eq!(final_message.content[0], ContentBlock::Thinking { thinking: "thinking hard".into() });
            }
            other => panic!("expected Stop, got {other:?}"),
        }
    }

    #[test]
    fn incomplete_maps_to_max_tokens_and_failed_errors() {
        let events = parse_all(&[
            r#"{"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"output":[]}}"#,
        ]);
        assert!(matches!(&events[0], StreamEvent::Stop { reason: StopReason::MaxTokens, .. }));

        let adapter = OpenAiResponsesAdapter;
        let mut acc = StreamAcc::default();
        let e = adapter.parse_event(
            r#"{"type":"response.failed","response":{"error":{"message":"boom"}}}"#,
            &mut acc,
        ).unwrap_err();
        assert!(matches!(e, LlmError::StreamInterrupted(m) if m.contains("boom")));
    }

    #[test]
    fn request_projection_items_and_params() {
        let req = ChatRequest {
            stream_id: "s1".into(), model: "oa/gpt-5".into(),
            system: Some("sys".into()),
            messages: vec![
                Message { role: Role::User, content: vec![ContentBlock::Text { text: "hi".into() }] },
                Message { role: Role::Assistant, content: vec![
                    ContentBlock::ToolUse { id: "c1".into(), name: "read".into(), input: serde_json::json!({"p":1}) }] },
                Message { role: Role::User, content: vec![ContentBlock::ToolResult {
                    tool_use_id: "c1".into(), content: "ok".into(), images: vec![], is_error: false }] },
            ],
            tools: vec![ToolDefinition { name: "read".into(), description: "r".into(), input_schema: serde_json::json!({"type":"object"}) }],
            params: ChatParams { max_tokens: Some(1024), stop: Some(vec!["x".into()]), top_k: Some(5), ..Default::default() },
            caller: "#water-agent".into(), session_ref: None, kind: ChatKind::Main,
            extra: serde_json::Map::new(),
        };
        let wire = build_request_body(&req, "gpt-5");
        assert_eq!(wire["instructions"], "sys");
        assert_eq!(wire["input"][0], json!({"type":"message","role":"user","content":[{"type":"input_text","text":"hi"}]}));
        assert_eq!(wire["input"][1], json!({"type":"function_call","call_id":"c1","name":"read","arguments":"{\"p\":1}"}));
        assert_eq!(wire["input"][2], json!({"type":"function_call_output","call_id":"c1","output":"ok"}));
        assert_eq!(wire["tools"][0], json!({"type":"function","name":"read","description":"r","parameters":{"type":"object"}}));
        assert_eq!(wire["max_output_tokens"], 1024); // max_tokens → max_output_tokens
        assert!(wire.get("max_tokens").is_none());
        assert!(wire.get("stop").is_none()); // 无对应面丢弃
        assert!(wire.get("top_k").is_none());
        assert_eq!(wire["stream"], true);
    }

    /// 防御性拒绝（设计 §2.2）：请求含图片面（Image 块 / ToolResult.images）→
    /// 显式 CapabilityUnsupported，不静默丢图——即使实例模型已声明 vision。
    #[tokio::test]
    async fn chat_stream_rejects_image_requests() {
        use crate::model::ImageRef;
        let adapter = OpenAiResponsesAdapter;
        let ctx = crate::providers::ProviderCtx {
            instance_id: "oa".into(), base_url: "http://127.0.0.1:1".into(),
            credential: None, auth_style: None, cache_mode: None,
        };
        let req = ChatRequest {
            stream_id: "s1".into(), model: "oa/gpt-5".into(), system: None,
            messages: vec![Message { role: Role::User, content: vec![
                ContentBlock::Image { image: ImageRef {
                    path: "E:\\x.png".into(), media_type: "image/png".into(), width: 1, height: 1 } }] }],
            tools: vec![], params: ChatParams::default(),
            caller: "#water-agent".into(), session_ref: None, kind: ChatKind::Main,
            extra: serde_json::Map::new(),
        };
        match adapter.chat_stream(&ctx, &req).await {
            Err(e) => {
                assert_eq!(e.code(), LlmError::CapabilityUnsupported("".into()).code()); // -32086
                assert!(e.to_string().contains("image"));
            }
            Ok(_) => panic!("image request must be rejected"),
        }
    }
}
