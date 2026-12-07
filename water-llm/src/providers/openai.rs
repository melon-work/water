// ── OpenAI chat/completions adapter（官方 + DeepSeek/通义/Kimi/GLM/Ollama /v1 兼容端点共用）──

use futures::StreamExt;
use serde_json::{json, Map, Value};

use crate::model::*;
use crate::providers::acc::StreamAcc;
use crate::providers::anthropic::{map_http_error, retry_after_ms};
use crate::providers::images::{image_placeholder, LoadedImages, WireImage};
use crate::providers::{ProtocolAdapter, ProviderCtx, SseByteStream};

pub struct OpenAiAdapter;

/// chat/completions 流内 error 事件归类（HTTP 200 已建流后服务端以 `{"error":{...}}`
/// 数据块报错——官方与兼容网关均有此形态）。此前 parse_event 见无 `choices` 即返回空
/// 事件静默吞掉，调用方只能等到 EOF/空闲超时。按 code/type 关键字归类：
/// rate_limit → RateLimited（retryable）；context_length → RequestTooLarge（agent 缩窗自愈）；
/// 其余 → StreamInterrupted（retryable，服务端中途故障）
pub(crate) fn map_stream_error(err: &Value) -> LlmError {
    let message = err["message"].as_str().unwrap_or("provider stream error").to_string();
    let code = err["code"].as_str().unwrap_or("");
    let ty = err["type"].as_str().unwrap_or("");
    let tag = format!("{code} {ty}").to_ascii_lowercase();
    if tag.contains("rate_limit") || tag.contains("rate limit") {
        LlmError::RateLimited { message, retry_after_ms: None }
    } else if tag.contains("context_length") || tag.contains("context length") {
        LlmError::RequestTooLarge(message)
    } else {
        LlmError::StreamInterrupted(message)
    }
}

/// 请求投影：内部块式 → OpenAI 扁平格式。
/// imgs 为 wire 图片装载表（chat_stream 经 load_images 装配；表内缺失按占位降级）。
pub fn build_request_body(req: &ChatRequest, model: &str, imgs: &LoadedImages) -> Value {
    let mut messages: Vec<Value> = Vec::new();
    if let Some(sys) = &req.system {
        messages.push(json!({"role":"system","content":sys}));
    }
    for m in &req.messages {
        project_message(&mut messages, m, imgs);
    }

    let mut body = Map::new();
    body.insert("model".into(), json!(model));
    body.insert("messages".into(), json!(messages));
    body.insert("stream".into(), json!(true));
    body.insert("stream_options".into(), json!({"include_usage": true}));
    if !req.tools.is_empty() {
        body.insert("tools".into(), json!(req.tools.iter().map(|t| json!({
            "type": "function",
            "function": { "name": t.name, "description": t.description, "parameters": t.input_schema },
        })).collect::<Vec<_>>()));
    }
    if let Some(t) = req.params.temperature { body.insert("temperature".into(), json!(t)); }
    if let Some(p) = req.params.top_p { body.insert("top_p".into(), json!(p)); }
    if let Some(n) = req.params.max_tokens { body.insert("max_tokens".into(), json!(n)); }
    if let Some(stop) = &req.params.stop {
        body.insert("stop".into(), json!(stop.iter().take(4).collect::<Vec<_>>()));
    }
    // top_k 静默丢弃（caps 过滤）
    Value::Object(body)
}

/// user 附图 part：装载成功 → image_url data URL；缺失/损坏 → 文本占位 part（G7 降级）
fn image_url_part(img: &ImageRef, imgs: &LoadedImages) -> Value {
    match imgs.get(&img.path) {
        Some(w) => json!({"type":"image_url","image_url":{"url":format!("data:{};base64,{}", w.media_type, w.data)}}),
        None => json!({"type":"text","text":image_placeholder(&img.path)}),
    }
}

/// 缓冲中的 user 内容刷出：含图 → parts 数组（glm 主路 image_url）；
/// 纯文本 → 拼接字符串（兼容既有 wire 与测试，最小变更）
fn flush_user_message(out: &mut Vec<Value>, parts: Vec<Value>, has_image: bool) {
    if parts.is_empty() { return; }
    if has_image {
        out.push(json!({"role":"user","content":parts}));
    } else {
        let text = parts.iter()
            .map(|p| p["text"].as_str().unwrap_or(""))
            .collect::<String>();
        out.push(json!({"role":"user","content":text}));
    }
}

fn project_message(out: &mut Vec<Value>, m: &Message, imgs: &LoadedImages) {
    match m.role {
        Role::Assistant => {
            let texts: Vec<&str> = m.content.iter().filter_map(|b| match b {
                ContentBlock::Text { text } => Some(text.as_str()), _ => None,
            }).collect();
            let tool_calls: Vec<Value> = m.content.iter().filter_map(|b| match b {
                ContentBlock::ToolUse { id, name, input } => Some(json!({
                    "id": id, "type": "function",
                    "function": { "name": name, "arguments": serde_json::to_string(input).unwrap_or_default() },
                })),
                _ => None,
            }).collect();
            let mut msg = Map::new();
            msg.insert("role".into(), json!("assistant"));
            msg.insert("content".into(), if texts.is_empty() { Value::Null } else { json!(texts.join("")) });
            if !tool_calls.is_empty() { msg.insert("tool_calls".into(), json!(tool_calls)); }
            out.push(Value::Object(msg));
            // thinking 块：OpenAI 无对应面，静默丢弃
        }
        Role::User => {
            // tool_result 块 → 独立 role:tool 消息；其余 → 累积 user 内容
            let mut parts: Vec<Value> = Vec::new();
            let mut has_image = false;
            for b in &m.content {
                match b {
                    ContentBlock::ToolResult { tool_use_id, content, images, .. } => {
                        flush_user_message(out, std::mem::take(&mut parts), has_image);
                        has_image = false;
                        out.push(json!({"role":"tool","tool_call_id":tool_use_id,"content":content}));
                        // tool 消息不支持 image parts → 紧随补一条 user 消息携带图，
                        // 文本注明来源 tool_use_id（设计 §2.2 openai 投影约定）
                        if !images.is_empty() {
                            let mut follow: Vec<Value> = vec![
                                json!({"type":"text","text":format!("[tool result image: {tool_use_id}]")})];
                            for img in images {
                                follow.push(image_url_part(img, imgs));
                            }
                            out.push(json!({"role":"user","content":follow}));
                        }
                    }
                    ContentBlock::Text { text } => parts.push(json!({"type":"text","text":text})),
                    ContentBlock::Image { image } => {
                        has_image = true;
                        parts.push(image_url_part(image, imgs));
                    }
                    _ => {}
                }
            }
            flush_user_message(out, parts, has_image);
        }
    }
}

fn map_finish_reason(raw: &str) -> StopReason {
    match raw {
        "stop" => StopReason::EndTurn,
        "tool_calls" => StopReason::ToolUse,
        "length" => StopReason::MaxTokens,
        _ => StopReason::EndTurn,
    }
}

#[async_trait::async_trait]
impl ProtocolAdapter for OpenAiAdapter {
    fn protocol(&self) -> &str { "openai" }

    async fn chat_stream(&self, ctx: &ProviderCtx, req: &ChatRequest) -> Result<SseByteStream, LlmError> {
        let model = req.model.rsplit('/').next().unwrap_or(&req.model);
        // wire 图片装载（读盘+解码放 spawn_blocking，见 images.rs；缺失/损坏降级占位）
        let imgs = crate::providers::images::load_images(req).await;
        let body = build_request_body(req, model, &imgs);
        let client = reqwest::Client::new();
        let mut rb = client
            .post(format!("{}/chat/completions", ctx.base_url.trim_end_matches('/')))
            .header("content-type", "application/json")
            // OpenCode Go 网关 chat/completions 同样要求会话粘性路由标识
            // （缺失报 400 MissingSessionID，真机 2026-09-14 复测）；对其他
            // OpenAI 兼容端点是可忽略的自定义头。session_ref 缺省回落 stream_id
            .header("x-opencode-session",
                req.session_ref.as_deref().unwrap_or(&req.stream_id))
            .json(&body);
        if let Some(key) = ctx.credential.as_deref().filter(|k| !k.is_empty()) {
            rb = rb.bearer_auth(key); // Ollama 等本地端点无凭证
        }
        let resp = rb.send().await?;
        let status = resp.status();
        if !status.is_success() {
            let retry_after = retry_after_ms(resp.headers()); // 429 退避提示（读 body 前取头）
            let text = resp.text().await.unwrap_or_default();
            let err = map_http_error(status.as_u16(), &text).with_retry_after(retry_after);
            // 5xx 追加模型/实例上下文（与 anthropic.rs 同因：裸 "Internal server error"
            // 无从下手，用户侧唯一可操作项是换模型）
            return Err(if status.as_u16() >= 500 {
                match err {
                    LlmError::StreamInterrupted(m) => LlmError::StreamInterrupted(format!(
                        "{m}（model={model}@{}，网关侧错误，该模型可能暂不可用，建议切换模型或重新获取模型列表）",
                        ctx.instance_id
                    )),
                    other => other,
                }
            } else { err });
        }
        Ok(Box::pin(resp.bytes_stream().map(|r| r.map_err(LlmError::from))))
    }

    fn parse_event(&self, data: &str, acc: &mut StreamAcc) -> Result<Vec<StreamEvent>, LlmError> {
        if data.trim() == "[DONE]" {
            // 无 finish_reason 的 [DONE]（异常截断）：按 EndTurn 收尾
            if acc.openai_finish_seen() { return Ok(vec![]); }
            let saved_usage = acc.usage;
            let saved_cache = acc.cache;
            let msg = std::mem::take(acc).finish(Role::Assistant);
            acc.usage = saved_usage; // take 后写回（onFinal 载荷/记账依赖）
            acc.cache = saved_cache; // 缓存观测字段同步写回（记账依赖）
            return Ok(vec![StreamEvent::Stop { reason: StopReason::EndTurn, final_message: msg }]);
        }
        let v: Value = serde_json::from_str(data)?;
        // 流内 error 事件（HTTP 200 建流后服务端报错）：显式失败，不再静默吞掉
        if let Some(err) = v.get("error").filter(|e| e.is_object()) {
            return Err(map_stream_error(err));
        }
        let mut out = Vec::new();

        // usage 先解析入账，事件延后到 Stop 之后发出（终块常同时携带 finish_reason 与 usage）
        let mut usage_event = None;
        if let Some(u) = v.get("usage").filter(|u| !u.is_null()) {
            acc.usage.0 = u["prompt_tokens"].as_u64().unwrap_or(acc.usage.0);
            acc.usage.1 = u["completion_tokens"].as_u64().unwrap_or(acc.usage.1);
            // 批0 缓存命中观测：命中形态 OpenAI/Kimi/通义 prompt_tokens_details.cached_tokens、DeepSeek 扁平 prompt_cache_hit_tokens；Kimi 写入 cache_write_tokens（取 max 防回退）
            if let Some(n) = u["prompt_tokens_details"]["cached_tokens"].as_u64().or_else(|| u["prompt_cache_hit_tokens"].as_u64()) {
                acc.cache.0 = acc.cache.0.max(n);
            }
            if let Some(n) = u["cache_write_tokens"].as_u64() {
                acc.cache.1 = acc.cache.1.max(n);
            }
            usage_event = Some(StreamEvent::UsageUpdate { input_tokens: acc.usage.0, output_tokens: acc.usage.1 });
        }

        let Some(choice) = v["choices"].as_array().and_then(|c| c.first()) else {
            out.extend(usage_event);
            return Ok(out);
        };
        let delta = &choice["delta"];

        if let Some(text) = delta["content"].as_str().filter(|t| !t.is_empty()) {
            acc.push_text(text);
            out.push(StreamEvent::TextDelta { text: text.to_string() });
        }

        if let Some(calls) = delta["tool_calls"].as_array() {
            for call in calls {
                let index = call["index"].as_u64().unwrap_or(0);
                if let (Some(id), Some(name)) = (
                    call["id"].as_str(),
                    call["function"]["name"].as_str().filter(|n| !n.is_empty()),
                ) {
                    // 首次见该 index：ToolUseStart
                    acc.openai_tool_start(index, id.to_string(), name.to_string());
                    out.push(StreamEvent::ToolUseStart { id: id.to_string(), name: name.to_string() });
                }
                if let Some(frag) = call["function"]["arguments"].as_str().filter(|f| !f.is_empty()) {
                    acc.openai_tool_args(index, frag);
                    if let Some(id) = acc.openai_tool_id(index) {
                        out.push(StreamEvent::ToolUseDelta { id, args_json_fragment: frag.to_string() });
                    }
                }
            }
        }

        if let Some(reason) = choice["finish_reason"].as_str() {
            // 关闭所有未结束的工具桶
            for id in acc.openai_drain_tool_ids() {
                out.push(StreamEvent::ToolUseEnd { id });
            }
            let saved_usage = acc.usage;
            let saved_cache = acc.cache;
            let msg = std::mem::take(acc).finish(Role::Assistant);
            // take 重置 acc 后再置位，否则标志被默认值冲掉、[DONE] 会误发第二个 Stop
            acc.usage = saved_usage; // usage 同步写回（onFinal 载荷/记账依赖）
            acc.cache = saved_cache; // 缓存观测字段同步写回（记账依赖）
            acc.openai_mark_finish();
            out.push(StreamEvent::Stop { reason: map_finish_reason(reason), final_message: msg });
        }
        out.extend(usage_event);
        Ok(out)
    }

    async fn list_models(&self, ctx: &ProviderCtx) -> Result<Vec<ModelInfo>, LlmError> {
        let client = reqwest::Client::new();
        let mut rb = client.get(format!("{}/models", ctx.base_url.trim_end_matches('/')));
        if let Some(key) = ctx.credential.as_deref().filter(|k| !k.is_empty()) {
            rb = rb.bearer_auth(key);
        }
        let resp = rb.send().await?;
        if !resp.status().is_success() {
            return Err(map_http_error(resp.status().as_u16(), &resp.text().await.unwrap_or_default()));
        }
        let v: Value = resp.json().await?;
        let models = v["data"].as_array().cloned().unwrap_or_default().into_iter()
            .filter_map(|m| m["id"].as_str().map(|id| ModelInfo {
                id: id.to_string(), provider: ctx.instance_id.clone(),
                display_name: None,
                context_window: crate::providers::suggest_context_window(&m),
                max_output_tokens: crate::providers::suggest_max_output(&m),
            }))
            .collect();
        Ok(models)
    }
}

// OpenAI 的 tool_calls index → id 分桶状态挂在 StreamAcc 上（见 acc.rs 扩展）

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::*;
    use crate::providers::acc::StreamAcc;

    fn parse_all(datas: &[&str]) -> Vec<StreamEvent> {
        let adapter = OpenAiAdapter;
        let mut acc = StreamAcc::default();
        let mut out = Vec::new();
        for d in datas {
            out.extend(adapter.parse_event(d, &mut acc).unwrap());
        }
        out
    }

    // 流内 error 事件：此前无 choices 即静默返回空（调用方干等到超时）；现在显式失败并按
    // code/type 归类——rate_limit→RateLimited、context_length→RequestTooLarge、其余→StreamInterrupted
    #[test]
    fn in_stream_error_event_is_classified_not_swallowed() {
        let adapter = OpenAiAdapter;
        let mut acc = StreamAcc::default();
        let e = adapter.parse_event(
            r#"{"error":{"message":"The server had an error","type":"server_error","code":null}}"#, &mut acc)
            .expect_err("流内 error 必须显式失败");
        assert!(matches!(e, LlmError::StreamInterrupted(ref m) if m.contains("server had an error")), "{e:?}");
        assert!(e.retryable());

        let e = adapter.parse_event(
            r#"{"error":{"message":"Rate limit reached","type":"requests","code":"rate_limit_exceeded"}}"#, &mut acc)
            .expect_err("限流");
        assert_eq!(e.code(), -32083);
        assert!(e.retryable());

        let e = adapter.parse_event(
            r#"{"error":{"message":"too many tokens","type":"invalid_request_error","code":"context_length_exceeded"}}"#, &mut acc)
            .expect_err("超窗");
        assert_eq!(e.code(), -32087, "agent 缩窗自愈路径");
        assert!(!e.retryable());

        // 正常块里 "error": null 不触发（兼容网关常见形态）
        let ok = adapter.parse_event(
            r#"{"error":null,"choices":[{"index":0,"delta":{"content":"Hi"},"finish_reason":null}]}"#, &mut acc).unwrap();
        assert_eq!(ok[0], StreamEvent::TextDelta { text: "Hi".into() });
    }

    #[test]
    fn text_and_usage_final_chunk() {
        let events = parse_all(&[
            r#"{"choices":[{"index":0,"delta":{"role":"assistant","content":"Hi"},"finish_reason":null}]}"#,
            r#"{"choices":[{"index":0,"delta":{"content":"!"},"finish_reason":null}]}"#,
            r#"{"choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":2}}"#,
            r#"[DONE]"#,
        ]);
        assert_eq!(events[0], StreamEvent::TextDelta { text: "Hi".into() });
        match &events[2] {
            StreamEvent::Stop { reason, final_message } => {
                assert_eq!(*reason, StopReason::EndTurn);
                assert_eq!(final_message.content[0], ContentBlock::Text { text: "Hi!".into() });
            }
            other => panic!("expected Stop, got {other:?}"),
        }
    }

    // 批0：缓存命中观测——OpenAI/Kimi 嵌套命中、DeepSeek 扁平命中、Kimi 写入字段；取 max 防回退
    #[test]
    fn usage_cache_fields_parsed_and_max_merged() {
        let adapter = OpenAiAdapter;
        let mut acc = StreamAcc::default();
        // OpenAI 标准嵌套命中 + Kimi 写入
        adapter.parse_event(
            r#"{"usage":{"prompt_tokens":10,"completion_tokens":2,"prompt_tokens_details":{"cached_tokens":100},"cache_write_tokens":50}}"#,
            &mut acc,
        ).unwrap();
        assert_eq!(acc.cache, (100, 50));
        // DeepSeek 扁平命中字段：较小值不回退、较大值覆盖
        adapter.parse_event(
            r#"{"usage":{"prompt_tokens":12,"completion_tokens":3,"prompt_cache_hit_tokens":80}}"#,
            &mut acc,
        ).unwrap();
        assert_eq!(acc.cache, (100, 50));
        adapter.parse_event(
            r#"{"usage":{"prompt_tokens":14,"completion_tokens":4,"prompt_cache_hit_tokens":120}}"#,
            &mut acc,
        ).unwrap();
        assert_eq!(acc.cache, (120, 50));
        // 无缓存字段的常规 usage 块：cache 保持 (0,0)
        let mut acc2 = StreamAcc::default();
        adapter.parse_event(
            r#"{"usage":{"prompt_tokens":9,"completion_tokens":1}}"#,
            &mut acc2,
        ).unwrap();
        assert_eq!(acc2.cache, (0, 0));
    }

    #[test]
    fn tool_calls_index_bucketed() {
        let events = parse_all(&[
            r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"read","arguments":""}}]},"finish_reason":null}]}"#,
            r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"a\":"}}]},"finish_reason":null}]}"#,
            r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"1}"}}]},"finish_reason":null}]}"#,
            r#"{"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}"#,
            r#"[DONE]"#,
        ]);
        assert_eq!(events[0], StreamEvent::ToolUseStart { id: "call_1".into(), name: "read".into() });
        assert!(matches!(&events[1], StreamEvent::ToolUseDelta { args_json_fragment, .. } if args_json_fragment == "{\"a\":"));
        assert!(events.iter().any(|e| matches!(e, StreamEvent::ToolUseEnd { id } if id == "call_1")));
        match events.last().unwrap() {
            StreamEvent::Stop { reason, final_message } => {
                assert_eq!(*reason, StopReason::ToolUse);
                match &final_message.content[0] {
                    ContentBlock::ToolUse { input, .. } => assert_eq!(input["a"], 1),
                    other => panic!("expected toolUse, got {other:?}"),
                }
            }
            other => panic!("expected Stop, got {other:?}"),
        }
    }

    #[test]
    fn request_projection_system_and_tool_result() {
        let req = ChatRequest {
            stream_id: "s1".into(), model: "deepseek/deepseek-chat".into(),
            system: Some("sys".into()),
            messages: vec![
                Message { role: Role::Assistant, content: vec![ContentBlock::ToolUse {
                    id: "c1".into(), name: "read".into(), input: serde_json::json!({"p":1}) }] },
                Message { role: Role::User, content: vec![ContentBlock::ToolResult {
                    tool_use_id: "c1".into(), content: "ok".into(), images: vec![], is_error: false }] },
            ],
            tools: vec![], params: ChatParams { stop: Some(vec!["a".into(); 6]), top_k: Some(5), ..Default::default() },
            caller: "#water-agent".into(), session_ref: None, kind: ChatKind::Main,
            extra: serde_json::Map::new(),
        };
        let wire = build_request_body(&req, "deepseek-chat", &LoadedImages::empty());
        assert_eq!(wire["messages"][0]["role"], "system"); // system 前插
        assert_eq!(wire["messages"][1]["tool_calls"][0]["function"]["arguments"], "{\"p\":1}");
        assert_eq!(wire["messages"][2]["role"], "tool");
        assert_eq!(wire["messages"][2]["tool_call_id"], "c1");
        assert!(wire["messages"][2]["content"].is_string(), "无图保持纯字符串");
        assert_eq!(wire["stop"].as_array().unwrap().len(), 4); // ≤4 截断
        assert!(wire.get("top_k").is_none()); // OpenAI 侧静默丢弃
        assert_eq!(wire["stream_options"]["include_usage"], true);
    }

    // ── 视觉投影 golden（设计 未公开的设计文档 §6 ②，glm 主路权重最高）──

    fn vision_req(messages: Vec<Message>) -> ChatRequest {
        ChatRequest {
            stream_id: "s1".into(), model: "glm/glm-5.3-flash".into(), system: None,
            messages, tools: vec![], params: ChatParams::default(),
            caller: "#water-agent".into(), session_ref: None, kind: ChatKind::Main,
            extra: serde_json::Map::new(),
        }
    }

    fn loaded_with(path: &str, media_type: &str, data: &str) -> LoadedImages {
        let mut imgs = LoadedImages::empty();
        imgs.insert(path.into(), WireImage {
            media_type: media_type.into(), data: data.into(), width: 1920, height: 1080 });
        imgs
    }

    #[test]
    fn user_image_upgrades_to_parts_array() {
        // user 附图：content 升级为 parts 数组 [text, image_url(data URL)]
        let req = vision_req(vec![Message { role: Role::User, content: vec![
            ContentBlock::Text { text: "看这张图".into() },
            ContentBlock::Image { image: ImageRef {
                path: "E:\\shots\\0007.jpg".into(), media_type: "image/jpeg".into(), width: 1920, height: 1080 } },
        ]}]);
        let imgs = loaded_with("E:\\shots\\0007.jpg", "image/jpeg", "aGVsbG8=");
        let wire = build_request_body(&req, "glm-5.3-flash", &imgs);
        assert_eq!(wire["messages"][0], json!({
            "role":"user",
            "content":[
                {"type":"text","text":"看这张图"},
                {"type":"image_url","image_url":{"url":"data:image/jpeg;base64,aGVsbG8="}}
            ]
        }));
    }

    #[test]
    fn user_text_without_image_stays_plain_string() {
        // 无图：纯字符串（兼容既有 wire/测试——不因新能力改变旧形状）
        let req = vision_req(vec![Message { role: Role::User, content: vec![
            ContentBlock::Text { text: "hi".into() },
            ContentBlock::Text { text: "there".into() },
        ]}]);
        let wire = build_request_body(&req, "m", &LoadedImages::empty());
        assert_eq!(wire["messages"][0]["content"], "hithere");
    }

    #[test]
    fn tool_result_images_followup_user_message() {
        // ToolResult.images：tool 消息后补一条 user 消息携带 image parts，
        // 文本注明来源 tool_use_id
        let req = vision_req(vec![Message { role: Role::User, content: vec![
            ContentBlock::ToolResult {
                tool_use_id: "t1".into(), content: "ok".into(),
                images: vec![ImageRef {
                    path: "E:\\shots\\0008.png".into(), media_type: "image/png".into(), width: 800, height: 600 }],
                is_error: false },
            ContentBlock::Text { text: "继续".into() },
        ]}]);
        let imgs = loaded_with("E:\\shots\\0008.png", "image/png", "QUJD");
        let wire = build_request_body(&req, "m", &imgs);
        let msgs = wire["messages"].as_array().unwrap();
        assert_eq!(msgs.len(), 3);
        assert_eq!(msgs[0], json!({"role":"tool","tool_call_id":"t1","content":"ok"}));
        assert_eq!(msgs[1], json!({
            "role":"user",
            "content":[
                {"type":"text","text":"[tool result image: t1]"},
                {"type":"image_url","image_url":{"url":"data:image/png;base64,QUJD"}}
            ]
        }));
        assert_eq!(msgs[2], json!({"role":"user","content":"继续"}));
    }

    #[test]
    fn missing_image_degrades_to_placeholder_part() {
        // 装载表缺失（文件缺失/损坏）→ 文本占位 part，不失败整个请求（G7）
        let req = vision_req(vec![Message { role: Role::User, content: vec![
            ContentBlock::Image { image: ImageRef {
                path: "E:\\gone\\0009.jpg".into(), media_type: "image/jpeg".into(), width: 1, height: 1 } },
        ]}]);
        let wire = build_request_body(&req, "m", &LoadedImages::empty());
        assert_eq!(wire["messages"][0]["content"], json!([
            {"type":"text","text":"[image missing: E:\\gone\\0009.jpg]"}
        ]));
    }

    #[test]
    fn usage_survives_stop_take() {
        // finish_reason 分支的 mem::take 不得清零 acc.usage/cache（onFinal 载荷/记账依赖）
        let adapter = OpenAiAdapter;
        let mut acc = StreamAcc::default();
        for d in &[
            r#"{"choices":[{"index":0,"delta":{"content":"Hi"},"finish_reason":null}]}"#,
            r#"{"choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":2,"prompt_tokens_details":{"cached_tokens":100}}}"#,
            r#"[DONE]"#,
        ] {
            adapter.parse_event(d, &mut acc).unwrap();
        }
        assert_eq!(acc.usage, (3, 2));
        assert_eq!(acc.cache, (100, 0));
    }

    /// chat_stream wire 断言：OpenCode Go 的 chat/completions 同样必需 x-opencode-session
    /// （真机 2026-09-14：缺失报 400 MissingSessionID）+ Bearer 认证 + /chat/completions 路径。
    #[tokio::test]
    async fn chat_stream_sends_opencode_session_header() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::sync::{Arc, Mutex};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(String::new()));
        let cap = captured.clone();
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buf = vec![0u8; 8192];
                if let Ok(n) = stream.read(&mut buf) {
                    *cap.lock().unwrap() = String::from_utf8_lossy(&buf[..n]).into_owned();
                }
                let _ = stream.write_all(b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
            }
        });

        let adapter = OpenAiAdapter;
        let ctx = crate::providers::ProviderCtx {
            instance_id: "opencode-go".into(),
            base_url: format!("http://{addr}/v1"),
            credential: Some("sk-x".into()),
            auth_style: None,
            cache_mode: None,
        };
        let req = ChatRequest {
            stream_id: "stream-1".into(),
            model: "opencode-go/glm-5.3-flash".into(),
            system: None,
            messages: vec![],
            tools: vec![],
            params: ChatParams::default(),
            caller: "#water-agent".into(),
            session_ref: Some("water-sess-42".into()),
            kind: ChatKind::Main,
            extra: serde_json::Map::new(),
        };
        adapter.chat_stream(&ctx, &req).await.unwrap();

        let wire = captured.lock().unwrap().clone();
        assert!(wire.starts_with("POST /v1/chat/completions "), "unexpected request line: {wire}");
        assert!(wire.contains("x-opencode-session: water-sess-42"), "missing session header: {wire}");
        assert!(wire.to_lowercase().contains("authorization: bearer sk-x"), "bearer auth missing: {wire}");
    }

    /// 5xx 错误须附模型/实例上下文与换模型建议（与 anthropic.rs 同构）。
    #[tokio::test]
    async fn chat_stream_500_error_carries_model_context() {
        use std::io::{Read, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buf = vec![0u8; 8192];
                let _ = stream.read(&mut buf);
                let _ = stream.write_all(b"HTTP/1.1 500 Internal Server Error\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}");
            }
        });

        let adapter = OpenAiAdapter;
        let ctx = crate::providers::ProviderCtx {
            instance_id: "opencode-go".into(),
            base_url: format!("http://{addr}/v1"),
            credential: Some("sk-x".into()),
            auth_style: None,
            cache_mode: None,
        };
        let req = ChatRequest {
            stream_id: "s1".into(), model: "opencode-go/glm-5.3-flash".into(), system: None,
            messages: vec![], tools: vec![], params: ChatParams::default(),
            caller: "#water-agent".into(), session_ref: None, kind: ChatKind::Main,
            extra: serde_json::Map::new(),
        };
        match adapter.chat_stream(&ctx, &req).await {
            Err(LlmError::StreamInterrupted(m)) => {
                assert!(m.contains("HTTP 500"), "status in message: {m}");
                assert!(m.contains("model=glm-5.3-flash@opencode-go"), "context in message: {m}");
                assert!(m.contains("切换模型"), "actionable hint: {m}");
            }
            other => panic!("expected StreamInterrupted, got: {:?}", other.map(|_| "stream")),
        }
    }
}
