// ── Anthropic Messages API adapter（官方 + 任意兼容网关多实例共用）──

use futures::StreamExt;
use serde_json::{json, Map, Value};

use crate::model::*;
use crate::providers::acc::StreamAcc;
use crate::providers::images::{image_placeholder, LoadedImages};
use crate::providers::{ProtocolAdapter, ProviderCtx, SseByteStream};

pub struct AnthropicAdapter;

const DEFAULT_MAX_TOKENS: u32 = 8192;
const ANTHROPIC_VERSION: &str = "2023-06-01";

/// 请求投影：内部 camelCase 表示 → Anthropic wire（snake_case）。
/// imgs 为 wire 图片装载表（chat_stream 经 load_images 装配；表内缺失按占位降级）。
pub fn build_request_body(req: &ChatRequest, model: &str, imgs: &LoadedImages, explicit: bool) -> Value {
    // 批0 第二步：显式断点模式（请求级 cacheMode 标记 > provider 条目 cacheMode，
    // 由 chat_stream 经 effective_explicit 解析后传入——本函数保持纯函数可测）
    let messages: Vec<Value> = req.messages.iter().enumerate().map(|(i, m)| {
        // 显式断点·倒数第二条消息：append-only 语义下即上一步写入断点的消息
        //（最后一条尚未进缓存）；消息数组 <2（无"上一轮"）时跳过
        let mark = explicit && req.messages.len() >= 2 && i + 2 == req.messages.len();
        project_message(m, mark, imgs)
    }).collect();
    let mut body = Map::new();
    body.insert("model".into(), json!(model));
    body.insert("max_tokens".into(), json!(req.params.max_tokens.unwrap_or(DEFAULT_MAX_TOKENS)));
    body.insert("messages".into(), json!(messages));
    body.insert("stream".into(), json!(true));
    if let Some(sys) = &req.system {
        if explicit {
            // 显式断点·system 末：worldState 迁出后 system 全稳定——单字符串→单元素
            // 块数组末尾一个断点即够（设计 §3b 三块形态是可选升级，不做）
            body.insert("system".into(), json!([{
                "type": "text", "text": sys, "cache_control": { "type": "ephemeral" }
            }]));
        } else {
            body.insert("system".into(), json!(sys));
        }
    }
    if !req.tools.is_empty() {
        let mut tools: Vec<Value> = req.tools.iter().map(|t| json!({
            "name": t.name, "description": t.description, "input_schema": t.input_schema,
        })).collect();
        // 显式断点·tools 末：tools 定义低频稳定，最后一个 tool 挂 ephemeral（分层控制）
        if explicit {
            if let Some(last) = tools.last_mut() {
                last["cache_control"] = json!({ "type": "ephemeral" });
            }
        }
        body.insert("tools".into(), json!(tools));
    }
    if let Some(t) = req.params.temperature { body.insert("temperature".into(), json!(t)); }
    if let Some(p) = req.params.top_p { body.insert("top_p".into(), json!(p)); }
    if let Some(k) = req.params.top_k { body.insert("top_k".into(), json!(k)); }
    if let Some(stop) = &req.params.stop { body.insert("stop_sequences".into(), json!(stop)); }
    // 逃生舱：cache_control 等 provider 专有参数（snake_case 透传已知名称）；
    // 批0 第二步互斥：extra 顶层 cache_control 与 cacheMode="explicit" 同给时
    // explicit 优先——显式断点已覆盖缓存语义，顶层 automatic 不再叠加
    for key in ["cache_control", "metadata", "service_tier"] {
        if key == "cache_control" && explicit { continue; }
        if let Some(v) = req.extra.get(key).or_else(|| req.extra.get(&to_camel(key))) {
            body.insert(key.into(), v.clone());
        }
    }
    Value::Object(body)
}

/// 批0 第二步显式断点标记（water-agent promptCache="explicit" 组装）：
/// camel/snake 双形接受；cacheMode 本身是内部标记，不进 wire body
fn is_explicit_cache(extra: &Map<String, Value>) -> bool {
    ["cacheMode", "cache_mode"].iter().any(|k|
        extra.get(*k).and_then(Value::as_str) == Some("explicit"))
}

/// P1 provider 级缓存模式回退：请求级 cacheMode 标记（agent 全局 promptCache
/// 组装进 extra）> provider 条目 cacheMode（anthropic 族协议能力位）> 缺省非
/// explicit（auto 语义）。openai 族不消费本值（自动前缀缓存无断点概念）。
fn effective_explicit(req: &ChatRequest, ctx: &ProviderCtx) -> bool {
    if ["cacheMode", "cache_mode"].iter().any(|k| req.extra.contains_key(*k)) {
        return is_explicit_cache(&req.extra);
    }
    ctx.cache_mode.as_deref().map(|m| m == "explicit").unwrap_or(false)
}

fn to_camel(snake: &str) -> String {
    let mut out = String::new();
    let mut upper = false;
    for c in snake.chars() {
        if c == '_' { upper = true; } else if upper { out.push(c.to_ascii_uppercase()); upper = false; } else { out.push(c); }
    }
    out
}

/// 附图 part：装载成功 → anthropic base64 source 块；缺失/损坏 → 文本占位块（G7 降级）
fn image_part(img: &ImageRef, imgs: &LoadedImages) -> Value {
    match imgs.get(&img.path) {
        Some(w) => json!({"type":"image","source":{"type":"base64","media_type":w.media_type,"data":w.data}}),
        None => json!({"type":"text","text":image_placeholder(&img.path)}),
    }
}

/// cache_mark=true（显式断点·倒数第二条消息）时在最后一个可缓存块挂 ephemeral；
/// thinking 块不挂（官方明示其上断点非法——设计 §3a 开放问题 #5 规避），
/// 消息内无 text/tool_use 块则本消息跳过
fn project_message(m: &Message, cache_mark: bool, imgs: &LoadedImages) -> Value {
    let role = match m.role { Role::User => "user", Role::Assistant => "assistant" };
    let mut content: Vec<Value> = m.content.iter().map(|b| match b {
        ContentBlock::Text { text } => json!({"type":"text","text":text}),
        ContentBlock::Thinking { thinking } => json!({"type":"thinking","thinking":thinking}),
        ContentBlock::ToolUse { id, name, input } =>
            json!({"type":"tool_use","id":id,"name":name,"input":input}),
        ContentBlock::ToolResult { tool_use_id, content, images, is_error } => {
            // 有图时 content 升级为块数组（text + image）；无图保持纯字符串（最小 wire 变更）
            if images.is_empty() {
                json!({"type":"tool_result","tool_use_id":tool_use_id,"content":content,"is_error":is_error})
            } else {
                let mut blocks = vec![json!({"type":"text","text":content})];
                for img in images {
                    blocks.push(image_part(img, imgs));
                }
                json!({"type":"tool_result","tool_use_id":tool_use_id,"content":blocks,"is_error":is_error})
            }
        }
        ContentBlock::Image { image } => image_part(image, imgs),
    }).collect();
    if cache_mark {
        if let Some(b) = content.iter_mut().rev().find(|b| {
            matches!(b["type"].as_str(), Some("text") | Some("tool_use"))
        }) {
            b["cache_control"] = json!({ "type": "ephemeral" });
        }
    }
    json!({"role": role, "content": content})
}

fn map_stop_reason(raw: &str) -> StopReason {
    match raw {
        "end_turn" => StopReason::EndTurn,
        "tool_use" => StopReason::ToolUse,
        "max_tokens" => StopReason::MaxTokens,
        "stop_sequence" => StopReason::StopSequence,
        _ => StopReason::EndTurn,
    }
}

#[async_trait::async_trait]
impl ProtocolAdapter for AnthropicAdapter {
    fn protocol(&self) -> &str { "anthropic" }

    async fn chat_stream(&self, ctx: &ProviderCtx, req: &ChatRequest) -> Result<SseByteStream, LlmError> {
        let model = req.model.rsplit('/').next().unwrap_or(&req.model);
        // wire 图片装载（读盘+解码放 spawn_blocking，见 images.rs；缺失/损坏降级占位）
        let imgs = crate::providers::images::load_images(req).await;
        let body = build_request_body(req, model, &imgs, effective_explicit(req, ctx));
        let key = ctx.credential.as_deref()
            .ok_or_else(|| LlmError::ProviderNotConfigured(ctx.instance_id.clone()))?;
        let client = reqwest::Client::new();
        let url = format!("{}/v1/messages", ctx.base_url.trim_end_matches('/'));
        let styles = effective_styles(ctx.auth_style.as_deref());
        let mut resp = None;
        for (i, style) in styles.iter().enumerate() {
            let r = apply_style(client.post(&url), key, *style)
                .header("anthropic-version", ANTHROPIC_VERSION)
                .header("content-type", "application/json")
                // OpenCode Go 网关要求会话粘性路由标识（缺失报 400 MissingSessionID）；
                // 对官方/其他网关是可忽略的自定义头。session_ref 缺省回落 stream_id
                .header("x-opencode-session",
                    req.session_ref.as_deref().unwrap_or(&req.stream_id))
                .json(&body)
                .send()
                .await?;
            if r.status() == reqwest::StatusCode::UNAUTHORIZED && i + 1 < styles.len() {
                tracing::debug!("chat_stream 401, fallback auth style ({}/{})", i + 2, styles.len());
                continue;
            }
            resp = Some(r);
            break;
        }
        let resp = resp.expect("auth fallback loop yields a response");
        let status = resp.status();
        if !status.is_success() {
            let retry_after = retry_after_ms(resp.headers()); // 429 退避提示（读 body 前取头）
            let text = resp.text().await.unwrap_or_default();
            let err = map_http_error(status.as_u16(), &text).with_retry_after(retry_after);
            // 5xx 追加模型/实例上下文：真机案例（2026-09-14 OpenCode）网关把 glm 全系/
            // kimi-k2.x 广告在 /v1/models 却对 /v1/messages 恒 500，最小请求亦复现——
            // 裸 "Internal server error" 无从下手，用户侧唯一可操作项是换模型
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
        let v: Value = serde_json::from_str(data)?;
        let ty = v["type"].as_str().unwrap_or("");
        let mut out = Vec::new();
        match ty {
            "message_start" => {
                let u = &v["message"]["usage"];
                acc.usage.0 = u["input_tokens"].as_u64().unwrap_or(0);
                acc.usage.1 = u["output_tokens"].as_u64().unwrap_or(0);
                // 批0：缓存命中观测字段（未启用缓存/网关不回报时为 0）
                acc.cache.0 = u["cache_read_input_tokens"].as_u64().unwrap_or(0);
                acc.cache.1 = u["cache_creation_input_tokens"].as_u64().unwrap_or(0);
                out.push(StreamEvent::UsageUpdate { input_tokens: acc.usage.0, output_tokens: acc.usage.1 });
            }
            "content_block_start" => {
                let block = &v["content_block"];
                match block["type"].as_str().unwrap_or("") {
                    "tool_use" => {
                        let id = block["id"].as_str().unwrap_or("").to_string();
                        let name = block["name"].as_str().unwrap_or("").to_string();
                        acc.start_tool(id.clone(), name.clone());
                        out.push(StreamEvent::ToolUseStart { id, name });
                    }
                    _ => {} // text/thinking 块起始无事件（首个 delta 触发）
                }
            }
            "content_block_delta" => {
                let delta = &v["delta"];
                match delta["type"].as_str().unwrap_or("") {
                    "text_delta" => {
                        let t = delta["text"].as_str().unwrap_or("").to_string();
                        acc.push_text(&t);
                        out.push(StreamEvent::TextDelta { text: t });
                    }
                    "thinking_delta" => {
                        let t = delta["thinking"].as_str().unwrap_or("").to_string();
                        acc.push_thinking(&t);
                        out.push(StreamEvent::ThinkingDelta { text: t });
                    }
                    "input_json_delta" => {
                        let f = delta["partial_json"].as_str().unwrap_or("").to_string();
                        acc.push_tool_args(&f);
                        if let Some(id) = current_tool_id(acc) {
                            out.push(StreamEvent::ToolUseDelta { id, args_json_fragment: f });
                        }
                    }
                    _ => {}
                }
            }
            "content_block_stop" => {
                if let Some(id) = current_tool_id(acc) {
                    acc.end_tool();
                    out.push(StreamEvent::ToolUseEnd { id });
                }
            }
            "message_delta" => {
                // 只更新 acc 状态（stop_reason / output_tokens），不发增量事件；
                // usage 终值随 Stop 的 onFinal 权威上报（与测试约定的事件序列一致）
                if let Some(r) = v["delta"]["stop_reason"].as_str() {
                    acc.pending_stop_reason = Some(map_stop_reason(r));
                }
                if let Some(n) = v["usage"]["output_tokens"].as_u64() {
                    acc.usage.1 = n;
                }
                // Z.AI 等兼容网关 message_start 报 0，真实 input_tokens 随 message_delta 到达；
                // 官方 Anthropic 此处无 input_tokens 字段，该分支为 no-op
                if let Some(n) = v["usage"]["input_tokens"].as_u64() {
                    acc.usage.0 = n;
                }
                // 批0：缓存 token 终值（网关可能在 delta 才回报；取 max 防回退）
                if let Some(n) = v["usage"]["cache_read_input_tokens"].as_u64() {
                    acc.cache.0 = acc.cache.0.max(n);
                }
                if let Some(n) = v["usage"]["cache_creation_input_tokens"].as_u64() {
                    acc.cache.1 = acc.cache.1.max(n);
                }
            }
            "message_stop" => {
                let reason = acc.pending_stop_reason.take().unwrap_or(StopReason::EndTurn);
                let saved_usage = acc.usage;
                let saved_cache = acc.cache;
                let msg = std::mem::take(acc).finish(Role::Assistant);
                // take 将 acc 重置为 Default：usage/cache 须写回（run_stream 的 onFinal
                // 载荷与记账依赖——cache 不写回会使缓存观测字段在 Stop 收尾清零）
                acc.usage = saved_usage;
                acc.cache = saved_cache;
                out.push(StreamEvent::Stop { reason, final_message: msg });
            }
            "error" => {
                let msg = v["error"]["message"].as_str().unwrap_or("provider error");
                return Err(LlmError::StreamInterrupted(msg.to_string()));
            }
            _ => {} // ping 等
        }
        Ok(out)
    }

    async fn list_models(&self, ctx: &ProviderCtx) -> Result<Vec<ModelInfo>, LlmError> {
        let key = ctx.credential.as_deref()
            .ok_or_else(|| LlmError::ProviderNotConfigured(ctx.instance_id.clone()))?;
        let client = reqwest::Client::new();
        let url = format!("{}/v1/models", ctx.base_url.trim_end_matches('/'));
        let styles = effective_styles(ctx.auth_style.as_deref());
        let mut resp = None;
        for (i, style) in styles.iter().enumerate() {
            let r = apply_style(client.get(&url), key, *style)
                .header("anthropic-version", ANTHROPIC_VERSION)
                .send()
                .await?;
            if r.status() == reqwest::StatusCode::UNAUTHORIZED && i + 1 < styles.len() {
                continue;
            }
            resp = Some(r);
            break;
        }
        let resp = resp.expect("auth fallback loop yields a response");
        if !resp.status().is_success() {
            return Err(map_http_error(resp.status().as_u16(), &resp.text().await.unwrap_or_default()));
        }
        let v: Value = resp.json().await?;
        let models = v["data"].as_array().cloned().unwrap_or_default().into_iter()
            .filter_map(|m| m["id"].as_str().map(|id| ModelInfo {
                id: id.to_string(), provider: ctx.instance_id.clone(),
                display_name: m["display_name"].as_str().map(String::from),
                context_window: crate::providers::suggest_context_window(&m),
                max_output_tokens: crate::providers::suggest_max_output(&m),
            }))
            .collect();
        Ok(models)
    }

    async fn count_tokens(
        &self,
        ctx: &ProviderCtx,
        model: &str,
        messages: &[Message],
    ) -> Result<u64, LlmError> {
        let key = ctx.credential.as_deref()
            .ok_or_else(|| LlmError::ProviderNotConfigured(ctx.instance_id.clone()))?;
        let body = json!({
            "model": model,
            // count_tokens 不涉缓存断点（计数与缓存标记无关）；图片按占位文本计数
            //（native 计数走网络，此处不读盘——估算路径，占位近似可接受）
            "messages": messages.iter()
                .map(|m| project_message(m, false, &LoadedImages::empty()))
                .collect::<Vec<_>>(),
        });
        // count_tokens 低频非关键（失败走 chars/3 兜底），固定双发风格即可
        let resp = apply_style(
            reqwest::Client::new()
                .post(format!("{}/v1/messages/count_tokens", ctx.base_url.trim_end_matches('/'))),
            key, AuthStyle::Dual)
            .header("anthropic-version", ANTHROPIC_VERSION)
            .json(&body)
            .send()
            .await?;
        if !resp.status().is_success() {
            return Err(map_http_error(resp.status().as_u16(), &resp.text().await.unwrap_or_default()));
        }
        let v: Value = resp.json().await?;
        v["input_tokens"].as_u64().ok_or_else(|| LlmError::Internal("count_tokens: no input_tokens".into()))
    }
}

/// 当前装配中的 tool id（ToolUseDelta/End 需要）
fn current_tool_id(acc: &StreamAcc) -> Option<String> { acc.current_tool_id() }

// ── 认证风格与 401 自适应 ──
// 真机验证（2026-09-10）各家 Anthropic 兼容网关行为不一，无万能静态头组合：
// - Anthropic 官方 / GLM：x-api-key 与 Bearer 均可
// - OpenCode Go：必须 x-api-key（纯 Bearer 报 Missing API key）
// - 火山方舟：x-api-key 有害（被当 ARK key 校验 401），必须纯 Bearer
// 故按降级链重试：双发 → 401 → 纯 Bearer → 401 → 纯 x-api-key。

#[derive(Clone, Copy)]
enum AuthStyle { Dual, BearerOnly, ApiKeyOnly }

impl AuthStyle {
    /// wire 值解析（provider.authStyle 配置 / models/fetch 参数）：
    /// "dual" | "bearer" | "x-api-key"；未配置/未知值 → None（auto 降级链）
    fn parse(s: Option<&str>) -> Option<AuthStyle> {
        match s? {
            "dual" => Some(AuthStyle::Dual),
            "bearer" => Some(AuthStyle::BearerOnly),
            "x-api-key" => Some(AuthStyle::ApiKeyOnly),
            _ => None,
        }
    }
}

const AUTH_FALLBACK: [AuthStyle; 3] = [AuthStyle::Dual, AuthStyle::BearerOnly, AuthStyle::ApiKeyOnly];

/// 生效风格序列：显式配置 → 单风格锁定（401 不降级，快速失败可诊断）；
/// 未配置 → auto 全链降级（真机验证：OpenCode 须 x-api-key、火山须纯 Bearer）
fn effective_styles(configured: Option<&str>) -> Vec<AuthStyle> {
    match AuthStyle::parse(configured) {
        Some(s) => vec![s],
        None => AUTH_FALLBACK.to_vec(),
    }
}

fn apply_style(rb: reqwest::RequestBuilder, key: &str, style: AuthStyle) -> reqwest::RequestBuilder {
    match style {
        AuthStyle::Dual => rb.header("x-api-key", key).header("authorization", format!("Bearer {key}")),
        AuthStyle::BearerOnly => rb.header("authorization", format!("Bearer {key}")),
        AuthStyle::ApiKeyOnly => rb.header("x-api-key", key),
    }
}

pub fn map_http_error(status: u16, body: &str) -> LlmError {
    match status {
        401 | 403 => LlmError::InvalidCredential(format!("HTTP {status}: {}", tail(body))),
        429 => LlmError::RateLimited { message: format!("HTTP 429: {}", tail(body)), retry_after_ms: None },
        408 | 504 => LlmError::Timeout(format!("HTTP {status}")),
        400 if body.contains("context") || body.contains("too long") =>
            LlmError::RequestTooLarge(tail(body).to_string()),
        413 => LlmError::RequestTooLarge(tail(body).to_string()),
        _ if status >= 500 => LlmError::StreamInterrupted(format!("HTTP {status}: {}", tail(body))),
        _ => LlmError::Internal(format!("HTTP {status}: {}", tail(body))),
    }
}

/// 429 响应的服务端退避提示（毫秒）：OpenAI 系优先 `retry-after-ms`（毫秒整数），
/// 其次标准 `Retry-After`（整数秒；HTTP-date 形态不解析→None 走调用方默认退避）。
/// 上限 5 分钟（防网关异常巨值把 agent 退避卡死）。三族 adapter 共用。
pub fn retry_after_ms(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    const MAX_MS: u64 = 300_000;
    let parse_u64 = |name: &str| headers.get(name)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok());
    parse_u64("retry-after-ms")
        .or_else(|| parse_u64("retry-after").map(|s| s.saturating_mul(1000)))
        .map(|ms| ms.min(MAX_MS))
}

fn tail(body: &str) -> &str {
    const MAX: usize = 512;
    if body.len() > MAX { &body[body.len() - MAX..] } else { body }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::*;
    use crate::providers::acc::StreamAcc;

    fn parse_all(datas: &[&str]) -> Vec<StreamEvent> {
        let adapter = AnthropicAdapter;
        let mut acc = StreamAcc::default();
        let mut out = Vec::new();
        for d in datas {
            out.extend(adapter.parse_event(d, &mut acc).unwrap());
        }
        out
    }

    // 429 退避提示解析：retry-after-ms 优先（OpenAI 系）、Retry-After 整数秒 ×1000、
    // HTTP-date 不解析→None、巨值封顶 5 分钟；map_http_error 429 → RateLimited 可挂载
    #[test]
    fn retry_after_header_parsing_and_attach() {
        use reqwest::header::{HeaderMap, HeaderValue};
        let mut h = HeaderMap::new();
        assert_eq!(retry_after_ms(&h), None);
        h.insert("retry-after", HeaderValue::from_static("7"));
        assert_eq!(retry_after_ms(&h), Some(7_000));
        h.insert("retry-after-ms", HeaderValue::from_static("1500"));
        assert_eq!(retry_after_ms(&h), Some(1_500), "retry-after-ms 优先");
        let mut d = HeaderMap::new();
        d.insert("retry-after", HeaderValue::from_static("Wed, 21 Oct 2026 07:28:00 GMT"));
        assert_eq!(retry_after_ms(&d), None, "HTTP-date 形态不解析");
        let mut big = HeaderMap::new();
        big.insert("retry-after", HeaderValue::from_static("99999999"));
        assert_eq!(retry_after_ms(&big), Some(300_000), "封顶 5 分钟");

        let e = map_http_error(429, "slow down").with_retry_after(Some(1_500));
        assert_eq!(e.code(), -32083);
        assert_eq!(e.retry_after_ms(), Some(1_500));
        // 非 429 不挂载
        assert_eq!(map_http_error(503, "x").with_retry_after(Some(1)).retry_after_ms(), None);
    }

    #[test]
    fn usage_cache_fields_parsed_and_max_merged() {
        // 批0：缓存命中观测——message_start 报初值、message_delta 网关回报取 max 防回退
        let adapter = AnthropicAdapter;
        let mut acc = StreamAcc::default();
        adapter.parse_event(
            r#"{"type":"message_start","message":{"usage":{"input_tokens":12,"output_tokens":1,"cache_read_input_tokens":100,"cache_creation_input_tokens":50}}}"#,
            &mut acc,
        ).unwrap();
        assert_eq!(acc.cache, (100, 50));
        adapter.parse_event(
            r#"{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5,"cache_read_input_tokens":120}}"#,
            &mut acc,
        ).unwrap();
        assert_eq!(acc.cache, (120, 50));
        // 无缓存字段的常规流：cache 保持 (0,0)
        let mut acc2 = StreamAcc::default();
        adapter.parse_event(
            r#"{"type":"message_start","message":{"usage":{"input_tokens":9,"output_tokens":1}}}"#,
            &mut acc2,
        ).unwrap();
        assert_eq!(acc2.cache, (0, 0));
    }

    #[test]
    fn text_stream_full_sequence() {
        let events = parse_all(&[
            r#"{"type":"message_start","message":{"usage":{"input_tokens":12,"output_tokens":1}}}"#,
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}"#,
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hello"}}"#,
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":" world"}}"#,
            r#"{"type":"content_block_stop","index":0}"#,
            r#"{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}"#,
            r#"{"type":"message_stop"}"#,
        ]);
        assert_eq!(events[0], StreamEvent::UsageUpdate { input_tokens: 12, output_tokens: 1 });
        assert_eq!(events[1], StreamEvent::TextDelta { text: "Hello".into() });
        assert_eq!(events[2], StreamEvent::TextDelta { text: " world".into() });
        match &events[3] {
            StreamEvent::Stop { reason, final_message } => {
                assert_eq!(*reason, StopReason::EndTurn);
                assert_eq!(final_message.content.len(), 1);
                assert_eq!(final_message.content[0], ContentBlock::Text { text: "Hello world".into() });
            }
            other => panic!("expected Stop, got {other:?}"),
        }
    }

    #[test]
    fn tool_use_three_phase() {
        let events = parse_all(&[
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_1","name":"read","input":{}}}"#,
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"path\":"}}"#,
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"\"/a\"}"}}"#,
            r#"{"type":"content_block_stop","index":0}"#,
            r#"{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":9}}"#,
            r#"{"type":"message_stop"}"#,
        ]);
        assert_eq!(events[0], StreamEvent::ToolUseStart { id: "toolu_1".into(), name: "read".into() });
        assert!(matches!(&events[1], StreamEvent::ToolUseDelta { args_json_fragment, .. } if args_json_fragment == "{\"path\":"));
        assert_eq!(events[3], StreamEvent::ToolUseEnd { id: "toolu_1".into() });
        match &events[4] {
            StreamEvent::Stop { reason, final_message } => {
                assert_eq!(*reason, StopReason::ToolUse);
                match &final_message.content[0] {
                    ContentBlock::ToolUse { input, .. } => assert_eq!(input["path"], "/a"),
                    other => panic!("expected toolUse, got {other:?}"),
                }
            }
            other => panic!("expected Stop, got {other:?}"),
        }
    }

    #[test]
    fn thinking_delta_and_ping_ignored() {
        let events = parse_all(&[
            r#"{"type":"ping"}"#,
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}"#,
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"hmm"}}"#,
            r#"{"type":"content_block_stop","index":0}"#,
            r#"{"type":"message_stop"}"#,
        ]);
        assert_eq!(events[0], StreamEvent::ThinkingDelta { text: "hmm".into() });
    }

    #[test]
    fn request_projection_wire() {
        let req = ChatRequest {
            stream_id: "s1".into(), model: "claude-sonnet-4.5".into(),
            system: Some("sys".into()),
            messages: vec![Message { role: Role::User, content: vec![ContentBlock::Text { text: "hi".into() }] }],
            tools: vec![ToolDefinition { name: "read".into(), description: "r".into(), input_schema: serde_json::json!({"type":"object"}) }],
            params: ChatParams { max_tokens: None, top_k: Some(40), ..Default::default() },
            caller: "#water-agent".into(), session_ref: None, kind: ChatKind::Main,
            extra: serde_json::Map::new(),
        };
        let wire = build_request_body(&req, "claude-sonnet-4.5", &LoadedImages::empty(), is_explicit_cache(&req.extra));
        assert_eq!(wire["model"], "claude-sonnet-4.5");
        assert_eq!(wire["max_tokens"], 8192); // Anthropic 必填，adapter 补默认
        assert_eq!(wire["top_k"], 40);
        assert_eq!(wire["stream"], true);
        assert_eq!(wire["tools"][0]["input_schema"]["type"], "object");
    }

    // ── 视觉投影 golden（设计 未公开的设计文档 §6 ②）──

    fn loaded_with(path: &str, media_type: &str, data: &str) -> LoadedImages {
        let mut imgs = LoadedImages::empty();
        imgs.insert(path.into(), crate::providers::images::WireImage {
            media_type: media_type.into(), data: data.into(), width: 1920, height: 1080 });
        imgs
    }

    #[test]
    fn user_image_projects_base64_part() {
        // user 附图：`{"type":"image","source":{"type":"base64",...}}` part
        let req = ChatRequest {
            stream_id: "s1".into(), model: "m".into(), system: None,
            messages: vec![Message { role: Role::User, content: vec![
                ContentBlock::Text { text: "看这张图".into() },
                ContentBlock::Image { image: ImageRef {
                    path: "E:\\shots\\0007.jpg".into(), media_type: "image/jpeg".into(), width: 1920, height: 1080 } },
            ]}],
            tools: vec![], params: ChatParams::default(),
            caller: "#water-agent".into(), session_ref: None, kind: ChatKind::Main,
            extra: serde_json::Map::new(),
        };
        let imgs = loaded_with("E:\\shots\\0007.jpg", "image/jpeg", "aGVsbG8=");
        let wire = build_request_body(&req, "m", &imgs, is_explicit_cache(&req.extra));
        assert_eq!(wire["messages"][0]["content"], json!([
            {"type":"text","text":"看这张图"},
            {"type":"image","source":{"type":"base64","media_type":"image/jpeg","data":"aGVsbG8="}}
        ]));
    }

    #[test]
    fn tool_result_images_upgrade_to_block_array() {
        // ToolResult 有图：content 升级为块数组 [text, image]；无图保持纯字符串
        let mk = |images: Vec<ImageRef>| ChatRequest {
            stream_id: "s1".into(), model: "m".into(), system: None,
            messages: vec![Message { role: Role::User, content: vec![ContentBlock::ToolResult {
                tool_use_id: "t1".into(), content: "ok".into(), images, is_error: false }] }],
            tools: vec![], params: ChatParams::default(),
            caller: "#water-agent".into(), session_ref: None, kind: ChatKind::Main,
            extra: serde_json::Map::new(),
        };
        let img = ImageRef {
            path: "E:\\shots\\0008.png".into(), media_type: "image/png".into(), width: 800, height: 600 };
        // 有图
        let imgs = loaded_with("E:\\shots\\0008.png", "image/png", "QUJD");
        let wire = build_request_body(&mk(vec![img.clone()]), "m", &imgs, false);
        assert_eq!(wire["messages"][0]["content"], json!([
            {"type":"tool_result","tool_use_id":"t1","is_error":false,"content":[
                {"type":"text","text":"ok"},
                {"type":"image","source":{"type":"base64","media_type":"image/png","data":"QUJD"}}
            ]}
        ]));
        // 无图：纯字符串（最小 wire 变更）
        let r = mk(vec![]);
        let wire = build_request_body(&r, "m", &LoadedImages::empty(), is_explicit_cache(&r.extra));
        assert_eq!(wire["messages"][0]["content"][0]["content"], "ok");
        assert!(wire["messages"][0]["content"][0]["content"].is_string());
    }

    #[test]
    fn missing_image_degrades_to_placeholder_block() {
        // 装载表缺失（文件缺失/损坏）→ 文本占位块，不失败整个请求（G7）
        let req = ChatRequest {
            stream_id: "s1".into(), model: "m".into(), system: None,
            messages: vec![Message { role: Role::User, content: vec![
                ContentBlock::Image { image: ImageRef {
                    path: "E:\\gone\\0009.jpg".into(), media_type: "image/jpeg".into(), width: 1, height: 1 } }] }],
            tools: vec![], params: ChatParams::default(),
            caller: "#water-agent".into(), session_ref: None, kind: ChatKind::Main,
            extra: serde_json::Map::new(),
        };
        let wire = build_request_body(&req, "m", &LoadedImages::empty(), is_explicit_cache(&req.extra));
        assert_eq!(wire["messages"][0]["content"], json!([
            {"type":"text","text":"[image missing: E:\\gone\\0009.jpg]"}
        ]));
    }

    /// P1 provider 级缓存模式回退链：请求级 cacheMode > provider 条目 > 缺省非 explicit
    #[test]
    fn provider_cache_mode_fallback_chain() {
        use crate::model::*;
        let mk_req = |mode: Option<&str>| {
            let mut req = ChatRequest {
                stream_id: "s".into(), model: "m".into(), system: Some("sys".into()),
                messages: vec![
                    Message { role: Role::User, content: vec![
                        ContentBlock::Text { text: "u1".into() }] },
                    Message { role: Role::Assistant, content: vec![
                        ContentBlock::Text { text: "a1".into() }] },
                    Message { role: Role::User, content: vec![
                        ContentBlock::Text { text: "u2".into() }] },
                ],
                tools: vec![], params: Default::default(),
                caller: "#water-agent".into(), session_ref: None,
                kind: ChatKind::Main, extra: Default::default(),
            };
            if let Some(m) = mode { req.extra.insert("cacheMode".into(), serde_json::json!(m)); }
            req
        };
        let mk_ctx = |mode: Option<&str>| crate::providers::ProviderCtx {
            instance_id: "p".into(), base_url: "http://x".into(),
            credential: None, auth_style: None, cache_mode: mode.map(String::from),
        };
        let imgs = LoadedImages::empty();

        // ① 无请求标记 + provider explicit → 断点生效（system 块数组形态）
        let req = mk_req(None);
        let ctx = mk_ctx(Some("explicit"));
        assert!(effective_explicit(&req, &ctx));
        let wire = build_request_body(&req, "m", &imgs, true);
        assert!(wire["system"].is_array(), "explicit 下 system 为块数组");

        // ② 请求级标记优先：请求 auto + provider explicit → 不 explicit
        assert!(!effective_explicit(&mk_req(Some("auto")), &mk_ctx(Some("explicit"))));

        // ③ 请求级 explicit + provider 缺省 → explicit（既有行为不变）
        assert!(effective_explicit(&mk_req(Some("explicit")), &mk_ctx(None)));

        // ④ 双缺省 → 非 explicit
        assert!(!effective_explicit(&mk_req(None), &mk_ctx(None)));
    }

    // ── 批0 第二步：显式断点三模式 body 形状（未公开的设计文档 §3a；本地只验形状不验命中——
    //    §8 A/B 实测 bigmodel 网关接受 cache_control 但不回报 cache 计数）──

    fn cache_shape_req(extra: serde_json::Map<String, Value>) -> ChatRequest {
        ChatRequest {
            stream_id: "s1".into(), model: "m".into(),
            system: Some("sys".into()),
            messages: vec![
                Message { role: Role::User, content: vec![ContentBlock::Text { text: "q1".into() }] },
                Message { role: Role::Assistant, content: vec![
                    ContentBlock::Text { text: "a1".into() },
                    ContentBlock::ToolUse { id: "t1".into(), name: "read".into(), input: serde_json::json!({"path":"/a"}) },
                ]},
                Message { role: Role::User, content: vec![ContentBlock::ToolResult {
                    tool_use_id: "t1".into(), content: "ok".into(), images: vec![], is_error: false }] },
            ],
            tools: vec![
                ToolDefinition { name: "read".into(), description: "r".into(), input_schema: serde_json::json!({"type":"object"}) },
                ToolDefinition { name: "write".into(), description: "w".into(), input_schema: serde_json::json!({"type":"object"}) },
            ],
            params: ChatParams::default(),
            caller: "#water-agent".into(), session_ref: None, kind: ChatKind::Main,
            extra,
        }
    }

    #[test]
    fn explicit_breakpoints_three_locations() {
        let mut extra = serde_json::Map::new();
        extra.insert("cacheMode".into(), json!("explicit"));
        let cr = cache_shape_req(extra);
        let wire = build_request_body(&cr, "m", &LoadedImages::empty(), is_explicit_cache(&cr.extra));
        // system：单字符串 → 单元素块数组，末断点
        let sys = wire["system"].as_array().unwrap();
        assert_eq!(sys.len(), 1);
        assert_eq!(sys[0]["type"], "text");
        assert_eq!(sys[0]["text"], "sys");
        assert_eq!(sys[0]["cache_control"]["type"], "ephemeral");
        // tools 末：最后一个 tool 挂，前一个不挂
        assert!(wire["tools"][0].get("cache_control").is_none());
        assert_eq!(wire["tools"][1]["cache_control"]["type"], "ephemeral");
        // 倒数第二条消息（index 1）：最后一个 text/tool_use 块（此处 tool_use）挂
        assert!(wire["messages"][1]["content"][0].get("cache_control").is_none());
        assert_eq!(wire["messages"][1]["content"][1]["cache_control"]["type"], "ephemeral");
        // 首条与最后一条消息不挂
        assert!(wire["messages"][0]["content"][0].get("cache_control").is_none());
        assert!(wire["messages"][2]["content"][0].get("cache_control").is_none());
        // explicit 与顶层互斥：无顶层 cache_control；cacheMode 内部标记不泄漏进 wire
        assert!(wire.get("cache_control").is_none());
        assert!(wire.get("cacheMode").is_none());
    }

    #[test]
    fn explicit_prefers_over_top_level_escape_hatch() {
        // 顶层 cache_control 与 cacheMode="explicit" 同给：explicit 优先（互斥取简）
        let mut extra = serde_json::Map::new();
        extra.insert("cache_control".into(), json!({ "type": "ephemeral" }));
        extra.insert("cacheMode".into(), json!("explicit"));
        let cr = cache_shape_req(extra);
        let wire = build_request_body(&cr, "m", &LoadedImages::empty(), is_explicit_cache(&cr.extra));
        assert!(wire.get("cache_control").is_none(), "explicit 时不放顶层");
        assert_eq!(wire["system"][0]["cache_control"]["type"], "ephemeral");
        assert_eq!(wire["tools"][1]["cache_control"]["type"], "ephemeral");
    }

    #[test]
    fn auto_mode_top_level_only_no_block_markers() {
        // auto（批0 第一步现状）：顶层 cache_control，无任何块级断点，system 保持纯字符串
        let mut extra = serde_json::Map::new();
        extra.insert("cache_control".into(), json!({ "type": "ephemeral" }));
        let cr = cache_shape_req(extra);
        let wire = build_request_body(&cr, "m", &LoadedImages::empty(), is_explicit_cache(&cr.extra));
        assert_eq!(wire["cache_control"]["type"], "ephemeral");
        assert_eq!(wire["system"], "sys"); // 纯字符串，非块数组
        assert!(wire["tools"][0].get("cache_control").is_none());
        assert!(wire["tools"][1].get("cache_control").is_none());
        for mi in 0..3 {
            for b in wire["messages"][mi]["content"].as_array().unwrap() {
                assert!(b.get("cache_control").is_none(), "messages[{mi}] 不应有块级断点");
            }
        }
    }

    #[test]
    fn off_mode_zero_cache_markers() {
        // off：零缓存标记（water-agent promptCache="off" 组装 extra 为空）
        let cr = cache_shape_req(serde_json::Map::new());
        let wire = build_request_body(&cr, "m", &LoadedImages::empty(), is_explicit_cache(&cr.extra));
        assert!(wire.get("cache_control").is_none());
        assert_eq!(wire["system"], "sys");
        for (ti, t) in wire["tools"].as_array().unwrap().iter().enumerate() {
            assert!(t.get("cache_control").is_none(), "tools[{ti}] 不应有断点");
        }
        assert!(wire["messages"][1]["content"][1].get("cache_control").is_none());
    }

    #[test]
    fn explicit_empty_tools_and_short_history_edges() {
        // 边界：tools 空（无 tools 键，断点跳过）；消息 <2（无"上一轮"，消息断点跳过）；
        // system 断点不受边界影响仍布
        let mut extra = serde_json::Map::new();
        extra.insert("cacheMode".into(), json!("explicit"));
        let mut req = cache_shape_req(extra);
        req.tools = vec![];
        req.messages = vec![Message { role: Role::User, content: vec![ContentBlock::Text { text: "only".into() }] }];
        let wire = build_request_body(&req, "m", &LoadedImages::empty(), is_explicit_cache(&req.extra));
        assert!(wire.get("tools").is_none());
        assert!(wire["messages"][0]["content"][0].get("cache_control").is_none());
        assert_eq!(wire["system"][0]["cache_control"]["type"], "ephemeral");
        assert!(wire.get("cache_control").is_none());
    }

    #[test]
    fn explicit_snake_form_accepted() {
        // cache_mode snake 形等价接受（与既有逃生舱 cache_control/cacheControl 双形一致）
        let mut extra = serde_json::Map::new();
        extra.insert("cache_mode".into(), json!("explicit"));
        let cr = cache_shape_req(extra);
        let wire = build_request_body(&cr, "m", &LoadedImages::empty(), is_explicit_cache(&cr.extra));
        assert_eq!(wire["system"][0]["cache_control"]["type"], "ephemeral");
        assert!(wire.get("cache_control").is_none());
    }

    #[test]
    fn explicit_thinking_tail_block_skipped() {
        // thinking 块陷阱规避（开放问题 #5）：末块是 thinking 时挂到其前最后一个
        // text/tool_use 块；全 thinking 消息则不挂任何块
        let mut extra = serde_json::Map::new();
        extra.insert("cacheMode".into(), json!("explicit"));
        let mut req = cache_shape_req(extra);
        req.messages[1] = Message { role: Role::Assistant, content: vec![
            ContentBlock::Text { text: "a1".into() },
            ContentBlock::Thinking { thinking: "hmm".into() },
        ]};
        let wire = build_request_body(&req, "m", &LoadedImages::empty(), is_explicit_cache(&req.extra));
        assert_eq!(wire["messages"][1]["content"][0]["cache_control"]["type"], "ephemeral");
        assert!(wire["messages"][1]["content"][1].get("cache_control").is_none(), "thinking 块不挂断点");

        req.messages[1] = Message { role: Role::Assistant, content: vec![
            ContentBlock::Thinking { thinking: "only".into() },
        ]};
        let wire = build_request_body(&req, "m", &LoadedImages::empty(), is_explicit_cache(&req.extra));
        assert!(wire["messages"][1]["content"][0].get("cache_control").is_none());
        // 其余两处断点不受影响
        assert_eq!(wire["system"][0]["cache_control"]["type"], "ephemeral");
        assert_eq!(wire["tools"][1]["cache_control"]["type"], "ephemeral");
    }

    #[test]
    fn usage_survives_stop_take() {
        // Stop 装配的 mem::take 不得清零 acc.usage（onFinal 载荷与记账依赖）
        let adapter = AnthropicAdapter;
        let mut acc = StreamAcc::default();
        for d in &[
            r#"{"type":"message_start","message":{"usage":{"input_tokens":12,"output_tokens":1}}}"#,
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}"#,
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hi"}}"#,
            r#"{"type":"content_block_stop","index":0}"#,
            r#"{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}"#,
            r#"{"type":"message_stop"}"#,
        ] {
            adapter.parse_event(d, &mut acc).unwrap();
        }
        assert_eq!(acc.usage, (12, 5));
    }

    #[test]
    fn usage_from_message_delta_zai_gateway() {
        // Z.AI 兼容网关：message_start usage 全 0，真实用量（含 input_tokens）随 message_delta 到达
        let adapter = AnthropicAdapter;
        let mut acc = StreamAcc::default();
        for d in &[
            r#"{"type":"message_start","message":{"usage":{"input_tokens":0,"output_tokens":0}}}"#,
            r#"{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}"#,
            r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"好"}}"#,
            r#"{"type":"content_block_stop","index":0}"#,
            r#"{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"input_tokens":13,"output_tokens":59}}"#,
            r#"{"type":"message_stop"}"#,
        ] {
            adapter.parse_event(d, &mut acc).unwrap();
        }
        assert_eq!(acc.usage, (13, 59));
    }

    /// chat_stream wire 断言：x-opencode-session（OpenCode Go 网关必需）+ 双认证头。
    /// 本地 HTTP mock 只需 200 应答（chat_stream 返回流即成功，无需 SSE 数据）。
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

        let adapter = AnthropicAdapter;
        let ctx = crate::providers::ProviderCtx {
            instance_id: "opencode-go".into(),
            base_url: format!("http://{addr}"),
            credential: Some("sk-x".into()),
            auth_style: None,
            cache_mode: None,
        };
        let req = ChatRequest {
            stream_id: "stream-1".into(),
            model: "opencode-go/kimi-k2.7-code".into(),
            system: Some("sys".into()),
            messages: vec![],
            tools: vec![],
            params: ChatParams::default(),
            caller: "#water-agent".into(),
            session_ref: Some("water-sess-42".into()), // agent 侧透传的 water 会话 ID
            kind: ChatKind::Main,
            extra: serde_json::Map::new(),
        };
        adapter.chat_stream(&ctx, &req).await.unwrap();

        let wire = captured.lock().unwrap().clone();
        assert!(wire.starts_with("POST /v1/messages "), "unexpected request line: {wire}");
        assert!(wire.contains("x-opencode-session: water-sess-42"), "missing session header: {wire}");
        assert!(wire.contains("x-api-key: sk-x"));
        assert!(wire.to_lowercase().contains("authorization: bearer sk-x"));
    }

    #[tokio::test]
    async fn chat_stream_session_header_falls_back_to_stream_id() {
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

        let adapter = AnthropicAdapter;
        let ctx = crate::providers::ProviderCtx {
            instance_id: "x".into(),
            base_url: format!("http://{addr}"),
            credential: Some("sk-x".into()),
            auth_style: None,
            cache_mode: None,
        };
        let req = ChatRequest {
            stream_id: "stream-fallback".into(),
            model: "m".into(),
            system: None,
            messages: vec![],
            tools: vec![],
            params: ChatParams::default(),
            caller: "#water-agent".into(),
            session_ref: None, // 缺省回落 stream_id
            kind: ChatKind::Main,
            extra: serde_json::Map::new(),
        };
        adapter.chat_stream(&ctx, &req).await.unwrap();
        let wire = captured.lock().unwrap().clone();
        assert!(wire.contains("x-opencode-session: stream-fallback"), "fallback header missing: {wire}");
    }

    /// 401 认证风格降级链：双发 →（401）→ 纯 Bearer →（401）→ 纯 x-api-key。
    /// 真机依据：OpenCode 必须 x-api-key、火山 x-api-key 有害必须纯 Bearer、
    /// 官方/GLM 两者皆可——静态组合无解，401 逐级换风格重试。
    #[tokio::test]
    async fn chat_stream_auth_style_fallback_on_401() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::sync::{Arc, Mutex};

        // mock：前两次回 401，第三次 200；逐次捕获请求
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let captured: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let cap = captured.clone();
        std::thread::spawn(move || {
            for round in 0..3 {
                if let Ok((mut stream, _)) = listener.accept() {
                    let mut buf = vec![0u8; 8192];
                    if let Ok(n) = stream.read(&mut buf) {
                        cap.lock().unwrap().push(String::from_utf8_lossy(&buf[..n]).into_owned());
                    }
                    let status = if round < 2 { "HTTP/1.1 401 Unauthorized" } else { "HTTP/1.1 200 OK" };
                    let _ = stream.write_all(format!(
                        "{status}\r\ncontent-type: text/event-stream\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                    ).as_bytes());
                }
            }
        });

        let adapter = AnthropicAdapter;
        let ctx = crate::providers::ProviderCtx {
            instance_id: "ark".into(),
            base_url: format!("http://{addr}"),
            credential: Some("sk-x".into()),
            auth_style: None,
            cache_mode: None,
        };
        let req = ChatRequest {
            stream_id: "s1".into(), model: "m".into(), system: None,
            messages: vec![], tools: vec![], params: ChatParams::default(),
            caller: "#water-agent".into(), session_ref: None, kind: ChatKind::Main,
            extra: serde_json::Map::new(),
        };
        adapter.chat_stream(&ctx, &req).await.unwrap(); // 三次尝试后 200

        let reqs = captured.lock().unwrap().clone();
        assert_eq!(reqs.len(), 3, "expected 3 auth attempts");
        assert!(reqs[0].contains("x-api-key: sk-x") && reqs[0].to_lowercase().contains("authorization: bearer sk-x"),
            "1st attempt must be dual: {}", reqs[0]);
        assert!(!reqs[1].contains("x-api-key") && reqs[1].to_lowercase().contains("authorization: bearer sk-x"),
            "2nd attempt must be bearer-only: {}", reqs[1]);
        assert!(reqs[2].contains("x-api-key: sk-x") && !reqs[2].to_lowercase().contains("authorization:"),
            "3rd attempt must be x-api-key-only: {}", reqs[2]);
    }
    /// 显式配置锁定风格：401 不降级（快速失败可诊断），只发指定头。
    /// 真机依据：OpenCode 配 x-api-key / 火山配 bearer，首请求即命中。
    #[tokio::test]
    async fn chat_stream_locked_auth_style_no_fallback() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::sync::{Arc, Mutex};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let captured: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let cap = captured.clone();
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buf = vec![0u8; 8192];
                if let Ok(n) = stream.read(&mut buf) {
                    cap.lock().unwrap().push(String::from_utf8_lossy(&buf[..n]).into_owned());
                }
                let _ = stream.write_all(b"HTTP/1.1 401 Unauthorized
content-length: 0
connection: close

");
            }
        });

        let adapter = AnthropicAdapter;
        let ctx = crate::providers::ProviderCtx {
            instance_id: "ark".into(),
            base_url: format!("http://{addr}"),
            credential: Some("sk-x".into()),
            auth_style: Some("bearer".into()), // 火山场景：锁定纯 Bearer
            cache_mode: None,
        };
        let req = ChatRequest {
            stream_id: "s1".into(), model: "m".into(), system: None,
            messages: vec![], tools: vec![], params: ChatParams::default(),
            caller: "#water-agent".into(), session_ref: None, kind: ChatKind::Main,
            extra: serde_json::Map::new(),
        };
        match adapter.chat_stream(&ctx, &req).await {
            Err(e @ LlmError::InvalidCredential(_)) => { let _ = e; } // 锁定 401 快速失败
            other => panic!("locked 401 must fail fast, got: {:?}", other.map(|_| "stream")),
        }
    }

    /// 5xx 错误须附模型/实例上下文与换模型建议（OpenCode 对部分模型恒 500 的真机案例）。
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
                let _ = stream.write_all(b"HTTP/1.1 500 Internal Server Error\r\ncontent-type: application/json\r\ncontent-length: 72\r\nconnection: close\r\n\r\n{\"type\":\"error\",\"error\":{\"type\":\"error\",\"message\":\"Internal server error\"}}");
            }
        });

        let adapter = AnthropicAdapter;
        let ctx = crate::providers::ProviderCtx {
            instance_id: "opencode-go".into(),
            base_url: format!("http://{addr}"),
            credential: Some("sk-x".into()),
            auth_style: Some("x-api-key".into()),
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
