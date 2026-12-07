// ── 消息派发（Task 1 最小版：仅 initialize/health/ping；后续任务扩展 llm/*）──

use std::sync::Arc;

use melon_rpc::IncomingRequest;
use serde_json::{json, Value};

use crate::State;

/// 入站请求的处理与回执：处理完恰好回一次。终态恰好一次由核心记账（规范 RE-2），
/// 回复带显式 Mode: final（RE-3）。
pub async fn serve(ctx: IncomingRequest, state: Arc<State>) {
    let source = ctx.source().map(str::to_string);
    let result = handle_request(ctx.method(), ctx.params().clone(), source, &state).await;
    let sent = match result {
        Ok(v) => ctx.respond(v).await,
        Err(e) => ctx.respond_error(e.code(), e.to_string(), None).await,
    };
    if let Err(e) = sent {
        tracing::debug!(route = ctx.route_id(), error = %e, "reply not sent");
    }
}

/// 插件间通知分流（由 main 读循环派发）
pub fn handle_notification(method: &str, state: &Arc<State>) {
    match method {
        // init 锚点：自身 endpoint 已注册 + dependencies=["#core-config"] 拓扑保证其先启动
        "initialized" => {
            tracing::info!("#water-llm initialized");
            state.init_notify.notify_one();
        }
        other => tracing::debug!("unhandled notification: {}", other),
    }
}

async fn handle_request(
    method: &str,
    params: Value,
    source: Option<String>,
    state: &Arc<State>,
) -> Result<Value, crate::model::LlmError> {
    match method {
        "initialize" => Ok(json!({
            "name": "Water LLM Service",
            "version": env!("CARGO_PKG_VERSION"),
            "capabilities": { "methods": [
                "llm/chat", "llm/chatCancel", "llm/chatStatus", "llm/countTokens",
                "llm/listProviders", "llm/provider/add", "llm/provider/update", "llm/provider/remove",
                "llm/listModels", "llm/model/info", "llm/models/fetch", "llm/presets/list",
                "llm/credential/set", "llm/credential/delete", "llm/credential/test",
                "llm/usage", "llm/config/get", "llm/config/set"
            ]}
        })),
        "health/ping" => Ok(json!({ "status": "ok" })),
        "llm/chat" => {
            let _ = state.wait_loaded(std::time::Duration::from_secs(3)).await;
            let mut req: crate::model::ChatRequest = serde_json::from_value(params)?;
            // caller 以帧 Source 为权威（防伪造 usage 维度）
            req.caller = source.clone().unwrap_or_else(|| req.caller.clone());
            if req.stream_id.is_empty() {
                req.stream_id = uuid::Uuid::new_v4().to_string();
            }
            if state.streams.get(&req.stream_id).is_some() {
                return Err(crate::model::LlmError::Internal(format!("streamId conflict: {}", req.stream_id)));
            }
            // 解析实例 + adapter（vision 位随实例模型条目，D2）
            let (inst_id, _model, vision) = state.pool.resolve_model(&req.model)?;
            // vision 门（设计 未公开的设计文档 §2.2 D2）：请求含图片块（Image 或
            // ToolResult.images 非空）而模型条目未声明 vision → -32086 显式拒绝，
            // 禁止静默丢弃；调用方（water-agent D12）据此转述降级或剥图重试
            if !vision && crate::providers::images::request_has_images(&req) {
                return Err(crate::model::LlmError::CapabilityUnsupported(format!(
                    "model '{}' does not declare vision (set vision=true in its provider model entry); request contains image blocks",
                    req.model)));
            }
            let (adapter, ctx) = {
                let inst = state.pool.get(&inst_id)
                    .ok_or_else(|| crate::model::LlmError::ProviderNotConfigured(inst_id.clone()))?;
                let adapter = state.pool.adapter(&inst.protocol)
                    .ok_or_else(|| crate::model::LlmError::Internal(format!("no adapter: {}", inst.protocol)))?;
                let credential = state.creds.get(state, &inst.id).await;
                if credential.is_none() && inst.protocol != "openai" && inst.protocol != "openai-responses" {
                    // openai 两族兼容本地端点可无凭证；anthropic 必须
                    return Err(crate::model::LlmError::ProviderNotConfigured(inst.id.clone()));
                }
                (adapter, crate::providers::ProviderCtx {
                    instance_id: inst.id.clone(),
                    base_url: inst.base_url.clone(),
                    credential,
                    auth_style: inst.auth_style.clone(),
                    cache_mode: inst.cache_mode.clone(),
                })
            };
            let stream_id = req.stream_id.clone();
            let timeouts = state.config.lock().await.timeouts();
            crate::streams::start_stream(
                state.tx.clone(), state.streams.clone(), state.usage.clone(),
                adapter, ctx, req, timeouts,
            ).await;
            Ok(json!({ "streamId": stream_id, "accepted": true }))
        }
        "llm/chatCancel" => {
            let stream_id = params["streamId"].as_str().unwrap_or("");
            let ok = state.streams.cancel(stream_id);
            Ok(json!({ "ok": ok }))
        }
        "llm/chatStatus" => {
            let stream_id = params["streamId"].as_str().unwrap_or("");
            match state.streams.get(stream_id) {
                Some(e) => Ok(json!({
                    "state": e.state, "lastSeq": e.last_seq,
                })),
                None => Ok(json!({ "state": "unknown", "lastSeq": 0 })),
            }
        }
        "llm/usage" => {
            let group_by = params["groupBy"].as_str().unwrap_or("model");
            let since = params["since"].as_i64();
            let rows = state.usage.query(group_by, since);
            Ok(json!({ "rows": rows.iter().map(|r| r.to_json()).collect::<Vec<_>>() }))
        }
        "llm/listProviders" => {
            let _ = state.wait_loaded(std::time::Duration::from_secs(3)).await;
            let mut list: Vec<Value> = Vec::new();
            for i in state.pool.list() {
                let configured = state.creds.get(state, &i.id).await.is_some()
                    || ((i.protocol == "openai" || i.protocol == "openai-responses") && i.base_url.contains("localhost"));
                list.push(json!({
                    "id": i.id, "protocol": i.protocol, "baseUrl": i.base_url,
                    "displayName": i.id, "configured": configured,
                    "defaultModel": i.default_model,
                    // 完整 models 表随 wire 下发：编辑对话框预填全量，保存不再截断为
                    // [defaultModel]（此前 wire 缺该字段的已知缺口，真机 2026-09-14 踩中）
                    "models": i.models,
                    "authStyle": i.auth_style,
                    "cacheMode": i.cache_mode,
                    "modelLimits": i.model_limits,
                }));
            }
            Ok(json!(list))
        }
        "llm/provider/add" | "llm/provider/update" => {
            let c: crate::instances::CustomProvider = serde_json::from_value(params)?;
            state.pool.upsert_custom(state, c).await?;
            Ok(json!({ "ok": true }))
        }
        "llm/provider/remove" => {
            let id = params["id"].as_str().unwrap_or("");
            state.pool.remove(state, id).await?;
            Ok(json!({ "ok": true }))
        }
        "llm/listModels" => {
            let _ = state.wait_loaded(std::time::Duration::from_secs(3)).await;
            let p: Value = params.clone();
            let provider_filter = p["providerId"].as_str().map(String::from);
            let mut out: Vec<Value> = Vec::new();
            for inst in state.pool.list() {
                if let Some(f) = &provider_filter { if &inst.id != f { continue; } }
                // 只返回静态登记表：与 resolve_model 的前缀校验闭环（所见即所选，所选即可用）。
                // 不做动态合并——provider /models 全量里未登记的模型会被 resolve_model 拒绝
                // （ModelNotFound），且串行真实网络请求会让本接口在 provider 不通时长时间无响应。
                // 动态发现在配置页「获取模型列表」（llm/models/fetch）与连通性测试（llm/credential/test）。
                for id in inst.models {
                    let lim = inst.model_limits.get(&id).copied().unwrap_or_default();
                    out.push(json!({
                        "id": id, "provider": inst.id, "displayName": id,
                        "contextWindow": lim.context_window, "maxOutputTokens": lim.max_output_tokens,
                        // vision 声明位（D2）：caps 展示由此接线（per-model，取代旧 per-provider 占位）
                        "vision": lim.vision,
                    }));
                }
            }
            Ok(json!(out))
        }
        // 单模型限额解析（agent 每 turn 调用）：model 路由与 llm/chat 同规则
        // （"provider/model" 精确 / 裸名唯一匹配）；未配限额返回 null 字段，
        // 调用方回落自身全局配置（agent-config contextWindow / adapter 兜底 maxTokens）。
        // vision（D2）：模型视觉能力声明位——water-agent 转述降级环（D12）据此预判。
        "llm/model/info" => {
            let _ = state.wait_loaded(std::time::Duration::from_secs(3)).await;
            let model = params["model"].as_str().unwrap_or_default().to_string();
            let (inst_id, model_id, vision) = state.pool.resolve_model(&model)?;
            let lim = state.pool.get(&inst_id)
                .and_then(|i| i.model_limits.get(&model_id).copied())
                .unwrap_or_default();
            Ok(json!({
                "provider": inst_id, "model": model_id,
                "contextWindow": lim.context_window, "maxOutputTokens": lim.max_output_tokens,
                "vision": vision,
            }))
        }
        // 草稿态拉取模型列表（provider 未保存也可用）：配置页"获取模型列表"按钮直达。
        // 凭证解析：表单草稿 apiKey 优先，缺省回退已存实例凭证（编辑态未改密钥场景）。
        "llm/models/fetch" => {
            let _ = state.wait_loaded(std::time::Duration::from_secs(3)).await;
            let protocol = params["protocol"].as_str().unwrap_or_default().to_string();
            let base_url = params["baseUrl"].as_str().unwrap_or_default().trim().trim_end_matches('/').to_string();
            let provider_id = params["providerId"].as_str().map(String::from);
            let api_key = params["apiKey"].as_str()
                .map(String::from)
                .filter(|k| !k.trim().is_empty());
            let adapter = state.pool.adapter(&protocol)
                .ok_or_else(|| crate::model::LlmError::Internal(format!("unknown protocol: {protocol}")))?;
            if !base_url.starts_with("http://") && !base_url.starts_with("https://") {
                return Err(crate::model::LlmError::Internal("baseUrl must start with http:// or https://".into()));
            }
            let credential = match api_key {
                Some(k) => Some(k),
                None => match provider_id.as_deref() {
                    Some(pid) => state.creds.get(state, pid).await,
                    None => None,
                },
            };
            let draft_auth_style = params["authStyle"].as_str().map(String::from)
                .filter(|s| s != "auto");
            let instance_auth_style = provider_id.as_deref()
                .and_then(|pid| state.pool.get(pid))
                .and_then(|inst| inst.auth_style.clone());
            let ctx = crate::providers::ProviderCtx {
                instance_id: provider_id.unwrap_or_else(|| "draft".into()),
                base_url,
                credential,
                // 草稿表单显式指定优先；编辑态未指定回退已存实例配置
                auth_style: draft_auth_style.or(instance_auth_style),
                cache_mode: None,
            };
            let models = adapter.list_models(&ctx).await?;
            // 限额建议值（OpenRouter 型接口带 context_length 等；标准接口为空数组）：
            // 配置页据此预填模型限额，用户可改；models 字段保持纯 id 数组（既有消费者兼容）
            let suggestions: Vec<Value> = models.iter()
                .filter(|m| m.context_window.is_some() || m.max_output_tokens.is_some())
                .map(|m| json!({
                    "id": m.id,
                    "contextWindow": m.context_window,
                    "maxOutputTokens": m.max_output_tokens,
                }))
                .collect();
            Ok(json!({
                "models": models.into_iter().map(|m| m.id).collect::<Vec<_>>(),
                "suggestions": suggestions,
            }))
        }
        // 供应商预设目录：#core-config llm/presets section 权威（可随时更新免发版），
        // 空数组/解析失败/RPC 失败回落内置种子。仅 UI 便利数据，不落实例表。
        "llm/presets/list" => {
            let _ = state.wait_loaded(std::time::Duration::from_secs(3)).await;
            let presets = crate::presets::load_presets(state).await;
            Ok(serde_json::to_value(presets)?)
        }
        "llm/credential/set" => {
            let id = params["providerId"].as_str().unwrap_or("");
            let key = params["apiKey"].as_str().unwrap_or("");
            state.creds.set(state, id, key).await?;
            Ok(json!({ "ok": true }))
        }
        "llm/credential/delete" => {
            let id = params["providerId"].as_str().unwrap_or("");
            state.creds.delete(state, id).await?;
            Ok(json!({ "ok": true }))
        }
        "llm/credential/test" => {
            let _ = state.wait_loaded(std::time::Duration::from_secs(3)).await;
            let id = params["providerId"].as_str().unwrap_or("");
            let inst = state.pool.get(id)
                .ok_or_else(|| crate::model::LlmError::ProviderNotConfigured(id.into()))?;
            let adapter = state.pool.adapter(&inst.protocol)
                .ok_or_else(|| crate::model::LlmError::Internal("no adapter".into()))?;
            let ctx = crate::providers::ProviderCtx {
                instance_id: inst.id.clone(), base_url: inst.base_url.clone(),
                credential: state.creds.get(state, &inst.id).await,
                auth_style: inst.auth_style.clone(),
                cache_mode: None,
            };
            let start = std::time::Instant::now();
            let models = adapter.list_models(&ctx).await?;
            Ok(json!({
                "ok": true, "latencyMs": start.elapsed().as_millis() as u64, "models": models.len(),
            }))
        }
        "llm/countTokens" => {
            let _ = state.wait_loaded(std::time::Duration::from_secs(3)).await;
            let model = params["model"].as_str().unwrap_or("");
            let messages: Vec<crate::model::Message> =
                serde_json::from_value(params["messages"].clone()).unwrap_or_default();
            let (inst_id, m, _) = state.pool.resolve_model(model)?;
            let tokens = {
                let inst = state.pool.get(&inst_id)
                    .ok_or_else(|| crate::model::LlmError::ProviderNotConfigured(inst_id.clone()))?;
                match state.pool.adapter(&inst.protocol) {
                    Some(adapter) => {
                        let ctx = crate::providers::ProviderCtx {
                            instance_id: inst.id.clone(), base_url: inst.base_url.clone(),
                            credential: state.creds.get(state, &inst.id).await,
                            auth_style: inst.auth_style.clone(),
                            cache_mode: None,
                        };
                        match adapter.count_tokens(&ctx, &m, &messages).await {
                            Ok(n) => n,
                            Err(_) => heuristic_tokens(&messages), // 不支持/失败 → 兜底
                        }
                    }
                    None => heuristic_tokens(&messages),
                }
            };
            Ok(json!({ "tokens": tokens }))
        }
        "llm/config/get" => {
            let _ = state.wait_loaded(std::time::Duration::from_secs(3)).await;
            let cfg = state.config.lock().await.clone();
            Ok(serde_json::to_value(cfg)?)
        }
        "llm/config/set" => {
            {
                let mut cfg = state.config.lock().await;
                if let Some(aux) = params.get("auxiliaryModel") {
                    cfg.auxiliary_model = aux.as_str().map(String::from);
                }
                if let Some(t) = params.get("timeouts") {
                    cfg.timeouts = serde_json::from_value(t.clone()).ok();
                }
            }
            // 锁内改好内存后投递 #core-config（guard 已随块结束释放，不跨 .await 持锁）
            crate::instances::persist_llm_config(state).await?;
            Ok(json!({ "ok": true }))
        }
        other => Err(crate::model::LlmError::Internal(format!("unknown method: {other}"))),
    }
}

/// chars/3 启发式兜底（不集成 tiktoken）
fn heuristic_tokens(messages: &[crate::model::Message]) -> u64 {
    let chars: usize = messages.iter().map(|m| {
        m.content.iter().map(|b| match b {
            crate::model::ContentBlock::Text { text } => text.len(),
            crate::model::ContentBlock::Thinking { thinking } => thinking.len(),
            crate::model::ContentBlock::ToolUse { input, .. } => input.to_string().len(),
            crate::model::ContentBlock::ToolResult { content, .. } => content.len(),
            // 图片按 Anthropic 口径保守估算（设计 未公开的设计文档 §2.4 同式），
            // 与 water-context budget.rs 一致——path 文本本身可忽略
            crate::model::ContentBlock::Image { image } =>
                (image.width as usize * image.height as usize).div_ceil(750),
        }).sum::<usize>()
    }).sum();
    (chars / 3) as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::{mock_state, MockCore};
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};

    /// 单次应答的本地 HTTP mock：捕获原始请求文本，回指定状态行 + JSON body
    fn spawn_http_mock(status_line: &str, body: &'static str) -> (String, Arc<Mutex<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(String::new()));
        let cap = captured.clone();
        let status = status_line.to_string();
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buf = vec![0u8; 8192];
                if let Ok(n) = stream.read(&mut buf) {
                    *cap.lock().unwrap() = String::from_utf8_lossy(&buf[..n]).into_owned();
                }
                let resp = format!(
                    "{status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes());
            }
        });
        (format!("http://{addr}"), captured)
    }

    /// mock_state 后手动置 loaded（等价 init 完成路径，避免 wait_loaded 空等 3s）
    fn test_state() -> (Arc<State>, Arc<MockCore>) {
        let dir = tempfile::tempdir().unwrap();
        let core = MockCore::new();
        let state = mock_state(dir.path().to_path_buf(), &core);
        state.loaded_tx.send(true).unwrap();
        (state, core)
    }

    #[tokio::test]
    async fn models_fetch_draft_apikey_wire() {
        let (state, _core) = test_state();
        let (base, captured) = spawn_http_mock(
            "HTTP/1.1 200 OK",
            r#"{"data":[{"id":"deepseek-chat"},{"id":"deepseek-reasoner"}]}"#,
        );
        let v = handle_request("llm/models/fetch", json!({
            "protocol": "openai", "baseUrl": base, "apiKey": "sk-draft"
        }), None, &state).await.unwrap();
        assert_eq!(v["models"], json!(["deepseek-chat", "deepseek-reasoner"]));
        let req = captured.lock().unwrap().clone();
        assert!(req.starts_with("GET /models "), "unexpected request line: {req}");
        assert!(req.to_lowercase().contains("authorization: bearer sk-draft"));
    }

    #[tokio::test]
    async fn models_fetch_anthropic_path_and_header() {
        let (state, _core) = test_state();
        let (base, captured) = spawn_http_mock(
            "HTTP/1.1 200 OK",
            r#"{"data":[{"id":"claude-sonnet-4-5","display_name":"Sonnet"}]}"#,
        );
        let v = handle_request("llm/models/fetch", json!({
            "protocol": "anthropic", "baseUrl": format!("{base}/"), "apiKey": "sk-ant"
        }), None, &state).await.unwrap();
        // 只投影 id；baseUrl 尾部斜杠被规整
        assert_eq!(v["models"], json!(["claude-sonnet-4-5"]));
        let req = captured.lock().unwrap().clone();
        assert!(req.starts_with("GET /v1/models "), "unexpected request line: {req}");
        // 双认证头：官方 x-api-key + 网关 Bearer（GLM/Kimi/火山方舟 Coding Plan 只认 Bearer）
        assert!(req.contains("x-api-key: sk-ant"));
        assert!(req.to_lowercase().contains("authorization: bearer sk-ant"));
        assert!(req.contains("anthropic-version:"));
    }

    #[tokio::test]
    async fn models_fetch_credential_fallback_to_stored() {
        let (state, _core) = test_state();
        state.creds.set(&state, "deepseek", "sk-stored").await.unwrap();
        let (base, captured) = spawn_http_mock(
            "HTTP/1.1 200 OK",
            r#"{"data":[{"id":"m1"}]}"#,
        );
        // 编辑态未填新密钥：providerId 回退已存凭证
        handle_request("llm/models/fetch", json!({
            "protocol": "openai", "baseUrl": base, "providerId": "deepseek"
        }), None, &state).await.unwrap();
        assert!(captured.lock().unwrap().to_lowercase().contains("authorization: bearer sk-stored"));
    }

    #[tokio::test]
    async fn models_fetch_rejects_unknown_protocol_and_bad_url() {
        let (state, _core) = test_state();
        let e = handle_request("llm/models/fetch", json!({
            "protocol": "gemini", "baseUrl": "https://x.example.com"
        }), None, &state).await.unwrap_err();
        assert!(e.to_string().contains("unknown protocol"));
        let code = crate::model::LlmError::Internal("x".into()).code();
        assert_eq!(e.code(), code);

        let e = handle_request("llm/models/fetch", json!({
            "protocol": "openai", "baseUrl": "ftp://x.example.com"
        }), None, &state).await.unwrap_err();
        assert!(e.to_string().contains("http"));
    }

    #[tokio::test]
    async fn models_fetch_maps_http_error() {
        let (state, _core) = test_state();
        let (base, _cap) = spawn_http_mock(
            "HTTP/1.1 401 Unauthorized",
            r#"{"error":{"message":"bad key"}}"#,
        );
        let e = handle_request("llm/models/fetch", json!({
            "protocol": "openai", "baseUrl": base, "apiKey": "sk-bad"
        }), None, &state).await.unwrap_err();
        assert_eq!(e.code(), crate::model::LlmError::InvalidCredential("".into()).code());
    }

    #[tokio::test]
    async fn list_models_static_only_and_filter() {
        // 回归：listModels 只出静态登记表——动态合并的模型会被 resolve_model 拒绝
        // （所见即所选，所选即可用），且本接口不发真实网络请求（provider 不通时拖死下拉）
        let (state, _core) = test_state();
        // baseUrl 指向捕获式 mock：若实现恢复动态合并，请求会被捕获、断言失败
        let (mock_base, captured) = spawn_http_mock(
            "HTTP/1.1 200 OK",
            r#"{"data":[{"id":"dynamic-extra-model"}]}"#,
        );
        state.pool.upsert_custom(&state, crate::instances::CustomProvider {
            id: "deepseek".into(), protocol: "openai".into(),
            base_url: mock_base,
            models: vec!["deepseek-chat".into(), "deepseek-reasoner".into()],
            default_model: Some("deepseek-chat".into()),
            auth_style: None,
            cache_mode: None,
            model_limits: [
                ("deepseek-chat".to_string(), crate::instances::ModelLimits {
                    context_window: Some(128_000), max_output_tokens: Some(8_192), vision: false }),
            ].into_iter().collect(),
        }).await.unwrap();

        let all = handle_request("llm/listModels", json!({}), None, &state).await.unwrap();
        assert_eq!(all, json!([
            { "id": "deepseek-chat", "provider": "deepseek", "displayName": "deepseek-chat",
              "contextWindow": 128_000, "maxOutputTokens": 8_192, "vision": false },
            { "id": "deepseek-reasoner", "provider": "deepseek", "displayName": "deepseek-reasoner",
              "contextWindow": null, "maxOutputTokens": null, "vision": false },
        ]));
        // 未发起任何网络请求（动态合并回归守卫）
        assert!(captured.lock().unwrap().is_empty(), "listModels must not hit provider endpoints");

        // providerId 过滤
        let one = handle_request("llm/listModels", json!({ "providerId": "deepseek" }), None, &state).await.unwrap();
        assert_eq!(one.as_array().unwrap().len(), 2);
        let none = handle_request("llm/listModels", json!({ "providerId": "ghost" }), None, &state).await.unwrap();
        assert_eq!(none, json!([]));

        // 与 resolve_model 闭环：listModels 列出的每个 "provider/model" 都能解析成功
        for m in all.as_array().unwrap() {
            let route = format!("{}/{}", m["provider"].as_str().unwrap(), m["id"].as_str().unwrap());
            assert!(state.pool.resolve_model(&route).is_ok(), "route not resolvable: {route}");
        }
    }

    #[tokio::test]
    async fn model_info_resolves_limits_and_nulls() {
        let (state, _core) = test_state();
        state.pool.upsert_custom(&state, crate::instances::CustomProvider {
            id: "deepseek".into(), protocol: "openai".into(),
            base_url: "https://api.deepseek.com".into(),
            models: vec!["deepseek-chat".into(), "deepseek-reasoner".into()],
            default_model: Some("deepseek-chat".into()),
            auth_style: None,
            cache_mode: None,
            model_limits: [
                ("deepseek-chat".to_string(), crate::instances::ModelLimits {
                    context_window: Some(128_000), max_output_tokens: Some(8_192), vision: false }),
            ].into_iter().collect(),
        }).await.unwrap();

        // "provider/model" 路由 + 已配限额原样返回
        let r = handle_request("llm/model/info", json!({ "model": "deepseek/deepseek-chat" }), None, &state).await.unwrap();
        assert_eq!(r, json!({
            "provider": "deepseek", "model": "deepseek-chat",
            "contextWindow": 128_000, "maxOutputTokens": 8_192, "vision": false,
        }));
        // 裸名唯一匹配 + 未配限额 → null 字段（调用方回落全局配置）
        let r = handle_request("llm/model/info", json!({ "model": "deepseek-reasoner" }), None, &state).await.unwrap();
        assert_eq!(r["model"], "deepseek-reasoner");
        assert!(r["contextWindow"].is_null() && r["maxOutputTokens"].is_null());
        assert_eq!(r["vision"], false, "vision 位透出（D2，agent 转述降级环依赖）");
        // 未知模型 → ModelNotFound（-32081，与 llm/chat 路由失败同语义）
        let e = handle_request("llm/model/info", json!({ "model": "ghost" }), None, &state).await.unwrap_err();
        assert_eq!(e.code(), crate::model::LlmError::ModelNotFound("".into()).code());
    }

    /// vision 门（设计 未公开的设计文档 §6 ③）：实例模型条目未声明 vision +
    /// 请求含图（Image 块或 ToolResult.images）→ -32086 CapabilityUnsupported；
    /// 声明 vision=true 则放行。禁止静默丢图。
    #[tokio::test]
    async fn chat_vision_gate_rejects_images_without_declaration() {
        let (state, _core) = test_state();
        state.pool.upsert_custom(&state, crate::instances::CustomProvider {
            id: "glm".into(), protocol: "openai".into(),
            base_url: "http://127.0.0.1:9".into(),
            models: vec!["glm-5.3".into(), "glm-5.3-flash".into()],
            default_model: Some("glm-5.3".into()),
            auth_style: None,
            cache_mode: None,
            model_limits: [
                ("glm-5.3-flash".to_string(), crate::instances::ModelLimits {
                    vision: true, ..Default::default() }),
            ].into_iter().collect(),
        }).await.unwrap();

        let img_msg = |block: serde_json::Value| json!({
            "streamId": "s1", "model": "glm/glm-5.3", "caller": "#water-agent",
            "messages": [{ "role": "user", "content": [block] }],
        });
        // user 附图（Image 块）→ -32086
        let e = handle_request("llm/chat", img_msg(json!({
            "type": "image",
            "image": {"path": "E:\\x.png", "mediaType": "image/png", "width": 1, "height": 1}
        })), None, &state).await.unwrap_err();
        assert_eq!(e.code(), crate::model::LlmError::CapabilityUnsupported("".into()).code()); // -32086
        assert!(e.to_string().contains("vision"), "actionable message: {e}");

        // ToolResult.images 非空同样拦
        let e = handle_request("llm/chat", img_msg(json!({
            "type": "toolResult", "toolUseId": "t1", "content": "ok",
            "images": [{"path": "E:\\x.png", "mediaType": "image/png", "width": 1, "height": 1}]
        })), None, &state).await.unwrap_err();
        assert_eq!(e.code(), -32086);

        // 纯文本请求不受门影响（同一未声明模型）
        let v = handle_request("llm/chat", json!({
            "streamId": "s2", "model": "glm/glm-5.3", "caller": "#water-agent",
            "messages": [{ "role": "user", "content": [{"type": "text", "text": "hi"}] }],
        }), None, &state).await.unwrap();
        assert_eq!(v["accepted"], true);

        // 声明 vision=true 的模型（glm-5.3-flash）：含图放行
        let mut ok_req = img_msg(json!({
            "type": "image",
            "image": {"path": "E:\\missing.png", "mediaType": "image/png", "width": 1, "height": 1}
        }));
        ok_req["model"] = json!("glm/glm-5.3-flash");
        let v = handle_request("llm/chat", ok_req, None, &state).await.unwrap();
        assert_eq!(v["accepted"], true);
    }
}
