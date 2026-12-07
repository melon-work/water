// ── D12 砖死防线：模型级 vision 预判 + 视觉转述降级 + 占位剥离 + 恢复环 ──
// （设计 未公开的设计文档 §2.3 / §6 ⑧）。非 vision 模型 + 账本含图的会话必须
// 经转述/占位存活——禁止引入砖死路径。三条规则：
//   ① 降级只改本轮发出去的 messages，账本保持原始 images（后续换 vision
//      模型的 turn 仍可用原图）；
//   ② 每 turn 的 vision 预判结果与图片转述文本缓存（同一 turn 内不重复 RPC）
//      ——vision 位随 model_limits::resolve 的同一次 llm/model/info 解析；
//   ③ 剥离是响亮降级：占位替换必发一次性用户通知（每会话同类只发一次，去重），
//      不违反"禁止静默丢弃"。
// 转述机制取型：直连 stateless llm/chat 单轮调用（kind=Compact，不落主账本、
// 单轮、换模型——water-context 摘要压缩 llm_client 同款先例），不派子代理：
// 子代理模型槽缺省继承主会话模型（非 vision），且 spawn 全 loop/建子会话/
// 信号量对单图转述过重；语义与设计"visibility=internal 单轮子代理"等价。

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{json, Value};

use crate::protocol::{
    ChatKind, ChatParams, ChatRequest, ContentBlock, ImageRef, LlmStreamEvent, Message, Role,
    SessionMeta,
};
use crate::State;

/// 占位文本（设计 §2.3 原文）：转述失败/无可用视觉模型时的图片替换
pub const STRIP_PLACEHOLDER: &str = "[图片已剥离：当前模型不支持视觉]";
/// 转述回填前缀：ToolResult.images → 描述文本追加进该 ToolResult.content
pub const TOOLRESULT_TRANSCRIPT_PREFIX: &str = "[截图转述: ";
/// 转述回填前缀：独立 Image 块 → 替换为 Text 块
pub const IMAGE_TRANSCRIPT_PREFIX: &str = "[图片转述: ";

/// 转述单轮提示词（描述将替代原图供无视觉能力的模型继续工作）
const TRANSCRIBE_PROMPT: &str = "请详细转述这张截图：包含哪些界面元素与布局、可读文本尽量逐字摘录、显著状态（高亮/报错/弹窗等）。你的描述将替代原图，供不具备视觉能力的模型继续工作，请只输出描述本身。";
/// 转述流收集超时（单图描述应远快于主 loop 采样）
const TRANSCRIBE_TIMEOUT_SECS: u64 = 60;

// ── 纯函数（单测覆盖）──

/// 上下文是否含图（Image 块或非空 ToolResult.images）——与 #water-llm
/// providers/images::request_has_images 的判据保持同一语义
pub fn messages_have_images(messages: &[Message]) -> bool {
    messages.iter().any(|m| m.content.iter().any(|b| match b {
        ContentBlock::Image { .. } => true,
        ContentBlock::ToolResult { images, .. } => !images.is_empty(),
        _ => false,
    }))
}

/// D12 预判决策：需要降级 = 上下文含图 且 模型 vision 位已解析为 false。
/// vision=None（model/info 失败/字段缺失=未知）不降级——放行后由
/// -32086 恢复环兜底（预判未知不误伤，§6 ⑤ seam 反向保障）
pub fn degradation_needed(messages: &[Message], vision: Option<bool>) -> bool {
    messages_have_images(messages) && vision == Some(false)
}

/// ack 错误串是否 -32086 CapabilityUnsupported（llm/chat 打回形 "-32086: ..."；
/// 请求含图而模型条目未声明 vision 时 water-llm 入口显式拒绝）
pub fn is_vision_unsupported(err: &str) -> bool {
    err.starts_with("-32086")
}

/// llm/listModels 应答 → 首个 vision:true 条目的 "provider/id" 全名
///（裸名跨实例歧义会 ModelNotFound，设计 L3——统一拼全名）
pub fn pick_vision_model(v: &Value) -> Option<String> {
    v.as_array().and_then(|arr| arr.iter().filter_map(|m| {
        if m["vision"].as_bool() != Some(true) {
            return None;
        }
        let id = m["id"].as_str()?;
        Some(match m["provider"].as_str() {
            Some(p) if !p.is_empty() => format!("{p}/{id}"),
            _ => id.to_string(),
        })
    }).next())
}

/// 图片降级投影（纯函数）：只改本轮发出的 messages 形状——
/// ToolResult.images → 每图一行文本追加进 content（有转述用转述，无转述用
/// 占位），images 清空；独立 Image 块 → 替换为 Text 块。其余块原样保留。
/// 返回 (投影后 messages, 剥离张数, 转述命中张数)。
pub fn project_messages_text_only(
    messages: &[Message],
    transcripts: &HashMap<String, String>,
) -> (Vec<Message>, usize, usize) {
    let mut stripped = 0usize;
    let mut transcribed = 0usize;
    let out = messages.iter().map(|m| {
        let content = m.content.iter().map(|b| match b {
            ContentBlock::ToolResult { tool_use_id, content, images, is_error, metadata } => {
                if images.is_empty() {
                    return b.clone();
                }
                let mut c = content.clone();
                for img in images {
                    match transcripts.get(&img.path) {
                        Some(t) => {
                            c.push_str(&format!("\n{TOOLRESULT_TRANSCRIPT_PREFIX}{t}]"));
                            transcribed += 1;
                        }
                        None => {
                            c.push_str(&format!("\n{STRIP_PLACEHOLDER}"));
                            stripped += 1;
                        }
                    }
                }
                ContentBlock::ToolResult {
                    tool_use_id: tool_use_id.clone(),
                    content: c,
                    images: Vec::new(),
                    is_error: *is_error,
                    metadata: metadata.clone(),
                }
            }
            ContentBlock::Image { image } => match transcripts.get(&image.path) {
                Some(t) => {
                    transcribed += 1;
                    ContentBlock::Text { text: format!("{IMAGE_TRANSCRIPT_PREFIX}{t}]") }
                }
                None => {
                    stripped += 1;
                    ContentBlock::Text { text: STRIP_PLACEHOLDER.into() }
                }
            },
            other => other.clone(),
        }).collect();
        Message { role: m.role, content }
    }).collect();
    (out, stripped, transcribed)
}

// ── turn 级缓存 ──

/// D12 turn 级缓存：视觉模型解析结果 + 图片转述文本（同一 turn 内不重复 RPC；
/// 每 turn 开始时随 loop body 新建）
#[derive(Default)]
pub struct VisionTurnCtx {
    /// 视觉模型解析缓存：None=本 turn 未解析过；Some(None)=已确认无可用视觉模型
    vision_model: Option<Option<String>>,
    /// 图片 path → 转述文本（同 turn 内多轮重建 context 后命中即免 RPC）
    pub transcripts: HashMap<String, String>,
}

impl VisionTurnCtx {
    /// 解析可用视觉模型（选择序，turn 内缓存）：
    /// ① 辅助模型槽（agent-config.json subagentModel——族内辅助模型槽配置位：
    ///    water-context 摘要压缩复用主会话模型无独立槽位，subagentModel 是
    ///    agent 侧可直读的辅助模型先例）经 llm/model/info 声明 vision；
    /// ② llm/listModels 任一 vision:true 条目；③ 无 → None（占位路径）。
    async fn resolve_vision_model(&mut self, state: &Arc<State>) -> Option<String> {
        if let Some(cached) = &self.vision_model {
            return cached.clone();
        }
        let found = if let Some(slot) = state.aux_model_slot() {
            match query_vision(state, &slot).await {
                Some(true) => Some(slot),
                _ => list_vision_model(state).await, // 槽未声明/查询失败 → 扫登记表
            }
        } else {
            list_vision_model(state).await
        };
        self.vision_model = Some(found.clone());
        found
    }
}

async fn query_vision(state: &Arc<State>, model: &str) -> Option<bool> {
    crate::rpc::call_plugin_rpc(state, "#water-llm", "llm/model/info",
        json!({ "model": model }), 10).await.ok()
        .and_then(|v| v["vision"].as_bool())
}

async fn list_vision_model(state: &Arc<State>) -> Option<String> {
    crate::rpc::call_plugin_rpc(state, "#water-llm", "llm/listModels",
        json!({}), 10).await.ok()
        .and_then(|v| pick_vision_model(&v))
}

// ── 编排（loop body 钩子位消费）──

/// D12 预判 + 降级编排（agent_loop：messages 终值 → ChatRequest 构造前）：
/// vision 模型含图原样放行（§6 ⑤ seam）/预判未知放行（-32086 兜底兜住）；
/// 预判无视觉能力 → 视觉转述（逐图，turn 缓存）→ 失败/无视觉模型 → 占位剥离
/// + 一次性响亮通知。只改返回值（本轮发出 messages），账本不动。
pub async fn adapt_for_vision(
    state: &Arc<State>,
    session: &SessionMeta,
    turn_id: &str,
    messages: Vec<Message>,
    vision_bit: Option<bool>,
    ctx: &mut VisionTurnCtx,
) -> Vec<Message> {
    if !degradation_needed(&messages, vision_bit) {
        return messages; // vision 模型 / 预判未知 / 上下文无图——原样发出
    }
    let vision_model = ctx.resolve_vision_model(state).await;
    if let Some(vm) = vision_model {
        // 逐图转述（按消息序收集去重后的图片引用；path 命中 turn 缓存免 RPC。
        // 首个失败即短路——视觉模型不可用时余图直接占位，不再逐张撞墙）
        for img in collect_images(&messages) {
            if ctx.transcripts.contains_key(&img.path) {
                continue;
            }
            match transcribe_image(state, session, &vm, &img).await {
                Ok(t) => {
                    tracing::info!("#water-agent: 图片转述成功（{} → {} 字符）", img.path, t.chars().count());
                    ctx.transcripts.insert(img.path.clone(), t);
                }
                Err(e) => {
                    tracing::warn!("#water-agent: 图片转述失败（{}）: {e}——降级占位剥离", img.path);
                    break;
                }
            }
        }
    }
    // 投影：有转述用转述，无转述占位；占位发生 → 响亮一次性通知
    let transcripts = ctx.transcripts.clone();
    let (out, stripped, transcribed) = project_messages_text_only(&messages, &transcripts);
    if stripped > 0 {
        tracing::warn!("#water-agent: 本轮剥图 {stripped} 张（转述命中 {transcribed} 张）——当前模型 {} 无视觉能力",
            session.model);
        emit_strip_notice_once(state, session, turn_id, stripped).await;
    }
    out
}

/// 消息序收集图片引用（path 去重——同一截图多次出现在不同块只转述一次）
fn collect_images(messages: &[Message]) -> Vec<ImageRef> {
    let mut seen: Vec<String> = Vec::new();
    let mut out: Vec<ImageRef> = Vec::new();
    for m in messages {
        for b in &m.content {
            let imgs: &[ImageRef] = match b {
                ContentBlock::Image { image } => std::slice::from_ref(image),
                ContentBlock::ToolResult { images, .. } => images,
                _ => &[],
            };
            for img in imgs {
                if !seen.contains(&img.path) {
                    seen.push(img.path.clone());
                    out.push(img.clone());
                }
            }
        }
    }
    out
}

/// llm/chat 发送 + -32086 恢复环（设计 §2.3 兜底）：预判遗漏（model/info 失败/
/// 配置竞态改模型）时 llm/chat 打回 CapabilityUnsupported 且请求含图 → 剥图
/// 重试一次（chat_req 原地改写；重试请求必须已无图片）。流通道不动——首次
/// ack 错误后 stream 表项仍在，重试沿用同一 streamId。
pub async fn chat_with_vision_fallback(
    state: &Arc<State>,
    session: &SessionMeta,
    turn_id: &str,
    chat_req: &mut ChatRequest,
) -> Result<Value, String> {
    let ack = crate::rpc::call_plugin_rpc(state, "#water-llm", "llm/chat",
        serde_json::to_value(&chat_req).unwrap(), 15).await;
    if !matches!(&ack, Err(e) if is_vision_unsupported(e) && messages_have_images(&chat_req.messages)) {
        return ack;
    }
    let (stripped, n, _) = project_messages_text_only(&chat_req.messages, &HashMap::new());
    tracing::warn!("#water-agent: llm/chat -32086（模型未声明 vision），剥图 {n} 张重试一次（D12 兜底）");
    emit_strip_notice_once(state, session, turn_id, n).await;
    chat_req.messages = stripped;
    crate::rpc::call_plugin_rpc(state, "#water-llm", "llm/chat",
        serde_json::to_value(&chat_req).unwrap(), 15).await
}

// ── 转述单轮调用（stateless llm/chat，kind=Compact）──

/// 携图单轮请求视觉模型生成文字描述（不落主账本；water-context 摘要压缩
/// llm_client 同款收集模式：textDelta 累积、Final 权威、Error/超时为失败）
async fn transcribe_image(
    state: &Arc<State>,
    session: &SessionMeta,
    vision_model: &str,
    image: &ImageRef,
) -> Result<String, String> {
    let stream_id = uuid::Uuid::new_v4().to_string();
    let (stream_tx, mut stream_rx) = tokio::sync::mpsc::channel::<LlmStreamEvent>(64);
    state.llm_streams.insert(stream_id.clone(), stream_tx);
    let chat_req = ChatRequest {
        stream_id: stream_id.clone(),
        model: vision_model.to_string(),
        system: Some("你是视觉转述助手，负责把截图内容转写为准确的文字描述。".into()),
        messages: vec![Message {
            role: Role::User,
            content: vec![
                ContentBlock::Text { text: TRANSCRIBE_PROMPT.into() },
                ContentBlock::Image { image: image.clone() },
            ],
        }],
        tools: vec![],
        params: ChatParams { max_tokens: Some(2_000), ..Default::default() },
        caller: "#water-agent".into(),
        session_ref: Some(session.session_id.clone()),
        kind: ChatKind::Compact,
        extra: serde_json::Map::new(),
    };
    let ack = crate::rpc::call_plugin_rpc(state, "#water-llm", "llm/chat",
        serde_json::to_value(&chat_req).map_err(|e| e.to_string())?, 15).await;
    if let Err(e) = &ack {
        state.llm_streams.remove(&stream_id);
        return Err(format!("llm/chat(转述) 调用失败: {e}"));
    }

    // 收集至 Final/Error（60s 超时兜底——单图转述应远快于主 loop 采样）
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
                    // Final 权威：优先取 final message 的 text 块
                    if let Some(content) = message["content"].as_array() {
                        let texts: Vec<&str> = content.iter()
                            .filter(|b| b["type"].as_str() == Some("text"))
                            .filter_map(|b| b["text"].as_str())
                            .collect();
                        if !texts.is_empty() {
                            return Ok(texts.join(""));
                        }
                    }
                    return Ok(acc.clone());
                }
                LlmStreamEvent::Error { code, message, .. } => {
                    return Err(format!("llm 转述流错误 {code}: {message}"));
                }
            }
        }
        Err("llm 转述流意外结束".into())
    };
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(TRANSCRIBE_TIMEOUT_SECS), collect).await
        .map_err(|_| format!("llm 转述调用超时（{TRANSCRIBE_TIMEOUT_SECS}s）"))?;
    state.llm_streams.remove(&stream_id);
    // 空产出视为失败（空描述无信息量，等同转述失败走占位）
    match result {
        Ok(s) if !s.trim().is_empty() => Ok(s),
        Ok(_) => Err("转述产出为空".into()),
        Err(e) => Err(e),
    }
}

// ── 响亮一次性通知 ──

/// 占位剥离的一次性用户通知（设计 §2.3：剥离是响亮降级，不违反禁止静默丢弃；
/// 每会话同类只发一次——SessionHandle 去重位，会话生命周期内跨 turn 生效）。
/// B+ T2：经 #water-session 权威时间线登记（kind=notice，content.noticeKind=
/// imagesStripped——与 llmRetry 同形）；agent 不再经 workspace 定向通知直发。
pub async fn emit_strip_notice_once(state: &Arc<State>, session: &SessionMeta, turn_id: &str, count: usize) {
    let handle = state.sessions.entry(session.session_id.clone())
        .or_insert_with(|| Arc::new(crate::core::agent_loop::SessionHandle::new(session.posture)))
        .clone();
    if handle.vision_strip_notified.swap(true, std::sync::atomic::Ordering::SeqCst) {
        return; // 本会话已通知过——去重
    }
    let payload = json!({
        "status": "completed",
        "content": {
            "noticeKind": "imagesStripped",
            "model": session.model,
            "count": count,
            "reason": "当前模型不支持视觉，本轮图片已替换为占位文本；原始图片保留在会话记录中，切换视觉模型后仍可用",
        },
    });
    if let Err(e) = crate::timeline_client::completed(state, &session.session_id, Some(turn_id), "notice", payload).await {
        tracing::warn!("#water-agent: imagesStripped 时间线登记失败（不旁路）: {e}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dashmap::DashMap;
    use melon_protocol::Message as WireMessage;

    // ── 测试基建（沿 agent_loop dispatch 测试的 mock RPC 拦截风格：
    //    State 持 tx、测试持 rx 逐帧断言回执；llm 流经 llm_streams 表注入）──

    fn make_state(tag: &str) -> (Arc<State>, tokio::sync::mpsc::Receiver<melon_protocol::Frame>) {
        let (tx, rx) = tokio::sync::mpsc::channel(32);
        let dir = std::env::temp_dir().join(format!(
            "water-agent-vision-tests-{}-{}", std::process::id(), tag));
        std::fs::create_dir_all(&dir).unwrap();
        (Arc::new(State {
            session_dirs: DashMap::new(),
            agents: DashMap::new(),
            rpc: crate::rpc::new_rpc(tx.clone()),
            tx,
            llm_streams: DashMap::new(),
            tool_calls: DashMap::new(),
            pending_writes: DashMap::new(),
            builds: DashMap::new(),
            sessions: DashMap::new(),
            task_routes: DashMap::new(),
            task_cancels: DashMap::new(),
            turns: DashMap::new(),
            turns_by_call: DashMap::new(),
            todos: DashMap::new(),
            background_tasks: DashMap::new(),
            data_dir: dir,
        }), rx)
    }

    fn make_session(model: &str) -> SessionMeta {
        SessionMeta {
            session_id: "s1".into(), root_path: "D:/p".into(), additional_roots: Vec::new(), title: String::new(),
            posture: crate::protocol::Posture::Agent, model: model.into(),
            created_at: 0, last_active_at: 0, state: "active".into(),
            is_subagent: false, parent_id: None, agent_target: "#water-agent".into(),
        }
    }

    fn img(p: &str) -> ImageRef {
        ImageRef { path: p.into(), media_type: "image/png".into(), width: 800, height: 600 }
    }

    /// 含图消息组：user 附 Image 块 + user ToolResult 带 images（覆盖两种图片面）
    fn messages_with_images() -> Vec<Message> {
        vec![
            Message { role: Role::User, content: vec![ContentBlock::Text { text: "看这张图".into() }] },
            Message { role: Role::User, content: vec![ContentBlock::Image { image: img("C:\\shots\\a.png") }] },
            Message { role: Role::Assistant, content: vec![ContentBlock::ToolUse {
                id: "t1".into(), name: "computer_screenshot".into(), input: json!({}) }] },
            Message { role: Role::User, content: vec![ContentBlock::ToolResult {
                tool_use_id: "t1".into(), content: "截图完成".into(),
                images: vec![img("C:\\shots\\b.png")], is_error: false, metadata: Default::default() }] },
        ]
    }

    /// 等下一请求帧：断言 target/method，回 ack（结果由调用方决定），返回 params
    async fn expect_request(
        state: &Arc<State>,
        rx: &mut tokio::sync::mpsc::Receiver<melon_protocol::Frame>,
        target: &str,
        method: &str,
        result: Result<Value, String>,
    ) -> Value {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await.expect("等帧超时").expect("通道关闭");
        assert_eq!(frame.header.target.as_deref(), Some(target), "帧目标应为 {target}");
        let msg = WireMessage::from_bytes(&frame.body).unwrap();
        let WireMessage::Request(req) = msg else { panic!("应是 Request") };
        assert_eq!(req.method, method);
        let id = req.id.as_str().expect("id 应为字符串").to_string();
        assert!(state.rpc.reply_for_test(&id, result).await, "应有待回执的调用");
        req.params
    }

    /// 拦截 imagesStripped 一次性时间线登记（session/timeline start+complete 两笔
    /// RPC），断言 kind=notice + turnId，返回 complete 载荷 content
    async fn expect_strip_notice(
        state: &Arc<State>,
        rx: &mut tokio::sync::mpsc::Receiver<melon_protocol::Frame>,
    ) -> Value {
        let p = expect_request(state, rx, "#water-session", "session/timeline/start",
            Ok(json!({
                "sessionId":"s1","eventSeq":71,"turnId":"t1","kind":"notice",
                "phase":"started","revision":0,"payload":{},"ts":1,
            }))).await;
        assert_eq!(p["kind"], "notice");
        assert_eq!(p["turnId"], "t1");
        assert!(p.get("itemId").is_none());
        let p = expect_request(state, rx, "#water-session", "session/timeline/complete",
            Ok(json!({
                "sessionId":"s1","eventSeq":71,"turnId":"t1","kind":"notice",
                "phase":"completed","revision":1,"payload":{},"ts":1,
            }))).await;
        assert_eq!(p["eventSeq"], 71);
        assert_eq!(p["revision"], 1);
        p["payload"]["content"].clone()
    }

    /// 断言通道安静（无多余帧——降级路径不发多余 RPC/通知）
    async fn assert_quiet(rx: &mut tokio::sync::mpsc::Receiver<melon_protocol::Frame>) {
        match tokio::time::timeout(std::time::Duration::from_millis(150), rx.recv()).await {
            Err(_) => {}
            Ok(Some(f)) => panic!("不应再有帧: {:?}", String::from_utf8_lossy(&f.body)),
            Ok(None) => {}
        }
    }

    /// 通过 llm_streams 表向指定 streamId 推流事件（模拟 water-llm onFinal/onError）
    fn send_stream_event(state: &Arc<State>, stream_id: &str, ev: LlmStreamEvent) {
        if let Some(tx) = state.llm_streams.get(stream_id).map(|t| t.clone()) {
            tx.try_send(ev).unwrap();
        } else {
            panic!("llm_streams 应有 {stream_id}");
        }
    }

    // ── 纯函数 ──

    #[test]
    fn pure_messages_have_images_and_degradation_needed() {
        let with = messages_with_images();
        assert!(messages_have_images(&with));
        // 预判决策：含图 + Some(false) 才降级；vision=true / 未知(None) / 无图 均放行
        assert!(degradation_needed(&with, Some(false)));
        assert!(!degradation_needed(&with, Some(true)), "vision 模型含图不降级（⑤ seam）");
        assert!(!degradation_needed(&with, None), "预判未知不降级（-32086 兜底兜住）");
        let no_img = vec![Message { role: Role::User,
            content: vec![ContentBlock::Text { text: "纯文本".into() }] }];
        assert!(!messages_have_images(&no_img));
        assert!(!degradation_needed(&no_img, Some(false)));
        // 空 images 的 ToolResult 不算含图
        let empty = vec![Message { role: Role::User, content: vec![ContentBlock::ToolResult {
            tool_use_id: "t".into(), content: "c".into(), images: vec![], is_error: false, metadata: Default::default() }] }];
        assert!(!messages_have_images(&empty));
    }

    #[test]
    fn pure_project_mixed_transcripts_and_placeholders() {
        // 混合夹具：Image 块（有转述）+ ToolResult 双图（一有一无）
        let messages = vec![
            Message { role: Role::User, content: vec![ContentBlock::Image { image: img("C:\\shots\\a.png") }] },
            Message { role: Role::User, content: vec![ContentBlock::ToolResult {
                tool_use_id: "t1".into(), content: "截图完成".into(),
                images: vec![img("C:\\shots\\b.png"), img("C:\\shots\\c.png")], is_error: false, metadata: Default::default() }] },
        ];
        let mut transcripts = HashMap::new();
        transcripts.insert("C:\\shots\\a.png".to_string(), "登录表单".to_string());
        transcripts.insert("C:\\shots\\b.png".to_string(), "仪表盘".to_string());
        let (out, stripped, transcribed) = project_messages_text_only(&messages, &transcripts);
        assert_eq!((stripped, transcribed), (1, 2));
        // Image 块 → Text 块（有转述）
        assert!(matches!(&out[0].content[0],
            ContentBlock::Text { text } if text == "[图片转述: 登录表单]"));
        // ToolResult：转述/占位各一行追加进 content，images 清空
        match &out[1].content[0] {
            ContentBlock::ToolResult { content, images, .. } => {
                assert!(content.contains("截图完成"));
                assert!(content.contains("\n[截图转述: 仪表盘]"), "转述文本应追加进 content");
                assert!(content.contains(STRIP_PLACEHOLDER), "无转述图片应为占位");
                assert!(images.is_empty(), "投影后 images 必须清空");
            }
            other => panic!("应是 ToolResult: {other:?}"),
        }
        // 账本不动：纯函数基于入参投影，原 messages 保持原始 images
        assert!(messages_have_images(&messages));
        // 空转述表 = 全占位（-32086 兜底复用同函数）
        let (all_strip, stripped, _) = project_messages_text_only(&messages, &HashMap::new());
        assert_eq!(stripped, 3);
        assert!(!messages_have_images(&all_strip), "兜底剥图后请求必须已无图片");
    }

    #[test]
    fn pure_pick_vision_model_and_error_match() {
        let list = json!([
            { "id": "deepseek-chat", "provider": "deepseek", "vision": false },
            { "id": "glm-5.3-flash", "provider": "bigmodel", "vision": true },
        ]);
        assert_eq!(pick_vision_model(&list).as_deref(), Some("bigmodel/glm-5.3-flash"));
        assert_eq!(pick_vision_model(&json!([])), None);
        assert_eq!(pick_vision_model(&json!({ "odd": 1 })), None);
        // 无 provider 字段的条目回落裸 id
        assert_eq!(pick_vision_model(&json!([{ "id": "solo", "vision": true }])).as_deref(), Some("solo"));
        // -32086 判据：ack 错误串前缀
        assert!(is_vision_unsupported("-32086: model 'x' does not declare vision"));
        assert!(!is_vision_unsupported("-32081: model not found"));
        assert!(!is_vision_unsupported("call timeout"));
    }

    // ── 三态 + seam + 兜底 + 去重（mock RPC 拦截）──

    // ① 转述成功（§6 ⑧ 态一）：辅助模型槽声明 vision → 逐图单轮转述 →
    // 发出的消息无图且含转述文本；转述请求本身必须携图（vision 模型吃得下）
    #[tokio::test]
    async fn transcribe_success_replaces_images_with_text() {
        let (state, mut rx) = make_state("ok");
        std::fs::write(state.data_dir.join("agent-config.json"),
            r#"{"subagentModel": "bigmodel/glm-5.3-flash"}"#).unwrap();
        let session = make_session("mock/text-only");
        state.sessions.insert("s1".into(),
            Arc::new(crate::core::agent_loop::SessionHandle::new(session.posture)));

        let st = state.clone();
        let msgs = messages_with_images();
        let task = tokio::spawn(async move {
            let mut ctx = VisionTurnCtx::default();
            let out = adapt_for_vision(&st, &make_session("mock/text-only"), "t1", msgs, Some(false), &mut ctx).await;
            (out, ctx)
        });

        // 辅助模型槽 vision 位查询
        let p = expect_request(&state, &mut rx, "#water-llm", "llm/model/info",
            Ok(json!({ "provider": "bigmodel", "model": "glm-5.3-flash", "vision": true }))).await;
        assert_eq!(p["model"], json!("bigmodel/glm-5.3-flash"));

        // 两张图各一次单轮转述 chat（消息序：a.png 先、b.png 后）
        for (path, desc) in [("C:\\shots\\a.png", "登录表单：账号/密码输入框与登录按钮"), ("C:\\shots\\b.png", "仪表盘：左侧导航与三张统计卡片")] {
            let p = expect_request(&state, &mut rx, "#water-llm", "llm/chat", Ok(json!(true))).await;
            assert_eq!(p["model"], json!("bigmodel/glm-5.3-flash"), "转述应发往视觉模型");
            assert_eq!(p["kind"], json!("compact"), "转述为辅助单轮调用（stateless）");
            let body = serde_json::to_string(&p["messages"]).unwrap();
            assert!(body.contains(&path.replace('\\', "\\\\")), "转述请求必须携带原图（{path}）");
            let sid = p["streamId"].as_str().unwrap().to_string();
            send_stream_event(&state, &sid, LlmStreamEvent::Final {
                message: json!({ "content": [{ "type": "text", "text": desc }] }),
                usage: json!({}), stop_reason: "endTurn".into(),
            });
        }

        let (out, ctx) = task.await.unwrap();
        assert!(!messages_have_images(&out), "发出的消息必须已无图片");
        assert!(matches!(&out[1].content[0],
            ContentBlock::Text { text } if text.contains("登录表单")), "Image 块 → Text 转述块");
        match &out[3].content[0] {
            ContentBlock::ToolResult { content, images, .. } => {
                assert!(content.contains("[截图转述: 仪表盘：左侧导航与三张统计卡片]"));
                assert!(images.is_empty());
            }
            other => panic!("应是 ToolResult: {other:?}"),
        }
        assert_eq!(ctx.transcripts.len(), 2, "转述文本 turn 级缓存");
        assert_quiet(&mut rx).await; // 转述成功不剥离——无通知帧

        // 同 turn 二次降级（多轮重建 context 场景）：全部命中缓存，零 RPC
        let st = state.clone();
        let cached = tokio::spawn(async move {
            let mut ctx2 = ctx;
            adapt_for_vision(&st, &make_session("mock/text-only"), "t1", messages_with_images(), Some(false), &mut ctx2).await
        }).await.unwrap();
        assert!(!messages_have_images(&cached));
        assert_quiet(&mut rx).await; // 同 turn 不重复 RPC（含 model/info——槽位缓存）
    }

    // ② 转述失败（§6 ⑧ 态二）：视觉模型在位但流错误 → 占位 + 通知一次
    #[tokio::test]
    async fn transcribe_failure_falls_back_to_placeholder_and_notifies_once() {
        let (state, mut rx) = make_state("fail");
        std::fs::write(state.data_dir.join("agent-config.json"),
            r#"{"subagentModel": "bigmodel/glm-5.3-flash"}"#).unwrap();
        let session = make_session("mock/text-only");
        state.sessions.insert("s1".into(),
            Arc::new(crate::core::agent_loop::SessionHandle::new(session.posture)));

        let st = state.clone();
        let msgs = vec![Message { role: Role::User, content: vec![ContentBlock::Image {
            image: img("C:\\shots\\a.png") }] }];
        let task = tokio::spawn(async move {
            let mut ctx = VisionTurnCtx::default();
            adapt_for_vision(&st, &make_session("mock/text-only"), "t1", msgs, Some(false), &mut ctx).await
        });

        expect_request(&state, &mut rx, "#water-llm", "llm/model/info",
            Ok(json!({ "provider": "bigmodel", "model": "glm-5.3-flash", "vision": true }))).await;
        let p = expect_request(&state, &mut rx, "#water-llm", "llm/chat", Ok(json!(true))).await;
        let sid = p["streamId"].as_str().unwrap().to_string();
        send_stream_event(&state, &sid, LlmStreamEvent::Error {
            code: -32088, message: "provider down".into(), retryable: false, retry_after_ms: None });

        // 占位剥离 → 响亮一次性通知（B+ T2：经 session 时间线登记 kind=notice）
        let notice = expect_strip_notice(&state, &mut rx).await;
        assert_eq!(notice["noticeKind"], json!("imagesStripped"));
        assert_eq!(notice["count"], json!(1));
        assert_eq!(notice["model"], json!("mock/text-only"));

        let out = task.await.unwrap();
        assert!(matches!(&out[0].content[0],
            ContentBlock::Text { text } if text == STRIP_PLACEHOLDER));
        assert_quiet(&mut rx).await;
    }

    // ③ 无视觉模型（§6 ⑧ 态三）：槽位未配 + 登记表无 vision 条目 → 占位 + 通知；
    // 连续两轮（新 turn 新 ctx）降级只通知一次（会话级去重）
    #[tokio::test]
    async fn no_vision_model_placeholds_and_notifies_once_across_turns() {
        let (state, mut rx) = make_state("none");
        // 不写 agent-config.json——辅助模型槽缺省
        let session = make_session("mock/text-only");
        state.sessions.insert("s1".into(),
            Arc::new(crate::core::agent_loop::SessionHandle::new(session.posture)));

        let st = state.clone();
        let msgs = messages_with_images();
        let task = tokio::spawn(async move {
            let mut ctx = VisionTurnCtx::default();
            adapt_for_vision(&st, &make_session("mock/text-only"), "t1", msgs, Some(false), &mut ctx).await
        });
        expect_request(&state, &mut rx, "#water-llm", "llm/listModels", Ok(json!([
            { "id": "deepseek-chat", "provider": "deepseek", "vision": false },
        ]))).await;
        let notice = expect_strip_notice(&state, &mut rx).await;
        assert_eq!(notice["noticeKind"], json!("imagesStripped"));
        assert_eq!(notice["count"], json!(2), "两张图全占位");
        let out = task.await.unwrap();
        assert!(!messages_have_images(&out));
        assert!(serde_json::to_string(&out).unwrap().matches(STRIP_PLACEHOLDER).count() == 2);

        // 第二轮（新 turn）：listModels 照查（turn 级缓存只管 turn 内），
        // 通知不再发（会话级去重）
        let st = state.clone();
        let task2 = tokio::spawn(async move {
            let mut ctx = VisionTurnCtx::default();
            adapt_for_vision(&st, &make_session("mock/text-only"), "t1", messages_with_images(), Some(false), &mut ctx).await
        });
        expect_request(&state, &mut rx, "#water-llm", "llm/listModels", Ok(json!([]))).await;
        let out2 = task2.await.unwrap();
        assert!(!messages_have_images(&out2));
        assert_quiet(&mut rx).await; // 去重：第二轮无通知帧
    }

    // ⑤ seam（§6 ⑤ agent 侧）：模型声明 vision 且上下文含图 → 原样携带图片，
    // 降级路径零 RPC 零通知（不误伤）；预判未知（model/info 失败）同款放行
    #[tokio::test]
    async fn vision_model_passes_images_through_untouched() {
        let (state, mut rx) = make_state("seam");
        for vision_bit in [Some(true), None] {
            let st = state.clone();
            let msgs = messages_with_images();
            let out = tokio::spawn(async move {
                let mut ctx = VisionTurnCtx::default();
                adapt_for_vision(&st, &make_session("bigmodel/glm-5.3-flash"), "t1", msgs, vision_bit, &mut ctx).await
            }).await.unwrap();
            assert!(messages_have_images(&out), "vision 模型（或预判未知）应原样带图");
            assert_eq!(out, messages_with_images(), "messages 逐字不动");
        }
        assert_quiet(&mut rx).await;
    }

    // -32086 兜底（§2.3 恢复环）：chat 打回 → 剥图 + 通知 + 重试一次成功；
    // 重试请求必须已无图片
    #[tokio::test]
    async fn capability_unsupported_strips_and_retries_once() {
        let (state, mut rx) = make_state("fallback");
        let session = make_session("mock/text-only");
        state.sessions.insert("s1".into(),
            Arc::new(crate::core::agent_loop::SessionHandle::new(session.posture)));

        let mut chat_req = ChatRequest {
            stream_id: "st-1".into(), model: session.model.clone(),
            system: None, messages: messages_with_images(), tools: vec![],
            params: ChatParams::default(), caller: "#water-agent".into(),
            session_ref: Some("s1".into()), kind: ChatKind::Main,
            extra: serde_json::Map::new(),
        };
        let st = state.clone();
        let sess = session.clone();
        let task = tokio::spawn(async move {
            let r = chat_with_vision_fallback(&st, &sess, "t1", &mut chat_req).await;
            (r, chat_req)
        });

        // 第一次 llm/chat：打回 -32086（模型未声明 vision）
        expect_request(&state, &mut rx, "#water-llm", "llm/chat",
            Err("-32086: model 'mock/text-only' does not declare vision; request contains image blocks".into())).await;
        let notice = expect_strip_notice(&state, &mut rx).await;
        assert_eq!(notice["noticeKind"], json!("imagesStripped"));
        // 重试请求：必须已无图片
        let p = expect_request(&state, &mut rx, "#water-llm", "llm/chat", Ok(json!(true))).await;
        let body = serde_json::to_string(&p["messages"]).unwrap();
        assert!(!body.contains("\"type\":\"image\""), "重试请求不得含 Image 块");
        assert!(!body.contains("\"images\""), "重试请求不得含 ToolResult.images");
        assert!(body.contains(STRIP_PLACEHOLDER), "重试请求携带占位文本");
        assert_eq!(p["streamId"], json!("st-1"), "重试沿用同一 streamId（流表项未动）");

        let (ack, req) = task.await.unwrap();
        assert!(ack.is_ok(), "剥图重试应成功");
        assert!(!messages_have_images(&req.messages), "chat_req 原地改写为无图");
    }

    // -32086 之外的错误（如超时/未知模型）不触发剥图重试——原样上抛
    #[tokio::test]
    async fn other_chat_errors_pass_through_without_retry() {
        let (state, mut rx) = make_state("passthrough");
        let session = make_session("mock/text-only");
        let mut chat_req = ChatRequest {
            stream_id: "st-2".into(), model: session.model.clone(),
            system: None, messages: messages_with_images(), tools: vec![],
            params: ChatParams::default(), caller: "#water-agent".into(),
            session_ref: Some("s1".into()), kind: ChatKind::Main,
            extra: serde_json::Map::new(),
        };
        let st = state.clone();
        let sess = session.clone();
        let task = tokio::spawn(async move {
            let r = chat_with_vision_fallback(&st, &sess, "t1", &mut chat_req).await;
            (r, chat_req)
        });
        expect_request(&state, &mut rx, "#water-llm", "llm/chat",
            Err("call timeout".into())).await;
        let (res, chat_req) = task.await.unwrap();
        assert_eq!(res.unwrap_err(), "call timeout");
        assert!(messages_have_images(&chat_req.messages), "非 -32086 不剥图");
        assert_quiet(&mut rx).await; // 无重试、无通知
    }
}
