// ── 进行中流表 + llm/chat 流任务：句柄式 ack，流走定向通知 ──

use std::sync::Arc;
use std::time::Duration;

use dashmap::DashMap;
use futures::StreamExt;
use melon_protocol::{Frame, Message};
use serde_json::json;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::instances::Timeouts;
use crate::model::{ChatRequest, LlmError, StreamEvent};
use crate::providers::acc::StreamAcc;
use crate::providers::{ProtocolAdapter, ProviderCtx};
use crate::sse::SseDecoder;
use crate::usage::UsageLedger;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub enum StreamState {
    Running,
    Finished,
    Failed,
    Cancelled,
}

pub struct StreamEntry {
    pub state: StreamState,
    pub last_seq: u64,
    pub abort: Option<tokio::task::AbortHandle>,
}

#[derive(Clone)]
pub struct StreamTable {
    map: Arc<DashMap<String, StreamEntry>>,
}

impl StreamTable {
    pub fn new() -> Self { Self { map: Arc::new(DashMap::new()) } }

    pub fn insert_running(&self, stream_id: &str) {
        self.map.insert(stream_id.into(), StreamEntry { state: StreamState::Running, last_seq: 0, abort: None });
    }

    pub fn get(&self, stream_id: &str) -> Option<dashmap::mapref::one::Ref<'_, String, StreamEntry>> {
        self.map.get(stream_id)
    }

    pub fn set_abort(&self, stream_id: &str, abort: tokio::task::AbortHandle) {
        if let Some(mut e) = self.map.get_mut(stream_id) { e.abort = Some(abort); }
    }

    fn bump_seq(&self, stream_id: &str) -> u64 {
        if let Some(mut e) = self.map.get_mut(stream_id) {
            e.last_seq += 1;
            e.last_seq
        } else { 0 }
    }

    fn set_state(&self, stream_id: &str, state: StreamState) {
        if let Some(mut e) = self.map.get_mut(stream_id) { e.state = state; }
    }

    pub fn cancel(&self, stream_id: &str) -> bool {
        if let Some(mut e) = self.map.get_mut(stream_id) {
            if let Some(abort) = e.abort.take() { abort.abort(); }
            e.state = StreamState::Cancelled;
            true
        } else { false }
    }

    pub async fn abort_all(&self) {
        for mut e in self.map.iter_mut() {
            if let Some(abort) = e.abort.take() { abort.abort(); }
        }
    }
}

/// llm/chat 句柄式入口（handlers 调用）：登记流表并 spawn 流任务
pub async fn start_stream(
    tx: mpsc::Sender<Frame>,
    table: StreamTable,
    usage: UsageLedger,
    adapter: Arc<dyn ProtocolAdapter>,
    ctx: ProviderCtx,
    req: ChatRequest,
    timeouts: Timeouts,
) {
    table.insert_running(&req.stream_id);
    let handle = spawn_stream_task(tx, table.clone(), usage, adapter, ctx, req.clone(), timeouts).await;
    table.set_abort(&req.stream_id, handle.abort_handle());
}

/// 流任务本体（测试可直接 await 返回的 JoinHandle）
pub async fn spawn_stream_task(
    tx: mpsc::Sender<Frame>,
    table: StreamTable,
    usage: UsageLedger,
    adapter: Arc<dyn ProtocolAdapter>,
    ctx: ProviderCtx,
    req: ChatRequest,
    timeouts: Timeouts,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let stream_id = req.stream_id.clone();
        let caller = req.caller.clone();
        let model = req.model.clone();
        let kind = req.kind;
        let session_ref = req.session_ref.clone();

        let result = run_stream(&tx, &table, &adapter, &ctx, &req, timeouts, &caller, &stream_id).await;
        match result {
            Ok(t) => {
                table.set_state(&stream_id, StreamState::Finished);
                usage.record(&caller, session_ref.as_deref(), kind, &model,
                             t.input, t.output, t.cache_read, t.cache_write);
            }
            Err(e) => {
                table.set_state(&stream_id, StreamState::Failed);
                emit_notify(&tx, &caller, "llm/onError", json!({
                    "streamId": stream_id,
                    "code": e.code(),
                    "message": e.to_string(),
                    "retryable": e.retryable(),
                    // 429 服务端退避提示（毫秒；无则 null）——agent 重试退避下限
                    "retryAfterMs": e.retry_after_ms(),
                })).await;
            }
        }
    })
}

/// 流终值（批0：含缓存命中观测字段）
pub struct StreamTotals {
    pub input: u64,
    pub output: u64,
    pub cache_read: u64,
    pub cache_write: u64,
}

async fn run_stream(
    tx: &mpsc::Sender<Frame>,
    table: &StreamTable,
    adapter: &Arc<dyn ProtocolAdapter>,
    ctx: &ProviderCtx,
    req: &ChatRequest,
    timeouts: Timeouts,
    caller: &str,
    stream_id: &str,
) -> Result<StreamTotals, LlmError> {
    // 首字节超时
    let mut byte_stream = tokio::time::timeout(
        Duration::from_millis(timeouts.first_byte_ms),
        adapter.chat_stream(ctx, req),
    ).await.map_err(|_| LlmError::Timeout("first byte".into()))??;

    let mut decoder = SseDecoder::new();
    let mut acc = StreamAcc::default();
    let mut saw_stop = false; // 权威终态是否已产出（EOF 前未见 Stop = 流被截断）

    loop {
        let next = tokio::time::timeout(
            Duration::from_millis(timeouts.idle_ms),
            byte_stream.next(),
        ).await.map_err(|_| LlmError::Timeout("stream idle".into()))?;

        let Some(chunk) = next else { break }; // EOF
        let chunk = chunk?;
        for data in decoder.feed(&chunk) {
            let events = adapter.parse_event(&data, &mut acc)?;
            for event in events {
                let seq = table.bump_seq(stream_id);
                match &event {
                    StreamEvent::Stop { reason, final_message } => {
                        saw_stop = true;
                        emit_notify(tx, caller, "llm/onFinal", json!({
                            "streamId": stream_id,
                            "seq": seq,
                            "message": final_message,
                            "stopReason": reason,
                            "usage": { "inputTokens": acc.usage.0, "outputTokens": acc.usage.1,
                                       "cacheReadTokens": acc.cache.0, "cacheCreationTokens": acc.cache.1 },
                        })).await;
                    }
                    other => {
                        emit_notify(tx, caller, "llm/onDelta", json!({
                            "streamId": stream_id,
                            "seq": seq,
                            "event": other,
                        })).await;
                    }
                }
            }
        }
    }
    // 连接干净关闭但从未产出 Stop：此前按成功收尾（既不发 onFinal 也不发 onError），
    // 调用方只能等自身超时（agent 300s）。按流中断处理——retryable，调用方可立即重试
    if !saw_stop {
        return Err(LlmError::StreamInterrupted(
            "stream ended before a stop event (connection closed mid-response)".into()));
    }
    Ok(StreamTotals { input: acc.usage.0, output: acc.usage.1, cache_read: acc.cache.0, cache_write: acc.cache.1 })
}

/// 定向通知：Target = caller（帧 Source 由宿主注入为 #water-llm）
async fn emit_notify(tx: &mpsc::Sender<Frame>, target: &str, method: &str, params: serde_json::Value) {
    let msg = Message::notification(method, params);
    let frame = Frame::with_source_and_target("#water-llm", target, msg.to_bytes()).with_mode(melon_protocol::FrameMode::Notify);
    if let Err(e) = tx.send(frame).await {
        tracing::warn!("emit {} to {} failed: {}", method, target, e);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::*;
    use crate::providers::acc::StreamAcc;
    use crate::providers::{ProtocolAdapter, ProviderCtx, SseByteStream};
    use melon_protocol::{Frame, Message};
    use tokio::sync::mpsc;

    struct MockAdapter;

    #[async_trait::async_trait]
    impl ProtocolAdapter for MockAdapter {
        fn protocol(&self) -> &str { "mock" }

        async fn chat_stream(&self, _ctx: &ProviderCtx, _req: &ChatRequest) -> Result<SseByteStream, LlmError> {
            let chunks: Vec<Result<bytes::Bytes, LlmError>> = vec![
                Ok(bytes::Bytes::from("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hi\"},\"finish_reason\":null}]}\n\n")),
                Ok(bytes::Bytes::from("data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")),
            ];
            Ok(Box::pin(futures::stream::iter(chunks)))
        }

        fn parse_event(&self, data: &str, acc: &mut StreamAcc) -> Result<Vec<StreamEvent>, LlmError> {
            crate::providers::openai::OpenAiAdapter.parse_event(data, acc)
        }

        async fn list_models(&self, _ctx: &ProviderCtx) -> Result<Vec<ModelInfo>, LlmError> {
            Ok(vec![])
        }
    }

    #[tokio::test]
    async fn stream_emits_delta_and_final_to_caller() {
        let (tx, mut rx) = mpsc::channel::<Frame>(64);
        let table = StreamTable::new();
        let req = ChatRequest {
            stream_id: "s1".into(), model: "mock/m".into(),
            system: None, messages: vec![], tools: vec![],
            params: ChatParams::default(), caller: "#water-agent".into(),
            session_ref: Some("sess-1".into()), kind: ChatKind::Main,
            extra: serde_json::Map::new(),
        };
        let adapter: std::sync::Arc<dyn ProtocolAdapter> = std::sync::Arc::new(MockAdapter);
        let ctx = ProviderCtx { instance_id: "mock".into(), base_url: "".into(), credential: None, auth_style: None, cache_mode: None };
        let usage = crate::usage::UsageLedger::new(tempfile::tempdir().unwrap().path());

        table.insert_running("s1");
        let handle = spawn_stream_task(
            tx.clone(), table.clone(), usage, adapter, ctx, req,
            crate::instances::Timeouts::default(),
        ).await;
        handle.await.unwrap();

        // 收集所有出帧：onDelta(text) + onDelta(usage?可选) + onFinal
        let mut methods = Vec::new();
        let mut saw_final = false;
        while let Ok(frame) = rx.try_recv() {
            let msg = Message::from_bytes(&frame.body).unwrap();
            if let Message::Notification(n) = msg {
                methods.push(n.method.clone());
                if n.method == "llm/onFinal" {
                    saw_final = true;
                    assert_eq!(n.params["streamId"], "s1");
                    assert_eq!(n.params["stopReason"], "endTurn");
                    assert_eq!(frame.header.target.as_deref(), Some("#water-agent"));
                }
            }
        }
        assert!(methods.contains(&"llm/onDelta".to_string()));
        assert!(saw_final);
        // 终态可查
        let entry = table.get("s1").unwrap();
        assert_eq!(entry.state, StreamState::Finished);
    }

    /// 连接干净关闭但未产出 Stop（无 finish_reason / [DONE] 即 EOF）：此前按成功收尾，
    /// 调用方既收不到 onFinal 也收不到 onError 只能等自身 300s 超时；现在须发
    /// onError(-32085 retryable) 且流表终态 Failed，调用方可立即重试
    struct TruncatedAdapter;

    #[async_trait::async_trait]
    impl ProtocolAdapter for TruncatedAdapter {
        fn protocol(&self) -> &str { "mock" }

        async fn chat_stream(&self, _ctx: &ProviderCtx, _req: &ChatRequest) -> Result<SseByteStream, LlmError> {
            let chunks: Vec<Result<bytes::Bytes, LlmError>> = vec![
                Ok(bytes::Bytes::from("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hi\"},\"finish_reason\":null}]}\n\n")),
                // 无终止块，直接 EOF
            ];
            Ok(Box::pin(futures::stream::iter(chunks)))
        }

        fn parse_event(&self, data: &str, acc: &mut StreamAcc) -> Result<Vec<StreamEvent>, LlmError> {
            crate::providers::openai::OpenAiAdapter.parse_event(data, acc)
        }

        async fn list_models(&self, _ctx: &ProviderCtx) -> Result<Vec<ModelInfo>, LlmError> {
            Ok(vec![])
        }
    }

    #[tokio::test]
    async fn eof_without_stop_emits_retryable_error() {
        let (tx, mut rx) = mpsc::channel::<Frame>(64);
        let table = StreamTable::new();
        let req = ChatRequest {
            stream_id: "s2".into(), model: "mock/m".into(),
            system: None, messages: vec![], tools: vec![],
            params: ChatParams::default(), caller: "#water-agent".into(),
            session_ref: None, kind: ChatKind::Main,
            extra: serde_json::Map::new(),
        };
        let adapter: std::sync::Arc<dyn ProtocolAdapter> = std::sync::Arc::new(TruncatedAdapter);
        let ctx = ProviderCtx { instance_id: "mock".into(), base_url: "".into(), credential: None, auth_style: None, cache_mode: None };
        let usage = crate::usage::UsageLedger::new(tempfile::tempdir().unwrap().path());

        table.insert_running("s2");
        spawn_stream_task(tx.clone(), table.clone(), usage, adapter, ctx, req,
            crate::instances::Timeouts::default()).await.await.unwrap();

        let mut saw_delta = false;
        let mut saw_final = false;
        let mut err: Option<serde_json::Value> = None;
        while let Ok(frame) = rx.try_recv() {
            if let Message::Notification(n) = Message::from_bytes(&frame.body).unwrap() {
                match n.method.as_str() {
                    "llm/onDelta" => saw_delta = true,
                    "llm/onFinal" => saw_final = true,
                    "llm/onError" => err = Some(n.params.clone()),
                    _ => {}
                }
            }
        }
        assert!(saw_delta, "截断前的 delta 照常发出");
        assert!(!saw_final, "无 Stop 不得伪造 onFinal");
        let err = err.expect("EOF 无 Stop 必须发 onError");
        assert_eq!(err["streamId"], "s2");
        assert_eq!(err["code"], -32085);
        assert_eq!(err["retryable"], true);
        assert!(err["retryAfterMs"].is_null(), "非限流无退避提示");
        assert_eq!(table.get("s2").unwrap().state, StreamState::Failed);
    }

    /// onError 载荷携带 429 退避提示（retryAfterMs）——agent 重试退避下限的 wire 契约
    struct RateLimitedAdapter;

    #[async_trait::async_trait]
    impl ProtocolAdapter for RateLimitedAdapter {
        fn protocol(&self) -> &str { "mock" }

        async fn chat_stream(&self, _ctx: &ProviderCtx, _req: &ChatRequest) -> Result<SseByteStream, LlmError> {
            Err(LlmError::RateLimited { message: "HTTP 429: slow down".into(), retry_after_ms: Some(2500) })
        }

        fn parse_event(&self, _data: &str, _acc: &mut StreamAcc) -> Result<Vec<StreamEvent>, LlmError> {
            Ok(vec![])
        }

        async fn list_models(&self, _ctx: &ProviderCtx) -> Result<Vec<ModelInfo>, LlmError> {
            Ok(vec![])
        }
    }

    #[tokio::test]
    async fn on_error_carries_retry_after_ms() {
        let (tx, mut rx) = mpsc::channel::<Frame>(16);
        let table = StreamTable::new();
        let req = ChatRequest {
            stream_id: "s3".into(), model: "mock/m".into(),
            system: None, messages: vec![], tools: vec![],
            params: ChatParams::default(), caller: "#water-agent".into(),
            session_ref: None, kind: ChatKind::Main,
            extra: serde_json::Map::new(),
        };
        let adapter: std::sync::Arc<dyn ProtocolAdapter> = std::sync::Arc::new(RateLimitedAdapter);
        let ctx = ProviderCtx { instance_id: "mock".into(), base_url: "".into(), credential: None, auth_style: None, cache_mode: None };
        let usage = crate::usage::UsageLedger::new(tempfile::tempdir().unwrap().path());
        table.insert_running("s3");
        spawn_stream_task(tx.clone(), table.clone(), usage, adapter, ctx, req,
            crate::instances::Timeouts::default()).await.await.unwrap();

        let frame = rx.try_recv().expect("应有 onError 帧");
        let Message::Notification(n) = Message::from_bytes(&frame.body).unwrap() else { panic!("应是通知") };
        assert_eq!(n.method, "llm/onError");
        assert_eq!(n.params["code"], -32083);
        assert_eq!(n.params["retryable"], true);
        assert_eq!(n.params["retryAfterMs"], 2500);
    }
}
