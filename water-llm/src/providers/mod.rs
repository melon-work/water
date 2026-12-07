// ── 协议-实例两层抽象：adapter 无状态（3 族），实例配置驱动（N 个）──

pub mod acc;
pub mod anthropic;
pub mod images;
pub mod openai;
pub mod openai_responses;

use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use futures::Stream;

use crate::model::{ChatRequest, LlmError, ModelInfo, StreamEvent};
use acc::StreamAcc;

/// SSE 字节流（reqwest bytes_stream 的盒化）
pub type SseByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, LlmError>> + Send>>;

/// 实例运行时参数
pub struct ProviderCtx {
    pub instance_id: String,
    pub base_url: String,
    pub credential: Option<String>,
    /// 认证方式（anthropic 族）：None = auto（401 自适应降级）；
    /// Some("dual"|"bearer"|"x-api-key") = 锁定。openai 族忽略（固定 Bearer）
    pub auth_style: Option<String>,
    /// 缓存标记模式（P1 provider 级）："explicit"|"auto"|"off"——anthropic 族
    /// 请求未带 cacheMode 标记时的回退位（openai 族忽略：自动前缀缓存无断点）
    pub cache_mode: Option<String>,
}

// ── 模型限额建议值解析（/models 响应字段）──
// 标准 OpenAI/Anthropic 协议的 /models 只有 id；OpenRouter 型聚合接口额外携带
// context_length / max_completion_tokens / top_provider.max_completion_tokens——
// 有则解析为建议值（配置页「获取模型列表」带出），无则 None 自然跳过。

/// 上下文窗口建议值：context_length（OpenRouter 及兼容网关）
pub(crate) fn suggest_context_window(m: &serde_json::Value) -> Option<u64> {
    m["context_length"].as_u64()
        .or_else(|| m["context_window"].as_u64())
}

/// 最大输出建议值：max_completion_tokens → top_provider.max_completion_tokens
pub(crate) fn suggest_max_output(m: &serde_json::Value) -> Option<u64> {
    m["max_completion_tokens"].as_u64()
        .or_else(|| m["top_provider"]["max_completion_tokens"].as_u64())
        .or_else(|| m["max_output_tokens"].as_u64())
}

/// 协议层：无状态 adapter（anthropic / openai 仅两个实现）
#[async_trait::async_trait]
pub trait ProtocolAdapter: Send + Sync {
    fn protocol(&self) -> &str;

    /// 建立 SSE 流（HTTP 已校验状态码；错误映射 LlmError）
    async fn chat_stream(&self, ctx: &ProviderCtx, req: &ChatRequest) -> Result<SseByteStream, LlmError>;

    /// 把一条 SSE data 载荷解析为 0..n 个 StreamEvent（纯函数，acc 跨事件累积）
    fn parse_event(&self, data: &str, acc: &mut StreamAcc) -> Result<Vec<StreamEvent>, LlmError>;

    /// 动态模型列表（失败时调用方回退静态表）
    async fn list_models(&self, ctx: &ProviderCtx) -> Result<Vec<ModelInfo>, LlmError>;

    /// provider 原生 token 计数；不支持返回 CapabilityUnsupported（调用方 chars/3 兜底）
    async fn count_tokens(
        &self,
        _ctx: &ProviderCtx,
        _model: &str,
        _messages: &[crate::model::Message],
    ) -> Result<u64, LlmError> {
        Err(LlmError::CapabilityUnsupported("native count_tokens".into()))
    }
}

/// 注册三族 adapter
pub fn default_adapters() -> Vec<Arc<dyn ProtocolAdapter>> {
    vec![
        Arc::new(anthropic::AnthropicAdapter),
        Arc::new(openai::OpenAiAdapter),
        Arc::new(openai_responses::OpenAiResponsesAdapter),
    ]
}
