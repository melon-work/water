// ── 模型信息解析：#water-llm llm/model/info → (contextWindow, maxOutputTokens, vision) ──
// 每 turn 解析一次（配置页改动下一 turn 即生效）。未配限额字段为 None：
// contextWindow 回落 agent-config 全局 contextWindow（默认 200K），
// maxOutputTokens 回落 None（adapter 兜底——anthropic 必填补 8192）。
// vision（D2/D12）：模型视觉能力声明位，与限额同一次 RPC 携带（turn 内不重复
// 请求）；None=RPC 失败/字段缺失=未知——预判不降级，交 -32086 恢复环兜底。
// RPC 失败降级空限额不阻断 turn（llm 未就绪时保持既有全局配置行为）。

use std::sync::Arc;

use serde_json::Value;

use crate::rpc::call_plugin_rpc;
use crate::State;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ModelLimits {
    pub context_window: Option<u64>,
    pub max_output_tokens: Option<u32>,
    /// vision 声明位（D12 预判输入）：Some(false) 且上下文含图 → 转述/占位降级
    pub vision: Option<bool>,
}

/// llm/model/info 应答解析（纯函数，单测覆盖）；异常形状一律空限额降级
pub fn parse_model_info(v: &Value) -> ModelLimits {
    ModelLimits {
        context_window: v["contextWindow"].as_u64(),
        max_output_tokens: v["maxOutputTokens"].as_u64().and_then(|n| u32::try_from(n).ok()),
        vision: v["vision"].as_bool(),
    }
}

pub async fn resolve(state: &Arc<State>, model: &str) -> ModelLimits {
    match call_plugin_rpc(state, "#water-llm", "llm/model/info",
        serde_json::json!({ "model": model }), 10).await {
        Ok(v) => parse_model_info(&v),
        Err(e) => {
            tracing::warn!("llm/model/info 失败（降级 agent-config 全局限额）: {e}");
            ModelLimits::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parse_full_and_null_fields() {
        let lim = parse_model_info(&json!({
            "provider": "deepseek", "model": "deepseek-chat",
            "contextWindow": 128_000, "maxOutputTokens": 8_192, "vision": false,
        }));
        assert_eq!(lim, ModelLimits { context_window: Some(128_000), max_output_tokens: Some(8_192), vision: Some(false) });

        let lim = parse_model_info(&json!({
            "provider": "deepseek", "model": "deepseek-reasoner",
            "contextWindow": null, "maxOutputTokens": null, "vision": true,
        }));
        assert_eq!(lim, ModelLimits { context_window: None, max_output_tokens: None, vision: Some(true) });
    }

    // vision（D2/D12）：字段缺失/畸形 → None（未知——预判不降级，-32086 兜底兜住）
    #[test]
    fn parse_vision_bit_missing_or_malformed_degrades_unknown() {
        assert_eq!(parse_model_info(&json!({ "contextWindow": 1 })).vision, None);
        assert_eq!(parse_model_info(&json!({ "vision": "yes" })).vision, None);
        assert_eq!(parse_model_info(&json!({ "vision": null })).vision, None);
        // 声明 false 是权威值（不是未知）——降级判定输入
        assert_eq!(parse_model_info(&json!({ "vision": false })).vision, Some(false));
    }

    #[test]
    fn parse_degrades_on_missing_or_malformed() {
        // 字段缺失 / 非数值 / 超出 u32 的 maxOutputTokens → 对应项降级 None
        assert_eq!(parse_model_info(&json!({})), ModelLimits::default());
        let lim = parse_model_info(&json!({ "contextWindow": "200k", "maxOutputTokens": 1.5 }));
        assert_eq!(lim, ModelLimits::default());
        let lim = parse_model_info(&json!({ "maxOutputTokens": u64::MAX }));
        assert_eq!(lim.max_output_tokens, None);
    }
}
