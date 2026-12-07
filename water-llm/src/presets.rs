// ── 供应商预设目录：完全读 #core-config llm/presets section，代码零硬编码。
// 预设是时效性数据（端点/模型名随各家订阅迭代），硬编码必然过时——
// 一律经 config 维护（config/set 写 section 或直接编辑落盘 JSON），免发版。
// 落盘位置（后端 CWD = melon-sys）：melon-sys/data/config/private/#water-llm/llm/presets.json。
// 无配置/空数组/解析失败 → 空列表（预设下拉仅剩"手动配置"）。
// 模型名时效性强：预设只预填代表性模型，配置页「获取模型列表」拉真实列表为准。

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::rpc;
use crate::State;
use std::sync::Arc;

pub(crate) const PRESETS_SECTION: &str = "llm/presets";

/// 预填模型条目：兼容两形态（serde untagged）——
/// 纯 id 字符串（旧配置）/ 对象携限额建议值 `{id, contextWindow?, maxOutputTokens?}`。
/// 建议值为官方文档口径（人工维护），应用预设时配置页预填、用户可改；
/// 登记偏高由超窗自愈（RequestTooLarge→压缩重试）兜底，偏低仅提前压缩——宁可按官方上限填。
/// vision 仅作 UI 预填（D2）：权威值随 provider 实例模型条目落盘（llm/providers）。
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum PresetModel {
    Id(String),
    #[serde(rename_all = "camelCase")]
    WithLimits {
        id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        context_window: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_output_tokens: Option<u64>,
        #[serde(default, skip_serializing_if = "is_false")]
        vision: bool,
    },
}

fn is_false(b: &bool) -> bool { !*b }

impl PresetModel {
    pub fn id(&self) -> &str {
        match self {
            Self::Id(s) => s,
            Self::WithLimits { id, .. } => id,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderPreset {
    /// 建议实例 ID（应用预设时填入，用户可改；约束 ^[a-z0-9-]+$）
    pub id: String,
    /// 展示名（含厂商）
    pub label: String,
    pub protocol: String,
    pub base_url: String,
    /// 预填模型（真实列表经 llm/models/fetch 获取）；对象形态可携限额建议值
    #[serde(default)]
    pub models: Vec<PresetModel>,
    /// 获取 API Key 的入口链接（配置页引导）
    #[serde(default)]
    pub key_url: Option<String>,
    /// 认证方式（anthropic 族）："dual" | "bearer" | "x-api-key"；缺省 auto（401 自适应）
    #[serde(default)]
    pub auth_style: Option<String>,
}

/// 预设列表：llm/presets section 唯一来源。任何缺失/异常都得到空列表——
/// 预设仅是 UI 便利，异常时退化为纯手填，不因 core-config 问题挂掉面板。
///
/// 初始配置样例（config/set {section: "llm/presets", value: [...]} 直接复制改用；
/// anthropic 族 baseUrl 不带 /v1，openai 族要带；models 支持纯 id 串或
/// {id, contextWindow, maxOutputTokens} 对象——对象携限额建议值，配置页预填可改）：
///
/// ```json
/// [
///   { "id": "glm-coding-plan", "label": "GLM Coding Plan（智谱）",
///     "protocol": "anthropic", "baseUrl": "https://open.bigmodel.cn/api/anthropic",
///     "models": [
///       { "id": "glm-5.3", "contextWindow": 1000000, "maxOutputTokens": 131072 },
///       { "id": "glm-5.3-flash", "contextWindow": 1000000, "maxOutputTokens": 131072, "vision": true }
///     ], "keyUrl": "https://bigmodel.cn/console/apikey" },
///   { "id": "kimi-coding-plan", "label": "Kimi Coding Plan（月之暗面）",
///     "protocol": "anthropic", "baseUrl": "https://api.kimi.com/coding/",
///     "models": [
///       { "id": "k3.1-pro", "contextWindow": 1048576, "maxOutputTokens": 131072, "vision": true },
///       { "id": "kimi-for-coding", "contextWindow": 1048576, "maxOutputTokens": 32768, "vision": true }
///     ], "keyUrl": "https://platform.moonshot.cn/console/api-keys" },
///   { "id": "deepseek", "label": "DeepSeek 官方",
///     "protocol": "openai", "baseUrl": "https://api.deepseek.com",
///     "models": [
///       { "id": "deepseek-flash", "contextWindow": 1048576, "maxOutputTokens": 393216, "vision": true },
///       { "id": "deepseek-v4-pro", "contextWindow": 1048576, "maxOutputTokens": 393216 }
///     ], "keyUrl": "https://platform.deepseek.com/api_keys" }
/// ]
/// ```
///
/// 限额口径（2026-11-19 查官方文档；厂家迭代后经 config 更新免发版）：
/// - GLM：`glm-5.3` / `glm-5.3-flash` 均 1M 上下文 / 128K 输出（bigmodel 模型文档）；
///   Flash 为 VLM（vision=true），GLM-5.3 本体纯文本。
/// - Kimi：`k3.1-pro` 1M(1048576) 上下文 / 128K 输出，原生图片+视频输入（kimi.com/code 模型表、
///   K3.1 Pro 发布博客）；`kimi-for-coding`（K2.8 Preview）1M 上下文，输出上限官方未公布，
///   按 Coding Plan 网关口径 32K 登记（其余模型 128K），超限再下调。
/// - DeepSeek：`deepseek-flash`（V4.1-Flash，收图）/ `deepseek-v4-pro`（V4-Pro，纯文本）
///   均 1M(1048576) 上下文 / 384K(393216) 输出（api-docs.deepseek.com Models & Pricing）；
///   V4.1 只有 Flash 档，Pro 仍是 V4-Pro，勿拼成 `deepseek-v4.1-pro`。
/// - 其他：MiniMax M3 1M；Doubao-Seed-Code 256K。Coding Plan 网关实际可能低于旗舰口径，
///   实测 RequestTooLarge 再下调（超窗自愈兜底）。
pub async fn load_presets(state: &Arc<State>) -> Vec<ProviderPreset> {
    let v: Value = match rpc::call_config_get(state, PRESETS_SECTION).await {
        Ok(v) if v.is_array() => v,
        _ => return Vec::new(), // section 不存在（Null）/ RPC 失败 → 空
    };
    match serde_json::from_value::<Vec<ProviderPreset>>(v) {
        Ok(list) => list, // 空数组 = 显式无预设，尊重配置
        Err(e) => {
            tracing::warn!("llm/presets parse degraded (empty): {}", e);
            Vec::new()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::{mock_state, MockCore};
    use serde_json::json;

    fn state_with(section_value: Option<Value>) -> (Arc<State>, Arc<MockCore>) {
        let dir = tempfile::tempdir().unwrap();
        let core = MockCore::new();
        if let Some(v) = section_value {
            core.set_section(PRESETS_SECTION, v);
        }
        let state = mock_state(dir.path().to_path_buf(), &core);
        state.loaded_tx.send(true).unwrap();
        (state, core)
    }

    #[tokio::test]
    async fn no_section_or_empty_means_no_presets() {
        // 纯 config 语义：无配置 = 无预设（代码零硬编码，不再回落种子）
        let (state, _core) = state_with(None);
        assert!(load_presets(&state).await.is_empty());

        let (state2, _core2) = state_with(Some(json!([])));
        assert!(load_presets(&state2).await.is_empty());
    }

    #[tokio::test]
    async fn config_section_is_sole_source() {
        let custom = json!([
            { "id": "my-gateway", "label": "自建网关", "protocol": "openai",
              "baseUrl": "https://gw.internal/v1", "models": ["m1"] },
            { "id": "glm-coding-plan", "label": "GLM Coding Plan（智谱）",
              "protocol": "anthropic", "baseUrl": "https://open.bigmodel.cn/api/anthropic",
              "models": ["glm-4.6"], "keyUrl": "https://bigmodel.cn/console/apikey" },
        ]);
        let (state, _core) = state_with(Some(custom));
        let presets = load_presets(&state).await;
        assert_eq!(presets.len(), 2);
        assert_eq!(presets[0].id, "my-gateway");
        assert_eq!(presets[0].base_url, "https://gw.internal/v1");
        assert!(presets[0].key_url.is_none()); // 可选字段缺省
        assert_eq!(presets[1].key_url.as_deref(), Some("https://bigmodel.cn/console/apikey"));
    }

    #[tokio::test]
    async fn corrupt_section_degrades_to_empty() {
        // 条目形状错（id 非字符串）→ 解析失败 → 空列表（warn 日志）
        let (state, _core) = state_with(Some(json!([{ "id": 1 }])));
        assert!(load_presets(&state).await.is_empty());
    }

    #[tokio::test]
    async fn preset_models_accept_both_forms() {
        // 旧字符串与新对象形态共存；对象携限额建议值，序列化回写保持 camelCase
        let (state, _core) = state_with(Some(json!([
            { "id": "mixed", "label": "混合", "protocol": "anthropic",
              "baseUrl": "https://x", "models": [
                  "plain-id",
                  { "id": "with-limits", "contextWindow": 1000000, "maxOutputTokens": 131072 },
                  { "id": "ctx-only", "contextWindow": 262144 },
                  { "id": "visionary", "contextWindow": 1000000, "vision": true }
              ] },
        ])));
        let presets = load_presets(&state).await;
        assert_eq!(presets[0].models.len(), 4);
        assert_eq!(presets[0].models[0], PresetModel::Id("plain-id".into()));
        assert_eq!(presets[0].models[1],
            PresetModel::WithLimits { id: "with-limits".into(),
                context_window: Some(1_000_000), max_output_tokens: Some(131_072), vision: false });
        assert_eq!(presets[0].models[1].id(), "with-limits");
        assert_eq!(presets[0].models[2],
            PresetModel::WithLimits { id: "ctx-only".into(),
                context_window: Some(262_144), max_output_tokens: None, vision: false });
        // vision 预填位（D2）：glm-5.3-flash 类多模态模型预设标 true
        assert_eq!(presets[0].models[3],
            PresetModel::WithLimits { id: "visionary".into(),
                context_window: Some(1_000_000), max_output_tokens: None, vision: true });
        // presets/list 序列化：对象形态原样（camelCase），字符串形态不膨胀；
        // vision=false 不落 wire（skip_serializing_if），true 落 wire
        let v = serde_json::to_value(&presets).unwrap();
        assert_eq!(v[0]["models"][0], json!("plain-id"));
        assert_eq!(v[0]["models"][1]["contextWindow"], 1_000_000);
        assert_eq!(v[0]["models"][1]["maxOutputTokens"], 131_072);
        assert!(v[0]["models"][2].get("maxOutputTokens").is_none()); // skip_serializing_if
        assert_eq!(v[0]["models"][3]["vision"], true);
        assert!(v[0]["models"][1].get("vision").is_none()); // false 不膨胀
    }
}
