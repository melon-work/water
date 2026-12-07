// ── Provider 实例池：#core-config llm/providers（唯一实例来源，配置页管理）──

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use dashmap::DashMap;
use serde::{Deserialize, Serialize};

use crate::model::LlmError;
use crate::providers::{default_adapters, ProtocolAdapter};
use crate::rpc;
use crate::State;

/// LlmConfig 持久化 section
pub(crate) const LLM_CONFIG_SECTION: &str = "llm/config";
/// custom providers 持久化 section（裸数组，照 water-guard Vec<Rule> 先例）
pub(crate) const PROVIDERS_SECTION: &str = "llm/providers";

// ── LlmConfig ──

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct LlmConfig {
    pub auxiliary_model: Option<String>,
    pub timeouts: Option<Timeouts>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Timeouts {
    pub first_byte_ms: u64,
    pub idle_ms: u64,
}

impl Default for Timeouts {
    fn default() -> Self { Self { first_byte_ms: 60_000, idle_ms: 120_000 } }
}

impl LlmConfig {
    pub fn timeouts(&self) -> Timeouts { self.timeouts.unwrap_or_default() }
}

/// llm/config 持久化：内存已在调用方锁内改好，此处只负责投递 #core-config。
/// guard 语义：lock().await.clone() 后临时 guard 即释放，不跨 config/set 的 .await 持锁。
pub async fn persist_llm_config(state: &Arc<State>) -> Result<(), LlmError> {
    let cfg = state.config.lock().await.clone();
    let v = serde_json::to_value(&cfg)?;
    rpc::call_config_set(state, LLM_CONFIG_SECTION, v).await
        .map_err(|e| LlmError::Internal(format!("persist llm/config failed: {e}")))?;
    Ok(())
}

// ── 实例 ──

/// 每模型限额（可选）：contextWindow 供 agent 上下文预算，maxOutputTokens 供
/// ChatParams.maxTokens 下发（anthropic 族必填项的显式来源）。缺省均 None——
/// 上下文窗口回落 agent-config 全局 contextWindow，maxTokens 由 adapter 兜底。
/// vision（D2）：本模型是否支持图片输入的**权威声明位**（llm/chat 含图请求的
/// 门控依据；预设仅 UI 预填，落盘即在此）。false 不落 wire（旧配置形状不变）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelLimits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub vision: bool,
}

fn is_false(b: &bool) -> bool { !*b }

#[derive(Debug, Clone)]
pub struct ProviderInstance {
    pub id: String,
    pub protocol: String,
    pub base_url: String,
    /// 预置凭证（当前恒 None：凭证一律经 CredentialStore 从 #core-config 惰性解析）
    pub credential: Option<String>,
    pub models: Vec<String>,
    pub default_model: Option<String>,
    /// 认证方式（anthropic 族）：None = auto（401 自适应降级）；
    /// Some("dual"|"bearer"|"x-api-key") = 锁定（真机验证 OpenCode 须 x-api-key、火山须纯 Bearer）
    pub auth_style: Option<String>,
    /// 每模型限额（键 = models 内的模型 id；孤儿键经 normalize_limits 清理）
    pub model_limits: BTreeMap<String, ModelLimits>,
    /// 缓存标记模式（P1 provider 级）："explicit"|"auto"|"off"——anthropic 族
    /// 请求未带 cacheMode 标记时的回退（协议能力是 provider 属性：anthropic
    /// 端点才有块级断点语义，openai 端点自动前缀缓存无断点概念）
    pub cache_mode: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CustomProvider {
    pub id: String,
    pub protocol: String,
    pub base_url: String,
    #[serde(default)]
    pub models: Vec<String>,
    #[serde(default)]
    pub default_model: Option<String>,
    /// 认证方式：缺省 auto；可选 "dual" | "bearer" | "x-api-key"（仅 anthropic 族生效）
    #[serde(default)]
    pub auth_style: Option<String>,
    /// 每模型限额（可选）：键 = 模型 id → { contextWindow?, maxOutputTokens? }。
    /// 与 models 平行存储（旧配置无此字段 → 空表，wire 形状不变）。
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub model_limits: BTreeMap<String, ModelLimits>,
    /// 缓存标记模式（可选）："explicit"|"auto"|"off"（缺省 auto；仅 anthropic 族
    /// 生效——请求级 cacheMode 标记（agent 全局 promptCache）优先于本值）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_mode: Option<String>,
}

/// 限额表归一：丢孤儿键（模型已从 models 移除）与全空条目（三项全默认），
/// 落盘/入池前统一调用——两条来源（load/upsert）共用一份干净表。
/// vision-only 条目（仅声明视觉能力、无限额）保留。
fn normalize_limits(models: &[String], limits: &BTreeMap<String, ModelLimits>) -> BTreeMap<String, ModelLimits> {
    limits.iter()
        .filter(|(id, l)| models.contains(id)
            && (l.context_window.is_some() || l.max_output_tokens.is_some() || l.vision))
        .map(|(id, l)| (id.clone(), *l))
        .collect()
}

pub struct InstancePool {
    instances: DashMap<String, ProviderInstance>,
    adapters: HashMap<String, Arc<dyn ProtocolAdapter>>,
}

impl Default for InstancePool {
    fn default() -> Self { Self::new() }
}

impl InstancePool {
    pub fn new() -> Self {
        Self {
            instances: DashMap::new(),
            adapters: default_adapters().into_iter()
                .map(|a| (a.protocol().to_string(), a))
                .collect(),
        }
    }

    /// 从 #core-config 装载 custom providers（init 期调用）。
    /// Null = 无存量配置；解析失败 → 空表降级 + warn（重试无益）；
    /// RPC 失败 → Err 供 init 重试循环重试。
    pub async fn load_custom(&self, state: &Arc<State>) -> Result<(), String> {
        let v = rpc::call_config_get(state, PROVIDERS_SECTION).await?;
        if v.is_null() { return Ok(()); }
        match serde_json::from_value::<Vec<CustomProvider>>(v) {
            Ok(list) => {
                for c in list {
                    let model_limits = normalize_limits(&c.models, &c.model_limits);
                    self.instances.insert(c.id.clone(), ProviderInstance {
                        id: c.id, protocol: c.protocol, base_url: c.base_url,
                        credential: None, // 凭证经 CredentialStore 惰性解析
                        models: c.models, default_model: c.default_model,
                        auth_style: c.auth_style, model_limits,
                        cache_mode: c.cache_mode,
                    });
                }
                Ok(())
            }
            Err(e) => {
                tracing::warn!("llm/providers parse degraded (empty table): {}", e);
                Ok(())
            }
        }
    }

    /// 全量实例投影为裸数组整体覆盖写回。
    /// iter 的 RefMulti guard 仅存活于同步 collect 语句内，不跨 .await。
    pub async fn save_custom(&self, state: &Arc<State>) -> Result<(), LlmError> {
        let providers: Vec<CustomProvider> = self.instances.iter()
            .map(|i| CustomProvider {
                id: i.id.clone(), protocol: i.protocol.clone(), base_url: i.base_url.clone(),
                models: i.models.clone(), default_model: i.default_model.clone(),
                auth_style: i.auth_style.clone(),
                cache_mode: i.cache_mode.clone(),
                model_limits: normalize_limits(&i.models, &i.model_limits),
            })
            .collect();
        let v = serde_json::to_value(&providers)?;
        rpc::call_config_set(state, PROVIDERS_SECTION, v).await
            .map_err(|e| LlmError::Internal(format!("persist llm/providers failed: {e}")))?;
        Ok(())
    }

    /// 返回 clone 而非 DashMap Ref guard：guard 会持 shard 读锁直到词法作用域结束，
    /// 调用方持 guard 再调 remove/save_custom 等同 shard 写操作会死锁。
    pub fn get(&self, id: &str) -> Option<ProviderInstance> {
        self.instances.get(id).map(|r| r.clone())
    }

    pub fn adapter(&self, protocol: &str) -> Option<Arc<dyn ProtocolAdapter>> {
        self.adapters.get(protocol).cloned()
    }

    pub fn list(&self) -> Vec<ProviderInstance> {
        self.instances.iter().map(|i| i.clone()).collect()
    }

    pub async fn upsert_custom(&self, state: &Arc<State>, c: CustomProvider) -> Result<(), LlmError> {
        validate_instance_id(&c.id)?;
        if !self.adapters.contains_key(&c.protocol) {
            return Err(LlmError::Internal(format!("unknown protocol: {}", c.protocol)));
        }
        self.instances.insert(c.id.clone(), ProviderInstance {
            id: c.id, protocol: c.protocol, base_url: c.base_url,
            credential: None, models: c.models.clone(), default_model: c.default_model,
            auth_style: c.auth_style,
            cache_mode: c.cache_mode.clone(),
            model_limits: normalize_limits(&c.models, &c.model_limits),
        });
        self.save_custom(state).await
    }

    pub async fn remove(&self, state: &Arc<State>, id: &str) -> Result<(), LlmError> {
        // 注意：不能持有 get 的 Ref 再调 remove（同一 shard 读锁→写锁会死锁），
        // 故 match 只做判定，guard 随 match 结束释放后再 remove。
        if self.instances.get(id).is_none() {
            return Err(LlmError::ProviderNotConfigured(id.into()));
        }
        self.instances.remove(id);
        self.save_custom(state).await?;
        // 连带清理孤儿凭证（幂等删除；失败仅 warn 不阻断 remove 主流程）
        if let Err(e) = state.creds.delete(state, id).await {
            tracing::warn!("orphan credential cleanup for {} degraded: {}", id, e);
        }
        Ok(())
    }

    /// model 路由："provider/model" 精确；裸 model 唯一匹配（含 defaultModel 命中）。
    /// 返回 (实例 id, 模型 id, vision 位)：vision 权威值随实例模型条目落盘（D2），
    /// 未声明（无条目/条目未设）即 false——llm/chat 据此门控含图请求。
    pub fn resolve_model(&self, model: &str) -> Result<(String, String, bool), LlmError> {
        if let Some((inst_id, m)) = model.split_once('/') {
            let inst = self.instances.get(inst_id)
                .ok_or_else(|| LlmError::ProviderNotConfigured(inst_id.into()))?;
            if !inst.models.is_empty() && !inst.models.iter().any(|x| x == m) {
                return Err(LlmError::ModelNotFound(model.into()));
            }
            let vision = inst.model_limits.get(m).map(|l| l.vision).unwrap_or(false);
            return Ok((inst_id.to_string(), m.to_string(), vision));
        }
        let hits: Vec<String> = self.instances.iter()
            .filter(|i| i.models.iter().any(|m| m == model) || i.default_model.as_deref() == Some(model))
            .map(|i| i.id.clone())
            .collect();
        match hits.len() {
            1 => {
                let inst_id = hits.into_iter().next().unwrap();
                let vision = self.instances.get(&inst_id)
                    .and_then(|i| i.model_limits.get(model).map(|l| l.vision))
                    .unwrap_or(false);
                Ok((inst_id, model.to_string(), vision))
            }
            0 => Err(LlmError::ModelNotFound(model.into())),
            _ => Err(LlmError::ModelNotFound(format!("ambiguous model '{model}', use provider/model form"))),
        }
    }
}

/// instanceId 约束 ^[a-z0-9-]+$（同时是凭证 section 路径安全的依据）
pub(crate) fn validate_instance_id(id: &str) -> Result<(), LlmError> {
    if id.is_empty() || !id.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-') {
        return Err(LlmError::Internal(format!("invalid instance id: {id}")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::{mock_state, MockCore};

    fn deepseek() -> CustomProvider {
        CustomProvider {
            id: "deepseek".into(), protocol: "openai".into(),
            base_url: "https://api.deepseek.com".into(),
            models: vec!["deepseek-chat".into(), "deepseek-reasoner".into()],
            default_model: Some("deepseek-chat".into()),
            auth_style: None,
            cache_mode: None,
            model_limits: BTreeMap::new(),
        }
    }

    #[tokio::test]
    async fn crud_roundtrip_and_persistence() {
        let dir = tempfile::tempdir().unwrap();
        let core = MockCore::new();
        let state = mock_state(dir.path().to_path_buf(), &core);

        let mut ds = deepseek();
        ds.auth_style = Some("bearer".into()); // 火山场景锁定认证方式
        state.pool.upsert_custom(&state, ds).await.unwrap();
        assert!(state.pool.get("deepseek").is_some());
        assert_eq!(state.pool.get("deepseek").unwrap().auth_style.as_deref(), Some("bearer"));
        // section 落的是裸数组
        let v = core.section(PROVIDERS_SECTION).expect("section written");
        let arr = v.as_array().unwrap();
        assert_eq!(arr.len(), 1);
        assert_eq!(arr[0]["id"], "deepseek");
        assert_eq!(arr[0]["authStyle"], "bearer");

        // 模拟重启：第二个 State 消费同一 mock sections
        let state2 = mock_state(dir.path().to_path_buf(), &core);
        state2.pool.load_custom(&state2).await.unwrap();
        let inst = state2.pool.get("deepseek").expect("persisted");
        assert_eq!(inst.default_model.as_deref(), Some("deepseek-chat"));

        // remove → section 清空（连带凭证 delete 走 -32001 容忍路径）
        state2.pool.remove(&state2, "deepseek").await.unwrap();
        let v = core.section(PROVIDERS_SECTION).expect("section kept");
        assert_eq!(v.as_array().unwrap().len(), 0);
        let state3 = mock_state(dir.path().to_path_buf(), &core);
        state3.pool.load_custom(&state3).await.unwrap();
        assert!(state3.pool.get("deepseek").is_none());
    }

    #[tokio::test]
    async fn model_limits_roundtrip_and_orphan_cleanup() {
        let dir = tempfile::tempdir().unwrap();
        let core = MockCore::new();
        let state = mock_state(dir.path().to_path_buf(), &core);

        let mut ds = deepseek();
        // deepseek-chat 配了双限额；孤儿键（models 已删的 ghost）与全空条目应被清掉
        ds.model_limits.insert("deepseek-chat".into(), ModelLimits {
            context_window: Some(128_000), max_output_tokens: Some(8_192), vision: false,
        });
        ds.model_limits.insert("deepseek-reasoner".into(), ModelLimits::default());
        ds.model_limits.insert("ghost-model".into(), ModelLimits { context_window: Some(1), max_output_tokens: None, vision: false });
        // vision-only 条目（无限额、仅声明视觉）：保留（D2 声明位可不携限额）
        ds.models.push("deepseek-vl".into());
        ds.model_limits.insert("deepseek-vl".into(), ModelLimits { vision: true, ..Default::default() });
        state.pool.upsert_custom(&state, ds).await.unwrap();

        let v = core.section(PROVIDERS_SECTION).expect("section written");
        let entry = &v.as_array().unwrap()[0];
        assert_eq!(entry["modelLimits"]["deepseek-chat"]["contextWindow"], 128_000);
        assert_eq!(entry["modelLimits"]["deepseek-chat"]["maxOutputTokens"], 8_192);
        assert!(entry["modelLimits"]["deepseek-chat"].get("vision").is_none(), "vision=false 不落盘");
        assert!(entry["modelLimits"].get("deepseek-reasoner").is_none(), "全空条目不落盘");
        assert!(entry["modelLimits"].get("ghost-model").is_none(), "孤儿键被清理");
        assert_eq!(entry["modelLimits"]["deepseek-vl"]["vision"], true, "vision-only 条目保留");

        // 重启装载：限额 + vision 位随实例还原
        let state2 = mock_state(dir.path().to_path_buf(), &core);
        state2.pool.load_custom(&state2).await.unwrap();
        let inst = state2.pool.get("deepseek").unwrap();
        assert_eq!(inst.model_limits.get("deepseek-chat").copied(),
            Some(ModelLimits { context_window: Some(128_000), max_output_tokens: Some(8_192), vision: false }));
        assert_eq!(inst.model_limits.get("deepseek-vl").copied(),
            Some(ModelLimits { vision: true, ..Default::default() }));
    }

    #[test]
    fn resolve_model_exposes_vision_bit() {
        // D2：vision 权威值随实例模型条目（model_limits），resolve_model 透出；
        // 无条目/未声明 → false（llm/chat 门控据此拒绝含图请求）
        let pool = InstancePool::new();
        pool.instances.insert("glm".into(), ProviderInstance {
            id: "glm".into(), protocol: "openai".into(), base_url: "https://x".into(),
            credential: None, models: vec!["glm-5.3-flash".into(), "glm-5.3".into()],
            default_model: Some("glm-5.3-flash".into()),
            auth_style: None,
            cache_mode: None,
            model_limits: [
                ("glm-5.3-flash".to_string(), ModelLimits { vision: true, ..Default::default() }),
            ].into_iter().collect(),
        });
        let (inst, model, vision) = pool.resolve_model("glm/glm-5.3-flash").unwrap();
        assert_eq!((inst.as_str(), model.as_str(), vision), ("glm", "glm-5.3-flash", true));
        // 裸名唯一匹配 + 未声明 vision → false
        let (_, _, vision) = pool.resolve_model("glm-5.3").unwrap();
        assert!(!vision);
    }

    #[test]
    fn model_route_prefixed_and_unique_default() {
        let pool = InstancePool::new();
        pool.instances.insert("anthropic".into(), ProviderInstance {
            id: "anthropic".into(), protocol: "anthropic".into(), base_url: "https://api.anthropic.com".into(),
            credential: None, models: vec!["claude-sonnet-4.5".into()], default_model: Some("claude-sonnet-4.5".into()),
            auth_style: None, model_limits: BTreeMap::new(),
            cache_mode: None,
        });
        pool.instances.insert("deepseek".into(), ProviderInstance {
            id: "deepseek".into(), protocol: "openai".into(), base_url: "https://api.deepseek.com".into(),
            credential: None, models: vec!["deepseek-chat".into()], default_model: None,
            auth_style: None, model_limits: BTreeMap::new(),
            cache_mode: None,
        });
        let (inst, model, _) = pool.resolve_model("deepseek/deepseek-chat").unwrap();
        assert_eq!(inst, "deepseek");
        assert_eq!(model, "deepseek-chat");
        let (inst, model, _) = pool.resolve_model("claude-sonnet-4.5").unwrap(); // 唯一匹配
        assert_eq!(inst, "anthropic");
        assert_eq!(model, "claude-sonnet-4.5");
        assert!(pool.resolve_model("ghost/x").is_err());
    }

    #[tokio::test]
    #[ignore] // 慢速：5s RPC 超时路径（手工/CI 全量跑）
    async fn load_custom_timeout_no_panic() {
        let dir = tempfile::tempdir().unwrap();
        let core = MockCore::new();
        let state = mock_state(dir.path().to_path_buf(), &core);
        core.black_hole.store(true, std::sync::atomic::Ordering::SeqCst);
        // 超时上抛（供 init 重试/降级），不 panic
        let r = state.pool.load_custom(&state).await;
        assert!(matches!(r, Err(e) if e.contains("timeout")));
    }
}
