// ── 凭证保管：#core-config private（唯一来源，配置页管理）──
// 密钥内容不进日志、不进通知 payload、不回传前端（write-only RPC 面）。

use std::path::PathBuf;
use std::sync::Arc;

use dashmap::DashMap;
use serde::{Deserialize, Serialize};

use crate::model::LlmError;
use crate::rpc;
use crate::State;

/// 凭证 section：每实例一个（instanceId 已被 validate_instance_id 约束 ^[a-z0-9-]+$，
/// 天然过 #core-config 的 section 路径安全校验）
pub(crate) fn credential_section(instance_id: &str) -> String {
    format!("llm/credentials/{instance_id}")
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CredentialFile {
    pub api_key: String,
}

pub struct CredentialStore {
    /// 旧 data/water/credentials 目录（仅迁移期 run_migration 读旧文件用，运行时不读盘）
    pub dir: PathBuf,
    /// 进程内缓存：None = 已知未配置（防重复 miss RPC）
    cache: DashMap<String, Option<String>>,
}

impl CredentialStore {
    pub fn new() -> Self {
        Self { dir: PathBuf::new(), cache: DashMap::new() }
    }

    /// 迁移期保留：记录旧凭证目录位置
    pub fn with_dir(dir: PathBuf) -> Self {
        Self { dir, cache: DashMap::new() }
    }

    /// 实例凭证（#core-config private，惰性解析）。
    /// DashMap 纪律：先 clone 出缓存值再跨 .await，不持 Ref guard。
    pub async fn get(&self, state: &Arc<State>, instance_id: &str) -> Option<String> {
        if let Some(cached) = self.cache.get(instance_id).map(|r| r.clone()) {
            return cached;
        }
        let loaded = match rpc::call_config_get(state, &credential_section(instance_id)).await {
            Ok(v) if !v.is_null() => serde_json::from_value::<CredentialFile>(v).ok()
                .map(|f| f.api_key)
                .filter(|k| !k.is_empty()),
            Ok(_) => None,
            Err(e) => {
                // 装载失败按未配置降级；不写缓存以便下次重试
                tracing::warn!("credential load for instance {} degraded: {}", instance_id, e);
                return None;
            }
        };
        self.cache.insert(instance_id.to_string(), loaded.clone());
        loaded
    }

    pub async fn set(&self, state: &Arc<State>, instance_id: &str, api_key: &str) -> Result<(), LlmError> {
        let v = serde_json::to_value(CredentialFile { api_key: api_key.to_string() })?;
        rpc::call_config_set(state, &credential_section(instance_id), v).await
            .map_err(|e| LlmError::Internal(format!("persist credential failed: {e}")))?;
        // 缓存与存储同步：空 key 语义等同未配置（与 get 的 filter 行为一致）
        let cached = if api_key.is_empty() { None } else { Some(api_key.to_string()) };
        self.cache.insert(instance_id.to_string(), cached);
        Ok(())
    }

    /// 幂等删除：-32001 已在 rpc 层容忍为 Ok；错误信息不含 key 内容
    pub async fn delete(&self, state: &Arc<State>, instance_id: &str) -> Result<(), LlmError> {
        rpc::call_config_delete(state, &credential_section(instance_id)).await
            .map_err(|e| LlmError::Internal(format!("delete credential failed: {e}")))?;
        self.cache.remove(instance_id);
        Ok(())
    }
}

impl Default for CredentialStore {
    fn default() -> Self { Self::new() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::{mock_state, MockCore};

    #[tokio::test]
    async fn credential_set_get_delete_roundtrip_and_cache() {
        let dir = tempfile::tempdir().unwrap();
        let core = MockCore::new();
        let state = mock_state(dir.path().to_path_buf(), &core);

        // 未配置 → None（首查后缓存 None）
        assert!(state.creds.get(&state, "deepseek").await.is_none());

        state.creds.set(&state, "deepseek", "sk-xxx").await.unwrap();
        assert_eq!(state.creds.get(&state, "deepseek").await.as_deref(), Some("sk-xxx"));
        // section 形状 {"apiKey": "..."}
        let v = core.section(&credential_section("deepseek")).expect("section written");
        assert_eq!(v["apiKey"], "sk-xxx");

        // cache 行为：宿主不应答（black_hole）后仍命中缓存，不重复 miss RPC
        core.black_hole.store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(state.creds.get(&state, "deepseek").await.as_deref(), Some("sk-xxx"));
        core.black_hole.store(false, std::sync::atomic::Ordering::SeqCst);

        state.creds.delete(&state, "deepseek").await.unwrap();
        assert!(state.creds.get(&state, "deepseek").await.is_none());
        assert!(core.section(&credential_section("deepseek")).is_none()); // section 已删
    }

    #[tokio::test]
    async fn credential_delete_missing_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let core = MockCore::new();
        let state = mock_state(dir.path().to_path_buf(), &core);
        // section 不存在（mock 返回 -32001）→ 容忍为 Ok
        state.creds.delete(&state, "ghost").await.unwrap();
    }
}
