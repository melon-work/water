// ── 存量迁移：data/water 旧自管三件 → #core-config private ──
// 每个 set 成功后立即 rename 为 <原名>.migrated（rename 即幂等标记，二跑零 set）。
// 解析失败/非法 id：warn + rename（数据留档手工恢复，不 panic 不死循环重试）。

use std::path::Path;
use std::sync::Arc;

use serde::Deserialize;

use crate::credentials::{credential_section, CredentialFile};
use crate::instances::{validate_instance_id, CustomProvider, LlmConfig, LLM_CONFIG_SECTION, PROVIDERS_SECTION};
use crate::rpc;
use crate::State;

/// 旧 providers.json 包裹形状（迁移解包用，新存储为裸数组）
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LegacyProvidersFile {
    #[serde(default)]
    providers: Vec<CustomProvider>,
}

/// 迁移入口：llm-config.json → providers.json → credentials/*.json（顺序无依赖，逐个独立推进）
pub async fn run_migration(state: &Arc<State>) -> Result<(), String> {
    migrate_llm_config(state).await?;
    migrate_providers(state).await?;
    migrate_credentials(state).await?;
    Ok(())
}

async fn migrate_llm_config(state: &Arc<State>) -> Result<(), String> {
    let path = state.data_dir.join("llm-config.json");
    if !path.exists() { return Ok(()); }
    let cfg: LlmConfig = match read_and_parse(&path) {
        Ok(v) => v,
        Err(()) => return Ok(()), // 解析失败已 warn + rename 留档
    };
    let v = serde_json::to_value(&cfg).map_err(|e| e.to_string())?;
    rpc::call_config_set(state, LLM_CONFIG_SECTION, v).await?;
    rename_migrated(&path); // 成功后才标记（失败不 rename，供上层重试）
    Ok(())
}

async fn migrate_providers(state: &Arc<State>) -> Result<(), String> {
    let path = state.data_dir.join("providers.json");
    if !path.exists() { return Ok(()); }
    let content = match std::fs::read_to_string(&path) {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!("legacy file {} read failed: {}", path.display(), e);
            rename_migrated(&path);
            return Ok(());
        }
    };
    // 旧形状 {"providers":[...]} 解包；兼容已是裸数组的手工文件
    let providers: Vec<CustomProvider> =
        match serde_json::from_str::<LegacyProvidersFile>(&content).map(|f| f.providers) {
            Ok(list) => list,
            Err(wrapped_err) => match serde_json::from_str::<Vec<CustomProvider>>(&content) {
                Ok(list) => list,
                Err(_) => {
                    tracing::warn!("legacy providers.json parse failed, archiving: {}", wrapped_err);
                    rename_migrated(&path);
                    return Ok(());
                }
            },
        };
    let v = serde_json::to_value(&providers).map_err(|e| e.to_string())?;
    rpc::call_config_set(state, PROVIDERS_SECTION, v).await?;
    rename_migrated(&path);
    Ok(())
}

async fn migrate_credentials(state: &Arc<State>) -> Result<(), String> {
    let dir = state.creds.dir.clone();
    let Ok(entries) = std::fs::read_dir(&dir) else { return Ok(()) };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") { continue; }
        let Some(id) = path.file_stem().and_then(|s| s.to_str()).map(str::to_string) else { continue };
        // 非法 instanceId 不能作 section 路径：warn + rename 跳过（防重启循环；内容不外泄）
        if validate_instance_id(&id).is_err() {
            tracing::warn!("legacy credential with invalid instance id skipped: {}", id);
            rename_migrated(&path);
            continue;
        }
        let cred: CredentialFile = match read_and_parse(&path) {
            Ok(v) => v,
            Err(()) => continue, // 解析失败已 warn + rename 留档
        };
        let section = credential_section(&id);
        let v = serde_json::to_value(&cred).map_err(|e| e.to_string())?;
        rpc::call_config_set(state, &section, v.clone()).await?;
        // 回读比对 apiKey 一致后再 rename（闭合 config/set 落盘 spawn 异步窗口；只比对不打印内容）
        match rpc::call_config_get(state, &section).await {
            Ok(got) if got.get("apiKey") == v.get("apiKey") => { rename_migrated(&path); }
            Ok(_) => {
                tracing::warn!("legacy credential {} verify mismatch, will retry", id);
                return Err(format!("credential migrate verify mismatch: {id}"));
            }
            Err(e) => return Err(e), // 回读失败 → 未 rename，供上层重试
        }
    }
    Ok(())
}

/// 读取并解析为 T；解析失败/读取失败 warn + rename 留档后返回 Err(())
fn read_and_parse<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<T, ()> {
    match std::fs::read_to_string(path) {
        Ok(content) => match serde_json::from_str(&content) {
            Ok(v) => Ok(v),
            Err(e) => {
                tracing::warn!("legacy file {} parse failed, archiving: {}", path.display(), e);
                rename_migrated(path);
                Err(())
            }
        },
        Err(e) => {
            tracing::warn!("legacy file {} read failed: {}", path.display(), e);
            rename_migrated(path);
            Err(())
        }
    }
}

/// 改名归档为 <原名>.migrated：rename 即"已处理"幂等标记
fn rename_migrated(path: &Path) {
    let mut name = path.as_os_str().to_os_string();
    name.push(".migrated");
    if let Err(e) = std::fs::rename(path, std::path::PathBuf::from(&name)) {
        tracing::warn!("migrate rename {} failed: {}", path.display(), e);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::{mock_state, MockCore};
    use std::fs;
    use std::sync::atomic::Ordering;

    fn deepseek_json() -> String {
        r#"{"id":"deepseek","protocol":"openai","baseUrl":"https://api.deepseek.com","models":["deepseek-chat"],"defaultModel":"deepseek-chat"}"#.into()
    }

    /// 预置旧三件（llm-config.json + providers.json 包裹形状 + credentials/deepseek.json）
    fn seed_legacy(dir: &Path) {
        fs::write(dir.join("llm-config.json"),
            r#"{"auxiliaryModel":"m1","timeouts":{"firstByteMs":30000,"idleMs":60000}}"#).unwrap();
        fs::write(dir.join("providers.json"), format!(r#"{{"providers":[{}]}}"#, deepseek_json())).unwrap();
        fs::create_dir_all(dir.join("credentials")).unwrap();
        fs::write(dir.join("credentials").join("deepseek.json"), r#"{"apiKey":"sk-x"}"#).unwrap();
    }

    #[tokio::test]
    async fn migration_full_and_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        seed_legacy(dir.path());
        let core = MockCore::new();
        let state = mock_state(dir.path().to_path_buf(), &core);

        run_migration(&state).await.unwrap();

        // 三件全迁入（providers 解包为裸数组）
        assert_eq!(core.section(LLM_CONFIG_SECTION).unwrap()["auxiliaryModel"], "m1");
        assert_eq!(core.section(LLM_CONFIG_SECTION).unwrap()["timeouts"]["firstByteMs"], 30000);
        let arr = core.section(PROVIDERS_SECTION).unwrap();
        assert_eq!(arr.as_array().unwrap().len(), 1);
        assert_eq!(arr[0]["id"], "deepseek");
        assert_eq!(core.section("llm/credentials/deepseek").unwrap()["apiKey"], "sk-x");
        // 旧文件全部改名
        assert!(dir.path().join("llm-config.json.migrated").exists());
        assert!(dir.path().join("providers.json.migrated").exists());
        assert!(dir.path().join("credentials").join("deepseek.json.migrated").exists());

        // 幂等：二跑 set_calls 零增量
        let before = core.set_calls.load(Ordering::SeqCst);
        run_migration(&state).await.unwrap();
        assert_eq!(core.set_calls.load(Ordering::SeqCst), before);
    }

    #[tokio::test]
    async fn migration_bare_array_providers_compatible() {
        // 已是裸数组的手工 providers.json 也能迁
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("providers.json"), format!("[{}]", deepseek_json())).unwrap();
        let core = MockCore::new();
        let state = mock_state(dir.path().to_path_buf(), &core);
        run_migration(&state).await.unwrap();
        assert_eq!(core.section(PROVIDERS_SECTION).unwrap().as_array().unwrap().len(), 1);
        assert!(dir.path().join("providers.json.migrated").exists());
    }

    #[tokio::test]
    async fn migration_corrupt_and_invalid_id_archived() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("llm-config.json"), "{corrupt").unwrap();
        fs::create_dir_all(dir.path().join("credentials")).unwrap();
        fs::write(dir.path().join("credentials").join("Bad_Id.json"), r#"{"apiKey":"k"}"#).unwrap();
        let core = MockCore::new();
        let state = mock_state(dir.path().to_path_buf(), &core);

        run_migration(&state).await.unwrap(); // 不 panic
        // 损坏/非法 id 文件归档留档，不进 sections
        assert!(dir.path().join("llm-config.json.migrated").exists());
        assert!(dir.path().join("credentials").join("Bad_Id.json.migrated").exists());
        assert!(core.section("llm/credentials/Bad_Id").is_none());
        assert!(core.section(LLM_CONFIG_SECTION).is_none());
    }
}
