// ── 自定义工具持久化（data/water/tools/custom.json 快照 + 启动重放）──
// 照 water-mcp ConfigStore（mcp-servers.json）先例：tmp+rename 原子写。
// registry 是进程内存态（重启即空）——快照是 custom 组的恢复源：
//   tools/register(source=custom) 成功 → 落盘；tools/unregister → 写空集；
//   启动 spawn 读盘 → registry.register("custom", tools)（失败 warn 不阻塞）。

use crate::protocol::ToolDescriptor;

/// custom.json 读写（{"tools":[ToolDescriptor...]}，camelCase 与 wire 同形）
pub struct CustomStore {
    file: std::path::PathBuf,
}

impl CustomStore {
    pub fn new(data_dir: &std::path::Path) -> Self {
        Self {
            file: data_dir.join("tools").join("custom.json"),
        }
    }

    /// 读盘（缺文件/坏 JSON/条目解析失败 → 空集；坏条目逐个跳过不整体失败）
    pub fn load(&self) -> Vec<ToolDescriptor> {
        std::fs::read_to_string(&self.file)
            .ok()
            .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok())
            .and_then(|v| {
                v["tools"].as_array().map(|a| {
                    a.iter()
                        .filter_map(|t| serde_json::from_value::<ToolDescriptor>(t.clone()).ok())
                        .collect()
                })
            })
            .unwrap_or_default()
    }

    /// 原子写（tmp+rename；serde 失败/IO 失败 → Err 由调用方决定告警面）
    pub fn save(&self, tools: &[ToolDescriptor]) -> Result<(), String> {
        if let Some(parent) = self.file.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let tmp = self.file.with_extension("tmp");
        std::fs::write(
            &tmp,
            serde_json::to_string_pretty(&serde_json::json!({ "tools": tools }))
                .map_err(|e| e.to_string())?,
        )
        .map_err(|e| e.to_string())?;
        std::fs::rename(&tmp, &self.file).map_err(|e| e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{CustomExecution, Risk, RiskDecl};
    use serde_json::json;

    fn mk_custom(name: &str) -> ToolDescriptor {
        ToolDescriptor {
            name: name.into(),
            description: "自定义透传".into(),
            parameters_schema: json!({"type":"object"}),
            risk: RiskDecl {
                level: Risk::C,
                refineable: true,
            },
            effect: crate::protocol::Effect::Mutating,
            source: "custom".into(),
            version: "0.1.0".into(),
            execution: Some(CustomExecution {
                target: "#core-fs".into(),
                method: "fs/readFile".into(),
            }),
            audience: crate::protocol::Audience::All,
        }
    }

    /// 持久化 roundtrip：写盘 → 读盘 → register 重放等价（tmpfile）
    #[test]
    fn custom_persistence_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let store = CustomStore::new(dir.path());
        let tools = vec![mk_custom("custom_read"), mk_custom("custom_stat")];
        store.save(&tools).unwrap();
        let loaded = store.load();
        assert_eq!(loaded.len(), 2);
        assert_eq!(loaded[0].name, "custom_read");
        assert_eq!(
            loaded[0].execution, tools[0].execution,
            "execution 绑定随快照往返"
        );

        // 重放：读盘内容经 register 全量入表（registry 侧同口径校验应通过）
        let reg = crate::registry::Registry::new();
        let v = reg.register("custom", loaded).unwrap();
        assert_eq!(v, 1);
        assert!(reg.has("custom_read") && reg.has("custom_stat"));

        // 注销路径：写空集 → 读盘空 → 重放跳过（register 拒空列表）
        store.save(&[]).unwrap();
        assert!(store.load().is_empty());
    }

    /// 缺文件/坏 JSON → 空集（启动重放不 panic）
    #[test]
    fn custom_store_missing_or_corrupt_yields_empty() {
        let dir = tempfile::tempdir().unwrap();
        let store = CustomStore::new(dir.path());
        assert!(store.load().is_empty(), "缺文件 → 空集");
        std::fs::create_dir_all(dir.path().join("tools")).unwrap();
        std::fs::write(dir.path().join("tools").join("custom.json"), "not-json").unwrap();
        assert!(store.load().is_empty(), "坏 JSON → 空集");
    }
}
