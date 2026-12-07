// ── preset 注册表（未公开的设计文档 §4.2/§5 + 贡献契约 §1 presets/ 扩展点）──
// M2.5：code preset 由 context 内置迁 water-agent 贡献（contributes/presets/），
// context 侧零预设——只拥有注册表 + 装配解析 + 管道（§0 原则）。
// 聚合形态照 water-tools/contrib.rs 与 water-agent/agent_registry.rs 先例：
// 启动基线（5 次退避重试）+ plugin/stateChanged 重聚 + 延迟兜底；
// 供给失败保留现表（warn 降级不阻塞）；装载失败单条目跳过 + warn。

use std::sync::atomic::Ordering;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::State;

/// preset 条目（contributes/presets/<name>.json——契约 §2.4 schema）
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PresetEntry {
    /// preset 名（文件名主干；context/build `preset` 字段引用名）
    pub name: String,
    pub version: String,
    #[serde(default)]
    pub description: String,
    /// 完整装配（Assembly serde 形态——缺省字段取 Assembly::default()）
    #[serde(default)]
    pub assembly: crate::assembly::Assembly,
    /// 可调槽位声明（§4.2 tunables——未声明键调用侧拒绝，§6 规则 5）
    #[serde(default)]
    pub tunables: Vec<TunableDecl>,
    /// 贡献者实体（装载时从 contributor 注入——不可自报）
    #[serde(skip)]
    pub contributor: String,
}

/// tunable 槽位声明（契约 §2.4：name/type/default/appliesTo 格式定死）
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TunableDecl {
    pub name: String,
    /// "number" | "boolean" | "string[]"
    #[serde(rename = "type")]
    pub r#type: String,
    /// 缺省值（配置页表单初值；类型须与 type 一致）
    pub default: Value,
    /// 作用路径（相对 assembly 的点路径，如 "sections.agentsMdCap"）
    pub applies_to: String,
}

/// setter 槽位表：name → 实现类型（装载期校验声明与实现一致——
/// 防"声明了无 setter 绑定的槽位"在 build 时才爆；assembly.rs apply_params 同名实现）
pub const TUNABLE_SETTERS: &[(&str, &str)] = &[
    ("systemBudget", "number"),
    ("historyFloor", "number"),
    ("agentsMdCap", "number"),
    ("keepLastDiv", "number"),
    ("keepLastMin", "number"),
    ("agingK", "number"),
    ("agingMinTokens", "number"),
    ("anchorThresholdPct", "number"),
    ("shrinkPerMille", "number"),
    ("skillsEnabled", "boolean"),
    ("memoryEnabled", "boolean"),
    ("summarizer", "boolean"),
    ("agingTools", "string[]"),
    // 未公开的设计文档 §4.2：项目指令文件候选（空数组合法=跳过该段）
    ("instructionFiles", "string[]"),
];

impl PresetEntry {
    /// 条目校验（装载期；非法拒装不拒启动——照贡献点框架纪律）
    pub fn validate(&self, id: &str) -> Result<(), String> {
        if self.name != id {
            return Err(format!("主干不一致（id={id}, name={}）——一 preset 一 json，名与文件名主干一致", self.name));
        }
        if self.version.is_empty() {
            return Err("version is required".into());
        }
        let mut seen = std::collections::BTreeSet::new();
        for t in &self.tunables {
            let Some((_, expect_ty)) = TUNABLE_SETTERS.iter().find(|(n, _)| *n == t.name) else {
                return Err(format!("tunable '{}' 无 setter 绑定（在册槽位见 assembly.rs TUNABLE_SETTERS）", t.name));
            };
            if t.r#type != *expect_ty {
                return Err(format!("tunable '{}' 声明 type={}（setter 实现为 {}）", t.name, t.r#type, expect_ty));
            }
            if !seen.insert(t.name.as_str()) {
                return Err(format!("tunable '{}' 重复声明", t.name));
            }
            // instructionFiles 槽位的 default 须为合法路径（声明与装配同一卫生防线）
            if t.name == "instructionFiles" {
                let files = t.default.as_array().ok_or_else(|| {
                    format!("tunable 'instructionFiles' 的 default 须为字符串数组")
                })?;
                let files: Vec<String> = files
                    .iter()
                    .map(|x| x.as_str().unwrap_or_default().to_string())
                    .collect();
                crate::project_instructions::validate_instruction_files(&files)
                    .map_err(|e| format!("tunable 'instructionFiles' 的 default {e}"))?;
            }
        }
        // 装配自带的指令文件候选同样须合法（坏 preset 装载期即拒）
        crate::project_instructions::validate_instruction_files(&self.assembly.sections.instruction_files)
            .map_err(|e| format!("assembly.sections.instructionFiles {e}"))?;
        Ok(())
    }
}

/// 解析 info/contributions{extensionPoint:"presets"} 响应（纯函数，单测注入合成响应）。
/// 返回 (entries, skipped)——仅吸收 state==Running 的贡献者（声明≠存活）；
/// 条目校验：id==文件名主干、schema validate、撞名拒绝（先注册者胜——全量替换语义下同批取首）。
pub fn parse_contributions(resp: &Value) -> (Vec<PresetEntry>, usize) {
    let contribs = resp.get("contributions").and_then(|v| v.as_array()).cloned().unwrap_or_default();
    let mut entries = Vec::new();
    let mut skipped = 0usize;
    for c in &contribs {
        let contributor = c.get("contributor").and_then(|v| v.as_str()).unwrap_or("");
        let state = c.get("state").and_then(|v| v.as_str()).unwrap_or("");
        if contributor.is_empty() || state != "Running" {
            continue;
        }
        for e in c.get("entries").and_then(|v| v.as_array()).cloned().unwrap_or_default() {
            let id = e.get("id").and_then(|v| v.as_str()).unwrap_or("");
            let content = e.get("content").and_then(|v| v.as_str()).unwrap_or("");
            match serde_json::from_str::<PresetEntry>(content) {
                Ok(mut p) => {
                    if let Err(err) = p.validate(id) {
                        tracing::warn!("#water-context: preset '{}' 校验失败，跳过: {}", id, err);
                        skipped += 1;
                        continue;
                    }
                    if entries.iter().any(|x: &PresetEntry| x.name == p.name) {
                        tracing::warn!("#water-context: preset 撞名拒装（'{}'，先注册者胜，§6）", p.name);
                        skipped += 1;
                        continue;
                    }
                    p.contributor = contributor.to_string();
                    entries.push(p);
                }
                Err(err) => {
                    tracing::warn!("#water-context: preset '{}' 解析失败，跳过: {}", id, err);
                    skipped += 1;
                }
            }
        }
    }
    (entries, skipped)
}

/// preset 注册表读快照（读锁内克隆；调用方不得持锁跨 await）
pub fn presets_snapshot(state: &Arc<State>) -> std::collections::BTreeMap<String, PresetEntry> {
    state.presets.read().map(|m| m.clone()).unwrap_or_default()
}

/// 按名取 preset
pub fn get_preset(state: &Arc<State>, name: &str) -> Option<PresetEntry> {
    state.presets.read().ok()?.get(name).cloned()
}

/// 全量换注册表（撞名在 parse 阶段已拒）；变更则 registryVersion 递增（§7：段注册表 +
/// preset 注册表任一变更递增——共享计数器）。写锁内整表原子替换（无 clear/insert
/// 撕裂窗口）。返回是否变更。
pub fn install(state: &Arc<State>, entries: Vec<PresetEntry>) -> bool {
    let mut next: std::collections::BTreeMap<String, PresetEntry> = std::collections::BTreeMap::new();
    for e in entries {
        next.insert(e.name.clone(), e);
    }
    let changed = {
        let Ok(mut w) = state.presets.write() else { return false };
        if *w == next {
            false
        } else {
            *w = next;
            true
        }
    };
    if changed {
        let v = state.registry_version.fetch_add(1, Ordering::SeqCst) + 1;
        tracing::info!("#water-context: preset 注册表变更 → registryVersion={}（在册: {}）", v,
            presets_snapshot(state).keys().cloned().collect::<Vec<_>>().join(", "));
    }
    changed
}

/// 拉取并装载一次（供给失败保留现表；Ok = 当前在册 preset 数）。
/// 调用方负责串行化（aggregate::reaggregate_all 持 reaggregate_lock）。
pub async fn reaggregate(state: &Arc<State>) -> Result<usize, String> {
    let resp = crate::rpc::call_plugin_rpc(
        state, "#core-info", "info/contributions",
        json!({ "extensionPoint": "presets" }), 3,
    ).await?;
    let (entries, skipped) = parse_contributions(&resp);
    if skipped > 0 {
        tracing::warn!("#water-context: 本轮 preset 聚合跳过 {} 条（见上）", skipped);
    }
    install(state, entries);
    state.presets_hydrated.store(true, Ordering::Release);
    Ok(presets_snapshot(state).len())
}

/// 启动基线（5 次退避重试照 water-tools contrib.rs 先例——#core-info start_order=1
/// 远早于本插件 114，首试即成的预期路径，重试只兜启动竞态）。
/// 追加 10s 延迟兜底：唯一在册贡献者 water-agent（start_order=120）晚于本插件启动，
/// stateChanged 通知可能在基线窗口内被错过（读循环竞态——water-tools A2b 实测同款）。
/// presets 与 sections 同一任务串行重聚（共享 reaggregate_lock）。
pub fn spawn_baseline(state: &Arc<State>) {
    let st = state.clone();
    tokio::spawn(async move {
        for attempt in 0..5 {
            tokio::time::sleep(std::time::Duration::from_secs(1 + attempt)).await;
            match crate::aggregate::reaggregate_all(&st).await {
                Ok((p, s)) => {
                    tracing::info!("#water-context: 贡献基线就位（{} preset / {} 段在册）", p, s);
                    break;
                }
                Err(e) => tracing::warn!("贡献基线重试 {}/5: {}", attempt + 1, e),
            }
        }
        // 延迟兜底重聚（晚启贡献者入表）
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        match crate::aggregate::reaggregate_all(&st).await {
            Ok((p, s)) => tracing::info!("#water-context: 延迟兜底重聚完成（{} preset / {} 段）", p, s),
            Err(e) => tracing::warn!("#water-context: 延迟兜底重聚失败: {}", e),
        }
    });
}

/// capabilities 的 presets 数组（§5/§10 验收；与 sections 输出风格对齐——
/// 元数据对象数组，按名排序保稳定；assembly 全量不入列，配置面消费 tunables）
pub fn capabilities_entries(state: &Arc<State>) -> Vec<Value> {
    presets_snapshot(state).values().map(|p| {
        json!({
            "name": p.name,
            "contributor": p.contributor,
            "version": p.version,
            "description": p.description,
            "assembly": p.assembly,
            "tunables": p.tunables,
        })
    }).collect()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use serde_json::json;

    /// 真实贡献目录（../water-agent/contributes/presets/*.json）构造供给响应
    fn contributions_from_real_dir() -> Value {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "\\..\\water-agent\\contributes\\presets");
        let mut entries_json = Vec::new();
        for e in std::fs::read_dir(dir).unwrap().flatten() {
            let path = e.path();
            if path.extension().map(|x| x == "json").unwrap_or(false) {
                let id = path.file_stem().unwrap().to_string_lossy().to_string();
                let content = std::fs::read_to_string(&path).unwrap();
                entries_json.push(json!({ "id": id, "content": content }));
            }
        }
        json!({ "contributions": [
            { "contributor": "#water-agent", "state": "Running", "entries": entries_json },
        ]})
    }

    /// 真实 code.json 装载 → 注册表（assembly.rs 等价性测试共用）
    pub(crate) fn code_preset_registry() -> std::collections::BTreeMap<String, PresetEntry> {
        let (entries, skipped) = parse_contributions(&contributions_from_real_dir());
        assert_eq!(skipped, 0, "出厂 code.json 装载零跳过");
        let mut reg = std::collections::BTreeMap::new();
        for e in entries {
            reg.insert(e.name.clone(), e);
        }
        reg
    }

    /// 真实贡献目录装载：code 一条、装配逐字段 = Assembly::default()、13 槽位声明
    #[test]
    fn factory_code_preset_loads_from_real_dir() {
        let reg = code_preset_registry();
        assert_eq!(reg.len(), 1, "M2.5 出厂仅 code 一条");
        let p = reg.get("code").unwrap();
        assert_eq!(p.contributor, "#water-agent");
        assert_eq!(p.version, "1.0.0");
        assert_eq!(p.assembly, crate::assembly::Assembly::default(),
            "code.json 装载装配须与 Assembly::default() 逐字段相等（等价性红线）");
        assert_eq!(p.tunables.len(), 14, "14 个 tunable 槽位（M1 白名单全集 13 + instructionFiles）");
        let names: Vec<&str> = p.tunables.iter().map(|t| t.name.as_str()).collect();
        for n in ["systemBudget", "skillsEnabled", "agingTools", "instructionFiles"] {
            assert!(names.contains(&n), "槽位 {n} 须声明（explore/review 覆写依赖）");
        }
        // default 值与装配缺省一致（抽样四型）
        let t = p.tunables.iter().find(|t| t.name == "systemBudget").unwrap();
        assert_eq!(t.default, json!(3500));
        assert_eq!(t.applies_to, "budget.system");
        let t = p.tunables.iter().find(|t| t.name == "memoryEnabled").unwrap();
        assert_eq!(t.default, json!(true));
        let t = p.tunables.iter().find(|t| t.name == "agingTools").unwrap();
        assert_eq!(t.default, json!(["read", "glob", "grep"]));
        let t = p.tunables.iter().find(|t| t.name == "instructionFiles").unwrap();
        assert_eq!(t.default, json!(["AGENTS.md"]));
        assert_eq!(t.applies_to, "sections.instructionFiles");
    }

    /// 坏路径 preset 装载期即拒：装配自带 ../、tunable default 含绝对路径
    #[test]
    fn preset_with_bad_instruction_files_is_rejected_at_load() {
        let resp = json!({ "contributions": [
            { "contributor": "#water-agent", "state": "Running", "entries": [
                { "id": "escape", "content":
                    r#"{"name":"escape","version":"1","assembly":{"sections":{"instructionFiles":["../secret.md"]}}}"# },
                { "id": "absdefault", "content":
                    r#"{"name":"absdefault","version":"1","assembly":{},"tunables":[{"name":"instructionFiles","type":"string[]","default":["C:\\x.md"],"appliesTo":"sections.instructionFiles"}]}"# },
                { "id": "emptyok", "content":
                    r#"{"name":"emptyok","version":"1","assembly":{"sections":{"instructionFiles":[]}}}"# },
            ]},
        ]});
        let (entries, skipped) = parse_contributions(&resp);
        assert_eq!(skipped, 2, "两条坏路径 preset 跳过");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].name, "emptyok", "空数组合法");
    }

    /// 校验矩阵：主干不一致 / 非 Running / 坏 JSON / 无 setter 槽位 / 类型错配 / 撞名 均跳过
    #[test]
    fn parse_contributions_skips_invalid() {
        let good = r#"{"name":"ok","version":"1.0.0","assembly":{},"tunables":[]}"#;
        let resp = json!({ "contributions": [
            { "contributor": "#water-agent", "state": "Stopped",
              "entries": [{ "id": "code", "content": good }] },        // 非 Running → 整体跳过
            { "contributor": "#water-agent", "state": "Running", "entries": [
                { "id": "mismatch", "content": good },                  // 主干不一致
                { "id": "bad", "content": "not-json" },                 // 坏 JSON
                { "id": "noversion", "content": r#"{"name":"noversion","assembly":{}}"# },  // version 缺失
                { "id": "nosetter", "content":
                    r#"{"name":"nosetter","version":"1","assembly":{},"tunables":[{"name":"typoKey","type":"number","default":1,"appliesTo":"budget.system"}]}"# },  // 无 setter 绑定
                { "id": "typos", "content":
                    r#"{"name":"typos","version":"1","assembly":{},"tunables":[{"name":"systemBudget","type":"boolean","default":true,"appliesTo":"budget.system"}]}"# },  // 声明类型与 setter 错配
                { "id": "ok", "content": good },
                { "id": "ok", "content": good },                        // 同批撞名
            ]},
        ]});
        let (entries, skipped) = parse_contributions(&resp);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].name, "ok");
        assert_eq!(entries[0].tunables.len(), 0, "空 tunables 合法（纯装配 preset）");
        assert_eq!(skipped, 6);
    }

    /// 全量重装：变更递增 registryVersion、无变更幂等、条目移除随重聚生效
    #[test]
    fn install_swap_versioning_and_removal() {
        let state = crate::test_support::new_state();
        let mk = |name: &str| PresetEntry {
            name: name.into(), version: "1.0.0".into(), description: String::new(),
            assembly: crate::assembly::Assembly::default(), tunables: vec![],
            contributor: "#water-agent".into(),
        };
        assert!(install(&state, vec![mk("code")]));
        assert_eq!(state.registry_version.load(Ordering::SeqCst), 1);
        assert!(!install(&state, vec![mk("code")]), "同集重装幂等——不递增");
        assert_eq!(state.registry_version.load(Ordering::SeqCst), 1);
        assert!(install(&state, vec![]), "空集重聚（贡献者下线）→ 移除 + 递增");
        assert_eq!(state.registry_version.load(Ordering::SeqCst), 2);
        assert!(presets_snapshot(&state).is_empty());
    }

    /// capabilities 条目：带 contributor 的元数据对象、按名排序
    #[test]
    fn capabilities_entries_shape() {
        let state = crate::test_support::new_state();
        install(&state, vec![PresetEntry {
            name: "code".into(), version: "1.0.0".into(),
            description: "默认编码会话装配".into(),
            assembly: crate::assembly::Assembly::default(),
            tunables: vec![TunableDecl {
                name: "agentsMdCap".into(), r#type: "number".into(),
                default: json!(1000), applies_to: "sections.agentsMdCap".into(),
            }],
            contributor: "#water-agent".into(),
        }]);
        let list = capabilities_entries(&state);
        assert_eq!(list.len(), 1);
        assert_eq!(list[0]["name"], "code");
        assert_eq!(list[0]["contributor"], "#water-agent");
        assert_eq!(list[0]["tunables"][0]["type"], "number");
        assert_eq!(list[0]["tunables"][0]["appliesTo"], "sections.agentsMdCap");
        assert_eq!(list[0]["assembly"]["budget"]["system"], 3_500);
        assert_eq!(list[0]["assembly"]["sections"]["agentsMdCap"], 1_000);
    }
}
