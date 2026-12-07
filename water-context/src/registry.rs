// ── 段注册表（未公开的设计文档 §3/§5/§7 + 未公开的设计文档）──
// M2：双注册表（sections + presets）+ registryVersion（任一变更递增）。
// 声明式段贡献（未公开的设计文档）：段由 contributes/sections/*.json 声明，
// #water-context 经 info/contributions 聚合装载（parse_section_contributions →
// install_sections），渲染时按声明回调提供者 contextSection/render。
// 过渡期（PR 1）：context/registerSection 运行期注册入口仍在（PR 2 随六段声明化下线）。
// 存储：RwLock<BTreeMap>——写锁内整表原子替换（无 clear/insert 撕裂窗口），读锁内
// 只做克隆快照、绝不跨 await 持锁。排序键 (order, id)：跨重启 100% 确定。

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::State;

/// 段元数据（未公开的设计文档 §2.2；契约 §2.6）
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SectionMeta {
    /// 段 id：`<namespace>:<localName>`（如 "memory:index"）——冒号右侧须等于
    /// 贡献文件名主干
    pub id: String,
    /// 贡献者插件 id（#water-memory 等）——装载时由 info/contributions 的
    /// contributor 注入；运行期注册时由帧 source 注入。声明文件不可自报。
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub plugin: String,
    #[serde(default)]
    pub description: String,
    /// system | messages_head | body | messages_tail
    pub injection: String,
    /// stable | dynamic
    pub cache_hint: String,
    /// "rpc"（回调渲染 contextSection/render）|"self"（atomic 段专属——无 render 回调面）
    #[serde(default = "default_renderer")]
    pub renderer: String,
    #[serde(default)]
    pub atomic: bool,
    /// 段排序键（段表组装按 (order, id) 排序；缺省 100）
    #[serde(default = "default_order")]
    pub order: u32,
    #[serde(default = "default_cap")]
    pub default_cap: usize,
    #[serde(default = "default_overflow")]
    pub overflow: String,
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub persistent: bool,
    #[serde(default)]
    pub params_schema: Option<Value>,
    /// 条目版本（契约 未公开的设计文档 §6 必填；运行期注册时可缺省——过渡期兼容）
    #[serde(default)]
    pub version: String,
}

fn default_renderer() -> String { "rpc".into() }
fn default_order() -> u32 { 100 }
fn default_cap() -> usize { 1500 }
fn default_overflow() -> String { "truncate-tail".into() }

impl SectionMeta {
    /// 结构校验（未公开的设计文档 §2.3 #4–#9）
    fn validate(&self) -> Result<(), String> {
        if self.id.is_empty() || !self.id.contains(':') {
            return Err(format!("id '{}': 命名空间 <plugin>:<name>", self.id));
        }
        // 命名空间格式（§3.1）：<域>:<name>（如 memory:index）——贡献者由供给项
        // contributor 注入（声明文件不可自报 plugin），不强制前缀=插件短名（域短名
        // 与插件短名不同：#water-memory → memory: 非 water-memory:）；安装即信任，
        // 不做贡献者身份判别
        if !matches!(self.injection.as_str(), "system" | "messages_head" | "body" | "messages_tail") {
            return Err(format!("injection '{}': 须为 system|messages_head|body|messages_tail", self.injection));
        }
        if !matches!(self.cache_hint.as_str(), "stable" | "dynamic") {
            return Err(format!("cacheHint '{}': 须为 stable|dynamic", self.cache_hint));
        }
        // renderer "self" 为 atomic 段专属（原子段无 render 回调面）；atomic 段
        // 亦不能配 "rpc"（无回调面可调）——双向一致
        match (self.renderer.as_str(), self.atomic) {
            ("rpc", false) => {}
            ("self", true) => {}
            ("self", false) => return Err(format!(
                "renderer 'self': 仅 atomic 段合法（段 '{}' 须 atomic:true）", self.id)),
            ("rpc", true) => return Err(format!(
                "atomic 段 '{}' 须 renderer:'self'（原子段无 render 回调面）", self.id)),
            (other, _) => return Err(format!("renderer '{other}': 须为 rpc|self")),
        }
        if !matches!(self.overflow.as_str(), "truncate-tail" | "degrade" | "drop" | "fail") {
            return Err(format!("overflow '{}': 须为 truncate-tail|degrade|drop|fail", self.overflow));
        }
        if self.persistent && self.injection != "messages_head" {
            return Err("persistent 仅 messages_head 区合法".into());
        }
        if self.version.trim().is_empty() {
            return Err(format!("段 '{}': version 必填（契约 未公开的设计文档 §6）", self.id));
        }
        Ok(())
    }
}

/// 段渲染入参（§3.3：context → 提供者）
pub fn render_request(meta: &SectionMeta, session_id: &str, root_path: &str,
                       agent_target: &str, file_ops: &[String], params: &Value) -> Value {
    json!({
        "sectionId": meta.id,
        "sessionId": session_id,
        "rootPath": root_path,
        "agentTarget": agent_target,
        "fileOps": file_ops,
        "params": params,
    })
}

/// 段渲染回执解析：{content, degraded}——空 content=本轮跳过（§3.3）
pub fn parse_render_response(resp: &Value) -> (String, bool) {
    let content = resp.get("content").and_then(|v| v.as_str()).unwrap_or("").to_string();
    let degraded = resp.get("degraded").and_then(|v| v.as_bool()).unwrap_or(false);
    (content, degraded)
}

// ── 存储：RwLock<BTreeMap> ───────────────────────────────────────────────────

/// 段表读快照（读锁内克隆；调用方不得持锁跨 await）
pub fn sections_snapshot(state: &Arc<State>) -> Vec<SectionMeta> {
    state
        .sections
        .read()
        .map(|m| m.values().cloned().collect())
        .unwrap_or_default()
}

/// 按 id 取段元数据
pub fn get_section(state: &Arc<State>, id: &str) -> Option<SectionMeta> {
    state.sections.read().ok()?.get(id).cloned()
}

/// 段表条目数
pub fn sections_len(state: &Arc<State>) -> usize {
    state.sections.read().map(|m| m.len()).unwrap_or(0)
}

/// 段表是否为空
pub fn sections_is_empty(state: &Arc<State>) -> bool {
    state.sections.read().map(|m| m.is_empty()).unwrap_or(true)
}

/// 段表是否已含某 id
pub fn has_section(state: &Arc<State>, id: &str) -> bool {
    state.sections.read().map(|m| m.contains_key(id)).unwrap_or(false)
}

// ── 声明式装载：info/contributions → SectionMeta ────────────────────────────

/// 段 id 拆分：恰好一个冒号，两侧均非空且仅含 [a-z0-9-]
fn split_section_id(id: &str) -> Result<(&str, &str), String> {
    let mut parts = id.splitn(2, ':');
    let ns = parts.next().unwrap_or("");
    let rest = parts.next().unwrap_or("");
    let ok = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    if !ok(ns) || !ok(rest) || rest.contains(':') {
        return Err(format!("id '{id}': 须为 <namespace>:<localName>，两侧仅含 [a-z0-9-]"));
    }
    Ok((ns, rest))
}

/// 解析 info/contributions{extensionPoint:"sections"} 响应（纯函数，单测注入合成响应）。
/// 返回 (entries, skipped)——仅吸收 state==Running 的贡献者；条目校验：
/// 树形条目跳过、id 冒号右侧=文件名主干、schema validate、撞名先到者胜。
/// 确定性：contributions 数组先按 contributor 字典序排序（宿主 list_plugins 遍历
/// DashMap 无序——撞 id 裁决不能依赖它），单贡献者内 entries 已按 id 排序。
pub fn parse_section_contributions(resp: &Value) -> (Vec<SectionMeta>, usize) {
    let contribs = resp.get("contributions").and_then(|v| v.as_array()).cloned().unwrap_or_default();
    let mut sorted: Vec<&Value> = contribs.iter().collect();
    sorted.sort_by(|a, b| {
        let ka = a.get("contributor").and_then(|v| v.as_str()).unwrap_or("");
        let kb = b.get("contributor").and_then(|v| v.as_str()).unwrap_or("");
        ka.cmp(kb)
    });
    let mut entries: Vec<SectionMeta> = Vec::new();
    let mut skipped = 0usize;
    for c in sorted {
        let contributor = c.get("contributor").and_then(|v| v.as_str()).unwrap_or("");
        let state = c.get("state").and_then(|v| v.as_str()).unwrap_or("");
        if contributor.is_empty() || state != "Running" {
            continue;
        }
        for e in c.get("entries").and_then(|v| v.as_array()).cloned().unwrap_or_default() {
            let id = e.get("id").and_then(|v| v.as_str()).unwrap_or("");
            let is_tree = e.get("files").and_then(|v| v.as_array()).map(|f| !f.is_empty()).unwrap_or(false);
            if is_tree {
                tracing::warn!("#water-context: 段条目 '{id}' 为树形条目（sections/ 仅支持单文件 json），跳过");
                skipped += 1;
                continue;
            }
            let content = e.get("content").and_then(|v| v.as_str()).unwrap_or("");
            match serde_json::from_str::<SectionMeta>(content) {
                Ok(mut m) => {
                    if let Err(err) = validate_declaration(&mut m, id, contributor) {
                        tracing::warn!("#water-context: 段条目 '{id}' 校验失败，跳过: {}", err);
                        skipped += 1;
                        continue;
                    }
                    if entries.iter().any(|x| x.id == m.id) {
                        tracing::warn!("#water-context: 段撞名拒装（'{}'，先到者胜）", m.id);
                        skipped += 1;
                        continue;
                    }
                    entries.push(m);
                }
                Err(err) => {
                    tracing::warn!("#water-context: 段条目 '{id}' 解析失败，跳过: {}", err);
                    skipped += 1;
                }
            }
        }
    }
    (entries, skipped)
}

/// 声明条目校验：主干一致 + plugin 注入 + 结构校验（§2.3）
fn validate_declaration(m: &mut SectionMeta, entry_id: &str, contributor: &str) -> Result<(), String> {
    let (_, local) = split_section_id(&m.id)?;
    if local != entry_id {
        return Err(format!("id '{}' 冒号右侧须等于文件名主干 '{entry_id}'", m.id));
    }
    m.plugin = contributor.to_string();
    m.validate()
}

/// 全量换段表（撞名在 parse 阶段已拒）；变更则 registryVersion 递增（§7：段注册表 +
/// preset 注册表任一变更递增——共享计数器）。返回是否变更。
pub fn install_sections(state: &Arc<State>, entries: Vec<SectionMeta>) -> bool {
    let mut next = BTreeMap::new();
    for e in entries {
        next.insert(e.id.clone(), e);
    }
    let changed = {
        let Ok(mut w) = state.sections.write() else { return false };
        if *w == next {
            false
        } else {
            *w = next;
            true
        }
    };
    if changed {
        let v = state.registry_version.fetch_add(1, Ordering::SeqCst) + 1;
        tracing::info!("#water-context: 段表变更 → registryVersion={}（在册: {}）", v,
            sections_snapshot(state).iter().map(|m| m.id.clone()).collect::<Vec<_>>().join(", "));
    }
    changed
}

/// 拉取并装载一次（供给失败保留现表；Ok = 当前在册段数）。
/// 调用方负责串行化（aggregate::reaggregate_all 持 reaggregate_lock）。
pub async fn reaggregate(state: &Arc<State>) -> Result<usize, String> {
    let resp = crate::rpc::call_plugin_rpc(
        state, "#core-info", "info/contributions",
        json!({ "extensionPoint": "sections" }), 3,
    ).await?;
    let (entries, skipped) = parse_section_contributions(&resp);
    if skipped > 0 {
        tracing::warn!("#water-context: 本轮段聚合跳过 {} 条（见上）", skipped);
    }
    install_sections(state, entries);
    state.sections_hydrated.store(true, Ordering::Release);
    Ok(sections_len(state))
}

/// 段表组装序：(order, id) 升序——跨重启确定（不依赖注册先后）
pub fn sorted_sections(state: &Arc<State>) -> Vec<SectionMeta> {
    let mut list = sections_snapshot(state);
    list.sort_by(|a, b| (a.order, &a.id).cmp(&(b.order, &b.id)));
    list
}

/// system 区可渲染段（组装序）：injection=system 且非 atomic（atomic 段无
/// render 回调面，不参与 render 分发——§3.3）
pub fn system_render_sections(state: &Arc<State>) -> Vec<SectionMeta> {
    sorted_sections(state).into_iter()
        .filter(|m| m.injection == "system" && !m.atomic)
        .collect()
}

/// messages_tail 区可渲染段（尾部合成统一入口）
pub fn tail_render_sections(state: &Arc<State>) -> Vec<SectionMeta> {
    sorted_sections(state).into_iter()
        .filter(|m| m.injection == "messages_tail" && !m.atomic)
        .collect()
}

/// capabilities 输出（列出全部段——按 (order, id) 排序稳定输出）
pub fn capabilities_json(state: &Arc<State>) -> Value {
    let sections: Vec<Value> = sorted_sections(state).iter()
        .map(|m| serde_json::to_value(m).unwrap_or(Value::Null))
        .collect();
    json!({
        "sections": sections,
        "presets": crate::presets::capabilities_entries(state),
        "registryVersion": state.registry_version.load(Ordering::SeqCst),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// 声明装载辅助：按 contributor 把一组 (id, 声明 json) 走真实解析路径，返回
    /// 解析出的 SectionMeta（**不**装表——install_sections 是全量替换语义，测试须
    /// 收集齐全部贡献者后装一次）。测试一律走声明路径（运行期注册入口已下线），
    /// 与生产校验完全一致。
    fn parse_decls(contributor: &str, decls: &[(&str, Value)]) -> (Vec<SectionMeta>, usize) {
        let entries: Vec<Value> = decls
            .iter()
            .map(|(id, d)| json!({ "id": id.split(':').nth(1).unwrap_or(id), "content": d.to_string() }))
            .collect();
        let resp = json!({ "contributions": [{ "contributor": contributor, "state": "Running", "entries": entries }] });
        parse_section_contributions(&resp)
    }

    /// 单条声明装载：Ok(()) = 校验通过并装入；Err = 校验失败原因
    fn check_decl(contributor: &str, decl: &Value) -> Result<SectionMeta, String> {
        let id = decl["id"].as_str().unwrap_or("");
        let local = id.split(':').nth(1).unwrap_or(id);
        let resp = json!({ "contributions": [{ "contributor": contributor, "state": "Running",
            "entries": [{ "id": local, "content": decl.to_string() }] }] });
        let (metas, skipped) = parse_section_contributions(&resp);
        assert!(skipped <= 1);
        metas.into_iter().next().ok_or_else(|| "校验失败（条目被跳过）".to_string())
    }

    fn section_decl(id: &str, injection: &str) -> Value {
        json!({ "id": id, "version": "1.0.0", "injection": injection, "cacheHint": "stable" })
    }

    /// 校验失败原因（走 tracing::warn 不返回——用「是否被跳过」断言）
    fn is_rejected(contributor: &str, decl: &Value) -> bool {
        check_decl(contributor, decl).is_err()
    }

    #[test]
    fn validate_namespace_and_enums() {
        assert!(check_decl("#water-memory", &section_decl("memory:index", "system")).is_ok());
        assert!(check_decl("#water-skills", &section_decl("skills:catalog", "system")).is_ok());
        // 不强制前缀=插件短名（安装即信任）
        assert!(check_decl("#water-skills", &section_decl("memory:index", "system")).is_ok());
        assert!(is_rejected("#water-memory", &section_decl("memory:x", "middle")));
        // overflow 枚举（declarative-sections 补齐校验）
        let mut d = section_decl("memory:x", "system");
        d["overflow"] = json!("explode");
        assert!(is_rejected("#water-memory", &d));
        // persistent 仅 head
        let mut d = section_decl("memory:x", "system");
        d["persistent"] = json!(true);
        assert!(is_rejected("#water-memory", &d));
        d["injection"] = json!("messages_head");
        assert!(check_decl("#water-memory", &d).is_ok());
        // version 必填
        let mut d = section_decl("memory:x", "system");
        d["version"] = json!("");
        assert!(is_rejected("#water-memory", &d));
    }

    #[test]
    fn render_request_shape() {
        let meta = check_decl("#water-memory", &section_decl("memory:index", "system")).unwrap();
        let req = render_request(&meta, "s1", "/r", "water-agent:code", &["a.rs".into()], &json!({}));
        assert_eq!(req["sectionId"], "memory:index");
        assert_eq!(req["rootPath"], "/r");
        assert_eq!(req["fileOps"][0], "a.rs");
        assert_eq!(meta.plugin, "#water-memory", "plugin 由 contributor 注入");
    }

    /// 排序键 (order, id)：同 order 按 id 字典序，与装载顺序无关——跨重启确定
    #[test]
    fn order_sorting_by_order_then_id() {
        let state = crate::test_support::new_state();
        let decl = |id: &str, order: Option<u32>| match order {
            Some(o) => json!({ "id": id, "version": "1", "injection": "system", "cacheHint": "stable", "order": o }),
            None => json!({ "id": id, "version": "1", "injection": "system", "cacheHint": "stable" }),
        };
        // 故意乱序、跨贡献者；收集齐后全量装一次
        let mut metas = Vec::new();
        for (contributor, d) in [
            ("#water-memory", decl("memory:index", None)),
            ("#water-agent", decl("agent:identity", Some(10))),
            ("#water-skills", decl("skills:catalog", Some(30))),
            ("#plugin-x", decl("agent:extra", Some(100))),
        ] {
            let id = d["id"].as_str().unwrap().to_string();
            let (m, skipped) = parse_decls(contributor, &[(id.as_str(), d)]);
            assert_eq!(skipped, 0);
            metas.extend(m);
        }
        install_sections(&state, metas);
        let ids: Vec<String> = sorted_sections(&state).into_iter().map(|m| m.id.clone()).collect();
        assert_eq!(ids, vec![
            "agent:identity", "skills:catalog", "agent:extra", "memory:index",
        ]);
        assert_eq!(get_section(&state, "memory:index").unwrap().order, 100, "缺省 order=100");
    }

    /// renderer "self" 仅 atomic 段合法；atomic 段不能配 "rpc"；未知 renderer 拒绝
    #[test]
    fn renderer_self_gated_on_atomic() {
        let d = json!({
            "id": "session:replay", "version": "1.0.0", "injection": "body", "cacheHint": "dynamic",
            "renderer": "self", "atomic": true, "order": 200,
            "paramsSchema": { "type": "object", "properties": { "keepLastDiv": { "type": "number" } } },
        });
        let meta = check_decl("#water-session", &d).unwrap();
        assert!(meta.atomic);
        assert_eq!(meta.order, 200);
        assert_eq!(meta.params_schema.unwrap()["properties"]["keepLastDiv"]["type"], "number");
        let d2 = json!({ "id": "memory:x", "version": "1", "injection": "system", "cacheHint": "stable", "renderer": "self" });
        assert!(is_rejected("#water-memory", &d2));
        // atomic + rpc 矛盾组合拒绝
        let d3 = json!({ "id": "memory:x", "version": "1", "injection": "system", "cacheHint": "stable", "renderer": "rpc", "atomic": true });
        assert!(is_rejected("#water-memory", &d3));
        let d4 = json!({ "id": "memory:x", "version": "1", "injection": "system", "cacheHint": "stable", "renderer": "inline" });
        assert!(is_rejected("#water-memory", &d4));
        // atomic 段不参与 render 分发
        let state = crate::test_support::new_state();
        let mut all: Vec<SectionMeta> = Vec::new();
        for (contributor, d) in [
            ("#water-session", json!({
                "id": "session:replay", "version": "1", "injection": "body", "cacheHint": "dynamic",
                "renderer": "self", "atomic": true, "order": 200 })),
            ("#water-memory", section_decl("memory:index", "system")),
        ] {
            all.extend(parse_decls(contributor, &[(d["id"].as_str().unwrap(), d.clone())]).0);
        }
        install_sections(&state, all);
        assert!(system_render_sections(&state).iter().all(|m| m.id == "memory:index"));
        assert!(tail_render_sections(&state).is_empty());
    }

    // ── 声明式装载 ──

    fn entry(id: &str, content: &Value) -> Value {
        json!({ "id": id, "content": content.to_string() })
    }

    fn decl(id: &str) -> Value {
        json!({ "id": id, "version": "1.0.0", "injection": "system", "cacheHint": "stable", "renderer": "rpc" })
    }

    /// 正常装载：plugin 注入 contributor、按 (contributor, id) 确定顺序、version 透出
    #[test]
    fn parse_declarations_installs_with_deterministic_order() {
        let resp = json!({ "contributions": [
            { "contributor": "#water-skills", "state": "Running", "entries": [entry("catalog", &decl("skills:catalog"))] },
            { "contributor": "#water-agent", "state": "Running", "entries": [
                entry("identity", &json!({"id": "agent:identity", "version": "1.0.0", "injection": "system", "cacheHint": "stable", "order": 10}))] },
        ]});
        let (entries, skipped) = parse_section_contributions(&resp);
        assert_eq!(skipped, 0);
        let ids: Vec<&str> = entries.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids, vec!["agent:identity", "skills:catalog"], "先按 contributor 字典序");
        assert_eq!(entries[0].plugin, "#water-agent", "plugin 由 contributor 注入");
        assert_eq!(entries[0].version, "1.0.0");
        assert_eq!(entries[1].default_cap, 1500, "缺省 defaultCap");
        let state = crate::test_support::new_state();
        assert!(install_sections(&state, entries.clone()));
        assert_eq!(state.registry_version.load(Ordering::SeqCst), 1);
        assert!(!install_sections(&state, entries.clone()), "同集重装幂等——不递增");
        assert_eq!(state.registry_version.load(Ordering::SeqCst), 1);
        assert!(install_sections(&state, vec![]), "空集重聚（全部下线）→ 清表 + 递增");
        assert_eq!(state.registry_version.load(Ordering::SeqCst), 2);
        assert_eq!(sections_len(&state), 0);
    }

    /// 校验矩阵：非 Running / 树形 / 主干不一致 / id 非法 / 无 version / 撞名 均跳过
    #[test]
    fn parse_declarations_skips_invalid() {
        let resp = json!({ "contributions": [
            { "contributor": "#a", "state": "Stopped", "entries": [entry("x", &decl("a:x"))] },
            { "contributor": "#a", "state": "Running", "entries": [
                { "id": "tree", "content": "", "files": [{ "path": "x", "content": "y" }] },
                entry("mismatch", &decl("a:other")),
                entry("badid", &json!({"id": "Bad_ID", "version": "1", "injection": "system", "cacheHint": "stable"})),
                entry("noversion", &json!({"id": "a:noversion", "injection": "system", "cacheHint": "stable"})),
                entry("ok", &decl("a:ok")),
                entry("ok", &decl("a:ok")),
            ]},
        ]});
        let (entries, skipped) = parse_section_contributions(&resp);
        let ids: Vec<&str> = entries.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(ids, vec!["a:ok"]);
        assert_eq!(skipped, 5);
    }

    /// 撞 id：contributor 字典序先到者胜，与宿主返回顺序无关（反转输入结果不变）
    #[test]
    fn duplicate_id_resolved_by_contributor_order_not_input_order() {
        let mk = |first: &str| {
            let (a, b) = ("#plugin-a", "#plugin-b");
            let (first, second) = if first == "a" { (a, b) } else { (b, a) };
            json!({ "contributions": [
                { "contributor": first, "state": "Running", "entries": [entry("dup", &json!({
                    "id": "x:dup", "version": "1", "injection": "system", "cacheHint": "stable", "description": first }))] },
                { "contributor": second, "state": "Running", "entries": [entry("dup", &json!({
                    "id": "x:dup", "version": "1", "injection": "system", "cacheHint": "stable", "description": second }))] },
            ]})
        };
        let (e1, s1) = parse_section_contributions(&mk("a"));
        let (e2, s2) = parse_section_contributions(&mk("b"));
        assert_eq!(e1[0].plugin, "#plugin-a");
        assert_eq!(e2[0].plugin, "#plugin-a", "输入顺序反转，胜者不变");
        assert_eq!((s1, s2), (1, 1));
    }

    /// 跨插件真实贡献目录装载（未公开的设计文档 §8 PR 2 验收）：读六个插件
    /// 实际 contributes/sections/*.json 构造供给响应 → 六段全部零跳过装载、
    /// 字段与迁移前运行期注册逐项等价、组装序 = (order, id)。
    /// 宿主供给形态照 orchestrator.rs load_contribution_entries：id = 文件名主干、
    /// content = 文件原文、单贡献者内按 id 排序。
    fn real_contributions_response() -> Value {
        let plugins_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap().to_path_buf();
        // 故意用非字典序、非 start_order 序排列——装载结果须与之无关
        let contributors = [
            ("#water-session", "water-session"),
            ("#water-tools", "water-tools"),
            ("#water-context", "water-context"),
            ("#water-memory", "water-memory"),
            ("#water-skills", "water-skills"),
            ("#water-agent", "water-agent"),
        ];
        let mut contributions = Vec::new();
        for (id, dir) in contributors {
            let sections_dir = plugins_dir.join(dir).join("contributes").join("sections");
            let mut entries: Vec<(String, String)> = std::fs::read_dir(&sections_dir)
                .unwrap_or_else(|e| panic!("读 {} 失败: {e}", sections_dir.display()))
                .flatten()
                .map(|e| e.path())
                .filter(|p| p.extension().map(|x| x == "json").unwrap_or(false))
                .map(|p| {
                    let stem = p.file_stem().unwrap().to_string_lossy().to_string();
                    let content = std::fs::read_to_string(&p).unwrap();
                    (stem, content)
                })
                .collect();
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            contributions.push(json!({
                "contributor": id,
                "state": "Running",
                "entries": entries.into_iter()
                    .map(|(id, content)| json!({ "id": id, "content": content }))
                    .collect::<Vec<_>>(),
            }));
        }
        json!({ "contributions": contributions })
    }

    #[test]
    fn six_factory_sections_load_from_real_contribution_dirs() {
        let (entries, skipped) = parse_section_contributions(&real_contributions_response());
        assert_eq!(skipped, 0, "六个出厂声明须全部零跳过装载");
        assert_eq!(entries.len(), 6);
        let state = crate::test_support::new_state();
        assert!(install_sections(&state, entries.clone()));
        let by_id = |id: &str| get_section(&state, id).unwrap_or_else(|| panic!("缺段 {id}"));
        // 迁移前运行期注册字段逐项等价（order/cacheHint/injection/renderer/atomic/cap/overflow）
        let pi = by_id("context:project-instructions");
        assert_eq!((pi.plugin.as_str(), pi.order, pi.injection.as_str(), pi.cache_hint.as_str()), ("#water-context", 50, "system", "stable"));
        assert_eq!((pi.renderer.as_str(), pi.atomic, pi.default_cap, pi.overflow.as_str()), ("rpc", false, 1000, "truncate-tail"));
        let id = by_id("agent:identity");
        assert_eq!((id.plugin.as_str(), id.order, id.default_cap), ("#water-agent", 10, 600));
        let sc = by_id("skills:catalog");
        assert_eq!((sc.plugin.as_str(), sc.order, sc.default_cap, sc.overflow.as_str()), ("#water-skills", 30, 500, "degrade"));
        let mi = by_id("memory:index");
        assert_eq!((mi.plugin.as_str(), mi.order, mi.default_cap), ("#water-memory", 40, 1500));
        let ws = by_id("tools:world-state");
        assert_eq!((ws.plugin.as_str(), ws.injection.as_str(), ws.cache_hint.as_str(), ws.order, ws.default_cap), ("#water-tools", "messages_tail", "dynamic", 50, 400));
        let sr = by_id("session:replay");
        assert_eq!((sr.plugin.as_str(), sr.injection.as_str(), sr.renderer.as_str(), sr.atomic, sr.order), ("#water-session", "body", "self", true, 200));
        let schema = sr.params_schema.expect("session:replay 须带 paramsSchema");
        for key in ["keepLastDiv", "keepLastMin", "summarizer", "agingK", "agingMinTokens", "agingTools"] {
            assert!(schema["properties"].get(key).is_some(), "paramsSchema 缺 {key}");
        }
        assert!(entries.iter().all(|m| m.version == "1.0.0"));
        // 组装序：system 区 (order, id)；tail / body 各自分区
        let sys: Vec<String> = system_render_sections(&state).into_iter().map(|m| m.id).collect();
        assert_eq!(sys, vec!["agent:identity", "skills:catalog", "memory:index", "context:project-instructions"]);
        let tail: Vec<String> = tail_render_sections(&state).into_iter().map(|m| m.id).collect();
        assert_eq!(tail, vec!["tools:world-state"]);
        // capabilities：6 段全列、registryVersion=1、不残留旧 id
        let caps = capabilities_json(&state);
        assert_eq!(caps["sections"].as_array().unwrap().len(), 6);
        assert_eq!(caps["registryVersion"], 1);
        assert!(!caps.to_string().contains("workspace:agents-md"));
    }
}
