// ── Agent 管理器注册表（未公开的设计文档 §5 + 贡献点框架 §4 agents/ 扩展点）──
// M1：定义 schema + 出厂定义（contributes/agents/*.json 静态贡献）+ 聚合装载
// （启动基线 + plugin/stateChanged 重聚）；第三方/动态来源走 agent/register（M2）。
// "一切 agent 皆贡献"与 water-tools 同构——注册表是唯一事实源，执行器只消费定义。

use std::collections::BTreeMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::State;

/// 定义 id 命名空间：`<贡献者>:<name>`（如 "water-agent:code"）
pub fn definition_id(contributor: &str, name: &str) -> String {
    format!("{}:{}", contributor.trim_start_matches('#'), name)
}

/// serde skip 谓词：requires_workspace 为 true（缺省值）时不出字段
fn is_true(b: &bool) -> bool {
    *b
}

/// 派生上下文模式词表（内部计划 §3.1）：isolated = 新空子会话只接收任务书；
/// fork = 子会话承接父会话已完成 turn 的消息轨快照。模式可用与否由定义的
/// allowedContextModes 声明，缺省仅 isolated——不从定义的 ledger 推导
pub const CONTEXT_MODE_ISOLATED: &str = "isolated";
pub const CONTEXT_MODE_FORK: &str = "fork";
pub const CONTEXT_MODES: [&str; 2] = [CONTEXT_MODE_ISOLATED, CONTEXT_MODE_FORK];

/// context 装配（与 context/build 二选一同构：未公开的设计文档 §3 context 字段）
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct ContextSpec {
    /// preset 名（如 "code"）——None=未指定（沿用 agent 配置）
    pub preset: Option<String>,
    /// preset params 覆写（水 context assembly.rs tunables 白名单）
    #[serde(skip_serializing_if = "Option::is_none")]
    pub params: Option<Value>,
    /// M2.5 第三步（未公开的设计文档 §3 schema 修订①）：assembly 内联段透传——
    /// 与 context/build 入参 inlineSections 同构数组（父 agent 派生子 agent时
    /// 任务书/当前发现/文件清单经定义携带）。serde 不解释内容（保真透传），
    /// 结构/枚举/body 校验归 context 侧（-32133）
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inline_sections: Option<Value>,
}

impl Default for ContextSpec {
    fn default() -> Self {
        Self { preset: None, params: None, inline_sections: None }
    }
}

/// loop 参数（未公开的设计文档 §3 loop 字段；M1 仅认 agentic）
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct LoopSpec {
    /// "agentic"（M1 唯一在册；"single-shot" M2）
    pub mode: String,
    pub max_turns: u32,
    pub oscillation: u32,
    /// 软交接系数（千分比：800=×0.8）
    pub handoff_per_mille: u64,
}

impl Default for LoopSpec {
    fn default() -> Self {
        // 等价锚点：现 MAX_TURNS=50 / OscillationDetector(5) / soft_handoff ×0.8
        Self { mode: "agentic".into(), max_turns: 50, oscillation: 5, handoff_per_mille: 800 }
    }
}

/// Agent 定义（未公开的设计文档 §3 schema 五维度）
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct AgentDefinition {
    /// 定义名（文件名主干；全局 id = contributor:name）
    pub name: String,
    pub version: String,
    pub description: String,
    /// "json"（声明数据）|"plugin"（M4 第三方执行体——未过 M4 安全复评前
    /// 装载即拒，contract-v1 头注；M4 波次二定义其语义）
    pub kind: String,
    /// "session"（会话级主 agent）|"spawned"（task 派生子代理）|"internal"（title-gen 类）
    pub visibility: String,
    /// 是否需要工作区目录（声明位）：true（缺省，不出字段）= 项目型 agent，
    /// 无目录会话（rootPath 空）不可用；false = 对话型 agent（office 形态），
    /// wire 上显式 `"requiresWorkspace": false`
    #[serde(skip_serializing_if = "is_true")]
    pub requires_workspace: bool,
    /// 一等人设手册：非空=替换 agent:identity 段的身份句（目录/环境/规则行保留；
    /// AGENTS.md/skills/memory 段由 context.params 的装配开关决定，2026-11-25）；
    /// 空=缺省身份句（code 定义形态）
    pub persona: String,
    pub context: ContextSpec,
    /// 工具面：allow 空=全量（code 定义）；deny M1 占位
    pub tools: ToolsSpec,
    #[serde(rename = "loop")]
    pub loop_: LoopSpec,
    /// 审批姿态："auto"（会话完全覆盖）|"never"（子代理）
    pub approval: String,
    /// 模型槽位（空=继承会话/subagentModel 链）
    pub default_model: String,
    /// spawn 白名单（task 工具可派生的定义；M1 占位——spawn 泛化在 M2）
    pub spawn: Vec<String>,
    /// "own"（独立账本）|"fork"|"shared"（同 sessionId 追加）
    pub ledger: String,
    /// 派生上下文模式能力声明（内部计划 M2）：本定义可被以哪些 contextMode
    /// 派生。缺省仅 isolated；声明之外的模式请求直接报错。与 ledger 无关——
    /// ledger=fork 不隐式触发 fork（§3.1）
    pub allowed_context_modes: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct ToolsSpec {
    pub allow: Vec<String>,
    pub deny: Vec<String>,
}

impl Default for AgentDefinition {
    fn default() -> Self {
        Self {
            name: String::new(),
            version: "1.0.0".into(),
            description: String::new(),
            kind: "json".into(),
            visibility: "session".into(),
            requires_workspace: true,
            persona: String::new(),
            context: ContextSpec::default(),
            tools: ToolsSpec::default(),
            loop_: LoopSpec::default(),
            approval: "auto".into(),
            default_model: String::new(),
            spawn: Vec::new(),
            ledger: "shared".into(),
            allowed_context_modes: vec![CONTEXT_MODE_ISOLATED.to_string()],
        }
    }
}

impl AgentDefinition {
    /// 定义校验（装载期；非法拒装不拒启动——照贡献点框架纪律）
    pub fn validate(&self) -> Result<(), String> {
        if self.name.is_empty() {
            return Err("name is required".into());
        }
        if !matches!(self.kind.as_str(), "json" | "plugin") {
            return Err(format!("unknown kind: {}", self.kind));
        }
        // kind:plugin（M4 波次二生效）：程序式 agent——本定义只是注册条目
        //（name/description/visibility），context/tools/loop 字段对 plugin 无意义
        //（走缺省即可）；执行经 run_subagent 委托回调贡献者 agents/executeAgent
        //（会话绑定不支持——run_turn_loop_body 有守卫）。安全面：贡献者已过
        // requires 授权 + 回调内一切工具调用照走 water-tools 执行链（钳 C/
        // posture 查档/审批），m4-security-review 拍板 #2/#7 全数适用
        if !matches!(self.visibility.as_str(), "session" | "spawned" | "internal") {
            return Err(format!("unknown visibility: {}", self.visibility));
        }
        if !matches!(self.loop_.mode.as_str(), "agentic" | "single-shot") {
            return Err(format!("unknown loop mode: {}", self.loop_.mode));
        }
        if self.loop_.max_turns == 0 || self.loop_.oscillation == 0 {
            return Err("loop.maxTurns/oscillation must be > 0".into());
        }
        if !matches!(self.approval.as_str(), "auto" | "never") {
            return Err(format!("unknown approval: {}", self.approval));
        }
        if !matches!(self.ledger.as_str(), "own" | "fork" | "shared") {
            return Err(format!("unknown ledger: {}", self.ledger));
        }
        if self.allowed_context_modes.is_empty() {
            return Err("allowedContextModes must not be empty".into());
        }
        let mut seen = std::collections::BTreeSet::new();
        for mode in &self.allowed_context_modes {
            if !CONTEXT_MODES.contains(&mode.as_str()) {
                return Err(format!("unknown context mode: {mode}"));
            }
            if !seen.insert(mode) {
                return Err(format!("duplicate context mode: {mode}"));
            }
        }
        Ok(())
    }

    /// 本定义能否以该派生上下文模式被派生（allowedContextModes 声明）
    pub fn allows_context_mode(&self, mode: &str) -> bool {
        self.allowed_context_modes.iter().any(|m| m == mode)
    }

    /// allowApproval 下发值（auto=true；never=false——子代理无审批 UI 上下文）
    pub fn allow_approval(&self) -> bool {
        self.approval != "never"
    }

    /// tools.allow 空切片=全量（主 turn 现行为）
    pub fn allow_slice(&self) -> &[String] {
        &self.tools.allow
    }
}

/// 解析 info/contributions{extensionPoint:"agents"} 响应（纯函数，单测注入合成响应）。
/// 返回 (definitions, skipped)——条目校验：id==文件名主干（name 一致）、
/// schema validate、撞名拒绝（先注册者胜→静态全量替换语义下同批撞名取首）。
pub fn parse_contributions(resp: &Value) -> (BTreeMap<String, AgentDefinition>, usize) {
    let contribs = resp.get("contributions").and_then(|v| v.as_array()).cloned().unwrap_or_default();
    let mut defs = BTreeMap::new();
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
            match serde_json::from_str::<AgentDefinition>(content) {
                Ok(mut d) => {
                    if d.name != id {
                        tracing::warn!("#water-agent: agent 定义主干不一致（id={id}, name={}），跳过", d.name);
                        skipped += 1;
                        continue;
                    }
                    if let Err(err) = d.validate() {
                        tracing::warn!("#water-agent: agent 定义 '{}' 校验失败，跳过: {}", id, err);
                        skipped += 1;
                        continue;
                    }
                    let full = definition_id(contributor, id);
                    if defs.contains_key(&full) {
                        tracing::warn!("#water-agent: agent 定义撞名拒装（{}，先注册者胜）", full);
                        skipped += 1;
                        continue;
                    }
                    let _ = &mut d; // name 已校验一致
                    defs.insert(full, d);
                }
                Err(err) => {
                    tracing::warn!("#water-agent: agent 定义 '{}' 解析失败，跳过: {}", id, err);
                    skipped += 1;
                }
            }
        }
    }
    (defs, skipped)
}

/// 重聚一次：拉取 → 解析 → 全量换注册表（供给失败保留现表 warn）
pub async fn reaggregate(state: &Arc<State>) -> Result<usize, String> {
    let resp = crate::rpc::call_plugin_rpc(
        state, "#core-info", "info/contributions",
        json!({ "extensionPoint": "agents" }), 3,
    ).await?;
    let (defs, skipped) = parse_contributions(&resp);
    if skipped > 0 {
        tracing::warn!("#water-agent: 本轮 agent 定义聚合跳过 {} 条（见上）", skipped);
    }
    let count = defs.len();
    state.agents.clear();
    for (id, d) in defs {
        state.agents.insert(id, d);
    }
    tracing::info!("#water-agent: agent 注册表重聚完成（{} 条定义）", count);
    Ok(count)
}

/// 启动基线（5 次退避重试照 water-tools contrib 先例）
pub fn spawn_baseline(state: &Arc<State>) {
    let st = state.clone();
    tokio::spawn(async move {
        for attempt in 0..5 {
            tokio::time::sleep(std::time::Duration::from_secs(1 + attempt)).await;
            match reaggregate(&st).await {
                Ok(n) => {
                    tracing::info!("#water-agent: agent 定义基线就位（{} 条）", n);
                    return;
                }
                Err(e) => tracing::warn!("agent 定义基线重试 {}/5: {}", attempt + 1, e),
            }
        }
        tracing::error!("#water-agent: agent 定义基线 5 次重试耗尽——仅有内置缺省可用");
    });
}

/// 内置缺省（注册表未就绪时的等价回退）：orchestrator 出厂定义的编译期内嵌
/// （include_str 与 contributes/agents/orchestrator.json 同源——镜像与出厂文件
/// 永远一致，等价性由同源保证并单测锁定；2026-11-02 缺省自 code 切换）。
static ORCHESTRATOR_DEFAULT: std::sync::LazyLock<AgentDefinition> = std::sync::LazyLock::new(|| {
    serde_json::from_str(include_str!("../../contributes/agents/orchestrator.json"))
        .unwrap_or_else(|e| panic!("内嵌 orchestrator 定义解析失败: {e}"))
});

pub fn builtin_default(target: &str) -> Option<AgentDefinition> {
    match target {
        "water-agent:orchestrator" | "" | "#water-agent" => Some((*ORCHESTRATOR_DEFAULT).clone()),
        _ => None,
    }
}

/// 查定义的全 id（注册表键）：精确名→精确键；短名→后缀匹配（照 resolve 口径，
/// 供 kind:plugin 委托回调解析贡献者用——M4 波次二）
pub fn lookup_id(state: &Arc<State>, target: &str) -> Option<String> {
    if state.agents.contains_key(target) {
        return Some(target.to_string());
    }
    let suffix = format!(":{target}");
    state.agents.iter()
        .find(|e| e.key().ends_with(&suffix))
        .map(|e| e.key().clone())
}

/// 派生记录用的规范定义名（2026-11-30）：短名能按同一解析口径回查到同一份定义时用短名——与出厂
/// 定义名、手册措辞一致，派生记录 kind / 子会话标题 / 事件 subagentKind / 后台表都取它；否则原样
/// 保留调用方给的名字（短名在多个贡献者间重名时的全 id、项目域 `project:<name>`）。不变量：凭规范
/// 名再走 resolve_for_root 仍得到同一份定义（续作靠派生记录回查定义）。
/// 调用前提：target 已能被解析
pub fn canonical_spawn_name(state: &Arc<State>, target: &str) -> String {
    if target.starts_with("project:") || target.contains('#') {
        return target.to_string();
    }
    let Some(key) = lookup_id(state, target) else { return target.to_string() };
    let short = key.rsplit(':').next().unwrap_or(key.as_str());
    if lookup_id(state, short).as_deref() == Some(key.as_str()) { short.to_string() } else { key }
}

/// 解析会话 agentTarget → 定义（注册表优先；缺省/`#water-agent` → water:orchestrator——
/// 2026-11-02 缺省自 code 切换：协调风格为出厂缺省，code 保留为直接执行风格可选）
/// 出厂缺省定义 id（2026-11-02 缺省切换：orchestrator 协调风格）——
/// resolve 缺省分支、agent/list isDefault 标注、facade 对话型资格判定共用的单一事实源
pub const DEFAULT_AGENT_ID: &str = "water-agent:orchestrator";

pub fn resolve(state: &Arc<State>, target: &str) -> Option<AgentDefinition> {
    if target.is_empty() || target == "#water-agent" {
        if let Some(d) = state.agents.get(DEFAULT_AGENT_ID) {
            return Some(d.value().clone());
        }
        return builtin_default("");
    }
    if let Some(d) = state.agents.get(target) {
        return Some(d.value().clone());
    }
    // 完整 id 未命中时按 name 后缀查（如 "explore" → "water-agent:explore"——
    // 子代理 kind 名与定义名的简写通道）。取名字段（最后一个冒号后）做后缀：
    // "water-agent:computer" 这类跨贡献者绑定形式由此命中 "water-usecomputer:computer"
    // （第三方 json agent 的循环统一在 #water-agent 执行，绑定走 water-agent 路由段）。
    let suffix = format!(":{}", target.rsplit(':').next().unwrap_or(target));
    for entry in state.agents.iter() {
        if entry.key().ends_with(&suffix) {
            return Some(entry.value().clone());
        }
    }
    builtin_default(target)
}

// ── 项目域（工作会话模式）：<root>/.water/agents/*.json ──
// 与 skills（.water/skills）/memory（.water/memory）/guard（.water/rules.toml）
// 同构——项目知识随仓库走，团队可提交 git 共享。键形 "project:<name>"；
// 短名解析时项目域优先于贡献域（同名遮蔽，skills 同语义）；全 id（project:
// 前缀）精确命中项目域；默认项（""/#water-agent → orchestrator）不被项目域覆盖
// （默认 agent 不随打开的仓库漂移）。执行仍走全链（water-tools 集中执行器/
// guard/审批）——定义只是提示词与工具面配置，与 .water/rules.toml 同风险面。

/// 项目域 agent 目录（root 空 → None——无目录会话无项目域，防相对路径误扫 CWD）
fn project_agents_dir(root: &str) -> Option<std::path::PathBuf> {
    if root.is_empty() {
        None
    } else {
        Some(std::path::Path::new(root).join(".water").join("agents"))
    }
}

/// 读单个项目域定义（文件名主干=短名；id 一致性/validate/kind=json 三重校验，
/// 非法拒装 warn——照贡献域装载纪律）
pub fn project_agent(root: &str, name: &str) -> Option<AgentDefinition> {
    let path = project_agents_dir(root)?.join(format!("{name}.json"));
    if !path.is_file() {
        return None;
    }
    let content = std::fs::read_to_string(&path).ok()?;
    match serde_json::from_str::<AgentDefinition>(&content) {
        Ok(d) if d.name == name && d.kind == "json" && d.validate().is_ok() => Some(d),
        Ok(d) => {
            tracing::warn!("#water-agent: 项目域定义 '{}' 非法（name/kind/validate 不过），拒装: {path:?}", d.name);
            None
        }
        Err(err) => {
            tracing::warn!("#water-agent: 项目域定义 '{}' 解析失败，拒装: {err}（{path:?}）", name);
            None
        }
    }
}

/// 列项目域全部定义（(短名, 定义)——agent/list 附加条目用；目录不存在返回空）
pub fn list_project_agents(root: &str) -> Vec<(String, AgentDefinition)> {
    let Some(dir) = project_agents_dir(root) else { return Vec::new() };
    let Ok(rd) = std::fs::read_dir(&dir) else { return Vec::new() };
    let mut out = Vec::new();
    for e in rd.flatten() {
        let path = e.path();
        if path.extension().map(|x| x == "json").unwrap_or(false) {
            if let Some(name) = path.file_stem().and_then(|s| s.to_str()) {
                if let Some(d) = project_agent(root, name) {
                    out.push((name.to_string(), d));
                }
            }
        }
    }
    out
}

/// 会话根感知解析（工作会话模式）：
/// - "project:<name>" → 只查项目域（root 空 → None，fail-closed）
/// - 短名（无冒号）→ 项目域优先，miss 回落全局 resolve（贡献域后缀匹配）
/// - 全 id（贡献者:name）/默认项 → 照 resolve（项目域不遮蔽）
pub fn resolve_for_root(state: &Arc<State>, target: &str, root: &str) -> Option<AgentDefinition> {
    if let Some(name) = target.strip_prefix("project:") {
        return project_agent(root, name);
    }
    if !target.is_empty() && !target.starts_with('#') && !target.contains(':') {
        if let Some(d) = project_agent(root, target) {
            return Some(d);
        }
    }
    resolve(state, target)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn def_json(name: &str, visibility: &str) -> String {
        format!(
            r#"{{"name":"{name}","version":"1.0.0","description":"d","kind":"json",
                "visibility":"{visibility}","persona":"手册",
                "context":{{"preset":"code"}},"tools":{{"allow":["read","glob"]}},
                "loop":{{"mode":"agentic","maxTurns":50,"oscillation":5,"handoffPerMille":800}},
                "approval":"auto","defaultModel":"","spawn":[],"ledger":"shared"}}"#,
        )
    }

    /// 真实贡献目录（contributes/agents/*.json）构造供给响应 → 装载
    #[test]
    fn kind_plugin_loads_as_registration() {
        // M4 波次二：kind:plugin 开放——注册条目装载（执行经委托回调，
        // 会话绑定由 run_turn_loop_body 守卫拒绝）
        let mut d: AgentDefinition = serde_json::from_str(&def_json("plug", "spawned")).unwrap();
        d.kind = "plugin".into();
        assert!(d.validate().is_ok());
        // 最小注册条目（无 context/tools/loop 定制）也合法——缺省全过
        let minimal = r#"{"name":"mini","version":"1.0.0","description":"d","kind":"plugin","visibility":"spawned"}"#;
        let m: AgentDefinition = serde_json::from_str(minimal).unwrap();
        assert!(m.validate().is_ok());
        // json 仍正常
        let d2: AgentDefinition = serde_json::from_str(&def_json("ok", "session")).unwrap();
        assert!(d2.validate().is_ok());
    }

    #[test]
    fn factory_definitions_from_real_dir_load() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "\\contributes\\agents");
        let mut entries = Vec::new();
        for e in std::fs::read_dir(dir).unwrap().flatten() {
            let path = e.path();
            if path.extension().map(|x| x == "json").unwrap_or(false) {
                let id = path.file_stem().unwrap().to_string_lossy().to_string();
                entries.push(json!({ "id": id, "content": std::fs::read_to_string(&path).unwrap() }));
            }
        }
        assert!(entries.len() >= 2, "至少 code/explore 两份出厂定义");
        let resp = json!({ "contributions": [
            { "contributor": "#water-agent", "state": "Running", "entries": entries },
        ]});
        let (defs, skipped) = parse_contributions(&resp);
        assert_eq!(skipped, 0, "skipped 应为 0");
        assert!(defs.contains_key("water-agent:code"));
        assert!(defs.contains_key("water-agent:explore"));
        // code 定义等价锚点：全量工具面（allow 空）+ agentic 50/5/0.8 + ledger shared
        let code = &defs["water-agent:code"];
        assert!(code.tools.allow.is_empty(), "code 定义 allow 空=全量（现行为）");
        assert_eq!(code.loop_.max_turns, 50);
        assert_eq!(code.loop_.oscillation, 5);
        assert_eq!(code.loop_.handoff_per_mille, 800);
        assert_eq!(code.ledger, "shared");
        assert_eq!(code.approval, "auto");
        assert!(code.allow_approval());
        // explore 定义等价锚点：白名单六名（skill_use 修正陈旧 tool_names "skill"；
        // web_fetch 补调研查文档能力）+ never + own
        let explore = &defs["water-agent:explore"];
        assert_eq!(explore.tools.allow,
            vec!["read", "glob", "grep", "git", "web_fetch", "skill_use"]);
        assert!(!explore.allow_approval());
        assert_eq!(explore.ledger, "own");
        assert!(!explore.persona.is_empty(), "explore 手册必须内嵌（persona 一等化）");
        // office 定义等价锚点：会话级办公助理（persona 替换身份句）+
        // 全工具面 + auto 审批 + shared 账本 + 无派生（非代码开发，不派代码子代理）
        let office = &defs["water-agent:office"];
        assert_eq!(office.visibility, "session");
        assert!(!office.persona.is_empty(), "office 手册必须内嵌（persona 驱动）");
        assert!(office.tools.allow.is_empty(), "office 全工具面（办公事务宽度）");
        assert!(office.allow_approval());
        assert_eq!(office.ledger, "shared");
        assert!(office.spawn.is_empty());
        // general-purpose 定义等价锚点：派发兜底（ZCode/Claude Code 同名对位）——
        // spawned + 全工具面 + never + own + 手册内嵌
        let gp = &defs["water-agent:general-purpose"];
        assert_eq!(gp.visibility, "spawned");
        assert!(gp.tools.allow.is_empty(), "general-purpose 全工具面（兜底不预设限制）");
        assert!(!gp.allow_approval());
        assert_eq!(gp.ledger, "own");
        assert!(!gp.persona.is_empty(), "general-purpose 任务书必须内嵌");
        // code 的 spawn 白名单收录兜底（展示性数据——机制闸门在 run_subagent）
        assert!(code.spawn.iter().any(|s| s.ends_with(":general-purpose")),
            "code spawn 白名单应含 general-purpose");
        // plan 定义等价锚点（2026-11-02 归一重构：计划模式=agent 形态）——
        // session 级 + 只读白名单（不含 task——无经子代理绕过只读的面）+
        // persona 计划手册 + shared 账本（同会话切 code↔plan 上下文连续）
        let plan = &defs["water-agent:plan"];
        assert_eq!(plan.visibility, "session");
        assert!(!plan.persona.is_empty(), "plan 计划手册必须内嵌（persona 驱动）");
        assert!(!plan.tools.allow.is_empty(), "plan 只读白名单显式声明（非空非全量）");
        for t in ["task", "task_output", "write", "edit", "bash", "memory_save", "plan_enter", "plan_exit"] {
            assert!(!plan.tools.allow.iter().any(|a| a == t), "plan 不含 {t}");
        }
        for t in ["read", "glob", "grep", "git", "web_fetch", "todo_write", "session_read"] {
            assert!(plan.tools.allow.iter().any(|a| a == t), "plan 应含 {t}");
        }
        assert_eq!(plan.ledger, "shared");
        assert!(plan.allow_approval());
        // orchestrator 定义等价锚点（2026-11-02 缺省切换）：协调手册 + 全工具面
        //（保留亲手能力）+ spawn 七白名单 + shared + 镜像同源等价
        let orch = &defs["water-agent:orchestrator"];
        assert_eq!(orch.visibility, "session");
        // 无目录缺省修正（2026-11-02）：orchestrator 声明对话型——无目录会话缺省可用，
        // 前端不再盲猜 office；code 保持项目型（缺省 true）
        assert!(!orch.requires_workspace, "orchestrator 对话型（requiresWorkspace=false）");
        assert!(defs["water-agent:code"].requires_workspace, "code 保持项目型");
        assert!(!orch.persona.is_empty(), "orchestrator 协调手册必须内嵌");
        assert!(orch.tools.allow.is_empty(), "orchestrator 全工具面（协调优先+亲手能力）");
        assert!(orch.persona.contains("分派决策") && orch.persona.contains("成果验收"),
            "手册须含分派决策表与成果验收流程");
        assert_eq!(orch.ledger, "shared");
        assert_eq!(orch.loop_.max_turns, 50);
        assert!(orch.spawn.iter().any(|s| s.ends_with("plan-spawned"))
            && orch.spawn.iter().any(|s| s.ends_with("review-spawned"))
            && orch.spawn.iter().any(|s| s.ends_with("general-purpose")),
            "spawn 白名单收录规划/审查/兜底子代理");
        // 镜像同源等价：builtin_default("")（include_str）= 出厂装载条目
        assert_eq!(&builtin_default("").unwrap(), orch);
        // plan-spawned / review-spawned 锚点：spawned 级只读 + never + own + 手册内嵌
        let ps = &defs["water-agent:plan-spawned"];
        assert_eq!(ps.visibility, "spawned");
        assert!(!ps.persona.is_empty());
        assert!(!ps.tools.allow.is_empty() && !ps.tools.allow.iter().any(|a| a == "write" || a == "edit"));
        assert!(!ps.allow_approval());
        assert_eq!(ps.ledger, "own");
        let rs = &defs["water-agent:review-spawned"];
        assert_eq!(rs.visibility, "spawned");
        assert!(!rs.persona.is_empty());
        assert!(rs.persona.contains("🔴"), "审查手册须含分级输出约定");
        assert!(!rs.allow_approval());
        assert_eq!(rs.ledger, "own");
        // 段开关矩阵（2026-11-25，内部计划）：persona
        // 只替换身份句后，AGENTS.md/skills/memory 段由 context.params 装配开关决定——
        // (skillsEnabled, memoryEnabled, agentsMdCap)，未写项按 code preset 缺省展开
        let switches = |d: &AgentDefinition| -> (bool, bool, u64) {
            let p = d.context.params.clone().unwrap_or(json!({}));
            (
                p["skillsEnabled"].as_bool().unwrap_or(true),
                p["memoryEnabled"].as_bool().unwrap_or(true),
                p["agentsMdCap"].as_u64().unwrap_or(1000),
            )
        };
        for (id, expect) in [
            ("water-agent:code", (true, true, 1000)),
            ("water-agent:orchestrator", (true, true, 1000)),
            ("water-agent:office", (true, true, 1000)),
            ("water-agent:plan", (true, true, 1000)),
            ("water-agent:review", (true, true, 1000)),
            ("water-agent:general-purpose", (true, true, 1000)),
            ("water-agent:plan-spawned", (true, true, 1000)),
            ("water-agent:explore", (true, false, 1000)),
            ("water-agent:review-spawned", (true, false, 1000)),
            ("water-agent:diagnose", (false, false, 0)),
        ] {
            assert_eq!(switches(&defs[id]), expect, "{id} 段开关矩阵");
        }
        // system 记账预算跟随 persona 体量（缺省 3500 是各段上限之和，不够这两份）
        assert_eq!(orch.context.params.as_ref().unwrap()["systemBudget"], json!(4600));
        assert_eq!(office.context.params.as_ref().unwrap()["systemBudget"], json!(3700));
        // 不变量：工具面可达 skill_use（全量或白名单含之）⇒ skills 目录必须开，
        // 否则工具可见而目录不可见
        for (id, d) in &defs {
            if d.tools.allow.is_empty() || d.tools.allow.iter().any(|a| a == "skill_use") {
                assert!(switches(d).0, "{id}: 工具面含 skill_use，skills 目录须开");
            }
        }
    }

    #[test]
    fn parse_skips_invalid_and_clash() {
        let resp = json!({ "contributions": [
            { "contributor": "#water-agent", "state": "Running", "entries": [
                { "id": "mismatch", "content": def_json("other", "session") },   // 主干不一致
                { "id": "bad", "content": "not-json" },                          // 坏 JSON
                { "id": "badmode", "content": def_json("badmode", "session")
                    .replace("\"agentic\"", "\"batch\"") },                // 未知 mode（batch 未实现）
                { "id": "ok1", "content": def_json("ok1", "spawned") },
                { "id": "ok1", "content": def_json("ok1", "spawned") },          // 同批撞名
            ]},
            { "contributor": "#other", "state": "Stopped",
              "entries": [{ "id": "x", "content": def_json("x", "session") }] }, // 非 Running
        ]});
        let (defs, skipped) = parse_contributions(&resp);
        assert_eq!(defs.len(), 1);
        assert!(defs.contains_key("water-agent:ok1"));
        assert_eq!(skipped, 4);
    }

    #[test]
    fn builtin_default_and_resolve_fallbacks() {
        // 2026-11-02 缺省切换：镜像=orchestrator（include_str 同源）；code 显式
        // target 不再镜像兜底（注册表就绪后照常命中，未就绪窗口与其它显式 target 同语义）
        assert!(builtin_default("water-agent:orchestrator").is_some());
        assert!(builtin_default("").is_some());
        assert!(builtin_default("water-agent:code").is_none());
        assert!(builtin_default("nonexistent").is_none());
        let d = builtin_default("").unwrap();
        assert_eq!(d.name, "orchestrator");
        assert_eq!(d.context.preset.as_deref(), Some("code"));
        assert_eq!(d.visibility, "session");
        assert!(d.tools.allow.is_empty(), "协调者全工具面（保留亲手能力）");
        assert!(!d.persona.is_empty(), "协调手册必须内嵌");
        assert_eq!(d.ledger, "shared");
    }

    /// M2.5 第三步（schema 修订①）：context.inlineSections 透传字段——camelCase
    /// 解析、缺省 None 兼容（出厂定义不带该字段零默认）、序列化跳过 None
    #[test]
    fn context_spec_inline_sections_serde() {
        // 缺省兼容：不含字段的定义正常解析（出厂三定义形态）
        let d: AgentDefinition = serde_json::from_str(&def_json("plain", "spawned")).unwrap();
        assert!(d.context.inline_sections.is_none());
        // camelCase 解析：内容保真（Value 不解释）
        let with_inline = def_json("spawn1", "spawned")
            .replace("\"context\":{\"preset\":\"code\"}",
                r#""context":{"preset":"code","inlineSections":[{"injection":"messages_head","cacheHint":"dynamic","cap":500,"content":"任务书：审查 src/auth 改动。"}]}"#);
        let d: AgentDefinition = serde_json::from_str(&with_inline).unwrap();
        let inl = d.context.inline_sections.unwrap();
        let arr = inl.as_array().unwrap();
        assert_eq!(arr.len(), 1);
        assert_eq!(arr[0]["injection"], "messages_head");
        assert_eq!(arr[0]["cap"], 500);
        assert_eq!(arr[0]["content"], "任务书：审查 src/auth 改动。");
        // None 序列化跳过（wire 不出现 null 字段）
        let v = serde_json::to_value(ContextSpec::default()).unwrap();
        assert!(v.get("inlineSections").is_none());
    }

    // ── 项目域（工作会话模式）：<root>/.water/agents —— 装载校验/短名优先/默认不遮蔽 ──

    fn write_project_agent(dir: &std::path::Path, name: &str, body: &str) {
        let d = dir.join(".water").join("agents");
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(d.join(format!("{name}.json")), body).unwrap();
    }

    #[test]
    fn project_agent_loads_validates_and_rejects_invalid() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        // 合法定义（visibility=session 短名 reviewer）
        write_project_agent(root, "reviewer", &def_json("reviewer", "session"));
        let d = project_agent(root.to_str().unwrap(), "reviewer").unwrap();
        assert_eq!(d.name, "reviewer");
        assert_eq!(d.tools.allow, vec!["read".to_string(), "glob".to_string()]);
        // name 与文件名不一致 → 拒
        write_project_agent(root, "mismatch", &def_json("other", "session"));
        assert!(project_agent(root.to_str().unwrap(), "mismatch").is_none());
        // JSON 解析失败 → 拒
        write_project_agent(root, "broken", "{ not json");
        assert!(project_agent(root.to_str().unwrap(), "broken").is_none());
        // root 空（无目录会话）→ None（不误扫 CWD）
        assert!(project_agent("", "reviewer").is_none());
        assert!(list_project_agents("").is_empty());
        // list 全量：合法 1 条（mismatch/broken 被拒）
        let all = list_project_agents(root.to_str().unwrap());
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].0, "reviewer");
    }

    #[test]
    fn resolve_for_root_project_priority_and_scopes() {
        let (tx, _rx) = tokio::sync::mpsc::channel(16);
        let dir = std::env::temp_dir().join(format!("water-agent-projdomain-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let state = Arc::new(crate::State {
            agents: {
                let m = dashmap::DashMap::new();
                m.insert("water-agent:code".to_string(),
                    serde_json::from_str::<AgentDefinition>(&def_json("code", "session")).unwrap());
                m
            },
            rpc: crate::rpc::new_rpc(tx.clone()), tx, llm_streams: dashmap::DashMap::new(),
            tool_calls: dashmap::DashMap::new(), pending_writes: dashmap::DashMap::new(), builds: dashmap::DashMap::new(),
            sessions: dashmap::DashMap::new(), task_routes: dashmap::DashMap::new(), task_cancels: dashmap::DashMap::new(), session_dirs: dashmap::DashMap::new(),
            turns: dashmap::DashMap::new(), turns_by_call: dashmap::DashMap::new(),
        todos: dashmap::DashMap::new(),
        background_tasks: dashmap::DashMap::new(),
            data_dir: dir,
        });
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_str().unwrap().to_string();
        write_project_agent(&tmp.path(), "reviewer", &def_json("reviewer", "session"));

        // project: 全 id → 项目域精确命中
        let d = resolve_for_root(&state, "project:reviewer", &root).unwrap();
        assert_eq!(d.name, "reviewer");
        // 短名 → 项目域命中
        assert_eq!(resolve_for_root(&state, "reviewer", &root).unwrap().name, "reviewer");
        // 短名无项目定义 → 回落全局（code 短名命中全局注册表）
        assert_eq!(resolve_for_root(&state, "code", &root).unwrap().name, "code");
        // 全 id（贡献者:name）→ 全局精确；显式 code 照常命中（直接执行风格可选）
        assert_eq!(resolve_for_root(&state, "water-agent:code", &root).unwrap().name, "code");
        // 缺省 → orchestrator（2026-11-02 切换：注册表未插 orchestrator 时经 builtin_default 镜像回落）
        assert_eq!(resolve_for_root(&state, "", &root).unwrap().name, "orchestrator");
        // project: 前缀 + root 空 → fail-closed
        assert!(resolve_for_root(&state, "project:reviewer", "").is_none());
        // project: 前缀 + 无此定义 → None（不回落全局）
        assert!(resolve_for_root(&state, "project:ghost", &root).is_none());
    }

    /// 派生上下文模式能力声明（M2）：缺省仅 isolated；校验非空 / 词表 / 重复；wire 字段
    /// allowedContextModes（agent/list 序列化整个定义，自动可见）；出厂只给 general-purpose 开放 fork
    #[test]
    fn allowed_context_modes_default_validation_and_builtin() {
        let mut d: AgentDefinition = serde_json::from_str(&def_json("m", "spawned")).unwrap();
        assert_eq!(d.allowed_context_modes, vec![CONTEXT_MODE_ISOLATED.to_string()], "缺省仅 isolated");
        assert!(!d.allows_context_mode(CONTEXT_MODE_FORK) && d.allows_context_mode(CONTEXT_MODE_ISOLATED));
        // ledger=fork 不隐式带来 fork 能力
        d.ledger = "fork".into();
        assert!(!d.allows_context_mode(CONTEXT_MODE_FORK));
        // wire：camelCase，随 agent/list 输出
        assert_eq!(serde_json::to_value(&d).unwrap()["allowedContextModes"], serde_json::json!(["isolated"]));
        // 校验
        for (modes, needle) in [
            (vec![], "must not be empty"),
            (vec!["replay".to_string()], "unknown context mode"),
            (vec!["fork".to_string(), "fork".to_string()], "duplicate context mode"),
        ] {
            d.allowed_context_modes = modes;
            assert!(d.validate().unwrap_err().contains(needle));
        }
        d.allowed_context_modes = vec!["fork".into()];
        assert!(d.validate().is_ok(), "声明只有 fork 合法——不传 contextMode 的派发由闸门拒绝");
        // 出厂：general-purpose 开放 fork，其余出厂 spawned 定义维持缺省
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/contributes/agents");
        for file in std::fs::read_dir(dir).unwrap().flatten() {
            let raw = std::fs::read_to_string(file.path()).unwrap();
            let def: AgentDefinition = serde_json::from_str(&raw).unwrap_or_else(|e| panic!("{}: {e}", file.path().display()));
            def.validate().unwrap_or_else(|e| panic!("{}: {e}", file.path().display()));
            let expect = if def.name == "general-purpose" {
                vec![CONTEXT_MODE_ISOLATED.to_string(), CONTEXT_MODE_FORK.to_string()]
            } else {
                vec![CONTEXT_MODE_ISOLATED.to_string()]
            };
            assert_eq!(def.allowed_context_modes, expect, "{}", def.name);
        }
    }

    /// 规范定义名：短名能唯一回查到同一份定义时用短名；跨贡献者重名的短名保留全 id；项目域与
    /// 未知名字原样——不变量是凭规范名再解析仍得同一份定义
    #[test]
    fn canonical_spawn_name_prefers_short_when_unambiguous() {
        let (tx, _rx) = tokio::sync::mpsc::channel(4);
        let st = std::sync::Arc::new(crate::State {
            agents: dashmap::DashMap::new(),
            rpc: crate::rpc::new_rpc(tx.clone()), tx, llm_streams: dashmap::DashMap::new(),
            tool_calls: dashmap::DashMap::new(), pending_writes: dashmap::DashMap::new(), builds: dashmap::DashMap::new(),
            sessions: dashmap::DashMap::new(), task_routes: dashmap::DashMap::new(), task_cancels: dashmap::DashMap::new(), session_dirs: dashmap::DashMap::new(),
            turns: dashmap::DashMap::new(), turns_by_call: dashmap::DashMap::new(),
            todos: dashmap::DashMap::new(), background_tasks: dashmap::DashMap::new(),
            data_dir: std::env::temp_dir(),
        });
        for key in ["water-agent:general-purpose", "water-agent:review-spawned", "plugin-a:echo", "plugin-b:echo"] {
            st.agents.insert(key.to_string(), AgentDefinition::default());
        }
        // 全 id 与短名输入 → 同一个规范短名
        assert_eq!(canonical_spawn_name(&st, "water-agent:review-spawned"), "review-spawned");
        assert_eq!(canonical_spawn_name(&st, "review-spawned"), "review-spawned");
        assert_eq!(canonical_spawn_name(&st, "water-agent:general-purpose"), "general-purpose");
        // 跨贡献者重名：短名按解析口径命中的那一个可用短名，另一个必须保留全 id。命中谁取决于
        // 注册表遍历序（DashMap 分片，进程内稳定、跨进程不定）——不假设是谁，只验不变量
        let first = lookup_id(&st, "echo").unwrap();
        let other = if first == "plugin-a:echo" { "plugin-b:echo" } else { "plugin-a:echo" };
        assert_eq!(canonical_spawn_name(&st, &first), "echo");
        assert_eq!(canonical_spawn_name(&st, other), other);
        // 项目域与未知名字原样
        assert_eq!(canonical_spawn_name(&st, "project:reviewer"), "project:reviewer");
        assert_eq!(canonical_spawn_name(&st, "ghost"), "ghost");
    }

    /// 漂移守卫：task.json 对 type 的说明里「出厂可派生」名单须与出厂定义一致——列出的都得是
    /// spawned 定义（2026-11-30 真实模型两次运行都照旧说明里的 review 去派、被拒），出厂
    /// spawned 定义（kind:json）也都得在名单里
    #[test]
    fn task_json_factory_roster_matches_definitions() {
        let raw = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/contributes/tools/task.json")).unwrap();
        let desc = serde_json::from_str::<serde_json::Value>(&raw).unwrap()
            ["parametersSchema"]["properties"]["type"]["description"].as_str().unwrap().to_string();
        let listed: Vec<&str> = desc
            .split("出厂可派生：")
            .nth(1)
            .and_then(|rest| rest.split('（').next())
            .expect("说明须含「出厂可派生：…」名单")
            .split('、')
            .map(str::trim)
            .collect();
        assert!(!listed.is_empty(), "{desc}");
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/contributes/agents");
        let mut factory_spawned = Vec::new();
        for file in std::fs::read_dir(dir).unwrap().flatten() {
            let def: AgentDefinition = serde_json::from_str(
                &std::fs::read_to_string(file.path()).unwrap(),
            ).unwrap_or_else(|e| panic!("{}: {e}", file.path().display()));
            if def.kind == "json" && def.visibility == "spawned" {
                factory_spawned.push(def.name.clone());
            } else {
                assert!(
                    !listed.contains(&def.name.as_str()),
                    "说明把 {}（{} 级）列为可派生——模型照说明调用必被拒", def.name, def.visibility
                );
            }
        }
        for name in &factory_spawned {
            assert!(listed.contains(&name.as_str()), "说明的出厂可派生名单漏了 {name}");
        }
        assert!(desc.contains("短名或全 id"), "说明须写明短名与全 id 均可：{desc}");
    }
}
