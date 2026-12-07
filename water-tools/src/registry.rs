// ── 工具注册表：实现条目化（替代链 + 开关）+ 注入聚合 + registryVersion ──
// 治理模型（贡献化第二批：开关 + 替代实现，取代撞名拒绝与贡献者白名单）：
// - 静态实现条目 key = "name@contributor"——同名多实现**并存**，按链序
//   （非 self 按装载序在前，self/builtin 恒为链底）收敛出唯一生效者；
// - 被替代条目不消失：status_impls 全量投影（shadowedBy/disabled 可见）；
// - 按实现条目开关（disabled 集）：胜者被禁 → 链上下一个自动顶上；
//   全部禁用 = 该名字从有效面消失；
// - 动态注入通道不变（前缀纪律下与静态名不撞，互斥保留）。
// 注入面（tools/register）：SP4/SP5 起 skills/memory/mcp 经此入表。

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::protocol::{Effect, Posture, Risk, ToolDescriptor, ToolOutput};
use crate::rpc;
use crate::State;

/// custom 透传 target 白名单（MVP，自定义工具通道 2026-10-13）：
/// 与 manifest.json `requires` 的 target 集合同步维护——**改一处须同步另一处**
/// （manifest 加了 target 而此处未加 → 注册被拒；此处加了而 manifest 未加 →
/// 注册可通过但运行期路由被 -32003 拒，二者都会在注册/执行面暴露）。
/// 这是 custom 通道的出网目标范围（真实权限面），不是贡献者名单。
pub const CUSTOM_ALLOWED_TARGETS: &[&str] = &[
    "#water-guard",
    "#water-agent",
    "#core-fs",
    "#core-terminal",
    "#core-search",
    "#core-git",
    "#core-workspace",
    "#core-mq",
    "#water-memory",
    "#water-skills",
    "#water-mcp",
    "#core-info",
    "#water-context",
];

/// 实现条目主键：name@contributor（开关与 status 的条目定位）
pub fn impl_key(name: &str, contributor: &str) -> String {
    format!("{name}@{contributor}")
}

/// 每次调用的上下文（工具不持有依赖——可拆性不变量）
pub struct ToolContext {
    pub root_path: String,
    pub session_id: Option<String>,
    pub turn_id: Option<String>,
    pub call_id: String,
    /// 调用方插件 id（onToolDelta/onToolCompleted 回投目标）
    pub caller: String,
    pub posture: Posture,
    pub state: Arc<State>,
    pub cancel: CancellationToken,
    /// 输出流序号（onToolDelta seq；QoS-0 仅展示）
    pub delta_seq: Arc<AtomicU64>,
}

pub struct ToolSpec {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
    /// 效果元数据，不参与 risk 判定，也不替代 is_mutating 的调度写锁名单。
    pub effect: Effect,
}

impl Default for ToolSpec {
    fn default() -> Self {
        Self {
            name: String::new(),
            description: String::new(),
            input_schema: Value::Null,
            effect: Effect::Mutating,
        }
    }
}

#[async_trait]
pub trait Tool: Send + Sync {
    fn name(&self) -> &str;
    fn spec(&self) -> ToolSpec;
    fn risk_level(&self) -> Risk;
    /// 按参数细化风险（默认静态上限）
    fn refine_risk(&self, _args: &Value) -> Risk {
        self.risk_level()
    }
    async fn execute(&self, args: Value, ctx: &ToolContext) -> ToolOutput;
}

/// 注入工具（经 tools/register 入表；执行通道 SP4/SP5 开通——provider 侧回调）
pub struct InjectedTool {
    pub descriptor: ToolDescriptor,
}

/// 静态实现条目（contrib.rs 解析产出 → replace_static）
pub struct StaticEntry {
    pub contributor: String,
    pub descriptor: ToolDescriptor,
    pub tool: Option<Arc<dyn Tool>>,
}

/// 静态实现（同名链中的一员）
#[derive(Clone)]
struct StaticImpl {
    contributor: String,
    descriptor: ToolDescriptor,
    tool: Option<Arc<dyn Tool>>,
    /// 装载序（链内 tiebreaker：非 self 按此序，先注册者胜）
    seq: u32,
}

/// tools/status 实现条目投影（治理面：面板全量视图）
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ImplInfo {
    #[serde(flatten)]
    pub descriptor: ToolDescriptor,
    /// 贡献者实体（静态）或 source（动态）
    pub contributor: String,
    pub effective: bool,
    /// 被替代时的胜者 source 标签（仅非生效静态条目携带）
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shadowed_by: Option<String>,
    /// 开关命中（name@contributor）
    pub disabled: bool,
    /// 静态通道条目（可开关）；动态通道条目 false（生命周期归 register/unregister）
    pub is_static: bool,
}

/// 注册表：实现链 + 开关 + 注入聚合；registryVersion 单调递增
pub struct Registry {
    /// name → 实现链（按链序排列：非 self（装载序）在前，self/builtin 链底）
    impls: dashmap::DashMap<String, Vec<StaticImpl>>,
    /// 动态注入（key = name；前缀纪律下与静态名不撞）
    injected_tools: dashmap::DashMap<String, InjectedTool>,
    /// 按实现条目开关（key = impl_key；config.rs 写透镜像）
    disabled: std::sync::RwLock<HashSet<String>>,
    version: AtomicU64,
    /// 静态换表互斥：stateChanged 风暴（启动期每插件启停都触发重聚）下
    /// 多个 replace_static 并发交错会导致版本与内容不一致——串行化整段换表
    static_swap: std::sync::Mutex<()>,
}

impl Registry {
    pub fn new() -> Self {
        Self {
            impls: dashmap::DashMap::new(),
            injected_tools: dashmap::DashMap::new(),
            disabled: std::sync::RwLock::new(HashSet::new()),
            version: AtomicU64::new(0),
            static_swap: std::sync::Mutex::new(()),
        }
    }

    pub fn version(&self) -> u64 {
        self.version.load(Ordering::SeqCst)
    }

    /// 生效静态实现解析（链序 × 开关过滤的第一个）
    fn effective_static(
        &self,
        name: &str,
    ) -> Option<(String, ToolDescriptor, Option<Arc<dyn Tool>>)> {
        let disabled = self.disabled.read().unwrap();
        let entry = self.impls.get(name)?;
        for i in entry.value() {
            if !disabled.contains(&impl_key(name, &i.contributor)) {
                return Some((i.contributor.clone(), i.descriptor.clone(), i.tool.clone()));
            }
        }
        None
    }

    pub fn get(&self, name: &str) -> Option<Arc<dyn Tool>> {
        self.effective_static(name).and_then(|(_, _, tool)| tool)
    }

    /// 有效面可见性：生效静态实现或动态注入（全部实现被禁 = 名字消失）
    pub fn has(&self, name: &str) -> bool {
        self.effective_static(name).is_some() || self.injected_tools.contains_key(name)
    }

    /// 静态 provider 条目查取（批2 执行通道：按贡献者实体 origin 路由 provider 回调；
    /// 生效实现为 self 进程内 impl 时不在此列）
    pub fn static_provider(&self, name: &str) -> Option<(String, ToolDescriptor)> {
        self.effective_static(name)
            .and_then(|(origin, desc, tool)| {
                if tool.is_none() {
                    Some((origin, desc))
                } else {
                    None
                }
            })
    }

    /// 注入工具查取（执行通道：source 路由到 provider 的 executeTool）
    pub fn injected(&self, name: &str) -> Option<(String, ToolDescriptor)> {
        self.injected_tools.get(name).map(|e| {
            (
                e.value().descriptor.source.clone(),
                e.value().descriptor.clone(),
            )
        })
    }

    /// tools/list 投影（有效面：生效静态 + 动态注入；agent/LLM 消费）。
    /// P1 缓存修订：按 name 显式排序——impls/injected 均 DashMap 迭代（RandomState
    /// 跨进程重启序随机），tools 层顺序漂移会作废其后 system+messages 全部缓存
    pub fn descriptors(&self, sources: Option<&[String]>) -> Vec<ToolDescriptor> {
        let mut out: Vec<ToolDescriptor> = self
            .impls
            .iter()
            .filter_map(|e| self.effective_static(e.key()).map(|(_, d, _)| d))
            .collect();
        out.extend(
            self.injected_tools
                .iter()
                .map(|e| e.value().descriptor.clone()),
        );
        if let Some(filters) = sources {
            out.retain(|d| filters.iter().any(|f| d.source.starts_with(f.as_str())));
        }
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    /// tools/status 投影（治理面：全部实现条目含被替代/被禁，动态条目随附）
    pub fn status_impls(&self) -> Vec<ImplInfo> {
        let disabled = self.disabled.read().unwrap();
        let mut out = Vec::new();
        for entry in self.impls.iter() {
            let name = entry.key().clone();
            let winner_source: Option<String> = entry
                .value()
                .iter()
                .find(|i| !disabled.contains(&impl_key(&name, &i.contributor)))
                .map(|i| i.descriptor.source.clone());
            for i in entry.value() {
                let key = impl_key(&name, &i.contributor);
                let is_disabled = disabled.contains(&key);
                let effective =
                    !is_disabled && winner_source.as_deref() == Some(i.descriptor.source.as_str());
                out.push(ImplInfo {
                    descriptor: i.descriptor.clone(),
                    contributor: i.contributor.clone(),
                    effective,
                    shadowed_by: if effective {
                        None
                    } else {
                        winner_source.clone()
                    },
                    disabled: is_disabled,
                    is_static: true,
                });
            }
        }
        drop(disabled);
        for e in self.injected_tools.iter() {
            let d = &e.value().descriptor;
            out.push(ImplInfo {
                descriptor: d.clone(),
                contributor: d.source.clone(),
                effective: true,
                shadowed_by: None,
                disabled: false,
                is_static: false,
            });
        }
        out
    }

    /// 静态实现条目存在性（tools/setDisabled 参数校验）
    pub fn has_static(&self, name: &str, contributor: &str) -> bool {
        self.impls.get(name).map_or(false, |e| {
            e.value().iter().any(|i| i.contributor == contributor)
        })
    }

    /// 开关快照（config.rs 读改写整段落盘用）
    pub fn disabled_snapshot(&self) -> HashSet<String> {
        self.disabled.read().unwrap().clone()
    }

    /// 启动装载开关镜像（config 加载）
    pub fn load_disabled(&self, set: HashSet<String>) {
        *self.disabled.write().unwrap() = set;
    }

    /// 按实现条目开关（tools/setDisabled）：变更即递增 version（生效面可能变化，
    /// agent 侧经 mq registryChanged 重拉 tools/list）
    pub fn set_disabled(&self, key: &str, disabled: bool) -> (bool, u64) {
        let mut set = self.disabled.write().unwrap();
        let changed = if disabled {
            set.insert(key.to_string())
        } else {
            set.remove(key)
        };
        drop(set);
        if changed {
            return (true, self.version.fetch_add(1, Ordering::SeqCst) + 1);
        }
        (false, self.version())
    }

    /// 静态贡献通道装载（未公开的设计文档 §5）：全量替换静态实现集（同名多实现
    /// 并存，链序 = 非 self 按装载序在前 + self 链底）；动态条目不动、两通道
    /// 按名互斥。逐条目校验与动态同一口径（名称非空含互斥、parametersSchema
    /// object）；违规条目跳过（warn 由 contrib.rs 记，此处只管装载）。
    /// 集合或链序无变化不递增 version。
    pub fn replace_static(&self, entries: Vec<StaticEntry>) -> (bool, u64) {
        let _guard = self.static_swap.lock().unwrap();
        // 按名分组 + 装载序
        let mut by_name: std::collections::BTreeMap<String, Vec<StaticImpl>> = Default::default();
        let mut rejected = 0usize;
        for e in entries {
            if e.descriptor.name.is_empty()
                || e.descriptor
                    .parameters_schema
                    .get("type")
                    .and_then(|v| v.as_str())
                    != Some("object")
            {
                rejected += 1;
                continue;
            }
            // 动态条目占用名 → 两通道互斥，静态实现拒绝（前缀纪律下通常不发生）
            if self.injected_tools.contains_key(&e.descriptor.name) {
                rejected += 1;
                continue;
            }
            let seq = by_name
                .get(&e.descriptor.name)
                .map_or(0, |v| v.len() as u32);
            by_name
                .entry(e.descriptor.name.clone())
                .or_default()
                .push(StaticImpl {
                    contributor: e.contributor,
                    descriptor: e.descriptor,
                    tool: e.tool,
                    seq,
                });
        }
        if rejected > 0 {
            tracing::warn!(
                "#water-tools: 静态装载拒绝 {} 条（校验失败或与动态条目撞名）",
                rejected
            );
        }
        // 链序：非 self（seq 升序）在前，self（builtin）恒为链底——builtin 是可替代基线
        let self_id = crate::rpc::SELF_ID;
        for chain in by_name.values_mut() {
            chain.sort_by_key(|i| (i.contributor == self_id, i.seq));
        }
        // 变更签名（含链序——顺序变化会改变生效者）
        let sig = |map: &std::collections::BTreeMap<String, Vec<StaticImpl>>| {
            map.iter()
                .map(|(name, chain)| {
                    (
                        name.clone(),
                        chain
                            .iter()
                            .map(|i| {
                                (
                                    i.contributor.clone(),
                                    serde_json::to_string(&i.descriptor).unwrap_or_default(),
                                )
                            })
                            .collect::<Vec<_>>(),
                    )
                })
                .collect::<std::collections::BTreeMap<_, _>>()
        };
        let old_owned = self
            .impls
            .iter()
            .map(|e| (e.key().clone(), e.value().clone()))
            .collect::<std::collections::BTreeMap<_, _>>();
        let old_sig = sig(&old_owned);
        let new_sig = sig(&by_name);
        let changed = old_sig != new_sig;
        if changed {
            self.impls.clear();
            for (name, chain) in by_name {
                self.impls.insert(name, chain);
            }
        }
        if changed {
            return (true, self.version.fetch_add(1, Ordering::SeqCst) + 1);
        }
        (false, self.version())
    }

    /// 注入注册校验（预留清单 #4 的 enforcement 点暂在此）：
    /// 前缀符合 source、名称不冲突（与静态通道按名互斥）、schema object；
    /// mcp 通道风险强制 C（声明不采信）
    /// 按 source 整组替换（upsert 语义）：同 source 重复注册 = 替换该组工具集——
    /// server 重启/schema 漂移后重注册天然收敛（开放问题 #3 落点）；与其他 source
    /// 的名字冲突仍拒（-32126）
    pub fn register(
        &self,
        source: &str,
        tools: Vec<ToolDescriptor>,
    ) -> Result<u64, crate::protocol::ToolsError> {
        use crate::protocol::ToolsError;
        if source.is_empty() {
            return Err(ToolsError::RegisterInvalid("source 不能为空".into()));
        }
        let prefix = match source {
            s if s.starts_with("mcp:") => format!("mcp_{}_", s[4..].replace(':', "_")),
            "skill" => "skill_".to_string(),
            "memory" => "memory_".to_string(),
            "custom" => "custom_".to_string(),
            other => return Err(ToolsError::RegisterInvalid(format!("未知 source: {other}"))),
        };
        if tools.is_empty() {
            return Err(ToolsError::RegisterInvalid("空工具列表".into()));
        }
        // 自定义工具通道（2026-10-13）：rpc 透传绑定逐条追加校验
        //（安全模型 MVP：一律 A 级 + target 白名单——manifest requires 覆盖面）
        let is_custom = source == "custom";
        for t in &tools {
            if !t.name.starts_with(&prefix) {
                return Err(ToolsError::RegisterInvalid(format!(
                    "工具名 '{}' 须以 source 前缀 '{prefix}' 开头",
                    t.name
                )));
            }
            if is_custom {
                if let Some(e) = validate_custom(t) {
                    return Err(e);
                }
            }
            if let Some(e) = self.injected_tools.get(t.name.as_str()) {
                // 同 source 的旧条目即将被整组替换——放行；他 source 占用 = 冲突
                if e.value().descriptor.source != source {
                    return Err(ToolsError::RegisterInvalid(format!(
                        "工具名冲突: {}",
                        t.name
                    )));
                }
            }
            // 静态通道占用名（含全部被禁的实现）→ 两通道互斥
            if self.impls.contains_key(&t.name) {
                return Err(ToolsError::RegisterInvalid(format!(
                    "工具名冲突（静态通道占用）: {}",
                    t.name
                )));
            }
            if t.parameters_schema.get("type").and_then(|v| v.as_str()) != Some("object") {
                return Err(ToolsError::RegisterInvalid(format!(
                    "parametersSchema 须为 object 类型: {}",
                    t.name
                )));
            }
        }
        // 整组替换：先清本 source 旧条目
        let keys: Vec<String> = self
            .injected_tools
            .iter()
            .filter(|e| e.value().descriptor.source == source)
            .map(|e| e.key().clone())
            .collect();
        for k in keys {
            self.injected_tools.remove(&k);
        }
        for mut t in tools {
            // source 归一：外层 source 参数为权威（注册方 descriptor 漏填 source 会导致
            // tools/list 的 sources 过滤与 upsert 清旧失效——服务端统一覆写）
            t.source = source.to_string();
            // mcp 通道风险强制 C（M4 复评 P0，风险档位基准见 未公开的设计文档 §1）：
            // 注入工具的实际内容来自不可信第三方 server 进程，声明不采信——
            // C=各姿势均须审批（Ask/Agent/EditAll 全 Prompt，仅 FullAccess 直通）；
            // refineable=false（声明档不可用作放宽依据）。custom 通道已由
            // validate_custom 强制 C；skill/memory 静态化后动态通道实际仅剩
            // mcp:* 与 custom（M4 复评 C3 身份绑定后动态注册者限第一方）
            if source.starts_with("mcp:") {
                t.risk.level = Risk::C;
                t.risk.refineable = false;
            }
            self.injected_tools
                .insert(t.name.clone(), InjectedTool { descriptor: t });
        }
        Ok(self.version.fetch_add(1, Ordering::SeqCst) + 1)
    }

    pub fn unregister(&self, source: &str) -> u64 {
        let prefix = match source {
            s if s.starts_with("mcp:") => format!("mcp_{}_", s[4..].replace(':', "_")),
            "skill" => "skill_".to_string(),
            "memory" => "memory_".to_string(),
            "custom" => "custom_".to_string(),
            _ => String::new(),
        };
        if !prefix.is_empty() {
            let keys: Vec<String> = self
                .injected_tools
                .iter()
                .filter(|e| e.key().starts_with(&prefix))
                .map(|e| e.key().clone())
                .collect();
            for k in keys {
                self.injected_tools.remove(&k);
            }
        }
        self.version.fetch_add(1, Ordering::SeqCst) + 1
    }
}

/// 注入通道身份绑定（M4 复评 Phase 0 C3）：source ↔ 调用方实体一一对应，
/// 防跨 source 注册混入信任待遇（如第三方以 source="skill" 注入）。
/// 自身放行（启动重放/内部路径不走 RPC 侧此检查）；custom 组=前端 CRUD（#client-*）。
/// 未知 source 不在此拒（交由 register 的"未知 source"口径统一报错）。
pub fn check_source_caller(src: &str, caller: Option<&str>) -> Option<crate::protocol::ToolsError> {
    use crate::protocol::ToolsError;
    let caller = caller.unwrap_or("");
    if caller == rpc::SELF_ID {
        return None;
    }
    let ok = match src {
        "skill" => caller == "#water-skills",
        "memory" => caller == "#water-memory",
        s if s.starts_with("mcp:") => caller == "#water-mcp",
        "custom" => caller.starts_with("#client-"),
        _ => return None, // 未知 source：register 统一拒
    };
    if ok {
        None
    } else {
        Some(ToolsError::RegisterInvalid(format!(
            "source '{src}' 与调用方 '{caller}' 不符（注入通道身份绑定）"
        )))
    }
}

/// 自定义工具条目校验（register 侧 source=="custom" 追加口径，全部 -32126）：
/// execution 必填且 target/method 非空、target ∈ 白名单、风险一律 c 级
///（refineable 任意——C 为最严档：Ask/Agent/EditAll 姿势下都 Prompt 审批，仅 FullAccess 直通）
fn validate_custom(t: &ToolDescriptor) -> Option<crate::protocol::ToolsError> {
    use crate::protocol::ToolsError;
    let Some(exec) = t.execution.as_ref() else {
        return Some(ToolsError::RegisterInvalid(format!(
            "自定义工具 '{}' 缺少 execution 绑定（target/method 必填）",
            t.name
        )));
    };
    if exec.target.trim().is_empty() || exec.method.trim().is_empty() {
        return Some(ToolsError::RegisterInvalid(format!(
            "自定义工具 '{}' 的 execution.target/method 不能为空",
            t.name
        )));
    }
    if !CUSTOM_ALLOWED_TARGETS.contains(&exec.target.as_str()) {
        return Some(ToolsError::RegisterInvalid(format!(
            "自定义工具 '{}' 的 execution.target '{}' 不在白名单（须为 water-tools requires 覆盖的插件）",
            t.name, exec.target)));
    }
    if t.risk.level != Risk::C {
        return Some(ToolsError::RegisterInvalid(format!(
            "自定义工具 '{}' 的 risk.level 须为 c（透传执行一律最严：各姿势都审批，仅 FullAccess 直通）", t.name)));
    }
    None
}

/// Mutating 工具（写串行化范围；2026-11-05 checkpoint 重构后链上仅剩写锁语义）
pub fn is_mutating(tool: &str) -> bool {
    matches!(tool, "write" | "edit" | "bash")
}

/// args 摘要（onApprovalRequested 展示，500 字符截断）
pub fn args_summary(args: &Value) -> String {
    let s = args.to_string();
    const MAX: usize = 500;
    if s.len() > MAX {
        let mut end = MAX;
        while !s.is_char_boundary(end) {
            end -= 1;
        }
        format!("{}…", &s[..end])
    } else {
        s
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{CustomExecution, RiskDecl};
    use serde_json::json;

    fn mk_static(contributor: &str, name: &str, level: Risk) -> StaticEntry {
        // source 投影镜像 contrib.rs：self→builtin，其余 plugin:<短名>
        let source = if contributor == crate::rpc::SELF_ID {
            "builtin".to_string()
        } else {
            format!("plugin:{}", contributor.trim_start_matches('#'))
        };
        StaticEntry {
            contributor: contributor.into(),
            descriptor: ToolDescriptor {
                name: name.into(),
                description: "d".into(),
                parameters_schema: json!({"type":"object"}),
                risk: RiskDecl {
                    level,
                    refineable: false,
                },
                effect: Effect::Mutating,
                source,
                version: "0.1.0".into(),
                execution: None,
                audience: crate::protocol::Audience::All,
            },
            tool: if contributor == crate::rpc::SELF_ID {
                crate::builtin::p0_builtin()
                    .into_iter()
                    .find(|t| t.name() == name)
            } else {
                None
            },
        }
    }

    #[test]
    fn builtin_registered_at_v1() {
        let reg = Registry::new();
        assert_eq!(reg.version(), 0, "空表启动");
        let (changed, v) = reg.replace_static(vec![
            mk_static(crate::rpc::SELF_ID, "read", Risk::A),
            mk_static(crate::rpc::SELF_ID, "write", Risk::B),
            mk_static(crate::rpc::SELF_ID, "bash", Risk::B),
        ]);
        assert!(changed);
        assert_eq!(v, 1, "静态装载收敛 v1");
        assert!(reg.get("read").is_some());
        assert!(reg.get("write").is_some());
        assert!(reg.get("bash").is_some());
        let descs = reg.descriptors(None);
        assert!(descs
            .iter()
            .any(|d| d.name == "read" && d.source == "builtin"));
        assert!(descs
            .iter()
            .any(|d| d.name == "bash" && d.risk.level == Risk::B));
    }

    // ── 替代链：同名多实现并存、先注册者胜、builtin 链底 ──

    #[test]
    fn replacement_chain_third_party_wins_and_builtin_bottom() {
        let reg = Registry::new();
        // self 的 read 在输入序里**在前**——链序仍应把第三方放前、builtin 链底
        let (_, v1) = reg.replace_static(vec![
            mk_static(crate::rpc::SELF_ID, "read", Risk::A),
            mk_static("#plugin-x", "read", Risk::C),
            mk_static("#plugin-y", "read", Risk::C),
            mk_static(crate::rpc::SELF_ID, "glob", Risk::A),
        ]);
        assert_eq!(v1, 1);
        // 生效 = 先注册的第三方（plugin-x）；builtin 与后到者被替代
        let (origin, _d) = reg.static_provider("read").unwrap();
        assert_eq!(origin, "#plugin-x", "第三方先注册者胜（provider 回调执行）");
        assert!(reg.get("read").is_none(), "self impl 被替代不生效");
        // tools/list 只投影生效者（同一名一份）
        let all = reg.descriptors(None);
        let reads: Vec<_> = all.iter().filter(|d| d.name == "read").collect();
        assert_eq!(reads.len(), 1);
        assert_eq!(reads[0].source, "plugin:plugin-x");
        // status 全量：read 三条（生效 1 + 被替代 2），被替代者标注胜者 source
        let impls: Vec<_> = reg
            .status_impls()
            .into_iter()
            .filter(|i| i.descriptor.name == "read")
            .collect();
        assert_eq!(impls.len(), 3);
        let eff = impls.iter().find(|i| i.effective).unwrap();
        assert_eq!(eff.contributor, "#plugin-x");
        let shadowed: Vec<&ImplInfo> = impls.iter().filter(|i| !i.effective).collect();
        assert_eq!(shadowed.len(), 2);
        assert!(shadowed
            .iter()
            .all(|i| i.shadowed_by.as_deref() == Some("plugin:plugin-x")));
        assert!(
            shadowed
                .iter()
                .any(|i| i.contributor == crate::rpc::SELF_ID),
            "builtin 链底被替代可见"
        );
    }

    // ── 开关：胜者被禁 → 链上下一个顶上；全禁 = 名字消失 ──

    #[test]
    fn switch_resurrects_next_in_chain() {
        let reg = Registry::new();
        reg.replace_static(vec![
            mk_static(crate::rpc::SELF_ID, "read", Risk::A),
            mk_static("#plugin-x", "read", Risk::C),
        ]);
        // 禁胜者（plugin-x 的 read）→ builtin read 自动回归
        let key = impl_key("read", "#plugin-x");
        let (changed, v) = reg.set_disabled(&key, true);
        assert!(changed && v == 2);
        assert!(
            reg.get("read").is_some(),
            "builtin 实现复活（进程内 impl 生效）"
        );
        let all = reg.descriptors(None);
        let reads: Vec<_> = all.iter().filter(|d| d.name == "read").collect();
        assert_eq!(reads.len(), 1);
        assert_eq!(reads[0].source, "builtin");
        // status：plugin-x 条目标 disabled + builtin 生效
        let impls = reg.status_impls();
        let px = impls.iter().find(|i| i.contributor == "#plugin-x").unwrap();
        assert!(px.disabled && !px.effective);
        // 全禁 → 名字从有效面消失（has=false，descriptors 不含）
        let (changed, _) = reg.set_disabled(&impl_key("read", crate::rpc::SELF_ID), true);
        assert!(changed);
        assert!(!reg.has("read"));
        assert!(reg.descriptors(None).iter().all(|d| d.name != "read"));
        // 恢复 → 再度生效
        reg.set_disabled(&key, false);
        assert!(
            reg.static_provider("read").is_some(),
            "恢复后第三方替代重新生效"
        );
    }

    /// 幂等重装不递增；链序变化（新第三方插队）= 变更递增
    #[test]
    fn replace_static_idempotent_and_chain_change_bumps() {
        let reg = Registry::new();
        let base = || {
            vec![
                mk_static(crate::rpc::SELF_ID, "read", Risk::A),
                mk_static("#plugin-x", "read", Risk::C),
            ]
        };
        let _ = reg.replace_static(base());
        let v = reg.version();
        let (changed, v2) = reg.replace_static(base());
        assert!(!changed && v2 == v, "幂等重装不递增");
        // 新第三方替代者插入（先注册位）→ 生效者变化 → 递增
        let mut next = base();
        next.insert(0, mk_static("#plugin-new", "read", Risk::C));
        let (changed, v3) = reg.replace_static(next);
        assert!(changed && v3 > v2);
        let (origin, _) = reg.static_provider("read").unwrap();
        assert_eq!(origin, "#plugin-new");
    }

    /// 静态-动态互斥：静态占用名（含被禁实现）后动态注册同名 → 冲突
    #[test]
    fn static_dynamic_mutual_exclusion() {
        let reg = Registry::new();
        let _ = reg.replace_static(vec![mk_static(crate::rpc::SELF_ID, "read", Risk::A)]);
        // 全禁后名字从有效面消失，但静态实现仍在——动态注册同名仍拒
        reg.set_disabled(&impl_key("read", crate::rpc::SELF_ID), true);
        assert!(!reg.has("read"));
        let err = reg
            .register(
                "skill",
                vec![ToolDescriptor {
                    name: "read".into(),
                    description: "d".into(),
                    parameters_schema: json!({"type":"object"}),
                    risk: RiskDecl {
                        level: Risk::A,
                        refineable: false,
                    },
                    source: "skill".into(),
                    effect: Effect::Mutating,
                    version: "".into(),
                    execution: None,
                    audience: crate::protocol::Audience::All,
                }],
            )
            .unwrap_err();
        assert_eq!(err.code(), -32126);
    }

    #[test]
    fn register_replaces_same_source_group() {
        let reg = Registry::new();
        let mk = |name: &str| ToolDescriptor {
            name: name.into(),
            description: "d".into(),
            parameters_schema: json!({"type":"object"}),
            risk: RiskDecl {
                level: Risk::C,
                refineable: false,
            },
            source: "mcp:srv".into(),
            effect: Effect::Mutating,
            version: "".into(),
            execution: None,
            audience: crate::protocol::Audience::All,
        };
        assert_eq!(
            reg.register("mcp:srv", vec![mk("mcp_srv_a"), mk("mcp_srv_b")])
                .unwrap(),
            1
        );
        assert!(reg.has("mcp_srv_a") && reg.has("mcp_srv_b"));
        assert_eq!(reg.register("mcp:srv", vec![mk("mcp_srv_a2")]).unwrap(), 2);
        assert!(reg.has("mcp_srv_a2"));
        assert!(!reg.has("mcp_srv_a") && !reg.has("mcp_srv_b"));
        let mut foreign = mk("mcp_srv_a2");
        foreign.source = "mcp:other".into();
        assert_eq!(
            reg.register("mcp:other", vec![foreign]).unwrap_err().code(),
            -32126
        );
    }

    #[test]
    fn register_validates_prefix_conflict_and_schema() {
        let reg = Registry::new();
        let mk = |name: &str| ToolDescriptor {
            name: name.into(),
            description: "d".into(),
            parameters_schema: json!({"type":"object"}),
            risk: RiskDecl {
                level: Risk::C,
                refineable: false,
            },
            source: "skill".into(),
            effect: Effect::Mutating,
            version: "".into(),
            execution: None,
            audience: crate::protocol::Audience::All,
        };
        assert_eq!(
            reg.register("skill", vec![mk("wrong")]).unwrap_err().code(),
            -32126
        );
        let mut bad = mk("skill_a");
        bad.parameters_schema = json!({"type":"string"});
        assert_eq!(reg.register("skill", vec![bad]).unwrap_err().code(), -32126);
        let v = reg.register("skill", vec![mk("skill_review")]).unwrap();
        assert_eq!(v, 1);
        assert!(reg.has("skill_review"));
        assert!(reg.get("skill_review").is_none()); // 注入无可执行体（SP1）
        assert!(reg.register("skill", vec![mk("skill_review")]).is_ok());
        let mut foreign = mk("skill_review");
        foreign.source = "memory".into();
        let _ = reg.unregister("skill");
        assert!(reg
            .register(
                "memory",
                vec![{
                    let mut f = foreign.clone();
                    f.name = "memory_x".into();
                    f
                }]
            )
            .is_ok());
        let mut clash = mk("memory_x");
        clash.source = "skill".into();
        assert_eq!(
            reg.register("skill", vec![clash]).unwrap_err().code(),
            -32126
        );
        let before = reg.version();
        let v = reg.unregister("skill");
        assert!(v > before);
        assert!(!reg.has("skill_review"));
    }

    #[test]
    fn mcp_source_prefix_mapping() {
        let reg = Registry::new();
        let mk = |name: &str| ToolDescriptor {
            name: name.into(),
            description: "d".into(),
            parameters_schema: json!({"type":"object"}),
            risk: RiskDecl {
                level: Risk::B,
                refineable: false,
            },
            source: "mcp:github".into(),
            effect: Effect::Mutating,
            version: "".into(),
            execution: None,
            audience: crate::protocol::Audience::All,
        };
        assert!(reg
            .register("mcp:github", vec![mk("mcp_github_create_issue")])
            .is_ok());
        assert!(reg.has("mcp_github_create_issue"));
    }

    // ── 自定义工具通道（2026-10-13）：rpc 透传绑定 ──

    fn mk_custom(name: &str) -> ToolDescriptor {
        ToolDescriptor {
            name: name.into(),
            description: "自定义透传".into(),
            parameters_schema: json!({"type":"object"}),
            risk: RiskDecl {
                level: Risk::C,
                refineable: false,
            },
            effect: Effect::Mutating,
            source: "custom".into(),
            version: "".into(),
            execution: Some(CustomExecution {
                target: "#water-memory".into(),
                method: "memory/executeTool".into(),
            }),
            audience: crate::protocol::Audience::All,
        }
    }

    #[test]
    fn custom_register_and_list_filter() {
        let reg = Registry::new();
        let v = reg
            .register("custom", vec![mk_custom("custom_a"), mk_custom("custom_b")])
            .unwrap();
        assert_eq!(v, 1);
        assert!(reg.has("custom_a") && reg.has("custom_b"));
        assert!(
            reg.get("custom_a").is_none(),
            "注入无可执行体（透传经 execution 路由）"
        );
        let (source, d) = reg.injected("custom_a").unwrap();
        assert_eq!(source, "custom");
        assert_eq!(d.execution.as_ref().unwrap().target, "#water-memory");
        let only: Vec<String> = reg
            .descriptors(Some(&["custom".into()]))
            .iter()
            .map(|d| d.name.clone())
            .collect();
        assert_eq!(only.len(), 2);
        assert!(only.contains(&"custom_a".into()) && only.contains(&"custom_b".into()));
    }

    #[test]
    fn custom_register_rejects_bad_target() {
        let reg = Registry::new();
        let mut t = mk_custom("custom_a");
        t.execution = Some(CustomExecution {
            target: "#water-llm".into(),
            method: "llm/chat".into(),
        });
        assert_eq!(reg.register("custom", vec![t]).unwrap_err().code(), -32126);
        let mut empty_t = mk_custom("custom_a");
        empty_t.execution = Some(CustomExecution {
            target: "  ".into(),
            method: String::new(),
        });
        assert_eq!(
            reg.register("custom", vec![empty_t]).unwrap_err().code(),
            -32126
        );
        assert!(!reg.has("custom_a"));
    }

    #[test]
    fn custom_register_rejects_non_c_risk() {
        let reg = Registry::new();
        let mut t = mk_custom("custom_a");
        t.risk.level = Risk::A;
        assert_eq!(reg.register("custom", vec![t]).unwrap_err().code(), -32126);
        let mut t = mk_custom("custom_a");
        t.risk.level = Risk::B;
        assert_eq!(reg.register("custom", vec![t]).unwrap_err().code(), -32126);
    }

    #[test]
    fn custom_register_rejects_missing_execution() {
        let reg = Registry::new();
        let mut t = mk_custom("custom_a");
        t.execution = None;
        assert_eq!(reg.register("custom", vec![t]).unwrap_err().code(), -32126);
    }

    #[test]
    fn custom_register_rejects_name_prefix() {
        let reg = Registry::new();
        assert_eq!(
            reg.register("custom", vec![mk_custom("my_tool")])
                .unwrap_err()
                .code(),
            -32126
        );
    }

    #[test]
    fn custom_upsert_replaces_group() {
        let reg = Registry::new();
        reg.register("custom", vec![mk_custom("custom_a"), mk_custom("custom_b")])
            .unwrap();
        assert_eq!(
            reg.register("custom", vec![mk_custom("custom_c")]).unwrap(),
            2
        );
        assert!(reg.has("custom_c"));
        assert!(!reg.has("custom_a") && !reg.has("custom_b"), "旧组整组消失");
        let before = reg.version();
        let v = reg.unregister("custom");
        assert!(v > before);
        assert!(!reg.has("custom_c"));
    }

    #[test]
    fn effect_defaults_mutating_and_stays_separate_from_write_lock() {
        assert_eq!(ToolSpec::default().effect, Effect::Mutating);
        assert_eq!(
            crate::builtin::fs_tools::ReadTool.spec().effect,
            Effect::ReadOnly
        );
        assert_eq!(
            crate::builtin::query_tools::GitTool.spec().effect,
            Effect::Mutating
        );
        assert!(
            !is_mutating("git"),
            "effect=mutating 不得隐式改变既有调度写锁名单"
        );
        assert!(!is_mutating("read"));
    }

    #[test]
    fn mutating_classification() {
        assert!(is_mutating("write"));
        assert!(is_mutating("edit"));
        assert!(is_mutating("bash"));
        assert!(!is_mutating("read"));
        assert!(!is_mutating("glob"));
        assert!(!is_mutating("git"));
    }

    #[test]
    fn register_mcp_forces_risk_c() {
        // M4 复评 P0：mcp 注入声明不采信——无论 server 声明何档一律钳 C
        //（Ask/Agent/EditAll 全姿势 Prompt，仅 FullAccess 直通；refineable=false）
        let reg = Registry::new();
        let mk = |name: &str, level: Risk| ToolDescriptor {
            name: name.into(),
            description: "d".into(),
            parameters_schema: json!({"type":"object"}),
            risk: RiskDecl {
                level,
                refineable: true,
            },
            source: "mcp:srv".into(),
            effect: Effect::Mutating,
            version: "".into(),
            execution: None,
            audience: crate::protocol::Audience::All,
        };
        reg.register(
            "mcp:srv",
            vec![mk("mcp_srv_query", Risk::A), mk("mcp_srv_write", Risk::B)],
        )
        .unwrap();
        let descs = reg.descriptors(None);
        for name in ["mcp_srv_query", "mcp_srv_write"] {
            let d = descs.iter().find(|d| d.name == name).unwrap();
            assert_eq!(d.risk.level, Risk::C, "{name} 须钳 C");
            assert!(!d.risk.refineable, "{name} refineable 须 false");
        }
    }

    #[test]
    fn source_caller_binding() {
        use super::check_source_caller;
        // 合法映射
        assert!(check_source_caller("skill", Some("#water-skills")).is_none());
        assert!(check_source_caller("memory", Some("#water-memory")).is_none());
        assert!(check_source_caller("mcp:zhipu", Some("#water-mcp")).is_none());
        assert!(check_source_caller("custom", Some("#client-abc123")).is_none());
        assert!(
            check_source_caller("custom", Some("#water-tools")).is_none(),
            "自身放行"
        );
        assert!(
            check_source_caller("anything", Some("#water-tools")).is_none(),
            "自身全放行（内部路径不走 RPC）"
        );
        // 跨 source / 伪装：全拒
        assert!(check_source_caller("skill", Some("#water-mcp")).is_some());
        assert!(check_source_caller("skill", Some("#evil")).is_some());
        assert!(check_source_caller("memory", Some("#client-x")).is_some());
        assert!(check_source_caller("mcp:srv", Some("#evil")).is_some());
        assert!(check_source_caller("custom", Some("#water-agent")).is_some());
        assert!(
            check_source_caller("skill", None).is_some(),
            "无调用方（非自身）拒"
        );
        // 未知 source 不在此处拒（register 统一报"未知 source"）
        assert!(check_source_caller("weird", Some("#evil")).is_none());
    }
}
