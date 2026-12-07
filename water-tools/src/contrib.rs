// ── 贡献目录聚合循环（未公开的设计文档 §5 + 未公开的设计文档 §3.3/§5.1）──
// 治理模型（贡献化第二批：开关 + 替代实现，取代贡献者白名单）：
// - 装载面全收：任意 Running 贡献者的静态条目装载（信任边界 = 插件安装）；
//   risk 声明即采信（2026-10-19 安装即信任裁决：不做贡献者身份歧视——
//   曾设"非第一方钳 C"（#220）已撤，其配套冒名防护（B2① 保留前缀）因误伤
//   第一方真身已被 #231 回退——身份歧视链条整体退役，治理靠替代链+开关）；
// - 解析面：同名多实现不拒——registry 按替代链收敛（先注册者胜，builtin 链底），
//   被替代条目不消失（tools/status 可见 shadowedBy）；
// - 控制面：按实现条目开关（name@contributor，#core-config private section
//   "tools" 落盘，tools/setDisabled 写路径）——胜者被禁链上下一个顶上。
// 启动基线 + plugin/stateChanged 重聚 + tools/refreshRegistry 手动兜底
// → #core-info info/contributions{extensionPoint:"tools"} → 逐条目域校验
//（主干一致/schema object/风险钳制）→ replace_static 全量换静态集
// → registryVersion 递增 → mq registryChanged。
// 重聚只管静态条目（key=贡献者实体）；动态条目（key=source）归 register/unregister。
// 供给失败保留现表（warn 降级不阻塞）——照 #core-flow refresh_registry 先例。

use std::sync::Arc;

use serde_json::{json, Value};

use crate::builtin;
use crate::protocol::{Risk, ToolDescriptor};
use crate::registry::{StaticEntry, Tool};
use crate::rpc;
use crate::State;

/// 第一方贡献者（同仓库四家）→ 专用 source 投影（展示分组用，无信任语义）
fn first_party_source(contributor: &str) -> Option<&'static str> {
    match contributor {
        rpc::SELF_ID => Some("builtin"),
        "#water-memory" => Some("memory"),
        "#water-skills" => Some("skill"),
        "#water-agent" => Some("agent"),
        _ => None,
    }
}

/// 非第一方贡献者投影：`plugin:<短名>`（去 # 前缀——照 mcp:<id> 词汇形态；
/// tools/list 的 sources 前缀过滤天然兼容）
fn plugin_source(contributor: &str) -> String {
    format!("plugin:{}", contributor.trim_start_matches('#'))
}

/// 解析 info/contributions 响应为静态装载条目（纯函数，单测可注入合成响应）。
/// 返回 (entries, skipped)：
/// - 仅吸收 state==Running 的贡献者（声明≠存活——disable/unload 随重聚移除，§5.3）；
/// - 任意 Running 贡献者可贡献（无域白名单——治理靠替代链 + 开关 + risk 钳制，
///   见模块注释）；source 投影：第一方四家专用标签，其余 plugin:<短名>；
/// - 条目校验：content 可解析为 ToolDescriptor、name==条目 id（文件名主干）、
///   schema type=object（replace_static 复核）；违规跳过 + warn；
/// - risk 声明即采信（安装即信任——2026-10-19 裁决，身份歧视钳制已撤）；
/// - 本插件条目绑定进程内 impl（执行体保留 Rust，定义数据来自贡献目录）；
/// - 同名跨贡献者**不拒**——替代链解析归 registry（先注册者胜，builtin 链底）。
pub fn parse_contributions(resp: &Value) -> (Vec<StaticEntry>, usize) {
    let contribs = resp.get("contributions").and_then(|v| v.as_array()).cloned().unwrap_or_default();
    let mut entries = Vec::new();
    let mut skipped = 0usize;
    for c in &contribs {
        let contributor = c.get("contributor").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let state = c.get("state").and_then(|v| v.as_str()).unwrap_or("");
        if contributor.is_empty() {
            continue;
        }
        if state != "Running" {
            tracing::debug!("#water-tools: 贡献者 {} 非 Running（{}），条目随重聚移除", contributor, state);
            continue;
        }
        let first_party = first_party_source(&contributor);
        for e in c.get("entries").and_then(|v| v.as_array()).cloned().unwrap_or_default() {
            let id = e.get("id").and_then(|v| v.as_str()).unwrap_or("");
            let content = e.get("content").and_then(|v| v.as_str()).unwrap_or("");
            match serde_json::from_str::<ToolDescriptor>(content) {
                Ok(mut d) => {
                    if d.name != id {
                        tracing::warn!("#water-tools: 静态条目主干不一致（id={id}, name={}），跳过", d.name);
                        skipped += 1;
                        continue;
                    }
                    // source 投影：第一方四家专用标签，其余 plugin:<短名>（纯展示
                    // 分组，无信任语义）；risk 声明即采信（安装即信任）
                    match first_party {
                        Some(source) => d.source = source.to_string(),
                        None => d.source = plugin_source(&contributor),
                    }
                    // 执行绑定二元（§6）：self=进程内 impl；其他贡献者=provider 回调
                    let tool = if contributor == rpc::SELF_ID {
                        let t = builtin_impl(&d.name);
                        if t.is_none() {
                            tracing::warn!(
                                "#water-tools: 静态条目 '{}' 声明了无执行体的工具（无 impl 绑定），跳过", d.name);
                            skipped += 1;
                            continue;
                        }
                        t
                    } else {
                        None
                    };
                    entries.push(StaticEntry { contributor: contributor.clone(), descriptor: d, tool });
                }
                Err(err) => {
                    tracing::warn!("#water-tools: 静态条目 '{}' 解析失败，跳过: {}", id, err);
                    skipped += 1;
                }
            }
        }
    }
    (entries, skipped)
}

/// 本插件进程内执行体绑定（p0_builtin 的 7 个 impl；定义数据在贡献目录 json）
fn builtin_impl(name: &str) -> Option<Arc<dyn Tool>> {
    builtin::p0_builtin().into_iter().find(|t| t.name() == name)
}

/// 重聚一次：拉取 → 解析 → 全量换静态集 → 变更则发 mq registryChanged。
/// Err = 供给失败（保留现表）；Ok(version) = 当前 registryVersion（无论是否变更）。
pub async fn reaggregate(state: &Arc<State>) -> Result<u64, String> {
    let resp = rpc::call_plugin_rpc(
        state, "#core-info", "info/contributions",
        json!({ "extensionPoint": "tools" }), 3,
    ).await?;
    let (entries, skipped) = parse_contributions(&resp);
    if skipped > 0 {
        tracing::warn!("#water-tools: 本轮聚合跳过 {} 条静态条目（见上）", skipped);
    }
    let (changed, version) = state.registry.replace_static(entries);
    if changed {
        tracing::info!("#water-tools: 静态贡献集变更 → registryVersion={}", version);
        super::publish_registry_changed(state, "static", version).await;
    }
    Ok(version)
}

/// 启动基线（initialize 后装载静态集，收敛 registryVersion=1）。
/// 重试退避照 skill_use 注入先例——#core-info start_order=1 远早于本插件，
/// 首试即成的预期路径，重试只兜启动竞态。
pub fn spawn_baseline(state: &Arc<State>) {
    let st = state.clone();
    tokio::spawn(async move {
        for attempt in 0..5 {
            tokio::time::sleep(std::time::Duration::from_secs(1 + attempt)).await;
            match reaggregate(&st).await {
                Ok(v) => {
                    tracing::info!("#water-tools: 静态贡献基线就位（registryVersion={}）", v);
                    break;
                }
                Err(e) => tracing::warn!("静态贡献基线重试 {}/5: {}", attempt + 1, e),
            }
        }
        // 追加延迟重聚兜底：后启贡献者（water-agent=120 晚于本插件 112）的
        // plugin/stateChanged 通知可能在基线窗口内被错过（读循环竞态）——
        // 10s 后追加一次重聚保证晚启贡献者入表（A2b 实测：stateChanged
        // 触发未消费时 task 缺席直到手动 refresh）
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        match reaggregate(&st).await {
            Ok(v) => tracing::info!("#water-tools: 延迟兜底重聚完成（registryVersion={}）", v),
            Err(e) => tracing::warn!("#water-tools: 延迟兜底重聚失败: {}", e),
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 真实贡献目录（contributes/tools/*.json）构造供给响应 → 解析 → 装载收敛 v1
    #[test]
    fn static_contributions_from_real_dir_load_at_v1() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "\\contributes\\tools");
        let mut entries_json = Vec::new();
        for e in std::fs::read_dir(dir).unwrap().flatten() {
            let path = e.path();
            if path.extension().map(|x| x == "json").unwrap_or(false) {
                let id = path.file_stem().unwrap().to_string_lossy().to_string();
                let content = std::fs::read_to_string(&path).unwrap();
                entries_json.push(json!({ "id": id, "content": content }));
            }
        }
        assert_eq!(entries_json.len(), 10, "10 个 builtin 一条目一文件（批3 增 bash_output/bash_stop）");
        let resp = json!({ "contributions": [
            { "contributor": rpc::SELF_ID, "state": "Running", "entries": entries_json },
        ]});
        let (entries, skipped) = parse_contributions(&resp);
        assert_eq!(skipped, 0);
        assert_eq!(entries.len(), 10);

        let reg = crate::registry::Registry::new();
        assert_eq!(reg.version(), 0, "空表启动 v0");
        let (changed, v) = reg.replace_static(entries);
        assert!(changed);
        assert_eq!(v, 1, "基线装载收敛 v1");
        for name in ["read", "write", "edit", "glob", "grep", "git", "bash", "bash_output", "bash_stop", "web_fetch"] {
            assert!(reg.get(name).is_some(), "{} 应有执行体绑定", name);
        }
        let descs = reg.descriptors(None);
        let read = descs.iter().find(|d| d.name == "read").unwrap();
        assert_eq!(read.source, "builtin");
        assert_eq!(read.risk.level, crate::protocol::Risk::A);
        assert_eq!(read.version, "0.1.0");
        let bash = descs.iter().find(|d| d.name == "bash").unwrap();
        assert_eq!(bash.risk.level, crate::protocol::Risk::B);
        assert!(bash.risk.refineable);
    }

    /// 校验矩阵：主干不一致 / 非 Running 贡献者 / 坏 JSON 均跳过
    #[test]
    fn parse_contributions_skips_invalid() {
        let resp = json!({ "contributions": [
            { "contributor": rpc::SELF_ID, "state": "Stopped",
              "entries": [{ "id": "read", "content": "{}" }] },  // 非 Running → 整体跳过
            { "contributor": "#other-plugin", "state": "Running",
              "entries": [{ "id": "x", "content": "{}" }] },      // 坏条目（缺 name 字段）→ 跳过
            { "contributor": rpc::SELF_ID, "state": "Running", "entries": [
                { "id": "mismatch", "content": "{\"name\":\"read\",\"description\":\"d\",\"parametersSchema\":{\"type\":\"object\"},\"risk\":{\"level\":\"a\"},\"version\":\"\"}" },
                { "id": "bad", "content": "not-json" },
                { "id": "glob", "content": "{\"name\":\"glob\",\"description\":\"d\",\"parametersSchema\":{\"type\":\"object\"},\"risk\":{\"level\":\"a\"},\"version\":\"\"}" },
            ]},
        ]});
        let (entries, skipped) = parse_contributions(&resp);
        assert_eq!(entries.len(), 1, "只有 glob 合法吸收");
        assert_eq!(entries[0].descriptor.name, "glob");
        assert_eq!(skipped, 3, "主干不一致 + 坏 JSON ×2（非 Running 不计 skipped）");
    }

    /// 装载面全收：任意 Running 贡献者吸收——source 投影 plugin:<短名> +
    /// 非第一方 risk 钳 C；第一方四家维持专用标签与声明值；同名跨贡献者不拒
    #[test]
    fn parse_contributions_accepts_any_contributor_declarations_honored() {
        let desc = |name: &str, risk: &str| format!(
            "{{\"name\":\"{name}\",\"description\":\"d\",\"parametersSchema\":{{\"type\":\"object\"}},\
             \"risk\":{{\"level\":\"{risk}\"}},\"version\":\"0.1.0\"}}");
        let resp = serde_json::json!({ "contributions": [
            { "contributor": "#water-memory", "state": "Running",
              "entries": [{ "id": "memory_save", "content": desc("memory_save", "a") }] },
            { "contributor": "#water-skills", "state": "Running",
              "entries": [{ "id": "skill_use", "content": desc("skill_use", "a") }] },
            { "contributor": "#water-agent", "state": "Running",
              "entries": [{ "id": "task", "content": desc("task", "b") }] },
            // 非第一方：a/b 声明 → 钳 C；c 声明不动
            { "contributor": "#plugin-fast", "state": "Running", "entries": [
                { "id": "fast_grep", "content": desc("fast_grep", "a") },
                { "id": "fast_lint", "content": desc("fast_lint", "b") },
                { "id": "fast_safe", "content": desc("fast_safe", "c") },
            ]},
            // 同名替代 builtin grep（声明 a 采信），与 self 的 grep 并存不拒
            { "contributor": "#plugin-alt", "state": "Running",
              "entries": [{ "id": "grep", "content": desc("grep", "a") }] },
            // self 的 grep（impl 绑定）——与上方第三方同名，链底被替代
            { "contributor": rpc::SELF_ID, "state": "Running",
              "entries": [{ "id": "grep", "content": desc("grep", "a") }] },
        ]});
        let (entries, skipped) = parse_contributions(&resp);
        assert_eq!(skipped, 0);
        let find = |n: &str, c: &str| entries.iter()
            .find(|e| e.descriptor.name == n && e.contributor == c).unwrap();
        // 第一方：专用标签 + 声明值维持
        assert_eq!(find("memory_save", "#water-memory").descriptor.source, "memory");
        assert_eq!(find("memory_save", "#water-memory").descriptor.risk.level, Risk::A);
        assert_eq!(find("task", "#water-agent").descriptor.source, "agent");
        assert_eq!(find("task", "#water-agent").descriptor.risk.level, Risk::B);
        // 非第一方：plugin:<短名> 投影 + risk 声明即采信（2026-10-19 安装即信任
        // 裁决——身份歧视钳制已撤，a/b/c 声明值维持）
        assert_eq!(find("fast_grep", "#plugin-fast").descriptor.source, "plugin:plugin-fast");
        assert_eq!(find("fast_grep", "#plugin-fast").descriptor.risk.level, Risk::A);
        assert_eq!(find("fast_lint", "#plugin-fast").descriptor.risk.level, Risk::B);
        assert_eq!(find("fast_safe", "#plugin-fast").descriptor.risk.level, Risk::C);
        // 同名不拒：#plugin-alt 的 grep 与 self 的 grep（impl 绑定）并存
        assert!(find("grep", "#plugin-alt").tool.is_none(), "第三方条目无进程内执行体（provider 回调）");
        assert!(find("grep", rpc::SELF_ID).tool.is_some());

        // 装载后链解析：第三方 grep 生效（provider），builtin grep 被替代
        let reg = crate::registry::Registry::new();
        let _ = reg.replace_static(entries);
        let (origin, d) = reg.static_provider("grep").expect("第三方 grep 生效");
        assert_eq!(origin, "#plugin-alt");
        assert_eq!(d.risk.level, Risk::A, "替代 builtin 的第三方条目声明采信（安装即信任）");
        assert!(reg.get("grep").is_none(), "builtin impl 被替代不生效");
        let (origin, _) = reg.static_provider("task").expect("task 经 origin 路由");
        assert_eq!(origin, "#water-agent");
        assert!(reg.static_provider("read").is_none(), "self 条目有 impl，不属 provider 查取");
    }
}
