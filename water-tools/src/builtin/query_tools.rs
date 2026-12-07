// ── 查询工具：glob / grep（#core-search 桥）/ git（#core-git 桥）──
// 迁自 water-agent src/tools/query_tools.rs。

use async_trait::async_trait;
use serde_json::{json, Value};

use crate::protocol::{Effect, Risk, ToolOutput};
use crate::registry::{Tool, ToolContext, ToolSpec};
use crate::rpc::call_plugin_rpc;

pub struct GlobTool;
pub struct GrepTool;
pub struct GitTool;

/// 超限补取上限（帧安全口径：约 0.5-1MB JSON——fs/readFile 8MB 通道内的零头；
/// 后端 total 超此值时落盘为"前 N 条"并在注记中如实说明）
const SPILL_FETCH_MAX: u64 = 5_000;

/// 超限完整清单落盘（一次性 write；无会话/超限/失败返回 None → 注记降级）
async fn spill_full_list(ctx: &ToolContext, name: &str, text: &str) -> Option<String> {
    let sid = ctx.session_id.as_deref()?;
    match call_plugin_rpc(
        &ctx.state,
        "#water-session",
        "session/attachment/write",
        json!({ "sessionId": sid, "name": name, "content": text }),
        30,
    )
    .await
    {
        Ok(v) if !v["capped"].as_bool().unwrap_or(false) => v["path"].as_str().map(String::from),
        _ => None,
    }
}

/// P0 附件导航：显式指定 path（含 gitignore 内的会话附件 data 目录）→ 搜索
/// 关闭 hidden/gitignore（对齐 ZCode glob "including hidden and ignored files"；
/// 缺省会话目录搜索保持 ignore 护栏——巨工作区默认搜索不受影响）
fn no_ignore_hint(path_given: bool) -> bool {
    path_given
}

/// 超限注记（导航优先；落盘失败降级为收窄建议）
fn overflow_note(
    kind: &str,
    total: usize,
    shown: usize,
    spilled: usize,
    path: Option<&str>,
) -> String {
    match path {
        Some(p) => format!(
            "\n…（共 {total} 条，仅显示前 {shown} 条；完整清单（前 {spilled} 条{more}）已保存：{p}。定位：grep <关键词> \"{p}\" 拿行号，read \"{p}\" offset=<行号> limit=N 续读）",
            more = if spilled < total { "，其余请收窄查询" } else { "" }),
        None => format!("\n…（共 {total} 条，仅显示前 {shown} 条，请收窄 {kind} 范围）"),
    }
}

#[async_trait]
impl Tool for GlobTool {
    fn name(&self) -> &str {
        "glob"
    }
    fn risk_level(&self) -> Risk {
        Risk::A
    }

    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "glob".into(),
            effect: Effect::ReadOnly,
            description: "按 glob 模式列出文件（如 src/**/*.rs；缺省搜索会话目录，可用 path 指定起点（无目录会话须给绝对 path）；最多 100 条，超限完整清单自动保存为会话附件并在注记给出路径）".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "pattern": { "type": "string", "description": "glob 模式（** 跨目录，* 段内任意）" },
                    "path": { "type": "string", "description": "搜索起点（可选；缺省会话目录；无目录会话必须给绝对路径）" },
                },
                "required": ["pattern"],
            }),
        }
    }

    async fn execute(&self, args: Value, ctx: &ToolContext) -> ToolOutput {
        let pattern = args["pattern"].as_str().unwrap_or("");
        if pattern.is_empty() {
            return ToolOutput::err("缺少 pattern 参数。");
        }
        // 作用域起点（2026-11-02 可用性第一）：显式 path > 会话目录；两者皆空引导
        let base = match args["path"].as_str().filter(|s| !s.is_empty()) {
            Some(p) => p.to_string(),
            None if ctx.root_path.is_empty() => {
                return ToolOutput::err(
                    "本会话未绑定目录——请用 path 参数给绝对搜索起点，或先为会话设置目录。",
                )
            }
            None => ctx.root_path.clone(),
        };
        let inline_max = ctx.state.truncation.read().unwrap().glob_max;
        let no_ignore = no_ignore_hint(args["path"].as_str().filter(|s| !s.is_empty()).is_some());
        match call_plugin_rpc(
            &ctx.state,
            "#core-search",
            "search/glob",
            json!({ "rootPath": base, "pattern": pattern, "maxResults": inline_max,
                    "noIgnore": no_ignore }),
            75,
        )
        .await
        {
            Ok(v) => {
                let files: Vec<String> = v["files"]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .filter_map(|f| f.as_str().map(String::from))
                            .collect()
                    })
                    .unwrap_or_default();
                let total = v["total"].as_u64().unwrap_or(files.len() as u64) as usize;
                if files.is_empty() {
                    return ToolOutput::ok(
                        "无匹配文件。".to_string(),
                        format!("glob {pattern}（0）"),
                    );
                }
                let mut text = files.join("\n");
                if total > inline_max {
                    // 补取完整清单（帧安全上限 SPILL_FETCH_MAX）落盘为会话附件
                    let spilled = match call_plugin_rpc(
                        &ctx.state,
                        "#core-search",
                        "search/glob",
                        json!({ "rootPath": base, "pattern": pattern, "maxResults": SPILL_FETCH_MAX,
                                "noIgnore": no_ignore }),
                        75,
                    )
                    .await
                    {
                        Ok(v2) => v2["files"]
                            .as_array()
                            .map(|a| {
                                a.iter()
                                    .filter_map(|f| f.as_str())
                                    .collect::<Vec<_>>()
                                    .join("\n")
                            })
                            .unwrap_or_default(),
                        Err(_) => files
                            .iter()
                            .map(|s| s.as_str())
                            .collect::<Vec<_>>()
                            .join("\n"),
                    };
                    let n = spilled.lines().count();
                    let path = if !spilled.is_empty() {
                        spill_full_list(ctx, &format!("glob-{}.txt", ctx.call_id), &spilled).await
                    } else {
                        None
                    };
                    text.push_str(&overflow_note(
                        "pattern",
                        total,
                        inline_max,
                        n,
                        path.as_deref(),
                    ));
                }
                if v["truncated"].as_bool().unwrap_or(false)
                    || v["timedOut"].as_bool().unwrap_or(false)
                {
                    text.push_str("\n[注意：命中过多或工作区过大，遍历提前截止，结果可能不全]");
                }
                ToolOutput::ok(text, format!("glob {pattern}（{}）", total))
            }
            Err(e) => ToolOutput::err(format!(
                "文件搜索失败（{e}）。请检查 pattern 语法（如 src/**/*.rs）。"
            )),
        }
    }
}

#[async_trait]
impl Tool for GrepTool {
    fn name(&self) -> &str {
        "grep"
    }
    fn risk_level(&self) -> Risk {
        Risk::A
    }

    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "grep".into(),
            effect: Effect::ReadOnly,
            description: "内容搜索（query 默认按字面量匹配；返回 路径:行号:内容，最多 250 条；缺省搜索会话目录，可用 path 指定起点（无目录会话须给绝对 path）；超限完整清单自动保存为会话附件并在注记给出路径）".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "query": { "type": "string", "description": "搜索文本（默认字面量；regex=true 时为正则）" },
                    "include": { "type": "string", "description": "可选 glob 过滤（如 *.rs；无 / 时匹配任意目录）" },
                    "regex": { "type": "boolean", "description": "按正则解释 query（默认 false 字面量）" },
                    "path": { "type": "string", "description": "搜索起点（可选；缺省会话目录；无目录会话必须给绝对路径）" },
                },
                "required": ["query"],
            }),
        }
    }

    async fn execute(&self, args: Value, ctx: &ToolContext) -> ToolOutput {
        let query = args["query"].as_str().unwrap_or("");
        if query.is_empty() {
            return ToolOutput::err("缺少 query 参数。");
        }
        // 作用域起点（2026-11-02 可用性第一）：显式 path > 会话目录；两者皆空引导
        let base = match args["path"].as_str().filter(|s| !s.is_empty()) {
            Some(p) => p.to_string(),
            None if ctx.root_path.is_empty() => {
                return ToolOutput::err(
                    "本会话未绑定目录——请用 path 参数给绝对搜索起点，或先为会话设置目录。",
                )
            }
            None => ctx.root_path.clone(),
        };
        // 服务端以 SEARCH_TIMEOUT(60s) 有界，客户端超时留裕量
        let inline_max = ctx.state.truncation.read().unwrap().grep_max_matches;
        let no_ignore = no_ignore_hint(args["path"].as_str().filter(|s| !s.is_empty()).is_some());
        let mut params = json!({
            "rootPath": base,
            "query": query,
            "fixedStrings": !args["regex"].as_bool().unwrap_or(false),
            "maxResults": inline_max,
            "noIgnore": no_ignore,
        });
        if let Some(inc) = args["include"].as_str().filter(|s| !s.is_empty()) {
            params["include"] = json!(inc);
        }
        match call_plugin_rpc(
            &ctx.state,
            "#core-search",
            "search/contentSync",
            params.clone(),
            75,
        )
        .await
        {
            Ok(v) => {
                let matches: Vec<(String, u64, String)> = v["matches"]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .filter_map(|m| {
                                Some((
                                    m["path"].as_str()?.to_string(),
                                    m["line"].as_u64()?,
                                    m["text"].as_str().unwrap_or("").to_string(),
                                ))
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let total = v["total"].as_u64().unwrap_or(matches.len() as u64) as usize;
                if matches.is_empty() {
                    return ToolOutput::ok(
                        "无匹配内容。".to_string(),
                        format!("grep {query}（0）"),
                    );
                }
                let mut text = matches
                    .iter()
                    .map(|(p, l, t)| format!("{p}:{l}: {t}"))
                    .collect::<Vec<_>>()
                    .join("\n");
                if total > inline_max {
                    // 补取完整清单（帧安全上限）落盘为会话附件
                    let mut p2 = params.clone();
                    p2["maxResults"] = json!(SPILL_FETCH_MAX);
                    let spilled = match call_plugin_rpc(
                        &ctx.state,
                        "#core-search",
                        "search/contentSync",
                        p2,
                        75,
                    )
                    .await
                    {
                        Ok(v2) => v2["matches"]
                            .as_array()
                            .map(|a| {
                                a.iter()
                                    .filter_map(|m| {
                                        Some(format!(
                                            "{}:{}: {}",
                                            m["path"].as_str()?,
                                            m["line"].as_u64()?,
                                            m["text"].as_str().unwrap_or("")
                                        ))
                                    })
                                    .collect::<Vec<_>>()
                                    .join("\n")
                            })
                            .unwrap_or_default(),
                        Err(_) => matches
                            .iter()
                            .map(|(p, l, t)| format!("{p}:{l}: {t}"))
                            .collect::<Vec<_>>()
                            .join("\n"),
                    };
                    let n = spilled.lines().count();
                    let path = if !spilled.is_empty() {
                        spill_full_list(ctx, &format!("grep-{}.txt", ctx.call_id), &spilled).await
                    } else {
                        None
                    };
                    text.push_str(&overflow_note(
                        "include/path",
                        total,
                        inline_max,
                        n,
                        path.as_deref(),
                    ));
                }
                if v["truncated"].as_bool().unwrap_or(false)
                    || v["timedOut"].as_bool().unwrap_or(false)
                {
                    text.push_str("\n[注意：命中过多或工作区过大，扫描提前截止，总数为下界]");
                }
                ToolOutput::ok(text, format!("grep {query}（{}）", total))
            }
            Err(e) => ToolOutput::err(format!(
                "内容搜索失败（{e}）。请简化 query 或加 include 过滤。"
            )),
        }
    }
}

/// git 子命令白名单（push/reset 等走 bash 经 guard 拆分审计；
/// init 2026-10-14 补齐——AI 自建快照能力的前提，严审批 C 级）
pub fn allowed_subcommand(sub: &str) -> bool {
    matches!(
        sub,
        "status" | "diff" | "current_branch" | "commit" | "init"
    )
}

/// #core-git NotInitialized（-32064）：会话未建，initialize 后可重试
fn needs_git_init(err: &str) -> bool {
    err.contains("-32064") || err.contains("未初始化 git 会话")
}

#[async_trait]
impl Tool for GitTool {
    fn name(&self) -> &str {
        "git"
    }
    fn risk_level(&self) -> Risk {
        Risk::B
    } // 静态上限 B（commit）；refine 细分

    fn refine_risk(&self, args: &Value) -> Risk {
        match args["subcommand"].as_str().unwrap_or("") {
            "status" | "diff" | "current_branch" => Risk::A,
            "init" => Risk::C, // 建仓库+全量 baseline 提交：严审批（guard C 级永不自动 Act）
            _ => Risk::B,
        }
    }

    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "git".into(),
            effect: Effect::Mutating,
            description: "git 只读子命令（status/diff/current_branch）、commit 与 init（初始化工作区为 git 仓库并写 baseline 提交，严审批）；push/reset 等请用 bash（将被严格审批）".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "subcommand": { "type": "string", "enum": ["status", "diff", "current_branch", "commit", "init"] },
                    "repo": { "type": "string", "description": "git 仓库根（可选；缺省会话目录；无目录会话必须给绝对路径）" },
                    "path": { "type": "string", "description": "diff 限定文件（可选）" },
                    "message": { "type": "string", "description": "commit 消息（commit 必填）" },
                },
                "required": ["subcommand"],
            }),
        }
    }

    async fn execute(&self, args: Value, ctx: &ToolContext) -> ToolOutput {
        let sub = args["subcommand"].as_str().unwrap_or("");
        if !allowed_subcommand(sub) {
            return ToolOutput::err(format!(
                "不支持的 git 子命令 '{sub}'（白名单：status/diff/current_branch/commit/init）。push/reset/checkout 等请改用 bash 工具，将经权限审批。"));
        }
        // 仓库根（2026-11-02 可用性第一）：显式 repo > 会话目录；两者皆空引导
        let base = match args["repo"].as_str().filter(|s| !s.is_empty()) {
            Some(p) => p.to_string(),
            None if ctx.root_path.is_empty() => {
                return ToolOutput::err(
                    "本会话未绑定目录——请用 repo 参数给绝对仓库路径，或先为会话设置目录。",
                )
            }
            None => ctx.root_path.clone(),
        };
        // init：本地 git2（不经 #core-git——它只管已有仓库的会话面）；
        // checkpoint 引擎已迁 #water-agent（2026-11-05 重构），此处仅保留 init 落点——
        // 幂等（已是含提交仓库直接返回说明）。同步全量扫描 + 提交，包 spawn_blocking 防阻塞运行时
        if sub == "init" {
            let root = std::path::PathBuf::from(&base);
            return match tokio::task::spawn_blocking(move || {
                crate::checkpoint::init_baseline_repo(&root)
            })
            .await
            {
                Ok(Ok(msg)) => ToolOutput::ok(msg, "git init"),
                Ok(Err(e)) => {
                    ToolOutput::err(format!("git init 失败（{e}）。请检查仓库路径与磁盘权限。"))
                }
                Err(e) => ToolOutput::err(format!("git init 任务异常（{e}）。请重试。")),
            };
        }
        let (method, params) = match sub {
            "status" => ("git/status", json!({ "rootPath": base })),
            "diff" => {
                let mut p = json!({ "rootPath": base });
                if let Some(path) = args["path"].as_str().filter(|s| !s.is_empty()) {
                    p["path"] = json!(path);
                }
                ("git/diffText", p)
            }
            "current_branch" => ("git/branch", json!({ "rootPath": base })),
            "commit" => {
                let msg = args["message"].as_str().unwrap_or("");
                if msg.is_empty() {
                    return ToolOutput::err("commit 子命令需要 message 参数。");
                }
                ("git/commit", json!({ "rootPath": base, "message": msg }))
            }
            _ => unreachable!(),
        };
        let mut result = call_plugin_rpc(&ctx.state, "#core-git", method, params.clone(), 30).await;
        // #core-git 按 rootPath 惰性建会话：没开过 Git 面板的客户端（移动端必现，
        // 桌面端不开 Git 视图同理）首次调用报 -32064。此处自动补 git/initialize 后
        // 重试一次——initialize 幂等、非仓库 root 返回 isRepo:false 不报错（重试
        // 仍 -32064 即真非仓库，走下方错误提示）。
        if let Err(e) = &result {
            if needs_git_init(e) {
                let _ = call_plugin_rpc(
                    &ctx.state,
                    "#core-git",
                    "git/initialize",
                    json!({ "rootPath": base }),
                    30,
                )
                .await;
                result = call_plugin_rpc(&ctx.state, "#core-git", method, params, 30).await;
            }
        }
        match result {
            Ok(v) => {
                let text = serde_json::to_string_pretty(&v).unwrap_or_default();
                let capped = if text.len() > 20 * 1024 {
                    let mut end = 20 * 1024;
                    while !text.is_char_boundary(end) {
                        end -= 1;
                    }
                    let path =
                        spill_full_list(ctx, &format!("git-{}.txt", ctx.call_id), &text).await;
                    match path {
                        Some(p) => format!("{}…\n[截断：结果超 20KB；完整结果已保存：{p}。定位：grep <关键词> \"{p}\" 拿行号，read \"{p}\" offset=<行号> 续读]", &text[..end]),
                        None => format!("{}…\n[截断：结果超 20KB]", &text[..end]),
                    }
                } else {
                    text
                };
                ToolOutput::ok(capped, format!("git {sub}"))
            }
            Err(e) => ToolOutput::err(format!("git {sub} 失败（{e}）。请确认工作区是 git 仓库。")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn glob_spec_and_risk() {
        let t = GlobTool;
        assert_eq!(t.name(), "glob");
        assert_eq!(t.risk_level(), Risk::A);
        assert_eq!(
            t.spec().input_schema["required"],
            serde_json::json!(["pattern"])
        );
    }

    /// P0 附件导航：显式 path → noIgnore（缺省会话目录搜索保持 ignore 护栏）
    #[test]
    fn no_ignore_hint_explicit_path_only() {
        assert!(
            no_ignore_hint(true),
            "显式指定路径（含 gitignore 内附件目录）→ 关 ignore"
        );
        assert!(!no_ignore_hint(false), "缺省会话目录 → 保持 ignore 护栏");
    }

    #[test]
    fn grep_spec() {
        let t = GrepTool;
        assert_eq!(
            t.spec().input_schema["required"],
            serde_json::json!(["query"])
        );
    }

    #[test]
    fn needs_git_init_matches_not_initialized_only() {
        // #core-git NotInitialized：code 或中文短语任一命中即触发自动 initialize 重试
        assert!(needs_git_init(
            "-32064: 工作区未初始化 git 会话: F:/x；请先 git/initialize"
        ));
        assert!(needs_git_init("工作区未初始化 git 会话: /tmp/x"));
        // 其他错误（非仓库/超时/参数）不触发重试路径
        assert!(!needs_git_init("-32065: 其他错误"));
        assert!(!needs_git_init("call timeout"));
    }

    #[test]
    fn git_subcommand_risk() {
        let t = GitTool;
        assert_eq!(
            t.refine_risk(&serde_json::json!({"subcommand":"status"}),),
            Risk::A
        );
        assert_eq!(
            t.refine_risk(&serde_json::json!({"subcommand":"diff"}),),
            Risk::A
        );
        assert_eq!(
            t.refine_risk(&serde_json::json!({"subcommand":"current_branch"}),),
            Risk::A
        );
        assert_eq!(
            t.refine_risk(&serde_json::json!({"subcommand":"commit"}),),
            Risk::B
        );
        assert_eq!(
            t.refine_risk(&serde_json::json!({"subcommand":"init"}),),
            Risk::C
        ); // 严审批
    }

    #[test]
    fn git_subcommand_whitelist() {
        assert!(allowed_subcommand("status"));
        assert!(allowed_subcommand("diff"));
        assert!(allowed_subcommand("current_branch"));
        assert!(allowed_subcommand("commit"));
        assert!(allowed_subcommand("init")); // 2026-10-14 补齐（自建快照能力前提）
        assert!(!allowed_subcommand("push")); // 走 bash 拦截
        assert!(!allowed_subcommand("reset")); // 走 bash 拦截
        assert!(!allowed_subcommand("checkout"));
    }
}
