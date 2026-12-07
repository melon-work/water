// ── 文件工具：read / write / edit（#core-fs 桥）──
// 迁自 water-agent src/tools/fs_tools.rs（ToolContext 改 #water-tools 形态）。

use async_trait::async_trait;
use serde_json::{json, Value};

use crate::protocol::{Effect, Risk, ToolOutput};
use crate::registry::{Tool, ToolContext, ToolSpec};
use crate::rpc::call_plugin_rpc;

pub struct ReadTool;
pub struct WriteTool;
pub struct EditTool;

/// #core-fs 的明确 JSON-RPC 拒绝是失败；本地响应未确认时不得宣称文件未修改。
fn fs_rpc_error(action: &str, error: &str, guidance: &str) -> ToolOutput {
    let content = if crate::protocol::is_json_rpc_rejection(error) {
        format!("{action}失败（{error}）。{guidance}")
    } else {
        format!("{action}结果未确认（{error}）。对端可能已处理请求，请先 read 对账当前文件状态。{guidance}")
    };
    ToolOutput::from_rpc_error(content, error)
}

/// 相对路径以会话工作区根为基准解析（#core-fs 按后端进程 CWD canonicalize，
/// 相对路径透传会落到后端安装目录——LLM 常给相对路径，必须在工具层归一）
pub fn resolve_ws_path(root: &str, path: &str) -> String {
    let p = std::path::Path::new(path);
    if p.is_absolute() {
        path.to_string()
    } else {
        std::path::Path::new(root)
            .join(p)
            .to_string_lossy()
            .into_owned()
    }
}

/// rootless 路径判定（2026-11-02 可用性第一）：绝对路径任何时候可用（透传）；
/// 相对路径以会话目录为锚——无目录会话引导改绝对路径或先设目录（引导而非拒绝：
/// 绝对路径形态照常工作）。
pub fn resolve_rootless(root: &str, path: &str) -> Result<String, String> {
    if std::path::Path::new(path).is_absolute() {
        Ok(path.to_string())
    } else if root.is_empty() {
        Err(format!(
            "路径 '{path}' 是相对路径，而本会话未绑定目录——请改用绝对路径，或先为会话设置目录（Composer 目录 pill）"))
    } else {
        Ok(resolve_ws_path(root, path))
    }
}

#[async_trait]
impl Tool for ReadTool {
    fn name(&self) -> &str {
        "read"
    }
    fn risk_level(&self) -> Risk {
        Risk::A
    }

    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "read".into(),
            effect: Effect::ReadOnly,
            description: "读取文件内容（UTF-8；大文件缺省截断前部 16KB——带 offset/limit 按行区间续读，或先用 grep 定位行号）".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string", "description": "文件路径（工作区相对路径或绝对路径——绝对路径透传）" },
                    "offset": { "type": "integer", "description": "起始行号（1-based；提供 offset/limit 之一即进入行区间模式，单次上限 2000 行）" },
                    "limit": { "type": "integer", "description": "读取行数（上限 2000，超出截断并在注记标明）" },
                },
                "required": ["path"],
            }),
        }
    }

    async fn execute(&self, args: Value, ctx: &ToolContext) -> ToolOutput {
        let path = args["path"].as_str().unwrap_or("");
        if path.is_empty() {
            return ToolOutput::err("缺少 path 参数。请提供工作区相对路径或绝对路径。");
        }
        let resolved = match resolve_rootless(&ctx.root_path, path) {
            Ok(p) => p,
            Err(e) => return ToolOutput::err(e),
        };
        // 行区间模式参数（任一提供即生效；offset ≥1）
        let offset = args["offset"].as_u64().filter(|&v| v >= 1);
        let limit = args["limit"].as_u64().filter(|&v| v >= 1);
        let max_bytes = ctx.state.truncation.read().unwrap().read_max_bytes;
        match call_plugin_rpc(
            &ctx.state,
            "#core-fs",
            "fs/readFile",
            json!({ "path": resolved, "maxBytes": 8388608 }),
            15,
        )
        .await
        {
            Ok(v) => {
                let content = v["content"].as_str().unwrap_or("").to_string();
                if offset.is_some() || limit.is_some() {
                    read_line_range(&content, offset, limit, path)
                } else if content.len() > max_bytes {
                    let mut end = max_bytes;
                    while !content.is_char_boundary(end) {
                        end -= 1;
                    }
                    let kept_lines = content[..end].lines().count();
                    let total_lines = content.lines().count() as u64;
                    let mut out = ToolOutput::ok(
                        format!("{}…\n[截断：文件共 {total_lines} 行 {} 字节，仅显示前部 {kept_lines} 行。用 offset/limit 按行区间续读，或 grep 定位行号]",
                            &content[..end], content.len()),
                        format!("read {}（截断）", path),
                    );
                    out.truncated = true;
                    out
                } else {
                    ToolOutput::ok(content, format!("read {}", path))
                }
            }
            Err(e) => fs_rpc_error("读取文件", &e, "请确认路径存在；可用 glob 搜索正确路径。"),
        }
    }
}

/// 行区间读取（P0）：1-based offset + limit 切窗，上限 2000 行；注记自带
/// 行数坐标（模型续读/定位的锚点）
fn read_line_range(
    content: &str,
    offset: Option<u64>,
    limit: Option<u64>,
    path: &str,
) -> ToolOutput {
    const MAX_LINES: u64 = 2_000;
    let lines: Vec<&str> = content.lines().collect();
    let total = lines.len() as u64;
    if total == 0 {
        return ToolOutput::err(format!("文件为空（0 行），无可读行区间。"));
    }
    let start = offset.unwrap_or(1);
    if start > total {
        return ToolOutput::err(format!(
            "offset={start} 超出文件总行数 {total}。有效范围 1-{total}。"
        ));
    }
    let take = limit.unwrap_or(MAX_LINES).min(MAX_LINES);
    let end = (start - 1 + take).min(total);
    let slice = lines[(start - 1) as usize..end as usize].join("\n");
    let mut out = ToolOutput::ok(
        format!(
            "{slice}\n[文件共 {total} 行 {} 字节；本次显示第 {start}-{end} 行]",
            content.len()
        ),
        format!("read {}（{}-{} 行）", path, start, end),
    );
    if end < total || take < limit.unwrap_or(MAX_LINES) {
        out.truncated = true;
    }
    out
}

#[async_trait]
impl Tool for WriteTool {
    fn name(&self) -> &str {
        "write"
    }
    fn risk_level(&self) -> Risk {
        Risk::B
    }

    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "write".into(),
            effect: Effect::Mutating,
            description: "写入文件（整文件覆盖；工作区内）".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string" },
                    "content": { "type": "string" },
                },
                "required": ["path", "content"],
            }),
        }
    }

    async fn execute(&self, args: Value, ctx: &ToolContext) -> ToolOutput {
        let path = args["path"].as_str().unwrap_or("");
        let content = args["content"].as_str().unwrap_or("");
        if path.is_empty() {
            return ToolOutput::err("缺少 path 参数。");
        }
        let resolved = match resolve_rootless(&ctx.root_path, path) {
            Ok(p) => p,
            Err(e) => return ToolOutput::err(e),
        };
        // 父目录不自动创建（2026-11-02 用户裁决）：编码场景父目录几乎总应已存在，
        // 不存在是强路径错误信号（拼错目录/层级搞错）——报错是纠错反馈而非可用性
        // 障碍（可用性第一原则针对机制性拒绝，不覆盖参数校验），自动创建会把
        // 错误路径静默落实成真实目录。错误文案明确指引检查层级。
        match write_file_upsert(ctx, &resolved, content).await {
            Ok(_) => ToolOutput::ok(
                format!("已写入 {}（{} 字节）", path, content.len()),
                format!("write {}（+{}B）", path, content.len())),
            Err(e) => fs_rpc_error(
                "写入",
                &e,
                "若为父目录不存在：请检查路径层级是否写错（父目录须已存在）；确需新目录结构，请先确认目录名无误再创建。",
            ),
        }
    }
}

/// fs/writeFile 两模式（无单参数 upsert）：stat 探测选 createIfNotExists；
/// 对立错误（TOCTOU 窗口）按对立模式重试一次兜底——与 plugin-flow/plugin-task 同款。
async fn write_file_upsert(ctx: &ToolContext, path: &str, content: &str) -> Result<(), String> {
    let exists = call_plugin_rpc(
        &ctx.state,
        "#core-fs",
        "fs/stat",
        json!({ "path": path }),
        10,
    )
    .await
    .is_ok();
    let mut create_mode = !exists;
    loop {
        let r = call_plugin_rpc(
            &ctx.state,
            "#core-fs",
            "fs/writeFile",
            json!({ "path": path, "content": content, "createIfNotExists": create_mode }),
            30,
        )
        .await;
        match r {
            Ok(_) => return Ok(()),
            Err(e) => {
                let code = e
                    .split(':')
                    .next()
                    .and_then(|c| c.trim().parse::<i64>().ok());
                let retry = match (create_mode, code) {
                    (true, Some(-32013)) => Some(false),
                    (false, Some(c)) if c == -32010 || c == -32001 => Some(true),
                    _ => None,
                };
                match retry {
                    Some(next) => create_mode = next,
                    None => return Err(e),
                }
            }
        }
    }
}

/// search_replace：精确唯一匹配替换（多处命中报错引导提供更长上下文）
pub fn search_replace(content: &str, old: &str, new: &str) -> Result<String, String> {
    if old.is_empty() {
        return Err("old_string 为空。请提供要替换的原文段。".into());
    }
    let count = content.matches(old).count();
    match count {
        0 => Err(
            "未找到匹配段。请重新 read 文件确认当前内容（可能已被改动），再提供精确的 old_string。"
                .into(),
        ),
        1 => Ok(content.replacen(old, new, 1)),
        n => Err(format!(
            "匹配段出现 {n} 处，无法唯一替换。请扩大 old_string 上下文（含前后若干行）使其唯一。"
        )),
    }
}

#[async_trait]
impl Tool for EditTool {
    fn name(&self) -> &str {
        "edit"
    }
    fn risk_level(&self) -> Risk {
        Risk::B
    }

    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "edit".into(),
            effect: Effect::Mutating,
            description: "编辑文件（search_replace：精确替换唯一匹配段）".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string" },
                    "old_string": { "type": "string" },
                    "new_string": { "type": "string" },
                },
                "required": ["path", "old_string", "new_string"],
            }),
        }
    }

    async fn execute(&self, args: Value, ctx: &ToolContext) -> ToolOutput {
        let path = args["path"].as_str().unwrap_or("");
        let old = args["old_string"].as_str().unwrap_or("");
        let new = args["new_string"].as_str().unwrap_or("");
        if path.is_empty() {
            return ToolOutput::err("缺少 path 参数。");
        }
        // 读当前内容 → search_replace → 写回（old→new 相同短路）
        if old == new {
            return ToolOutput::err("old_string 与 new_string 相同，无编辑效果。请检查参数。");
        }
        let resolved = match resolve_rootless(&ctx.root_path, path) {
            Ok(p) => p,
            Err(e) => return ToolOutput::err(e),
        };
        let current = match call_plugin_rpc(
            &ctx.state,
            "#core-fs",
            "fs/readFile",
            json!({ "path": resolved, "maxBytes": 8388608 }),
            15,
        )
        .await
        {
            Ok(v) => v["content"].as_str().unwrap_or("").to_string(),
            Err(e) => {
                return fs_rpc_error("读取文件", &e, "无法确认编辑前提，请先 read 确认文件内容。")
            }
        };
        let updated = match search_replace(&current, old, new) {
            Ok(u) => u,
            Err(e) => return ToolOutput::err(e),
        };
        match call_plugin_rpc(
            &ctx.state,
            "#core-fs",
            "fs/writeFile",
            json!({ "path": resolved, "content": updated }),
            30,
        )
        .await
        {
            Ok(_) => ToolOutput::ok(
                format!(
                    "已编辑 {}（替换 1 处，{} → {} 字节）",
                    path,
                    current.len(),
                    updated.len()
                ),
                format!("edit {}（1 处）", path),
            ),
            Err(e) => fs_rpc_error("写回", &e, "重试前必须核对当前内容，避免重复或覆盖写入。"),
        }
    }
}

#[cfg(test)]
mod replace_tests {
    use super::*;

    #[test]
    fn rpc_timeout_does_not_assert_file_unchanged() {
        let out = fs_rpc_error("写回", "call timeout", "重试前必须核对当前内容。");
        assert_eq!(out.outcome, crate::protocol::ToolOutcome::OutcomeUnknown);
        assert_eq!(
            out.retry_policy.mode,
            crate::protocol::RetryMode::ReconcileRequired
        );
        assert!(!out.content.contains("文件未被修改"));
        assert!(out.content.contains("结果未确认"));
        let rejected = fs_rpc_error("写回", "-32013: AlreadyExists", "");
        assert_eq!(rejected.outcome, crate::protocol::ToolOutcome::Failure);
    }

    #[test]
    fn search_replace_unique() {
        let r = search_replace("hello world", "world", "rust").unwrap();
        assert_eq!(r, "hello rust");
    }

    #[test]
    fn search_replace_not_found() {
        let e = search_replace("hello", "ghost", "x").unwrap_err();
        assert!(e.contains("未找到"));
    }

    #[test]
    fn search_replace_ambiguous() {
        let e = search_replace("aaa bbb aaa", "aaa", "x").unwrap_err();
        assert!(e.contains("2 处"));
    }

    #[test]
    fn resolve_relative_against_root() {
        let r = resolve_ws_path("F:/learn/rust/learn1", "src/main.rs");
        assert!(r
            .replace('\\', "/")
            .eq_ignore_ascii_case("F:/learn/rust/learn1/src/main.rs"));
        let r = resolve_ws_path("F:/learn/rust/learn1", "./Cargo.toml");
        assert!(r.replace('\\', "/").contains("Cargo.toml"));
    }

    /// rootless 判定（2026-11-02 可用性第一）：绝对路径透传；相对路径无目录引导
    #[test]
    fn resolve_rootless_guides_relative_without_root() {
        assert_eq!(
            resolve_rootless("", "D:/notes/a.md").unwrap(),
            "D:/notes/a.md"
        );
        assert_eq!(
            resolve_rootless("D:/proj", "src/a.rs")
                .unwrap()
                .replace('\\', "/"),
            "D:/proj/src/a.rs"
        );
        let err = resolve_rootless("", "src/a.rs").unwrap_err();
        assert!(
            err.contains("绝对路径") && err.contains("未绑定目录"),
            "引导信息：{err}"
        );
    }

    #[test]
    fn resolve_absolute_passthrough() {
        let r = resolve_ws_path("F:/root", "F:/other/x.txt");
        assert_eq!(r, "F:/other/x.txt");
        #[cfg(unix)]
        {
            let r = resolve_ws_path("/root", "/etc/passwd");
            assert_eq!(r, "/etc/passwd");
        }
    }

    /// P0 行区间读取：切窗/坐标注记/越界/上限
    #[test]
    fn read_line_range_window_and_note() {
        let content = "l1
l2
l3
l4
l5";
        let out = read_line_range(content, Some(2), Some(2), "a.txt");
        assert!(out.content.starts_with(
            "l2
l3"
        ));
        assert!(out.content.contains("[文件共 5 行"));
        assert!(out.content.contains("本次显示第 2-3 行"));
        assert!(!out.is_error);

        // 未给 offset：从第 1 行起
        let out2 = read_line_range(content, None, Some(3), "a.txt");
        assert!(out2.content.contains("第 1-3 行"));

        // 越界报错带有效范围
        let out3 = read_line_range(content, Some(9), None, "a.txt");
        assert!(out3.is_error);
        assert!(out3.content.contains("超出文件总行数 5"));

        // 空文件
        let out4 = read_line_range("", None, None, "a.txt");
        assert!(out4.is_error);

        // limit 上限 2000：take 被 clamp（5 行文件取 9999 → 全取且注记第 1-5 行）
        let out5 = read_line_range(content, None, Some(9999), "a.txt");
        assert!(out5.content.contains("第 1-5 行"));
    }
}
