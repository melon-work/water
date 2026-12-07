// ── context:project-instructions 自贡献段（声明式段贡献，未公开的设计文档 §4）──
// 项目指令文件是 water 套件概念（非工作区必须概念）：读哪个文件由装配决定
// （Assembly.sections.instructionFiles，缺省 ["AGENTS.md"]），#core-workspace 退出。
// 本模块承接原 plugin-workspace/src/context_section.rs 的读盘与截断，并升级：
//   · 多候选按序首次命中（First-Match，异常不穿透）；
//   · 平台无关的词法相对路径校验（允许跟随项目内 symlink）；
//   · 1 MiB 有界读取（防 OOM 的读盘保险丝，不是能力边界）；
//   · 超 cap 截断 = 头部原文 + 剩余章节标题目录（纯本地确定性，零 LLM、零缓存伤害）。

use std::io::Read;

use serde_json::{json, Value};

/// 有界读取上限（读盘保险丝）：超过则只读前 1 MiB 并按 cap 截断
pub const MAX_INSTRUCTION_FILE_BYTES: u64 = 1_048_576;
/// 目录（被截掉部分的标题列表）占 cap 的比例上限
const TOC_BUDGET_RATIO: f64 = 0.15;

// ── 路径校验 ───────────────────────────────────────────────────────────────

/// 平台无关的词法相对路径校验（装配入参卫生防线；Linux/macOS/Windows 行为一致）。
/// 拒绝：空/纯空白、NUL、以分隔符开头、含 `:`（盘符/相对盘符/NTFS 备用数据流）、
/// 空路径段、`.` 与 `..`。允许单文件名与项目内相对子路径。
pub fn validate_instruction_rel_path(rel: &str) -> Result<(), String> {
    let trimmed = rel.trim();
    if trimmed.is_empty() {
        return Err("指令文件路径不能为空".into());
    }
    if rel.contains('\0') {
        return Err(format!("指令文件路径 {rel:?} 含 NUL"));
    }
    if rel.starts_with('/') || rel.starts_with('\\') {
        return Err(format!("指令文件路径 {rel:?} 须为相对路径（不能以分隔符开头）"));
    }
    if rel.contains(':') {
        return Err(format!("指令文件路径 {rel:?} 不能含 ':'（盘符/备用数据流）"));
    }
    for seg in rel.split(['/', '\\']) {
        if seg.is_empty() {
            return Err(format!("指令文件路径 {rel:?} 含空路径段"));
        }
        if seg == "." || seg == ".." {
            return Err(format!("指令文件路径 {rel:?} 不能含 '.' 或 '..' 段"));
        }
    }
    Ok(())
}

/// 校验整组候选路径，任一非法即报错（附序号便于定位）
pub fn validate_instruction_files(files: &[String]) -> Result<(), String> {
    for (i, f) in files.iter().enumerate() {
        validate_instruction_rel_path(f)
            .map_err(|e| format!("instructionFiles[{i}] {e}"))?;
    }
    Ok(())
}

// ── 有界读取 ───────────────────────────────────────────────────────────────

/// 读盘结果：内容 + 是否触发了 1 MiB 字节截断
#[derive(Debug)]
pub struct LoadedFile {
    pub content: String,
    pub byte_truncated: bool,
}

/// 有界读取：最多读 `MAX_INSTRUCTION_FILE_BYTES + 1` 字节判定是否超限；超限则截前
/// 1 MiB 并回退到完整 UTF-8 字符边界。非 UTF-8（真实编码错误）返回 Err。
pub fn read_bounded(path: &std::path::Path) -> std::io::Result<LoadedFile> {
    let mut file = std::fs::File::open(path)?;
    let mut bytes = Vec::new();
    file.by_ref()
        .take(MAX_INSTRUCTION_FILE_BYTES + 1)
        .read_to_end(&mut bytes)?;
    let byte_truncated = bytes.len() as u64 > MAX_INSTRUCTION_FILE_BYTES;
    if byte_truncated {
        bytes.truncate(MAX_INSTRUCTION_FILE_BYTES as usize);
        truncate_to_char_boundary(&mut bytes);
    }
    let content = String::from_utf8(bytes)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    Ok(LoadedFile { content, byte_truncated })
}

/// 把字节缓冲截到完整 UTF-8 字符边界：去掉末尾不完整的多字节序列
fn truncate_to_char_boundary(bytes: &mut Vec<u8>) {
    let mut cut = bytes.len();
    // 去掉末尾的续字节（0x80..=0xBF）
    while cut > 0 && (bytes[cut - 1] & 0xC0) == 0x80 {
        cut -= 1;
    }
    if cut == 0 {
        bytes.truncate(0);
        return;
    }
    // cut-1 是首字节（ASCII 或多字节首字节）；按首字节算需要的长度，不足则整段去掉
    let first = bytes[cut - 1];
    let need = if first >= 0xF0 {
        4
    } else if first >= 0xE0 {
        3
    } else if first >= 0xC0 {
        2
    } else {
        1
    };
    let have = bytes.len() - (cut - 1);
    if have < need {
        cut -= 1;
    }
    bytes.truncate(cut);
}

// ── 标题目录提取 ────────────────────────────────────────────────────────────

/// 一个 Markdown 标题（ATX 形态）：行号（1 起）、层级、标题文本
#[derive(Debug, Clone, PartialEq)]
pub struct Heading {
    pub line_no: usize,
    pub level: u8,
    pub title: String,
}

/// 行级扫描状态（围栏 / HTML 注释），供标题提取与围栏感知回退共用
#[derive(Default)]
struct ScanState {
    in_fence: Option<&'static str>,
    in_comment: bool,
}

impl ScanState {
    /// 处理一行；返回该行是否为「普通内容行」（非围栏标记、非注释、不在围栏/注释内）
    fn feed(&mut self, raw: &str) -> bool {
        let s = raw.trim_start();
        if self.in_comment {
            if s.contains("-->") {
                self.in_comment = false;
            }
            return false;
        }
        if s.starts_with("<!--") {
            if !s[4..].contains("-->") {
                self.in_comment = true;
            }
            return false;
        }
        let stripped = s.trim_end();
        if let Some(marker) = self.in_fence {
            if stripped.starts_with(marker) {
                self.in_fence = None;
            }
            return false;
        }
        for marker in ["```", "~~~"] {
            if stripped.starts_with(marker) {
                self.in_fence = Some(marker);
                return false;
            }
        }
        true
    }

    /// 当前是否处于未闭合围栏内
    fn fence_open(&self) -> bool {
        self.in_fence.is_some()
    }
}

/// 提取 Markdown 标题行（`#`–`######`，`#` 后须跟空白），跳过围栏代码块
/// （``` / ~~~）与 HTML 注释。返回按行号升序的标题列表。
pub fn extract_headings(lines: &[&str]) -> Vec<Heading> {
    let mut st = ScanState::default();
    let mut out = Vec::new();
    for (idx, raw) in lines.iter().enumerate() {
        let line_no = idx + 1;
        if !st.feed(raw) {
            continue;
        }
        if let Some(h) = parse_atx_heading(raw.trim_start(), line_no) {
            out.push(h);
        }
    }
    out
}

/// ATX 标题解析：`#`–`######` 后须跟空格或制表符，且标题文本非空
fn parse_atx_heading(s: &str, line_no: usize) -> Option<Heading> {
    let bytes = s.as_bytes();
    if bytes.first() != Some(&b'#') {
        return None;
    }
    let mut level = 0u8;
    while level < 6 && bytes.get(level as usize) == Some(&b'#') {
        level += 1;
    }
    // 第 7 个字符不能还是 '#'（####### 不是标题）；须跟空白
    if bytes.get(level as usize) == Some(&b'#') {
        return None;
    }
    if !matches!(bytes.get(level as usize), Some(b' ') | Some(b'\t')) {
        return None;
    }
    let title = s[level as usize..].trim();
    if title.is_empty() {
        return None;
    }
    Some(Heading { line_no, level, title: title.to_string() })
}

// ── 截断：头部原文 + 剩余标题目录 ──────────────────────────────────────────

/// token 估算（与 system 总数同口径）
fn estimate(text: &str) -> usize {
    crate::budget::estimate_tokens(text)
}

/// 头部保留行数：按 cap 逐行累加（算法与迁移前 plugin-workspace 实现一致）
fn head_keep_lines(lines: &[&str], cap: usize) -> usize {
    let mut used = String::new();
    let mut keep = 0usize;
    for line in lines {
        let cand = if used.is_empty() {
            line.to_string()
        } else {
            format!("{used}\n{line}")
        };
        if estimate(&cand) > cap {
            break;
        }
        used = cand;
        keep += 1;
    }
    keep
}

/// 目录条目（按层级缩进两个空格；不带 # 前缀）。层级相对于本目录内最浅的
/// 标题：文档常见 `#` 作大标题、`##` 作章节，相对缩进让章节顶格、子节缩进。
fn toc_line(h: &Heading, base_level: u8) -> String {
    let indent = "  ".repeat(h.level.saturating_sub(base_level) as usize);
    format!("{indent}- L{} {}", h.line_no, h.title)
}

/// 在预算内按文件原序尽量多列标题；返回 (目录行, 未列出数)
fn take_toc<'a>(
    rest: &[&'a Heading],
    foot: &str,
    budget: usize,
    base_level: u8,
) -> (Vec<&'a Heading>, usize) {
    let mut taken: Vec<&Heading> = Vec::new();
    let mut used = 0usize;
    let foot_cost = estimate(foot);
    for h in rest {
        let line_cost = estimate(&toc_line(h, base_level));
        if foot_cost + used + line_cost > budget {
            break;
        }
        used += line_cost;
        taken.push(h);
    }
    let omitted = rest.len() - taken.len();
    (taken, omitted)
}

/// 目录尾注（固定文案；label = 命中的配置路径）
fn toc_foot(label: &str) -> String {
    format!("[{label} 已截断；以下为未展示部分的章节目录，全文可 read 自取]")
}

/// 目录内最浅标题的层级（缩进基准）；无标题时为 1
fn base_level(rest: &[&Heading]) -> u8 {
    rest.iter().map(|h| h.level).min().unwrap_or(1)
}

/// 目录预算（token）。三个下限取最大，上限不超过 cap：
/// · cap 的 15%——正常档位下头部几乎占满 cap，目录靠「头部让位」从这里挤出；
/// · cap − 头部按当前截断点的实际占用——头部放不下长行/代码块时的余量归目录，
///   不浪费（极端小 cap 下头部只占几十 token，目录可列全）；
/// · 尾注 + 首条标题——否则尾注本身就超预算，目录永远为空。
/// 总占用仍由头部让位保证 ≤ cap。
fn toc_budget(cap: usize, rest: &[&Heading], label: &str, head_used: usize) -> usize {
    let ratio = (cap as f64 * TOC_BUDGET_RATIO).floor() as usize;
    let slack = cap.saturating_sub(head_used);
    let base = base_level(rest);
    let minimum = match rest.first() {
        Some(h) => estimate(&toc_foot(label)) + estimate(&toc_line(h, base)),
        None => 0,
    };
    ratio.max(slack).max(minimum).min(cap)
}

/// 尾注 + 目录文本；目录为空（预算放不下任何一条）返回 None
fn build_tail(rest: &[&Heading], label: &str, budget: usize) -> Option<String> {
    let foot = toc_foot(label);
    let base = base_level(rest);
    let (taken, omitted) = take_toc(rest, &foot, budget, base);
    if taken.is_empty() {
        return None;
    }
    let mut tail = foot;
    tail.push('\n');
    tail.push_str(&taken.iter().map(|h| toc_line(h, base)).collect::<Vec<_>>().join("\n"));
    if omitted > 0 {
        tail.push_str(&format!("\n…（另有 {omitted} 节未列出）"));
    }
    Some(tail)
}

/// 围栏感知回退：若前 k 行之后处于未闭合围栏内，逐行回退直到围栏之外
fn fence_aware_cut(lines: &[&str], mut k: usize) -> usize {
    while k > 0 {
        let mut st = ScanState::default();
        for raw in &lines[..k] {
            st.feed(raw);
        }
        if st.fence_open() {
            k -= 1;
        } else {
            break;
        }
    }
    k
}

/// 组装头部 + 尾注/目录；总占用 ≤ cap
fn assemble(head_lines: &[&str], tail: &str) -> String {
    let head = head_lines.join("\n");
    if head.is_empty() {
        return tail.to_string();
    }
    format!("{head}\n{tail}")
}

/// 超 cap 截断：头部原文 + 剩余章节标题目录（未公开的设计文档 §4.3 #6）。
/// 未超 cap 且无字节截断 → 原文；截断点后无标题（或预算放不下目录）→ 退化为原单行
/// 尾注（与迁移前 plugin-workspace context_section.rs 逐字节等价）。
pub fn truncate_with_toc(content: &str, label: &str, cap: usize, byte_truncated: bool) -> String {
    let lines: Vec<&str> = content.split('\n').collect();
    // 字节截断时末尾一行可能不完整：存在换行则丢弃
    let effective: Vec<&str> = if byte_truncated && lines.len() > 1 {
        lines[..lines.len() - 1].to_vec()
    } else {
        lines.clone()
    };
    let keep = head_keep_lines(&effective, cap);
    let legacy_tail = format!("[{label} 已截断，全文可 read 自取]");
    if !byte_truncated && keep == effective.len() {
        // 未超 cap：原文直出（与迁移前行为一致）
        return content.to_string();
    }
    let heads = extract_headings(&effective);
    // 头部让位 + 围栏回退可能改变截断点，目录随之重算：迭代到稳定（截断点只减不增，必收敛）
    let mut k = keep;
    let mut tail: Option<String>;
    loop {
        let rest: Vec<&Heading> = heads.iter().filter(|h| h.line_no > k).collect();
        let budget = toc_budget(cap, &rest, label, estimate(&effective[..k].join("\n")));
        let Some(tail_text) = build_tail(&rest, label, budget) else {
            // 目录放不下任何标题：退化（用初始 keep 与 legacy 尾注）
            tail = None;
            break;
        };
        tail = Some(tail_text.clone());
        // 头部让位：从 k 回退直到 头部 + 目录 + 尾注 ≤ cap
        let mut k2 = k;
        while k2 > 0 && estimate(&assemble(&effective[..k2], &tail_text)) > cap {
            k2 -= 1;
        }
        // 围栏感知回退：不落在未闭合代码块内
        let k2 = fence_aware_cut(&effective, k2);
        if k2 == k {
            break;
        }
        k = k2;
    }
    match tail {
        Some(t) => assemble(&effective[..k], &t),
        None => assemble(&effective[..keep], &legacy_tail),
    }
}

/// 段内容：读 rootPath 下首个命中的指令文件，按 cap 截断。
/// 返回空串 = 本轮跳过该段（无候选 / 全部不存在 / 命中文件异常 / cap=0 / 无目录）。
pub fn project_instructions_section(root_path: &str, files: &[String], cap: usize) -> String {
    // 无目录会话（root 空，工作会话模式）无项目级提示——防 Path::new("").join
    // 相对路径误读进程 CWD 的指令文件（memory/skills 同款守卫）
    if cap == 0 || root_path.trim().is_empty() || files.is_empty() {
        return String::new();
    }
    // 渲染期防御性复用同一校验（装配入参已在 parse_assembly 拒绝非法路径）
    if validate_instruction_files(files).is_err() {
        return String::new();
    }
    let root = std::path::Path::new(root_path);
    for rel in files {
        let path = root.join(rel);
        let meta = match std::fs::metadata(&path) {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => {
                tracing::warn!(
                    "[context] 项目指令文件候选读取元数据失败（命中即止）: {} ({e})",
                    path.display()
                );
                return String::new();
            }
        };
        if !meta.is_file() {
            // 目录/设备等非普通文件视同不存在，继续下一个候选
            continue;
        }
        // 命中：异常不穿透（不静默回退到后面的文件）
        match read_bounded(&path) {
            Ok(LoadedFile { content, byte_truncated }) => {
                if content.trim().is_empty() {
                    return String::new();
                }
                return truncate_with_toc(&content, rel, cap, byte_truncated);
            }
            Err(e) => {
                tracing::warn!(
                    "[context] 项目指令文件读取失败（命中即止，不穿透到后续候选）: {} ({e})",
                    path.display()
                );
                return String::new();
            }
        }
    }
    String::new()
}

/// instructionFiles 入参解析（非数组/元素非字符串 → 空 → 跳过该段）
fn parse_instruction_files(v: &Value) -> Vec<String> {
    v.as_array()
        .map(|arr| arr.iter().filter_map(|x| x.as_str().map(str::to_string)).collect())
        .unwrap_or_default()
}

/// contextSection/render 进程内直调（自贡献段：meta.plugin == SELF_ID 短路）。
/// 入参 { rootPath, params: { agentsMdCap, instructionFiles } }。
pub fn render_response(params: &Value) -> Value {
    json!({
        "content": project_instructions_section(
            params["rootPath"].as_str().unwrap_or(""),
            &parse_instruction_files(&params["params"]["instructionFiles"]),
            params["params"]["agentsMdCap"].as_u64().unwrap_or(1_000) as usize,
        ),
        "degraded": false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_root(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("wctx-pi-{}-{}", std::process::id(), tag));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn one(s: &str) -> Vec<String> {
        vec![s.to_string()]
    }

    // ── 路径校验 ──

    #[test]
    fn rel_path_accepts_plain_and_nested() {
        for ok in ["AGENTS.md", "CLAUDE.md", ".water/AGENTS.md", ".github/copilot-instructions.md", "docs\\AGENTS.md", "a b/c d.md"] {
            assert!(validate_instruction_rel_path(ok).is_ok(), "{ok} 应合法");
        }
    }

    #[test]
    fn rel_path_rejects_escape_and_absolute() {
        for bad in [
            "", "   ", "/AGENTS.md", "\\AGENTS.md", "C:\\AGENTS.md", "C:AGENTS.md", "AGENTS.md:stream",
            "../AGENTS.md", "a/../AGENTS.md", "./AGENTS.md", "a//b", "a/", "\0",
        ] {
            assert!(validate_instruction_rel_path(bad).is_err(), "{bad:?} 应拒绝");
        }
    }

    #[test]
    fn files_validator_prefixes_index() {
        let e = validate_instruction_files(&["ok.md".into(), "../x".into()]).unwrap_err();
        assert!(e.contains("instructionFiles[1]"), "{e}");
        assert!(validate_instruction_files(&[]).is_ok(), "空数组合法（=跳过该段）");
    }

    // ── 有界读取 ──

    #[test]
    fn bounded_read_small_file_untouched() {
        let dir = temp_root("small");
        let p = dir.join("AGENTS.md");
        std::fs::write(&p, "# 小指令\n内容少").unwrap();
        let lf = read_bounded(&p).unwrap();
        assert_eq!(lf.content, "# 小指令\n内容少");
        assert!(!lf.byte_truncated);
    }

    #[test]
    fn bounded_read_truncates_on_char_boundary() {
        let dir = temp_root("big");
        let p = dir.join("AGENTS.md");
        // 全中文（每字 3 字节 UTF-8）：1 MiB 不是 3 的倍数，必切在字符中间
        let text: String = "中".repeat((MAX_INSTRUCTION_FILE_BYTES as usize / 3) + 10);
        std::fs::write(&p, &text).unwrap();
        let lf = read_bounded(&p).unwrap();
        assert!(lf.byte_truncated);
        assert!(lf.content.len() <= MAX_INSTRUCTION_FILE_BYTES as usize);
        assert_eq!(lf.content.chars().last(), Some('中'), "末尾须是完整字符");
        assert!(lf.content.chars().count() >= MAX_INSTRUCTION_FILE_BYTES as usize / 3 - 1);
    }

    #[test]
    fn bounded_read_rejects_non_utf8() {
        let dir = temp_root("gbk");
        let p = dir.join("AGENTS.md");
        std::fs::write(&p, [0xC4u8, 0xE3, 0xBA, 0xC3]).unwrap(); // GBK "中文"
        assert_eq!(read_bounded(&p).unwrap_err().kind(), std::io::ErrorKind::InvalidData);
    }

    // ── 标题提取 ──

    #[test]
    fn headings_skip_fences_and_comments() {
        let text = "# 一\n## 二\n```bash\n# not heading\necho '# x'\n```\n### 三\n<!--\n# in comment\n-->\n#### 四\n~~~\n# tilde\n~~~\n##### 五\n###### 六\n####### 七\n#no-space\n# \n";
        let lines: Vec<&str> = text.split('\n').collect();
        let hs = extract_headings(&lines);
        let got: Vec<(usize, u8, &str)> = hs.iter().map(|h| (h.line_no, h.level, h.title.as_str())).collect();
        assert_eq!(got, vec![
            (1, 1, "一"), (2, 2, "二"), (7, 3, "三"), (11, 4, "四"), (15, 5, "五"), (16, 6, "六"),
        ]);
    }

    // ── 截断：等价性与目录 ──

    fn sample() -> String {
        let mut s = String::from("# 项目\n\n开头说明。\n\n## A\n\n");
        s.push_str(&"a".repeat(600));
        s.push_str("\n\n## B\n\n更多内容。\n\n### B1\n\n细节。\n\n## C\n\n结尾。\n");
        s
    }

    #[test]
    fn truncate_under_cap_returns_original() {
        let s = sample();
        assert_eq!(truncate_with_toc(&s, "AGENTS.md", 10_000, false), s);
    }

    #[test]
    fn truncate_without_headings_degrades_to_legacy_byte_equal() {
        // 迁移前实现（plugin-workspace context_section.rs agents_md_section）的逐字节等价锚点
        let content = "a\nbb\nccc\ndddd";
        let got = truncate_with_toc(content, "AGENTS.md", 1, false);
        assert_eq!(got, "a\n[AGENTS.md 已截断，全文可 read 自取]");
    }

    #[test]
    fn truncate_emits_toc_of_hidden_headings_with_line_numbers() {
        let got = truncate_with_toc(&sample(), "AGENTS.md", 100, false);
        let lines: Vec<&str> = got.split('\n').collect();
        assert!(got.starts_with("# 项目\n\n开头说明。\n\n## A\n\n"));
        assert!(got.contains("[AGENTS.md 已截断；以下为未展示部分的章节目录，全文可 read 自取]"));
        let toc_start = lines.iter().position(|l| l.starts_with("[AGENTS.md 已截断")).unwrap();
        let toc: Vec<&str> = lines[toc_start + 1..].iter().copied().collect();
        assert_eq!(toc, vec!["- L9 B", "  - L13 B1", "- L17 C"]);
        assert!(estimate(&got) <= 100, "总占用须 ≤ cap：{}", estimate(&got));
    }

    #[test]
    fn truncate_uses_slack_for_toc_when_head_is_short() {
        // 头部被长行卡住只占几十 token：余量归目录，三条标题全列（不出现「另有」）
        let got = truncate_with_toc(&sample(), "AGENTS.md", 60, false);
        assert!(!got.contains("另有"), "{got}");
        assert!(got.contains("- L17 C"), "第三条也应在目录内\n{got}");
        assert!(estimate(&got) <= 60, "总占用须 ≤ cap：{}", estimate(&got));
    }

    #[test]
    fn truncate_omits_and_counts_when_toc_truly_does_not_fit() {
        // 头部几乎占满 cap + 大量标题：目录从 15% 预算 + 让位里挤，仍放不下则计数省略
        let mut s = String::from("# T\n\n");
        s.push_str(&"x".repeat(1_300)); // ~455 tokens，头部占满大半
        s.push_str("\n\n");
        for i in 0..60 {
            s.push_str(&format!("## 章节编号{i:02}：这是一个比较长的标题用于消耗目录预算\n\n正文。\n\n"));
        }
        let cap = 600usize;
        let got = truncate_with_toc(&s, "AGENTS.md", cap, false);
        assert!(got.contains("另有"), "60 个标题在 cap=600 下放不下，应计数省略\n{}", &got[got.len().saturating_sub(200)..]);
        assert!(estimate(&got) <= cap, "总占用须 ≤ cap：{}", estimate(&got));
        // 确定性：同输入同输出
        assert_eq!(got, truncate_with_toc(&s, "AGENTS.md", cap, false));
    }

    #[test]
    fn truncate_never_ends_inside_open_fence() {
        let mut s = String::from("# T\n\n## 结构\n\n```text\n");
        for i in 0..40 {
            s.push_str(&format!("dir/file-{i:03}.rs\n"));
        }
        s.push_str("```\n\n## 后续\n\n内容。\n");
        // 全文 ~243 tokens：cap=260 不截断（原文直出，无目录）；其余档位真截断
        for cap in [100usize, 150, 200] {
            let got = truncate_with_toc(&s, "AGENTS.md", cap, false);
            let n_open = got.matches("```").count();
            assert_eq!(n_open % 2, 0, "cap={cap}：头部不得停在未闭合围栏内\n{got}");
            assert!(got.contains("- L"), "cap={cap}：应带目录\n{got}");
            assert!(estimate(&got) <= cap, "cap={cap}: {}", estimate(&got));
        }
        assert_eq!(truncate_with_toc(&s, "AGENTS.md", 260, false), s, "未超 cap 原文直出");
    }

    #[test]
    fn truncate_drops_incomplete_last_line_when_byte_truncated() {
        // 字节截断：末行不完整应丢弃（末行以半截方式存在）
        let got = truncate_with_toc("# T\nline2\nline3-part", "AGENTS.md", 10_000, true);
        assert!(!got.contains("line3-part"), "{got}");
        assert!(got.contains("[AGENTS.md 已截断"), "{got}");
    }

    // ── 段内容（读盘 + 候选） ──

    #[test]
    fn section_guards_root_empty_and_cap_zero() {
        assert_eq!(project_instructions_section("", &one("AGENTS.md"), 1_000), "");
        assert_eq!(project_instructions_section("   ", &one("AGENTS.md"), 1_000), "");
        assert_eq!(project_instructions_section("/x", &one("AGENTS.md"), 0), "");
        assert_eq!(project_instructions_section("/x", &[], 1_000), "", "空候选=跳过");
        assert_eq!(project_instructions_section("/x", &one("../x.md"), 1_000), "", "非法路径=跳过");
    }

    #[test]
    fn section_first_match_in_order() {
        let dir = temp_root("first");
        let root = dir.to_str().unwrap();
        std::fs::write(dir.join("CLAUDE.md"), "# claude\n").unwrap();
        std::fs::write(dir.join("AGENTS.md"), "# agents\n").unwrap();
        let files = vec!["AGENTS.md".to_string(), "CLAUDE.md".to_string()];
        assert_eq!(project_instructions_section(root, &files, 1_000), "# agents\n");
        // 首个不存在 → 取下一个
        let files = vec!["MISSING.md".to_string(), "CLAUDE.md".to_string()];
        assert_eq!(project_instructions_section(root, &files, 1_000), "# claude\n");
        // 全部不存在 → 空
        assert_eq!(project_instructions_section(root, &one("MISSING.md"), 1_000), "");
    }

    #[test]
    fn section_does_not_fall_through_on_hit_anomaly() {
        let dir = temp_root("anomaly");
        let root = dir.to_str().unwrap();
        std::fs::write(dir.join("CLAUDE.md"), "# fallback\n").unwrap();
        // 首选是目录（非普通文件）→ 视同不存在，继续
        std::fs::create_dir(dir.join("AGENTS.md")).unwrap();
        assert_eq!(project_instructions_section(root, &["AGENTS.md".into(), "CLAUDE.md".into()], 1_000), "# fallback\n");
        std::fs::remove_dir(dir.join("AGENTS.md")).unwrap();
        // 首选是非 UTF-8（真实编码错误）→ 命中即止，不穿透
        std::fs::write(dir.join("AGENTS.md"), [0xC4u8, 0xE3, 0xBA, 0xC3]).unwrap();
        assert_eq!(project_instructions_section(root, &["AGENTS.md".into(), "CLAUDE.md".into()], 1_000), "");
        // 首选是空文件 → 命中即止，不穿透
        std::fs::write(dir.join("AGENTS.md"), "  \n").unwrap();
        assert_eq!(project_instructions_section(root, &["AGENTS.md".into(), "CLAUDE.md".into()], 1_000), "");
    }

    #[test]
    fn section_truncates_big_file_with_toc() {
        let dir = temp_root("bigfile");
        let root = dir.to_str().unwrap();
        let mut s = String::from("# 大\n\n");
        for i in 0..80 {
            s.push_str(&format!("指令行{i}：中文项目指令内容，约束与惯例说明。\n"));
        }
        s.push_str("## 工作指引\n\n## 约定\n");
        std::fs::write(dir.join("AGENTS.md"), &s).unwrap();
        let got = project_instructions_section(root, &one("AGENTS.md"), 100);
        assert!(got.contains("[AGENTS.md 已截断；以下为未展示部分的章节目录，全文可 read 自取]"), "{got}");
        assert!(got.contains("- L83 工作指引") && got.contains("- L85 约定"), "{got}");
        assert!(estimate(&got) <= 100, "{}", estimate(&got));
    }

    #[cfg(unix)]
    #[test]
    fn section_follows_symlink_inside_project() {
        let dir = temp_root("symlink");
        std::fs::create_dir(dir.join("shared")).unwrap();
        std::fs::write(dir.join("shared").join("common.md"), "# 共享指令\n").unwrap();
        std::os::unix::fs::symlink(dir.join("shared").join("common.md"), dir.join("AGENTS.md")).unwrap();
        assert_eq!(project_instructions_section(dir.to_str().unwrap(), &one("AGENTS.md"), 1_000), "# 共享指令\n");
    }

    #[test]
    fn render_response_shape() {
        let dir = temp_root("render");
        std::fs::write(dir.join("AGENTS.md"), "hello\n").unwrap();
        let resp = render_response(&json!({
            "rootPath": dir.to_str().unwrap(),
            "params": { "agentsMdCap": 1000, "instructionFiles": ["AGENTS.md"] }
        }));
        assert_eq!(resp["content"], "hello\n");
        assert_eq!(resp["degraded"], false);
        // 缺省 cap=1000、instructionFiles 缺省为空 → 跳过
        let resp = render_response(&json!({ "rootPath": dir.to_str().unwrap(), "params": {} }));
        assert_eq!(resp["content"], "");
    }
}



