// ── 账本：双轨 JSONL（消息轨 = LLM 上下文真相，执行轨 = 审计回放 + turn 生命周期）──
// 迁自 #water-agent storage/jsonl.rs，路径与格式不变（存量会话兼容读出）。
// 新增：seq 分配（session 单一写者——append_message_next 按物理行序赋号）与 trace 轨重放。
// 同步 append（OS 缓冲，返回即"已记录"）+ 后台 500ms 周期 fsync（崩溃容忍尾部丢失）。

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use dashmap::DashMap;

use crate::protocol::MessageLine;

/// 消息轨搜索命中（seq = 物理行号，与会话读取工具的 fromSeq 续读口径一致）
#[derive(Debug, Clone, PartialEq)]
pub struct SearchHit {
    pub seq: u64,
    pub kind: String,
    pub snippet: String,
}

/// resume 时需要恢复身份的悬空调用；trace 安全段依赖工具名/参数判断写副作用。
#[derive(Debug, Clone, PartialEq)]
pub struct DanglingToolUse {
    pub tool_use_id: String,
    pub tool: String,
    pub input: serde_json::Value,
    pub turn_id: String,
}

#[derive(Clone)]
pub struct Ledger {
    data_dir: Arc<PathBuf>,
    flush_list: Arc<Mutex<Vec<PathBuf>>>,
    /// 每会话消息轨已分配的最大 seq（懒初始化 = 文件行数；seq 1 起物理单调）
    seq_cache: Arc<DashMap<String, u64>>,
}

impl Ledger {
    pub fn new(data_dir: &Path) -> Self {
        let st = Self {
            data_dir: Arc::new(data_dir.to_path_buf()),
            flush_list: Arc::new(Mutex::new(Vec::new())),
            seq_cache: Arc::new(DashMap::new()),
        };
        st.spawn_fsync_task();
        st
    }

    /// encoded-root：`:`→`--`、`\`/`/`→`-`、其余非法字符→`_`，末缀 8 位路径 hash。
    /// 空串（无目录会话）→ 固定段 "no-root"（所有无目录会话共用一目录，稳定可寻）
    pub fn encode_root(root: &str) -> String {
        if root.is_empty() {
            return "no-root".into();
        }
        let mut base: String = root.chars().map(|c| match c {
            ':' => '-',
            '\\' | '/' => '-',
            c if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' => c,
            _ => '_',
        }).collect();
        // ":" 变 "--"：上面逐字符把 ':' 映成 '-'，双冒号场景退化；直接替换两遍保证一致
        base = base.replace(':', "--");
        let mut h = DefaultHasher::new();
        root.hash(&mut h);
        format!("{}-{:08x}", base.trim_end_matches('-'), (h.finish() & 0xFFFF_FFFF) as u32)
            .chars().take(64).collect()
    }

    fn session_dir(&self, root: &str, kind: &str) -> PathBuf {
        self.data_dir.join(kind).join(Self::encode_root(root))
    }

    pub fn message_file(&self, root: &str, session_id: &str) -> PathBuf {
        self.session_dir(root, "sessions").join(format!("{session_id}.jsonl"))
    }

    pub fn trace_file(&self, root: &str, session_id: &str) -> PathBuf {
        self.session_dir(root, "trace").join(format!("{session_id}.jsonl"))
    }

    pub fn timeline_file(&self, root: &str, session_id: &str) -> PathBuf {
        self.session_dir(root, "timeline").join(format!("{session_id}.jsonl"))
    }

    /// 存量目录迁移辅助：M0 起会话 rootPath 创建后不可变，session/configure
    /// 不再接受目录字段，正常生产路径不会调用本方法。仅为保留既有迁移能力而留存：
    /// 消息/执行双轨与 timeline sidecar 的 jsonl 移到新 encoded-root 目录——历史消息
    /// 不丢、seq 物理行号不变。源文件不存在跳过；目标已存在或任一移动失败时回滚
    /// 已完成移动并返回 Err，调用方不得提交 root/cache 变更。seq 缓存按 (root, sid)
    /// 键：旧键残留无害，新键懒计数自新文件行数重建。
    #[allow(dead_code)]
    pub fn relocate(&self, old_root: &str, new_root: &str, session_id: &str) -> io::Result<()> {
        if old_root == new_root {
            return Ok(());
        }
        let mut completed: Vec<(PathBuf, PathBuf)> = Vec::new();
        let attempt = (|| -> io::Result<()> {
            for kind in ["sessions", "trace", "timeline"] {
                let from = self.session_dir(old_root, kind).join(format!("{session_id}.jsonl"));
                if !from.is_file() {
                    continue;
                }
                let to_dir = self.session_dir(new_root, kind);
                std::fs::create_dir_all(&to_dir)?;
                let to = to_dir.join(format!("{session_id}.jsonl"));
                if to.exists() {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        format!("relocation destination exists: {}", to.display()),
                    ));
                }
                std::fs::rename(&from, &to)?;
                completed.push((from, to));
            }
            Ok(())
        })();
        if let Err(source) = attempt {
            let mut rollback_errors = Vec::new();
            for (from, to) in completed.iter().rev() {
                let result = from.parent()
                    .map_or(Ok(()), std::fs::create_dir_all)
                    .and_then(|_| std::fs::rename(to, from));
                if let Err(err) = result {
                    rollback_errors.push(format!("{} → {}: {err}", to.display(), from.display()));
                }
            }
            if rollback_errors.is_empty() {
                return Err(source);
            }
            return Err(io::Error::new(
                io::ErrorKind::Other,
                format!("relocation failed: {source}; rollback failed: {}", rollback_errors.join("; ")),
            ));
        }
        Ok(())
    }

    fn append_line(&self, path: &Path, line: &str) {
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(path) {
            let _ = f.write_all(line.as_bytes());
            let _ = f.write_all(b"\n");
            self.flush_list.lock().unwrap().push(path.to_path_buf());
        }
    }

    fn seq_key(root: &str, session_id: &str) -> String {
        format!("{root}\u{0}{session_id}")
    }

    /// 当前已分配的最大 seq（文件不存在 → 0；懒计数后缓存）
    pub fn current_seq(&self, root: &str, session_id: &str) -> u64 {
        let key = Self::seq_key(root, session_id);
        if let Some(v) = self.seq_cache.get(&key) {
            return *v;
        }
        let count = std::fs::read_to_string(self.message_file(root, session_id))
            .map(|c| c.lines().filter(|l| !l.trim().is_empty()).count() as u64)
            .unwrap_or(0);
        // get-or-init 竞态兜底：并发首读取 max
        let v = *self.seq_cache.entry(key).or_insert(count);
        v.max(count)
    }

    /// 消息轨 append 并分配 seq（调用方须持会话级 append 锁——seq 物理单调的前提）
    pub fn append_message_next(&self, root: &str, session_id: &str, line: &MessageLine) -> u64 {
        // 先取号后写：冷缓存时 current_seq 会重读文件，写入后取号会把本行计入
        let next = self.current_seq(root, session_id) + 1;
        if let Ok(s) = serde_json::to_string(line) {
            self.append_line(&self.message_file(root, session_id), &s);
            let key = Self::seq_key(root, session_id);
            self.seq_cache.insert(key, next);
        }
        next
    }

    /// 消息轨 append（不返回 seq；fork 复制等内部路径用）
    pub fn append_message(&self, root: &str, session_id: &str, line: &MessageLine) {
        if let Ok(s) = serde_json::to_string(line) {
            self.append_line(&self.message_file(root, session_id), &s);
        }
        // fork 追加后同步 seq 缓存，避免后续 append 赋号回退
        let key = Self::seq_key(root, session_id);
        let count = std::fs::read_to_string(self.message_file(root, session_id))
            .map(|c| c.lines().filter(|l| !l.trim().is_empty()).count() as u64)
            .unwrap_or(0);
        let mut v = self.seq_cache.entry(key).or_insert(0);
        if count > *v {
            *v = count;
        }
    }

    /// 执行轨 append（审计/turn 生命周期，不进上下文）
    pub fn append_trace(&self, root: &str, session_id: &str, event: &serde_json::Value) {
        if let Ok(s) = serde_json::to_string(event) {
            self.append_line(&self.trace_file(root, session_id), &s);
        }
    }

    /// 消息轨重放：逐行 parse，残缺尾行丢弃 + warn
    pub fn replay_messages(&self, root: &str, session_id: &str) -> Vec<MessageLine> {
        let Ok(content) = std::fs::read_to_string(self.message_file(root, session_id)) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for line in content.lines() {
            match serde_json::from_str::<MessageLine>(line) {
                Ok(l) => out.push(l),
                Err(e) => tracing::warn!("session {} replay skip corrupt line: {}", session_id, e),
            }
        }
        out
    }

    /// 带物理行号的消息轨重放（旧时间线 cutoff 以物理行号为边界）。
    pub fn replay_message_rows(&self, root: &str, session_id: &str) -> io::Result<Vec<(u64, MessageLine)>> {
        let content = match std::fs::read_to_string(self.message_file(root, session_id)) {
            Ok(content) => content,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(err) => return Err(err),
        };
        Ok(content.lines().enumerate().filter_map(|(index, line)| {
            match serde_json::from_str::<MessageLine>(line) {
                Ok(line) => Some(((index + 1) as u64, line)),
                Err(err) => {
                    tracing::warn!("session {} replay skip corrupt line {}: {}", session_id, index + 1, err);
                    None
                }
            }
        }).collect())
    }

    /// 带物理行号的执行轨重放（与消息轨 cutoff 同口径）。
    pub fn replay_trace_rows(&self, root: &str, session_id: &str) -> io::Result<Vec<(u64, serde_json::Value)>> {
        let content = match std::fs::read_to_string(self.trace_file(root, session_id)) {
            Ok(content) => content,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(err) => return Err(err),
        };
        Ok(content.lines().enumerate().filter_map(|(index, line)| {
            serde_json::from_str::<serde_json::Value>(line).ok()
                .map(|event| ((index + 1) as u64, event))
        }).collect())
    }

    /// 分页重放：from_seq 1 起物理序，limit 默认 200；返回 (行, 下一 fromSeq)
    pub fn replay_messages_paged(&self, root: &str, session_id: &str, from_seq: u64, limit: usize) -> (Vec<MessageLine>, Option<u64>) {
        let Ok(content) = std::fs::read_to_string(self.message_file(root, session_id)) else {
            return (Vec::new(), None);
        };
        let mut out = Vec::new();
        let mut idx = 0u64; // 物理行号（1 起，含被跳过的残缺行）
        for line in content.lines() {
            idx += 1;
            if idx < from_seq {
                continue;
            }
            if out.len() >= limit {
                return (out, Some(idx));
            }
            if let Ok(l) = serde_json::from_str::<MessageLine>(line) {
                out.push(l);
            }
        }
        (out, None)
    }

    /// 执行轨重放（逐行 parse，残缺行丢弃；busy 派生与审计查询用）
    pub fn replay_trace(&self, root: &str, session_id: &str) -> Vec<serde_json::Value> {
        let Ok(content) = std::fs::read_to_string(self.trace_file(root, session_id)) else {
            return Vec::new();
        };
        content.lines()
            .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
            .collect()
    }

    /// 消息轨流式搜索（会话读取工具族主入口——大文件逐行扫不整体载入）：
    /// 大小写不敏感字面量子串；可搜字段 = user.text / assistant text+thinking /
    /// toolResult.content；kind 过滤同 getEntries 词汇。每行至多一条命中
    /// （首个匹配字段），命中片段以命中点为心前后各 ctx_chars 字符截取。
    pub fn search_messages(
        &self,
        root: &str,
        session_id: &str,
        query: &str,
        kinds: &[String],
        ctx_chars: usize,
        max_hits: usize,
    ) -> Vec<SearchHit> {
        use std::io::BufRead;
        let needle = query.to_lowercase();
        if needle.is_empty() {
            return Vec::new();
        }
        let Ok(f) = std::fs::File::open(self.message_file(root, session_id)) else {
            return Vec::new();
        };
        let mut hits = Vec::new();
        for (i, line) in std::io::BufReader::new(f).lines().enumerate() {
            if hits.len() >= max_hits {
                break;
            }
            let Ok(line) = line else { break };
            let parsed = match serde_json::from_str::<MessageLine>(&line) {
                Ok(l) => l,
                Err(_) => continue, // 残缺行跳过（seq 仍按物理行号计）
            };
            let kind = parsed.kind().to_string();
            if !kinds.is_empty() && !kinds.contains(&kind) {
                continue;
            }
            let matched = match &parsed {
                MessageLine::User { text, .. } =>
                    text.to_lowercase().contains(&needle).then(|| text.as_str()),
                MessageLine::Assistant { content, .. } => content.iter().find_map(|b| {
                    let hay = match b {
                        crate::protocol::ContentBlock::Text { text } => Some(text.as_str()),
                        crate::protocol::ContentBlock::Thinking { thinking } => Some(thinking.as_str()),
                        _ => None, // toolUse/toolResult 块不搜（JSON 噪声大、信号低）
                    }?;
                    hay.to_lowercase().contains(&needle).then_some(hay)
                }),
                MessageLine::ToolResult { content, .. } =>
                    content.to_lowercase().contains(&needle).then(|| content.as_str()),
            };
            if let Some(text) = matched {
                hits.push(SearchHit {
                    seq: (i + 1) as u64,
                    kind,
                    snippet: snippet_around(text, &needle, ctx_chars),
                });
            }
        }
        hits
    }

    /// 分页重放（kind 过滤在页内进行——凑满 limit 条匹配行，而非 limit 物理行；
    /// 与 getEntries 的"物理行分页后过滤"不同：工具读取要求页密度稳定）。
    /// 返回 (物理行号, 行) 列表与下一页起始物理行号（None = 到末尾）。
    pub fn replay_messages_filtered(
        &self,
        root: &str,
        session_id: &str,
        from_seq: u64,
        kinds: &[String],
        limit: usize,
    ) -> (Vec<(u64, MessageLine)>, Option<u64>) {
        use std::io::BufRead;
        let Ok(f) = std::fs::File::open(self.message_file(root, session_id)) else {
            return (Vec::new(), None);
        };
        let mut out = Vec::new();
        let mut next = None;
        for (i, line) in std::io::BufReader::new(f).lines().enumerate() {
            let idx = (i + 1) as u64;
            let Ok(line) = line else { break };
            if idx < from_seq {
                continue;
            }
            let parsed = match serde_json::from_str::<MessageLine>(&line) {
                Ok(l) => l,
                Err(_) => continue,
            };
            let kind = parsed.kind().to_string();
            if !kinds.is_empty() && !kinds.contains(&kind) {
                continue;
            }
            if out.len() >= limit {
                next = Some(idx);
                break;
            }
            out.push((idx, parsed));
        }
        (out, next)
    }

    /// fork：消息轨按 turn 边界复制（含 at_turn 全部行；None = 全量）
    /// 返回新文件行数。turn 边界判定：User/Assistant 行的 turn_id
    pub fn fork_messages(&self, root: &str, src_sid: &str, dst_sid: &str, at_turn_id: Option<&str>) -> usize {
        match at_turn_id {
            Some(tid) => self.fork_messages_with(root, src_sid, dst_sid, &ForkBoundary::UpTo(tid), false).0,
            None => self.fork_messages_with(root, src_sid, dst_sid, &ForkBoundary::All, false).0,
        }
    }

    /// fork（内部计划 M2）：按边界选行后逐行复制到新会话。返回
    /// (复制行数, 快照边界 turn id)——快照边界 = 复制进来的最后一个 turn（User/Assistant
    /// 行的 turn_id；ToolResult 行归属前序 assistant 的 turn，不单独成边界）；空轨 → None。
    ///
    /// repair_pairing（子代理 fork 契约第 5 条「复制时保证 tool_use/tool_result 配对」）：
    /// 源会话某个已完成 turn 若曾异常中断，历史里有没结果的 tool_use，而上下文组装侧不修复。
    /// 开启时，在下一条 user 行之前（以及复制结束时）为尚无结果的 tool_use 补一条合成的
    /// 错误结果——子代理并没有执行过它，不走 outcomeUnknown 对账。用户会话分叉不开启：
    /// 其悬空调用由 session/resume 以 outcomeUnknown 语义回喂（可能已执行的写须对账）
    pub fn fork_messages_with(
        &self,
        root: &str,
        src_sid: &str,
        dst_sid: &str,
        boundary: &ForkBoundary,
        repair_pairing: bool,
    ) -> (usize, Option<String>) {
        let lines = self.replay_messages(root, src_sid);
        let kept = boundary.select(&lines);
        let mut pending: Vec<String> = Vec::new(); // 已复制 assistant 的 tool_use 尚无结果
        let mut last_ts: i64 = 0;
        let mut n = 0;
        let mut last_turn: Option<String> = None;
        for l in kept {
            // 下一条 user 消息之前，上一段 assistant 的 tool_use 必须都已有结果
            if matches!(l, MessageLine::User { .. }) {
                n += self.append_fork_placeholders(root, dst_sid, &mut pending, last_ts, repair_pairing);
            }
            match l {
                MessageLine::Assistant { content, .. } => {
                    for block in content {
                        if let crate::protocol::ContentBlock::ToolUse { id, .. } = block {
                            pending.push(id.clone());
                        }
                    }
                }
                MessageLine::ToolResult { tool_use_id, .. } => {
                    pending.retain(|id| id != tool_use_id);
                }
                MessageLine::User { .. } => {}
            }
            last_ts = line_ts_of(l);
            if let Some(t) = line_turn_id(l) { last_turn = Some(t.to_string()); }
            self.append_message(root, dst_sid, l);
            n += 1;
        }
        n += self.append_fork_placeholders(root, dst_sid, &mut pending, last_ts, repair_pairing);
        (n, last_turn)
    }

    /// fork 配对补全（见 fork_messages_with）：为尚无结果的 tool_use 追加合成错误结果。
    /// repair 关闭时只清空待处理列表（悬空调用原样保留）。返回追加行数
    fn append_fork_placeholders(
        &self,
        root: &str,
        dst_sid: &str,
        pending: &mut Vec<String>,
        ts: i64,
        repair: bool,
    ) -> usize {
        if !repair {
            pending.clear();
            return 0;
        }
        let mut n = 0;
        for id in pending.drain(..) {
            self.append_message(root, dst_sid, &MessageLine::ToolResult {
                ts,
                tool_use_id: id,
                content: FORK_UNFINISHED_RESULT.into(),
                images: Vec::new(),
                is_error: true,
                outcome: None,
                error_class: None,
                retry_policy: None,
                effect: None,
                reconcile_required: None,
            });
            n += 1;
        }
        n
    }

    /// resume 语义：assistant 含 tool_use 但无对应 tool_result → 悬空 id 列表。
    pub fn dangling_tool_uses(&self, root: &str, session_id: &str) -> Vec<String> {
        self.dangling_tool_calls(root, session_id).into_iter()
            .map(|call| call.tool_use_id)
            .collect()
    }

    /// 同 dangling_tool_uses，但保留生成 unknown trace 所需的原始调用身份。
    pub fn dangling_tool_calls(&self, root: &str, session_id: &str) -> Vec<DanglingToolUse> {
        let lines = self.replay_messages(root, session_id);
        let mut pending: Vec<DanglingToolUse> = Vec::new();
        for line in &lines {
            match line {
                MessageLine::Assistant { turn_id, content, .. } => {
                    for block in content {
                        if let crate::protocol::ContentBlock::ToolUse { id, name, input } = block {
                            pending.push(DanglingToolUse {
                                tool_use_id: id.clone(),
                                tool: name.clone(),
                                input: input.clone(),
                                turn_id: turn_id.clone(),
                            });
                        }
                    }
                }
                MessageLine::ToolResult { tool_use_id, .. } => {
                    pending.retain(|call| call.tool_use_id != *tool_use_id);
                }
                _ => {}
            }
        }
        pending
    }

    fn spawn_fsync_task(&self) {
        // 无运行时上下文（如单元测试）时跳过，避免 tokio::spawn panic
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let flush_list = self.flush_list.clone();
        handle.spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(500));
            loop {
                interval.tick().await;
                let paths: Vec<PathBuf> = flush_list.lock().unwrap().drain(..).collect();
                for p in paths {
                    if let Ok(f) = std::fs::OpenOptions::new().append(true).open(&p) {
                        let _ = f.sync_all();
                    }
                }
            }
        });
    }
}

fn line_turn_id(line: &MessageLine) -> Option<&str> {
    match line {
        MessageLine::User { turn_id, .. } => turn_id.as_deref(),
        MessageLine::Assistant { turn_id, .. } => Some(turn_id.as_str()),
        MessageLine::ToolResult { .. } => None, // toolResult 无 turn_id——归属前序 assistant 的 turn
    }
}

fn line_ts_of(line: &MessageLine) -> i64 {
    match line {
        MessageLine::User { ts, .. }
        | MessageLine::Assistant { ts, .. }
        | MessageLine::ToolResult { ts, .. } => *ts,
    }
}

/// fork 配对补全的合成结果文案（该调用在源会话中未完成）
pub const FORK_UNFINISHED_RESULT: &str = "[fork] 该工具调用在源会话中未完成，无结果。";

/// fork 的选行边界（内部计划 M2）。turn 边界判定 = User/Assistant 行的 turn_id；
/// ToolResult 行无 turn_id，归属前序 assistant 的 turn
#[derive(Debug, Clone, Copy, Default)]
pub enum ForkBoundary<'a> {
    /// 全量
    #[default]
    All,
    /// 截断到该 turn 结束（含）：该 turn_id 最后一次出现，再扩展包含后续 ToolResult 行；
    /// turn 不存在则全量（调用方校验 -32114）
    UpTo(&'a str),
    /// 排除某 turn（在途 turn）的全部行：其 user/assistant 行与归属它的 ToolResult 行。
    /// 其余 turn 的行照常复制（即便在轨里排在被排除的 turn 之后）
    ExcludeTurn(&'a str),
}

impl<'a> ForkBoundary<'a> {
    fn select<'l>(&self, lines: &'l [MessageLine]) -> Vec<&'l MessageLine> {
        match self {
            ForkBoundary::All => lines.iter().collect(),
            ForkBoundary::UpTo(tid) => {
                let last_idx = lines.iter().rposition(|l| line_turn_id(l) == Some(tid));
                match last_idx {
                    Some(i) => {
                        let mut end = i + 1;
                        while end < lines.len() && line_turn_id(&lines[end]).is_none() {
                            end += 1;
                        }
                        lines.iter().take(end).collect()
                    }
                    None => lines.iter().collect(),
                }
            }
            ForkBoundary::ExcludeTurn(excl) => {
                // 行的归属 turn = 最近一条带 turn_id 的行的 turn_id
                let mut owner: Option<&str> = None;
                lines.iter().filter(|l| {
                    if let Some(t) = line_turn_id(l) {
                        owner = Some(t);
                    }
                    owner != Some(*excl)
                }).collect()
            }
        }
    }

    /// 边界选行后的轮次集合（会话按轮分叉，2026-11-30）：(源会话全部轮次, 实际被复制的轮次)，
    /// 都按消息轨里 turnId 首次出现的顺序。执行轨派生信息（文件清单 / 压缩边界 / 落差说明）
    /// 一律从「被复制的轮次」派生——与选行同源，不另算切点
    pub fn turn_set(&self, lines: &[MessageLine]) -> (Vec<String>, Vec<String>) {
        let all = turn_order(lines);
        let mut included: Vec<String> = Vec::new();
        for l in self.select(lines) {
            if let Some(t) = line_turn_id(l) {
                if !included.iter().any(|x| x == t) {
                    included.push(t.to_string());
                }
            }
        }
        (all, included)
    }
}

/// 消息轨的轮次顺序：User / Assistant 行的 turnId 首次出现的顺序（ToolResult 行归属前序
/// assistant 的 turn，不单独成轮）
pub fn turn_order(lines: &[MessageLine]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for l in lines {
        if let Some(t) = line_turn_id(l) {
            if !out.iter().any(|x| x == t) {
                out.push(t.to_string());
            }
        }
    }
    out
}

/// 分叉切点校验的拒绝原因（-32114 InvalidBoundary）
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForkCutError {
    /// atTurnId 在消息轨里不存在
    NotFound(String),
    /// 该轮尚未结束，或结束状态不是正常完成
    NotCompleted(String),
    /// 未给 atTurnId，而会话没有任何可作切点的轮次
    NoForkableTurn,
}

impl std::fmt::Display for ForkCutError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ForkCutError::NotFound(tid) => write!(f, "atTurnId 不存在: {tid}"),
            ForkCutError::NotCompleted(tid) => write!(
                f,
                "atTurnId 对应的轮次尚未结束或未正常完成，不能作为分叉点（只支持从已完成的轮次之后分叉）: {tid}"
            ),
            ForkCutError::NoForkableTurn => write!(
                f,
                "会话还没有已完成的轮次，不能分叉（只支持从已完成的轮次之后分叉）"
            ),
        }
    }
}

/// 某轮的终态记录：执行轨里该轮最后一条 turnEnd 的 status（completed | interrupted | failed |
/// agentLost；旧写法 turnEnded 同认）
fn turn_end_status<'t>(trace: &'t [serde_json::Value], turn_id: &str) -> Option<&'t str> {
    trace.iter().rev()
        .find(|v| matches!(v["op"].as_str(), Some("turnEnd" | "turnEnded")) && v["turnId"] == turn_id)
        .and_then(|v| v["status"].as_str())
}

/// 某轮能否作为用户分叉的切点（会话按轮分叉，2026-11-30）：
/// - 有终态记录：status 为 completed 才行（中断 / 失败 / 失联的轮次可能有没结果的工具调用）；
/// - 有 turnStart 没有终态：在途或崩溃后未关账——不行；
/// - 执行轨里完全没有该轮的记录（早于执行轨的旧轮次，无法判别）：其后还有别的轮次开过，说明它
///   势必已经结束——按可分叉处理；它是最后一轮时无从判别，按不行处理。
pub fn turn_is_forkable(trace: &[serde_json::Value], turn_id: &str, is_last: bool) -> bool {
    match turn_end_status(trace, turn_id) {
        Some("completed") => true,
        Some(_) => false,
        None => {
            let started = trace.iter().any(|v| v["op"] == "turnStart" && v["turnId"] == turn_id);
            !started && !is_last
        }
    }
}

/// 用户分叉的切点：返回作为切点的轮次 id（分叉 = 复制到该轮末尾）；None = 全量复制。
///
/// 显式 atTurnId：须存在且可作切点。未给：取最近一个可作切点的轮次——会话在生成中时，
/// 切到最近一个已完成轮次，不带走在途轮次的半截行。
///
/// 兼容：执行轨里一条 turnStart / turnEnd 都没有的会话（客户端直写消息轨、测试夹具）无从判别
/// 完成与否，维持分叉功能的原行为——全量复制；此时显式 atTurnId 只校验存在。
pub fn resolve_fork_cut(
    trace: &[serde_json::Value],
    lines: &[MessageLine],
    at_turn: Option<&str>,
) -> Result<Option<String>, ForkCutError> {
    let turns = turn_order(lines);
    if let Some(tid) = at_turn {
        if !turns.iter().any(|t| t == tid) {
            return Err(ForkCutError::NotFound(tid.to_string()));
        }
    }
    let has_turn_ops = trace.iter().any(|v| matches!(v["op"].as_str(), Some("turnStart" | "turnEnd" | "turnEnded")));
    if !has_turn_ops {
        return Ok(at_turn.map(str::to_string));
    }
    let forkable = |t: &str| turn_is_forkable(trace, t, turns.last().is_some_and(|l| l == t));
    if let Some(tid) = at_turn {
        return if forkable(tid) {
            Ok(Some(tid.to_string()))
        } else {
            Err(ForkCutError::NotCompleted(tid.to_string()))
        };
    }
    turns.iter().rev()
        .find(|t| forkable(t))
        .map(|t| Some(t.clone()))
        .ok_or(ForkCutError::NoForkableTurn)
}

/// fork 可继承的压缩边界记录（内部计划 M2 第 10 条；2026-11-30 改为按轮次集合判定）：
/// 最后一条带边界与摘要的 compaction 记录（判据与 water-context 的 latest_boundary_compaction
/// 同口径），且属于被复制的轮次——记录带 turnId 的，该轮须在集合里；手动压缩没有 turnId，
/// 归属执行轨上最近一条 turnStart 的轮次（在途 turn 里产生的摘要含本轮内容，继承它等于把本轮
/// 写进新会话）。按执行轨顺序判归属，不比时间戳（消息行的时间戳是秒，执行轨是毫秒）。
/// included 为空集时只剩「开轮之前」的手动记录可继承
pub fn fork_compaction_record<'a>(
    trace: &'a [serde_json::Value],
    included: &[String],
) -> Option<&'a serde_json::Value> {
    let mut owner: Option<&str> = None;
    let mut found = None;
    for v in trace {
        if v["op"] == "turnStart" {
            owner = v["turnId"].as_str();
            continue;
        }
        if v["op"] != "compaction"
            || !v["boundaryTs"].is_i64()
            || !v["summary"].as_str().is_some_and(|s| !s.is_empty())
        {
            continue;
        }
        let belongs_to = v["turnId"].as_str().or(owner);
        if belongs_to.map_or(true, |t| included.iter().any(|x| x == t)) {
            found = Some(v);
        }
    }
    found
}

/// fork 时可继承的「已变更文件」清单（内部计划 M4）：源会话执行轨里 write/edit
/// 工具结果的 args.path，按首次出现顺序去重。口径与组装侧一致（water-context
/// extract_file_operations——只认显式写工具；bash 的文件副作用不可预知，不计）。
/// 子代理 fork 用本函数：不按消息快照边界裁剪——在途 turn（正是派发它的那一轮）里写过的
/// 文件同样已在盘上，是工作区现状的一部分
pub fn inherited_file_ops(trace: &[serde_json::Value]) -> Vec<String> {
    file_ops_where(trace, |_| true)
}

/// 「已变更文件」清单按轮次集合裁剪（用户按轮分叉，2026-11-30）：只取属于给定轮次的 write/edit
/// 路径。新会话的「本周期已修改文件」只应列出它的对话里确实改过的——切点之后源会话改的
/// 文件属于落差，由分叉说明告知，不混进清单。`inverted=true` 取补集（切点之后的轮次）
pub fn file_ops_of_turns(trace: &[serde_json::Value], included: &[String], inverted: bool) -> Vec<String> {
    file_ops_where(trace, |owner| owner.is_some_and(|t| included.iter().any(|x| x == t)) != inverted)
}

/// write/edit 工具结果里 `keep` 接受的轮次的路径，按首次出现顺序去重。轮次取记录自带的 turnId；
/// 没有 turnId 的旧记录归属执行轨上最近一条 turnStart 的轮次（都无从判别时 owner 为 None）
fn file_ops_where(trace: &[serde_json::Value], keep: impl Fn(Option<&str>) -> bool) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut owner: Option<&str> = None;
    for v in trace {
        if v["op"] == "turnStart" {
            owner = v["turnId"].as_str();
            continue;
        }
        if v["op"] != "toolResult" || !matches!(v["tool"].as_str(), Some("write" | "edit")) {
            continue;
        }
        if !keep(v["turnId"].as_str().or(owner)) {
            continue;
        }
        if let Some(p) = v["args"]["path"].as_str().filter(|p| !p.is_empty()) {
            if !out.iter().any(|x| x == p) {
                out.push(p.to_string());
            }
        }
    }
    out
}

/// 子会话 fork 的「已变更文件」继承记录（落子会话执行轨）：op=fileOps、inheritedFrom=源会话
/// id、paths=清单。组装侧（water-context extract_file_operations）并入本记录——子会话的
/// 摘要头与世界状态段由此带上父会话改过的文件。无 turnId：不归属任何 turn，不进时间线投影
pub fn file_ops_inherit_op(from: &str, paths: &[String], ts: i64) -> serde_json::Value {
    serde_json::json!({ "op": "fileOps", "inheritedFrom": from, "paths": paths, "ts": ts })
}

/// 命中片段：以 needle（小写化后定位的首个命中点）为心，前后各 ctx_chars 字符；
/// 换行折叠为 ⏎ 保持单行（JSONL 消息行可达数 KB，永不整行吐出）。
/// 定位在小写副本上做，窗口按字符位映射回原文（大小写折叠理论上可变长，
/// 越界由 chars().skip/take 天然夹取）。
fn snippet_around(text: &str, needle_lower: &str, ctx_chars: usize) -> String {
    let lowered = text.to_lowercase();
    let hit_char_idx = lowered.find(needle_lower)
        .map(|byte_idx| lowered[..byte_idx].chars().count())
        .unwrap_or(0);
    let total = text.chars().count();
    let needle_chars = needle_lower.chars().count();
    let start = hit_char_idx.saturating_sub(ctx_chars).min(total);
    let end = (hit_char_idx + needle_chars + ctx_chars).min(total);
    let window: String = text.chars().skip(start).take(end - start)
        .map(|c| if c == '\n' { '⏎' } else { c })
        .collect();
    let mut out = String::new();
    if start > 0 {
        out.push('…');
    }
    out.push_str(&window);
    if end < total {
        out.push('…');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::*;

    /// 助手纯文本行内容（单 text 块）
    fn text_block(text: &str) -> Vec<ContentBlock> {
        vec![ContentBlock::Text { text: text.into() }]
    }

    #[test]
    fn append_and_replay_tolerates_tail_corruption() {
        let tmp = tempfile::tempdir().unwrap();
        let st = Ledger::new(tmp.path());
        st.append_message("D:\\proj", "s1", &MessageLine::User { ts: 1, text: "hi".into(), turn_id: None });
        st.append_message("D:\\proj", "s1", &MessageLine::Assistant { ts: 2, turn_id: "t1".into(),
            content: vec![ContentBlock::Text { text: "hello".into() }] });
        // 写入残缺尾行（模拟崩溃在行中）
        let path = st.message_file("D:\\proj", "s1");
        std::fs::OpenOptions::new().append(true).open(&path).unwrap()
            .write_all(b"{\"type\":\"user\",broken").unwrap();
        let lines = st.replay_messages("D:\\proj", "s1");
        assert_eq!(lines.len(), 2); // 残缺尾行丢弃
        assert!(matches!(&lines[0], MessageLine::User { text, .. } if text == "hi"));
    }

    #[test]
    fn seq_assignment_monotonic_and_cached() {
        let tmp = tempfile::tempdir().unwrap();
        let st = Ledger::new(tmp.path());
        assert_eq!(st.current_seq("D:\\p", "s1"), 0);
        let s1 = st.append_message_next("D:\\p", "s1", &MessageLine::User { ts: 1, text: "a".into(), turn_id: None });
        let s2 = st.append_message_next("D:\\p", "s1", &MessageLine::User { ts: 2, text: "b".into(), turn_id: None });
        assert_eq!((s1, s2), (1, 2));
        assert_eq!(st.current_seq("D:\\p", "s1"), 2);
        // 新实例懒初始化 = 文件行数
        let st2 = Ledger::new(tmp.path());
        assert_eq!(st2.current_seq("D:\\p", "s1"), 2);
        let s3 = st2.append_message_next("D:\\p", "s1", &MessageLine::User { ts: 3, text: "c".into(), turn_id: None });
        assert_eq!(s3, 3);
    }

    #[test]
    fn replay_messages_paged_from_seq() {
        let tmp = tempfile::tempdir().unwrap();
        let st = Ledger::new(tmp.path());
        for i in 0..5 {
            st.append_message_next("D:\\p", "s1", &MessageLine::User { ts: i, text: format!("m{i}"), turn_id: None });
        }
        let (lines, next) = st.replay_messages_paged("D:\\p", "s1", 3, 2);
        assert_eq!(lines.len(), 2);
        assert_eq!(next, Some(5));
        let (lines, next) = st.replay_messages_paged("D:\\p", "s1", 5, 2);
        assert_eq!(lines.len(), 1);
        assert_eq!(next, None);
        // 文件不存在 → 空页
        let (lines, next) = st.replay_messages_paged("D:\\p", "ghost", 1, 200);
        assert!(lines.is_empty());
        assert_eq!(next, None);
    }

    #[test]
    fn trace_replay_and_busy_markers_roundtrip() {
        let tmp = tempfile::tempdir().unwrap();
        let st = Ledger::new(tmp.path());
        st.append_trace("D:\\p", "s1", &serde_json::json!({"op":"turnStart","turnId":"t1","ts":1}));
        st.append_trace("D:\\p", "s1", &serde_json::json!({"op":"toolResult","turnId":"t1","ts":2}));
        st.append_trace("D:\\p", "s1", &serde_json::json!({"op":"turnEnd","turnId":"t1","status":"completed","ts":3}));
        let evs = st.replay_trace("D:\\p", "s1");
        assert_eq!(evs.len(), 3);
        assert_eq!(evs[2]["status"], "completed");
    }

    #[test]
    fn fork_messages_at_turn_boundary() {
        let tmp = tempfile::tempdir().unwrap();
        let st = Ledger::new(tmp.path());
        st.append_message("D:\\proj", "s1", &MessageLine::User { ts: 1, text: "q1".into(), turn_id: Some("t1".into()) });
        st.append_message("D:\\proj", "s1", &MessageLine::Assistant { ts: 2, turn_id: "t1".into(),
            content: vec![ContentBlock::ToolUse { id: "tu1".into(), name: "read".into(), input: serde_json::json!({}) }] });
        st.append_message("D:\\proj", "s1", &MessageLine::ToolResult { ts: 3, tool_use_id: "tu1".into(), content: "ok".into(), images: Vec::new(), is_error: false, outcome: None, error_class: None, retry_policy: None, effect: None, reconcile_required: None });
        st.append_message("D:\\proj", "s1", &MessageLine::User { ts: 4, text: "q2".into(), turn_id: Some("t2".into()) });
        st.append_message("D:\\proj", "s1", &MessageLine::Assistant { ts: 5, turn_id: "t2".into(),
            content: vec![ContentBlock::Text { text: "a2".into() }] });
        // fork at t1 → 3 行（user/assistant/toolResult 全部归属 t1）
        let n = st.fork_messages("D:\\proj", "s1", "s2", Some("t1"));
        assert_eq!(n, 3);
        assert_eq!(st.replay_messages("D:\\proj", "s2").len(), 3);
        // fork 后 seq 缓存不回退
        let s = st.append_message_next("D:\\proj", "s2", &MessageLine::User { ts: 6, text: "x".into(), turn_id: None });
        assert_eq!(s, 4);
        // None = 全量
        let n = st.fork_messages("D:\\proj", "s1", "s3", None);
        assert_eq!(n, 5);
    }

    /// M2：三种选行边界与快照边界。排除在途 turn 时其 user / steer / assistant / ToolResult
    /// 行都不复制，已完成 turn 完整；排在被排除 turn 之后的其它 turn 照常复制
    #[test]
    fn fork_boundary_exclude_turn_and_snapshot_edge() {
        let tmp = tempfile::tempdir().unwrap();
        let st = Ledger::new(tmp.path());
        let user = |ts: i64, text: &str, turn: &str| {
            MessageLine::User { ts, text: text.into(), turn_id: Some(turn.into()) }
        };
        let asst = |ts: i64, turn: &str, id: &str| MessageLine::Assistant {
            ts, turn_id: turn.into(),
            content: vec![ContentBlock::ToolUse { id: id.into(), name: "read".into(), input: serde_json::json!({}) }],
        };
        let tres = |ts: i64, id: &str| MessageLine::ToolResult {
            ts, tool_use_id: id.into(), content: "ok".into(), images: Vec::new(), is_error: false,
            outcome: None, error_class: None, retry_policy: None, effect: None, reconcile_required: None,
        };
        for l in [
            user(1, "q1", "t1"), asst(2, "t1", "tu1"), tres(3, "tu1"),
            user(4, "q2", "t2"), asst(5, "t2", "tu2"), tres(6, "tu2"),
            // t3 = 在途 turn：user、assistant、toolResult、steer 插话
            user(7, "q3", "t3"), asst(8, "t3", "tu3"), tres(9, "tu3"), user(10, "[steer] 补充", "t3"),
        ] {
            st.append_message("D:\\proj", "s1", &l);
        }

        // 排除在途 turn t3：t1/t2 共 6 行，快照边界 = t2，最后一行是 t2 的工具结果
        let (n, edge) = st.fork_messages_with("D:\\proj", "s1", "sx", &ForkBoundary::ExcludeTurn("t3"), false);
        assert_eq!((n, edge.as_deref()), (6, Some("t2")));
        let out = st.replay_messages("D:\\proj", "sx");
        assert_eq!(out.len(), 6);
        assert!(out.iter().all(|l| line_turn_id(l) != Some("t3")));
        assert!(matches!(&out[5], MessageLine::ToolResult { tool_use_id, .. } if tool_use_id == "tu2"));

        // 被排除的 turn 之后还有别的 turn（busy 残留的极端情形）：照常复制
        st.append_message("D:\\proj", "s1", &user(11, "q4", "t4"));
        let (n, edge) = st.fork_messages_with("D:\\proj", "s1", "sy", &ForkBoundary::ExcludeTurn("t3"), false);
        assert_eq!((n, edge.as_deref()), (7, Some("t4")));
        assert!(st.replay_messages("D:\\proj", "sy").iter().all(|l| line_turn_id(l) != Some("t3")));

        // 截到 t1 结束 / 全量：快照边界分别是 t1 / t4
        let (n, edge) = st.fork_messages_with("D:\\proj", "s1", "sz", &ForkBoundary::UpTo("t1"), false);
        assert_eq!((n, edge.as_deref()), (3, Some("t1")));
        let (n, edge) = st.fork_messages_with("D:\\proj", "s1", "sw", &ForkBoundary::All, false);
        assert_eq!((n, edge.as_deref()), (11, Some("t4")));
        // 不存在的 turn 截断 → 全量（调用方校验 -32114）；空轨 → (0, None)
        let (n, _) = st.fork_messages_with("D:\\proj", "s1", "sq", &ForkBoundary::UpTo("t9"), false);
        assert_eq!(n, 11);
        assert_eq!(st.fork_messages_with("D:\\proj", "ghost", "sv", &ForkBoundary::All, false), (0, None));
    }

    /// M2 配对补全：已完成 turn 的悬空 tool_use，在下一条 user 行之前（及复制结束时）补合成
    /// 错误结果——位置紧跟其 assistant，不会挂到后面 turn 的 assistant 上；关闭时悬空原样保留
    #[test]
    fn fork_pairing_repair_only_when_requested() {
        let tmp = tempfile::tempdir().unwrap();
        let st = Ledger::new(tmp.path());
        let user = |ts: i64, text: &str, turn: &str| {
            MessageLine::User { ts, text: text.into(), turn_id: Some(turn.into()) }
        };
        let tool_use = |ts: i64, turn: &str, ids: &[&str]| MessageLine::Assistant {
            ts, turn_id: turn.into(),
            content: ids.iter().map(|id| ContentBlock::ToolUse {
                id: id.to_string(), name: "bash".into(), input: serde_json::json!({}),
            }).collect(),
        };
        let tres = |ts: i64, id: &str| MessageLine::ToolResult {
            ts, tool_use_id: id.into(), content: "ok".into(), images: Vec::new(), is_error: false,
            outcome: None, error_class: None, retry_policy: None, effect: None, reconcile_required: None,
        };
        for l in [
            user(1, "q1", "t1"), tool_use(2, "t1", &["tu1", "tu2"]), tres(3, "tu1"), // tu2 无结果
            user(4, "q2", "t2"), tool_use(5, "t2", &["tu3"]), tres(6, "tu3"),
        ] {
            st.append_message("D:\\proj", "s1", &l);
        }
        // 开启：6 行 + 1 条合成结果；合成结果紧跟 t1 的工具结果、在 t2 的 user 之前
        let (n, edge) = st.fork_messages_with("D:\\proj", "s1", "sx", &ForkBoundary::All, true);
        assert_eq!((n, edge.as_deref()), (7, Some("t2")));
        let out = st.replay_messages("D:\\proj", "sx");
        assert!(matches!(&out[3], MessageLine::ToolResult { tool_use_id, is_error, content, ts, .. }
            if tool_use_id.as_str() == "tu2" && *is_error
                && content == FORK_UNFINISHED_RESULT && *ts == 3));
        assert_eq!(line_turn_id(&out[4]), Some("t2"));
        assert!(st.dangling_tool_uses("D:\\proj", "sx").is_empty());
        // 关闭（用户会话分叉）：悬空原样保留
        let (n, _) = st.fork_messages_with("D:\\proj", "s1", "sy", &ForkBoundary::All, false);
        assert_eq!(n, 6);
        assert_eq!(st.dangling_tool_uses("D:\\proj", "sy"), vec!["tu2".to_string()]);
        // 排除在途 turn：悬空在最后一个被复制的 turn 末尾 → 复制结束时补
        st.append_message("D:\\proj", "s1", &user(7, "q3", "t3"));
        let (n, edge) = st.fork_messages_with("D:\\proj", "s1", "sz", &ForkBoundary::ExcludeTurn("t3"), true);
        assert_eq!((n, edge.as_deref()), (7, Some("t2")));
        assert!(st.dangling_tool_uses("D:\\proj", "sz").is_empty());
    }

    /// 压缩边界继承按被复制的轮次集合判定（M2 第 10 条；2026-11-30 改签名）：记录带 turnId 的
    /// 须属于集合；手动压缩（turnId 为空）归属执行轨上最近一条 turnStart 的轮次；取最后一条
    /// 带摘要的合格记录
    #[test]
    fn fork_compaction_record_by_included_turns() {
        let trace = vec![
            serde_json::json!({"op":"turnStart","turnId":"t1","ts":100}),
            serde_json::json!({"op":"compaction","turnId":"t1","boundaryTs":150,"hasSummary":true,"summary":"摘要一","ts":150}),
            serde_json::json!({"op":"turnStart","turnId":"t2","ts":300}),
            serde_json::json!({"op":"compaction","turnId":null,"manual":true,"boundaryTs":310,"hasSummary":true,"summary":"摘要二（手动，本轮）","ts":310}),
            serde_json::json!({"op":"compaction","turnId":"t2","boundaryTs":320,"hasSummary":true,"summary":"摘要三（本轮）","ts":320}),
            serde_json::json!({"op":"compaction","turnId":"t2","boundaryTs":330,"hasSummary":false,"summary":"","ts":330}),
        ];
        let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        // 两轮都被复制（含在途轮次不存在的场景）：最新一条带摘要的（无摘要记录不成边界）
        assert_eq!(fork_compaction_record(&trace, &s(&["t1", "t2"])).unwrap()["summary"], "摘要三（本轮）");
        // 只复制到 t1：t2 的自动与手动记录都排除 → 摘要一
        assert_eq!(fork_compaction_record(&trace, &s(&["t1"])).unwrap()["summary"], "摘要一");
        // 只在 t2 压缩过、t2 没被复制 → 无可继承
        assert!(fork_compaction_record(&trace[2..5], &s(&["t1"])).is_none());
        // 空集合（空轨分叉）：只剩开轮之前的手动记录可继承
        assert!(fork_compaction_record(&trace, &[]).is_none());
        let head = vec![serde_json::json!({"op":"compaction","turnId":null,"manual":true,"boundaryTs":5,"hasSummary":true,"summary":"开轮前","ts":5})];
        assert_eq!(fork_compaction_record(&head, &[]).unwrap()["summary"], "开轮前");
    }

    /// 用户分叉的切点（会话按轮分叉，2026-11-30）：只支持从已完成的轮次之后分叉
    #[test]
    fn resolve_fork_cut_only_completed_turns() {
        let lines = vec![
            MessageLine::User { ts: 1, text: "q1".into(), turn_id: Some("t1".into()) },
            MessageLine::Assistant { ts: 2, turn_id: "t1".into(), content: text_block("a1") },
            MessageLine::User { ts: 3, text: "q2".into(), turn_id: Some("t2".into()) },
            MessageLine::Assistant { ts: 4, turn_id: "t2".into(), content: text_block("a2") },
            MessageLine::User { ts: 5, text: "q3".into(), turn_id: Some("t3".into()) },
            MessageLine::Assistant { ts: 6, turn_id: "t3".into(), content: text_block("a3") },
        ];
        let op = |o: &str, t: &str, status: Option<&str>| serde_json::json!({
            "op": o, "turnId": t, "status": status, "ts": 10,
        });
        // t1 完成、t2 失败、t3 在途（有 turnStart 无终态）
        let trace = vec![
            op("turnStart", "t1", None), op("turnEnd", "t1", Some("completed")),
            op("turnStart", "t2", None), op("turnEnd", "t2", Some("failed")),
            op("turnStart", "t3", None),
        ];
        // 未给切点：最近一个可作切点的轮次（跳过在途与失败的）→ t1
        assert_eq!(resolve_fork_cut(&trace, &lines, None), Ok(Some("t1".into())));
        assert_eq!(resolve_fork_cut(&trace, &lines, Some("t1")), Ok(Some("t1".into())));
        // 失败轮次 / 在途轮次不能作切点；不存在的轮次
        assert_eq!(resolve_fork_cut(&trace, &lines, Some("t2")), Err(ForkCutError::NotCompleted("t2".into())));
        assert_eq!(resolve_fork_cut(&trace, &lines, Some("t3")), Err(ForkCutError::NotCompleted("t3".into())));
        assert_eq!(resolve_fork_cut(&trace, &lines, Some("t9")), Err(ForkCutError::NotFound("t9".into())));
        assert!(ForkCutError::NotCompleted("t2".into()).to_string().contains("未正常完成"));
        assert!(ForkCutError::NoForkableTurn.to_string().contains("没有已完成的轮次"));

        // 三轮都完成、未给切点 → 最后一轮
        let all_done = vec![
            op("turnStart", "t1", None), op("turnEnd", "t1", Some("completed")),
            op("turnStart", "t2", None), op("turnEnd", "t2", Some("completed")),
            op("turnStart", "t3", None), op("turnEnd", "t3", Some("completed")),
        ];
        assert_eq!(resolve_fork_cut(&all_done, &lines, None), Ok(Some("t3".into())));

        // 一个可作切点的轮次都没有（只有在途轮次）→ 拒绝
        let only_active = vec![op("turnStart", "t1", None)];
        assert_eq!(resolve_fork_cut(&only_active, &lines[..2], None), Err(ForkCutError::NoForkableTurn));

        // 旧写法 turnEnded 同认
        let legacy_end = vec![op("turnStart", "t1", None), op("turnEnded", "t1", Some("completed"))];
        assert_eq!(resolve_fork_cut(&legacy_end, &lines, Some("t1")), Ok(Some("t1".into())));

        // 执行轨里没有该轮的任何记录（早于执行轨的旧轮次）：其后还有轮次开过 → 可作切点；
        // 它是最后一轮 → 无从判别，不作切点
        let partial = vec![op("turnStart", "t3", None), op("turnEnd", "t3", Some("completed"))];
        assert_eq!(resolve_fork_cut(&partial, &lines, Some("t2")), Ok(Some("t2".into())));
        assert_eq!(resolve_fork_cut(&partial, &lines[..4], Some("t2")), Err(ForkCutError::NotCompleted("t2".into())));

        // 执行轨里一条 turn 记录都没有的旧会话：全量复制；显式切点只校验存在
        assert_eq!(resolve_fork_cut(&[], &lines, None), Ok(None));
        assert_eq!(resolve_fork_cut(&[], &lines, Some("t2")), Ok(Some("t2".into())));
        assert_eq!(resolve_fork_cut(&[], &lines, Some("t9")), Err(ForkCutError::NotFound("t9".into())));
    }

    /// 边界选行后的轮次集合：全部轮次按消息轨顺序、被复制的轮次与选行同源
    #[test]
    fn fork_boundary_turn_set() {
        let lines = vec![
            MessageLine::User { ts: 1, text: "q1".into(), turn_id: Some("t1".into()) },
            MessageLine::Assistant { ts: 2, turn_id: "t1".into(), content: text_block("a1") },
            MessageLine::User { ts: 3, text: "q2".into(), turn_id: Some("t2".into()) },
            MessageLine::Assistant { ts: 4, turn_id: "t2".into(), content: text_block("a2") },
            MessageLine::User { ts: 5, text: "q3".into(), turn_id: Some("t3".into()) },
        ];
        let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(ForkBoundary::All.turn_set(&lines), (s(&["t1", "t2", "t3"]), s(&["t1", "t2", "t3"])));
        assert_eq!(ForkBoundary::UpTo("t1").turn_set(&lines), (s(&["t1", "t2", "t3"]), s(&["t1"])));
        assert_eq!(ForkBoundary::ExcludeTurn("t3").turn_set(&lines), (s(&["t1", "t2", "t3"]), s(&["t1", "t2"])));
        assert_eq!(ForkBoundary::All.turn_set(&[]), (s(&[]), s(&[])));
    }

    /// 「已变更文件」按轮次裁剪与取补集：取被复制轮次的 / 切点之后轮次的；没有 turnId 的旧记录
    /// 归属最近一条 turnStart 的轮次；子代理口径（全部）不裁剪
    #[test]
    fn file_ops_split_by_included_turns() {
        let trace = vec![
            serde_json::json!({"op":"turnStart","turnId":"t1","ts":1}),
            serde_json::json!({"op":"toolResult","turnId":"t1","tool":"write","args":{"path":"a.py"},"ts":2}),
            serde_json::json!({"op":"toolResult","turnId":"t1","tool":"bash","args":{"command":"touch x"},"ts":3}),
            serde_json::json!({"op":"turnStart","turnId":"t2","ts":4}),
            serde_json::json!({"op":"toolResult","turnId":"t2","tool":"edit","args":{"path":"b.py"},"ts":5}),
            serde_json::json!({"op":"toolResult","tool":"write","args":{"path":"c.py"},"ts":6}),
            serde_json::json!({"op":"turnStart","turnId":"t3","ts":7}),
            serde_json::json!({"op":"toolResult","turnId":"t3","tool":"write","args":{"path":"a.py"},"ts":8}),
        ];
        let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let t1 = s(&["t1"]);
        assert_eq!(file_ops_of_turns(&trace, &t1, false), vec!["a.py".to_string()]);
        // 补集：切点之后的轮次（含没有 turnId、归属 t2 的那条）
        assert_eq!(file_ops_of_turns(&trace, &t1, true), vec!["b.py".to_string(), "c.py".to_string(), "a.py".to_string()]);
        let t12 = s(&["t1", "t2"]);
        assert_eq!(file_ops_of_turns(&trace, &t12, false), vec!["a.py".to_string(), "b.py".to_string(), "c.py".to_string()]);
        assert_eq!(file_ops_of_turns(&trace, &t12, true), vec!["a.py".to_string()]);
        // 子代理口径：全部（含在途轮次），首现顺序去重
        assert_eq!(inherited_file_ops(&trace), vec!["a.py".to_string(), "b.py".to_string(), "c.py".to_string()]);
        assert!(file_ops_of_turns(&trace, &[], false).is_empty());
    }

    #[test]
    fn dangling_tool_uses_unanswered_and_partial() {
        let tmp = tempfile::tempdir().unwrap();
        let st = Ledger::new(tmp.path());
        st.append_message("D:\\proj", "s1", &MessageLine::Assistant { ts: 1, turn_id: "t1".into(),
            content: vec![ContentBlock::ToolUse { id: "t1".into(), name: "read".into(), input: serde_json::json!({}) }] });
        assert_eq!(st.dangling_tool_uses("D:\\proj", "s1"), vec!["t1".to_string()]);
        st.append_message("D:\\proj", "s1", &MessageLine::ToolResult { ts: 2, tool_use_id: "t1".into(), content: "ok".into(), images: Vec::new(), is_error: false, outcome: None, error_class: None, retry_policy: None, effect: None, reconcile_required: None });
        assert!(st.dangling_tool_uses("D:\\proj", "s1").is_empty());
    }

    #[test]
    fn trace_and_message_files_separate() {
        let tmp = tempfile::tempdir().unwrap();
        let st = Ledger::new(tmp.path());
        st.append_message("D:\\proj", "s1", &MessageLine::User { ts: 1, text: "x".into(), turn_id: None });
        st.append_trace("D:\\proj", "s1", &serde_json::json!({"op":"turnStart","turnId":"t1"}));
        assert!(st.message_file("D:\\proj", "s1").exists());
        assert!(st.trace_file("D:\\proj", "s1").exists());
        // encoded-root：: → --，\ / → -，末缀 8 位 hash（未公开的设计文档 §9）
        let f = st.message_file("D:\\proj", "s1");
        let parent = f.parent().unwrap().file_name().unwrap().to_string_lossy().to_string();
        assert!(parent.starts_with("D--proj-"), "encoded root: {parent}");
        assert_eq!(parent.len(), "D--proj-".len() + 8);
    }

    #[test]
    fn search_messages_hits_kinds_seq_and_snippet() {
        let tmp = tempfile::tempdir().unwrap();
        let st = Ledger::new(tmp.path());
        // 1 user / 2 assistant(text+thinking) / 3 toolResult / 4 user（残缺行后，验证物理行号）
        st.append_message_next("D:\\p", "s1", &MessageLine::User { ts: 1, text: "登录BUG 怎么修".into(), turn_id: None });
        st.append_message_next("D:\\p", "s1", &MessageLine::Assistant { ts: 2, turn_id: "t1".into(),
            content: vec![
                ContentBlock::Thinking { thinking: "先查 login 流程".into() },
                ContentBlock::Text { text: "我认为是 Token 校验问题".into() },
            ] });
        st.append_message_next("D:\\p", "s1", &MessageLine::ToolResult { ts: 3, tool_use_id: "tu1".into(),
            content: "grep 结果：login.rs:42 处 token 过期".into(), images: vec![], is_error: false, outcome: None, error_class: None, retry_policy: None, effect: None, reconcile_required: None });
        let path = st.message_file("D:\\p", "s1");
        std::fs::OpenOptions::new().append(true).open(&path).unwrap()
            .write_all(b"{\"type\":\"user\",broken\n").unwrap();
        st.append_message_next("D:\\p", "s1", &MessageLine::User { ts: 4, text: "再看看 token 刷新".into(), turn_id: None });

        let all = vec!["user".to_string(), "assistant".to_string(), "toolResult".to_string()];
        // 大小写不敏感：TOKEN 命中 assistant text（seq=2）、toolResult（seq=3）、
        // 残缺行（seq=4）后的 user（seq=5，物理行号跨残缺行连续）
        let hits = st.search_messages("D:\\p", "s1", "TOKEN", &all, 50, 10);
        assert_eq!(hits.len(), 3);
        assert_eq!((hits[0].seq, hits[0].kind.as_str()), (2, "assistant"));
        assert!(hits[0].snippet.contains("Token 校验"));
        assert_eq!(hits[1].seq, 3);
        assert_eq!(hits[2].seq, 5);
        // kind 过滤：只搜 toolResult → 命中 grep 结果行
        let hits = st.search_messages("D:\\p", "s1", "token", &["toolResult".to_string()], 20, 10);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].seq, 3);
        assert!(hits[0].snippet.contains("login.rs:42"));
        // thinking 块可搜：login 命中 thinking(2) 与 toolResult(3)（中文「登录」不算）
        let hits = st.search_messages("D:\\p", "s1", "login", &all, 20, 10);
        assert_eq!(hits.iter().map(|h| h.seq).collect::<Vec<_>>(), vec![2, 3]);
        // max_hits 到量即停
        let hits = st.search_messages("D:\\p", "s1", "login", &all, 20, 1);
        assert_eq!(hits.len(), 1);
        // 不存在的会话 → 空
        assert!(st.search_messages("D:\\p", "ghost", "x", &all, 20, 10).is_empty());
    }

    #[test]
    fn snippet_around_windows_and_folds_newlines() {
        // 短文本整体保留 + 命中点居中
        let s = snippet_around("abcdef", "cd", 3);
        assert_eq!(s, "abcdef");
        // 长文本两侧截断（前 2 后 2 窗口）
        let long = "前文很长很长很长命中词后文也很长很长很长";
        let s = snippet_around(long, "命中词", 2);
        assert!(s.starts_with('…') && s.ends_with('…'));
        assert!(s.contains("命中词"));
        assert!(!s.contains('前'), "窗外内容不应出现: {s}");
        assert_eq!(s, "…很长命中词后文…");
        // 换行折叠
        let s = snippet_around("第一行\n第二行命中\n第三行", "命中", 3);
        assert!(s.contains('⏎') && !s.contains('\n'));
    }

    #[test]
    fn replay_messages_filtered_pages_by_kind() {
        let tmp = tempfile::tempdir().unwrap();
        let st = Ledger::new(tmp.path());
        // 1 user / 2 assistant / 3 toolResult / 4 user / 5 assistant
        st.append_message_next("D:\\p", "s1", &MessageLine::User { ts: 1, text: "q1".into(), turn_id: None });
        st.append_message_next("D:\\p", "s1", &MessageLine::Assistant { ts: 2, turn_id: "t1".into(),
            content: vec![ContentBlock::Text { text: "a1".into() }] });
        st.append_message_next("D:\\p", "s1", &MessageLine::ToolResult { ts: 3, tool_use_id: "tu".into(), content: "r".into(), images: vec![], is_error: false, outcome: None, error_class: None, retry_policy: None, effect: None, reconcile_required: None });
        st.append_message_next("D:\\p", "s1", &MessageLine::User { ts: 4, text: "q2".into(), turn_id: None });
        st.append_message_next("D:\\p", "s1", &MessageLine::Assistant { ts: 5, turn_id: "t2".into(),
            content: vec![ContentBlock::Text { text: "a2".into() }] });
        // kinds 默认口径（user+assistant）limit=2 → 命中 seq 1,2，next=4（toolResult 行被过滤不占页）
        let (entries, next) = st.replay_messages_filtered("D:\\p", "s1", 1,
            &["user".to_string(), "assistant".to_string()], 2);
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].0, 1);
        assert_eq!(entries[1].0, 2);
        assert_eq!(next, Some(4));
        // 续读 fromSeq=4 → 4,5，到末尾
        let (entries, next) = st.replay_messages_filtered("D:\\p", "s1", 4,
            &["user".to_string(), "assistant".to_string()], 2);
        assert_eq!(entries.iter().map(|(s, _)| *s).collect::<Vec<_>>(), vec![4, 5]);
        assert_eq!(next, None);
        // kinds 空 = 不过滤
        let (entries, _) = st.replay_messages_filtered("D:\\p", "s1", 1, &[], 10);
        assert_eq!(entries.len(), 5);
        // 文件不存在 → 空页
        let (entries, next) = st.replay_messages_filtered("D:\\p", "ghost", 1, &[], 10);
        assert!(entries.is_empty());
        assert_eq!(next, None);
    }
}
