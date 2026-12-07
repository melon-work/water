use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{self, Seek, SeekFrom, Write};
use std::ops::Bound::{Excluded, Unbounded};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::ledger::Ledger;
use crate::protocol::{
    ContentBlock, MessageLine, SessionError, TimelineEvent, TimelinePage, TimelinePhase,
    TimelinePromptEntry, TimelineSearchHit, TimelineSearchResult,
};

const MAX_PAGE_LIMIT: usize = 200;
const MAX_SEARCH_LIMIT: usize = 500;
const JOURNAL_POISON_PREFIX: &str = "timeline journal rollback failed: ";

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JournalFault {
    AfterRecord,
    Sync,
}

#[cfg(test)]
thread_local! {
    static NEXT_JOURNAL_FAULT: std::cell::Cell<Option<JournalFault>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
fn inject_journal_fault_for_test(fault: JournalFault) {
    NEXT_JOURNAL_FAULT.with(|next| next.set(Some(fault)));
}

#[cfg(test)]
fn maybe_fail_journal(fault: JournalFault) -> io::Result<()> {
    NEXT_JOURNAL_FAULT.with(|next| {
        if next.get() == Some(fault) {
            next.set(None);
            Err(io::Error::new(io::ErrorKind::Other, format!("injected {fault:?}")))
        } else {
            Ok(())
        }
    })
}

#[derive(Debug, Clone, PartialEq)]
pub enum Mutation<T> {
    Applied(T),
    DuplicateOrStale(T),
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase", rename_all_fields = "camelCase")]
enum TimelineRecord {
    LegacyCutoff { message_rows: u64, trace_rows: u64 },
    Started { event: TimelineEvent },
    Completed { event: TimelineEvent },
}

#[derive(Debug)]
pub struct SessionTimeline {
    session_id: String,
    high_water: u64,
    entries: BTreeMap<u64, TimelineEvent>,
    journal: Option<PathBuf>,
    poisoned: Option<String>,
}

impl SessionTimeline {
    pub fn new(session_id: impl Into<String>, high_water: u64) -> Self {
        Self {
            session_id: session_id.into(),
            high_water,
            entries: BTreeMap::new(),
            journal: None,
            poisoned: None,
        }
    }

    pub fn load(ledger: &Ledger, root: &str, session_id: &str) -> Result<Self, SessionError> {
        let journal = ledger.timeline_file(root, session_id);
        let content = match std::fs::read_to_string(&journal) {
            Ok(content) => content,
            Err(err) if err.kind() == io::ErrorKind::NotFound => String::new(),
            Err(err) => return Err(SessionError::Internal(format!(
                "read timeline journal {} failed: {err}", journal.display()
            ))),
        };
        let mut records = Vec::new();
        for (index, line) in content.lines().enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            let record = serde_json::from_str::<TimelineRecord>(line).map_err(|err| {
                SessionError::LedgerCorrupt(format!(
                    "timeline journal {} line {}: {err}", journal.display(), index + 1
                ))
            })?;
            records.push(record);
        }
        let has_stored_cutoff = matches!(records.first(), Some(TimelineRecord::LegacyCutoff { .. }));
        if !records.is_empty() && !has_stored_cutoff {
            return Err(SessionError::LedgerCorrupt(
                "timeline journal must begin with legacyCutoff".into(),
            ));
        }
        if records.iter().skip(1).any(|record| matches!(record, TimelineRecord::LegacyCutoff { .. })) {
            return Err(SessionError::LedgerCorrupt("duplicate legacyCutoff".into()));
        }

        let message_rows = ledger.replay_message_rows(root, session_id).map_err(|err| {
            SessionError::Internal(format!("read legacy message ledger for {session_id} failed: {err}"))
        })?;
        let trace_rows = ledger.replay_trace_rows(root, session_id).map_err(|err| {
            SessionError::Internal(format!("read legacy trace ledger for {session_id} failed: {err}"))
        })?;
        let stored_cutoff = match records.first() {
            Some(TimelineRecord::LegacyCutoff { message_rows, trace_rows }) =>
                Some((*message_rows, *trace_rows)),
            _ => None,
        };
        let current_counts = (
            message_rows.last().map(|(seq, _)| *seq).unwrap_or(0),
            trace_rows.last().map(|(seq, _)| *seq).unwrap_or(0),
        );
        let cutoff = match stored_cutoff {
            Some(cutoff) => {
                if current_counts.0 < cutoff.0 || current_counts.1 < cutoff.1 {
                    return Err(SessionError::LedgerCorrupt(format!(
                        "legacy ledger shorter than cutoff: current={current_counts:?}, cutoff={cutoff:?}"
                    )));
                }
                cutoff
            }
            None => {
                let record = TimelineRecord::LegacyCutoff {
                    message_rows: current_counts.0,
                    trace_rows: current_counts.1,
                };
                append_record_to_path(&journal, &record).map_err(|err| SessionError::Internal(format!(
                    "persist legacy cutoff failed: {err}"
                )))?;
                current_counts
            }
        };

        let legacy_messages: Vec<(u64, MessageLine)> = message_rows.into_iter()
            .filter(|(seq, _)| *seq <= cutoff.0)
            .collect();
        let legacy_traces: Vec<(u64, Value)> = trace_rows.into_iter()
            .filter(|(seq, _)| *seq <= cutoff.1)
            .collect();
        let legacy = project_legacy(&legacy_messages, &legacy_traces)?;
        let mut timeline = Self::new(session_id, 0);
        timeline.journal = Some(journal);
        for mut event in legacy {
            event.session_id = session_id.to_string();
            event.phase = TimelinePhase::Completed;
            timeline.high_water = timeline.high_water.max(event.event_seq);
            timeline.entries.insert(event.event_seq, event);
        }
        let legacy_high_water = timeline.high_water;

        for record in records.into_iter().skip(usize::from(has_stored_cutoff)) {
            let (event, is_start) = match record {
                TimelineRecord::Started { event } => (event, true),
                TimelineRecord::Completed { event } => (event, false),
                TimelineRecord::LegacyCutoff { .. } => unreachable!(),
            };
            if event.session_id != session_id || event.event_seq <= legacy_high_water {
                return Err(SessionError::LedgerCorrupt(format!(
                    "invalid persisted timeline eventSeq {} for session {session_id}", event.event_seq
                )));
            }
            if is_start {
                if timeline.entries.contains_key(&event.event_seq) {
                    return Err(SessionError::LedgerCorrupt(format!(
                        "duplicate started eventSeq {}", event.event_seq
                    )));
                }
                timeline.high_water = timeline.high_water.max(event.event_seq);
                timeline.entries.insert(event.event_seq, event);
            } else {
                timeline.high_water = timeline.high_water.max(event.event_seq);
                timeline.entries.insert(event.event_seq, event);
            }
        }
        Ok(timeline)
    }

    fn ensure_mutable(&self) -> Result<(), SessionError> {
        if let Some(reason) = &self.poisoned {
            return Err(SessionError::Internal(format!(
                "timeline journal is poisoned; reload required: {reason}"
            )));
        }
        Ok(())
    }

    fn append_record(&mut self, record: &TimelineRecord) -> Result<(), SessionError> {
        self.ensure_mutable()?;
        let Some(path) = self.journal.clone() else { return Ok(()) };
        append_record_to_path(&path, record).map_err(|err| {
            let message = format!("persist timeline record to {} failed: {err}", path.display());
            if err.to_string().starts_with(JOURNAL_POISON_PREFIX) {
                self.poisoned = Some(message.clone());
            }
            SessionError::Internal(message)
        })
    }

    pub fn start(
        &mut self,
        turn_id: Option<String>,
        kind: String,
        payload: Value,
        ts: i64,
    ) -> Result<TimelineEvent, SessionError> {
        self.ensure_mutable()?;
        if kind.is_empty() {
            return Err(SessionError::InvalidBoundary("empty timeline kind".into()));
        }
        let event_seq = self.high_water.checked_add(1)
            .ok_or_else(|| SessionError::Internal("timeline eventSeq overflow".into()))?;
        let event = TimelineEvent {
            session_id: self.session_id.clone(),
            event_seq,
            turn_id,
            kind,
            phase: TimelinePhase::Started,
            revision: 0,
            payload,
            ts,
        };
        self.append_record(&TimelineRecord::Started { event: event.clone() })?;
        self.high_water = event_seq;
        self.entries.insert(event_seq, event.clone());
        Ok(event)
    }

    pub fn delta(
        &mut self,
        event_seq: u64,
        revision: u64,
        payload: Value,
    ) -> Result<Mutation<TimelineEvent>, SessionError> {
        self.ensure_mutable()?;
        let current = self.entries.get(&event_seq).cloned()
            .ok_or_else(|| SessionError::InvalidBoundary(format!("unknown eventSeq: {event_seq}")))?;
        if current.phase == TimelinePhase::Completed {
            return Err(SessionError::InvalidBoundary(format!("eventSeq {event_seq} is completed")));
        }
        if revision <= current.revision {
            return Ok(Mutation::DuplicateOrStale(current));
        }
        let next = TimelineEvent {
            phase: TimelinePhase::Delta,
            revision,
            payload,
            ..current
        };
        self.entries.insert(event_seq, next.clone());
        Ok(Mutation::Applied(next))
    }

    pub fn complete(
        &mut self,
        event_seq: u64,
        revision: u64,
        payload: Value,
    ) -> Result<Mutation<TimelineEvent>, SessionError> {
        self.ensure_mutable()?;
        let current = self.entries.get(&event_seq).cloned()
            .ok_or_else(|| SessionError::InvalidBoundary(format!("unknown eventSeq: {event_seq}")))?;
        if current.phase == TimelinePhase::Completed || revision <= current.revision {
            return Ok(Mutation::DuplicateOrStale(current));
        }
        let next = TimelineEvent {
            phase: TimelinePhase::Completed,
            revision,
            payload,
            ..current
        };
        self.append_record(&TimelineRecord::Completed { event: next.clone() })?;
        self.entries.insert(event_seq, next.clone());
        Ok(Mutation::Applied(next))
    }

    pub fn snapshot(&self, event_seq: u64) -> Option<TimelineEvent> {
        self.entries.get(&event_seq).cloned().map(|mut event| {
            event.phase = TimelinePhase::Snapshot;
            event
        })
    }

    /// 按 kind + turnId 查最新条目（session 侧终态登记守卫：usage 幂等 /
    /// turn 事件完成判定——live 与 journal 回放条目同一视图）
    pub fn entries_for_turn(&self, kind: &str, turn_id: &str) -> Option<TimelineEvent> {
        self.entries.values().rev()
            .find(|e| e.kind == kind && e.turn_id.as_deref() == Some(turn_id))
            .cloned()
    }

    /// 该 turn 未完成（phase 非 Completed）的非 turn 条目（终态收敛扫描：
    /// register_turn_terminal 收尾批量原位 complete 的候选集——悬挂 Started/
    /// Delta 条目：打断未 finish、complete RPC 失败/崩溃、resume 悬空 toolUse）
    pub fn incomplete_entries_for_turn(&self, turn_id: &str) -> Vec<TimelineEvent> {
        self.entries.values()
            .filter(|e| e.turn_id.as_deref() == Some(turn_id)
                && e.kind != "turn"
                && e.phase != TimelinePhase::Completed)
            .cloned()
            .collect()
    }

    pub fn page(
        &self,
        before: Option<u64>,
        after: Option<u64>,
        limit: usize,
    ) -> Result<TimelinePage, SessionError> {
        if before.is_some() && after.is_some() {
            return Err(SessionError::InvalidBoundary(
                "beforeEventSeq and afterEventSeq are mutually exclusive".into(),
            ));
        }
        if limit == 0 || limit > MAX_PAGE_LIMIT {
            return Err(SessionError::InvalidBoundary(format!(
                "timeline limit must be in 1..={MAX_PAGE_LIMIT}"
            )));
        }

        let selected: Vec<TimelineEvent> = if let Some(after) = after {
            self.entries.range((Excluded(after), Unbounded))
                .take(limit)
                .map(|(_, event)| event.clone())
                .collect()
        } else {
            let upper = before.map(Excluded).unwrap_or(Unbounded);
            self.entries.range((Unbounded, upper))
                .rev()
                .take(limit)
                .map(|(_, event)| event.clone())
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect()
        };
        let has_more = match after {
            Some(after) => self.entries.range((Excluded(after), Unbounded)).count() > selected.len(),
            None => {
                let upper = before.map(Excluded).unwrap_or(Unbounded);
                self.entries.range((Unbounded, upper)).count() > selected.len()
            }
        };
        let entries = selected.into_iter().map(|mut event| {
            event.phase = TimelinePhase::Snapshot;
            event
        }).collect();
        Ok(TimelinePage {
            entries,
            snapshot_seq: self.high_water,
            has_more,
        })
    }

    /// 返回整条时间线中全部 user 提问的轻量摘要索引（按 eventSeq 升序），
    /// 供前端提问导航全量展示并按 eventSeq 精确跨页定位。
    pub fn user_prompts(&self) -> Vec<TimelinePromptEntry> {
        self.entries
            .values()
            .filter(|e| e.kind == "user")
            .map(|e| {
                let text = e
                    .payload
                    .get("content")
                    .and_then(|c| c.get("text"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                TimelinePromptEntry {
                    event_seq: e.event_seq,
                    turn_id: e.turn_id.clone(),
                    text,
                    ts: e.ts,
                }
            })
            .collect()
    }

    /// 在整条时间线全量历史中按关键词大小写不敏感检索（不限于当前分页窗口），
    /// 返回按 eventSeq 升序排列的命中列表与总命中条目数。
    pub fn search(&self, query: &str, limit: usize) -> Result<TimelineSearchResult, SessionError> {
        let needle = query.trim();
        if needle.is_empty() {
            return Err(SessionError::InvalidBoundary("empty search query".into()));
        }
        let capped_limit = limit.clamp(1, MAX_SEARCH_LIMIT);
        let needle_chars: Vec<char> = needle.to_lowercase().chars().collect();
        let mut matches = Vec::new();
        let mut total_matches = 0usize;

        for event in self.entries.values() {
            let Some(haystack) = searchable_event_text(event) else {
                continue;
            };
            let Some((first_start, first_end, match_count)) =
                find_case_insensitive_matches(&haystack, &needle_chars)
            else {
                continue;
            };
            total_matches += 1;
            if matches.len() < capped_limit {
                matches.push(TimelineSearchHit {
                    event_seq: event.event_seq,
                    turn_id: event.turn_id.clone(),
                    kind: event.kind.clone(),
                    ts: event.ts,
                    snippet: build_snippet(&haystack, first_start, first_end, 36),
                    match_count,
                });
            }
        }

        Ok(TimelineSearchResult {
            matches,
            total_matches,
        })
    }

    #[cfg(test)]
    pub fn set_journal_path_for_test(&mut self, path: PathBuf) {
        self.journal = Some(path);
    }

    #[cfg(test)]
    fn insert_allocated_for_test(&mut self, event: TimelineEvent) {
        self.high_water = self.high_water.max(event.event_seq);
        self.entries.insert(event.event_seq, event);
    }
}

fn searchable_event_text(event: &TimelineEvent) -> Option<String> {
    let content = event.payload.get("content");
    match event.kind.as_str() {
        "user" | "text" | "thinking" => {
            let text = content
                .and_then(|c| c.get("text"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if text.is_empty() { None } else { Some(text.to_string()) }
        }
        "toolCall" => {
            let mut parts: Vec<String> = Vec::new();
            if let Some(c) = content {
                if let Some(tool) = c.get("tool").and_then(Value::as_str) {
                    if !tool.is_empty() { parts.push(tool.to_string()); }
                }
                if let Some(args) = c.get("args") {
                    if !args.is_null() {
                        let s = if let Some(s) = args.as_str() {
                            s.to_string()
                        } else {
                            serde_json::to_string(args).unwrap_or_default()
                        };
                        if !s.is_empty() && s != "{}" { parts.push(s); }
                    }
                }
                if let Some(res) = c.get("result") {
                    if let Some(summary) = res.get("summary").and_then(Value::as_str) {
                        if !summary.is_empty() { parts.push(summary.to_string()); }
                    }
                    if let Some(err) = res.get("error").and_then(Value::as_str) {
                        if !err.is_empty() { parts.push(err.to_string()); }
                    }
                }
            }
            if parts.is_empty() { None } else { Some(parts.join(" ")) }
        }
        "error" => {
            let mut parts: Vec<String> = Vec::new();
            if let Some(c) = content {
                if let Some(code) = c.get("code") {
                    if !code.is_null() {
                        parts.push(code.as_str().map(String::from).unwrap_or_else(|| code.to_string()));
                    }
                }
                if let Some(msg) = c.get("message").and_then(Value::as_str) {
                    if !msg.is_empty() { parts.push(msg.to_string()); }
                }
            }
            if parts.is_empty() { None } else { Some(parts.join(" ")) }
        }
        "compaction" => {
            let mut parts: Vec<String> = Vec::new();
            if let Some(c) = content {
                if let Some(summary) = c.get("summary").and_then(Value::as_str) {
                    if !summary.is_empty() { parts.push(summary.to_string()); }
                }
                if let Some(err) = c.get("error").and_then(Value::as_str) {
                    if !err.is_empty() { parts.push(err.to_string()); }
                }
            }
            if parts.is_empty() { None } else { Some(parts.join(" ")) }
        }
        "notice" => {
            let msg = content
                .and_then(|c| c.get("message"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if msg.is_empty() { None } else { Some(msg.to_string()) }
        }
        _ => None,
    }
}

/// 大小写不敏感匹配：返回 (首次命中起始 char 索引, 结束 char 索引, 总命中次数)。
/// 全程按 char 索引操作，对任意 Unicode/中英文均安全无 UTF-8 边界 panic。
fn find_case_insensitive_matches(haystack: &str, needle_lower: &[char]) -> Option<(usize, usize, usize)> {
    if needle_lower.is_empty() {
        return None;
    }
    let mut lower_chars: Vec<(usize, char)> = Vec::with_capacity(haystack.len());
    for (orig_idx, ch) in haystack.chars().enumerate() {
        for lc in ch.to_lowercase() {
            lower_chars.push((orig_idx, lc));
        }
    }
    let n = needle_lower.len();
    if lower_chars.len() < n {
        return None;
    }
    let mut first: Option<(usize, usize)> = None;
    let mut count = 0usize;
    let mut i = 0usize;
    while i + n <= lower_chars.len() {
        let mut matched = true;
        for j in 0..n {
            if lower_chars[i + j].1 != needle_lower[j] {
                matched = false;
                break;
            }
        }
        if matched {
            if first.is_none() {
                let start_char = lower_chars[i].0;
                let end_char = lower_chars[i + n - 1].0 + 1;
                first = Some((start_char, end_char));
            }
            count += 1;
            i += n;
        } else {
            i += 1;
        }
    }
    first.map(|(s, e)| (s, e, count))
}

fn build_snippet(text: &str, start_char: usize, end_char: usize, radius: usize) -> String {
    let chars: Vec<char> = text.chars().collect();
    let total = chars.len();
    let from = start_char.saturating_sub(radius);
    let to = (end_char + radius).min(total);
    let raw: String = chars[from..to].iter().collect();
    let collapsed = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut out = String::new();
    if from > 0 { out.push('…'); }
    out.push_str(&collapsed);
    if to < total { out.push('…'); }
    out
}

fn append_and_sync(file: &mut File, record: &TimelineRecord) -> io::Result<()> {
    let original_len = file.metadata()?.len();
    let bytes = serde_json::to_vec(record)?;
    let attempt = (|| -> io::Result<()> {
        file.write_all(&bytes)?;
        #[cfg(test)]
        maybe_fail_journal(JournalFault::AfterRecord)?;
        file.write_all(b"\n")?;
        #[cfg(test)]
        maybe_fail_journal(JournalFault::Sync)?;
        file.sync_data()
    })();
    if let Err(source) = attempt {
        let rollback = file.set_len(original_len).and_then(|_| file.sync_all());
        if let Err(rollback) = rollback {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                format!("{JOURNAL_POISON_PREFIX}{source}; rollback: {rollback}"),
            ));
        }
        return Err(source);
    }
    Ok(())
}

fn append_record_to_path(path: &Path, record: &TimelineRecord) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .open(path)?;
    file.seek(SeekFrom::End(0))?;
    append_and_sync(&mut file, record)
}

#[derive(Default)]
struct LegacyGroup {
    turn_id: Option<String>,
    leading: Vec<TimelineEvent>,
    messages: Vec<TimelineEvent>,
    turn: Option<TimelineEvent>,
    traces: Vec<TimelineEvent>,
}

fn legacy_event(turn_id: Option<String>, kind: &str, payload: Value, ts: i64) -> TimelineEvent {
    TimelineEvent {
        session_id: String::new(),
        event_seq: 0,
        turn_id,
        kind: kind.to_string(),
        phase: TimelinePhase::Snapshot,
        revision: 0,
        payload,
        ts,
    }
}

fn legacy_message_ts(ts: i64) -> i64 {
    ts.saturating_mul(1000)
}

fn ensure_turn_group(groups: &mut Vec<LegacyGroup>, turn_id: &str) -> usize {
    if let Some(index) = groups.iter().position(|group| group.turn_id.as_deref() == Some(turn_id)) {
        return index;
    }
    groups.push(LegacyGroup {
        turn_id: Some(turn_id.to_string()),
        ..LegacyGroup::default()
    });
    groups.len() - 1
}

fn trace_content(event: &Value) -> Value {
    let mut content = event.as_object().cloned().unwrap_or_default();
    content.remove("op");
    content.remove("turnId");
    content.remove("ts");
    Value::Object(content)
}

#[derive(Debug, Clone, Copy, Default)]
struct LegacyResultMetadata<'a> {
    outcome: Option<&'a str>,
    error_class: Option<&'a str>,
    retry_policy: Option<&'a Value>,
    effect: Option<&'a str>,
    reconcile_required: Option<bool>,
}

fn apply_legacy_result_metadata(target: &mut Value, metadata: LegacyResultMetadata<'_>) {
    if let Some(value) = metadata.outcome { target["outcome"] = json!(value); }
    if let Some(value) = metadata.error_class { target["errorClass"] = json!(value); }
    if let Some(value) = metadata.retry_policy { target["retryPolicy"] = json!(value); }
    if let Some(value) = metadata.effect { target["effect"] = json!(value); }
    if let Some(value) = metadata.reconcile_required {
        target["reconcileRequired"] = json!(value);
    }
}

#[allow(clippy::too_many_arguments)]
fn apply_legacy_tool_result(
    groups: &mut Vec<LegacyGroup>,
    tool_positions: &HashMap<String, (usize, usize)>,
    tool_use_id: &str,
    content: &str,
    images: &[crate::protocol::ImageRef],
    is_error: bool,
    metadata: LegacyResultMetadata<'_>,
    ts: i64,
) {
    if let Some((group_index, event_index)) = tool_positions.get(tool_use_id).copied() {
        let event = &mut groups[group_index].messages[event_index];
        event.revision += 1;
        event.payload["status"] = json!(if is_error { "failed" } else { "completed" });
        let summary: String = content.chars().take(200).collect();
        let mut result = json!({
            "isOk": !is_error,
            "summary": summary,
            "truncated": content.chars().count() > 200,
        });
        if !images.is_empty() {
            result["images"] = serde_json::to_value(images).unwrap_or_else(|_| json!([]));
        }
        if is_error && !summary.trim().is_empty() {
            result["error"] = json!(summary);
        }
        apply_legacy_result_metadata(&mut result, metadata);
        event.payload["content"]["result"] = result;
        return;
    }

    // 旧账本若只有孤立 toolResult，也保留可读条目，不静默丢历史。
    let mut group = LegacyGroup::default();
    let mut content = json!({
        "toolUseId": tool_use_id,
        "text": content,
        "images": images,
        "isError": is_error,
    });
    apply_legacy_result_metadata(&mut content, metadata);
    group.messages.push(legacy_event(None, "toolResult", json!({
        "status": if is_error { "failed" } else { "completed" },
        "content": content,
    }), legacy_message_ts(ts)));
    groups.push(group);
}

fn project_legacy(
    message_rows: &[(u64, MessageLine)],
    trace_rows: &[(u64, Value)],
) -> Result<Vec<TimelineEvent>, SessionError> {
    let mut groups: Vec<LegacyGroup> = Vec::new();
    let mut tool_positions: HashMap<String, (usize, usize)> = HashMap::new();

    for (_, line) in message_rows {
        match line {
            MessageLine::User { ts, text, turn_id } => {
                let group_index = match turn_id.as_deref() {
                    Some(turn_id) => ensure_turn_group(&mut groups, turn_id),
                    None => {
                        groups.push(LegacyGroup::default());
                        groups.len() - 1
                    }
                };
                let group = &mut groups[group_index];
                group.leading.push(legacy_event(group.turn_id.clone(), "user", json!({
                    "status": "completed",
                    "content": { "text": text }
                }), legacy_message_ts(*ts)));
            }
            MessageLine::Assistant { ts, turn_id, content } => {
                let group_index = ensure_turn_group(&mut groups, turn_id);
                for block in content {
                    match block {
                        ContentBlock::Text { text } => {
                            let group = &mut groups[group_index];
                            group.messages.push(legacy_event(group.turn_id.clone(), "text", json!({
                                "status": "completed", "content": { "text": text }
                            }), legacy_message_ts(*ts)));
                        }
                        ContentBlock::Thinking { thinking } => {
                            let group = &mut groups[group_index];
                            group.messages.push(legacy_event(group.turn_id.clone(), "thinking", json!({
                                "status": "completed", "content": { "text": thinking }
                            }), legacy_message_ts(*ts)));
                        }
                        ContentBlock::ToolUse { id, name, input } => {
                            let group = &mut groups[group_index];
                            let event_index = group.messages.len();
                            group.messages.push(legacy_event(group.turn_id.clone(), "toolCall", json!({
                                "status": "cancelled",
                                "content": {
                                    "toolUseId": id,
                                    "tool": name,
                                    "args": input,
                                    "risk": "b",
                                }
                            }), legacy_message_ts(*ts)));
                            tool_positions.insert(id.clone(), (group_index, event_index));
                        }
                        ContentBlock::ToolResult {
                            tool_use_id, content, images, is_error, outcome, error_class,
                            retry_policy, effect, reconcile_required,
                        } => {
                            apply_legacy_tool_result(
                                &mut groups, &tool_positions, tool_use_id, content, images, *is_error,
                                LegacyResultMetadata {
                                    outcome: outcome.as_deref(), error_class: error_class.as_deref(),
                                    retry_policy: retry_policy.as_ref(), effect: effect.as_deref(),
                                    reconcile_required: *reconcile_required,
                                }, *ts,
                            );
                        }
                        ContentBlock::Image { .. } => {}
                    }
                }
            }
            MessageLine::ToolResult {
                ts, tool_use_id, content, images, is_error, outcome, error_class,
                retry_policy, effect, reconcile_required,
            } => {
                apply_legacy_tool_result(
                    &mut groups, &tool_positions, tool_use_id, content, images, *is_error,
                    LegacyResultMetadata {
                        outcome: outcome.as_deref(), error_class: error_class.as_deref(),
                        retry_policy: retry_policy.as_ref(), effect: effect.as_deref(),
                        reconcile_required: *reconcile_required,
                    }, *ts,
                );
            }
        }
    }

    for (_, trace) in trace_rows {
        let Some(turn_id) = trace["turnId"].as_str() else { continue };
        let op = trace["op"].as_str().unwrap_or("");
        if !matches!(op,
            "turnStart" | "turnStarted" | "turnEnd" | "turnEnded" |
            "usage" | "notice" | "compaction"
        ) {
            continue;
        }
        let group_index = ensure_turn_group(&mut groups, turn_id);
        let group = &mut groups[group_index];
        let ts = trace["ts"].as_i64().unwrap_or(0);
        match op {
            "turnStart" | "turnStarted" => {
                let mut payload = trace_content(trace);
                payload["status"] = json!("started");
                group.turn = Some(legacy_event(group.turn_id.clone(), "turn", payload, ts));
            }
            "turnEnd" | "turnEnded" => {
                let mut payload = trace_content(trace);
                if payload.get("status").is_none() {
                    payload["status"] = json!("completed");
                }
                if ts > 0 && payload.get("completedAt").is_none() {
                    payload["completedAt"] = json!(ts);
                }
                if let Some(turn) = &mut group.turn {
                    turn.revision += 1;
                    turn.payload = payload;
                } else {
                    group.turn = Some(legacy_event(group.turn_id.clone(), "turn", payload, ts));
                }
            }
            "usage" => {
                // 每轮收敛为最后一条：批0 §3a usage 锚点每次 LLM 调用落一行（agent
                // 循环/瞬态重试均各落一行），而旧前端与 live 链路每轮只展示一条
                // （=终态上下文实耗）；跨调用求和会破坏 ↑ 语义，故 retain 后取末条
                let event = legacy_event(group.turn_id.clone(), op, json!({
                    "status": "completed",
                    "content": trace_content(trace),
                }), ts);
                group.traces.retain(|e| e.kind != "usage");
                group.traces.push(event);
            }
            "notice" | "compaction" => {
                group.traces.push(legacy_event(group.turn_id.clone(), op, json!({
                    "status": "completed",
                    "content": trace_content(trace),
                }), ts));
            }
            _ => unreachable!(),
        }
    }

    let mut events = Vec::new();
    for group in groups {
        events.extend(group.leading);
        events.extend(group.turn);
        events.extend(group.messages);
        events.extend(group.traces);
    }
    for (index, event) in events.iter_mut().enumerate() {
        event.event_seq = (index + 1) as u64;
    }
    Ok(events)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{inject_journal_fault_for_test, project_legacy, JournalFault, Mutation, SessionTimeline};
    use crate::ledger::Ledger;
    use crate::protocol::{ContentBlock, MessageLine, TimelineEvent, TimelinePhase};

    fn event_at(event_seq: u64) -> TimelineEvent {
        TimelineEvent {
            session_id: "s1".into(), event_seq, turn_id: None,
            kind: "text".into(), phase: TimelinePhase::Snapshot,
            revision: 0, payload: json!({}), ts: 0,
        }
    }

    fn seqs(entries: &[TimelineEvent]) -> Vec<u64> {
        entries.iter().map(|event| event.event_seq).collect()
    }

    #[test]
    fn pages_respect_exclusive_cursors_and_sequence_holes() {
        let mut timeline = SessionTimeline::new("s1", 0);
        for seq in [1, 3, 8, 9] {
            timeline.insert_allocated_for_test(event_at(seq));
        }
        let tail = timeline.page(None, None, 2).unwrap();
        assert_eq!(seqs(&tail.entries), vec![8, 9]);
        assert_eq!(tail.snapshot_seq, 9);
        assert!(tail.has_more);

        let before = timeline.page(Some(8), None, 2).unwrap();
        assert_eq!(seqs(&before.entries), vec![1, 3]);

        let after = timeline.page(None, Some(3), 1).unwrap();
        assert_eq!(seqs(&after.entries), vec![8]);
        assert!(after.has_more);

        let last = timeline.page(None, Some(8), 1).unwrap();
        assert_eq!(seqs(&last.entries), vec![9]);
        assert!(!last.has_more);
        assert!(timeline.page(Some(8), Some(3), 2).is_err());
    }

    #[test]
    fn stale_revision_returns_duplicate_without_mutating() {
        let mut timeline = SessionTimeline::new("s1", 0);
        let started = timeline.start(None, "text".into(), json!({
            "status": "streaming", "content": { "text": "" }
        }), 1).unwrap();
        let applied = timeline.delta(started.event_seq, 1, json!({
            "status": "streaming", "content": { "text": "A" }
        })).unwrap();
        assert!(matches!(applied, Mutation::Applied(_)));
        let stale = timeline.delta(started.event_seq, 1, json!({
            "status": "streaming", "content": { "text": "AB" }
        })).unwrap();
        assert!(matches!(stale, Mutation::DuplicateOrStale(_)));
        assert_eq!(timeline.snapshot(started.event_seq).unwrap().payload["content"]["text"], "A");
    }

    #[test]
    fn completed_is_final_and_unknown_event_is_rejected() {
        let mut timeline = SessionTimeline::new("s1", 0);
        assert!(timeline.delta(99, 1, json!({})).is_err());
        assert!(timeline.complete(99, 1, json!({})).is_err());
        let started = timeline.start(Some("t1".into()), "text".into(), json!({"v": 0}), 7).unwrap();
        let completed = match timeline.complete(started.event_seq, 2, json!({"v": 2})).unwrap() {
            Mutation::Applied(event) => event,
            other => panic!("expected applied completion, got {other:?}"),
        };
        assert_eq!(completed.phase, TimelinePhase::Completed);
        assert_eq!(completed.session_id, "s1");
        assert_eq!(completed.turn_id.as_deref(), Some("t1"));
        assert_eq!(completed.kind, "text");
        assert_eq!(completed.ts, 7);
        assert!(timeline.delta(started.event_seq, 3, json!({"v": 3})).is_err());
        assert!(matches!(
            timeline.complete(started.event_seq, 3, json!({"v": 3})).unwrap(),
            Mutation::DuplicateOrStale(_)
        ));
        assert_eq!(timeline.snapshot(started.event_seq).unwrap().payload["v"], 2);
    }

    #[test]
    fn restart_never_reuses_allocated_event_seq() {
        let tmp = tempfile::tempdir().unwrap();
        let ledger = Ledger::new(tmp.path());
        let mut timeline = SessionTimeline::load(&ledger, "D:\\p", "s1").unwrap();
        let started = timeline.start(Some("t1".into()), "text".into(), json!({
            "status": "streaming", "content": { "text": "" }
        }), 1).unwrap();
        assert_eq!(started.event_seq, 1);
        timeline.delta(started.event_seq, 1, json!({
            "status": "streaming", "content": { "text": "partial" }
        })).unwrap();
        timeline.complete(started.event_seq, 2, json!({
            "status": "completed", "content": { "text": "final" }
        })).unwrap();
        drop(timeline);

        let mut reloaded = SessionTimeline::load(&ledger, "D:\\p", "s1").unwrap();
        let snapshot = reloaded.snapshot(started.event_seq).unwrap();
        assert_eq!(snapshot.revision, 2);
        assert_eq!(snapshot.payload["content"]["text"], "final");
        let next = reloaded.start(None, "notice".into(), json!({}), 2).unwrap();
        assert!(next.event_seq > started.event_seq);
    }

    #[test]
    fn legacy_cutoff_prevents_new_ledger_rows_from_double_projection() {
        let tmp = tempfile::tempdir().unwrap();
        let ledger = Ledger::new(tmp.path());
        ledger.append_message("D:\\p", "s1", &MessageLine::User {
            ts: 1, text: "old".into(), turn_id: Some("t1".into()),
        });
        let first = SessionTimeline::load(&ledger, "D:\\p", "s1").unwrap();
        assert_eq!(first.page(None, None, 100).unwrap().entries.len(), 1);
        drop(first);

        ledger.append_message("D:\\p", "s1", &MessageLine::User {
            ts: 2, text: "written after cutoff".into(), turn_id: Some("t2".into()),
        });
        let mut reloaded = SessionTimeline::load(&ledger, "D:\\p", "s1").unwrap();
        let page = reloaded.page(None, None, 100).unwrap();
        assert_eq!(page.entries.len(), 1);
        assert_eq!(page.entries[0].payload["content"]["text"], "old");
        let started = reloaded.start(None, "notice".into(), json!({}), 3).unwrap();
        assert_eq!(started.event_seq, 2);
    }

    #[test]
    fn legacy_projection_is_deterministic_and_preserves_duplicate_text() {
        let messages = vec![
            (1, MessageLine::User { ts: 1, text: "question".into(), turn_id: Some("t1".into()) }),
            (2, MessageLine::Assistant { ts: 2, turn_id: "t1".into(), content: vec![
                ContentBlock::Text { text: "same".into() },
                ContentBlock::Thinking { thinking: "think".into() },
                ContentBlock::ToolUse { id: "tu1".into(), name: "read".into(), input: json!({"path": "a"}) },
            ] }),
            (3, MessageLine::ToolResult {
                ts: 3, tool_use_id: "tu1".into(), content: "ok".into(), images: vec![], is_error: false, outcome: None, error_class: None, retry_policy: None, effect: None, reconcile_required: None,
            }),
            (4, MessageLine::Assistant { ts: 4, turn_id: "t1".into(), content: vec![
                ContentBlock::Text { text: "same".into() },
            ] }),
            (5, MessageLine::User { ts: 5, text: "next".into(), turn_id: Some("t2".into()) }),
            (6, MessageLine::Assistant { ts: 6, turn_id: "t2".into(), content: vec![
                ContentBlock::Text { text: "answer".into() },
            ] }),
        ];
        let traces = vec![
            (1, json!({"op":"turnStart","turnId":"t1","ts":10})),
            (2, json!({"op":"usage","turnId":"t1","inputTokens":3,"outputTokens":2,"ts":20})),
            (3, json!({"op":"notice","turnId":"t1","noticeKind":"llmRetry","message":"retry","ts":30})),
            (4, json!({"op":"turnEnd","turnId":"t1","status":"completed","ts":40})),
            (5, json!({"op":"turnStart","turnId":"t2","ts":50})),
            (6, json!({"op":"usage","turnId":"t2","inputTokens":4,"outputTokens":1,"ts":60})),
            (7, json!({"op":"turnEnd","turnId":"t2","status":"completed","ts":70})),
        ];
        let events = project_legacy(&messages, &traces).unwrap();
        assert_eq!(events.iter().map(|e| e.event_seq).collect::<Vec<_>>(), (1..=12).collect::<Vec<_>>());
        assert_eq!(events.iter().map(|e| e.kind.as_str()).collect::<Vec<_>>(), vec![
            "user", "turn", "text", "thinking", "toolCall", "text", "usage", "notice",
            "user", "turn", "text", "usage",
        ]);
        assert_eq!(events[2].payload["content"]["text"], "same");
        assert_eq!(events[5].payload["content"]["text"], "same");
        assert_eq!(events[4].payload["status"], "completed");
        assert_eq!(events[4].payload["content"]["result"]["isOk"], true);
        assert_eq!(events[4].payload["content"]["result"]["summary"], "ok");
        assert_eq!(events[6].payload["content"]["inputTokens"], 3);
        assert_eq!(events[7].payload["content"]["noticeKind"], "llmRetry");
        assert_eq!(events[1].phase, TimelinePhase::Snapshot);
        assert_eq!(events[1].payload["status"], "completed");
    }

    #[test]
    fn legacy_tool_result_projects_outcome_metadata_into_result() {
        let messages = vec![
            (1, MessageLine::Assistant { ts: 1, turn_id: "t1".into(), content: vec![
                ContentBlock::ToolUse {
                    id: "tu1".into(), name: "write".into(), input: json!({"path":"a"}),
                },
            ] }),
            (2, MessageLine::ToolResult {
                ts: 2, tool_use_id: "tu1".into(), content: "unknown".into(), images: vec![],
                is_error: true, outcome: Some("outcomeUnknown".into()),
                error_class: Some("timeout".into()), retry_policy: Some(json!({
                    "mode": "reconcileRequired", "reason": "先只读对账", "retryAfterMs": 500,
                })),
                effect: Some("mutating".into()), reconcile_required: Some(true),
            }),
        ];
        let events = project_legacy(&messages, &[]).unwrap();
        let result = &events[0].payload["content"]["result"];
        assert_eq!(result["outcome"], "outcomeUnknown");
        assert_eq!(result["errorClass"], "timeout");
        assert_eq!(result["retryPolicy"]["mode"], "reconcileRequired");
        assert_eq!(result["retryPolicy"]["reason"], "先只读对账");
        assert_eq!(result["retryPolicy"]["retryAfterMs"], 500);
        assert_eq!(result["effect"], "mutating");
        assert_eq!(result["reconcileRequired"], true);
        assert_eq!(events[0].payload["content"]["toolUseId"], "tu1");
    }

    #[test]
    fn legacy_usage_collapses_to_last_per_turn() {
        // 批0 usage 锚点每次 LLM 调用落一行：同轮多行（agent 循环多段/瞬态重试）
        // 收敛为最后一条（终态上下文实耗）；不同轮各留一条；notice 不受影响
        let messages = vec![
            (1, MessageLine::User { ts: 1, text: "q1".into(), turn_id: Some("t1".into()) }),
            (2, MessageLine::Assistant { ts: 2, turn_id: "t1".into(), content: vec![
                ContentBlock::Text { text: "a1".into() },
            ] }),
            (3, MessageLine::User { ts: 3, text: "q2".into(), turn_id: Some("t2".into()) }),
            (4, MessageLine::Assistant { ts: 4, turn_id: "t2".into(), content: vec![
                ContentBlock::Text { text: "a2".into() },
            ] }),
        ];
        let traces = vec![
            (1, json!({"op":"turnStart","turnId":"t1","ts":10})),
            (2, json!({"op":"usage","turnId":"t1","inputTokens":11,"outputTokens":1,"ts":20})),
            (3, json!({"op":"usage","turnId":"t1","inputTokens":22,"outputTokens":2,"ts":30})),
            (4, json!({"op":"usage","turnId":"t1","inputTokens":33,"outputTokens":3,"ts":40})),
            (5, json!({"op":"notice","turnId":"t1","noticeKind":"llmRetry","message":"r","ts":45})),
            (6, json!({"op":"turnEnd","turnId":"t1","status":"completed","ts":50})),
            (7, json!({"op":"turnStart","turnId":"t2","ts":60})),
            (8, json!({"op":"usage","turnId":"t2","inputTokens":44,"outputTokens":4,"ts":70})),
            (9, json!({"op":"turnEnd","turnId":"t2","status":"completed","ts":80})),
        ];
        let events = project_legacy(&messages, &traces).unwrap();
        assert_eq!(events.iter().map(|e| e.kind.as_str()).collect::<Vec<_>>(), vec![
            "user", "turn", "text", "usage", "notice",
            "user", "turn", "text", "usage",
        ]);
        let usages: Vec<&TimelineEvent> = events.iter().filter(|e| e.kind == "usage").collect();
        assert_eq!(usages.len(), 2, "每轮各收敛为一条");
        assert_eq!(usages[0].payload["content"]["inputTokens"], 33, "t1 取最后一条");
        assert_eq!(usages[0].ts, 40);
        assert_eq!(usages[0].turn_id.as_deref(), Some("t1"));
        assert_eq!(usages[1].payload["content"]["inputTokens"], 44, "t2 独立保留");
        // notice 完整保留，不受 usage 收敛影响
        assert!(events.iter().any(|e| e.kind == "notice"
            && e.payload["content"]["noticeKind"] == "llmRetry"));
    }

    #[test]
    fn round1_journal_faults_roll_back_started_and_completed_before_retry() {
        for fault in [JournalFault::AfterRecord, JournalFault::Sync] {
            let tmp = tempfile::tempdir().unwrap();
            let ledger = Ledger::new(tmp.path());
            let mut timeline = SessionTimeline::load(&ledger, "D:\\p", "s1").unwrap();

            inject_journal_fault_for_test(fault);
            let err = timeline.start(None, "text".into(), json!({"v":"start"}), 1).unwrap_err();
            assert_eq!(err.code(), -32119);
            assert_eq!(timeline.page(None, None, 100).unwrap().snapshot_seq, 0);
            assert!(timeline.page(None, None, 100).unwrap().entries.is_empty());
            let started = timeline.start(None, "text".into(), json!({"v":"start"}), 1).unwrap();
            assert_eq!(started.event_seq, 1);
            timeline.delta(1, 1, json!({"v":"partial"})).unwrap();

            inject_journal_fault_for_test(fault);
            let err = timeline.complete(1, 2, json!({"v":"final"})).unwrap_err();
            assert_eq!(err.code(), -32119);
            let current = timeline.snapshot(1).unwrap();
            assert_eq!(current.revision, 1);
            assert_eq!(current.payload["v"], "partial");
            timeline.complete(1, 2, json!({"v":"final"})).unwrap();
            drop(timeline);

            let mut reloaded = SessionTimeline::load(&ledger, "D:\\p", "s1").unwrap();
            let snapshot = reloaded.snapshot(1).unwrap();
            assert_eq!(snapshot.revision, 2);
            assert_eq!(snapshot.payload["v"], "final");
            let journal = std::fs::read_to_string(ledger.timeline_file("D:\\p", "s1")).unwrap();
            assert_eq!(journal.lines().count(), 3, "cutoff + one Started + one Completed only");
            assert_eq!(reloaded.start(None, "notice".into(), json!({}), 2).unwrap().event_seq, 2);
        }
    }

    #[test]
    fn round1_legacy_read_failure_does_not_persist_empty_cutoff() {
        let tmp = tempfile::tempdir().unwrap();
        let ledger = Ledger::new(tmp.path());
        let message_path = ledger.message_file("D:\\p", "s1");
        std::fs::create_dir_all(&message_path).unwrap(); // read_to_string(file) → I/O error
        let err = SessionTimeline::load(&ledger, "D:\\p", "s1").unwrap_err();
        assert_eq!(err.code(), -32119);
        assert!(!ledger.timeline_file("D:\\p", "s1").exists(), "failed read must not persist cutoff");

        std::fs::remove_dir(&message_path).unwrap();
        let rows = [
            MessageLine::User { ts: 1, text: "first".into(), turn_id: None },
            MessageLine::User { ts: 2, text: "second".into(), turn_id: None },
        ];
        let content = rows.iter()
            .map(|row| serde_json::to_string(row).unwrap())
            .collect::<Vec<_>>()
            .join("\n") + "\n";
        std::fs::write(&message_path, content).unwrap();
        let timeline = SessionTimeline::load(&ledger, "D:\\p", "s1").unwrap();
        let page = timeline.page(None, None, 100).unwrap();
        assert_eq!(page.entries.len(), 2);
        assert_eq!(page.entries[0].payload["content"]["text"], "first");
        assert_eq!(page.entries[1].payload["content"]["text"], "second");
    }

    #[test]
    fn snapshots_do_not_expose_live_phase_and_validate_limits() {
        let mut timeline = SessionTimeline::new("s1", 0);
        let started = timeline.start(None, "text".into(), json!({}), 1).unwrap();
        assert_eq!(timeline.snapshot(started.event_seq).unwrap().phase, TimelinePhase::Snapshot);
        assert!(timeline.page(None, None, 0).is_err());
        assert!(timeline.page(None, None, 201).is_err());
    }

    #[test]
    fn user_prompts_returns_all_history_beyond_single_page() {
        let mut timeline = SessionTimeline::new("s1", 0);
        // 构造超过单页上限（200）的 260 条事件，其中包含 26 个 user 提问
        for turn in 1..=26u64 {
            let tid = Some(format!("t{turn}"));
            let u = timeline.start(tid.clone(), "user".into(), json!({
                "status": "completed", "content": { "text": format!("历史提问 #{turn}") }
            }), (turn * 1000) as i64).unwrap();
            timeline.complete(u.event_seq, 1, json!({
                "status": "completed", "content": { "text": format!("历史提问 #{turn}") }
            })).unwrap();
            for step in 0..9u64 {
                let ev = timeline.start(tid.clone(), "text".into(), json!({
                    "status": "completed", "content": { "text": format!("回复 {turn}-{step}") }
                }), (turn * 1000 + step) as i64).unwrap();
                timeline.complete(ev.event_seq, 1, ev.payload).unwrap();
            }
        }
        // 尾页只能拿到最近 100 条（最多 10 个提问），而 user_prompts 返回全部 26 个
        let tail = timeline.page(None, None, 100).unwrap();
        assert_eq!(tail.entries.len(), 100);
        assert!(tail.has_more);
        let prompts = timeline.user_prompts();
        assert_eq!(prompts.len(), 26);
        assert_eq!(prompts[0].text, "历史提问 #1");
        assert_eq!(prompts[0].event_seq, 1);
        assert_eq!(prompts[25].text, "历史提问 #26");
        assert_eq!(prompts[25].event_seq, 251);
    }

    #[test]
    fn search_covers_full_timeline_case_insensitively_and_legacy_completed_at() {
        let mut timeline = SessionTimeline::new("s1", 0);
        let u = timeline.start(Some("t1".into()), "user".into(), json!({
            "status": "completed", "content": { "text": "请检查 WebSocket 重连逻辑" }
        }), 1000).unwrap();
        let t = timeline.start(Some("t1".into()), "thinking".into(), json!({
            "status": "completed", "content": { "text": "分析 websocket 断连与 WEBSOCKET 心跳" }
        }), 1100).unwrap();
        let tool = timeline.start(Some("t1".into()), "toolCall".into(), json!({
            "status": "completed",
            "content": { "tool": "read", "args": { "path": "ws_client.ts" }, "result": { "summary": "WebSocket ok" } }
        }), 1200).unwrap();
        let _usage = timeline.start(Some("t1".into()), "usage".into(), json!({
            "status": "completed", "content": { "inputTokens": 10, "outputTokens": 5 }
        }), 1300).unwrap();

        let res = timeline.search("websocket", 10).unwrap();
        assert_eq!(res.total_matches, 3);
        assert_eq!(res.matches.len(), 3);
        assert_eq!(res.matches[0].event_seq, u.event_seq);
        assert_eq!(res.matches[0].kind, "user");
        assert_eq!(res.matches[0].match_count, 1);
        assert!(res.matches[0].snippet.contains("WebSocket"));
        assert_eq!(res.matches[1].event_seq, t.event_seq);
        assert_eq!(res.matches[1].kind, "thinking");
        assert_eq!(res.matches[1].match_count, 2);
        assert_eq!(res.matches[2].event_seq, tool.event_seq);
        assert_eq!(res.matches[2].kind, "toolCall");
        assert!(timeline.search("   ", 10).is_err());

        // legacy turnEnd 同步携带 completedAt
        let messages = vec![
            (1, MessageLine::User { ts: 10, text: "hi".into(), turn_id: Some("t1".into()) }),
        ];
        let traces = vec![
            (1, json!({"op":"turnStart","turnId":"t1","ts":1700000000000i64})),
            (2, json!({"op":"turnEnd","turnId":"t1","status":"completed","ts":1700000005500i64})),
        ];
        let legacy = project_legacy(&messages, &traces).unwrap();
        let turn_ev = legacy.iter().find(|e| e.kind == "turn").unwrap();
        assert_eq!(turn_ev.payload["completedAt"], 1700000005500i64);
    }
}
