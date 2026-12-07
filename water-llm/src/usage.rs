// ── 用量记账：内存累计 + 周期落盘 usage-YYYYMMDD.jsonl ──

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::model::ChatKind;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageRecord {
    pub ts: i64,
    pub caller: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_ref: Option<String>,
    pub kind: String, // "main" | "compact" | "title" | "risk"
    pub model: String,
    pub input_tokens: u64,
    pub output_tokens: u64,
    /// 批0（未公开的设计文档 §3a）：缓存命中观测——0 时不落字段（旧 jsonl 行保持兼容）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_creation_tokens: Option<u64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct UsageRow {
    pub key: String,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub calls: u64,
    pub cache_read_tokens: u64,
    pub cache_creation_tokens: u64,
}

#[derive(Clone)]
pub struct UsageLedger {
    dir: Arc<PathBuf>,
    pending: Arc<Mutex<Vec<UsageRecord>>>,
}

impl UsageLedger {
    pub fn new(data_dir: &Path) -> Self {
        let dir = data_dir.join("usage");
        let _ = std::fs::create_dir_all(&dir);
        Self { dir: Arc::new(dir), pending: Arc::new(Mutex::new(Vec::new())) }
    }

    pub fn record(&self, caller: &str, session_ref: Option<&str>, kind: ChatKind, model: &str,
                  input: u64, output: u64, cache_read: u64, cache_creation: u64) {
        let kind_str = match kind {
            ChatKind::Main => "main", ChatKind::Compact => "compact",
            ChatKind::Title => "title", ChatKind::Risk => "risk",
        };
        let rec = UsageRecord {
            ts: chrono::Utc::now().timestamp(),
            caller: caller.into(),
            session_ref: session_ref.map(String::from),
            kind: kind_str.into(),
            model: model.into(),
            input_tokens: input,
            output_tokens: output,
            cache_read_tokens: (cache_read > 0).then_some(cache_read),
            cache_creation_tokens: (cache_creation > 0).then_some(cache_creation),
        };
        let mut pending = self.pending.lock().unwrap();
        pending.push(rec);
        if pending.len() >= 100 {
            drop(pending);
            self.flush_now();
        }
    }

    fn today_file(&self) -> PathBuf {
        self.dir.join(format!("usage-{}.jsonl", chrono::Local::now().format("%Y%m%d")))
    }

    pub fn flush_now(&self) {
        let mut pending = self.pending.lock().unwrap();
        if pending.is_empty() { return; }
        let mut lines = String::new();
        for rec in pending.iter() {
            if let Ok(line) = serde_json::to_string(rec) {
                lines.push_str(&line);
                lines.push('\n');
            }
        }
        pending.clear();
        use std::io::Write;
        match std::fs::OpenOptions::new().create(true).append(true).open(self.today_file()) {
            Ok(mut f) => { let _ = f.write_all(lines.as_bytes()); }
            Err(e) => tracing::warn!("usage flush failed: {}", e),
        }
    }

    /// groupBy: "model" | "caller" | "session"；since 为 unix ts 秒
    pub fn query(&self, group_by: &str, since: Option<i64>) -> Vec<UsageRow> {
        let mut records = self.load_all();
        records.extend(self.pending.lock().unwrap().iter().cloned());
        if let Some(since) = since {
            records.retain(|r| r.ts >= since);
        }
        let mut agg: std::collections::HashMap<String, UsageRow> = std::collections::HashMap::new();
        for r in records {
            let key = match group_by {
                "caller" => r.caller.clone(),
                "session" => r.session_ref.clone().unwrap_or_else(|| "(none)".into()),
                _ => r.model.clone(),
            };
            let row = agg.entry(key.clone()).or_insert(UsageRow {
                key, input_tokens: 0, output_tokens: 0, calls: 0, cache_read_tokens: 0, cache_creation_tokens: 0,
            });
            row.input_tokens += r.input_tokens;
            row.output_tokens += r.output_tokens;
            row.calls += 1;
            // 缓存命中观测：旧 jsonl 行无该字段（Option），聚合按 0 计
            row.cache_read_tokens += r.cache_read_tokens.unwrap_or(0);
            row.cache_creation_tokens += r.cache_creation_tokens.unwrap_or(0);
        }
        let mut rows: Vec<_> = agg.into_values().collect();
        rows.sort_by(|a, b| b.input_tokens.cmp(&a.input_tokens));
        rows
    }

    fn load_all(&self) -> Vec<UsageRecord> {
        let mut out = Vec::new();
        let Ok(entries) = std::fs::read_dir(self.dir.as_ref()) else { return out };
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            if !name.starts_with("usage-") || !name.ends_with(".jsonl") { continue; }
            if let Ok(content) = std::fs::read_to_string(entry.path()) {
                for line in content.lines() {
                    if let Ok(rec) = serde_json::from_str::<UsageRecord>(line) {
                        out.push(rec);
                    }
                }
            }
        }
        out
    }
}

pub fn spawn_flush_task(ledger: UsageLedger) {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
        loop {
            interval.tick().await;
            ledger.flush_now();
        }
    });
}

impl UsageRow {
    pub fn to_json(&self) -> Value {
        json!({
            "key": self.key,
            "inputTokens": self.input_tokens,
            "outputTokens": self.output_tokens,
            "calls": self.calls,
            // 缓存命中观测字段恒带出（含 0）：观测面字段稳定存在
            "cacheReadTokens": self.cache_read_tokens,
            "cacheCreationTokens": self.cache_creation_tokens,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::ChatKind;

    #[test]
    fn record_groupby_and_flush() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = UsageLedger::new(dir.path());
        ledger.record("#water-agent", Some("s1"), ChatKind::Main, "anthropic/claude-sonnet-4.5", 100, 50, 100, 40);
        ledger.record("#water-agent", Some("s1"), ChatKind::Compact, "deepseek/deepseek-chat", 200, 80, 0, 0);
        ledger.record("#water-agent", None, ChatKind::Main, "anthropic/claude-sonnet-4.5", 10, 5, 30, 10);

        let by_model = ledger.query("model", None);
        let claude = by_model.iter().find(|r| r.key == "anthropic/claude-sonnet-4.5").unwrap();
        assert_eq!(claude.input_tokens, 110);
        assert_eq!(claude.calls, 2);
        // 缓存聚合：同模型两条累加；无缓存的 deepseek 行恒为 0（观测面字段稳定存在）
        assert_eq!(claude.cache_read_tokens, 130);
        assert_eq!(claude.cache_creation_tokens, 50);
        let deepseek = by_model.iter().find(|r| r.key == "deepseek/deepseek-chat").unwrap();
        assert_eq!((deepseek.cache_read_tokens, deepseek.cache_creation_tokens), (0, 0));
        assert_eq!(deepseek.to_json()["cacheReadTokens"], 0);
        assert_eq!(claude.to_json()["cacheReadTokens"], 130);
        assert_eq!(claude.to_json()["cacheCreationTokens"], 50);

        let by_caller = ledger.query("caller", None);
        assert_eq!(by_caller.len(), 1);
        assert_eq!(by_caller[0].output_tokens, 135);
        assert_eq!(by_caller[0].cache_read_tokens, 130);

        // 落盘后可重载（新 ledger 实例查询磁盘）；0 值不落字段、重载聚合仍补 0
        ledger.flush_now();
        let ledger2 = UsageLedger::new(dir.path());
        let rows = ledger2.query("model", None);
        let deepseek2 = rows.iter().find(|r| r.key == "deepseek/deepseek-chat").unwrap();
        assert_eq!((deepseek2.cache_read_tokens, deepseek2.cache_creation_tokens), (0, 0));
    }
}
