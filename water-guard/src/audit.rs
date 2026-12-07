// ── 审计轨：凡执行必留痕（append-only）──

use std::path::{Path, PathBuf};

use crate::model::AuditEntry;

pub struct Auditor {
    data_dir: PathBuf,
}

impl Auditor {
    pub fn new(data_dir: &Path) -> Self {
        Self { data_dir: data_dir.to_path_buf() }
    }

    pub fn record(&self, entry: &AuditEntry) {
        if let Ok(mut s) = serde_json::to_string(entry) {
            s.push('\n');
            use std::io::Write;
            let path = self.data_dir.join("audit.jsonl");
            match std::fs::OpenOptions::new().create(true).append(true).open(path) {
                Ok(mut f) => { let _ = f.write_all(s.as_bytes()); }
                Err(e) => tracing::warn!("audit append failed: {}", e),
            }
        }
    }
}

/// 大参数截断摘要（500 字符 + …）
pub fn args_digest(args: &serde_json::Value) -> String {
    let s = args.to_string();
    const MAX: usize = 500;
    if s.len() > MAX {
        let mut end = MAX;
        while !s.is_char_boundary(end) { end -= 1; }
        format!("{}…", &s[..end])
    } else {
        s
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::*;

    #[test]
    fn audit_append_and_read() {
        let tmp = tempfile::tempdir().unwrap();
        let auditor = Auditor::new(tmp.path());
        auditor.record(&AuditEntry {
            ts: 1, session_id: "s1".into(), root_path: "D:\\proj".into(),
            tool: "write".into(), args_digest: "{\"path\":\"a.rs\"}".into(),
            risk: Risk::B, posture: Posture::Agent, decision: Decision::Prompt,
            matched_rules: vec!["分级×姿态".into()], approval_id: Some("aid1".into()),
            by: None, duration_ms: 3,
        });
        let content = std::fs::read_to_string(tmp.path().join("audit.jsonl")).unwrap();
        let v: serde_json::Value = serde_json::from_str(content.lines().next().unwrap()).unwrap();
        assert_eq!(v["decision"], "prompt");
        assert_eq!(v["approvalId"], "aid1");
        assert_eq!(v["matchedRules"][0], "分级×姿态");
    }

    #[test]
    fn args_digest_truncation() {
        let big = serde_json::json!({"content": "x".repeat(1000)});
        let d = args_digest(&big);
        assert!(d.len() <= 520); // 500 + 截断标记
        assert!(d.ends_with("…"));
    }
}
