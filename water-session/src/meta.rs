// ── 全局会话索引（data/water/meta/sessions.json）──
// 迁自 #water-agent storage/meta.rs；SessionMeta 新字段带缺省，存量文件兼容读出。

use std::path::{Path, PathBuf};
use std::sync::RwLock;

use crate::protocol::SessionMeta;

pub struct MetaStore {
    file: PathBuf,
    sessions: RwLock<Vec<SessionMeta>>,
}

impl MetaStore {
    pub fn new(data_dir: &Path) -> Self {
        let file = data_dir.join("meta").join("sessions.json");
        let sessions: Vec<SessionMeta> = std::fs::read_to_string(&file).ok()
            .and_then(|s| serde_json::from_str::<MetaFile>(&s).ok())
            .map(|f| f.sessions)
            .unwrap_or_default();
        Self { file, sessions: RwLock::new(sessions) }
    }

    fn save(&self) {
        let sessions = self.sessions.read().unwrap().clone();
        if let Some(parent) = self.file.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let tmp = self.file.with_extension("tmp");
        if let Ok(s) = serde_json::to_string_pretty(&MetaFile { sessions }) {
            if std::fs::write(&tmp, s).is_ok() {
                let _ = std::fs::rename(&tmp, &self.file);
            }
        }
    }

    pub fn upsert(&self, meta: SessionMeta) {
        let mut sessions = self.sessions.write().unwrap();
        match sessions.iter_mut().find(|s| s.session_id == meta.session_id) {
            Some(s) => *s = meta,
            None => sessions.push(meta),
        }
        drop(sessions);
        self.save();
    }

    pub fn get(&self, session_id: &str) -> Option<SessionMeta> {
        self.sessions.read().unwrap().iter()
            .find(|s| s.session_id == session_id).cloned()
    }

    /// 硬删（2026-11-18 用户裁决）：meta 记录随会话文件一并移除——
    /// 删除是用户行为，不为审计保留（原软删 state="deleted" 语义退役；
    /// list 的 "deleted" 过滤保留作存量文件兼容）
    pub fn remove(&self, session_id: &str) -> bool {
        let mut sessions = self.sessions.write().unwrap();
        let before = sessions.len();
        sessions.retain(|s| s.session_id != session_id);
        let removed = before != sessions.len();
        drop(sessions);
        if removed {
            self.save();
        }
        removed
    }

    pub fn list(&self, root_path: Option<&str>) -> Vec<SessionMeta> {
        self.sessions.read().unwrap().iter()
            .filter(|s| root_path.map_or(true, |r| s.root_path == r))
            .filter(|s| s.state != "deleted")
            .cloned()
            .collect()
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct MetaFile {
    sessions: Vec<SessionMeta>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::*;

    #[test]
    fn upsert_list_remove() {
        let tmp = tempfile::tempdir().unwrap();
        let meta = MetaStore::new(tmp.path());
        let m = SessionMeta {
            session_id: "s1".into(), root_path: "D:\\proj".into(), additional_roots: Vec::new(),
            title: "t".into(),
            posture: Posture::Agent, model: "mock/m".into(),
            agent_target: "#water-agent".into(), approval_mode: None,
            created_at: 1, last_active_at: 1, state: "active".into(),
            is_subagent: false, parent_id: None, capability_pin: None,
            forked_from_turn_seq: None, forked_from_turn_id: None,
        };
        meta.upsert(m.clone());
        assert_eq!(meta.list(Some("D:\\proj")).len(), 1);
        assert_eq!(meta.get("s1").unwrap().title, "t");
        // 持久化重载
        let meta2 = MetaStore::new(tmp.path());
        assert_eq!(meta2.list(None).len(), 1);
        // 更新 lastActiveAt
        let mut m2 = m.clone();
        m2.last_active_at = 99;
        meta.upsert(m2);
        assert_eq!(meta.get("s1").unwrap().last_active_at, 99);
        // 过滤
        assert!(meta.list(Some("D:\\other")).is_empty());
    }

    #[test]
    fn legacy_meta_file_without_new_fields_loads() {
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("meta").join("sessions.json");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, serde_json::json!({
            "sessions": [{
                "sessionId": "old1", "rootPath": "D:\\p", "title": "旧会话",
                "posture": "agent", "model": "anthropic/claude-sonnet-4.5",
                "createdAt": 1, "lastActiveAt": 2, "state": "active",
                "isSubagent": false
            }]
        }).to_string()).unwrap();
        let meta = MetaStore::new(tmp.path());
        let m = meta.get("old1").unwrap();
        assert_eq!(m.agent_target, "#water-agent"); // 旧会话缺省 agentTarget
        assert!(m.approval_mode.is_none());
    }
}
