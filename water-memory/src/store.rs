// ── 记忆存储（迁自 water-agent memory/mod.rs，行为平移）──
// 四类记忆 CRUD + 索引行召回；project 类落 <root>/.water/memory/
// （随项目走可提交）；其余落 data/water/memory/。数据目录自持（不依赖 #core-fs）。
// 写入端优化（2026-10-12）：save 同 type+title 去重覆写；MEMORY.md 索引退役。

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum MemoryType {
    User,
    Feedback,
    Project,
    Reference,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemoryEntry {
    pub id: String,
    pub memory_type: MemoryType,
    pub title: String,
    pub content: String,
    pub created_at: i64,
    /// 最近一次覆写时间（秒）；老格式条目缺该字段时回退 created_at
    pub updated_at: i64,
}

pub struct MemoryStore {
    data_dir: PathBuf,
    root_path: String,
}

impl MemoryStore {
    pub fn new(data_dir: &Path, root_path: &str) -> Self {
        Self {
            data_dir: data_dir.to_path_buf(),
            root_path: root_path.to_string(),
        }
    }

    /// 记忆目录：project 类 → <root>/.water/memory/；其他 → data/water/memory/。
    /// 无目录会话（root 空）的 project 域不存在 → None——读写双侧守卫，防
    /// `Path::new("").join(...)` 相对路径误扫/误写进程 CWD（skills catalog 同款纪律）
    fn dir_for(&self, t: MemoryType) -> Option<PathBuf> {
        match t {
            MemoryType::Project if !self.root_path.is_empty() => {
                Some(Path::new(&self.root_path).join(".water").join("memory"))
            }
            MemoryType::Project => None,
            _ => Some(self.data_dir.join("memory")),
        }
    }

    pub fn memory_file(&self, id: &str) -> PathBuf {
        // 先查 project 目录（无目录会话无 project 域，直接落用户目录），再查用户目录
        if let Some(p) = self.dir_for(MemoryType::Project) {
            let p = p.join(format!("{id}.md"));
            if p.exists() {
                return p;
            }
        }
        self.data_dir.join("memory").join(format!("{id}.md"))
    }

    /// 保存：单文件 markdown（frontmatter + 正文）。同 type+title 去重——
    /// 命中（取 created_at 最新一条）则复用 id 覆写（updated=true），否则新建（updated=false）
    pub fn save(
        &self,
        memory_type: MemoryType,
        title: &str,
        content: &str,
    ) -> Result<(MemoryEntry, bool), String> {
        // 无目录会话写 project 类：无项目域可落，显式报错（不静默改投用户级——
        // 项目记忆错域比失败更糟；用户级三类不受影响）
        if matches!(memory_type, MemoryType::Project) && self.dir_for(MemoryType::Project).is_none()
        {
            return Err(
                "会话未绑定项目目录，project 类记忆不可写（user/feedback/reference 类不受影响）"
                    .into(),
            );
        }
        let title = title.trim();
        let now = chrono::Utc::now().timestamp();
        if let Some(old) = self.find_duplicate(memory_type, title) {
            // 多条历史重复只更新最新一条，其余原样保留
            let entry = MemoryEntry {
                id: old.id,
                memory_type,
                title: title.to_string(),
                content: content.to_string(),
                created_at: old.created_at,
                updated_at: now,
            };
            self.write_entry(&entry)?;
            Ok((entry, true))
        } else {
            let entry = MemoryEntry {
                id: uuid::Uuid::new_v4().to_string(),
                memory_type,
                title: title.to_string(),
                content: content.to_string(),
                created_at: now,
                updated_at: now,
            };
            self.write_entry(&entry)?;
            Ok((entry, false))
        }
    }

    /// 同目录内按 (type, title) 查重，返回 created_at 最新的一条
    fn find_duplicate(&self, memory_type: MemoryType, title: &str) -> Option<MemoryEntry> {
        let dir = self.dir_for(memory_type)?;
        let mut best: Option<MemoryEntry> = None;
        if let Ok(rd) = std::fs::read_dir(&dir) {
            for e in rd.flatten() {
                let path = e.path();
                if !is_memory_md(&path) {
                    continue;
                }
                if let Some(entry) = parse_memory_file(&path) {
                    if entry.memory_type == memory_type
                        && entry.title.trim() == title
                        && best
                            .as_ref()
                            .map(|b| entry.created_at > b.created_at)
                            .unwrap_or(true)
                    {
                        best = Some(entry);
                    }
                }
            }
        }
        best
    }

    /// 按 id 在双目录定位读取（不存在返回 None）
    pub fn get(&self, id: &str) -> Option<MemoryEntry> {
        parse_memory_file(&self.memory_file(id))
    }

    /// 落盘单条（save 去重覆写与 memory/update 共用）
    pub fn write_entry(&self, entry: &MemoryEntry) -> Result<(), String> {
        let dir = self
            .dir_for(entry.memory_type)
            .ok_or_else(|| "会话未绑定项目目录，project 类记忆不可写".to_string())?;
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        let md = format!(
            "---\nid: {}\ntype: {}\ntitle: {}\ncreatedAt: {}\nupdatedAt: {}\n---\n\n{}\n",
            entry.id,
            type_str(entry.memory_type),
            entry.title,
            entry.created_at,
            entry.updated_at,
            entry.content
        );
        std::fs::write(dir.join(format!("{}.md", entry.id)), md).map_err(|e| e.to_string())
    }

    /// 全量列出（两目录扫描 frontmatter；跳过退役前遗留的 MEMORY.md；
    /// 无目录会话无 project 域——该目录跳过）
    pub fn list_all(&self) -> Vec<MemoryEntry> {
        let mut out = Vec::new();
        for dir in [
            self.dir_for(MemoryType::User),
            self.dir_for(MemoryType::Project),
        ]
        .into_iter()
        .flatten()
        {
            if let Ok(rd) = std::fs::read_dir(&dir) {
                for e in rd.flatten() {
                    let path = e.path();
                    if is_memory_md(&path) {
                        if let Some(entry) = parse_memory_file(&path) {
                            out.push(entry);
                        }
                    }
                }
            }
        }
        out.sort_by_key(|m| m.created_at);
        out
    }

    pub fn delete(&self, id: &str) -> bool {
        let f = self.memory_file(id);
        std::fs::remove_file(&f).is_ok()
    }

    /// 批1（未公开的设计文档 §1.5）：索引行导出——双 store 合并、新者在前、cap 200 行 / ≈1.5K token。
    /// 行格式 `- [title]（type，路径）`：project 类为工作区相对路径（read 天然可达），
    /// 其余为绝对路径（read 绝对路径透传——正文自取的可达性依据）。溢出保新 + 尾注指向 memory/list。
    pub fn index_lines(&self) -> Vec<String> {
        const MAX_LINES: usize = 200;
        const MAX_CHARS: usize = 4_500; // ≈1.5K token（保守 chars/3 口径）
        let mut entries = self.list_all();
        entries.sort_by(|a, b| b.created_at.cmp(&a.created_at)); // 新者在前（保新溢出）
        let mut lines: Vec<String> = Vec::new();
        let mut used = 0usize;
        let mut truncated = 0usize;
        for e in &entries {
            let line = format!(
                "- [{}]（{}，{}）",
                e.title,
                type_str(e.memory_type),
                self.line_path(e)
            );
            let n = line.chars().count();
            if lines.len() >= MAX_LINES || used + n > MAX_CHARS {
                truncated += 1;
                continue;
            }
            used += n;
            lines.push(line);
        }
        if truncated > 0 {
            lines.push(format!("[已截断 {truncated} 条，全量见 memory/list]"));
        }
        lines
    }

    /// 索引行内的正文路径：project → 工作区相对；其余 → 用户级绝对（正斜杠显示）
    fn line_path(&self, e: &MemoryEntry) -> String {
        match e.memory_type {
            MemoryType::Project => format!(".water/memory/{}.md", e.id),
            _ => self
                .data_dir
                .join("memory")
                .join(format!("{}.md", e.id))
                .to_string_lossy()
                .replace('\\', "/"),
        }
    }
}

fn type_str(t: MemoryType) -> String {
    serde_json::to_value(t)
        .unwrap()
        .as_str()
        .unwrap()
        .to_string()
}

/// 记忆条目 md 判定（排除退役前遗留的 MEMORY.md 索引文件）
fn is_memory_md(path: &Path) -> bool {
    path.extension().map(|x| x == "md").unwrap_or(false)
        && path.file_name().map(|n| n != "MEMORY.md").unwrap_or(false)
}

fn parse_memory_file(path: &Path) -> Option<MemoryEntry> {
    let content = std::fs::read_to_string(path).ok()?;
    // frontmatter 的结束符必须是独立行 ---；标题中的 a---b 和正文里的 --- 不参与切分。
    // 逐行记录字节偏移以原样保留正文，并同时兼容 LF / CRLF。
    let mut lines = content.split_inclusive('\n');
    let opening = lines.next()?;
    let opening_marker = opening.strip_prefix('\u{feff}').unwrap_or(opening);
    if opening_marker.trim_end_matches(|c| c == '\r' || c == '\n') != "---" {
        return None;
    }
    let fm_start = opening.len();
    let mut offset = fm_start;
    let (fm, body) = loop {
        let line = lines.next()?;
        if line.trim_end_matches(|c| c == '\r' || c == '\n') == "---" {
            break (&content[fm_start..offset], &content[offset + line.len()..]);
        }
        offset += line.len();
    };
    let mut id = String::new();
    let mut memory_type = MemoryType::User;
    let mut title = String::new();
    let mut created_at = 0i64;
    let mut updated_at: Option<i64> = None;
    for line in fm.lines() {
        let line = line.trim();
        if let Some(v) = line.strip_prefix("id:") {
            id = v.trim().to_string();
        }
        if let Some(v) = line.strip_prefix("type:") {
            memory_type = serde_json::from_value(serde_json::Value::String(v.trim().to_string()))
                .unwrap_or(MemoryType::User);
        }
        if let Some(v) = line.strip_prefix("title:") {
            title = v.trim().to_string();
        }
        if let Some(v) = line.strip_prefix("createdAt:") {
            created_at = v.trim().parse().unwrap_or(0);
        }
        if let Some(v) = line.strip_prefix("updatedAt:") {
            updated_at = v.trim().parse().ok();
        }
    }
    if id.is_empty() {
        return None;
    }
    // 老格式条目无 updatedAt：回退 created_at
    Some(MemoryEntry {
        id,
        memory_type,
        title,
        content: body.trim().to_string(),
        created_at,
        updated_at: updated_at.unwrap_or(created_at),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn save_and_list_user_memory() {
        let tmp = tempfile::tempdir().unwrap();
        let store = MemoryStore::new(tmp.path(), "D:\\proj");
        let (m, updated) = store
            .save(
                MemoryType::User,
                "偏好简洁回复",
                "用户要求回答保持简洁，不超过三句话。",
            )
            .unwrap();
        assert!(!updated);
        assert!(store.memory_file(&m.id).exists());
        let all = store.list_all();
        assert!(all.iter().any(|x| x.title == "偏好简洁回复"));
        // 索引行（批1：title+type+路径，正文不进索引——read 自取）
        let lines = store.index_lines();
        assert!(lines.iter().any(|l| l.contains("[偏好简洁回复]")
            && l.contains("（user，")
            && l.ends_with(&format!("{}.md）", m.id))));
        assert!(
            !lines.iter().any(|l| l.contains("用户要求回答保持简洁")),
            "索引只含元数据，不夹带正文：{lines:?}"
        );
        // MEMORY.md 已退役（2026-10-12）：save 不再产生索引文件
        assert!(!tmp.path().join("memory").join("MEMORY.md").exists());
    }

    #[test]
    fn index_lines_cap_and_fresh_first() {
        let tmp = tempfile::tempdir().unwrap();
        let store = MemoryStore::new(tmp.path(), "D:\\proj");
        // 直接落盘构造不同 createdAt（save 的秒级时间戳在同秒内并列，无法验证排序）
        let dir = tmp.path().join("memory");
        std::fs::create_dir_all(&dir).unwrap();
        for (id, ts) in [("id1", 100), ("id2", 300), ("id3", 200)] {
            std::fs::write(
                dir.join(format!("{id}.md")),
                format!(
                    "---\nid: {id}\ntype: feedback\ntitle: 记忆{id}\ncreatedAt: {ts}\n---\n\n内容"
                ),
            )
            .unwrap();
        }
        let lines = store.index_lines();
        assert_eq!(lines.len(), 3);
        assert!(
            lines[0].contains("[记忆id2]"),
            "新者在前（createdAt desc）：{}",
            lines[0]
        );
        // 字符预算溢出 → 截断尾注
        let tmp2 = tempfile::tempdir().unwrap();
        let store2 = MemoryStore::new(tmp2.path(), "D:\\proj");
        store2
            .save(MemoryType::User, &"长".repeat(5_000), "内容")
            .unwrap();
        let long_body = "正文标记\n".repeat(300).trim_end().to_string();
        store2.save(MemoryType::User, "短标题", &long_body).unwrap();
        let lines2 = store2.index_lines();
        assert!(lines2.iter().any(|l| l.contains("已截断")), "{lines2:?}");
        assert!(
            !lines2.iter().any(|l| l.contains("正文标记")),
            "索引不包含正文：{lines2:?}"
        );
        let saved = store2
            .list_all()
            .into_iter()
            .find(|e| e.title == "短标题")
            .unwrap();
        assert_eq!(saved.content, long_body, "索引溢出不影响正文保存");
    }

    #[test]
    fn project_memory_lives_in_workspace() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("ws");
        std::fs::create_dir_all(&root).unwrap();
        let store = MemoryStore::new(&tmp.path().join("data"), root.to_str().unwrap());
        store
            .save(MemoryType::Project, "项目惯例", "提交前跑 cargo test")
            .unwrap();
        assert!(root.join(".water").join("memory").exists());
        let all = store.list_all();
        assert!(all
            .iter()
            .any(|x| x.title == "项目惯例" && x.memory_type == MemoryType::Project));
    }

    /// 工作会话模式守卫：无目录会话（root 空）project 类无域可落——写侧显式报错、
    /// 读侧跳过 project 目录（不相对进程 CWD 误扫）、用户级三类照常
    #[test]
    fn workspace_free_session_guards_project_domain() {
        let tmp = tempfile::tempdir().unwrap();
        let store = MemoryStore::new(&tmp.path().join("data"), "");
        // 写 project 类 → 显式报错（不静默改投用户级）
        let err = store
            .save(MemoryType::Project, "项目记忆", "内容")
            .unwrap_err();
        assert!(err.contains("未绑定项目目录"), "{err}");
        // 用户级照常
        let (m, _) = store.save(MemoryType::User, "全局记忆", "内容").unwrap();
        assert!(store.memory_file(&m.id).exists());
        // 读侧：list_all/index_lines 不相对 CWD 扫 .water
        let all = store.list_all();
        assert!(all.iter().all(|x| x.memory_type != MemoryType::Project));
        assert!(!store.index_lines().iter().any(|l| l.contains("project")));
    }

    #[test]
    fn delete_removes_entry() {
        let tmp = tempfile::tempdir().unwrap();
        let store = MemoryStore::new(tmp.path(), "D:\\proj");
        let (m, _) = store
            .save(MemoryType::Reference, "链接", "https://example.com")
            .unwrap();
        assert!(store.delete(&m.id));
        assert!(!store.memory_file(&m.id).exists());
        assert!(!store.delete(&m.id));
    }

    // ── 写入端优化（2026-10-12）──

    #[test]
    fn save_dedup_overwrites_same_type_title() {
        let tmp = tempfile::tempdir().unwrap();
        let store = MemoryStore::new(tmp.path(), "D:\\proj");
        let (m1, u1) = store
            .save(MemoryType::User, "偏好", "用户偏好简洁回复，不要长篇大论。")
            .unwrap();
        let (m2, u2) = store
            .save(MemoryType::User, "偏好", "用户偏好详细解释，附带示例。")
            .unwrap();
        assert!(!u1, "首次写入是新建");
        assert!(u2, "同 type+title 二次写入是覆写");
        assert_eq!(m1.id, m2.id, "复用命中条目的 id");
        let all = store.list_all();
        assert_eq!(all.len(), 1, "不新增条目");
        assert_eq!(all[0].content, "用户偏好详细解释，附带示例。");
        assert_eq!(all[0].created_at, m1.created_at, "覆写保留 createdAt");
        assert!(all[0].updated_at >= all[0].created_at, "updatedAt 刷新");
    }

    #[test]
    fn same_title_different_type_not_duplicate() {
        let tmp = tempfile::tempdir().unwrap();
        let store = MemoryStore::new(tmp.path(), "D:\\proj");
        let (m1, u1) = store
            .save(MemoryType::User, "同题", "用户级的记忆内容，足够十条字。")
            .unwrap();
        let (m2, u2) = store
            .save(
                MemoryType::Feedback,
                "同题",
                "反馈类的记忆内容，足够十条字。",
            )
            .unwrap();
        assert!(!u1 && !u2);
        assert_ne!(m1.id, m2.id);
        assert_eq!(store.list_all().len(), 2);
    }

    #[test]
    fn dedup_updates_latest_among_duplicates() {
        let tmp = tempfile::tempdir().unwrap();
        let store = MemoryStore::new(tmp.path(), "D:\\proj");
        // 手工构造两条历史重复（不同 createdAt，旧实现遗留形态）
        let dir = tmp.path().join("memory");
        std::fs::create_dir_all(&dir).unwrap();
        for (id, ts) in [("old-id", 100), ("new-id", 300)] {
            std::fs::write(
                dir.join(format!("{id}.md")),
                format!(
                    "---\nid: {id}\ntype: user\ntitle: 重复题\ncreatedAt: {ts}\n---\n\n历史内容"
                ),
            )
            .unwrap();
        }
        let (m, updated) = store
            .save(MemoryType::User, "重复题", "覆写后的新内容，足够长。")
            .unwrap();
        assert!(updated);
        assert_eq!(m.id, "new-id", "多条历史重复命中只更新 created_at 最新一条");
        assert!(dir.join("old-id.md").exists(), "其余历史重复保留");
        assert_eq!(store.list_all().len(), 2);
    }

    #[test]
    fn frontmatter_end_requires_standalone_line() {
        let tmp = tempfile::tempdir().unwrap();
        let store = MemoryStore::new(tmp.path(), "D:\\proj");
        let body = "第一段 a---b\n---\n第二段\n---not-a-delimiter\n结尾---";
        let (m, updated) = store.save(MemoryType::User, "a---b", body).unwrap();
        assert!(!updated);
        let loaded = store.get(&m.id).unwrap();
        assert_eq!(loaded.title, "a---b", "标题内部的 --- 不是结束符");
        assert_eq!(loaded.content, body, "正文中的独立 --- 原样保留");

        // 修复后的解析也能参与同题 upsert，不会因 a---b 被误解析而重复新建。
        let (m2, updated) = store
            .save(MemoryType::User, "a---b", "更新后的正文")
            .unwrap();
        assert!(updated);
        assert_eq!(m2.id, m.id);
    }

    #[test]
    fn legacy_entry_without_updated_at() {
        let tmp = tempfile::tempdir().unwrap();
        let store = MemoryStore::new(tmp.path(), "D:\\proj");
        let dir = tmp.path().join("memory");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("legacy.md"),
            "\u{feff}---\r\nid: legacy\r\ntype: user\r\ntitle: 老格式\r\ncreatedAt: 123\r\n---\r\n\r\n老正文",
        )
        .unwrap();
        let all = store.list_all();
        assert_eq!(all.len(), 1);
        assert_eq!(
            all[0].updated_at, all[0].created_at,
            "缺 updatedAt 时回退 createdAt"
        );
        assert_eq!(all[0].created_at, 123);
        assert_eq!(all[0].content, "老正文", "CRLF 老格式正文可读取");
    }
}
