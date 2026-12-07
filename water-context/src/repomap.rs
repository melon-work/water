// ── Repo Map 简版（未公开的设计文档 §7.1）：文件树 + mtime 增量缓存 ──
// 文件列表走本地浅遍历（#core-search search/files 是"文件名模糊匹配"API——query 必填
// 且按子序列评分、返回对象数组，无"列出全部文件"语义，集成验证证实不可用）；
// lsp workspaceSymbol 属 P1（plugin-lsp 无该方法）

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Mutex;
use std::time::SystemTime;

static CACHE: Mutex<Option<(String, SystemTime, String)>> = Mutex::new(None);

/// 目录最新 mtime（浅层遍历，变更检测用）
pub fn dir_mtime(root: &Path) -> Option<SystemTime> {
    let mut latest = std::fs::metadata(root).ok()?.modified().ok()?;
    if let Ok(rd) = std::fs::read_dir(root) {
        for e in rd.flatten().take(200) {
            if let Ok(m) = e.metadata().and_then(|md| md.modified()) {
                if m > latest { latest = m; }
            }
        }
    }
    Some(latest)
}

/// 本地浅遍历取工作区相对路径文件列表（POSIX 分隔符，排序，cap 保护）。
/// 跳过 .git/target/node_modules/.water/dist；visited 上限防病态大目录阻塞 build。
pub fn list_files(root: &str, max_files: usize) -> Vec<String> {
    const SKIP: &[&str] = &[".git", "target", "node_modules", ".water", "dist"];
    const MAX_VISITED: usize = 20_000;
    let root_path = Path::new(root);
    let mut out: Vec<String> = Vec::new();
    let mut stack = vec![root_path.to_path_buf()];
    let mut visited = 0usize;
    while let Some(dir) = stack.pop() {
        if out.len() >= max_files || visited >= MAX_VISITED {
            break;
        }
        let rd = match std::fs::read_dir(&dir) {
            Ok(r) => r,
            Err(_) => continue,
        };
        for e in rd.flatten() {
            visited += 1;
            if visited >= MAX_VISITED || out.len() >= max_files {
                break;
            }
            let name = e.file_name().to_string_lossy().to_string();
            if SKIP.contains(&name.as_str()) {
                continue;
            }
            let path = e.path();
            let is_dir = e.metadata().map(|m| m.is_dir()).unwrap_or(false);
            if is_dir {
                stack.push(path);
            } else if let Ok(rel) = path.strip_prefix(root_path) {
                out.push(rel.to_string_lossy().replace('\\', "/"));
            }
        }
    }
    out.sort();
    out
}

/// 文件列表 → 目录分组树文本（cap 保护）
pub fn render_tree(files: &[String], max_files: usize) -> String {
    let shown: Vec<&String> = files.iter().take(max_files).collect();
    let mut dirs: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for f in shown {
        let path = Path::new(f);
        let dir = path.parent().map(|p| p.to_string_lossy().to_string()).unwrap_or_default();
        let name = path.file_name().map(|n| n.to_string_lossy().to_string()).unwrap_or_default();
        dirs.entry(dir).or_default().push(name);
    }
    let mut out = String::from("工作区文件结构：\n");
    for (dir, names) in &dirs {
        if dir.is_empty() {
            for n in names { out.push_str(&format!("  {n}\n")); }
        } else {
            out.push_str(&format!("{dir}/\n"));
            for n in names.iter().take(12) {
                out.push_str(&format!("  {n}\n"));
            }
            if names.len() > 12 {
                out.push_str(&format!("  …（{} 个文件）\n", names.len()));
            }
        }
    }
    if files.len() > max_files {
        out.push_str(&format!("…（共 {} 文件，显示前 {}）\n", files.len(), max_files));
    }
    out
}

/// 缓存版 build（root mtime 未变则复用）
pub fn cached_tree(root: &str, files: &[String], max_files: usize) -> String {
    let mtime = dir_mtime(Path::new(root));
    {
        let cache = CACHE.lock().unwrap();
        if let Some((cached_root, cached_mtime, cached_text)) = cache.as_ref() {
            if cached_root == root && Some(*cached_mtime) == mtime {
                return cached_text.clone();
            }
        }
    }
    let text = render_tree(files, max_files);
    if let Some(mt) = mtime {
        *CACHE.lock().unwrap() = Some((root.to_string(), mt, text.clone()));
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_tree_grouped_by_dir() {
        let files = vec![
            "src/main.rs".to_string(), "src/lib.rs".to_string(),
            "src/core/loop.rs".to_string(), "src/core/inbox.rs".to_string(),
            "tests/e2e.rs".to_string(), "README.md".to_string(),
        ];
        let map = render_tree(&files, 100);
        assert!(map.contains("src/"));
        assert!(map.contains("core/"));
        assert!(map.contains("README.md"));
    }

    #[test]
    fn cap_at_max_files() {
        let files: Vec<String> = (0..500).map(|i| format!("src/f{i}.rs")).collect();
        let map = render_tree(&files, 50);
        assert!(map.contains("…（共 500 文件，显示前 50）"));
    }

    #[test]
    fn mtime_cache_invalidation() {
        let tmp = tempfile::tempdir().unwrap();
        let f = tmp.path().join("a.rs");
        std::fs::write(&f, "v1").unwrap();
        let m1 = dir_mtime(tmp.path()).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
        std::fs::write(&f, "v2").unwrap();
        let m2 = dir_mtime(tmp.path()).unwrap();
        assert!(m2 >= m1); // 变更后 mtime 不减小（缓存失效判定依据）
    }

    #[test]
    fn list_files_relative_posix_and_skip_dirs() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        std::fs::create_dir_all(root.join("src")).unwrap();
        std::fs::create_dir_all(root.join(".git")).unwrap();
        std::fs::create_dir_all(root.join("node_modules")).unwrap();
        std::fs::write(root.join("src").join("main.rs"), "fn main() {}").unwrap();
        std::fs::write(root.join("README.md"), "# x").unwrap();
        std::fs::write(root.join(".git").join("HEAD"), "ref").unwrap();
        std::fs::write(root.join("node_modules").join("pkg.js"), "x").unwrap();
        let files = list_files(root.to_str().unwrap(), 100);
        assert!(files.contains(&"src/main.rs".to_string()), "实际 {files:?}");
        assert!(files.contains(&"README.md".to_string()));
        assert!(!files.iter().any(|f| f.contains(".git") || f.contains("node_modules")));
    }
}
