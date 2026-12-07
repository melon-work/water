// ── 截图缓存（设计 §3.3：WATER_DATA_DIR env + data/water 回落的族内既有机制）──
// 落点 <data>/water/usecomputer/screenshots/<sessionId|"nosession">/<递增seq>.<ext>；
// 每次写入顺带清理：每 session 保最近 20 张 + 全局 24h TTL（M8 同款口径）。
// 纯文件 IO 可注入临时目录测试；data_dir 归一（env/回落）在 main.rs 定值。

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// 每 session 保留张数上限
pub const SESSION_KEEP: usize = 20;
/// 全局 TTL（超期删除）
pub const SHOT_TTL: Duration = Duration::from_secs(24 * 60 * 60);
/// 兜底会话桶名（sessionId 缺失/null → 同一切面）
pub const NO_SESSION: &str = "nosession";

/// 截图缓存根：<data_dir>/usecomputer/screenshots
pub fn screenshots_root(data_dir: &Path) -> PathBuf {
    data_dir.join("usecomputer").join("screenshots")
}

/// sessionId → 安全目录名：仅 [A-Za-z0-9._-]，其余替换 '_'，空 → "nosession"，截断 64。
///（sessionId 来自账本回调，防路径穿越）
pub fn safe_session_name(raw: &str) -> String {
    let mut s: String = raw
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') { c } else { '_' })
        .collect();
    if s.len() > 64 {
        s.truncate(64);
    }
    if s.is_empty() {
        s = NO_SESSION.to_string();
    }
    s
}

fn is_shot_ext(ext: &str) -> bool {
    matches!(ext, "jpg" | "jpeg" | "png")
}

/// 下一序号：扫描目录内数字主干取 max+1（进程重启后续号不回退；空目录 → 1）
pub fn next_seq(dir: &Path) -> u64 {
    let mut max: u64 = 0;
    if let Ok(entries) = std::fs::read_dir(dir) {
        for e in entries.flatten() {
            let path = e.path();
            let ext = path.extension().and_then(|x| x.to_str()).unwrap_or("");
            if !is_shot_ext(ext) {
                continue;
            }
            if let Some(n) = path.file_stem().and_then(|s| s.to_str()).and_then(|s| s.parse::<u64>().ok()) {
                max = max.max(n);
            }
        }
    }
    max + 1
}

/// 写入一张截图：<root>/<session>/<seq:04>.<ext>；返回落盘路径。
/// seq 由调用方经 next_seq 取得（单线程 spawn_blocking 内串行，无竞态）。
pub fn save_shot(root: &Path, session: &str, seq: u64, ext: &str, bytes: &[u8]) -> std::io::Result<PathBuf> {
    let dir = root.join(session);
    std::fs::create_dir_all(&dir)?;
    let file = dir.join(format!("{seq:04}.{ext}"));
    std::fs::write(&file, bytes)?;
    Ok(file)
}

/// 顺带清理（每次截图写入后调用）：
/// ① 当前 session 目录保最近 SESSION_KEEP 张（按序号倒序）；
/// ② 全局 TTL：root 下所有 session 目录中 mtime 超 SHOT_TTL 的截图删除，
///    清空的 session 目录一并移除（best-effort）。返回 (session 清理数, TTL 清理数)。
pub fn maintain(root: &Path, session: &str, now: SystemTime) -> (usize, usize) {
    let removed_session = trim_session(&root.join(session), SESSION_KEEP);
    let removed_ttl = cleanup_ttl(root, SHOT_TTL, now);
    (removed_session, removed_ttl)
}

/// 单 session 截断：按主干序号倒序保留 keep 张
fn trim_session(dir: &Path, keep: usize) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    let mut shots: Vec<(u64, PathBuf)> = Vec::new();
    for e in entries.flatten() {
        let p = e.path();
        let ext = p.extension().and_then(|x| x.to_str()).unwrap_or("");
        if !is_shot_ext(ext) {
            continue;
        }
        if let Some(n) = p.file_stem().and_then(|s| s.to_str()).and_then(|s| s.parse::<u64>().ok()) {
            shots.push((n, p));
        }
    }
    if shots.len() <= keep {
        return 0;
    }
    shots.sort_by(|a, b| b.0.cmp(&a.0)); // 序号降序
    let mut removed = 0;
    for (_, p) in shots.iter().skip(keep) {
        if std::fs::remove_file(p).is_ok() {
            removed += 1;
        }
    }
    removed
}

/// 全局 TTL 清理：扫描 root 下全部 session 目录（仅一层），删除超期截图；
/// 目录清空后移除目录本身。目录不存在静默 0。
pub fn cleanup_ttl(root: &Path, ttl: Duration, now: SystemTime) -> usize {
    let cutoff = now.checked_sub(ttl).unwrap_or(SystemTime::UNIX_EPOCH);
    let Ok(session_dirs) = std::fs::read_dir(root) else {
        return 0;
    };
    let mut removed = 0;
    for d in session_dirs.flatten() {
        let dir = d.path();
        if !dir.is_dir() {
            continue;
        }
        let mut left = 0usize;
        if let Ok(files) = std::fs::read_dir(&dir) {
            for f in files.flatten() {
                let p = f.path();
                let ext = p.extension().and_then(|x| x.to_str()).unwrap_or("");
                if !is_shot_ext(ext) {
                    continue;
                }
                let expired = f.metadata().ok()
                    .and_then(|m| m.modified().ok())
                    .map(|mtime| mtime < cutoff)
                    .unwrap_or(false);
                if expired {
                    if std::fs::remove_file(&p).is_ok() {
                        removed += 1;
                    } else {
                        left += 1;
                    }
                } else {
                    left += 1;
                }
            }
        }
        // 清空的 session 目录移除（best-effort，失败不影响计数）
        if left == 0 {
            let _ = std::fs::remove_dir(&dir);
        }
    }
    removed
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_shots(dir: &Path, seqs: &[u64]) {
        std::fs::create_dir_all(dir).unwrap();
        for q in seqs {
            std::fs::write(dir.join(format!("{q:04}.jpg")), b"x").unwrap();
        }
    }

    /// 落点形状：root/<session>/<seq>.<ext>；nosession 兜底桶；续号不回退
    #[test]
    fn save_and_next_seq() {
        let tmp = tempfile::tempdir().unwrap();
        let root = screenshots_root(tmp.path());
        let p = save_shot(&root, "s1", next_seq(&root.join("s1")), "jpg", b"img").unwrap();
        let s = p.to_string_lossy().replace('\\', "/");
        assert!(s.contains("usecomputer/screenshots/s1/0001.jpg"), "落点形状：{s}");
        // nosession 兜底桶
        let p = save_shot(&root, NO_SESSION, next_seq(&root.join(NO_SESSION)), "png", b"img").unwrap();
        let s = p.to_string_lossy().replace('\\', "/");
        assert!(s.contains("nosession/0001.png"), "nosession 桶：{s}");
        // 再写一张 → 序号 2；写入 5 张后重扫取 6
        let _ = save_shot(&root, "s1", next_seq(&root.join("s1")), "jpg", b"img").unwrap();
        assert!(root.join("s1").join("0002.jpg").exists());
        write_shots(&root.join("s1"), &[3, 4, 5]);
        assert_eq!(next_seq(&root.join("s1")), 6);
        // 空目录 → 1
        assert_eq!(next_seq(&root.join("nope")), 1);
    }

    /// 20 张保留：25 张 → 留 6..25（序号最大 20 张），旧的 1-5 删除
    #[test]
    fn trim_session_keeps_recent_20() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("s1");
        write_shots(&dir, &(1..=25u64).collect::<Vec<_>>());
        assert_eq!(trim_session(&dir, SESSION_KEEP), 5);
        for q in 1..=5u64 {
            assert!(!dir.join(format!("{q:04}.jpg")).exists(), "{q} 应被清理");
        }
        for q in 6..=25u64 {
            assert!(dir.join(format!("{q:04}.jpg")).exists(), "{q} 应保留");
        }
        // 不超限零删除
        assert_eq!(trim_session(&dir, SESSION_KEEP), 0);
        // 非数字主干/非图片后缀不动
        std::fs::write(dir.join("note.txt"), b"x").unwrap();
        assert_eq!(trim_session(&dir, SESSION_KEEP), 0);
        assert!(dir.join("note.txt").exists());
    }

    /// 24h TTL：25h 前的删、新的留、非图片不动；空 session 目录移除；root 不存在静默 0
    #[test]
    fn ttl_cleanup() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let s1 = root.join("s1");
        let s2 = root.join("s2");
        write_shots(&s1, &[1, 2]);
        write_shots(&s2, &[1]);
        // s1/0001 拨回 25h 前
        let past = SystemTime::now() - Duration::from_secs(25 * 60 * 60);
        std::fs::File::options().write(true).open(s1.join("0001.jpg")).unwrap()
            .set_modified(past).unwrap();
        let now = SystemTime::now();
        assert_eq!(cleanup_ttl(root, SHOT_TTL, now), 1);
        assert!(!s1.join("0001.jpg").exists());
        assert!(s1.join("0002.jpg").exists());
        assert!(s2.join("0001.jpg").exists());
        // s2 全旧 → 目录整体移除
        std::fs::File::options().write(true).open(s2.join("0001.jpg")).unwrap()
            .set_modified(past).unwrap();
        assert_eq!(cleanup_ttl(root, SHOT_TTL, now), 1);
        assert!(!s2.exists());
        // root 不存在
        assert_eq!(cleanup_ttl(&root.join("nope"), SHOT_TTL, now), 0);
    }

    /// maintain 组合：session 截断与 TTL 各自独立生效
    #[test]
    fn maintain_combines_trim_and_ttl() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let s1 = root.join("s1");
        let past = SystemTime::now() - Duration::from_secs(25 * 60 * 60);
        // 22 张全新鲜 → 仅 session 截断（删 2），TTL 零命中
        write_shots(&s1, &(1..=22u64).collect::<Vec<_>>());
        let (a, b) = maintain(root, "s1", SystemTime::now());
        assert_eq!((a, b), (2, 0));
        // 保留集内恰 20 张，其一超 TTL → trim 零删、TTL 删 1
        std::fs::File::options().write(true).open(s1.join("0003.jpg")).unwrap()
            .set_modified(past).unwrap();
        let (a, b) = maintain(root, "s1", SystemTime::now());
        assert_eq!((a, b), (0, 1));
        assert!(!s1.join("0003.jpg").exists());
        assert_eq!(s1.read_dir().unwrap().count(), 19);
    }

    /// sessionId 归一：非法字符替换、超长截断、空 → nosession
    #[test]
    fn safe_session_name_rules() {
        assert_eq!(safe_session_name("s-1_2.3"), "s-1_2.3");
        assert_eq!(safe_session_name("a/b\\c"), "a_b_c");
        assert_eq!(safe_session_name(""), NO_SESSION);
        assert_eq!(safe_session_name(".."), ".."); // 无路径穿越能力（无分隔符存留）
        let long = "x".repeat(100);
        assert_eq!(safe_session_name(&long).len(), 64);
        assert_eq!(safe_session_name("会话1"), "__1");
    }
}
