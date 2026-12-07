// ── 会话附件存储（工具截断溢出落盘；P0 2026-11-18 终案）──
// 布局：attachments/<encoded-root>/<sid>/<name>——与会话账本/投影存档同构。
// 生命周期=会话文件生命周期：session/delete 硬删联动清理（用户裁决：删除即
// 删除，无 TTL、无审计保留——不存在自动清理概念）。
// 写时防护：单会话总量上限（缺省 100MB）超限停写降级（capped=true，文件不动），
// 这是活会话失控的保险丝，不是清理机制。

use std::path::{Path, PathBuf};

use serde_json::{json, Value};

use crate::protocol::SessionError;
use crate::State;

/// 单会话附件总量上限（运行时防护常数，不做配置面——调大属运营决策）
pub const SESSION_CAP_BYTES: u64 = 100 * 1024 * 1024;

/// 附件目录（与会话 rootPath 绑定；无目录会话 encode_root("") 与账本同款落点）
pub fn attachment_dir(data_dir: &Path, root: &str, sid: &str) -> PathBuf {
    data_dir.join("attachments").join(crate::ledger::Ledger::encode_root(root)).join(sid)
}

/// 附件名清洗：非空、≤128 字符、仅 [A-Za-z0-9._-]、不以 '.' 开头
/// （拒绝路径分隔/穿越/隐藏文件形态）
pub fn sanitize_name(name: &str) -> Result<String, SessionError> {
    let ok = !name.is_empty()
        && name.len() <= 128
        && !name.starts_with('.')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
    if ok {
        Ok(name.to_string())
    } else {
        Err(SessionError::InvalidConfig(format!(
            "非法附件名 {name:?}（仅 [A-Za-z0-9._-]，不以 . 开头，≤128 字符）")))
    }
}

fn dir_size(dir: &Path) -> u64 {
    std::fs::read_dir(dir).map(|rd| rd
        .filter_map(|e| e.ok())
        .filter_map(|e| e.metadata().ok())
        .filter(|m| m.is_file())
        .map(|m| m.len())
        .sum())
        .unwrap_or(0)
}

/// 写入/追加（append=false 整体覆盖写；append=true 尾部追加，不存在则创建）。
/// 内容为 UTF-8 文本（bash 输出在产出侧已 lossy 解码）。
/// 返回 { path, bytes, total, capped }：capped=true 表示超会话总量上限未写入，
/// 调用方降级为无路径的纯截断注记。
pub fn store_chunk(state: &State, sid: &str, name: &str, content: &str, append: bool)
    -> Result<Value, SessionError>
{
    let meta = state.meta.get(sid)
        .ok_or_else(|| SessionError::SessionNotFound(sid.into()))?;
    let name = sanitize_name(name)?;
    let dir = attachment_dir(&state.data_dir, &meta.root_path, sid);
    let file = dir.join(&name);

    // 会话总量防护：首写扫描目录初始化累计值，此后内存累加（进程重启后重扫自愈）
    let total = {
        let mut entry = state.attachment_bytes.entry(sid.to_string()).or_insert(0);
        if *entry == 0 {
            *entry = dir_size(&dir);
        }
        *entry
    };
    let chunk_len = content.len() as u64;
    if total.saturating_add(chunk_len) > SESSION_CAP_BYTES {
        return Ok(json!({
            "capped": true, "path": file.to_string_lossy(), "bytes": 0, "total": total }));
    }

    std::fs::create_dir_all(&dir)
        .map_err(|e| SessionError::Internal(format!("附件目录创建失败: {e}")))?;
    let written = if append {
        use std::io::Write;
        std::fs::OpenOptions::new().create(true).append(true).open(&file)
            .and_then(|mut f| f.write_all(content.as_bytes()))
            .map(|_| chunk_len)
            .map_err(|e| SessionError::Internal(format!("附件追加失败: {e}")))?
    } else {
        std::fs::write(&file, content)
            .map(|_| chunk_len)
            .map_err(|e| SessionError::Internal(format!("附件写入失败: {e}")))?
    };
    *state.attachment_bytes.get_mut(sid).unwrap() += written;

    // 注记报绝对路径（消费方是模型/跨进程工具——相对路径依赖解读方 CWD 不可靠；
    // canonicalize 后剥离 Windows \\?\ 前缀，失败回落原样拼接）
    let abs = absolute_for_note(&file);

    Ok(json!({
        "capped": false, "path": abs.to_string_lossy(), "bytes": written,
        "total": state.attachment_bytes.get(sid).map(|v| *v).unwrap_or(written) }))
}

/// 面向注记的绝对路径：canonicalize（写入已完成必存在）+ 剥离 \\?\ 前缀；
/// 失败（极端竞态删除）回落原路径
fn absolute_for_note(file: &Path) -> PathBuf {
    match std::fs::canonicalize(file) {
        Ok(p) => {
            let s = p.to_string_lossy();
            if let Some(stripped) = s.strip_prefix(r"\\?\") {
                PathBuf::from(stripped.to_string())
            } else {
                p
            }
        }
        Err(_) => file.to_path_buf(),
    }
}

/// 会话硬删联动：清目录 + 内存累计项（幂等；目录不存在静默）
pub fn purge(state: &State, root: &str, sid: &str) {
    let _ = std::fs::remove_dir_all(attachment_dir(&state.data_dir, root, sid));
    state.attachment_bytes.remove(sid);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmpdir(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("ws-att-{tag}-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn new_state(data_dir: &Path) -> State {
        let (tx, _rx) = tokio::sync::mpsc::channel(4);
        State::new(tx, data_dir.to_path_buf())
    }

    fn meta_for(sid: &str) -> crate::protocol::SessionMeta {
        crate::protocol::SessionMeta {
            session_id: sid.into(), root_path: "R".into(), additional_roots: Vec::new(),
            title: "t".into(),
            posture: crate::protocol::Posture::Agent, model: "mock/m".into(),
            agent_target: "#water-agent".into(), approval_mode: None,
            created_at: 1, last_active_at: 1, state: "active".into(),
            is_subagent: false, parent_id: None, capability_pin: None,
            forked_from_turn_seq: None, forked_from_turn_id: None,
        }
    }

    #[test]
    fn sanitize_name_rules() {
        assert!(sanitize_name("bash-call_1.2.log").is_ok());
        assert!(sanitize_name("").is_err());
        assert!(sanitize_name(".hidden").is_err());
        assert!(sanitize_name("a/b").is_err());
        assert!(sanitize_name("a\\b").is_err());
        assert!(sanitize_name("..").is_err());
        assert!(sanitize_name(&"x".repeat(129)).is_err());
        assert!(sanitize_name(&"x".repeat(128)).is_ok());
        assert!(sanitize_name("名字.txt").is_err());
    }

    #[test]
    fn dir_layout_follows_encoded_root() {
        let d = tmpdir("layout");
        let p = attachment_dir(&d, "E:\\work\\melon", "s1");
        assert!(p.starts_with(d.join("attachments")));
        assert!(p.ends_with("s1"));
    }

    #[test]
    fn store_chunk_write_append_and_cap() {
        let d = tmpdir("store");
        let st = new_state(&d);
        st.meta.upsert(meta_for("s1"));

        // 覆盖写 + 追加（返回路径必须绝对——注记消费方是模型/跨进程工具）
        let v = store_chunk(&st, "s1", "a.log", "hello", false).unwrap();
        assert_eq!(v["capped"], false);
        assert_eq!(v["bytes"], 5);
        assert!(Path::new(v["path"].as_str().unwrap()).is_absolute());
        let v2 = store_chunk(&st, "s1", "a.log", " world", true).unwrap();
        assert_eq!(v2["bytes"], 6);
        let text = std::fs::read_to_string(attachment_dir(&d, "R", "s1").join("a.log")).unwrap();
        assert_eq!(text, "hello world");
        // 追加累计自守恒（total=5+6）
        assert_eq!(v2["total"], 11);

        // 超限停写：直接把累计值顶到上限
        *st.attachment_bytes.get_mut("s1").unwrap() = SESSION_CAP_BYTES;
        let v3 = store_chunk(&st, "s1", "b.log", "x", false).unwrap();
        assert_eq!(v3["capped"], true);
        assert!(!attachment_dir(&d, "R", "s1").join("b.log").exists());

        // 未知会话
        assert!(matches!(
            store_chunk(&st, "nope", "a.log", "x", false),
            Err(SessionError::SessionNotFound(_))));

        // purge 幂等且清内存
        purge(&st, "R", "s1");
        assert!(!attachment_dir(&d, "R", "s1").exists());
        assert!(st.attachment_bytes.get("s1").is_none());
        purge(&st, "R", "s1");
    }

    #[test]
    fn store_chunk_restarts_rescan_dir_size() {
        // 进程重启形态：新 State 内存累计为空——首写按目录现状自愈
        let d = tmpdir("rescan");
        let st = new_state(&d);
        st.meta.upsert(meta_for("s1"));
        store_chunk(&st, "s1", "a.log", &"x".repeat(1000), false).unwrap();
        let st2 = new_state(&d); // 重启：attachment_bytes 空
        st2.meta.upsert(meta_for("s1"));
        let v = store_chunk(&st2, "s1", "b.log", "yy", false).unwrap();
        assert_eq!(v["total"], 1002);
    }
}
