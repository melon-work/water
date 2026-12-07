// ── 上下文投影存档（方案 C' 内部计划 §2）：session 存储域的投影轨 ──
// agent 每次 build 后把终值投影（实际发进 llm/chat 的 system+messages）经
// session/saveProjection 转发落档，供历史逐调用精确追溯（「查看上下文/对比」）。
// 与既有 projection.rs（M1b 列表投影唯一所有者）同名不同物，故独立模块。
//
// 布局（与 sessions/trace/timeline 三轨同形，encoded-root 复用 Ledger::encode_root）：
//   data/water/projections/<encoded-root>/<sid>/<buildId>.json        快照（system 全文+条目引用清单）
//   data/water/projections/<encoded-root>/<sid>/entries/<hash>-<len>.txt  条目消息 JSON 全文（内容寻址去重库）
//
// 存储模型：消息条目内容寻址去重（同消息跨快照只存一份，git 同款）；快照存引用
// {hash,len,role,preview,bytes}；读侧拼装返回——对接口完全透明（写入什么读出什么，
// 设计稿验收 1）。整文件一次性写 → 沿 meta.rs 的 tmp+rename 原子写惯例（非 jsonl 追加）。

use std::path::{Path, PathBuf};

use serde_json::{json, Value};

/// 消息内容默认字节上限（分页截面；full=false 生效）。口径=条目 JSON 原文长度，
/// 非 wire 载荷——JSON 转义膨胀最坏 ~2×，2MB 内容 wire ≤ ~4MB，远低于 16MiB 帧限
const DEFAULT_MSG_CAP: u64 = 2 * 1024 * 1024;
/// full=true 全量上限。取 8MB 而非 readFile 的 12MB：readFile 上限是**已编码载荷**
/// 口径，此处是原始内容口径（wire 最坏 ~16MB 贴帧限），8MB 留安全余量
const FULL_MSG_CAP: u64 = 8 * 1024 * 1024;

/// FNV-1a 64（内容寻址文件名用；非安全哈希，长度并入文件名进一步降碰撞）
fn fnv1a(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub(crate) fn session_dir(data_dir: &Path, root: &str, sid: &str) -> PathBuf {
    data_dir.join("projections").join(crate::ledger::Ledger::encode_root(root)).join(sid)
}

/// 条目预览（大纲列表用）：首块 text/toolResult 内容或 toolUse 名，48 字符单行
fn preview_of(msg: &Value) -> String {
    let flat = |s: &str| -> String { s.chars().take(48).collect::<String>().replace('\n', " ") };
    if let Some(blocks) = msg["content"].as_array() {
        for b in blocks {
            match b["type"].as_str().unwrap_or("") {
                "text" => {
                    let s = flat(b["text"].as_str().unwrap_or(""));
                    if !s.is_empty() { return s; }
                }
                "toolUse" => {
                    if let Some(n) = b["name"].as_str() { return format!("[{n}]"); }
                }
                "toolResult" => {
                    let s = flat(b["content"].as_str().unwrap_or(""));
                    if !s.is_empty() { return s; }
                }
                _ => {}
            }
        }
    }
    "（空）".into()
}

/// tmp+rename 原子写（沿 meta.rs 惯例）
fn atomic_write(path: &Path, content: &str) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("mkdir {}: {e}", parent.display()))?;
    }
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, content).map_err(|e| format!("write {}: {e}", tmp.display()))?;
    std::fs::rename(&tmp, path).map_err(|e| format!("rename→{}: {e}", path.display()))
}

/// 快照落档（幂等：同 buildId 已存在则跳过）。messages 为 wire 形态 Value 数组
/// （agent 侧 serde camelCase 序列化，本侧原样存读——字节透明）。
pub fn save(
    data_dir: &Path, root: &str, sid: &str, build_id: &str, turn_id: &str,
    system: &str, messages: &[Value],
) -> Result<(), String> {
    let dir = session_dir(data_dir, root, sid);
    let snap_path = dir.join(format!("{build_id}.json"));
    if snap_path.exists() {
        return Ok(()); // 幂等（同 buildId 重复转发跳过——内容确定性，重写无意义）
    }
    let mut refs = Vec::with_capacity(messages.len());
    for m in messages {
        let content = serde_json::to_string(m).map_err(|e| format!("条目序列化: {e}"))?;
        let name = format!("{:016x}-{}.txt", fnv1a(content.as_bytes()), content.len());
        let entry = dir.join("entries").join(&name);
        if !entry.exists() {
            atomic_write(&entry, &content)?; // 内容寻址：同内容跨快照只存一份
        }
        refs.push(json!({
            "hash": format!("{:016x}", fnv1a(content.as_bytes())),
            "len": content.len(),
            "role": m["role"].as_str().unwrap_or(""),
            "preview": preview_of(m),
            "bytes": content.len(),
        }));
    }
    let snap = json!({
        "buildId": build_id, "turnId": turn_id, "system": system,
        "savedAt": now_ms(), "messages": refs,
    });
    atomic_write(&snap_path, &serde_json::to_string(&snap).map_err(|e| format!("快照序列化: {e}"))?)
}

pub struct GetResult {
    pub turn_id: String,
    pub system: String,
    /// 本次页包含的消息（wire 形态 Value 原样）
    pub items: Vec<Value>,
    pub next_idx: Option<usize>,
    pub truncated: bool,
    pub total_bytes: u64,
}

/// 快照读取+拼装。分页 fromIdx/limit（消息条数）与字节上限双重截面；上限内
/// 至少含一条（防超长单条死循环）。快照缺失=历史调用无存档 → Err（调用方空态）。
pub fn get(
    data_dir: &Path, root: &str, sid: &str, build_id: &str,
    from_idx: usize, limit: Option<usize>, full: bool,
) -> Result<GetResult, String> {
    let dir = session_dir(data_dir, root, sid);
    let snap_path = dir.join(format!("{build_id}.json"));
    if !snap_path.exists() {
        return Err(format!("投影存档不存在（buildId={build_id}——存档机制上线前的历史调用无存档）"));
    }
    let snap: Value = serde_json::from_str(
        &std::fs::read_to_string(&snap_path).map_err(|e| format!("读快照: {e}"))?,
    ).map_err(|e| format!("快照解析: {e}"))?;
    let refs = snap["messages"].as_array().cloned().unwrap_or_default();
    if from_idx >= refs.len() {
        return Ok(GetResult {
            turn_id: snap["turnId"].as_str().unwrap_or("").into(),
            system: snap["system"].as_str().unwrap_or("").into(),
            items: vec![], next_idx: None, truncated: false, total_bytes: 0,
        });
    }
    let cap = if full { FULL_MSG_CAP } else { DEFAULT_MSG_CAP };
    let mut items = Vec::new();
    let mut used: u64 = 0;
    let mut next_idx: Option<usize> = None;
    let mut truncated = false;
    let end = limit.map(|l| (from_idx + l).min(refs.len())).unwrap_or(refs.len());
    let mut i = from_idx;
    while i < end {
        let r = &refs[i];
        let bytes = r["bytes"].as_u64().unwrap_or(0);
        if !items.is_empty() && used + bytes > cap {
            next_idx = Some(i);
            truncated = true;
            break;
        }
        let name = format!("{}-{}.txt", r["hash"].as_str().unwrap_or(""), r["len"].as_u64().unwrap_or(0));
        let raw = std::fs::read_to_string(dir.join("entries").join(&name))
            .map_err(|e| format!("读条目 {name}: {e}"))?;
        let v: Value = serde_json::from_str(&raw).map_err(|e| format!("条目解析 {name}: {e}"))?;
        items.push(v);
        used += bytes;
        i += 1;
    }
    if next_idx.is_none() && i < refs.len() {
        next_idx = Some(i); // limit 截面（字节未超）
    }
    let total_bytes: u64 = snap["system"].as_str().unwrap_or("").len() as u64
        + refs.iter().filter_map(|r| r["bytes"].as_u64()).sum::<u64>();
    Ok(GetResult {
        turn_id: snap["turnId"].as_str().unwrap_or("").into(),
        system: snap["system"].as_str().unwrap_or("").into(),
        items, next_idx, truncated, total_bytes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmpdir(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("ctx-proj-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    fn msg(role: &str, text: &str) -> Value {
        json!({ "role": role, "content": [ { "type": "text", "text": text } ] })
    }

    #[test]
    fn roundtrip_write_what_you_read() {
        // 验收 1：写入什么读出什么（Value 逐字节等价；system 原样）
        let d = tmpdir("rt");
        let msgs = vec![msg("user", "你好"), msg("assistant", "收到")];
        save(&d, "D:/p", "s1", "wb-1", "t1", "SYS 全文", &msgs).unwrap();
        let r = get(&d, "D:/p", "s1", "wb-1", 0, None, true).unwrap();
        assert_eq!(r.system, "SYS 全文");
        assert_eq!(r.items, msgs, "拼装透明（去重不可见）");
        assert_eq!(r.next_idx, None);
        assert!(r.total_bytes > "SYS 全文".len() as u64);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn dedup_same_content_single_entry() {
        // 验收 2：同条目文本跨快照只存一份（entries 目录文件数）
        let d = tmpdir("dd");
        let shared = vec![msg("user", "重复内容")];
        save(&d, "D:/p", "s2", "wb-a", "t", "S", &shared).unwrap();
        save(&d, "D:/p", "s2", "wb-b", "t", "S", &shared).unwrap();
        let entries = std::fs::read_dir(d.join("projections")
            .join(crate::ledger::Ledger::encode_root("D:/p")).join("s2").join("entries")).unwrap();
        assert_eq!(entries.count(), 1, "同内容只存一份");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn idempotent_same_build() {
        let d = tmpdir("idem");
        let msgs = vec![msg("user", "x")];
        save(&d, "r", "s3", "wb-1", "t", "S", &msgs).unwrap();
        save(&d, "r", "s3", "wb-1", "t", "S", &msgs).unwrap(); // 幂等跳过
        let r = get(&d, "r", "s3", "wb-1", 0, None, true).unwrap();
        assert_eq!(r.items.len(), 1);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn paging_by_index_and_limit() {
        let d = tmpdir("pg");
        let msgs: Vec<Value> = (0..5).map(|i| msg("user", &format!("m{i}"))).collect();
        save(&d, "r", "s4", "wb-1", "t", "S", &msgs).unwrap();
        let p1 = get(&d, "r", "s4", "wb-1", 0, Some(2), true).unwrap();
        assert_eq!(p1.items.len(), 2);
        assert_eq!(p1.next_idx, Some(2));
        let p2 = get(&d, "r", "s4", "wb-1", 4, Some(2), true).unwrap();
        assert_eq!(p2.items.len(), 1);
        assert_eq!(p2.next_idx, None, "尾页无 next");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn byte_cap_truncates_but_always_one() {
        // 默认 2MB 上限：构造两条 1.5MB → 第一页含 1 条+truncated+nextIdx；
        // 单条超上限也至少含一条（防死循环）
        let d = tmpdir("cap");
        let big = "x".repeat(1_500_000);
        let msgs = vec![msg("user", &big), msg("user", &big)];
        save(&d, "r", "s5", "wb-1", "t", "S", &msgs).unwrap();
        let p = get(&d, "r", "s5", "wb-1", 0, None, false).unwrap();
        assert_eq!(p.items.len(), 1);
        assert_eq!(p.next_idx, Some(1));
        assert!(p.truncated);
        let p2 = get(&d, "r", "s5", "wb-1", 1, None, false).unwrap();
        assert_eq!(p2.items.len(), 1, "超限单条也至少含一条");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn missing_snapshot_errors() {
        let d = tmpdir("miss");
        assert!(get(&d, "r", "s6", "wb-none", 0, None, true).is_err());
        let _ = std::fs::remove_dir_all(&d);
    }
}
