// ── 门控混合口径（P1：上次服务端实测锚 + 条目级差分估算）──
//
// 纯估算（budget.rs 双比率）是安全侧口径，系统性偏高 20-30%（中文 1.2/ASCII 0.35/
// 图片面积保守）；服务端实测（inputTokens）是计费口径但只能事后拿。混合口径：
// 以最近一次实测为锚，本次窗口 = 锚实测 − 锚组装时固定部（system+tools 估算）
// + Σ(新增条目估算) − Σ(移除条目估算)——锚随实测滚动校准系统性偏差，差分捕获
// 老化/折叠的减量。安全性（防 bigmodel usedTokens 缺 cache 失真前科）：
// |校准值 − 纯估算| > 50% × 纯估算 → 弃锚回退纯估算。
//
// 生命周期：build 末尾快照 pending（窗口多重集+固定部估算）；llm/onFinal 实测
// 回填（observeUsage）转 anchor；压缩轮/模型切换 → 锚作废（下一轮实测重建）。

use std::collections::HashMap;

use serde_json::Value;

use crate::protocol::Message;

/// 条目多重集：hash → (出现次数, 累计估算)。同内容多条目（如重复 user 文本）
/// 按次数计——纯 HashMap 会塌缩丢量
pub type WindowMultiset = HashMap<u64, (u64, u64)>;

fn fnv(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in bytes {
        h ^= *b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

/// 消息身份 hash：role + content 规范化 JSON（同内容同身份；改写即新身份——
/// 老化/收缩改写条目在差分中自然表现为 移除旧+新增新）
fn message_hash(m: &Message) -> u64 {
    let mut key = format!("{:?}", m.role).into_bytes();
    key.push(0);
    key.extend_from_slice(
        serde_json::to_string(&m.content).unwrap_or_default().as_bytes());
    fnv(&key)
}

/// 窗口 → 多重集（值含逐条目估算）
pub fn window_multiset(messages: &[Message]) -> WindowMultiset {
    let mut out: WindowMultiset = HashMap::new();
    for m in messages {
        let est = crate::budget::estimate_message_tokens(m) as u64;
        let h = message_hash(m);
        let e = out.entry(h).or_insert((0, 0));
        e.0 += 1;
        e.1 += est;
    }
    out
}

/// 差分：当前相对锚窗口的条目级增量（新增 Σ − 移除 Σ，负数可能）
pub fn multiset_diff(cur: &WindowMultiset, anchor: &WindowMultiset) -> i64 {
    let mut diff: i64 = 0;
    for (h, (c_cnt, c_est)) in cur {
        let a = anchor.get(h).map(|(n, e)| (*n as i64, *e as i64)).unwrap_or((0, 0));
        // 同身份部分量按均值近似（est 随内容一致，均值=整值/次数）
        let per = if *c_cnt > 0 { *c_est as i64 / *c_cnt as i64 } else { 0 };
        diff += per * (*c_cnt as i64 - a.0.max(0));
    }
    for (h, (a_cnt, a_est)) in anchor {
        if !cur.contains_key(h) {
            diff -= *a_est as i64;
        } else {
            // 当前有但数量少于锚：移除差额已在上方 per×(c−a) 计入
            let _ = (a_cnt, a_est);
        }
    }
    diff
}

/// 会话级口径状态（State.caliber 值；pending 与 anchor 互斥流转）
#[derive(Default)]
pub struct SessionCaliber {
    /// build 末尾快照，等待下次实测回填
    pub pending: Option<PendingSnapshot>,
    /// 已回填的锚（当前生效）
    pub anchor: Option<Anchor>,
}

#[derive(Clone)]
pub struct PendingSnapshot {
    pub fixed_est: u64,        // system + tools 本地估算（全量实测中的固定部）
    pub window: WindowMultiset,
}

#[derive(Clone)]
pub struct Anchor {
    pub model: String,
    pub total_input: u64,      // 服务端实测 inputTokens（全量）
    pub fixed_est: u64,
    pub window: WindowMultiset,
}

/// 校准结果（gate 用 value；弃锚时 None）
pub struct Calibrated {
    pub pure_est: u64,
    pub calibrated: Option<u64>,
}

/// 弃锚阈值：|校准 − 纯估算| > 50% × 纯估算（防坏锚；bigmodel usedTokens
/// 缺 cache 失真 132k→11k 的前科——偏差即弃）
const SANITY_PCT: u64 = 50;

/// 计算本次门控值：锚 + 固定部 + 差分 → 校准历史估算；失败/弃锚回退纯估算
pub fn calibrate(anchor: Option<&Anchor>, fixed_est_now: u64, cur: &WindowMultiset,
                 pure_est: u64) -> Calibrated {
    let Some(a) = anchor else {
        return Calibrated { pure_est, calibrated: None };
    };
    let history_at_anchor = a.total_input.saturating_sub(a.fixed_est) as i64;
    let diff = multiset_diff(cur, &a.window);
    let cal = history_at_anchor + diff;
    if cal <= 0 {
        tracing::info!(
            "[caliber] 弃锚：校准值 {cal} ≤ 0（锚实测 {} − 固定部估算 {} + 差分 {diff}）",
            a.total_input, a.fixed_est
        );
        return Calibrated { pure_est, calibrated: None };
    }
    let cal = cal as u64;
    // 固定部变化（system/tools 段变化）也计入差分方向修正
    let fixed_delta = fixed_est_now as i64 - a.fixed_est as i64;
    let cal = (cal as i64 + fixed_delta).max(1) as u64;
    let deviation = cal.abs_diff(pure_est);
    if deviation > pure_est * SANITY_PCT / 100 {
        // 弃锚：偏差超阈（坏锚或口径漂移），安全侧回退纯估算
        tracing::info!(
            "[caliber] 弃锚：cal={cal} 纯估算={pure_est} 偏差 {deviation} > {SANITY_PCT}%×纯估算（门控回退纯估算）"
        );
        return Calibrated { pure_est, calibrated: None };
    }
    Calibrated { pure_est, calibrated: Some(cal) }
}

/// tools 参数估算（JSON 序列化按双比率；调用方传 params["tools"] 数组）
pub fn tools_est(tools: &Value) -> u64 {
    if tools.is_null() { return 0; }
    crate::budget::estimate_tokens(&tools.to_string()) as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{ContentBlock, Message, Role};

    fn user(text: &str) -> Message {
        Message { role: Role::User, content: vec![ContentBlock::Text { text: text.into() }] }
    }

    fn ms(msgs: &[Message]) -> WindowMultiset { window_multiset(msgs) }

    #[test]
    fn multiset_counts_duplicates() {
        let w = ms(&[user("dup"), user("dup"), user("other")]);
        let dup = w.values().find(|(c, _)| *c == 2).expect("重复条目按次数计");
        assert!(dup.1 > 0);
        assert_eq!(w.len(), 2);
    }

    #[test]
    fn diff_add_remove_and_rewrite() {
        let anchor = ms(&[user("a"), user("b")]);
        // 纯新增
        let cur = ms(&[user("a"), user("b"), user("c")]);
        let est_c = crate::budget::estimate_message_tokens(&user("c")) as i64;
        assert_eq!(multiset_diff(&cur, &anchor), est_c);
        // 纯移除
        let cur2 = ms(&[user("a")]);
        let est_b = crate::budget::estimate_message_tokens(&user("b")) as i64;
        assert_eq!(multiset_diff(&cur2, &anchor), -est_b);
        // 改写（b → b2）= 移除 b + 新增 b2
        let cur3 = ms(&[user("a"), user("b2")]);
        let est_b2 = crate::budget::estimate_message_tokens(&user("b2")) as i64;
        assert_eq!(multiset_diff(&cur3, &anchor), est_b2 - est_b);
    }

    #[test]
    fn calibrate_chain_and_fallback() {
        // 锚：实测 10000，固定部 2000 → 锚历史 8000；锚窗口 3 条
        let msgs = [user("x1"), user("x2"), user("x3")];
        let anchor = Anchor {
            model: "m".into(), total_input: 10_000, fixed_est: 2_000,
            window: ms(&msgs),
        };
        // 当前 = 同 3 条 + 新增 1 条：校准 = 8000 + est(new)
        let cur_msgs = [user("x1"), user("x2"), user("x3"), user("new-entry")];
        let pure = crate::budget::estimate_message_tokens(&user("new-entry")) as u64 + 8_000;
        let r = calibrate(Some(&anchor), 2_000, &ms(&cur_msgs), pure as u64);
        let expect = 8_000 + crate::budget::estimate_message_tokens(&user("new-entry")) as u64;
        assert_eq!(r.calibrated, Some(expect));

        // 无锚 → None
        let r2 = calibrate(None, 0, &ms(&cur_msgs), pure);
        assert!(r2.calibrated.is_none());

        // 坏锚：实测远失真（如 11k→1.1k）→ 校准值与纯估算偏差超 50% → 弃锚
        let bad = Anchor { model: "m".into(), total_input: 1_100, fixed_est: 2_000, window: ms(&msgs) };
        let r3 = calibrate(Some(&bad), 2_000, &ms(&cur_msgs), pure);
        assert!(r3.calibrated.is_none(), "偏差超阈弃锚回退纯估算");

        // 固定部变化计入：system 增大 500 → 校准 +500
        let r4 = calibrate(Some(&anchor), 2_500, &ms(&msgs), 8_000);
        assert_eq!(r4.calibrated, Some(8_500));
    }
}
