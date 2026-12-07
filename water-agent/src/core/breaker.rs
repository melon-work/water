// ── 熔断（未公开的设计文档 §3.5）：振荡检测 + 80% 软交接 ──

use std::collections::VecDeque;

/// 振荡检测：连续 N 轮相同（工具+参数）签名 → 判定振荡
pub struct OscillationDetector {
    threshold: usize,
    recent: VecDeque<String>, // 签名 = "{tool}\u{1f}{canonical_args}"
}

impl OscillationDetector {
    pub fn new(threshold: usize) -> Self {
        Self { threshold, recent: VecDeque::with_capacity(threshold + 1) }
    }

    /// 记录一轮工具调用签名，返回是否判定振荡
    pub fn record(&mut self, tool: &str, canonical_args: &str) -> bool {
        let sig = format!("{tool}\u{1f}{canonical_args}");
        self.recent.push_back(sig);
        if self.recent.len() > self.threshold {
            self.recent.pop_front();
        }
        self.recent.len() == self.threshold
            && self.recent.iter().all(|s| s == &self.recent[0])
    }
}

/// 软交接阈值轮次（max_turns 的 80%）
pub fn soft_handoff_round(max_turns: u32) -> u32 {
    max_turns * 4 / 5
}

/// 只在恰达阈值轮注入一次（0-based round 索引）
pub fn should_inject_handoff(round: u32, max_turns: u32) -> bool {
    round == soft_handoff_round(max_turns)
}

/// 交接信封文本（注入为 user 消息段，引导优雅收尾）
pub fn handoff_envelope(rounds_used: u32, max_turns: u32) -> String {
    format!(
        "[系统提示] 本轮任务已进行 {rounds_used}/{max_turns} 轮工具调用（80% 阈值）。\
         请开始优雅收尾：① 用一段话总结已完成的进度；② 列出剩余工作清单（若有）；\
         ③ 避免再开新的工具调用分支，除非收尾必需。"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oscillation_five_identical_signatures() {
        let mut d = OscillationDetector::new(5);
        for i in 0..4 {
            assert!(!d.record("bash", "echo hi")); // 前 4 次不触发
            let _ = i;
        }
        assert!(d.record("bash", "echo hi")); // 第 5 次触发
    }

    #[test]
    fn oscillation_broken_by_different_call() {
        let mut d = OscillationDetector::new(5);
        for _ in 0..4 { d.record("bash", "echo hi"); }
        d.record("read", "a.rs"); // 打断
        for _ in 0..4 { assert!(!d.record("bash", "echo hi")); }
        assert!(d.record("bash", "echo hi"));
    }

    #[test]
    fn oscillation_per_signature_not_per_tool() {
        let mut d = OscillationDetector::new(5);
        for _ in 0..5 {
            assert!(!d.record("bash", &format!("echo {}", uuid::Uuid::new_v4()))); // 参数不同不累计
        }
    }

    #[test]
    fn soft_handoff_at_80_percent() {
        assert_eq!(soft_handoff_round(50), 40);
        assert!(!should_inject_handoff(39, 50));
        assert!(should_inject_handoff(40, 50));
        assert!(!should_inject_handoff(41, 50)); // 只在恰达阈值轮注入一次
    }
}
