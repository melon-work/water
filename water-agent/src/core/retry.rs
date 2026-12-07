// ── 模型调用瞬态错误有界重试（2026-11-02）──
// 背景：water-llm 早已按 retryable 分类（-32083 限流/-32084 超时/-32085 流中断）并随
// llm/onError 透传，water-llm 未公开的设计文档 标注「retryable 供 agent 决定重试（P1 failover
// 钩子）」——此前 loop 以 `..` 丢弃该位，任何一次网络抖动/429/5xx 即硬终整个 turn。
// 本模块是该钩子的消费端：判定 + 退避计算；loop 侧复用 -32087 缩窗自愈的
// 「置标志 break → 重建上下文 → continue 重发」模式。
//
// 语义边界（设计裁决）：
// - 只重试模型调用本身——重发 llm/chat 无副作用；已执行工具结果在账本，重建上下文即见；
// - 失败当轮部分产物（已流出文本/已解析未执行 tool_use）一律丢弃、不落账——否则孤儿
//   ToolResult 会让重发请求被 provider 拒绝（Anthropic 对无配对 tool_use 的 tool_result 报 400）；
// - 预算按「连续失败」计：收到 Final 即重置——长 turn（几十轮工具调用）每轮各享预算，
//   最坏连续重试次数仍受上限约束，不随 turn 长度放大；
// - 重试不消耗 round 预算（while 循环同轮重入）——小 max_turns 定义不因网络抖动提前熔断；
// - 不可重试错误（鉴权/模型不存在/超窗——超窗另有 -32087 缩窗自愈）维持快速失败；
// - single-shot 模式不在范围（子代理把 max_turns 视为成功，该块语义另议）。

use std::time::Duration;

/// 每轮连续重试上限（含首发共 MAX_ATTEMPTS+1 次尝试）
pub const MAX_ATTEMPTS: u32 = 2;
/// 基础退避序列（第 n 次重试取 BASE[n-1]，越界取末项）
const BASE_BACKOFF_MS: [u64; 2] = [1_000, 3_000];
/// 限流（-32083）退避倍率——429 再快打只会继续 429
const RATE_LIMIT_MULTIPLIER: u64 = 5;
/// 单次退避上限（Retry-After 巨值/倍率叠加封顶）
pub const MAX_BACKOFF_MS: u64 = 30_000;

/// water-llm 限流错误码（退避倍率判据）
pub const CODE_RATE_LIMITED: i64 = -32083;
/// agent 侧自判的流失败（300s 无事件 / 通道意外关闭）——非 water-llm 错误码，
/// 统一用 -32096（前端 error-handler 映射「LLM 流失败」），message 带具体原因
pub const AGENT_STREAM_FAILURE_CODE: i64 = -32096;

/// 每轮连续失败预算
pub struct TransientRetryPolicy {
    attempts: u32,
}

impl TransientRetryPolicy {
    pub fn new() -> Self { Self { attempts: 0 } }

    /// 判定并消耗预算：可重试返回退避时长；不可重试 / 预算耗尽返回 None
    ///（返回 None 时 attempts 不再增长——error item 文案「已重试 N 次」取真实次数）
    pub fn schedule(&mut self, retryable: bool, code: i64, retry_after_ms: Option<u64>) -> Option<Duration> {
        if !retryable || self.attempts >= MAX_ATTEMPTS {
            return None;
        }
        self.attempts += 1;
        Some(backoff_for(self.attempts, code, retry_after_ms))
    }

    /// 本轮成功收到 Final → 连续失败计数归零
    pub fn reset(&mut self) { self.attempts = 0; }

    /// 当前连续失败已重试次数
    pub fn attempts(&self) -> u32 { self.attempts }
}

impl Default for TransientRetryPolicy {
    fn default() -> Self { Self::new() }
}

/// 第 attempt 次重试（从 1 起）的退避：基础序列 × 限流倍率，与服务端 Retry-After 取大，封顶
pub fn backoff_for(attempt: u32, code: i64, retry_after_ms: Option<u64>) -> Duration {
    let idx = (attempt.max(1) as usize - 1).min(BASE_BACKOFF_MS.len() - 1);
    let mut ms = BASE_BACKOFF_MS[idx];
    if code == CODE_RATE_LIMITED {
        ms = ms.saturating_mul(RATE_LIMIT_MULTIPLIER);
    }
    if let Some(ra) = retry_after_ms {
        ms = ms.max(ra);
    }
    Duration::from_millis(ms.min(MAX_BACKOFF_MS))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn non_retryable_never_scheduled() {
        let mut p = TransientRetryPolicy::new();
        // 鉴权失败 / 模型不存在 / 超窗 / Internal：retryable=false 一律快速失败
        for code in [-32082, -32081, -32087, -32088] {
            assert!(p.schedule(false, code, None).is_none(), "code {code} 不可重试");
        }
        assert_eq!(p.attempts(), 0, "不可重试不消耗预算");
    }

    #[test]
    fn retryable_bounded_with_increasing_backoff() {
        let mut p = TransientRetryPolicy::new();
        assert_eq!(p.schedule(true, -32085, None), Some(Duration::from_millis(1_000)));
        assert_eq!(p.schedule(true, -32084, None), Some(Duration::from_millis(3_000)));
        assert!(p.schedule(true, -32085, None).is_none(), "第 3 次连续失败耗尽预算");
        assert_eq!(p.attempts(), MAX_ATTEMPTS, "耗尽后计数停在上限（文案「已重试 2 次」）");
    }

    #[test]
    fn reset_on_success_restores_budget() {
        // 长 turn：每轮成功收到 Final 即重置——每轮各享预算，连续失败才累计
        let mut p = TransientRetryPolicy::new();
        assert!(p.schedule(true, -32085, None).is_some());
        assert!(p.schedule(true, -32085, None).is_some());
        assert!(p.schedule(true, -32085, None).is_none());
        p.reset();
        assert_eq!(p.attempts(), 0);
        assert_eq!(p.schedule(true, -32085, None), Some(Duration::from_millis(1_000)));
    }

    #[test]
    fn rate_limit_backoff_multiplied_and_honors_retry_after() {
        // 429：基础 ×5 → 5s / 15s
        assert_eq!(backoff_for(1, CODE_RATE_LIMITED, None), Duration::from_millis(5_000));
        assert_eq!(backoff_for(2, CODE_RATE_LIMITED, None), Duration::from_millis(15_000));
        // 服务端 Retry-After 更长 → 取服务端值
        assert_eq!(backoff_for(1, CODE_RATE_LIMITED, Some(8_000)), Duration::from_millis(8_000));
        // 服务端值更短 → 不低于本地基线
        assert_eq!(backoff_for(1, CODE_RATE_LIMITED, Some(500)), Duration::from_millis(5_000));
        // 巨值封顶 30s
        assert_eq!(backoff_for(2, CODE_RATE_LIMITED, Some(120_000)), Duration::from_millis(MAX_BACKOFF_MS));
        // 非限流不乘倍率；Retry-After 仍生效（通用下限语义）
        assert_eq!(backoff_for(1, -32085, Some(2_000)), Duration::from_millis(2_000));
    }

    #[test]
    fn backoff_attempt_index_clamps() {
        // attempt 0（防御）按第 1 次；越界取末项
        assert_eq!(backoff_for(0, -32085, None), Duration::from_millis(1_000));
        assert_eq!(backoff_for(9, -32085, None), Duration::from_millis(3_000));
    }
}
