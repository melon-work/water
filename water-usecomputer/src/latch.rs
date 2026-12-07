// ── active-session 闩（设计 §3.3 D19：输入资源跨会话仲裁）──
// 输入类工具（click/move/scroll/type/key）在全部校验通过后、临注入前 acquire
//（校验失败不占闩——无上下文/几何变化/越界/未知键等错误不得锁输入资源）：
// - 同会话：续期通过；
// - 他会话持闩且 120s 内有输入：-32181 session_busy（retryable=true）；
// - 他会话持闩超 120s 无输入：自动释放语义——直接接管；
// 截图/displays 不检查也不改闩。sessionId 缺失 → "nosession" 视作同一切面。
// 纯逻辑 + 时间注入（now 由调用方传入）可测超时释放。

use std::sync::Mutex;
use std::time::{Duration, Instant};

/// 持闩无输入自动释放窗口
pub const LATCH_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Debug)]
pub struct InputLatch {
    /// (持闩会话, 最近一次输入时刻)
    held: Mutex<Option<(String, Instant)>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LatchBusy {
    pub holder: String,
}

impl InputLatch {
    pub fn new() -> Self {
        Self { held: Mutex::new(None) }
    }

    /// 输入工具进入（成功即视为本会话持闩并续期）
    pub fn acquire(&self, session: &str, now: Instant) -> Result<(), LatchBusy> {
        let mut g = self.held.lock().unwrap();
        if let Some((holder, since)) = g.as_ref() {
            if holder != session && now.duration_since(*since) < LATCH_TIMEOUT {
                return Err(LatchBusy { holder: holder.clone() });
            }
        }
        *g = Some((session.to_string(), now));
        Ok(())
    }

    /// 当前有效持闩会话（超时视作无主；观测/诊断用，测试面消费）
    #[allow(dead_code)]
    pub fn holder(&self, now: Instant) -> Option<String> {
        let g = self.held.lock().unwrap();
        g.as_ref()
            .filter(|(_, since)| now.duration_since(*since) < LATCH_TIMEOUT)
            .map(|(h, _)| h.clone())
    }
}

impl Default for InputLatch {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 同会话连续通过 + 续期
    #[test]
    fn same_session_passes() {
        let l = InputLatch::new();
        let t0 = Instant::now();
        assert!(l.acquire("s1", t0).is_ok());
        assert!(l.acquire("s1", t0 + Duration::from_secs(10)).is_ok());
        assert!(l.acquire("s1", t0 + Duration::from_secs(500)).is_ok(), "同会话永续期");
        assert_eq!(l.holder(t0 + Duration::from_secs(500)), Some("s1".into()));
    }

    /// 跨会话占用：他会在窗口内 → Busy；占用会话可见
    #[test]
    fn other_session_blocked_in_window() {
        let l = InputLatch::new();
        let t0 = Instant::now();
        l.acquire("s1", t0).unwrap();
        let err = l.acquire("s2", t0 + Duration::from_secs(60)).unwrap_err();
        assert_eq!(err.holder, "s1");
        // 会话身份比较用归一后的 sessionId（nosession 也是一个切面）
        let l2 = InputLatch::new();
        l2.acquire("nosession", t0).unwrap();
        assert!(l2.acquire("nosession", t0 + Duration::from_secs(1)).is_ok());
        assert!(l2.acquire("real-session", t0 + Duration::from_secs(1)).is_err());
    }

    /// 超时释放：120s 无输入 → 他会接管成功；holder() 超时视作无主
    #[test]
    fn timeout_releases() {
        let l = InputLatch::new();
        let t0 = Instant::now();
        l.acquire("s1", t0).unwrap();
        assert!(l.acquire("s2", t0 + LATCH_TIMEOUT - Duration::from_millis(1)).is_err(), "窗口内仍占用");
        assert!(l.acquire("s2", t0 + LATCH_TIMEOUT).is_ok(), "恰 120s（严格 < 判定）即接管");
        assert_eq!(l.holder(t0 + LATCH_TIMEOUT + Duration::from_millis(1)), Some("s2".into()));
        // 无人持闩时 holder None
        let l3 = InputLatch::new();
        assert_eq!(l3.holder(t0), None);
    }
}
