// ── per-serial 输入闩（设计 §3.3 D11：同 serial 输入工具跨会话互斥）──
// 输入类工具（tap/swipe/text/key）在全部校验通过后、临注入前 acquire
//（校验失败不占闩）：
// - 同会话：续期通过；
// - 他会话持闩且 120s 内有输入：-32194 session_busy（retryable=true）；
// - 他会话持闩超 120s 无输入：自动释放语义——直接接管；
// - 不同 serial 互不干扰（较 usecomputer 插件级闩细化——多设备并行）。
// 截图/devices/uiDump 不检查也不改闩。sessionId 缺失 → "nosession" 视作同一切面。
// 纯逻辑 + 时间注入（now 由调用方传入）可测超时释放。

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// 持闩无输入自动释放窗口
pub const LATCH_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Debug, Default)]
pub struct InputLatch {
    /// serial → (持闩会话, 最近一次输入时刻)
    held: Mutex<HashMap<String, (String, Instant)>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LatchBusy {
    pub serial: String,
    pub holder: String,
}

impl InputLatch {
    pub fn new() -> Self {
        Self::default()
    }

    /// 输入工具进入指定 serial（成功即视为本会话持闩并续期）
    pub fn acquire(&self, serial: &str, session: &str, now: Instant) -> Result<(), LatchBusy> {
        let mut g = self.held.lock().unwrap();
        if let Some((holder, since)) = g.get(serial) {
            if holder != session && now.duration_since(*since) < LATCH_TIMEOUT {
                return Err(LatchBusy { serial: serial.to_string(), holder: holder.clone() });
            }
        }
        g.insert(serial.to_string(), (session.to_string(), now));
        Ok(())
    }

    /// 当前有效持闩会话（超时视作无主；观测/诊断用，测试面消费）
    #[allow(dead_code)]
    pub fn holder(&self, serial: &str, now: Instant) -> Option<String> {
        let g = self.held.lock().unwrap();
        g.get(serial)
            .filter(|(_, since)| now.duration_since(*since) < LATCH_TIMEOUT)
            .map(|(h, _)| h.clone())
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
        assert!(l.acquire("usb1", "s1", t0).is_ok());
        assert!(l.acquire("usb1", "s1", t0 + Duration::from_secs(10)).is_ok());
        assert!(l.acquire("usb1", "s1", t0 + Duration::from_secs(500)).is_ok(), "同会话永续期");
        assert_eq!(l.holder("usb1", t0 + Duration::from_secs(500)), Some("s1".into()));
    }

    /// 跨会话占用：他会在窗口内 → Busy（-32194）；nosession 也是一个切面
    #[test]
    fn other_session_blocked_in_window() {
        let l = InputLatch::new();
        let t0 = Instant::now();
        l.acquire("usb1", "s1", t0).unwrap();
        let err = l.acquire("usb1", "s2", t0 + Duration::from_secs(60)).unwrap_err();
        assert_eq!(err.holder, "s1");
        assert_eq!(err.serial, "usb1");
        let l2 = InputLatch::new();
        l2.acquire("usb1", "nosession", t0).unwrap();
        assert!(l2.acquire("usb1", "nosession", t0 + Duration::from_secs(1)).is_ok());
        assert!(l2.acquire("usb1", "real-session", t0 + Duration::from_secs(1)).is_err());
    }

    /// 异 serial 互不干扰（D11：多设备并行）
    #[test]
    fn different_serials_independent() {
        let l = InputLatch::new();
        let t0 = Instant::now();
        l.acquire("usb1", "s1", t0).unwrap();
        assert!(l.acquire("tcp1:5555", "s2", t0 + Duration::from_secs(1)).is_ok(), "异 serial 不互斥");
        assert!(l.acquire("tcp1:5555", "s3", t0 + Duration::from_secs(2)).is_err());
        assert!(l.acquire("usb1", "s1", t0 + Duration::from_secs(2)).is_ok(), "serial 间状态独立");
        assert_eq!(l.holder("nope", t0), None, "未触碰 serial 无主");
    }

    /// 闲时 120s 自动释放：窗口内仍占用、恰 120s 接管成功
    #[test]
    fn timeout_releases() {
        let l = InputLatch::new();
        let t0 = Instant::now();
        l.acquire("usb1", "s1", t0).unwrap();
        assert!(l.acquire("usb1", "s2", t0 + LATCH_TIMEOUT - Duration::from_millis(1)).is_err());
        assert!(l.acquire("usb1", "s2", t0 + LATCH_TIMEOUT).is_ok(), "恰 120s（严格 < 判定）即接管");
        assert_eq!(l.holder("usb1", t0 + LATCH_TIMEOUT + Duration::from_millis(1)), Some("s2".into()));
    }
}
