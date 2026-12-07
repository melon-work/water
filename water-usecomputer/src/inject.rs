// ── 输入注入（设计 §3.3：enigo 上游 0.6.x crates.io，勿用 git fork）──
// cfg(windows|linux)：mouse_move/button(click)/scroll/text(unicode 直发)/组合键（VK 具名键，
// 按序按下逆序释放）；进程启动即 SetProcessDpiAwarenessContext(PER_MONITOR_AWARE_V2)
//（绝对坐标注入必须工作在物理像素系）。
// cfg(其他平台)：全量 UnsupportedPlatform 桩（-32187）。enigo 双平台同 API（Win SendInput / X11 XTEST）。
// 每次注入新建 Enigo 实例（无跨调用状态；release_keys_when_dropped 自动释放滞留键）。

/// 鼠标键（computer_click 的 button 参数，schema 枚举 left/middle/right）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MouseBtn {
    Left,
    Middle,
    Right,
}

impl MouseBtn {
    pub fn parse(v: Option<&str>) -> Option<Self> {
        match v {
            None | Some("left") => Some(MouseBtn::Left),
            Some("middle") => Some(MouseBtn::Middle),
            Some("right") => Some(MouseBtn::Right),
            Some(_) => None,
        }
    }
}

/// 平台错误串（exec.rs 统一映射 -32185 injection_failed / -32187 unsupported_platform）
pub type InjectResult = Result<(), String>;

#[cfg(any(windows, target_os = "linux"))]
mod imp {
    use enigo::{
        Button, Coordinate, Direction, Enigo, Key, Keyboard, Mouse, Settings,
    };

    use super::InjectResult;
    use crate::keys::{ParsedKey, SpecKey};

    fn enigo() -> Result<Enigo, String> {
        Enigo::new(&Settings::default()).map_err(|e| format!("enigo 初始化失败: {e}"))
    }

    /// 绝对坐标移动（虚拟屏物理像素——DPI awareness 由 set_dpi_awareness 保证物理系）
    pub fn mouse_move(x: i32, y: i32) -> InjectResult {
        let mut e = enigo()?;
        e.move_mouse(x, y, Coordinate::Abs).map_err(|err| format!("move_mouse({x},{y}): {err}"))
    }

    /// 点击（button × count 次；count=2 即双击）
    pub fn mouse_click(button: super::MouseBtn, count: u8) -> InjectResult {
        let btn = match button {
            super::MouseBtn::Left => Button::Left,
            super::MouseBtn::Middle => Button::Middle,
            super::MouseBtn::Right => Button::Right,
        };
        let mut e = enigo()?;
        for _ in 0..count.max(1) {
            e.button(btn, Direction::Click).map_err(|err| format!("button({btn:?}): {err}"))?;
        }
        Ok(())
    }

    /// 滚动（正 dy=内容向下滚，正 dx=内容向右滚——enigo 语义同向，直接透传）
    pub fn mouse_scroll(dx: i32, dy: i32) -> InjectResult {
        let mut e = enigo()?;
        if dx != 0 {
            e.scroll(dx, enigo::Axis::Horizontal).map_err(|err| format!("scroll_x({dx}): {err}"))?;
        }
        if dy != 0 {
            e.scroll(dy, enigo::Axis::Vertical).map_err(|err| format!("scroll_y({dy}): {err}"))?;
        }
        Ok(())
    }

    /// unicode 文本直发（天然过 IME，任意布局）
    pub fn type_text(text: &str) -> InjectResult {
        let mut e = enigo()?;
        e.text(text).map_err(|err| format!("text: {err}"))
    }

    /// 组合键：keys 按序按下、逆序释放（[ctrl, c] = Ctrl+C 字符语义，任何布局皆对）
    pub fn key_combo(keys: &[ParsedKey]) -> InjectResult {
        let ks: Vec<Key> = keys.iter().map(enigo_key).collect::<Result<_, String>>()?;
        let mut e = enigo()?;
        for k in &ks {
            e.key(*k, Direction::Press).map_err(|err| format!("key({k:?}) down: {err}"))?;
        }
        for k in ks.iter().rev() {
            e.key(*k, Direction::Release).map_err(|err| format!("key({k:?}) up: {err}"))?;
        }
        Ok(())
    }

    /// 内部键 → enigo Key（VK 具名键映射；构造失败=内部错误）
    fn enigo_key(k: &ParsedKey) -> Result<Key, String> {
        // 字母/数字走 Key::Unicode(char)：跨平台唯一通用形（Win 侧经 VkKeyScEx 映射 VK，
        // X11 侧经 xkeysym——组合键语义=当前布局会打出该字符的键，两平台一致）
        Ok(match k {
            ParsedKey::Letter(c) | ParsedKey::Digit(c) => Key::Unicode(*c),
            ParsedKey::Special(s) => match s {
                SpecKey::Ctrl => Key::Control,
                SpecKey::Alt => Key::Alt,
                SpecKey::Shift => Key::Shift,
                SpecKey::Meta => Key::Meta,
                SpecKey::Enter => Key::Return,
                SpecKey::Esc => Key::Escape,
                SpecKey::Tab => Key::Tab,
                SpecKey::Backspace => Key::Backspace,
                SpecKey::Delete => Key::Delete,
                SpecKey::Space => Key::Space,
                SpecKey::Up => Key::UpArrow,
                SpecKey::Down => Key::DownArrow,
                SpecKey::Left => Key::LeftArrow,
                SpecKey::Right => Key::RightArrow,
                SpecKey::Home => Key::Home,
                SpecKey::End => Key::End,
                SpecKey::PageUp => Key::PageUp,
                SpecKey::PageDown => Key::PageDown,
                SpecKey::PrintScreen => Key::PrintScr,
                SpecKey::F(n) => {
                    let fns: [fn() -> Key; 12] = [
                        || Key::F1, || Key::F2, || Key::F3, || Key::F4, || Key::F5, || Key::F6,
                        || Key::F7, || Key::F8, || Key::F9, || Key::F10, || Key::F11, || Key::F12,
                    ];
                    let i = usize::from(*n).checked_sub(1).ok_or("内部错误：F 键序号")?;
                    fns[i]()
                }
            },
        })
    }

}

/// 进程启动即设 PER_MONITOR_AWARE_V2（设计 §3.3：绝对坐标注入必须物理像素系）。
/// Windows 专属；失败仅告警（旧系统降级不改行为正确性——枚举/BitBlt 同进程同 DPI 系）。

#[cfg(any(windows, target_os = "linux"))]
pub use imp::{key_combo, mouse_click, mouse_move, mouse_scroll, type_text};

/// DPI awareness（Windows 专属；Linux/X11 无系统 DPI 虚拟化，坐标即像素）
#[cfg(windows)]
pub fn set_dpi_awareness() -> bool {
    use windows::Win32::UI::HiDpi::{
        SetProcessDpiAwarenessContext, DPI_AWARENESS_CONTEXT_PER_MONITOR_AWARE_V2,
    };
    unsafe { SetProcessDpiAwarenessContext(DPI_AWARENESS_CONTEXT_PER_MONITOR_AWARE_V2).is_ok() }
}

/// 其他平台（mac 等）桩：注入面全量不支持（调用方映射 -32187）。
/// set_dpi_awareness 桩在 Linux 无调用点（main.rs 调用处 cfg(windows)）——仅保形状对称。
#[cfg(not(windows))]
#[allow(dead_code)]
pub fn set_dpi_awareness() -> bool {
    false
}
#[cfg(not(any(windows, target_os = "linux")))]
pub fn mouse_move(_x: i32, _y: i32) -> InjectResult {
    Err("unsupported_platform".into())
}
#[cfg(not(any(windows, target_os = "linux")))]
pub fn mouse_click(_b: MouseBtn, _c: u8) -> InjectResult {
    Err("unsupported_platform".into())
}
#[cfg(not(any(windows, target_os = "linux")))]
pub fn mouse_scroll(_dx: i32, _dy: i32) -> InjectResult {
    Err("unsupported_platform".into())
}
#[cfg(not(any(windows, target_os = "linux")))]
pub fn type_text(_t: &str) -> InjectResult {
    Err("unsupported_platform".into())
}
#[cfg(not(any(windows, target_os = "linux")))]
pub fn key_combo(_k: &[crate::keys::ParsedKey]) -> InjectResult {
    Err("unsupported_platform".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// MouseBtn 解析（schema 枚举对齐；缺省 left）
    #[test]
    fn mouse_btn_parse() {
        assert_eq!(MouseBtn::parse(None), Some(MouseBtn::Left));
        assert_eq!(MouseBtn::parse(Some("left")), Some(MouseBtn::Left));
        assert_eq!(MouseBtn::parse(Some("middle")), Some(MouseBtn::Middle));
        assert_eq!(MouseBtn::parse(Some("right")), Some(MouseBtn::Right));
        assert_eq!(MouseBtn::parse(Some("side")), None);
    }
}
