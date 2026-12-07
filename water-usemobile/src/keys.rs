// ── 具名键 → Android KEYCODE 映射（设计 §3.2 mobile_key；键表设计期定稿入 schema 枚举）──
// 纯逻辑零 IO。数组=按序单键（input keyevent 无按键保持语义，每次调用即 down-up，
// v1 不做和弦）；power 仅用于灭屏，唤醒一律用 wakeup（keyevent 26 不具备可靠唤醒语义）。

/// 具名键 → KEYCODE（Android framework KeyEvent 常量值）；未知键 → None（-32197）
pub fn keycode(name: &str) -> Option<i32> {
    Some(match name {
        "back" => 4,
        "home" => 3,
        "recents" => 187, // KEYCODE_APP_SWITCH
        "enter" => 66,
        "menu" => 82,
        "dpad_up" => 19,
        "dpad_down" => 20,
        "dpad_left" => 21,
        "dpad_right" => 22,
        "volume_up" => 24,
        "volume_down" => 25,
        "power" => 26,
        "wakeup" => 224,
        "tab" => 61,
        "del" => 67,
        "escape" => 111,
        _ => return None,
    })
}

/// 支持键表（与 mobile_key.json schema 枚举逐项一致——顺序即 schema 顺序）
pub const SUPPORTED_KEYS: &[&str] = &[
    "back", "home", "recents", "enter", "menu",
    "dpad_up", "dpad_down", "dpad_left", "dpad_right",
    "volume_up", "volume_down", "power", "wakeup",
    "tab", "del", "escape",
];

#[cfg(test)]
mod tests {
    use super::*;

    /// ⑤ KEYCODE 映射全表：值与 Android 常量一致（含 wakeup=224）
    #[test]
    fn keycode_full_table() {
        let expect: &[(&str, i32)] = &[
            ("back", 4),
            ("home", 3),
            ("recents", 187),
            ("enter", 66),
            ("menu", 82),
            ("dpad_up", 19),
            ("dpad_down", 20),
            ("dpad_left", 21),
            ("dpad_right", 22),
            ("volume_up", 24),
            ("volume_down", 25),
            ("power", 26),
            ("wakeup", 224),
            ("tab", 61),
            ("del", 67),
            ("escape", 111),
        ];
        assert_eq!(SUPPORTED_KEYS.len(), expect.len());
        for (name, code) in expect {
            assert_eq!(keycode(name), Some(*code), "{name}");
        }
    }

    /// 未知键名 → None（-32197）；大小写敏感、无别名宽容
    #[test]
    fn keycode_unknown() {
        assert_eq!(keycode("BACK"), None);
        assert_eq!(keycode("ctrl"), None);
        assert_eq!(keycode("f5"), None);
        assert_eq!(keycode(""), None);
        assert_eq!(keycode("space"), None);
    }

    /// 支持键表全量可解析 + 无重复
    #[test]
    fn supported_keys_unique_parseable() {
        for k in SUPPORTED_KEYS {
            assert!(keycode(k).is_some(), "支持键表中的 '{k}' 必须可解析");
        }
        let mut sorted = SUPPORTED_KEYS.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), SUPPORTED_KEYS.len());
    }
}
