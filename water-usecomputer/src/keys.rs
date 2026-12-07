// ── VK 具名键枚举（跨平台纯逻辑，设计 §3.2 computer_key）──
// keys 枚举 = 支持键表（schema 非开放 string 数组）；未知键 → -32186（附支持清单）。
// enigo::Key 的具体映射归 inject.rs（cfg(windows)），本模块零平台依赖可全平台测试。

/// 具名特殊键（VK 语义：Ctrl+C 任何键盘布局皆正确——字符语义非物理位置码）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpecKey {
    Ctrl, Alt, Shift, Meta, // meta = Windows 键
    Enter, Esc, Tab, Backspace, Delete, Space,
    Up, Down, Left, Right,
    Home, End, PageUp, PageDown, PrintScreen,
    F(u8), // F1..F12
}

/// 解析后的键（字母/数字为 VK 字符键；enigo 侧映射 Key::A..Z / Key::Num0..9）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParsedKey {
    Letter(char),
    Digit(char),
    Special(SpecKey),
}

/// 键名 → ParsedKey；未知/超范围（F13+）→ None（调用方报 -32186 + 支持清单）
pub fn parse_key(name: &str) -> Option<ParsedKey> {
    if name.len() == 1 {
        let c = name.chars().next().unwrap();
        if c.is_ascii_lowercase() {
            return Some(ParsedKey::Letter(c));
        }
        // schema 枚举为小写；宽松接受大写单字母（to_ascii_lowercase 归一）
        if c.is_ascii_uppercase() {
            return Some(ParsedKey::Letter(c.to_ascii_lowercase()));
        }
        if c.is_ascii_digit() {
            return Some(ParsedKey::Digit(c));
        }
        return None;
    }
    let spec = match name {
        "ctrl" => SpecKey::Ctrl,
        "alt" => SpecKey::Alt,
        "shift" => SpecKey::Shift,
        "meta" => SpecKey::Meta,
        "enter" => SpecKey::Enter,
        "esc" => SpecKey::Esc,
        "tab" => SpecKey::Tab,
        "backspace" => SpecKey::Backspace,
        "delete" => SpecKey::Delete,
        "space" => SpecKey::Space,
        "up" => SpecKey::Up,
        "down" => SpecKey::Down,
        "left" => SpecKey::Left,
        "right" => SpecKey::Right,
        "home" => SpecKey::Home,
        "end" => SpecKey::End,
        "pageup" => SpecKey::PageUp,
        "pagedown" => SpecKey::PageDown,
        "printscreen" => SpecKey::PrintScreen,
        _ => {
            // f1..f12
            let rest = name.strip_prefix('f')?;
            let n: u8 = rest.parse().ok()?;
            if (1..=12).contains(&n) {
                SpecKey::F(n)
            } else {
                return None;
            }
        }
    };
    Some(ParsedKey::Special(spec))
}

/// 支持键表（与 computer_key.json schema 枚举逐项一致——顺序即 schema 顺序）
pub const SUPPORTED_KEYS: &[&str] = &[
    "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m",
    "n", "o", "p", "q", "r", "s", "t", "u", "v", "w", "x", "y", "z",
    "0", "1", "2", "3", "4", "5", "6", "7", "8", "9",
    "f1", "f2", "f3", "f4", "f5", "f6", "f7", "f8", "f9", "f10", "f11", "f12",
    "ctrl", "alt", "shift", "meta",
    "enter", "esc", "tab", "backspace", "delete", "space",
    "up", "down", "left", "right",
    "home", "end", "pageup", "pagedown", "printscreen",
];

/// 解析组合键序列；首个未知键 → Err(其名)（附支持清单由调用方拼进错误消息）
pub fn parse_combo(names: &[String]) -> Result<Vec<ParsedKey>, String> {
    names
        .iter()
        .map(|n| parse_key(n).ok_or_else(|| n.clone()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 合法组合：字母+修饰键、功能键、方向键、数字 VK
    #[test]
    fn parse_legal_combo() {
        let names: Vec<String> = ["ctrl", "c"].iter().map(|s| s.to_string()).collect();
        assert_eq!(
            parse_combo(&names).unwrap(),
            vec![ParsedKey::Special(SpecKey::Ctrl), ParsedKey::Letter('c')]
        );
        let names: Vec<String> = ["alt", "shift", "tab"].iter().map(|s| s.to_string()).collect();
        assert_eq!(
            parse_combo(&names).unwrap(),
            vec![
                ParsedKey::Special(SpecKey::Alt),
                ParsedKey::Special(SpecKey::Shift),
                ParsedKey::Special(SpecKey::Tab),
            ]
        );
        assert_eq!(parse_key("f12"), Some(ParsedKey::Special(SpecKey::F(12))));
        assert_eq!(parse_key("f1"), Some(ParsedKey::Special(SpecKey::F(1))));
        assert_eq!(parse_key("printscreen"), Some(ParsedKey::Special(SpecKey::PrintScreen)));
        assert_eq!(parse_key("5"), Some(ParsedKey::Digit('5')));
        assert_eq!(parse_key("z"), Some(ParsedKey::Letter('z')));
        // 大写归一
        assert_eq!(parse_key("C"), Some(ParsedKey::Letter('c')));
    }

    /// 未知键：多字符非枚举、F13+、非 ASCII、空串
    #[test]
    fn parse_unknown_key() {
        assert_eq!(parse_key("ctrlkey"), None);
        assert_eq!(parse_key("f13"), None);
        assert_eq!(parse_key("中"), None);
        assert_eq!(parse_key(""), None);
        assert_eq!(parse_key("ctrl "), None);
        let names: Vec<String> = ["ctrl", "nope"].iter().map(|s| s.to_string()).collect();
        assert_eq!(parse_combo(&names), Err("nope".to_string()));
    }

    /// 支持键表全量自解析（表内容 ↔ parse_key 双向一致——schema 枚举即此表）
    #[test]
    fn supported_keys_all_parseable() {
        // 26 字母 + 10 数字 + 12 功能键 + 4 修饰键 + 6 编辑键 + 4 方向键 + 4 导航键 + PrintScreen
        assert_eq!(SUPPORTED_KEYS.len(), 67);
        for k in SUPPORTED_KEYS {
            assert!(parse_key(k).is_some(), "支持键表中的 '{}' 必须可解析", k);
        }
        // 无重复
        let mut sorted = SUPPORTED_KEYS.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), SUPPORTED_KEYS.len());
    }
}
