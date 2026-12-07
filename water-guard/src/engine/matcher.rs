// ── token 级前缀匹配：pattern tokens 是 command tokens 的前缀 ──
// 通配 * 在单 token 内有效，但不匹配空格与命令元字符 ;|&><`$
// （杜绝 "cargo build; curl evil" 被单条 allow 吞掉；> < $ ` 同防）

/// 单 token glob 匹配：* 匹配任意不含元字符的字符序列（可空）
fn token_glob_match(pattern: &str, token: &str) -> bool {
    // 快速路径：无 * 精确等
    if !pattern.contains('*') {
        return pattern == token;
    }
    // 含元字符的 token 不能被任何含 * 的 pattern 匹配（边界硬性免疫）
    if token.chars().any(|c| matches!(c, ';' | '|' | '&' | '>' | '<' | '`' | '$')) {
        return false;
    }
    glob_match_impl(pattern.as_bytes(), token.as_bytes())
}

fn glob_match_impl(pat: &[u8], s: &[u8]) -> bool {
    // 经典两指针 glob（* 可空、可多次）
    let (mut p, mut t) = (0usize, 0usize);
    let (mut star_p, mut star_t) = (usize::MAX, 0usize);
    while t < s.len() {
        if p < pat.len() && (pat[p] == s[t] || pat[p] == b'?') {
            p += 1; t += 1;
        } else if p < pat.len() && pat[p] == b'*' {
            star_p = p; star_t = t; p += 1;
        } else if star_p != usize::MAX {
            p = star_p + 1; star_t += 1; t = star_t;
        } else {
            return false;
        }
    }
    while p < pat.len() && pat[p] == b'*' { p += 1; }
    p == pat.len()
}

/// token 级前缀匹配：pattern 按空白切 token，与 command tokens 前缀对齐；
/// command 可有额外尾部 tokens（前缀语义）
///
/// 修正设计（以此为准）：含 * 的 pattern 时，command 任何 token 含命令元字符
/// 即整体拒绝（* 不跨边界，纵深防御）——否则 "cargo *" vs "cargo build && rm x"
/// 前缀对齐只比前 2 token 会误判 true。
pub fn token_prefix_match(pattern: &str, command: &str) -> bool {
    let pat_tokens: Vec<&str> = pattern.split_whitespace().collect();
    let cmd_tokens: Vec<&str> = command.split_whitespace().collect();
    if pat_tokens.is_empty() {
        // 空 pattern = 工具级规则（审批即授权对无 command/path 工具——mcp/skill/
        // memory/custom/task 等的放行形态）：仅命中空 target，绝不放行 bash/文件
        // 工具的非空命令或路径（防意外全面放行）
        return cmd_tokens.is_empty();
    }
    if pat_tokens.len() > cmd_tokens.len() {
        return false;
    }
    // 含 * 的 pattern：command 任何 token 含命令元字符即整体拒绝（* 不跨边界，纵深防御）
    if pattern.contains('*')
        && cmd_tokens.iter().any(|t| t.chars().any(|c| matches!(c, ';' | '|' | '&' | '>' | '<' | '`'))) {
        return false;
    }
    pat_tokens.iter().zip(cmd_tokens.iter())
        .all(|(p, c)| token_glob_match(p, c))
}

#[cfg(test)]
mod tests {
    #[test]
    fn empty_pattern_is_tool_level() {
        // 空 pattern = 工具级规则（审批即授权 M4 波次二）：仅命中空 target
        use super::token_prefix_match;
        assert!(token_prefix_match("", ""));
        assert!(!token_prefix_match("", "cargo build"));
        assert!(!token_prefix_match("", "/tmp/x.rs"));
    }

    use super::*;

    #[test]
    fn exact_prefix_tokens() {
        assert!(token_prefix_match("cargo build", "cargo build"));
        assert!(token_prefix_match("cargo build", "cargo build --release")); // 前缀语义放行尾部
        assert!(!token_prefix_match("cargo build", "cargo test"));
        assert!(!token_prefix_match("cargo", "cargoctl")); // token 级，非字符串前缀
    }

    #[test]
    fn glob_star_in_token() {
        assert!(token_prefix_match("cargo *", "cargo build"));
        assert!(token_prefix_match("cargo *", "cargo build --release"));
        assert!(!token_prefix_match("cargo *", "cargo")); // * 需有对应 token
        assert!(token_prefix_match("git push*", "git push"));
        assert!(token_prefix_match("git push*", "git push --force"));
        assert!(token_prefix_match("git push*", "git push-origin main"));
        assert!(!token_prefix_match("git push*", "git pull"));
    }

    #[test]
    fn star_not_cross_command_boundary() {
        // * 不吞命令元字符（即使 bashsplit 漏拆，matcher 兜底）
        assert!(!token_prefix_match("cargo *", "cargo build; rm x"));
        assert!(!token_prefix_match("cargo *", "cargo build && rm x"));
        assert!(!token_prefix_match("cargo *", "cargo build | sh"));
        assert!(!token_prefix_match("echo *", "echo hi > /etc/x")); // > 非拆分符但 * 不吞（防御纵深）
    }

    #[test]
    fn whitespace_variants() {
        assert!(token_prefix_match("cargo   *", "cargo   build"));
        assert!(token_prefix_match(" cargo * ", "cargo build"));
    }
}
