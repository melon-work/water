// ── Bash 命令拆分审计：分隔符拆分 / $() 检测 / env 前缀剥离 ──
// 引号与转义保护分隔符；$()/反引号内容不拆但整链标 C 级（静态无法审计内部）。

#[derive(Debug, Clone, PartialEq)]
pub struct SubCommand {
    pub text: String,
    pub has_substitution: bool,
}

pub fn split(cmd: &str) -> Vec<SubCommand> {
    let chars: Vec<char> = cmd.chars().collect();
    let mut subs = Vec::new();
    let mut cur = String::new();
    let mut cur_subst = false;
    let mut in_single = false;
    let mut in_double = false;
    let mut subst_depth = 0usize;
    let mut i = 0;

    fn flush(subs: &mut Vec<SubCommand>, cur: &mut String, subst: &mut bool) {
        let t = cur.trim();
        if !t.is_empty() {
            subs.push(SubCommand { text: t.to_string(), has_substitution: *subst });
        }
        cur.clear();
        *subst = false;
    }

    while i < chars.len() {
        let c = chars[i];
        // 转义（单引号外）：下一字符字面化
        if !in_single && c == '\\' && i + 1 < chars.len() {
            cur.push(c);
            cur.push(chars[i + 1]);
            i += 2;
            continue;
        }
        if in_single {
            if c == '\'' { in_single = false; }
            cur.push(c);
            i += 1;
            continue;
        }
        // 以下均不在单引号内
        if c == '\'' && !in_double {
            in_single = true;
            cur.push(c);
            i += 1;
            continue;
        }
        if c == '"' {
            in_double = !in_double;
            cur.push(c);
            i += 1;
            continue;
        }
        // $() 检测（单引号外，含双引号内）
        if c == '$' && i + 1 < chars.len() && chars[i + 1] == '(' {
            cur_subst = true;
            subst_depth += 1;
            cur.push(c);
            cur.push('(');
            i += 2;
            continue;
        }
        if subst_depth > 0 {
            if c == '(' { subst_depth += 1; }
            if c == ')' { subst_depth -= 1; }
            cur.push(c);
            i += 1;
            continue;
        }
        // 反引号（单引号外）
        if c == '`' {
            cur_subst = true;
            cur.push(c);
            i += 1;
            continue;
        }
        // 分隔符（引号外、替换外）
        if !in_double {
            match c {
                ';' | '|' | '&' => {
                    flush(&mut subs, &mut cur, &mut cur_subst);
                    if (c == '|' || c == '&') && i + 1 < chars.len() && chars[i + 1] == c {
                        i += 1; // 跳过 && / || 第二字符
                    }
                    i += 1;
                    continue;
                }
                _ => {}
            }
        }
        cur.push(c);
        i += 1;
    }
    flush(&mut subs, &mut cur, &mut cur_subst);
    subs
}

fn is_env_assignment(t: &str) -> bool {
    let Some(eq) = t.find('=') else { return false };
    let name = &t[..eq];
    !name.is_empty()
        && name.chars().enumerate().all(|(i, c)| {
            c.is_ascii_alphabetic() || c == '_' || (i > 0 && c.is_ascii_digit())
        })
}

/// 剥离 env 前缀（VAR=val 前缀 / env 命令形式），返回 (envs, 主命令)
pub fn strip_env_prefix(cmd: &str) -> (Vec<String>, String) {
    let tokens: Vec<&str> = cmd.split_whitespace().collect();
    let mut i = 0;
    let mut envs = Vec::new();
    if tokens.first() == Some(&"env") {
        i = 1;
    }
    while i < tokens.len() && is_env_assignment(tokens[i]) {
        envs.push(tokens[i].to_string());
        i += 1;
    }
    (envs, tokens[i..].join(" "))
}

/// 主命令首 token 的 basename（/bin/rm → rm；含 env 剥离；Windows 反斜杠路径）
pub fn main_basename(cmd: &str) -> String {
    let (_envs, main) = strip_env_prefix(cmd);
    let first = main.split_whitespace().next().unwrap_or("");
    first.rsplit(['/', '\\']).next().unwrap_or(first).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn texts(subs: &[SubCommand]) -> Vec<&str> { subs.iter().map(|s| s.text.as_str()).collect() }

    #[test]
    fn split_all_separator_kinds() {
        assert_eq!(texts(&split("a; b && c || d | e")), vec!["a", "b", "c", "d", "e"]);
        assert_eq!(texts(&split("a & b")), vec!["a", "b"]); // 后台符也拆
        assert_eq!(texts(&split("cargo build")), vec!["cargo build"]);
    }

    #[test]
    fn multi_space_variants() {
        assert_eq!(texts(&split("cargo  build;  rm   -rf   x")), vec!["cargo  build", "rm   -rf   x"]);
    }

    #[test]
    fn quotes_protect_separators() {
        assert_eq!(texts(&split("echo 'a;b'")), vec!["echo 'a;b'"]);
        assert_eq!(texts(&split("echo \"a;b\"")), vec!["echo \"a;b\""]);
        assert_eq!(texts(&split("echo 'a|b'; rm x")), vec!["echo 'a|b'", "rm x"]);
    }

    #[test]
    fn escape_protects_separator() {
        assert_eq!(texts(&split(r"echo a\;b")), vec![r"echo a\;b"]);
        assert_eq!(texts(&split(r"echo a\;b; rm x")), vec![r"echo a\;b", "rm x"]);
    }

    #[test]
    fn command_substitution_detected() {
        let subs = split("echo $(rm -rf x)");
        assert_eq!(subs.len(), 1);
        assert!(subs[0].has_substitution);
        let subs2 = split("echo `rm x`");
        assert!(subs2[0].has_substitution);
        // 单引号内 $() 是字面
        let subs3 = split("echo '$(not_subst)'");
        assert!(!subs3[0].has_substitution);
        // 双引号内 $() 仍是替换（shell 语义）
        let subs4 = split("echo \"$(rm x)\"");
        assert!(subs4[0].has_substitution);
        // $() 内的分隔符不拆
        let subs5 = split("echo $(a; b); c");
        assert_eq!(texts(&subs5), vec!["echo $(a; b)", "c"]);
    }

    #[test]
    fn flag_split_and_double_dash() {
        assert_eq!(texts(&split("git --help; rm x")), vec!["git --help", "rm x"]);
        assert_eq!(texts(&split("git log --oneline --all; ls")), vec!["git log --oneline --all", "ls"]);
    }

    #[test]
    fn env_prefix_stripping() {
        let (envs, main) = strip_env_prefix("FOO=bar BAZ=qux rm -rf x");
        assert_eq!(envs, vec!["FOO=bar", "BAZ=qux"]);
        assert_eq!(main, "rm -rf x");
        // env 命令形式
        let (envs2, main2) = strip_env_prefix("env FOO=bar rm x");
        assert_eq!(envs2, vec!["FOO=bar"]);
        assert_eq!(main2, "rm x");
        // env 无赋值参数（env rm x：env 后直接是命令）
        let (_e, main3) = strip_env_prefix("env rm x");
        assert_eq!(main3, "rm x");
        // 无前缀
        let (envs4, main4) = strip_env_prefix("cargo build");
        assert!(envs4.is_empty());
        assert_eq!(main4, "cargo build");
    }

    #[test]
    fn basename_of_first_token() {
        assert_eq!(main_basename("/bin/rm -rf x"), "rm");
        assert_eq!(main_basename("rm -rf x"), "rm");
        assert_eq!(main_basename("C:\\tools\\rg.exe foo"), "rg.exe");
        assert_eq!(main_basename("FOO=bar /usr/bin/git status"), "git");
    }
}
