// ── 三层规则：项目(.water/rules.toml) / 用户(#core-config private) / 会话(内存) ──
// 项目层按 mtime 热更新；用户层进程内缓存 + upsert/delete 时刷新 + 60s TTL；
// #core-config 不可用时用户层降级为空（fail-closed 语义由分级×姿态兜底）。

use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use dashmap::DashMap;

use crate::engine::matcher::token_prefix_match;
use crate::model::{GuardError, ProjectRulesFile, Rule, RuleLayer};
use crate::rpc;
use crate::State;

const USER_RULES_SECTION: &str = "guard/rules";
const USER_RULES_TTL: Duration = Duration::from_secs(60);

pub struct RulesManager {
    project_cache: DashMap<String, ProjectCache>,
    user_cache: RwLock<(Vec<Rule>, Instant)>,
    session_rules: DashMap<String, Vec<Rule>>,
}

struct ProjectCache {
    mtime: Option<std::time::SystemTime>,
    rules: Vec<Rule>,
    egress_allow: Vec<String>,
}

impl RulesManager {
    pub fn new() -> Self {
        Self {
            project_cache: DashMap::new(),
            user_cache: RwLock::new((Vec::new(), Instant::now() - USER_RULES_TTL * 2)),
            session_rules: DashMap::new(),
        }
    }

    // ── 项目层 ──

    pub fn try_project_rules(&self, root: &str) -> Result<(Vec<Rule>, Vec<String>), GuardError> {
        // 无目录会话（root 空）无项目域：直接空规则——防 Path::new("").join 相对
        // 路径误扫进程 CWD（memory/skills 同款守卫）
        if root.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let path = Path::new(root).join(".water").join("rules.toml");
        let mtime = std::fs::metadata(&path).ok().and_then(|m| m.modified().ok());
        // 缓存命中（mtime 未变）；guard 块内 clone 后 return，不跨 insert 持有
        if let Some(cache) = self.project_cache.get(root) {
            if cache.mtime == mtime {
                return Ok((cache.rules.clone(), cache.egress_allow.clone()));
            }
        }
        let (rules, egress_allow) = if mtime.is_some() {
            let content = std::fs::read_to_string(&path)
                .map_err(|e| GuardError::RulesParse(format!("read {}: {e}", path.display())))?;
            let file: ProjectRulesFile = toml::from_str(&content)
                .map_err(|e| GuardError::RulesParse(format!("{}: {e}", path.display())))?;
            (file.rule, file.egress.allow)
        } else {
            (Vec::new(), Vec::new())
        };
        self.project_cache.insert(root.to_string(), ProjectCache {
            mtime, rules: rules.clone(), egress_allow: egress_allow.clone(),
        });
        Ok((rules, egress_allow))
    }

    /// 项目规则（解析错误降级为空 + warn；严格版经 try_ 供 rules/list 报错）
    pub fn project_rules(&self, root: &str) -> (Vec<Rule>, Vec<String>) {
        match self.try_project_rules(root) {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!("project rules degraded: {}", e);
                (Vec::new(), Vec::new())
            }
        }
    }

    pub fn match_project(&self, root: &str, tool: &str, target: &str) -> Vec<(RuleLayer, Rule)> {
        let (rules, _) = self.project_rules(root);
        rules.into_iter()
            .filter(|r| rule_matches(r, tool, target))
            .map(|r| (RuleLayer::Project, r))
            .collect()
    }

    pub fn egress_allow(&self, root: &str) -> Vec<String> {
        self.project_rules(root).1
    }

    // ── 用户层（#core-config private）──

    pub async fn user_rules(&self, state: &Arc<State>) -> Vec<Rule> {
        {
            let (rules, ts) = &*self.user_cache.read().unwrap();
            if ts.elapsed() < USER_RULES_TTL {
                return rules.clone();
            }
        }
        match rpc::call_config_get(state, USER_RULES_SECTION).await {
            Ok(v) => {
                let rules: Vec<Rule> = serde_json::from_value(v).unwrap_or_default();
                *self.user_cache.write().unwrap() = (rules.clone(), Instant::now());
                rules
            }
            Err(e) => {
                tracing::warn!("user rules load degraded: {}", e);
                *self.user_cache.write().unwrap() = (Vec::new(), Instant::now());
                Vec::new()
            }
        }
    }

    pub async fn upsert_user_rule(&self, state: &Arc<State>, rule: Rule) -> Result<(), GuardError> {
        validate_rule(&rule)?;
        let mut rules = self.user_rules(state).await;
        // 同 tool+pattern 替换
        rules.retain(|r| !(r.tool == rule.tool && r.pattern == rule.pattern));
        rules.push(rule);
        let v = serde_json::to_value(&rules)?;
        rpc::call_config_set(state, USER_RULES_SECTION, v).await
            .map_err(GuardError::Internal)?;
        *self.user_cache.write().unwrap() = (rules, Instant::now());
        Ok(())
    }

    pub async fn delete_user_rule(&self, state: &Arc<State>, tool: &str, pattern: &str) -> Result<(), GuardError> {
        let mut rules = self.user_rules(state).await;
        let before = rules.len();
        rules.retain(|r| !(r.tool == tool && r.pattern == pattern));
        if rules.len() == before {
            return Err(GuardError::RuleValidation(format!("rule not found: {tool} {pattern}")));
        }
        let v = serde_json::to_value(&rules)?;
        rpc::call_config_set(state, USER_RULES_SECTION, v).await
            .map_err(GuardError::Internal)?;
        *self.user_cache.write().unwrap() = (rules, Instant::now());
        Ok(())
    }

    pub fn match_user(&self, rules: &[Rule], tool: &str, target: &str) -> Vec<(RuleLayer, Rule)> {
        rules.iter()
            .filter(|r| rule_matches(r, tool, target))
            .cloned()
            .map(|r| (RuleLayer::User, r))
            .collect()
    }

    // ── 会话层 ──

    pub fn add_session_rule(&self, session_id: &str, rule: Rule) {
        self.session_rules.entry(session_id.to_string()).or_default().push(rule);
    }

    pub fn clear_session(&self, session_id: &str) {
        self.session_rules.remove(session_id);
    }

    pub fn match_session(&self, session_id: &str, tool: &str, target: &str) -> Vec<(RuleLayer, Rule)> {
        self.session_rules.get(session_id)
            .map(|rules| rules.iter()
                .filter(|r| rule_matches(r, tool, target))
                .cloned()
                .map(|r| (RuleLayer::Session, r))
                .collect())
            .unwrap_or_default()
    }
}

/// 规则匹配：tool 精确或 "*"；target 经 token 前缀匹配（bash 子命令/路径均可）
pub fn rule_matches(rule: &Rule, tool: &str, target: &str) -> bool {
    (rule.tool == tool || rule.tool == "*") && token_prefix_match(&rule.pattern, target)
}

/// upsert 校验：tool 非空；pattern 可空——空 = 工具级规则（审批即授权对无
/// command/path 工具的放行形态，仅命中空 target；见 matcher::token_prefix_match）
pub fn validate_rule(rule: &Rule) -> Result<(), GuardError> {
    if rule.tool.is_empty() {
        return Err(GuardError::RuleValidation("tool must be non-empty".into()));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn tool_level_rule_matches_only_empty_target() {
        // 审批即授权（M4 波次二）：空 pattern 工具级规则——命中空 target（注入类
        // 工具），绝不放行 bash/文件工具的非空命令或路径
        use super::*;
        let r = Rule { tool: "mcp_zhipu_web_search".into(), pattern: String::new(),
                       decision: RuleDecision::Allow, justification: None };
        assert!(rule_matches(&r, "mcp_zhipu_web_search", ""));
        assert!(!rule_matches(&r, "mcp_zhipu_web_search", "/tmp/x"));
        let rb = Rule { tool: "bash".into(), pattern: String::new(),
                        decision: RuleDecision::Allow, justification: None };
        assert!(!rule_matches(&rb, "bash", "cargo build"));
    }

    use super::*;
    use crate::model::*;

    fn write_project_rules(dir: &std::path::Path, content: &str) {
        let water = dir.join(".water");
        std::fs::create_dir_all(&water).unwrap();
        std::fs::write(water.join("rules.toml"), content).unwrap();
    }

    #[test]
    fn project_rules_load_and_egress() {
        let tmp = tempfile::tempdir().unwrap();
        write_project_rules(tmp.path(), r#"
[egress]
allow = ["registry.npmjs.org", "*.internal.company.com"]
[[rule]]
tool = "bash"
pattern = "cargo *"
decision = "allow"
"#);
        let mgr = RulesManager::new();
        let (rules, egress) = mgr.project_rules(tmp.path().to_str().unwrap());
        assert_eq!(rules.len(), 1);
        assert_eq!(rules[0].pattern, "cargo *");
        assert_eq!(egress, vec!["registry.npmjs.org", "*.internal.company.com"]);
    }

    #[test]
    fn project_rules_parse_error_line_number() {
        let tmp = tempfile::tempdir().unwrap();
        write_project_rules(tmp.path(), "[[rule]\ntool = ");
        let mgr = RulesManager::new();
        let err = mgr.try_project_rules(tmp.path().to_str().unwrap()).unwrap_err();
        assert!(matches!(err, GuardError::RulesParse(_)));
    }

    #[test]
    fn project_rules_mtime_hot_reload() {
        let tmp = tempfile::tempdir().unwrap();
        write_project_rules(tmp.path(), "[[rule]]\ntool=\"bash\"\npattern=\"a\"\ndecision=\"allow\"\n");
        let mgr = RulesManager::new();
        let (r1, _) = mgr.project_rules(tmp.path().to_str().unwrap());
        assert_eq!(r1.len(), 1);
        std::thread::sleep(std::time::Duration::from_millis(50));
        write_project_rules(tmp.path(), "[[rule]]\ntool=\"bash\"\npattern=\"a\"\ndecision=\"allow\"\n[[rule]]\ntool=\"write\"\npattern=\"*\"\ndecision=\"prompt\"\n");
        let (r2, _) = mgr.project_rules(tmp.path().to_str().unwrap());
        assert_eq!(r2.len(), 2); // mtime 变化触发重载
    }

    #[test]
    fn session_rules_lifecycle() {
        let mgr = RulesManager::new();
        mgr.add_session_rule("s1", Rule { tool: "bash".into(), pattern: "npm *".into(), decision: RuleDecision::Allow, justification: None });
        let hits = mgr.match_session("s1", "bash", "npm install");
        assert_eq!(hits.len(), 1);
        mgr.clear_session("s1");
        assert!(mgr.match_session("s1", "bash", "npm install").is_empty());
    }

    #[test]
    fn match_project_uses_matcher() {
        let tmp = tempfile::tempdir().unwrap();
        write_project_rules(tmp.path(), "[[rule]]\ntool=\"bash\"\npattern=\"cargo *\"\ndecision=\"allow\"\n");
        let mgr = RulesManager::new();
        let hits = mgr.match_project(tmp.path().to_str().unwrap(), "bash", "cargo build --release");
        assert_eq!(hits.len(), 1);
        assert!(mgr.match_project(tmp.path().to_str().unwrap(), "bash", "cargo build; rm x").is_empty()); // * 不跨边界
        assert!(mgr.match_project(tmp.path().to_str().unwrap(), "write", "cargo build").is_empty()); // 工具不匹配
    }
}
