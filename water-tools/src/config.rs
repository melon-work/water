// ── 按实现条目开关落盘（贡献化第二批：开关 + 替代实现）──
// #core-config private section "tools"（按 caller=#water-tools 隔离）：
// { "disabled": ["<name>@<contributor>", ...] }——实现条目主键集合。
// 写透纪律：tools/setDisabled 先持久化后改内存（config 是真相源，持久化失败
// 即报错，不做内存/落盘静默分叉）——与 #water-skills config.rs 同范式。

use std::collections::HashSet;
use std::sync::Arc;

use serde_json::{json, Value};

use crate::rpc;
use crate::State;

/// 启动加载开关镜像（config/get；缺失/失败 → 空集 + warn 降级——只读面
/// （tools/list/status）不受影响，setDisabled 写路径仍可落盘）
pub async fn load_disabled(state: &Arc<State>) {
    for attempt in 0..3 {
        tokio::time::sleep(std::time::Duration::from_secs(1 + attempt)).await;
        match rpc::call_plugin_rpc(
            state,
            "#core-config",
            "config/get",
            json!({ "section": "tools", "scope": "private" }),
            5,
        )
        .await
        {
            Ok(v) => {
                let keys = parse_disabled(&v);
                state.registry.load_disabled(keys);
                let trunc = parse_truncation(&v);
                *state.truncation.write().unwrap() = trunc;
                let background = parse_background(&v);
                *state.background_config.write().unwrap() = background;
                return;
            }
            Err(e) => tracing::warn!("#water-tools: 开关镜像加载重试 {}/3: {}", attempt + 1, e),
        }
    }
    tracing::warn!("#water-tools: 开关镜像加载失败——按空集运行（setDisabled 写路径不受影响）");
}

/// 持久化并更新内存镜像（整体覆盖 section；失败返回 Err，registry 不动）。
/// section 同住 truncation 键——写入时携带当前截断配置快照，防整段覆盖丢键
pub async fn set_disabled(state: &Arc<State>, key: &str, disable: bool) -> Result<(), String> {
    let mut next = state.registry.disabled_snapshot();
    if disable {
        next.insert(key.to_string());
    } else {
        next.remove(key);
    }
    let mut value = json!({ "disabled": next.iter().cloned().collect::<Vec<String>>() });
    value["truncation"] = truncation_to_json(&state.truncation.read().unwrap().clone());
    value["maxBackgroundRuntimeSecs"] = json!(
        state
            .background_config
            .read()
            .unwrap()
            .max_background_runtime_secs
    );
    rpc::call_plugin_rpc(
        state,
        "#core-config",
        "config/set",
        json!({ "section": "tools", "scope": "private", "value": value }),
        5,
    )
    .await?;
    // 落盘成功后按计算集装载（不用 set_disabled 单键路径——此处 next 即权威全量）
    state.registry.load_disabled(next);
    Ok(())
}

// ── 截断阈值 tunable（P0 工具截断：策略语义归 agent，执行点在 tools）──
// section "tools" 的 truncation 键；缺省对齐 ZCode 范式（尾部 8KB / read 16KB /
// glob 100 / grep 250）；未知键/形状异常 → 缺省值（与 parse_disabled 同容忍风格）
#[derive(Debug, Clone, PartialEq)]
pub struct TruncationConfig {
    pub bash_tail_bytes: usize,
    pub read_max_bytes: usize,
    pub glob_max: usize,
    pub grep_max_matches: usize,
}

impl Default for TruncationConfig {
    fn default() -> Self {
        Self {
            bash_tail_bytes: 8 * 1024,
            read_max_bytes: 16 * 1024,
            glob_max: 100,
            grep_max_matches: 250,
        }
    }
}

pub fn truncation_to_json(c: &TruncationConfig) -> Value {
    json!({
        "bashTailBytes": c.bash_tail_bytes,
        "readMaxBytes": c.read_max_bytes,
        "globMax": c.glob_max,
        "grepMaxMatches": c.grep_max_matches,
    })
}

/// 非法值（0/非正数/超界）一律回缺省分量——阈值是安全侧参数，不做宽解释
fn parse_truncation(v: &Value) -> TruncationConfig {
    let d = TruncationConfig::default();
    let t = v.get("truncation");
    let get = |key: &str, default: usize, max: usize| -> usize {
        t.and_then(|t| t.get(key))
            .and_then(|x| x.as_u64())
            .map(|n| {
                if n == 0 || n as usize > max {
                    default
                } else {
                    n as usize
                }
            })
            .unwrap_or(default)
    };
    TruncationConfig {
        bash_tail_bytes: get("bashTailBytes", d.bash_tail_bytes, 4 * 1024 * 1024),
        read_max_bytes: get("readMaxBytes", d.read_max_bytes, 1024 * 1024),
        glob_max: get("globMax", d.glob_max, 10_000),
        grep_max_matches: get("grepMaxMatches", d.grep_max_matches, 10_000),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackgroundConfig {
    pub max_background_runtime_secs: u64,
}

impl Default for BackgroundConfig {
    fn default() -> Self {
        Self {
            max_background_runtime_secs: 86400,
        }
    }
}

fn parse_background(v: &Value) -> BackgroundConfig {
    let default = BackgroundConfig::default();
    let secs = v
        .get("maxBackgroundRuntimeSecs")
        .and_then(Value::as_u64)
        .filter(|secs| (1..=86400).contains(secs));
    BackgroundConfig {
        max_background_runtime_secs: secs.unwrap_or(default.max_background_runtime_secs),
    }
}

/// section 值解析 → 开关主键集（容忍缺 key/形状异常——空集降级 + warn）
fn parse_disabled(v: &Value) -> HashSet<String> {
    let mut out = HashSet::new();
    if let Some(arr) = v.get("disabled").and_then(|d| d.as_array()) {
        for k in arr.iter().filter_map(|x| x.as_str()) {
            out.insert(k.to_string());
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_disabled_tolerates_shapes() {
        assert!(
            parse_disabled(&Value::Null).is_empty(),
            "section 缺失（get 返 Null）→ 空集"
        );
        assert!(parse_disabled(&json!({ "disabled": [] })).is_empty());
        let s = parse_disabled(
            &json!({ "disabled": ["read@#water-tools", "grep@#plugin-alt", "read@#water-tools"] }),
        );
        assert_eq!(s.len(), 2);
        assert!(s.contains("read@#water-tools") && s.contains("grep@#plugin-alt"));
        // 形状异常（非字符串元素）→ 忽略异常项不整体失败
        let s = parse_disabled(&json!({ "disabled": ["a@#b", 3, null] }));
        assert_eq!(s.len(), 1);
    }

    #[test]
    fn parse_background_runtime_defaults_and_guards() {
        assert_eq!(parse_background(&Value::Null), BackgroundConfig::default());
        assert_eq!(
            parse_background(&json!({})).max_background_runtime_secs,
            86400
        );
        assert_eq!(
            parse_background(&json!({"maxBackgroundRuntimeSecs": 60})).max_background_runtime_secs,
            60
        );
        for bad in [json!(0), json!(86401), json!("x"), json!(-1)] {
            assert_eq!(
                parse_background(&json!({"maxBackgroundRuntimeSecs": bad})),
                BackgroundConfig::default()
            );
        }
    }

    /// P0 截断阈值：缺省对齐 ZCode 范式；非法值（0/超界/形状异常）回缺省分量
    #[test]
    fn parse_truncation_defaults_and_guards() {
        assert_eq!(parse_truncation(&Value::Null), TruncationConfig::default());
        assert_eq!(parse_truncation(&json!({})), TruncationConfig::default());
        let d = TruncationConfig::default();
        assert_eq!(d.bash_tail_bytes, 8 * 1024);
        assert_eq!(d.read_max_bytes, 16 * 1024);
        assert_eq!(d.glob_max, 100);
        assert_eq!(d.grep_max_matches, 250);

        let c = parse_truncation(&json!({ "truncation": {
            "bashTailBytes": 4096, "readMaxBytes": 32768,
            "globMax": 50, "grepMaxMatches": 500 } }));
        assert_eq!(
            (
                c.bash_tail_bytes,
                c.read_max_bytes,
                c.glob_max,
                c.grep_max_matches
            ),
            (4096, 32768, 50, 500)
        );

        // 0 与超界回缺省；未知键忽略
        let bad = parse_truncation(&json!({ "truncation": {
            "bashTailBytes": 0, "readMaxBytes": 2_000_000,
            "globMax": "x", "unknown": 1 } }));
        assert_eq!(bad, TruncationConfig::default());
        // 往返序列化（set_disabled 写路径携带）
        let j = truncation_to_json(&d);
        assert_eq!(parse_truncation(&json!({ "truncation": j })), d);
    }
}
