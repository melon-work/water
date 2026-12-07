// ── per-skill disable 落盘（未公开的设计文档 §10 #4 已决）──
// #core-config private section "skills"（按 caller=#water-skills 隔离，
// 不占 shared 命名空间）：{ "disabled": ["<skill-name>", ...] }——按名禁用，
// 同名所有来源一并生效（catalog.rs 语义注释）。
// 写透纪律：skills/setDisabled 先持久化后改内存镜像——config 是真相源，
// 持久化失败即报错，不做内存/落盘静默分叉。

use std::collections::HashSet;
use std::sync::Arc;

use serde_json::{json, Value};

use crate::rpc;
use crate::State;

/// 启动加载禁用名单（config/get；缺失/失败 → 空集 + warn 降级——只读面
/// （status/catalog）不受影响，setDisabled 写路径仍可落盘）
pub async fn load_disabled(state: &Arc<State>) {
    for attempt in 0..3 {
        tokio::time::sleep(std::time::Duration::from_secs(1 + attempt)).await;
        match rpc::call_plugin_rpc(
            state, "#core-config", "config/get",
            json!({ "section": "skills", "scope": "private" }), 5,
        ).await {
            Ok(v) => {
                let names = parse_disabled(&v);
                *state.disabled.lock().unwrap() = names;
                return;
            }
            Err(e) => tracing::warn!("禁用名单加载重试 {}/3: {}", attempt + 1, e),
        }
    }
    tracing::warn!("#water-skills: 禁用名单加载失败——按空集运行（setDisabled 写路径不受影响）");
}

/// 持久化并更新内存镜像（整体覆盖 section；失败返回 Err，内存不动）
pub async fn set_disabled(state: &Arc<State>, name: &str, disable: bool) -> Result<(), String> {
    let mut next = state.disabled.lock().unwrap().clone();
    if disable {
        next.insert(name.to_string());
    } else {
        next.remove(name);
    }
    let value = json!({ "disabled": next.iter().cloned().collect::<Vec<String>>() });
    rpc::call_plugin_rpc(
        state, "#core-config", "config/set",
        json!({ "section": "skills", "scope": "private", "value": value }), 5,
    ).await?;
    *state.disabled.lock().unwrap() = next;
    Ok(())
}

/// section 值解析 → 名单（容忍缺 key/形状异常——空集降级 + warn）
fn parse_disabled(v: &Value) -> HashSet<String> {
    let mut out = HashSet::new();
    if let Some(arr) = v.get("disabled").and_then(|d| d.as_array()) {
        for n in arr.iter().filter_map(|x| x.as_str()) {
            out.insert(n.to_string());
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_disabled_tolerates_shapes() {
        assert!(parse_disabled(&Value::Null).is_empty(), "section 缺失（get 返 Null）→ 空集");
        assert!(parse_disabled(&json!({ "disabled": [] })).is_empty());
        let s = parse_disabled(&json!({ "disabled": ["a", "b", "a"], "other": 1 }));
        assert_eq!(s.len(), 2);
        assert!(s.contains("a") && s.contains("b"));
        // 形状异常（非字符串元素）→ 忽略异常项不整体失败
        let s = parse_disabled(&json!({ "disabled": ["a", 3, null] }));
        assert_eq!(s.len(), 1);
    }
}
