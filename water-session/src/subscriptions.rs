// ── 会话订阅内核（M1a：详情集合订阅 + epoch；M1b：列表 viewKey 订阅；
//    未公开的设计文档
//    §3/§5.1/§5.2/§5.3/§8.3）──
//
// 订阅语义归 #water-session 自持（决策 1）：核心框架只提供认证后的客户端
// source、通用 target 路由及 client/disconnected 生命周期。两类订阅共享
// 数值订阅句柄规则（§5.1），但生命周期独立（决策 2）：详情集合替换不影响
// 列表订阅，反之亦然。

use std::collections::HashSet;
use std::sync::Arc;

use dashmap::mapref::entry::Entry;
use melon_protocol::entity::is_client_entity;
use serde_json::{json, Value};

use crate::protocol::SessionError;
use crate::State;

/// JavaScript Number.MAX_SAFE_INTEGER（2^53-1）：subscriptionId 上限（§5.1——
/// 客户端以设备/账号级持久化计数器发号，为兼容 JS JSON number 限定该区间）
pub const JS_SAFE_MAX: u64 = 9_007_199_254_740_991;

/// 客户端详情订阅槽（§5.2）：每客户端**唯一**一份完整目标集合，每次
/// subscribe 整体替换；集合可包含任意多个会话，空集合 = 清空。不提供逐会话
/// subscribe/unsubscribe。
#[derive(Debug, Clone)]
pub struct DetailSub {
    pub subscription_id: u64,
    pub session_ids: HashSet<String>,
}

// ── 列表订阅槽（未公开的设计文档 §5.3）──
// 键 (clientId, viewKey)，值 { subscription_id, root 三态过滤 }；与详情槽
// 独立生命周期，详情集合替换不影响列表订阅（§4 决策 2）。列表事件由
// projection.rs 的单一列表投影所有者产出（本模块只管槽）。

/// 列表 root 三态过滤（§5.3）：params.rootPath 键缺省或 null → All（全部）；
/// `""` → NoRoot（仅无目录会话）；非空字符串 → Root（仅该 rootPath）。
/// 订阅后过滤条件固定在该 subscriptionId——快照与审批不再另传一份可能
/// 不一致的 rootPath，也不从客户端当前 workspace 反推。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RootFilter {
    All,
    NoRoot,
    Root(String),
}

impl RootFilter {
    /// 从 subscribe params 解析三态（null 与键缺省同义；非字符串非 null 为
    /// 非法形态 → InvalidConfig，不静默回落 All）
    pub fn from_params(params: &Value) -> Result<RootFilter, SessionError> {
        match params.get("rootPath") {
            None | Some(Value::Null) => Ok(RootFilter::All),
            Some(v) => match v.as_str() {
                Some("") => Ok(RootFilter::NoRoot),
                Some(r) => Ok(RootFilter::Root(r.to_string())),
                None => Err(SessionError::InvalidConfig(
                    "rootPath 必须是字符串（缺省/null=全部，空串=仅无目录，非空=仅该目录）".into())),
            },
        }
    }

    /// 过滤口径：与 MetaStore.list 同为**精确字符串匹配**（§6.3——沿用同一
    /// 过滤函数语义，不暗中引入另一套 workspace 规范化规则）
    pub fn matches(&self, root_path: &str) -> bool {
        match self {
            RootFilter::All => true,
            RootFilter::NoRoot => root_path.is_empty(),
            RootFilter::Root(r) => root_path == r,
        }
    }
}

/// 客户端列表订阅槽：每 (clientId, viewKey) 一份——同一客户端可同时持有
/// 多个列表视图（各自 viewKey、各自过滤）。
#[derive(Debug, Clone)]
pub struct ListSub {
    pub subscription_id: u64,
    pub root_filter: RootFilter,
}

/// viewKey 解析：必填非空字符串（前端列表控制器稳定标识，移动端句柄固定
/// 创建设备 target 后按该键退订）
pub(crate) fn parse_view_key(params: &Value) -> Result<String, SessionError> {
    params.get("viewKey").and_then(Value::as_str).filter(|s| !s.is_empty())
        .map(String::from)
        .ok_or_else(|| SessionError::InvalidConfig(
            "viewKey 必填（非空字符串，前端列表控制器标识）".into()))
}

/// session/list/subscribe（§5.3）：数值矩阵与详情槽一致（§5.1）——对
/// (clientId, viewKey) 槽：无槽接受任意合法 id；大者替换；同 id 同参幂等；
/// 同 id 异参 SubscriptionIdConflict（current 内嵌）；小者 StaleSubscription
///（current 内嵌）；两种失败均不动现有槽。**幂等比较须含 root_filter**
///（viewKey 已在槽键内，天然参与）。
pub fn apply_list_subscribe(
    state: &Arc<State>,
    source: Option<String>,
    params: Value,
) -> Result<Value, SessionError> {
    let client = client_source(&source)?;
    let subscription_id = parse_subscription_id(&params)?;
    let view_key = parse_view_key(&params)?;
    let root_filter = RootFilter::from_params(&params)?;
    let key = (client.to_string(), view_key.clone());
    match state.list_subs.entry(key) {
        Entry::Vacant(e) => {
            e.insert(ListSub { subscription_id, root_filter });
        }
        Entry::Occupied(mut e) => {
            let cur = e.get();
            if subscription_id < cur.subscription_id {
                return Err(SessionError::StaleSubscription(cur.subscription_id));
            }
            if subscription_id == cur.subscription_id {
                if cur.root_filter == root_filter {
                    // 幂等重试：同 id 同过滤，回显当前槽
                } else {
                    return Err(SessionError::SubscriptionIdConflict(cur.subscription_id));
                }
            } else {
                e.insert(ListSub { subscription_id, root_filter });
            }
        }
    }
    Ok(json!({
        "viewKey": view_key,
        "subscriptionId": subscription_id,
        "epoch": state.epoch,
    }))
}

/// 列表订阅读取校验（§5.1/§5.3）：snapshot/approvals 携带 subscriptionId 时
/// 校验该 (source, viewKey) 槽——无槽（含非客户端 source，current=0）或 id
/// 不匹配 → StaleSubscription（current 内嵌）。通过则返回该槽的 root 过滤：
/// 快照与审批共用同一过滤口径（订阅后固定，不另传 rootPath）。
pub fn validate_list_slot(
    state: &State,
    source: &Option<String>,
    view_key: &str,
    subscription_id: u64,
) -> Result<RootFilter, SessionError> {
    let slot = source.as_deref().filter(|s| is_client_entity(s))
        .and_then(|c| state.list_subs.get(&(c.to_string(), view_key.to_string())));
    match slot {
        Some(sub) if sub.subscription_id == subscription_id => Ok(sub.root_filter.clone()),
        Some(sub) => Err(SessionError::StaleSubscription(sub.subscription_id)),
        None => Err(SessionError::StaleSubscription(0)),
    }
}

/// session/list/unsubscribe（§5.3）：槽存在且 id **匹配**才删——迟到退订
/// 不得误删新订阅（id 不匹配说明更大 id 的新订阅已在槽上；无槽=从未订阅
/// 或已清理）；两种情况均幂等返回 {ok:true}。
pub fn apply_list_unsubscribe(
    state: &Arc<State>,
    source: Option<String>,
    params: Value,
) -> Result<Value, SessionError> {
    let client = client_source(&source)?;
    let subscription_id = parse_subscription_id(&params)?;
    let view_key = parse_view_key(&params)?;
    state.list_subs.remove_if(
        &(client.to_string(), view_key),
        |_, sub| sub.subscription_id == subscription_id,
    );
    Ok(json!({ "ok": true }))
}

/// 订阅者来源校验（§5.1）：source 必须存在且为客户端实体——无 `#` 前缀的
/// WS/TCP 登录用户名（含 tunnel 绑定的本地账号）、`#client-*`（stdio 桌面）
/// 或 `#key-*`（未授权连接占位）。插件 source（如 #water-agent）与缺失
/// source 一律 InvalidConfig，不得静默 ok 却未登记。
fn client_source(source: &Option<String>) -> Result<&str, SessionError> {
    match source.as_deref() {
        Some(s) if is_client_entity(s) => Ok(s),
        Some(s) => Err(SessionError::InvalidConfig(format!(
            "订阅来源不是客户端实体（须为认证客户端 source）: {s}"))),
        None => Err(SessionError::InvalidConfig("订阅缺少认证 source".into())),
    }
}

/// subscriptionId 解析：必须存在且为 1..=JS_SAFE_MAX 的整数（负数/浮点/
/// 字符串/越界均 InvalidConfig -32112）。getTimeline 携带该参数时同口径复用
pub(crate) fn parse_subscription_id(params: &Value) -> Result<u64, SessionError> {
    let bad = || SessionError::InvalidConfig(format!(
        "subscriptionId 必须是 1..={JS_SAFE_MAX} 的整数"));
    let raw = params.get("subscriptionId").ok_or_else(bad)?;
    let id = raw.as_u64().ok_or_else(bad)?;
    if id < 1 || id > JS_SAFE_MAX {
        return Err(bad());
    }
    Ok(id)
}

/// 集合规范化：去重（HashSet）+ 排序输出（响应回显与幂等比较的稳定形态）
fn sorted_ids(set: &HashSet<String>) -> Vec<String> {
    let mut v: Vec<String> = set.iter().cloned().collect();
    v.sort();
    v
}

/// session/detail/subscribe（§5.2）：声明该客户端当前需要的完整详情集合。
///
/// 原子比较替换（§5.1）——对 clientId 槽：
/// - 无槽 → 接受任意合法 id；
/// - id > 当前 → 整体替换（A→B 同时退订 A 订阅 B）；
/// - id == 当前且集合相同 → 幂等 ok（回显 epoch 与规范化集合）；
/// - id == 当前但集合不同 → SubscriptionIdConflict（current 内嵌）；
/// - id < 当前 → StaleSubscription（current 内嵌）；两种失败均不动现有槽。
///
/// 新集合先整体校验：任一会话不存在或 state=deleted → SessionNotFound
///（消息含该 id），旧槽原样保留，禁止静默部分成功。
pub fn apply_detail_subscribe(
    state: &Arc<State>,
    source: Option<String>,
    params: Value,
) -> Result<Value, SessionError> {
    let client = client_source(&source)?;
    let subscription_id = parse_subscription_id(&params)?;
    let raw = params.get("sessionIds").ok_or_else(|| SessionError::InvalidConfig(
        "sessionIds 必填（字符串数组，可为空 = 清空全部详情订阅）".into()))?;
    let arr = raw.as_array().ok_or_else(|| SessionError::InvalidConfig(
        "sessionIds 必须是字符串数组".into()))?;
    let mut session_ids: HashSet<String> = HashSet::with_capacity(arr.len());
    for v in arr {
        let s = v.as_str().ok_or_else(|| SessionError::InvalidConfig(
            "sessionIds 必须是字符串数组".into()))?;
        session_ids.insert(s.to_string());
    }
    // DashMap entry 原子比较替换（单 shard 锁内完成判定与写入）。会话有效性
    // 校验在 shard 锁**内**重做：与 delete 的 remove_session_from_all（同锁族）
    // 互斥——锁外校验存在"校验通过→delete 清理→写入含已删会话"的 TOCTOU 窗口；
    // 锁内校验后无论交错如何，要么看到 deleted 整体拒绝，要么写入后 delete 的
    // 清理会等到本锁释放再剥离该 id。meta RwLock 与 shard 锁无嵌套反向（delete
    // 不持 meta 取 shard），无死锁风险。
    let entry = state.detail_subs.entry(client.to_string());
    for sid in &session_ids {
        let valid = state.meta.get(sid)
            .map(|m| m.state != "deleted")
            .unwrap_or(false);
        if !valid {
            return Err(SessionError::SessionNotFound(format!(
                "详情集合包含不可订阅会话（不存在或已删除）: {sid}")));
        }
    }
    // 回显集合（幂等分支与写入后等价：同 id 时集合相等已判定；先算后移）
    let echoed = sorted_ids(&session_ids);
    match entry {
        Entry::Vacant(e) => {
            e.insert(DetailSub { subscription_id, session_ids });
        }
        Entry::Occupied(mut e) => {
            let cur = e.get();
            if subscription_id < cur.subscription_id {
                return Err(SessionError::StaleSubscription(cur.subscription_id));
            }
            if subscription_id == cur.subscription_id {
                if cur.session_ids == session_ids {
                    // 幂等重试：回显当前槽（echoed 与其规范化形态相同）
                } else {
                    return Err(SessionError::SubscriptionIdConflict(cur.subscription_id));
                }
            } else {
                e.insert(DetailSub { subscription_id, session_ids });
            }
        }
    }
    Ok(json!({
        "subscriptionId": subscription_id,
        "sessionIds": echoed,
        "epoch": state.epoch,
    }))
}

/// 详情订阅快照读取校验（§5.1/§5.2）：getTimeline 携带 subscriptionId 时，
/// 校验该 source 的详情槽——无槽 / id 不匹配 / 目标 sessionId 不在集合内 →
/// StaleSubscription（current 内嵌，无槽 current=0）。仅客户端 source 校验；
/// 插件 caller 不带该参数（不带时本函数不被调用）不受影响。
pub fn validate_timeline_subscription(
    state: &State,
    source: Option<&str>,
    session_id: &str,
    subscription_id: u64,
) -> Result<(), SessionError> {
    let Some(src) = source.filter(|s| is_client_entity(s)) else {
        return Ok(()); // 非客户端/无 source 不做订阅校验（内部消费者兼容）
    };
    let valid = match state.detail_subs.get(src) {
        Some(sub) => {
            sub.subscription_id == subscription_id && sub.session_ids.contains(session_id)
        }
        None => false,
    };
    if valid {
        Ok(())
    } else {
        let current = state.detail_subs.get(src)
            .map(|sub| sub.subscription_id)
            .unwrap_or(0);
        Err(SessionError::StaleSubscription(current))
    }
}

/// 详情集合包含该会话的客户端（直发目标，§8.1：Frame.target=clientId）
pub fn subscribers_of(state: &State, session_id: &str) -> Vec<String> {
    state.detail_subs.iter()
        .filter(|e| e.value().session_ids.contains(session_id))
        .map(|e| e.key().clone())
        .collect()
}

/// 会话删除后置（§5.2）：先让调用方把 deleted 事件直发给现有订阅者，再仅从
/// 各详情集合移除该 sessionId（槽与 subscription_id 保留——后续整体替换与
/// 读取比较仍按最新声明执行；其他客户端订阅不受影响）
pub fn remove_session_from_all(state: &State, session_id: &str) {
    for mut e in state.detail_subs.iter_mut() {
        e.session_ids.remove(session_id);
    }
}

/// client/disconnected（§8.3）：该 routing_id 已从 ClientManager 完全离场，
/// 同时清理其详情订阅槽与全部列表订阅槽（幂等——重复通知/缺 id 安全忽略）。
/// params 形如 {"id": ...}。
pub fn handle_client_disconnected(state: &State, params: &Value) {
    let Some(id) = params.get("id").and_then(Value::as_str) else {
        tracing::debug!("#water-session: client/disconnected 缺 id 字段，忽略");
        return;
    };
    if state.detail_subs.remove(id).is_some() {
        tracing::info!("#water-session: 客户端 {id} 断连，详情订阅槽已清理");
    }
    let before = state.list_subs.len();
    state.list_subs.retain(|(client, _), _| client != id);
    if state.list_subs.len() != before {
        tracing::info!("#water-session: 客户端 {id} 断连，{} 个列表订阅槽已清理",
            before - state.list_subs.len());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_state(tag: &str) -> Arc<State> {
        let (tx, _rx) = tokio::sync::mpsc::channel(16);
        let dir = std::env::temp_dir().join(format!(
            "water-session-listsub-{}-{}", std::process::id(), tag));
        std::fs::create_dir_all(&dir).unwrap();
        Arc::new(State::new(tx, dir))
    }

    fn slot_filter(st: &Arc<State>, client: &str, view: &str) -> RootFilter {
        st.list_subs.get(&(client.to_string(), view.to_string()))
            .unwrap_or_else(|| panic!("应有 ({client},{view}) 列表槽"))
            .root_filter.clone()
    }

    // 数值矩阵（§5.1 同详情）：无槽任意/大者替换/同 ID 同参幂等/同 ID 异参
    // conflict（幂等比较含 root_filter）/小者 stale；多 viewKey 独立；
    // rootPath 三态解析与非法形态
    #[tokio::test]
    async fn list_subscribe_matrix_multi_viewkey_and_filter_parse() {
        let st = make_state("matrix");

        // 无槽 → 接受任意合法 id；rootPath 键缺省 → All
        let r = apply_list_subscribe(&st, Some("alice".into()), json!({
            "viewKey": "water-sessions", "subscriptionId": 10,
        })).unwrap();
        assert_eq!(r["viewKey"], json!("water-sessions"));
        assert_eq!(r["subscriptionId"], json!(10));
        assert_eq!(r["epoch"], json!(st.epoch));
        assert_eq!(slot_filter(&st, "alice", "water-sessions"), RootFilter::All);

        // 同 id 同参（rootPath 均缺省 All）→ 幂等 ok
        apply_list_subscribe(&st, Some("alice".into()), json!({
            "viewKey": "water-sessions", "subscriptionId": 10,
        })).unwrap();

        // 同 id 异参（rootPath 显式 null=All vs 缺省 All 同参幂等；改显式 root
        // 才是异参）→ 先验证 null 等价缺省
        apply_list_subscribe(&st, Some("alice".into()), json!({
            "viewKey": "water-sessions", "subscriptionId": 10, "rootPath": null,
        })).unwrap();
        // 同 id 换过滤 → SubscriptionIdConflict（current 内嵌，槽不动）
        let err = apply_list_subscribe(&st, Some("alice".into()), json!({
            "viewKey": "water-sessions", "subscriptionId": 10, "rootPath": "D:\\p",
        })).unwrap_err();
        assert_eq!(err.code(), -32121);
        assert_eq!(err.to_string(), "subscription id conflict: current=10");
        assert_eq!(slot_filter(&st, "alice", "water-sessions"), RootFilter::All);

        // 小者 → StaleSubscription（current 内嵌，槽不动）
        let err = apply_list_subscribe(&st, Some("alice".into()), json!({
            "viewKey": "water-sessions", "subscriptionId": 9,
        })).unwrap_err();
        assert_eq!(err.code(), -32120);
        assert_eq!(err.to_string(), "stale subscription: current=10");

        // 大者替换 → Root 过滤生效
        apply_list_subscribe(&st, Some("alice".into()), json!({
            "viewKey": "water-sessions", "subscriptionId": 11, "rootPath": "D:\\p",
        })).unwrap();
        assert_eq!(slot_filter(&st, "alice", "water-sessions"), RootFilter::Root("D:\\p".into()));

        // 多 viewKey 独立：另一 viewKey 无槽任意 id（小 id 也不受其他槽影响）；
        // rootPath "" → NoRoot
        apply_list_subscribe(&st, Some("alice".into()), json!({
            "viewKey": "scope-switcher", "subscriptionId": 3, "rootPath": "",
        })).unwrap();
        assert_eq!(slot_filter(&st, "alice", "scope-switcher"), RootFilter::NoRoot);

        // source 校验同详情口径：缺失 / 插件 source → InvalidConfig，不登记
        for source in [None, Some("#water-agent".to_string())] {
            let err = apply_list_subscribe(&st, source, json!({
                "viewKey": "v", "subscriptionId": 1,
            })).unwrap_err();
            assert_eq!(err.code(), -32112, "订阅来源拒绝");
        }
        // 客户端保留前缀实体可订阅（is_client_entity 口径）
        apply_list_subscribe(&st, Some("#client-stdio".into()), json!({
            "viewKey": "v", "subscriptionId": 1,
        })).unwrap();
        apply_list_subscribe(&st, Some("#key-abc".into()), json!({
            "viewKey": "v", "subscriptionId": 1,
        })).unwrap();

        // 参数形态：缺 viewKey / 空 viewKey / 非字符串 / 坏 subscriptionId /
        // 非字符串 rootPath → InvalidConfig 且不登记
        for bad in [
            json!({ "subscriptionId": 1 }),
            json!({ "viewKey": "", "subscriptionId": 1 }),
            json!({ "viewKey": 42, "subscriptionId": 1 }),
            json!({ "viewKey": "v2" }),
            json!({ "viewKey": "v2", "subscriptionId": 0 }),
            json!({ "viewKey": "v2", "subscriptionId": 1, "rootPath": 42 }),
            // JS 安全整数边界（§5.1）：2^53-1 通过、2^53 拒绝
            json!({ "viewKey": "v2", "subscriptionId": 9_007_199_254_740_992u64 }),
        ] {
            let err = apply_list_subscribe(&st, Some("dave".into()), bad.clone()).unwrap_err();
            assert_eq!(err.code(), -32112, "非法请求 {bad} 须拒: {err:?}");
        }
        assert!(!st.list_subs.iter().any(|e| e.key().0 == "dave"), "非法请求不得登记槽");

        // 上边界 2^53-1 = JS_SAFE_MAX 合法（serde_json 大整数精确解析）
        apply_list_subscribe(&st, Some("dave".into()), json!({
            "viewKey": "v-boundary", "subscriptionId": JS_SAFE_MAX,
        })).unwrap();
        assert_eq!(slot_filter(&st, "dave", "v-boundary"), RootFilter::All);

        // 过滤口径：Root 精确匹配（不规范化）、NoRoot 仅空、All 全过
        let f = RootFilter::Root("D:\\A".into());
        assert!(f.matches("D:\\A") && !f.matches("D:\\A\\sub") && !f.matches("d:\\a") && !f.matches(""));
        assert!(RootFilter::NoRoot.matches("") && !RootFilter::NoRoot.matches("D:\\A"));
        assert!(RootFilter::All.matches("") && RootFilter::All.matches("D:\\A"));
    }

    // 退订：id 匹配删除 / 旧 id 不误删新订阅 / 无槽幂等 ok
    #[tokio::test]
    async fn list_unsubscribe_matches_id_and_is_idempotent() {
        let st = make_state("unsub");
        apply_list_subscribe(&st, Some("alice".into()), json!({
            "viewKey": "v", "subscriptionId": 5, "rootPath": "D:\\p",
        })).unwrap();

        // 旧 id（<当前 5）→ ok 但不删（该形态实际是迟到旧退订，槽已换代）
        let r = apply_list_unsubscribe(&st, Some("alice".into()), json!({
            "viewKey": "v", "subscriptionId": 4,
        })).unwrap();
        assert_eq!(r["ok"], json!(true));
        assert_eq!(st.list_subs.get(&("alice".into(), "v".into())).unwrap().subscription_id, 5,
            "迟到退订不得误删现有订阅");

        // 匹配 id → 删除
        apply_list_unsubscribe(&st, Some("alice".into()), json!({
            "viewKey": "v", "subscriptionId": 5,
        })).unwrap();
        assert!(!st.list_subs.contains_key(&("alice".into(), "v".into())));

        // 无槽重复退订 → 幂等 ok
        let r = apply_list_unsubscribe(&st, Some("alice".into()), json!({
            "viewKey": "v", "subscriptionId": 5,
        })).unwrap();
        assert_eq!(r["ok"], json!(true));

        // 他客户端同名 viewKey 槽不受影响
        apply_list_subscribe(&st, Some("bob".into()), json!({
            "viewKey": "v", "subscriptionId": 1,
        })).unwrap();
        apply_list_unsubscribe(&st, Some("alice".into()), json!({
            "viewKey": "v", "subscriptionId": 1,
        })).unwrap();
        assert!(st.list_subs.contains_key(&("bob".into(), "v".into())));
    }

    // client/disconnected：清该 client 全部 viewKey 列表槽（幂等），其他客户端保留
    #[tokio::test]
    async fn client_disconnected_clears_all_list_slots() {
        let st = make_state("disc");
        apply_list_subscribe(&st, Some("alice".into()), json!({
            "viewKey": "v1", "subscriptionId": 1,
        })).unwrap();
        apply_list_subscribe(&st, Some("alice".into()), json!({
            "viewKey": "v2", "subscriptionId": 2, "rootPath": "D:\\p",
        })).unwrap();
        apply_list_subscribe(&st, Some("bob".into()), json!({
            "viewKey": "v1", "subscriptionId": 1,
        })).unwrap();

        handle_client_disconnected(&st, &json!({ "id": "alice" }));
        assert_eq!(st.list_subs.len(), 1, "alice 全部 viewKey 列表槽清理");
        assert!(st.list_subs.contains_key(&("bob".into(), "v1".into())), "bob 不受影响");
        // 幂等；缺 id 安全忽略
        handle_client_disconnected(&st, &json!({ "id": "alice" }));
        handle_client_disconnected(&st, &json!({}));
        assert_eq!(st.list_subs.len(), 1);
    }
}
