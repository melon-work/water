// ── 审批 broker：pending 表 + 超时 fail-closed + 落盘重放 + 原子决议（未公开的设计文档 §7.1）──

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use dashmap::DashMap;
use serde_json::Value;

use crate::model::*;
use crate::State;

pub const PENDING_TTL_SECS: i64 = 300;

/// 终态记录容量上限：超限驱逐最旧（按单调插入序号 O(n) 扫最小——仅满员时
/// 发生，1000 量级可接受）。审批量为个位数/秒级，1000 条足以覆盖整个会话
/// 生命周期；内存-only，重启清零不回填。
const RESOLVED_MAX: usize = 1000;

pub struct PendingMeta {
    pub session_id: String,
    pub tool_call_id: String,
    pub root_path: String,
    pub tool: String,
    pub args_summary: Value,
    /// 审批即授权 pattern（创建期从原始 args 推导——resolve 时 args 已不可得；
    /// M4 复评波次二修复：原 resolve 期从 args_summary 推导，digest JSON 碎片
    /// 永不命中，规则形同虚设）
    pub rule_pattern: String,
    pub risk: Risk,
    pub posture: Posture,
    pub justification: String,
    /// 审批等待方（evaluate 调用方插件 id），决议通知按此定向回投
    pub requester: String,
}

pub struct Broker {
    pendings: DashMap<String, ApprovalPending>, // approval_id → pending（仅 Waiting）
    /// 决议终态记录（未公开的设计文档 §7.1）：approvalId → 真实 {decision,by,reason,ts}。
    /// guard/getResolution 与 AlreadyResolved 附带数据的数据源；内存即可
    /// 不持久化（重启后 found:false 可接受）。
    resolved: DashMap<String, ResolutionRecord>,
    /// 决议串行化锁：remove + 落盘 + 终态登记在同一临界区完成。
    /// DashMap::remove 本身已保证唯一胜者（原子取出）；此锁消除"胜者已移除、
    /// 尚未登记终态"的败者读窗——败者出锁时必然能读到胜者登记的真实结果。
    resolve_lock: Mutex<()>,
    /// 启动重放发现的孤儿（停机期已过期且从未决议）：replay 内已登记终态 +
    /// 落盘收敛，暂存待 main 侧补发 session publish（reason=orphan）
    startup_orphans: Mutex<Vec<ApprovalPending>>,
    data_dir: PathBuf,
    /// 终态记录单调插入序号（容量防护驱逐最旧用）
    insert_seq: AtomicU64,
}

impl Broker {
    pub fn new(data_dir: &Path) -> Self {
        let b = Self {
            pendings: DashMap::new(),
            resolved: DashMap::new(),
            resolve_lock: Mutex::new(()),
            startup_orphans: Mutex::new(Vec::new()),
            data_dir: data_dir.to_path_buf(),
            insert_seq: AtomicU64::new(0),
        };
        b.replay();
        b
    }

    fn log_file(&self) -> PathBuf { self.data_dir.join("pending.jsonl") }

    fn append_line(&self, line: &PendingLogLine) {
        if let Ok(mut s) = serde_json::to_string(line) {
            s.push('\n');
            use std::io::Write;
            if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(self.log_file()) {
                let _ = f.write_all(s.as_bytes());
            }
        }
    }

    /// 启动重放：created 建立，resolved 移除；停机期间已过期且从未决议的
    /// 孤儿一并收敛（未公开的设计文档 §7/§7.1：登记终态 Deny/orphan + 落盘 + 暂存待补发
    /// session publish；不补控制面回执——agent 启动对账兜底，维持既有语义）。
    fn replay(&self) {
        let Ok(content) = std::fs::read_to_string(self.log_file()) else { return };
        let now = chrono::Utc::now().timestamp();
        let mut expired_created: Vec<ApprovalPending> = Vec::new();
        let mut resolved_ids: HashSet<String> = HashSet::new();
        for line in content.lines() {
            match serde_json::from_str::<PendingLogLine>(line) {
                Ok(PendingLogLine::Created { pending }) => {
                    if pending.expires_at > now {
                        self.pendings.insert(pending.approval_id.clone(), pending);
                    } else {
                        // 候选孤儿：停机期间已过期——是否有后续 Resolved 行需全量
                        // 扫完后裁决（Created 在前、Resolved 在后）
                        expired_created.push(pending);
                    }
                }
                Ok(PendingLogLine::Resolved { approval_id, .. }) => {
                    resolved_ids.insert(approval_id.clone());
                    self.pendings.remove(&approval_id);
                }
                Err(e) => tracing::warn!("pending.jsonl replay skip line: {}", e),
            }
        }
        let mut orphans = self.startup_orphans.lock().unwrap_or_else(|e| e.into_inner());
        for p in expired_created {
            if resolved_ids.contains(&p.approval_id) {
                continue; // 停机前已真实决议（用户/超时等）——非孤儿，保持
                          // "跨重启无内存终态记录"语义（found:false 可接受）
            }
            self.append_line(&PendingLogLine::Resolved {
                approval_id: p.approval_id.clone(),
                decision: ResolveDecision::Deny,
                by: "guard-orphan".into(),
                ts: now,
            });
            self.register_resolution(&p.approval_id, ResolveDecision::Deny,
                "guard-orphan", "orphan", now);
            // 同 id 存在更早的未过期 Created 行时（重复落盘），确保 Waiting 表
            // 不残留——孤儿是终态，不可既已登记又等待
            self.pendings.remove(&p.approval_id);
            orphans.push(p);
        }
    }

    pub fn create(&self, meta: &PendingMeta) -> ApprovalPending {
        let now = chrono::Utc::now().timestamp();
        let pending = ApprovalPending {
            approval_id: uuid::Uuid::new_v4().to_string(),
            session_id: meta.session_id.clone(),
            tool_call_id: meta.tool_call_id.clone(),
            root_path: meta.root_path.clone(),
            tool: meta.tool.clone(),
            args_summary: meta.args_summary.clone(),
            rule_pattern: meta.rule_pattern.clone(),
            risk: meta.risk,
            posture: meta.posture,
            justification: meta.justification.clone(),
            created_at: now,
            expires_at: now + PENDING_TTL_SECS,
            state: PendingState::Waiting,
            requester: if meta.requester.is_empty() { "#water-agent".into() } else { meta.requester.clone() },
        };
        self.append_line(&PendingLogLine::Created { pending: pending.clone() });
        self.pendings.insert(pending.approval_id.clone(), pending.clone());
        pending
    }

    /// 测试/内部直接插入（如构造已过期项）
    pub fn insert_raw(&self, pending: ApprovalPending) {
        self.append_line(&PendingLogLine::Created { pending: pending.clone() });
        self.pendings.insert(pending.approval_id.clone(), pending);
    }

    /// 决议（原子，未公开的设计文档 §7.1）：DashMap::remove 原子取出 pending——并发同一
    /// approvalId 仅一方胜出并执行决议全流程；败者不写任何副作用，返回
    /// AlreadyResolved 携带胜者登记的真实终态。临界区覆盖 remove+落盘+登记，
    /// 败者出锁时胜者记录必然可见。
    pub fn resolve(
        &self,
        approval_id: &str,
        decision: ResolveDecision,
        by: &str,
        reason: &str,
    ) -> Result<ApprovalPending, GuardError> {
        let now = chrono::Utc::now().timestamp();
        let _g = self.resolve_lock.lock().unwrap_or_else(|e| e.into_inner());
        match self.take_and_record(now, approval_id, decision, by, reason) {
            Some(p) => Ok(p),
            None => Err(self.already_resolved_or_not_found(approval_id)),
        }
    }

    /// 持锁决议核心（调用方须已持 resolve_lock）：原子 remove（唯一胜者判定）
    /// → 落盘 Resolved → 终态登记。None = 已被并发决议移除（败者）。
    fn take_and_record(
        &self,
        now: i64,
        approval_id: &str,
        decision: ResolveDecision,
        by: &str,
        reason: &str,
    ) -> Option<ApprovalPending> {
        let (_, pending) = self.pendings.remove(approval_id)?;
        self.append_line(&PendingLogLine::Resolved {
            approval_id: approval_id.into(),
            decision,
            by: by.into(),
            ts: now,
        });
        self.register_resolution(approval_id, decision, by, reason, now);
        Some(pending)
    }

    /// 终态登记 + 容量防护：超 RESOLVED_MAX 驱逐最旧（最小 seq；同 id 重复
    /// 登记以最新 seq 覆盖——单胜者语义下不应发生，防御性处理）。
    fn register_resolution(
        &self,
        approval_id: &str,
        decision: ResolveDecision,
        by: &str,
        reason: &str,
        ts: i64,
    ) {
        let seq = self.insert_seq.fetch_add(1, Ordering::Relaxed);
        self.resolved.insert(approval_id.into(), ResolutionRecord {
            decision, by: by.into(), reason: reason.into(), ts, seq,
        });
        if self.resolved.len() > RESOLVED_MAX {
            let oldest = self.resolved.iter()
                .min_by_key(|r| r.seq)
                .map(|r| r.key().clone());
            if let Some(k) = oldest {
                self.resolved.remove(&k);
            }
        }
    }

    /// 最终决议查询（未公开的设计文档 §7.1 guard/getResolution 数据源）
    pub fn get_resolution(&self, approval_id: &str) -> Option<ResolutionRecord> {
        let rec = self.resolved.get(approval_id).map(|r| r.clone());
        rec
    }

    /// 败者/重复决议分类：内存终态记录（真实结果）> 落盘历史（跨重启已决议
    /// 过，无内存记录不携带详情）> 从未存在
    fn already_resolved_or_not_found(&self, approval_id: &str) -> GuardError {
        let rec = self.resolved.get(approval_id).map(|r| r.clone());
        if let Some(rec) = rec {
            return GuardError::AlreadyResolved {
                approval_id: approval_id.into(),
                resolution: Some(rec),
            };
        }
        if self.ever_existed(approval_id) {
            return GuardError::AlreadyResolved { approval_id: approval_id.into(), resolution: None };
        }
        GuardError::ApprovalNotFound(approval_id.into())
    }

    /// P0 简化：读 pending.jsonl 全文判断该 id 是否出现过（已决议 vs 从未存在）
    fn ever_existed(&self, approval_id: &str) -> bool {
        let Ok(content) = std::fs::read_to_string(self.log_file()) else { return false };
        content.lines().any(|l| l.contains(approval_id))
    }

    /// 取走启动孤儿（main 侧补发 session publish 后即清空）
    pub fn take_startup_orphans(&self) -> Vec<ApprovalPending> {
        let mut g = self.startup_orphans.lock().unwrap_or_else(|e| e.into_inner());
        std::mem::take(&mut *g)
    }

    /// 超时扫描：Waiting 过期 → Deny("guard-timeout") fail-closed。
    /// 与用户决议同一临界区：锁内复核过期（防候选快照与决议间竞态），
    /// 并发同 id 时仅一方胜出（未公开的设计文档 §7.1 原子语义对超时路径同样成立）。
    pub fn expire_scan(&self) -> Vec<(ApprovalPending, ResolveDecision)> {
        let now = chrono::Utc::now().timestamp();
        let expired_ids: Vec<String> = self.pendings.iter()
            .filter(|r| r.expires_at <= now)
            .map(|r| r.approval_id.clone())
            .collect();
        let mut out = Vec::new();
        for id in expired_ids {
            let _g = self.resolve_lock.lock().unwrap_or_else(|e| e.into_inner());
            let still_expired = self.pendings.get(&id).map_or(false, |r| r.expires_at <= now);
            if !still_expired {
                continue;
            }
            if let Some(p) = self.take_and_record(now, &id, ResolveDecision::Deny,
                "guard-timeout", "timeout") {
                out.push((p, ResolveDecision::Deny));
            }
        }
        out
    }

    /// Waiting 列表（rootPath/sessionId 过滤）
    pub fn list(&self, root_path: Option<&str>, session_id: Option<&str>) -> Vec<ApprovalPending> {
        self.pendings.iter()
            .filter(|r| root_path.map_or(true, |rp| r.root_path == rp))
            .filter(|r| session_id.map_or(true, |s| r.session_id == s))
            .map(|r| r.clone())
            .collect()
    }

    /// 会话结束收敛：残留 pending 全部 Cancelled（终态 reason=sessionEnded）
    pub fn session_cleanup(&self, session_id: &str) -> Vec<ApprovalPending> {
        let ids: Vec<String> = self.pendings.iter()
            .filter(|r| r.session_id == session_id)
            .map(|r| r.approval_id.clone())
            .collect();
        let mut out = Vec::new();
        for id in ids {
            if let Ok(p) = self.resolve(&id, ResolveDecision::Cancelled,
                "#water-guard:sessionEnded", "sessionEnded") {
                out.push(p);
            }
        }
        out
    }
}

/// 超时扫描任务（30s interval）：过期项双发——控制面回执（fail-closed Deny →
/// requester）+ session publish（reason=timeout，未公开的设计文档 §7 第 3 条）
pub fn spawn_expiry_task(state: Arc<State>) {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(30));
        loop {
            interval.tick().await;
            expire_once(&state).await;
        }
    });
}

/// 单轮超时收敛（独立出来供测试直接驱动，不依赖 30s interval）
pub async fn expire_once(state: &Arc<State>) {
    for (pending, decision) in state.broker.expire_scan() {
        // 控制面回执：唤醒 requester（tools waiter）——保留既有语义
        crate::handlers::emit_approval_resolved(
            &state, &pending, decision, "guard-timeout", Some("审批超时，默认拒绝"),
        ).await;
        // session publish：审批权威终态经 #water-session 分发（未公开的设计文档 §7）
        crate::handlers::publish_approval_resolved(
            &state, &pending, decision, "guard-timeout", "timeout",
        ).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_pending(broker: &Broker, session: &str) -> ApprovalPending {
        broker.create(&PendingMeta {
            session_id: session.into(), tool_call_id: "tc1".into(), root_path: "D:\\proj".into(),
            tool: "write".into(), args_summary: serde_json::json!({"path":"a.rs"}),
            rule_pattern: "a.rs".into(),
            risk: Risk::B, posture: Posture::Agent, justification: "写文件".into(),
            requester: "#water-tools".into(),
        })
    }

    #[test]
    fn create_resolve_and_duplicate_rejected() {
        let tmp = tempfile::tempdir().unwrap();
        let broker = Broker::new(tmp.path());
        let p = make_pending(&broker, "s1");
        assert_eq!(broker.list(None, None).len(), 1);
        // resolve
        let resolved = broker.resolve(&p.approval_id, ResolveDecision::Allow, "alice", "resolved").unwrap();
        assert_eq!(resolved.tool_call_id, "tc1");
        assert!(broker.list(None, None).is_empty()); // Waiting 列表已清
        // 重复 resolve：AlreadyResolved 携带胜者真实终态（未公开的设计文档 §7.1）
        let err = broker.resolve(&p.approval_id, ResolveDecision::Deny, "bob", "resolved").unwrap_err();
        match err {
            GuardError::AlreadyResolved { resolution: Some(rec), .. } => {
                assert_eq!(rec.decision, ResolveDecision::Allow);
                assert_eq!(rec.by, "alice");
                assert_eq!(rec.reason, "resolved");
            }
            other => panic!("期望携带终态的 AlreadyResolved，得到 {other:?}"),
        }
        // 不存在
        let err2 = broker.resolve("ghost", ResolveDecision::Allow, "x", "resolved").unwrap_err();
        assert!(matches!(err2, GuardError::ApprovalNotFound(_)));
    }

    #[test]
    fn persistence_replay() {
        let tmp = tempfile::tempdir().unwrap();
        let p1;
        {
            let broker = Broker::new(tmp.path());
            p1 = make_pending(&broker, "s1");
            let p2 = make_pending(&broker, "s1");
            broker.resolve(&p2.approval_id, ResolveDecision::Deny, "alice", "resolved").unwrap();
        }
        // 重启重放：p1 存活（Waiting），p2 不重建
        let broker2 = Broker::new(tmp.path());
        let waiting = broker2.list(None, None);
        assert_eq!(waiting.len(), 1);
        assert_eq!(waiting[0].approval_id, p1.approval_id);
    }

    #[test]
    fn expire_scan_marks_expired() {
        let tmp = tempfile::tempdir().unwrap();
        let broker = Broker::new(tmp.path());
        let mut p = make_pending(&broker, "s1");
        p.expires_at = chrono::Utc::now().timestamp() - 1; // 已过期
        broker.insert_raw(p);
        let expired = broker.expire_scan();
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].1, ResolveDecision::Deny); // fail-closed
        assert!(broker.list(None, None).is_empty());
        // 终态登记（未公开的设计文档 §7.1）：timeout 路径可查询
        let rec = broker.get_resolution(&expired[0].0.approval_id).unwrap();
        assert_eq!(rec.decision, ResolveDecision::Deny);
        assert_eq!(rec.by, "guard-timeout");
        assert_eq!(rec.reason, "timeout");
    }

    #[test]
    fn session_cleanup_cancels_pending() {
        let tmp = tempfile::tempdir().unwrap();
        let broker = Broker::new(tmp.path());
        let p1 = make_pending(&broker, "s1");
        make_pending(&broker, "s2");
        let cancelled = broker.session_cleanup("s1");
        assert_eq!(cancelled.len(), 1);
        assert_eq!(broker.list(None, None).len(), 1); // s2 仍在
        // 终态登记：sessionEnded 路径
        let rec = broker.get_resolution(&p1.approval_id).unwrap();
        assert_eq!(rec.decision, ResolveDecision::Cancelled);
        assert_eq!(rec.reason, "sessionEnded");
        assert_eq!(rec.by, "#water-guard:sessionEnded");
    }

    // 未公开的设计文档 §7.1：并发决议竞争——两路同时 resolve 同 id，仅一方胜出；
    // 败者 AlreadyResolved 携带胜者真实 {decision,by,reason}，不写副作用
    #[test]
    fn concurrent_resolve_single_winner() {
        let tmp = tempfile::tempdir().unwrap();
        let broker = std::sync::Arc::new(Broker::new(tmp.path()));
        let p = make_pending(&broker, "s1");
        let id_a = p.approval_id.clone();
        let id_b = p.approval_id.clone();

        let b_a = broker.clone();
        let h_a = std::thread::spawn(move || {
            b_a.resolve(&id_a, ResolveDecision::Allow, "alice", "resolved")
        });
        let b_b = broker.clone();
        let h_b = std::thread::spawn(move || {
            b_b.resolve(&id_b, ResolveDecision::Deny, "bob", "resolved")
        });
        let (ra, rb) = (h_a.join().unwrap(), h_b.join().unwrap());

        // 恰一方胜出
        let winner = match (&ra, &rb) {
            (Ok(_), Err(e)) | (Err(e), Ok(_)) => {
                // 败者：AlreadyResolved 携带胜者终态（不是 ApprovalNotFound）
                match e {
                    GuardError::AlreadyResolved { resolution: Some(rec), .. } => rec.clone(),
                    other => panic!("败者应携带终态 AlreadyResolved，得到 {other:?}"),
                }
            }
            _ => panic!("应恰有一方胜出：ra={ra:?} rb={rb:?}"),
        };
        let (winner_decision, winner_by) = if ra.is_ok() {
            (ResolveDecision::Allow, "alice")
        } else {
            (ResolveDecision::Deny, "bob")
        };
        assert_eq!(winner.decision, winner_decision);
        assert_eq!(winner.by, winner_by);
        assert_eq!(winner.reason, "resolved");

        // 落盘副作用仅一次：pending.jsonl 中该 id 的 type=resolved 行唯一
        let content = std::fs::read_to_string(tmp.path().join("pending.jsonl")).unwrap();
        let resolved_count = content.lines()
            .filter(|l| l.contains(&format!("\"approvalId\":\"{}\"", p.approval_id))
                && l.contains("\"type\":\"resolved\""))
            .count();
        assert_eq!(resolved_count, 1, "Resolved 落盘应恰一次");
        // 终态记录恰一条且等于胜者
        assert_eq!(broker.get_resolution(&p.approval_id).unwrap().decision, winner_decision);
        assert!(broker.list(None, None).is_empty());
    }

    // 未公开的设计文档 §7.1：getResolution not-found + 容量防护（超 RESOLVED_MAX 驱逐最旧）
    #[test]
    fn get_resolution_not_found_and_eviction() {
        let tmp = tempfile::tempdir().unwrap();
        let broker = Broker::new(tmp.path());
        assert!(broker.get_resolution("ghost").is_none()); // not-found

        // 超容量：驱逐最旧（插入序号最小），保留最新 RESOLVED_MAX 条
        let mut first_id = String::new();
        let mut ids = Vec::new();
        for i in 0..=(RESOLVED_MAX + 1) {
            let p = make_pending(&broker, "s1");
            if i == 0 { first_id = p.approval_id.clone(); }
            ids.push(p.approval_id.clone());
        }
        for id in &ids {
            broker.resolve(id, ResolveDecision::Allow, "alice", "resolved").unwrap();
        }
        assert!(broker.get_resolution(&first_id).is_none(), "最旧应被驱逐");
        assert!(broker.get_resolution(ids.last().unwrap()).is_some(), "最新保留");
        // 驱逐只动最旧：倒数第二条仍在（容量恰为 RESOLVED_MAX）
        assert!(broker.get_resolution(&ids[ids.len() - 2]).is_some());
    }

    // 未公开的设计文档 §7/§7.1：停机期过期孤儿——重放登记终态(Deny/orphan)+落盘收敛+可取走补发；
    // 停机前已真实决议的过期项不是孤儿（不覆盖 found:false 语义）
    #[test]
    fn replay_registers_orphans_and_skips_resolved() {
        let tmp = tempfile::tempdir().unwrap();
        let orphan_id;
        let resolved_before_restart;
        let alive_id;
        {
            let broker = Broker::new(tmp.path());
            // 孤儿：已过期且从未决议
            let mut orphan = make_pending(&broker, "s1");
            orphan.expires_at = chrono::Utc::now().timestamp() - 1;
            broker.insert_raw(orphan.clone());
            orphan_id = orphan.approval_id.clone();
            // 停机前已真实决议（且恰好也过期——有过期 Resolved 行则非孤儿）
            let mut done = make_pending(&broker, "s1");
            done.expires_at = chrono::Utc::now().timestamp() - 1;
            broker.insert_raw(done.clone());
            broker.resolve(&done.approval_id, ResolveDecision::Allow, "alice", "resolved").unwrap();
            resolved_before_restart = done.approval_id.clone();
            // 存活项
            alive_id = make_pending(&broker, "s1").approval_id;
        }
        // 重启重放
        let broker2 = Broker::new(tmp.path());
        let rec = broker2.get_resolution(&orphan_id)
            .expect("孤儿应已登记终态");
        assert_eq!(rec.decision, ResolveDecision::Deny);
        assert_eq!(rec.by, "guard-orphan");
        assert_eq!(rec.reason, "orphan");
        // 已真实决议项：无内存终态记录（found:false 可接受），但仍是"已决议"
        assert!(broker2.get_resolution(&resolved_before_restart).is_none());
        let err = broker2.resolve(&resolved_before_restart, ResolveDecision::Deny, "x", "resolved")
            .unwrap_err();
        assert!(matches!(err, GuardError::AlreadyResolved { resolution: None, .. }));
        // 孤儿待补发集合恰一项；再取为空
        let orphans = broker2.take_startup_orphans();
        assert_eq!(orphans.len(), 1);
        assert_eq!(orphans[0].approval_id, orphan_id);
        assert!(broker2.take_startup_orphans().is_empty());
        // 存活项仍 Waiting
        assert_eq!(broker2.list(None, None).len(), 1);
        assert_eq!(broker2.list(None, None)[0].approval_id, alive_id);

        // 二次重启：孤儿已落盘 Resolved 行——不再重复登记/补发
        drop(broker2);
        let broker3 = Broker::new(tmp.path());
        assert!(broker3.take_startup_orphans().is_empty(), "已收敛孤儿不应重复补发");
        assert_eq!(broker3.list(None, None).len(), 1);
    }

    #[test]
    fn list_filters() {
        let tmp = tempfile::tempdir().unwrap();
        let broker = Broker::new(tmp.path());
        make_pending(&broker, "s1");
        let mut p2 = make_pending(&broker, "s2");
        p2.root_path = "D:\\other".into();
        broker.insert_raw(p2);
        assert_eq!(broker.list(Some("D:\\proj"), None).len(), 1);
        assert_eq!(broker.list(None, Some("s2")).len(), 1);
        assert_eq!(broker.list(None, None).len(), 2);
    }
}
