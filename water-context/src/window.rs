// ── 会话窗口（可丢弃缓存）：build 统计 + 压缩历史留存，供 context/status ──
// SP3 首版无状态 build（每次全量拉账本，行为与拆分前逐字节等价）；窗口缓存只留
// 最近一次组装统计与压缩历史索引——kill 重建天然成立（下次 build 重算）。

use dashmap::DashMap;
use serde_json::{json, Value};

#[derive(Clone, Default)]
pub struct WindowStats {
    pub budget_total: usize,
    /// 模型登记原始窗口（未含 heal/锚点收缩）——status 分母展示口径；
    /// 与 budget_total（执行口径）分离，防缩窗污染状态条
    pub model_window: usize,
    /// 本次 build 实际使用的输出预留（= 请求 maxTokens；缺省 DEFAULT_OUTPUT_RESERVE）
    pub output_reserve: usize,
    pub system_tokens: usize,
    pub history_tokens_before: usize,
    pub history_tokens_after: usize,
    /// P1 混合口径：锚+差分校准的历史估算（弃锚/无锚 None=纯估算口径）
    pub history_tokens_calibrated: Option<usize>,
    pub message_count: usize,
    pub compacted: bool,
    pub compactor: String,
    pub built_at_ms: i64,
}

pub struct WindowStore {
    stats: DashMap<String, WindowStats>, // sessionId → 最近一次 build 统计
}

impl WindowStore {
    pub fn new() -> Self {
        Self { stats: DashMap::new() }
    }

    pub fn record(&self, sid: &str, s: WindowStats) {
        self.stats.insert(sid.to_string(), s);
    }

    pub fn get(&self, sid: &str) -> Option<WindowStats> {
        self.stats.get(sid).map(|v| v.value().clone())
    }

    /// context/status 响应组装（形状平移旧 water/context/status：system/history
    /// 各带 used+budget；缓存 miss = 本插件重启后未再 build——预算段降级为骨架，
    /// 压缩历史仍可从账本 trace 轨重建）。
    /// used_tokens = 最近一次真实调用上下文实耗（账本 trace；None 时前端回落估算值）
    pub fn status_json(&self, sid: &str, compactions: Vec<Value>, used_tokens: Option<u64>) -> Value {
        let (total, output_reserve, system_used, hist_used, hist_before, message_count, compacted, compactor, hist_calibrated) = match self.get(sid) {
            Some(w) => (
                // 展示分母优先原始窗口；旧记录未填（0）回落执行口径
                if w.model_window > 0 { w.model_window } else { w.budget_total },
                w.output_reserve, w.system_tokens, w.history_tokens_after, w.history_tokens_before,
                w.message_count, w.compacted, w.compactor.clone(),
                w.history_tokens_calibrated,
            ),
            None => (200_000, crate::budget::DEFAULT_OUTPUT_RESERVE, 0, 0, 0, 0, false, "none".to_string(), None),
        };
        let b = crate::budget::ContextBudget::p0(total, output_reserve);
        // 估算合计（prototype budget-num「18.2k/200k」数据源）：system + 历史(压缩后) + 输出预留
        let est_tokens = system_used + hist_used + b.output_reserve;
        // P1 双轨：校准估算（锚+差分；弃锚 None）与 estTokens 同合成口径可比
        let calibrated_tokens = hist_calibrated.map(|c| c + system_used + b.output_reserve);
        json!({
            "budget": {
                "total": total,
                "usedTokens": used_tokens,
                "estTokens": est_tokens,
                "calibratedTokens": calibrated_tokens,
                "system": { "used": system_used, "budget": b.system },
                "history": { "used": hist_used, "budget": b.history, "beforeCompression": hist_before },
                "outputReserve": b.output_reserve,
            },
            "compacted": compacted,
            "compactor": compactor,
            "compactions": compactions,
            "messageCount": message_count,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_and_status_roundtrip() {
        let w = WindowStore::new();
        w.record("s1", WindowStats {
            // 执行口径收缩至 24k（锚点 ×0.8），展示口径保持模型原始 30k
            budget_total: 24_000, model_window: 30_000, output_reserve: 8_192,
            system_tokens: 1_200,
            history_tokens_before: 40_000, history_tokens_after: 12_000,
            history_tokens_calibrated: None,
            message_count: 7,
            compacted: true, compactor: "summarize".into(), built_at_ms: 1,
        });
        let v = w.status_json("s1", vec![serde_json::json!({"turnId": "t1"})], Some(21_000));
        assert_eq!(v["budget"]["total"], 30_000, "分母须取模型原始窗口而非收缩后执行窗口");
        assert_eq!(v["budget"]["usedTokens"], 21_000);
        assert_eq!(v["budget"]["estTokens"], 1_200 + 12_000 + 8_192);
        assert_eq!(v["budget"]["history"]["used"], 12_000);
        assert_eq!(v["budget"]["history"]["budget"], 30_000 - 3_500 - 8_192); // 批2 v2 常数
        assert_eq!(v["budget"]["system"]["budget"], 3_500);
        assert_eq!(v["budget"]["outputReserve"], 8_192);
        assert_eq!(v["messageCount"], 7);
        assert_eq!(v["compacted"], true);
        assert_eq!(v["compactions"].as_array().unwrap().len(), 1);
        // 旧记录未填 model_window（0）→ 回落执行口径
        w.record("s2", WindowStats { budget_total: 18_000, ..Default::default() });
        let v3 = w.status_json("s2", vec![], None);
        assert_eq!(v3["budget"]["total"], 18_000);
        assert!(v3["budget"]["usedTokens"].is_null());
        // miss → 骨架降级（本插件重启后未再 build）
        let v2 = w.status_json("ghost", vec![], None);
        assert_eq!(v2["budget"]["total"], 200_000);
        assert_eq!(v2["compacted"], false);
    }
}
