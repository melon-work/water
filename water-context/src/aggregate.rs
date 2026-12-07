// ── 贡献聚合生命周期（未公开的设计文档 §3.1）──
// presets 与 sections 两张注册表的统一重聚：启动基线 + plugin/stateChanged /
// contributionsChanged 重聚 + 手动 context/refreshRegistry + 冷启动懒兜底。
//
// 并发纪律：
//   · reaggregate_lock 串行化「拉取 → 解析 → 替换」全流程——消除并发重聚的 ABA
//     乱序（旧快照晚到覆盖新快照、复活已下线插件的僵尸条目）；
//   · 注册表写锁内整表原子替换（registry.rs / presets.rs install_*），无撕裂窗口；
//   · *_hydrated 区分「尚未完成首次聚合」与「已聚合但合法为空」：懒兜底只在未就绪
//     时触发（加锁后双重检查防惊群），全部条目被禁用后不会每次请求都阻塞打 #core-info。

use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::State;

/// 一次全量重聚：presets + sections（任一供给失败即 Err，两张表都保留现状——
/// 失败的那张不替换，成功的那张已替换是可接受的：重聚幂等，下一轮补齐）。
/// Ok = (preset 数, 段数)。调用方须已持 reaggregate_lock。
async fn reaggregate_locked(state: &Arc<State>) -> Result<(usize, usize), String> {
    let presets_n = crate::presets::reaggregate(state).await?;
    let sections_n = crate::registry::reaggregate(state).await?;
    Ok((presets_n, sections_n))
}

/// 重聚入口（持锁串行化）。所有触发点（基线 / 通知 / 手动刷新 / 懒兜底）都走这里。
pub async fn reaggregate_all(state: &Arc<State>) -> Result<(usize, usize), String> {
    let _guard = state.reaggregate_lock.lock().await;
    reaggregate_locked(state).await
}

/// presets 懒兜底：未就绪时同步重聚一次（加锁后双重检查）。已就绪直接返回。
pub async fn ensure_presets_hydrated(state: &Arc<State>) -> Result<(), String> {
    if state.presets_hydrated.load(Ordering::Acquire) {
        return Ok(());
    }
    let _guard = state.reaggregate_lock.lock().await;
    if state.presets_hydrated.load(Ordering::Acquire) {
        return Ok(());
    }
    reaggregate_locked(state).await.map(|_| ())
}

/// sections 懒兜底：同上
pub async fn ensure_sections_hydrated(state: &Arc<State>) -> Result<(), String> {
    if state.sections_hydrated.load(Ordering::Acquire) {
        return Ok(());
    }
    let _guard = state.reaggregate_lock.lock().await;
    if state.sections_hydrated.load(Ordering::Acquire) {
        return Ok(());
    }
    reaggregate_locked(state).await.map(|_| ())
}

/// context/refreshRegistry 的结果形状
pub fn registry_counts(state: &Arc<State>) -> (usize, usize, u64) {
    (
        crate::presets::presets_snapshot(state).len(),
        crate::registry::sections_len(state),
        state.registry_version.load(Ordering::SeqCst),
    )
}
