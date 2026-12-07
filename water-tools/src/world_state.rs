// ── tools:world-state 注册段内容（M2.5 第二步：逐字迁自 water-context facade.rs）──
// 写操作的事实来源在本插件（执行了每个 write/edit——未公开的设计文档 §3.2 迁移
// 清单）；context 管道负责尾部合成（并入末条 user/独立成条）。等价性红线：
// 消息尾文本与迁移前逐字一致（快照测试锁定）。

/// WorldState 摘要（本轮/跨压缩 file_operations 的注入文本）
pub fn world_state_summary(file_ops: &[String]) -> Option<String> {
    if file_ops.is_empty() { return None; }
    Some(format!("本 turn 已修改文件（{}）：\n{}", file_ops.len(),
        file_ops.iter().map(|f| format!("- {f}")).collect::<Vec<_>>().join("\n")))
}

/// worldState 尾部合成块——当前日期行 + 已改文件摘要
pub fn world_state_tail(ws: Option<&str>) -> String {
    let date = chrono::Local::now().format("%Y-%m-%d");
    match ws {
        None | Some("") => format!("<world-state>\n当前日期：{date}。\n</world-state>"),
        Some(ws) => format!("<world-state>\n当前日期：{date}。\n{ws}\n</world-state>"),
    }
}

/// 段内容（contextSection/render 回调产出）：当前日期行 + 本 turn 已改文件列表。
/// fileOps 为空仍返回日期行块——与迁移前尾部文本逐字一致（等价性红线；
/// "空=跳过"的降级语义在 context 侧：render 失败/段不在册 → 无尾不加）。
pub fn world_state_section(file_ops: &[String]) -> String {
    world_state_tail(world_state_summary(file_ops).as_deref())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 迁移等价性红线：摘要/尾部合成块与 water-context facade.rs 原实现逐字一致
    #[test]
    fn world_state_text_equivalence() {
        // 空 fileOps：仅日期行块（无文件列表）
        let t = world_state_section(&[]);
        assert_eq!(t, world_state_tail(None));
        assert!(t.starts_with("<world-state>\n当前日期："));
        assert!(t.ends_with("。\n</world-state>"));
        assert!(!t.contains("已修改文件"));

        // 非空：日期行 + 摘要列表（快照格式）
        let ops = vec!["src/a.rs".to_string(), "src/b.rs".to_string()];
        let s = world_state_summary(&ops).unwrap();
        assert_eq!(s, "本 turn 已修改文件（2）：\n- src/a.rs\n- src/b.rs");
        let t2 = world_state_section(&ops);
        assert!(t2.starts_with("<world-state>\n当前日期："));
        assert!(t2.ends_with("本 turn 已修改文件（2）：\n- src/a.rs\n- src/b.rs\n</world-state>"));
        assert!(world_state_summary(&[]).is_none());
    }
}
