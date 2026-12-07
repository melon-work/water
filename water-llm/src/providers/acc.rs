// ── 流式消息装配器：跨 delta 累积，Stop 时构造权威 final_message ──

use crate::model::{ContentBlock, Message, Role};

enum Pending {
    Text(String),
    Thinking(String),
    Tool { id: String, name: String, args_json: String },
}

#[derive(Default)]
pub struct StreamAcc {
    blocks: Vec<ContentBlock>,
    pending: Option<Pending>,
    pub usage: (u64, u64), // (input_tokens, output_tokens)
    pub cache: (u64, u64), // (cache_read, cache_creation)——批0 缓存命中率观测（未公开的设计文档 §3a）
    pub pending_stop_reason: Option<crate::model::StopReason>,
    // ── OpenAI tool_calls index 分桶状态 ──
    openai_tools: std::collections::HashMap<u64, String>, // index → id（args 经 pending 按序装配）
    openai_current: Option<u64>,
    openai_finished: bool,
}

impl StreamAcc {
    pub fn push_text(&mut self, text: &str) {
        match &mut self.pending {
            Some(Pending::Text(s)) => s.push_str(text),
            _ => { self.flush_pending(); self.pending = Some(Pending::Text(text.to_string())); }
        }
    }

    pub fn push_thinking(&mut self, text: &str) {
        match &mut self.pending {
            Some(Pending::Thinking(s)) => s.push_str(text),
            _ => { self.flush_pending(); self.pending = Some(Pending::Thinking(text.to_string())); }
        }
    }

    pub fn start_tool(&mut self, id: String, name: String) {
        self.flush_pending();
        self.pending = Some(Pending::Tool { id, name, args_json: String::new() });
    }

    pub fn push_tool_args(&mut self, fragment: &str) {
        if let Some(Pending::Tool { args_json, .. }) = &mut self.pending {
            args_json.push_str(fragment);
        }
    }

    pub fn end_tool(&mut self) { self.flush_pending(); }

    /// 当前装配中的 tool id（ToolUseDelta/End 需要）
    pub fn current_tool_id(&self) -> Option<String> {
        match &self.pending {
            Some(Pending::Tool { id, .. }) => Some(id.clone()),
            _ => None,
        }
    }

    fn flush_pending(&mut self) {
        match self.pending.take() {
            Some(Pending::Text(s)) if !s.is_empty() => self.blocks.push(ContentBlock::Text { text: s }),
            Some(Pending::Thinking(s)) if !s.is_empty() => self.blocks.push(ContentBlock::Thinking { thinking: s }),
            Some(Pending::Tool { id, name, args_json }) => {
                let input = serde_json::from_str(&args_json).unwrap_or(serde_json::Value::Null);
                self.blocks.push(ContentBlock::ToolUse { id, name, input });
            }
            _ => {}
        }
    }

    /// 装配权威最终消息（Stop 事件载荷）
    pub fn finish(mut self, role: Role) -> Message {
        self.flush_pending();
        Message { role, content: self.blocks }
    }

    // ── OpenAI tool_calls index 分桶扩展 ──
    // 已知限制（P0 简化）：pending 单槽仅装配当前桶的 args，串行工具（单桶）完全正确；
    // 并行多桶乱序交叉时 final_message 仅末桶 args 完整（deltas 展示不受影响）。
    // agent 侧 parallel_tool_calls=false 降级可完全规避（设计 §2.4）。

    pub fn openai_tool_start(&mut self, index: u64, id: String, name: String) {
        // 切换桶时先把上一个工具块 flush
        if self.openai_current != Some(index) { self.end_tool(); }
        self.openai_tools.insert(index, id.clone());
        self.openai_current = Some(index);
        self.start_tool(id, name);
    }

    pub fn openai_tool_args(&mut self, index: u64, fragment: &str) {
        if self.openai_current != Some(index) {
            // 回到旧桶：OpenAI 实际按 index 顺序产出，简单处理为切桶；
            // 已 flush 过的桶不再重开（参数追加丢失风险仅在乱序交叉时，OpenAI 不发生）
            self.end_tool();
            self.openai_current = Some(index);
        }
        self.push_tool_args(fragment);
    }

    pub fn openai_tool_id(&self, index: u64) -> Option<String> {
        self.openai_tools.get(&index).cloned()
    }

    pub fn openai_drain_tool_ids(&mut self) -> Vec<String> {
        let ids: Vec<String> = self.openai_tools.values().cloned().collect();
        self.end_tool();
        self.openai_tools.clear();
        self.openai_current = None;
        ids
    }

    pub fn openai_mark_finish(&mut self) { self.openai_finished = true; }
    pub fn openai_finish_seen(&self) -> bool { self.openai_finished }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::*;

    #[test]
    fn text_then_tool_use_assembly() {
        let mut acc = StreamAcc::default();
        acc.push_text("hello ");
        acc.push_text("world");
        acc.start_tool("t1".into(), "read".into());
        acc.push_tool_args("{\"path\":");
        acc.push_tool_args("\"/a\"}");
        acc.end_tool();
        let msg = acc.finish(Role::Assistant);
        assert_eq!(msg.content.len(), 2);
        assert_eq!(msg.content[0], ContentBlock::Text { text: "hello world".into() });
        match &msg.content[1] {
            ContentBlock::ToolUse { id, name, input } => {
                assert_eq!(id, "t1");
                assert_eq!(name, "read");
                assert_eq!(input["path"], "/a");
            }
            other => panic!("expected toolUse, got {other:?}"),
        }
    }

    #[test]
    fn thinking_and_invalid_tool_args_json() {
        let mut acc = StreamAcc::default();
        acc.push_thinking("hmm");
        acc.start_tool("t1".into(), "x".into());
        acc.push_tool_args("not-json");
        acc.end_tool();
        let msg = acc.finish(Role::Assistant);
        assert_eq!(msg.content.len(), 2);
        match &msg.content[1] {
            ContentBlock::ToolUse { input, .. } => assert_eq!(input, &serde_json::Value::Null),
            other => panic!("expected toolUse, got {other:?}"),
        }
    }
}
