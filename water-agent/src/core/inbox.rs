// ── 输入双通道（未公开的设计文档 §3.4，dsh 模式）：next-step steer 列表 + next-turn followup 队列 ──

use std::collections::VecDeque;

pub const QUEUE_CAPACITY: usize = 100;

#[derive(Default)]
pub struct Inbox {
    steer: Vec<String>,          // 运行中插话：下个 sampling 轮全部 drain
    queue: VecDeque<String>,     // 排队接力：turn 完成后 FIFO 自动提交
}

impl Inbox {
    pub fn new() -> Self { Self::default() }

    /// steer：打进当前 turn（每轮 drain 全部）
    pub fn push_steer(&mut self, text: String) {
        self.steer.push(text);
    }

    pub fn drain_steer(&mut self) -> Vec<String> {
        std::mem::take(&mut self.steer)
    }

    /// queue：满 100 条则最旧丢弃并返回（调用方负责通知）
    pub fn push_queue(&mut self, text: String) -> Option<String> {
        let mut evicted = None;
        if self.queue.len() >= QUEUE_CAPACITY {
            evicted = self.queue.pop_front();
        }
        self.queue.push_back(text);
        evicted
    }

    pub fn pop_queue(&mut self) -> Option<String> {
        self.queue.pop_front()
    }

    pub fn queue_len(&self) -> usize {
        self.queue.len()
    }

    pub fn remove_queue_at(&mut self, idx: usize) -> Option<String> {
        self.queue.remove(idx)
    }

    pub fn queue_items(&self) -> Vec<String> {
        self.queue.iter().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn steer_drain_all_per_round() {
        let mut inbox = Inbox::new();
        inbox.push_steer("插话一".into());
        inbox.push_steer("插话二".into());
        let drained = inbox.drain_steer();
        assert_eq!(drained, vec!["插话一", "插话二"]);
        assert!(inbox.drain_steer().is_empty()); // drain 后清空
    }

    #[test]
    fn queue_fifo_and_capacity_evict_oldest() {
        let mut inbox = Inbox::new();
        for i in 0..100 {
            assert!(inbox.push_queue(format!("q{i}")).is_none()); // 前 100 条无丢弃
        }
        // 第 101 条：最旧（q0）被丢弃并返回
        let evicted = inbox.push_queue("q100".into());
        assert_eq!(evicted, Some("q0".to_string()));
        assert_eq!(inbox.queue_len(), 100);
        // FIFO 弹出
        assert_eq!(inbox.pop_queue(), Some("q1".to_string()));
    }

    #[test]
    fn queue_remove_by_index() {
        let mut inbox = Inbox::new();
        inbox.push_queue("a".into());
        inbox.push_queue("b".into());
        assert!(inbox.remove_queue_at(0).is_some());
        assert_eq!(inbox.pop_queue(), Some("b".to_string()));
    }
}
