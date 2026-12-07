// ── 增量 SSE 解码器：喂字节，产出完整事件的 data 载荷 ──
// 格式：事件块以空行分隔；块内 `data:` 行收集（多行 \n 拼接），
// 忽略 `event:`/`id:`/`retry:` 与 `:` 开头的注释行。`data: [DONE]` 原样产出。

pub struct SseDecoder {
    buf: Vec<u8>,
}

impl SseDecoder {
    pub fn new() -> Self { Self { buf: Vec::with_capacity(8192) } }

    /// 喂入 chunk，返回本轮解码出的完整事件 data 列表
    pub fn feed(&mut self, chunk: &[u8]) -> Vec<String> {
        self.buf.extend_from_slice(chunk);
        let mut events = Vec::new();

        loop {
            // 找事件块边界：\n\n 或 \r\n\r\n
            let Some((end, sep_len)) = find_block_end(&self.buf) else { break };
            let block: String = String::from_utf8_lossy(&self.buf[..end]).to_string();
            self.buf.drain(..end + sep_len);

            let mut data_lines: Vec<&str> = Vec::new();
            for line in block.lines() {
                let line = line.strip_suffix('\r').unwrap_or(line);
                if line.starts_with(':') || line.is_empty() { continue; }
                if let Some(rest) = line.strip_prefix("data:") {
                    data_lines.push(rest.strip_prefix(' ').unwrap_or(rest));
                }
                // event:/id:/retry: 忽略（type 在 data JSON 内）
            }
            if !data_lines.is_empty() {
                events.push(data_lines.join("\n"));
            }
        }
        events
    }
}

/// 返回 (块末尾偏移, 分隔符长度)
fn find_block_end(buf: &[u8]) -> Option<(usize, usize)> {
    let mut i = 0;
    while i + 1 < buf.len() {
        if buf[i] == b'\n' && buf[i + 1] == b'\n' {
            return Some((i, 2));
        }
        if i + 3 < buf.len()
            && buf[i] == b'\r' && buf[i + 1] == b'\n'
            && buf[i + 2] == b'\r' && buf[i + 3] == b'\n'
        {
            return Some((i, 4));
        }
        i += 1;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_event_one_chunk() {
        let mut d = SseDecoder::new();
        let out = d.feed(b"data: {\"a\":1}\n\n");
        assert_eq!(out, vec!["{\"a\":1}"]);
    }

    #[test]
    fn event_split_across_chunks() {
        let mut d = SseDecoder::new();
        assert!(d.feed(b"data: {\"a\":").is_empty());
        let out = d.feed(b"1}\n\n");
        assert_eq!(out, vec!["{\"a\":1}"]);
    }

    #[test]
    fn multi_events_and_comments() {
        let mut d = SseDecoder::new();
        let out = d.feed(b": comment\nevent: message\ndata: first\n\ndata: second\n\n");
        assert_eq!(out, vec!["first", "second"]);
    }

    #[test]
    fn multi_data_lines_joined() {
        let mut d = SseDecoder::new();
        let out = d.feed(b"data: line1\ndata: line2\n\n");
        assert_eq!(out, vec!["line1\nline2"]);
    }

    #[test]
    fn crlf_and_done_marker() {
        let mut d = SseDecoder::new();
        let out = d.feed(b"data: {}\r\n\r\ndata: [DONE]\r\n\r\n");
        assert_eq!(out, vec!["{}", "[DONE]"]);
    }
}
