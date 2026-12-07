// ── MCP server 远程：streamable HTTP 传输（POST JSON-RPC；响应 application/json 或 SSE）──
// 设计 §4c 裁定：仅 streamable HTTP（POST 模式）；SSE-only 老端点与 GET 服务端推送流不做。
// 会话经 Mccp-Session-Id 续接；无本地进程——存活=连接态（请求失败即时置 down）。

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde_json::{json, Value};

use crate::protocol::{parse_tool_result, parse_tools, ImageRef, McpToolInfo, ServerConfig};

const INIT_TIMEOUT_SECS: u64 = 15;
const TOOLS_LIST_TIMEOUT_SECS: u64 = 30;
const CALL_TIMEOUT_SECS: u64 = 120;
const HTTP_CONNECT_TIMEOUT_SECS: u64 = 10;

pub struct HttpServer {
    pub id: String,
    url: String,
    headers: HashMap<String, String>,
    client: reqwest::Client,
    /// initialize 响应带回（如有），后续请求续接；DELETE 收尾用
    session_id: Option<String>,
    next_id: AtomicU64,
    pub tools: Vec<McpToolInfo>,
    pub state: String, // starting|running|down
    pub last_error: Option<String>,
}

impl HttpServer {
    /// 连接远程 endpoint + MCP 握手（initialize → initialized → tools/list）
    pub async fn connect(cfg: &ServerConfig, url: &str) -> Result<Self, String> {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(HTTP_CONNECT_TIMEOUT_SECS))
            .build()
            .map_err(|e| format!("HTTP client 构建失败: {e}"))?;
        let mut server = Self {
            id: cfg.id.clone(),
            url: url.to_string(),
            headers: cfg.headers.clone(),
            client,
            session_id: None,
            next_id: AtomicU64::new(0),
            tools: Vec::new(),
            state: "starting".into(),
            last_error: None,
        };
        let init = server.request(1, "initialize", json!({
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": { "name": "water-mcp", "version": "0.1.0" },
        }), INIT_TIMEOUT_SECS).await.map_err(|e| format!("initialize 失败: {e}"))?;
        if init.body.get("error").is_some() {
            return Err(format!("initialize 被拒: {}", init.body["error"]));
        }
        server.session_id = init.session_id;
        server.notify("notifications/initialized", json!({})).await
            .map_err(|e| format!("initialized 通知失败: {e}"))?;
        let list = server.request(2, "tools/list", json!({}), TOOLS_LIST_TIMEOUT_SECS).await
            .map_err(|e| format!("tools/list 失败: {e}"))?;
        if list.body.get("error").is_some() {
            return Err(format!("tools/list 被拒: {}", list.body["error"]));
        }
        server.tools = parse_tools(&list.body);
        server.state = "running".into();
        let sid = server.session_id.as_deref()
            .map(|s| &s[..s.len().min(12)]).unwrap_or("无");
        tracing::info!("[mcp {}] http 握手成功（session={}…），发现 {} 工具", cfg.id, sid, server.tools.len());
        Ok(server)
    }

    pub fn pid(&self) -> Option<u32> {
        None // 无本地进程
    }

    /// http 以连接态判定（无进程 EOF 可探）：握手成功即 running，请求失败置 down
    pub fn is_running(&self) -> bool {
        self.state != "down"
    }

    async fn post(&self, body: &Value) -> Result<reqwest::Response, String> {
        let mut req = self.client.post(&self.url)
            .timeout(Duration::from_secs(CALL_TIMEOUT_SECS + 5)) // 单请求总兜底（细粒度超时由外层 tokio 切）
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .header(reqwest::header::ACCEPT, "application/json, text/event-stream");
        for (k, v) in &self.headers {
            req = req.header(k, v);
        }
        if let Some(sid) = &self.session_id {
            req = req.header("Mcp-Session-Id", sid);
        }
        req.json(body).send().await.map_err(|e| format!("HTTP 请求失败: {e}"))
    }

    async fn request(&self, id: u64, method: &str, params: Value, timeout_secs: u64) -> Result<HttpReply, String> {
        let msg = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        let fut = async {
            let resp = self.post(&msg).await?;
            self.read_reply(resp, Some((id, method))).await
        };
        match tokio::time::timeout(Duration::from_secs(timeout_secs), fut).await {
            Ok(r) => r,
            Err(_) => Err(format!("{method} 超时（{timeout_secs}s）")),
        }
    }

    async fn notify(&self, method: &str, params: Value) -> Result<(), String> {
        let msg = json!({ "jsonrpc": "2.0", "method": method, "params": params });
        let resp = self.post(&msg).await?;
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(format!("HTTP {status}: {}", truncate(&text, 200)));
        }
        Ok(()) // 202 Accepted / 200 均视为送达（body 忽略）
    }

    async fn read_reply(&self, resp: reqwest::Response, want: Option<(u64, &str)>) -> Result<HttpReply, String> {
        let session_id = resp.headers().get("Mcp-Session-Id")
            .and_then(|v| v.to_str().ok()).map(String::from);
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(format!("HTTP {status}: {}", truncate(&text, 200)));
        }
        let content_type = resp.headers().get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()).unwrap_or("").to_ascii_lowercase();
        let body = if content_type.contains("text/event-stream") {
            match want {
                Some((id, method)) => read_sse_response(resp, id, method).await?,
                None => Value::Null, // 通知的流响应不期待内容
            }
        } else {
            // application/json（或 202 空 body）
            let bytes = resp.bytes().await.map_err(|e| format!("响应读取失败: {e}"))?;
            if bytes.is_empty() {
                Value::Null
            } else {
                serde_json::from_slice(&bytes).map_err(|e| format!("响应 JSON 解析失败: {e}"))?
            }
        };
        Ok(HttpReply { body, session_id })
    }

    /// 工具调用（MCP tools/call）：返回拼接文本 + isError + 落盘图片引用
    /// （与 stdio 同一解析；img_cache：image 块落盘目录，设计 §2.6）
    pub async fn call_tool(&mut self, name: &str, arguments: Value, img_cache: &std::path::Path)
        -> Result<(String, bool, Vec<ImageRef>), String>
    {
        if !self.is_running() {
            self.state = "down".into();
            return Err("serverDown".into());
        }
        let id = self.next_id.fetch_add(1, Ordering::SeqCst) + 3; // 1/2 为握手保留
        let resp = match self.request(id, "tools/call", json!({
            "name": name,
            "arguments": arguments,
        }), CALL_TIMEOUT_SECS).await {
            Ok(r) => r,
            Err(e) => {
                // 连接失败/超时——即时置 down（与 stdio 进程退出同语义）
                self.state = "down".into();
                self.last_error = Some(e.clone());
                return Err(e);
            }
        };
        if let Some(err) = resp.body.get("error") {
            return Err(format!("MCP 错误: {err}"));
        }
        let (text, is_error, raws) = parse_tool_result(&resp.body["result"]);
        let images = crate::images::persist_images(img_cache, raws);
        Ok((text, is_error, images))
    }

    /// 收尾：DELETE 会话端点（规范允许，server 可清理会话态）；失败静默
    pub async fn kill(&mut self) {
        if let Some(sid) = self.session_id.clone() {
            let mut req = self.client.delete(&self.url).header("Mcp-Session-Id", sid);
            for (k, v) in &self.headers {
                req = req.header(k, v);
            }
            let _ = req.send().await;
        }
        self.state = "down".into();
    }
}

struct HttpReply {
    body: Value,
    session_id: Option<String>,
}

/// 消费 SSE 流直到目标 id 的 JSON-RPC 响应出现（server→client 通知/请求忽略）
async fn read_sse_response(resp: reqwest::Response, want_id: u64, method: &str) -> Result<Value, String> {
    use futures::StreamExt;
    let mut stream = resp.bytes_stream();
    let mut buf: Vec<u8> = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| format!("SSE 流读取失败: {e}"))?;
        buf.extend_from_slice(&chunk);
        while let Some((raw, consumed)) = take_sse_event(&buf) {
            let raw = raw.to_vec();
            buf.drain(..consumed);
            if let Some(v) = match_sse_response(&raw, want_id) {
                return Ok(v);
            }
        }
    }
    // 流结束：残余缓冲按末事件补解析（无尾空行的实现兼容）
    if !buf.is_empty() && buf.iter().any(|b| *b != b'\r' && *b != b'\n') {
        let raw = buf.clone();
        if let Some(v) = match_sse_response(&raw, want_id) {
            return Ok(v);
        }
    }
    Err(format!("{method} SSE 流结束未见 id={want_id} 响应"))
}

/// 从缓冲头部切出一个完整 SSE 事件（空行分隔，兼容 \n 与 \r\n 风格）。
/// 返回 (事件原始字节, 消费字节数)；无完整事件返回 None。
fn take_sse_event(buf: &[u8]) -> Option<(&[u8], usize)> {
    for (i, b) in buf.iter().enumerate() {
        if *b == b'\n' {
            if i + 1 < buf.len() && buf[i + 1] == b'\n' {
                return Some((&buf[..i], i + 2)); // \n\n
            }
            if i + 2 < buf.len() && buf[i + 1] == b'\r' && buf[i + 2] == b'\n' {
                return Some((&buf[..i], i + 3)); // \r\n\r\n（\n 起算的等价边界）
            }
        }
    }
    None
}

/// 提取事件 data 载荷（多行 data 按 SSE 规范以 \n 连接；注释/其他字段忽略）
fn sse_event_data(raw: &[u8]) -> String {
    let text = String::from_utf8_lossy(raw);
    let mut lines: Vec<String> = Vec::new();
    for line in text.split('\n') {
        let line = line.strip_suffix('\r').unwrap_or(line);
        if let Some(rest) = line.strip_prefix("data:") {
            lines.push(rest.strip_prefix(' ').unwrap_or(rest).to_string());
        }
    }
    lines.join("\n")
}

fn match_sse_response(raw: &[u8], want_id: u64) -> Option<Value> {
    let data = sse_event_data(raw);
    if data.is_empty() {
        return None;
    }
    match serde_json::from_str::<Value>(&data) {
        Ok(v) if v.get("id").and_then(|x| x.as_u64()) == Some(want_id) => Some(v),
        Ok(_) => {
            tracing::debug!("[mcp sse] 非目标帧: {}", &data[..data.len().min(120)]);
            None
        }
        Err(_) => None, // keep-alive 注释等非 JSON data
    }
}

fn truncate(s: &str, n: usize) -> String {
    s.chars().take(n).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn take_sse_event_variants() {
        // \n 风格
        let (raw, used) = take_sse_event(b"data: x\n\ndata: y\n\n").unwrap();
        assert_eq!(raw, b"data: x".as_slice());
        assert_eq!(used, 9);
        // \r\n 风格（事件切片带尾 \r——sse_event_data 逐行剥 \r，无影响）
        let (raw, used) = take_sse_event(b"event: message\r\ndata: x\r\n\r\nnext").unwrap();
        assert_eq!(raw, b"event: message\r\ndata: x\r".as_slice());
        assert_eq!(used, 27); // 14+2+7+4：整个事件+分隔符消费完，"next" 留在缓冲
        assert_eq!(sse_event_data(raw), "x");
        // 不完整（无空行）
        assert!(take_sse_event(b"data: x\ndata: y").is_none());
        // 边界：恰好停在 \n（后一字节未到）
        assert!(take_sse_event(b"data: x\n").is_none());
    }

    #[test]
    fn sse_event_data_join_and_filters() {
        assert_eq!(sse_event_data(b"data: hello"), "hello");
        assert_eq!(sse_event_data(b"data: a\ndata: b"), "a\nb");
        assert_eq!(sse_event_data(b"data:no-space"), "no-space");
        // event:/id:/注释行不带 data
        assert_eq!(sse_event_data(b"event: message\nid: 1\n: keep-alive"), "");
    }

    #[test]
    fn match_sse_response_by_id() {
        let target = b"event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":7,\"result\":{\"ok\":true}}";
        let v = match_sse_response(target, 7).unwrap();
        assert_eq!(v["result"]["ok"], serde_json::json!(true));
        // 他人 id / 通知 / 非 JSON 均不匹配
        assert!(match_sse_response(target, 8).is_none());
        assert!(match_sse_response(b"data: {\"jsonrpc\":\"2.0\",\"method\":\"n\"}", 7).is_none());
        assert!(match_sse_response(b": ping", 7).is_none());
    }

    #[test]
    fn chunked_stream_parsing_walkthrough() {
        // 模拟分块到达：先半事件，再补齐
        let mut buf: Vec<u8> = b"event: message\ndata: {\"id\":3,\"result\":{\"tools\":[]}}".to_vec();
        assert!(take_sse_event(&buf).is_none());
        buf.extend_from_slice(b"\n\n");
        let (raw, used) = take_sse_event(&buf).unwrap();
        assert_eq!(used, buf.len());
        assert!(match_sse_response(raw, 3).is_some());
    }
}
