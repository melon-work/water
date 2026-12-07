// ── MCP server 子进程：stdio 传输（行分隔 JSON-RPC）+ 生命周期 ──
// 崩溃隔离核心：stderr 泵（防管道满挂死）、杀进程树、超时自担——不波及宿主。
// （http 远程传输见 http.rs；对外统一句柄为下方枚举 McpServer。）

use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use dashmap::DashMap;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin};
use tokio::sync::oneshot;

use crate::protocol::{parse_tool_result, parse_tools, ImageRef, McpToolInfo, ServerConfig};

const INIT_TIMEOUT_SECS: u64 = 15;
const TOOLS_LIST_TIMEOUT_SECS: u64 = 30;
const CALL_TIMEOUT_SECS: u64 = 120;

pub struct StdioMcpServer {
    pub id: String,
    /// 存活标志：stdout 读循环退出（管道关闭=子进程死亡）时置 false
    alive: std::sync::Arc<std::sync::atomic::AtomicBool>,
    pub tools: Vec<McpToolInfo>,
    pub state: String, // starting|running|down
    pub last_error: Option<String>,
    child: Child,
    stdin: ChildStdin,
    next_id: AtomicU64,
    pending: Arc<DashMap<u64, oneshot::Sender<Value>>>,
}

impl StdioMcpServer {
    /// 启动子进程 + MCP 握手（initialize → initialized → tools/list）
    pub async fn spawn_server(cfg: &ServerConfig) -> Result<Self, String> {
        let program = cfg.command.as_deref().ok_or("stdio 传输缺 command")?;
        let mut command = tokio::process::Command::new(program);
        command.args(&cfg.args)
            .envs(&cfg.env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped()); // 泵走（防子进程 stderr 写满管道挂死）
        if let Some(cwd) = &cfg.cwd {
            command.current_dir(cwd);
        }
        let mut child = command.spawn().map_err(|e| format!("启动失败: {e}"))?;
        let pid = child.id();
        let stdin = child.stdin.take().ok_or("stdin 不可用")?;
        let stdout = child.stdout.take().ok_or("stdout 不可用")?;
        if let Some(stderr) = child.stderr.take() {
            tokio::spawn(async move {
                let mut reader = BufReader::new(stderr).lines();
                while let Ok(Some(line)) = reader.next_line().await {
                    if !line.trim().is_empty() {
                        tracing::debug!("[mcp stderr] {}", line);
                    }
                }
            });
        }

        let pending: Arc<DashMap<u64, oneshot::Sender<Value>>> = Arc::new(DashMap::new());
        let alive = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        let mut server = Self {
            id: cfg.id.clone(),
            alive: alive.clone(),
            tools: Vec::new(),
            state: "starting".into(),
            last_error: None,
            child,
            stdin,
            next_id: AtomicU64::new(0),
            pending: pending.clone(),
        };

        // stdout 读循环：按 id 回注 pending（server→client 请求 P0 忽略）
        let mut reader = BufReader::new(stdout).lines();
        let id = server.id.clone();
        let alive_flag = alive.clone();
        let pending_ref = pending.clone();
        tokio::spawn(async move {
            loop {
                match reader.next_line().await {
                    Ok(Some(line)) => {
                        let line = line.trim();
                        if line.is_empty() { continue; }
                        match serde_json::from_str::<Value>(line) {
                            Ok(v) => {
                                if let Some(rid) = v.get("id").and_then(|x| x.as_u64()) {
                                    if let Some((_, tx)) = pending.remove(&rid) {
                                        let _ = tx.send(v);
                                    }
                                } else {
                                    tracing::debug!("[mcp {id}] 通知/未知帧: {}", &line[..line.len().min(120)]);
                                }
                            }
                            Err(e) => tracing::warn!("[mcp {id}] 行解析失败: {e}"),
                        }
                    }
                    Ok(None) | Err(_) => break, // 管道关闭（子进程退出）
                }
            }
            alive_flag.store(false, std::sync::atomic::Ordering::SeqCst);
            // server 退出：清空 pending（丢弃 oneshot sender → 全部在途等待立即
            // Err("响应通道关闭")，不挂到各自超时——崩溃隔离的快速回执前提）
            pending_ref.clear();
            tracing::info!("[mcp {id}] stdout 关闭——server 判定退出，在途请求已收敛");
        });

        // MCP 握手
        let init = server.request("initialize", json!({
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": { "name": "water-mcp", "version": "0.1.0" },
        }), INIT_TIMEOUT_SECS).await.map_err(|e| format!("initialize 失败: {e}"))?;
        if init.get("error").is_some() {
            return Err(format!("initialize 被拒: {}", init["error"]));
        }
        server.notify("notifications/initialized", json!({})).await
            .map_err(|e| format!("initialized 通知失败: {e}"))?;
        let list = server.request("tools/list", json!({}), TOOLS_LIST_TIMEOUT_SECS).await
            .map_err(|e| format!("tools/list 失败: {e}"))?;
        let tools: Vec<McpToolInfo> = parse_tools(&list);
        tracing::info!("[mcp {}] pid={:?} 握手成功，发现 {} 工具", cfg.id, pid, tools.len());
        server.tools = tools;
        server.state = "running".into();
        Ok(server)
    }

    pub fn pid(&self) -> Option<u32> {
        self.child.id()
    }

    pub fn is_running(&self) -> bool {
        self.alive.load(std::sync::atomic::Ordering::SeqCst)
    }

    async fn send_line(&mut self, v: &Value) -> Result<(), String> {
        let mut line = serde_json::to_string(v).map_err(|e| e.to_string())?;
        line.push('\n');
        self.stdin.write_all(line.as_bytes()).await
            .map_err(|e| format!("stdin 写失败（server 已退出?）: {e}"))
    }

    async fn request(&mut self, method: &str, params: Value, timeout_secs: u64) -> Result<Value, String> {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst) + 1;
        let (tx, rx) = oneshot::channel();
        self.pending.insert(id, tx);
        let msg = json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params });
        if let Err(e) = self.send_line(&msg).await {
            self.pending.remove(&id);
            return Err(e);
        }
        match tokio::time::timeout(std::time::Duration::from_secs(timeout_secs), rx).await {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(_)) => { self.pending.remove(&id); Err("响应通道关闭".into()) }
            Err(_) => { self.pending.remove(&id); Err(format!("{method} 超时（{timeout_secs}s）")) }
        }
    }

    async fn notify(&mut self, method: &str, params: Value) -> Result<(), String> {
        let msg = json!({ "jsonrpc": "2.0", "method": method, "params": params });
        self.send_line(&msg).await
    }

    /// 工具调用（MCP tools/call）：返回拼接文本 + isError + 落盘图片引用
    /// （img_cache：图片缓存目录——image 块经 parse_tool_result 解出后落盘转
    /// ImageRef，设计 §2.6 反转丢图）
    pub async fn call_tool(&mut self, name: &str, arguments: Value, img_cache: &std::path::Path)
        -> Result<(String, bool, Vec<ImageRef>), String>
    {
        if !self.is_running() {
            self.state = "down".into();
            return Err("serverDown".into());
        }
        let resp = match self.request("tools/call", json!({
            "name": name,
            "arguments": arguments,
        }), CALL_TIMEOUT_SECS).await {
            Ok(v) => v,
            Err(e) => {
                // 调用失败多为 server 退出（stdin 断/超时）——即时置 down（list/status 免等 EOF 传导）
                self.state = "down".into();
                self.last_error = Some(e.clone());
                return Err(e);
            }
        };
        if let Some(err) = resp.get("error") {
            return Err(format!("MCP 错误: {err}"));
        }
        let (text, is_error, raws) = parse_tool_result(&resp["result"]);
        let images = crate::images::persist_images(img_cache, raws);
        Ok((text, is_error, images))
    }

    /// 杀进程树（Windows taskkill /T；Unix kill）
    pub async fn kill(&mut self) {
        if let Some(pid) = self.child.id() {
            #[cfg(windows)]
            {
                let _ = tokio::process::Command::new("cmd")
                    .args(["/c", &format!("taskkill /PID {pid} /T /F")])
                    .stdout(Stdio::null()).stderr(Stdio::null())
                    .status().await;
            }
            #[cfg(not(windows))]
            {
                let _ = self.child.start_kill();
            }
        }
        let _ = self.child.wait().await;
    }
}

/// 双传输 server 句柄：stdio（本地子进程）| http（streamable HTTP 远程）。
/// 门面只持有本枚举；两传输的握手/调用/收尾语义一致（超时自担、失败置 down）。
pub enum McpServer {
    Stdio(Box<StdioMcpServer>), // Child 等进程句柄大——装箱平衡变体尺寸
    Http(crate::http::HttpServer),
}

impl McpServer {
    /// 按 ServerConfig 选择传输拉起 + MCP 握手（initialize → initialized → tools/list）
    pub async fn start(cfg: &ServerConfig) -> Result<Self, String> {
        match cfg.transport() {
            "http" => {
                let url = cfg.url.clone().ok_or("http 传输缺 url")?;
                Ok(Self::Http(crate::http::HttpServer::connect(cfg, &url).await?))
            }
            _ => Ok(Self::Stdio(Box::new(StdioMcpServer::spawn_server(cfg).await?))),
        }
    }

    pub fn id(&self) -> &str {
        match self { Self::Stdio(s) => &s.id, Self::Http(s) => &s.id }
    }
    pub fn transport(&self) -> &'static str {
        match self { Self::Stdio(_) => "stdio", Self::Http(_) => "http" }
    }
    pub fn tools(&self) -> &[McpToolInfo] {
        match self { Self::Stdio(s) => &s.tools, Self::Http(s) => &s.tools }
    }
    pub fn state(&self) -> &str {
        match self { Self::Stdio(s) => &s.state, Self::Http(s) => &s.state }
    }
    pub fn last_error(&self) -> Option<&str> {
        match self { Self::Stdio(s) => s.last_error.as_deref(), Self::Http(s) => s.last_error.as_deref() }
    }
    /// http 无本地进程，恒 None
    pub fn pid(&self) -> Option<u32> {
        match self { Self::Stdio(s) => s.pid(), Self::Http(_) => None }
    }
    /// http 以连接态判定（无进程 EOF 可探）；stdio 为 stdout 存活标志
    pub fn is_running(&self) -> bool {
        match self { Self::Stdio(s) => s.is_running(), Self::Http(s) => s.is_running() }
    }
    pub async fn call_tool(&mut self, name: &str, arguments: Value, img_cache: &std::path::Path)
        -> Result<(String, bool, Vec<ImageRef>), String>
    {
        match self {
            Self::Stdio(s) => s.call_tool(name, arguments, img_cache).await,
            Self::Http(s) => s.call_tool(name, arguments, img_cache).await,
        }
    }
    /// 收尾：stdio 杀进程树；http 对会话端点发 DELETE（best-effort）
    pub async fn kill(&mut self) {
        match self { Self::Stdio(s) => s.kill().await, Self::Http(s) => s.kill().await }
    }
}

/// 配置文件读写（data/water/mcp-servers.json）
pub struct ConfigStore {
    file: std::path::PathBuf,
}

impl ConfigStore {
    pub fn new(data_dir: &std::path::Path) -> Self {
        Self { file: data_dir.join("mcp-servers.json") }
    }

    pub fn load(&self) -> Vec<ServerConfig> {
        std::fs::read_to_string(&self.file).ok()
            .and_then(|s| serde_json::from_str::<Value>(&s).ok())
            .and_then(|v| v["servers"].as_array().map(|a| {
                a.iter().filter_map(|c| serde_json::from_value::<ServerConfig>(c.clone()).ok()).collect()
            }))
            .unwrap_or_default()
    }

    pub fn save(&self, servers: &[ServerConfig]) -> Result<(), String> {
        if let Some(parent) = self.file.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let tmp = self.file.with_extension("tmp");
        std::fs::write(&tmp, serde_json::to_string_pretty(&json!({ "servers": servers })).map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?;
        std::fs::rename(&tmp, &self.file).map_err(|e| e.to_string())
    }

    pub fn upsert(&self, cfg: ServerConfig) -> Result<Vec<ServerConfig>, String> {
        let mut all = self.load();
        match all.iter().position(|s| s.id == cfg.id) {
            Some(i) => all[i] = cfg,
            None => all.push(cfg),
        }
        self.save(&all)?;
        Ok(all)
    }

    pub fn remove(&self, id: &str) -> Result<Vec<ServerConfig>, String> {
        let mut all = self.load();
        all.retain(|s| s.id != id);
        self.save(&all)?;
        Ok(all)
    }
}

/// 从注入全名反解已废弃（sanitize 不可逆，见 protocol::resolve_original_tool_name）

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn config_roundtrip() {
        let tmp = tempfile::tempdir().unwrap();
        let cs = ConfigStore::new(tmp.path());
        let cfg = ServerConfig {
            id: "mock".into(), command: Some("python".into()),
            args: vec!["server.py".into()],
            env: HashMap::new(), cwd: None,
            url: None, headers: HashMap::new(),
        };
        cs.upsert(cfg.clone()).unwrap();
        let loaded = cs.load();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].id, "mock");
        assert_eq!(loaded[0].transport(), "stdio");
        cs.remove("mock").unwrap();
        assert!(cs.load().is_empty());
    }

    #[test]
    fn config_roundtrip_http_entry() {
        let tmp = tempfile::tempdir().unwrap();
        let cs = ConfigStore::new(tmp.path());
        let mut headers = HashMap::new();
        headers.insert("Authorization".to_string(), "Bearer sk-x".to_string());
        let cfg = ServerConfig {
            id: "web-search".into(), command: None,
            args: Vec::new(), env: HashMap::new(), cwd: None,
            url: Some("https://open.bigmodel.cn/api/mcp/web_search_prime/mcp".into()),
            headers,
        };
        cs.upsert(cfg).unwrap();
        let loaded = cs.load();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].transport(), "http");
        assert_eq!(loaded[0].url.as_deref(), Some("https://open.bigmodel.cn/api/mcp/web_search_prime/mcp"));
        assert_eq!(loaded[0].headers.get("Authorization").map(|s| s.as_str()), Some("Bearer sk-x"));
        assert!(loaded[0].command.is_none()); // http 条目无 command 反序列化不报错
    }
}
