// ── #water-mcp 协议类型 + 错误（-32160..-32169）──

use serde::{Deserialize, Serialize};
use serde_json::Value;

use base64::Engine as _;

// ── 图片引用（跨 crate 统一契约，water-usecomputer 设计 §2.1）──
// 四个镜像 crate（llm/agent/tools/mcp）逐字一致，防漂移靠契约测试门禁（D7）。

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageRef {
    pub path: String,
    /// "image/png" | "image/jpeg"
    pub media_type: String,
    pub width: u32,
    pub height: u32,
}

/// MCP image 块原始载荷（parse_tool_result 解析产物——base64 已解码、mime 已归一；
/// 落盘转 ImageRef 由调用方承担（images.rs），保持本函数纯解析可测）
#[derive(Debug, Clone, PartialEq)]
pub struct RawImage {
    pub data: Vec<u8>,
    pub media_type: String,
}

/// server 配置（data/water/mcp-servers.json 条目）
/// 传输二选一：stdio（command/args/env/cwd）或 http（url/headers——streamable HTTP 远程 server）。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerConfig {
    pub id: String,
    /// stdio 传输：可执行命令（与 url 二选一）
    pub command: Option<String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: std::collections::HashMap<String, String>,
    #[serde(default)]
    pub cwd: Option<String>,
    /// http 传输：远程 MCP endpoint（与 command 二选一）
    pub url: Option<String>,
    /// http 传输：附加请求头（如 Authorization: Bearer <key>；明文本机文件，list RPC 不回传）
    #[serde(default)]
    pub headers: std::collections::HashMap<String, String>,
}

impl ServerConfig {
    /// 传输类型："stdio" | "http"
    pub fn transport(&self) -> &'static str {
        if self.url.is_some() { "http" } else { "stdio" }
    }

    /// 校验：id 必填；url 与 command 恰好其一且非空
    pub fn validate(&self) -> Result<(), String> {
        if self.id.trim().is_empty() {
            return Err("id 必填".into());
        }
        match (&self.url, &self.command) {
            (Some(_), Some(_)) => Err("url 与 command 二选一（stdio 本地命令 / http 远程 endpoint）".into()),
            (Some(u), None) if u.trim().is_empty() => Err("url 不能为空".into()),
            (Some(_), None) => Ok(()),
            (None, Some(c)) if c.trim().is_empty() => Err("command 不能为空".into()),
            (None, Some(_)) => Ok(()),
            (None, None) => Err("url 与 command 必填其一（stdio 本地命令 / http 远程 endpoint）".into()),
        }
    }
}

/// 配置回显（mcp/server/list 附带——mcp-detail 详情/编辑页数据源）：
/// command/args/env/cwd/url；headers 明文有意不回传（不出本机进程边界，
/// 编辑留空=后端沿用已存值，见 merge_edit）。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerConfigEcho {
    pub command: Option<String>,
    pub args: Vec<String>,
    pub env: std::collections::HashMap<String, String>,
    pub cwd: Option<String>,
    pub url: Option<String>,
}

impl From<&ServerConfig> for ServerConfigEcho {
    fn from(c: &ServerConfig) -> Self {
        Self {
            command: c.command.clone(),
            args: c.args.clone(),
            env: c.env.clone(),
            cwd: c.cwd.clone(),
            url: c.url.clone(),
            // headers 不回显（协议 §2：明文密钥不出本机）
        }
    }
}

/// 编辑合并（mcp/server/update 语义核心）：incoming.headers 为空 → 沿用已存
/// （headers 明文不回显——前端编辑留空=不修改的唯一后端支撑点）；
/// 非空 → 整体替换（无逐键合并——密钥轮换按整组覆盖，清空场景经删除重建）。
pub fn merge_edit(existing: &ServerConfig, incoming: ServerConfig) -> ServerConfig {
    let mut merged = incoming;
    if merged.headers.is_empty() {
        merged.headers = existing.headers.clone();
    }
    merged
}

/// 发现的工具（MCP tools/list 条目）
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpToolInfo {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub input_schema: Value,
}

/// server 运行态（mcp/server/list 条目）
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerStatus {
    pub id: String,
    pub state: String, // starting|running|down
    pub transport: String, // stdio|http
    pub tool_count: usize,
    pub pid: Option<u32>, // http 无进程恒 null
    pub last_error: Option<String>,
    /// 配置回显（headers 除外）；运行实例但配置文件缺失的异常条目为 None
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config: Option<ServerConfigEcho>,
}

/// MCP tools/call 结果解析（stdio/http 同一 JSON-RPC 形状）：拼接 text 内容 +
/// isError + image 块收集。设计 §2.6 反转（原实现显式丢弃 image 块）：base64
/// 解码 + mimeType 归一（image/jpg→image/jpeg）后交调用方落盘（images.rs）——
/// 无条件产图（D12：能力适配在消费侧）。mime 非 png/jpeg → 跳过该图 + 日志
///（不失败整个结果）；无条件产图指 png/jpeg 通道畅通，非白名单格式本就无处可落。
pub fn parse_tool_result(result: &Value) -> (String, bool, Vec<RawImage>) {
    let is_error = result.get("isError").and_then(|v| v.as_bool()).unwrap_or(false);
    let mut images: Vec<RawImage> = Vec::new();
    let text: String = result["content"].as_array()
        .map(|a| a.iter().filter_map(|c| {
            match c.get("type").and_then(|t| t.as_str()) {
                Some("text") => Some(c.get("text").and_then(|t| t.as_str()).unwrap_or("").to_string()),
                Some("image") => {
                    // mimeType 归一：小写 + image/jpg → image/jpeg；白名单外跳过 + 日志
                    let mime = c.get("mimeType").and_then(|m| m.as_str()).unwrap_or("")
                        .to_ascii_lowercase();
                    let media_type = match mime.as_str() {
                        "image/png" => "image/png",
                        "image/jpeg" | "image/jpg" => "image/jpeg",
                        _ => {
                            tracing::warn!("[mcp] 跳过图片块（mimeType 不支持: {mime:?}，白名单 image/png、image/jpeg）");
                            return None;
                        }
                    };
                    let data = c.get("data").and_then(|d| d.as_str())
                        .and_then(|d| base64::engine::general_purpose::STANDARD.decode(d).ok());
                    match data {
                        Some(data) if !data.is_empty() => {
                            images.push(RawImage { data, media_type: media_type.into() });
                            None
                        }
                        _ => {
                            tracing::warn!("[mcp] 跳过图片块（data 缺失或 base64 解码失败）");
                            None
                        }
                    }
                }
                _ => None,
            }
        }).collect::<Vec<_>>().join("\n"))
        .unwrap_or_default();
    (text, is_error, images)
}

/// MCP tools/list 响应解析（stdio/http 共用）
pub fn parse_tools(list: &Value) -> Vec<McpToolInfo> {
    list["result"]["tools"].as_array()
        .map(|a| a.iter().map(|t| McpToolInfo {
            name: t["name"].as_str().unwrap_or("").to_string(),
            description: t["description"].as_str().unwrap_or("").to_string(),
            input_schema: if t.get("inputSchema").map(|v| v.is_object()).unwrap_or(false) { t["inputSchema"].clone() } else { serde_json::json!({"type":"object"}) },
        }).filter(|t| !t.name.is_empty()).collect())
        .unwrap_or_default()
}

#[derive(Debug)]
pub enum McpError {
    Invalid(String),      // -32160 配置/参数非法
    ServerNotFound(String),// -32161 server 不存在
    SpawnFailed(String),  // -32162 子进程启动/握手失败
    ServerDown(String),   // -32163 server 已退出/不可达（工具失败回执 reason=serverDown）
    ToolCallFailed(String),// -32164 MCP 工具调用失败
    Internal(String),     // -32169
}

impl McpError {
    pub fn code(&self) -> i64 {
        match self {
            McpError::Invalid(_) => -32160,
            McpError::ServerNotFound(_) => -32161,
            McpError::SpawnFailed(_) => -32162,
            McpError::ServerDown(_) => -32163,
            McpError::ToolCallFailed(_) => -32164,
            McpError::Internal(_) => -32169,
        }
    }
}

impl std::fmt::Display for McpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            McpError::Invalid(m) => write!(f, "invalid: {m}"),
            McpError::ServerNotFound(m) => write!(f, "server not found: {m}"),
            McpError::SpawnFailed(m) => write!(f, "spawn failed: {m}"),
            McpError::ServerDown(m) => write!(f, "server down: {m}"),
            McpError::ToolCallFailed(m) => write!(f, "tool call failed: {m}"),
            McpError::Internal(m) => write!(f, "internal: {m}"),
        }
    }
}

impl std::error::Error for McpError {}

/// 工具名净化：小写、非 [a-z0-9-] → '-'（tools/register 前缀规则要求）
pub fn sanitize_name(s: &str) -> String {
    s.chars().map(|c| match c {
        c if c.is_ascii_lowercase() || c.is_ascii_digit() => c,
        c if c.is_ascii_uppercase() => c.to_ascii_lowercase(),
        _ => '-',
    }).collect()
}

/// 注入工具全名：mcp_{serverId}_{toolName}
pub fn injected_tool_name(server_id: &str, tool_name: &str) -> String {
    format!("mcp_{}_{}", sanitize_name(server_id), sanitize_name(tool_name))
}

/// 注入全名 → 远端原始工具名。sanitize 不可逆（web_search_prime → web-search-prime
/// 的下划线信息已丢），字符串回剥必然错位——须按发现清单逐一重算注入名匹配。
pub fn resolve_original_tool_name(tools: &[McpToolInfo], server_id: &str, injected: &str) -> Option<String> {
    tools.iter()
        .find(|t| injected_tool_name(server_id, &t.name) == injected)
        .map(|t| t.name.clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_and_injected_name() {
        assert_eq!(sanitize_name("GitHub.Kit"), "github-kit");
        assert_eq!(injected_tool_name("github.kit", "create_issue"), "mcp_github-kit_create-issue");
        // 前缀规则自检：source mcp:github.kit → 前缀 mcp_github-kit_
        assert!(injected_tool_name("github.kit", "x").starts_with("mcp_github-kit_"));
    }

    #[test]
    fn resolve_original_name_roundtrip() {
        // 智谱实测形状：原始名含下划线，注入名被 sanitize 成连字符——回剥必错，反查可逆
        let tools = vec![
            McpToolInfo { name: "web_search_prime".into(), description: String::new(), input_schema: Value::Null },
            McpToolInfo { name: "echo".into(), description: String::new(), input_schema: Value::Null },
        ];
        assert_eq!(
            resolve_original_tool_name(&tools, "web-search", "mcp_web-search_web-search-prime").as_deref(),
            Some("web_search_prime"),
        );
        assert_eq!(
            resolve_original_tool_name(&tools, "mock", "mcp_mock_echo").as_deref(),
            Some("echo"),
        );
        // 清单外（漂移）与它家前缀均反查不到
        assert!(resolve_original_tool_name(&tools, "mock", "mcp_mock_ghost").is_none());
        assert!(resolve_original_tool_name(&tools, "mock", "mcp_other_echo").is_none());
    }

    #[test]
    fn error_codes() {
        assert_eq!(McpError::Invalid("x".into()).code(), -32160);
        assert_eq!(McpError::ServerNotFound("x".into()).code(), -32161);
        assert_eq!(McpError::SpawnFailed("x".into()).code(), -32162);
        assert_eq!(McpError::ServerDown("x".into()).code(), -32163);
        assert_eq!(McpError::ToolCallFailed("x".into()).code(), -32164);
        assert_eq!(McpError::Internal("x".into()).code(), -32169);
    }

    /// ImageRef wire 契约（跨 crate 统一，D7 防漂移）：camelCase 四字段
    #[test]
    fn image_ref_wire_contract() {
        let r = ImageRef {
            path: "C:\\x\\a.jpg".into(), media_type: "image/jpeg".into(),
            width: 1920, height: 1080,
        };
        let v = serde_json::to_value(&r).unwrap();
        assert_eq!(v, serde_json::json!({
            "path": "C:\\x\\a.jpg", "mediaType": "image/jpeg",
            "width": 1920, "height": 1080,
        }));
        let back: ImageRef = serde_json::from_value(v).unwrap();
        assert_eq!(back, r);
    }

    fn cfg(id: &str, url: Option<&str>, command: Option<&str>) -> ServerConfig {
        ServerConfig {
            id: id.into(), url: url.map(String::from), command: command.map(String::from),
            args: Vec::new(), env: Default::default(), cwd: None, headers: Default::default(),
        }
    }

    /// 配置回显不含 headers（明文密钥不出本机——wire 契约锁定）
    #[test]
    fn server_config_echo_omits_headers() {
        let mut cfg = cfg("web-search", Some("https://x/mcp"), None);
        cfg.headers.insert("Authorization".into(), "Bearer sk-x".into());
        cfg.args = vec!["-y".into()];
        let v = serde_json::to_value(ServerConfigEcho::from(&cfg)).unwrap();
        assert_eq!(v, serde_json::json!({
            "command": null, "args": ["-y"], "env": {},
            "cwd": null, "url": "https://x/mcp",
        }));
        assert!(!v.to_string().contains("sk-x"));
        assert!(!v.to_string().contains("Authorization"));
    }

    /// merge_edit：headers 空=沿用已存（留空不修改）；非空=整体替换
    #[test]
    fn merge_edit_headers_semantics() {
        let mut existing = cfg("web-search", Some("https://old/mcp"), None);
        existing.headers.insert("Authorization".into(), "Bearer sk-old".into());
        existing.headers.insert("X-Extra".into(), "1".into());

        // 留空 → 沿用已存整组（url 等其余字段按提交值替换）
        let mut incoming = cfg("web-search", Some("https://new/mcp"), None);
        incoming.headers = Default::default();
        let merged = merge_edit(&existing, incoming);
        assert_eq!(merged.url.as_deref(), Some("https://new/mcp"));
        assert_eq!(merged.headers.len(), 2);
        assert_eq!(merged.headers.get("Authorization").map(|s| s.as_str()), Some("Bearer sk-old"));

        // 非空 → 整体替换（不逐键合并：只交新键，旧 X-Extra 不残留）
        let mut incoming = cfg("web-search", Some("https://new/mcp"), None);
        incoming.headers.insert("Authorization".into(), "Bearer sk-new".into());
        let merged = merge_edit(&existing, incoming);
        assert_eq!(merged.headers.len(), 1);
        assert_eq!(merged.headers.get("Authorization").map(|s| s.as_str()), Some("Bearer sk-new"));
    }

    /// list 条目 wire 形状：camelCase + config 回显内嵌（headers 除外）
    #[test]
    fn server_status_wire_with_config_echo() {
        let cfg = cfg("github", None, Some("npx"));
        let st = ServerStatus {
            id: "github".into(), state: "running".into(), transport: "stdio".into(),
            tool_count: 3, pid: Some(1234), last_error: None,
            config: Some(ServerConfigEcho::from(&cfg)),
        };
        let v = serde_json::to_value(&st).unwrap();
        assert_eq!(v["toolCount"], 3);
        assert_eq!(v["config"]["command"], "npx");
        assert_eq!(v["config"]["url"], Value::Null);
        assert!(v.get("headers").is_none());
        // config 缺省（异常条目）→ 字段整体不出（skip_serializing_if）
        let st_bare = ServerStatus {
            id: "x".into(), state: "down".into(), transport: "http".into(),
            tool_count: 0, pid: None, last_error: None, config: None,
        };
        let v_bare = serde_json::to_value(&st_bare).unwrap();
        assert!(v_bare.get("config").is_none());
    }

    #[test]
    fn validate_transport_xor() {
        assert!(cfg("a", None, Some("npx")).validate().is_ok());
        assert!(cfg("a", Some("https://x/mcp"), None).validate().is_ok());
        assert_eq!(cfg("a", Some("https://x/mcp"), Some("npx")).validate().unwrap_err(), "url 与 command 二选一（stdio 本地命令 / http 远程 endpoint）");
        assert_eq!(cfg("a", None, None).validate().unwrap_err(), "url 与 command 必填其一（stdio 本地命令 / http 远程 endpoint）");
        assert_eq!(cfg("", Some("https://x/mcp"), None).validate().unwrap_err(), "id 必填");
        assert!(cfg("a", Some("  "), None).validate().is_err());
        assert!(cfg("a", None, Some("")).validate().is_err());
        assert_eq!(cfg("a", None, Some("npx")).transport(), "stdio");
        assert_eq!(cfg("a", Some("https://x/mcp"), None).transport(), "http");
    }

    /// §2.6 反转断言（原 parse_tool_result_text_join 断言丢弃 image 块）：
    /// text+image 混合输入 → content 含 text 拼接 + images 保留正确 ImageRef
    ///（宽高与写入文件一致；缓存路径用临时目录注入，不污染仓库）
    #[test]
    fn parse_tool_result_keeps_image_blocks() {
        use base64::Engine;
        fn b64(data: &[u8]) -> String {
            base64::engine::general_purpose::STANDARD.encode(data)
        }
        // 最小 PNG 头（签名 + IHDR，宽 3 高 2）
        let png = {
            let mut b = vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A];
            b.extend_from_slice(&13u32.to_be_bytes());
            b.extend_from_slice(b"IHDR");
            b.extend_from_slice(&3u32.to_be_bytes());
            b.extend_from_slice(&2u32.to_be_bytes());
            b.extend_from_slice(&[8, 6, 0, 0, 0]);
            b
        };
        let r = serde_json::json!({
            "content": [
                { "type": "text", "text": "a" },
                { "type": "image", "data": b64(&png), "mimeType": "image/png" },
                { "type": "text", "text": "b" },
                { "type": "image", "data": "!!非base64!!", "mimeType": "image/png" }, // 解码失败→跳过
                { "type": "image", "data": b64(&png), "mimeType": "image/webp" },    // 白名单外→跳过
            ],
            "isError": false
        });
        let (text, is_error, raws) = parse_tool_result(&r);
        assert_eq!(text, "a\nb");
        assert!(!is_error);
        assert_eq!(raws.len(), 1, "非法块须跳过且不影响其余内容");
        assert_eq!(raws[0].media_type, "image/png");
        assert_eq!(raws[0].data, png);
        // 落盘 → ImageRef：宽高嗅探值与写入文件内容逐字节一致
        let tmp = tempfile::tempdir().unwrap();
        let refs = crate::images::persist_images(&tmp.path().join("images"), raws);
        assert_eq!(refs.len(), 1);
        assert_eq!((refs[0].width, refs[0].height), (3, 2));
        assert_eq!(refs[0].media_type, "image/png");
        assert_eq!(std::fs::read(&refs[0].path).unwrap(), png);
        // mimeType 归一：image/jpg → image/jpeg
        let jpg = serde_json::json!({
            "content": [{ "type": "image", "data": b64(&png), "mimeType": "image/jpg" }],
            "isError": false
        });
        let (_, _, raws) = parse_tool_result(&jpg);
        assert_eq!(raws[0].media_type, "image/jpeg");
        // 纯文本/错误/空形状照旧
        let err = serde_json::json!({ "content": [{ "type": "text", "text": " boom" }], "isError": true });
        assert_eq!(parse_tool_result(&err).1, true);
        let empty = serde_json::json!({});
        let (t, e, imgs) = parse_tool_result(&empty);
        assert_eq!((t.as_str(), e, imgs.len()), ("", false, 0));
    }

    #[test]
    fn parse_tools_variants() {
        let list = serde_json::json!({ "result": { "tools": [
            { "name": "webSearchPrime", "description": "d", "inputSchema": { "type": "object", "properties": {} } },
            { "name": "", "description": "无名过滤" },
            { "name": "noSchema" },
        ]}});
        let tools = parse_tools(&list);
        assert_eq!(tools.len(), 2); // 空名被滤掉；缺 schema 兜底 object
        assert_eq!(tools[0].name, "webSearchPrime");
        assert_eq!(tools[1].input_schema, serde_json::json!({ "type": "object" }));
        assert!(parse_tools(&serde_json::json!({})).is_empty());
    }
}
