// ── web_fetch：URL 抓取转文本（批3 能力路线图）──
// 定位：web_search 由 water-mcp 默认配置智谱联网搜索覆盖（配置层默认），
// URL 正文抓取此前只能 bash curl——受 egress 升 C 审批且无 HTML 清洗。
// 风险模型：risk b + guard egress 白名单联动（guard engine web_fetch 分支：
// host 非白名单升 C——与 bash egress 同语义）；本机/私网/云元数据 host 工具侧
// 硬拒（SSRF 字符串级防护，不做 DNS 解析后校验——rebinding 属已知边界）。
// Content-Type 限文本族：html/xhtml/xml 剥标签转结构化纯文本，text/*|json 原样；
// 30KB 截断。
//
// ── 代理三模式（2026-11-10 设置页 #water-tools/webfetch 共享配置节）──
// env（缺省）= reqwest 读 HTTP(S)_PROXY/NO_PROXY 环境变量（与 manifest
// config.env 注入方案兼容——默认模式零行为变化，存量部署无感升级）；
// custom = 设置页显式代理地址 + noProxy 名单（域后缀/IP/CIDR，工具侧
// 自匹配决定单请求走代理或直连）；off = 强制直连（清 env 代理）。
// 现拉 fail-safe：config/get 失败/脏值回退 env 模式（config/changed 广播
// 不达插件进程——现拉是 ui.settings 消费插件的正确范式）。
// 代理失败自动直连重试一次（正文头部标注），国内目标代理故障不至于全死。

use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{json, Value};

use crate::protocol::{Effect, Risk, ToolOutput};
use crate::registry::{Tool, ToolContext, ToolSpec};
use crate::rpc;
use crate::State;

pub struct WebFetchTool;

const FETCH_TIMEOUT_SECS: u64 = 15;
const BODY_MAX_BYTES: usize = 2 * 1024 * 1024;
const TEXT_MAX_BYTES: usize = 30 * 1024;

/// 设置页共享配置节（ui.settings 落盘 shared/#water-tools/webfetch.json）
const WEBFETCH_PROXY_SECTION: &str = "#water-tools/webfetch";
/// custom 模式 noProxy 缺省名单（与两台远端 manifest env 部署值一致）
const DEFAULT_NO_PROXY: &str =
    "localhost,127.0.0.1,.bigmodel.cn,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProxyMode {
    /// 跟随环境变量（缺省；reqwest 默认行为）
    Env,
    /// 设置页显式代理
    Custom,
    /// 强制直连（忽略环境变量）
    Off,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProxySettings {
    pub mode: ProxyMode,
    pub url: String,
    pub no_proxy: String,
}

impl Default for ProxySettings {
    fn default() -> Self {
        Self {
            mode: ProxyMode::Env,
            url: String::new(),
            no_proxy: DEFAULT_NO_PROXY.into(),
        }
    }
}

/// section 值解析 → 代理设置（容忍缺 key/脏值 → env 缺省；custom 的 url
/// 非 http(s):// 前缀降级 env——fail-safe 只回缺省档，不让脏配置炸执行）
pub fn parse_proxy_settings(v: &Value) -> ProxySettings {
    let mut s = ProxySettings::default();
    match v.get("proxyMode").and_then(|m| m.as_str()) {
        Some("custom") => {
            let url = v
                .get("proxyUrl")
                .and_then(|u| u.as_str())
                .unwrap_or("")
                .trim()
                .to_string();
            let scheme_ok = url.starts_with("http://") || url.starts_with("https://");
            if scheme_ok {
                s.mode = ProxyMode::Custom;
                s.url = url;
                s.no_proxy = v
                    .get("noProxy")
                    .and_then(|n| n.as_str())
                    .map(str::trim)
                    .filter(|n| !n.is_empty())
                    .unwrap_or(DEFAULT_NO_PROXY)
                    .to_string();
            }
        }
        Some("off") => s.mode = ProxyMode::Off,
        _ => {}
    }
    s
}

/// 环境变量里是否存在任一代理变量（env 模式下判定"本次是否实际走代理"——
/// 决定直连重试是否有意义）
fn env_proxy_active() -> bool {
    [
        "HTTPS_PROXY",
        "HTTP_PROXY",
        "ALL_PROXY",
        "https_proxy",
        "http_proxy",
        "all_proxy",
    ]
    .iter()
    .any(|k| std::env::var_os(k).is_some_and(|v| !v.is_empty()))
}

/// host 是否命中 no_proxy 名单：域后缀（bigmodel.cn 与 .bigmodel.cn 等价，
/// 匹配自身与全部子域）、精确 IP、IPv4 CIDR 包含。"*" 全匹配。
pub fn host_matches_no_proxy(host: &str, list: &str) -> bool {
    list.split(',')
        .map(str::trim)
        .filter(|e| !e.is_empty())
        .any(|entry| {
            if entry == "*" {
                return true;
            }
            let bare = entry.trim_start_matches('.');
            if host == bare || host.ends_with(&format!(".{bare}")) {
                return true;
            }
            // IPv4 CIDR
            if let Some((ip_s, len_s)) = bare.split_once('/') {
                if let (Ok(ip), Ok(len)) =
                    (ip_s.parse::<std::net::Ipv4Addr>(), len_s.parse::<u32>())
                {
                    if let Ok(h) = host.parse::<std::net::Ipv4Addr>() {
                        let shift = 32 - len;
                        return (u32::from(ip) >> shift) == (u32::from(h) >> shift);
                    }
                }
            }
            false
        })
}

/// 按设置构建 HTTP 客户端。返回 (client, is_direct)：is_direct=该请求不走
/// 任何代理（off / custom 名单命中）——直连请求失败不再触发直连重试。
fn build_fetch_client(p: &ProxySettings, host: &str) -> Result<(reqwest::Client, bool), String> {
    let base = || {
        reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(FETCH_TIMEOUT_SECS))
            .redirect(reqwest::redirect::Policy::limited(5))
    };
    match p.mode {
        ProxyMode::Off => Ok((base().no_proxy().build().map_err(e_client)?, true)),
        ProxyMode::Custom if host_matches_no_proxy(host, &p.no_proxy) => {
            Ok((base().no_proxy().build().map_err(e_client)?, true))
        }
        ProxyMode::Custom => {
            let proxy = reqwest::Proxy::all(&p.url)
                .map_err(|e| format!("代理地址无效 '{}': {e}", p.url))?;
            Ok((base().proxy(proxy).build().map_err(e_client)?, false))
        }
        ProxyMode::Env => Ok((base().build().map_err(e_client)?, !env_proxy_active())),
    }
}

/// 强制直连客户端（代理失败重试用；清 env 代理）
fn build_direct_client() -> Result<reqwest::Client, String> {
    reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(FETCH_TIMEOUT_SECS))
        .redirect(reqwest::redirect::Policy::limited(5))
        .no_proxy()
        .build()
        .map_err(|e| format!("HTTP 客户端构建失败: {e}"))
}

fn e_client(e: reqwest::Error) -> String {
    format!("HTTP 客户端构建失败: {e}")
}

/// 现拉设置页代理配置（每次 web_fetch 调用读当时的值；失败回退 env 缺省）
async fn load_proxy_settings(state: &Arc<State>) -> ProxySettings {
    match rpc::call_plugin_rpc(
        state,
        "#core-config",
        "config/get",
        json!({ "section": WEBFETCH_PROXY_SECTION, "scope": "shared" }),
        5,
    )
    .await
    {
        Ok(v) => parse_proxy_settings(&v),
        Err(_) => ProxySettings::default(),
    }
}

/// 轻量 URL 解析：scheme 限定 http/https，返回 (scheme, host 小写)
pub fn parse_url(url: &str) -> Result<(String, String), String> {
    let (scheme, rest) = url
        .split_once("://")
        .ok_or_else(|| "URL 缺 scheme（http:// 或 https://）。".to_string())?;
    if scheme != "http" && scheme != "https" {
        return Err(format!("不支持的 scheme '{scheme}'（仅 http/https）。"));
    }
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let host_port = authority.rsplit('@').next().unwrap_or(authority);
    let host = host_port
        .split(':')
        .next()
        .unwrap_or("")
        .trim_matches(|c| c == '[' || c == ']')
        .to_lowercase();
    if host.is_empty() {
        return Err("URL host 为空。".into());
    }
    Ok((scheme.to_string(), host))
}

/// SSRF 硬拒清单：localhost 族 / 私网 / 环回 / 链路本地 / 云元数据（字符串级）
pub fn is_blocked_host(host: &str) -> bool {
    if host == "localhost"
        || host.ends_with(".localhost")
        || host == "0.0.0.0"
        || host == "::1"
        || host == "metadata.google.internal"
        || host == "169.254.169.254"
        || host == "100.100.100.200"
    {
        return true;
    }
    let segs: Vec<&str> = host.split('.').collect();
    if segs.len() == 4
        && segs
            .iter()
            .all(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
    {
        let oct: Vec<u32> = segs.iter().map(|s| s.parse().unwrap_or(999)).collect();
        if oct.iter().all(|x| *x <= 255) {
            let (a, b) = (oct[0], oct[1]);
            return a == 127
                || a == 10
                || a == 0
                || (a == 172 && (16..=31).contains(&b))
                || (a == 192 && b == 168)
                || (a == 169 && b == 254);
        }
    }
    false
}

/// HTML → 结构化纯文本（html2text 剥标签保留标题/链接/列表结构；
/// 0.17 起 from_read 返回 Result——失败兜底原样返回，由上层截断兜住）
fn html_to_text(html: &str) -> String {
    html2text::from_read(html.as_bytes(), 100).unwrap_or_else(|_| html.to_string())
}

/// 30KB 截断（字符级，避免切坏多字节）
fn truncate_text(text: &str) -> (String, bool) {
    if text.chars().count() <= TEXT_MAX_BYTES {
        return (text.to_string(), false);
    }
    let head: String = text.chars().take(TEXT_MAX_BYTES).collect();
    (format!("{head}\n\n[web_fetch 截断：内容超过 30KB]"), true)
}

#[async_trait]
impl Tool for WebFetchTool {
    fn name(&self) -> &str {
        "web_fetch"
    }
    fn risk_level(&self) -> Risk {
        Risk::B
    }

    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "web_fetch".into(),
            effect: Effect::ReadOnly,
            description: "抓取网页/接口并转为纯文本（HTML 剥标签保留结构，text/json 原样；30KB 截断）。读文档、查 API 说明、拉取公开数据用。出站域名须在 egress.allow 白名单，否则审批。".into(),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "url": { "type": "string", "description": "目标 URL（http/https）" }
                },
                "required": ["url"],
            }),
        }
    }

    async fn execute(&self, args: Value, ctx: &ToolContext) -> ToolOutput {
        let url = args["url"].as_str().unwrap_or("").trim();
        if url.is_empty() {
            return ToolOutput::err("缺少 url 参数。");
        }
        let (_scheme, host) = match parse_url(url) {
            Ok(v) => v,
            Err(e) => return ToolOutput::err(&e),
        };
        if is_blocked_host(&host) {
            return ToolOutput::err(&format!(
                "目标 host '{host}' 被拒绝（本机/私网/云元数据不可经 web_fetch 出网）。"
            ));
        }
        // 代理模式（设置页现拉；缺省 env=行为与历史版本一致）+ 执行
        // （风险闸在 guard：非白名单域名升 C 审批）
        let settings = load_proxy_settings(&ctx.state).await;
        let (client, is_direct) = match build_fetch_client(&settings, &host) {
            Ok(v) => v,
            Err(e) => return ToolOutput::err(&e),
        };
        let mut fell_back = false;
        let resp = match client
            .get(url)
            .header("User-Agent", "melon-water-tools/0.1")
            .send()
            .await
        {
            Ok(r) => r,
            // 代理路径失败 → 直连重试一次（国内目标代理故障不至于全死；直连请求
            // 失败则无重试意义）。重试仍失败以双错误返回，代理是否可达一目了然。
            Err(e) if !is_direct => {
                tracing::info!(
                    "[web_fetch] 代理请求失败（mode={:?} url={}）：{e}，直连重试",
                    settings.mode,
                    settings.url
                );
                let direct = match build_direct_client() {
                    Ok(c) => c,
                    Err(e2) => return ToolOutput::err(&format!("{e2}")),
                };
                match direct
                    .get(url)
                    .header("User-Agent", "melon-water-tools/0.1")
                    .send()
                    .await
                {
                    Ok(r2) => {
                        fell_back = true;
                        r2
                    }
                    Err(e2) => {
                        return ToolOutput::err(&format!("请求失败（代理: {e}；直连重试: {e2}）。"))
                    }
                }
            }
            Err(e) => return ToolOutput::err(&format!("请求失败: {e}")),
        };
        let status = resp.status();
        if !status.is_success() {
            return ToolOutput::err(&format!("HTTP {status}（{host}）。"));
        }
        let ctype = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_lowercase();
        let base = ctype.split(';').next().unwrap_or("").trim().to_string();
        let is_html = base.contains("html") || base.contains("xml");
        let is_textual =
            is_html || base.starts_with("text/") || base == "application/json" || base.is_empty();
        if !is_textual {
            return ToolOutput::err(&format!(
                "Content-Type '{base}' 非文本族——web_fetch 只服务文档/接口读取。"
            ));
        }
        let body = match resp.bytes().await {
            Ok(b) => b,
            Err(e) => return ToolOutput::err(&format!("响应读取失败: {e}")),
        };
        if body.len() > BODY_MAX_BYTES {
            return ToolOutput::err(&format!("响应过大（{}KB > 2MB 上限）。", body.len() / 1024));
        }
        let raw = String::from_utf8_lossy(&body);
        let text = if is_html {
            html_to_text(&raw)
        } else {
            raw.into_owned()
        };
        let (content, truncated) = truncate_text(&text);
        let note = if fell_back {
            "[代理失败，已直连重试]\n"
        } else {
            ""
        };
        let mut out = ToolOutput::ok(
            format!("[web_fetch {url}]{note}\n\n{content}"),
            format!("{host} {}B", text.len()),
        );
        out.truncated = truncated;
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn url_parsing_scheme_and_host() {
        assert_eq!(
            parse_url("https://Example.com:8443/a?b=1").unwrap(),
            ("https".into(), "example.com".into())
        );
        assert_eq!(
            parse_url("http://user:pw@host.io/x").unwrap(),
            ("http".into(), "host.io".into())
        );
        assert!(parse_url("ftp://x.io/").is_err(), "非 http/https 拒");
        assert!(parse_url("example.com/x").is_err(), "缺 scheme 拒");
        assert!(parse_url("https:///x").is_err(), "空 host 拒");
    }

    #[test]
    fn ssrf_hosts_blocked() {
        for h in [
            "localhost",
            "app.localhost",
            "127.0.0.1",
            "0.0.0.0",
            "::1",
            "10.1.2.3",
            "192.168.1.1",
            "172.16.0.1",
            "172.31.255.255",
            "169.254.169.254",
            "metadata.google.internal",
            "100.100.100.200",
        ] {
            assert!(is_blocked_host(h), "{h} 应被拒");
        }
        for h in [
            "example.com",
            "8.8.8.8",
            "172.32.0.1",
            "172.15.0.1",
            "1.2.3.4.5",
            "999.1.1.1",
        ] {
            assert!(!is_blocked_host(h), "{h} 不应被拒");
        }
    }

    #[test]
    fn html_stripping_and_truncation() {
        let text = html_to_text(
            "<html><body><h1>标题</h1><p>正文段落</p><script>var x=1;</script></body></html>",
        );
        assert!(
            text.contains("标题") && text.contains("正文段落"),
            "保留文本内容: {text}"
        );
        assert!(!text.contains("var x=1"), "script 剥除");
        let long = "x".repeat(TEXT_MAX_BYTES + 100);
        let (t, truncated) = truncate_text(&long);
        assert!(truncated && t.contains("[web_fetch 截断"));
        let (t2, truncated2) = truncate_text("short");
        assert!(!truncated2 && t2 == "short");
    }

    #[test]
    fn proxy_settings_parse_fail_safe() {
        // 缺 section / 脏形状 → env 缺省（存量 env 部署无感）
        for v in [
            Value::Null,
            json!({}),
            json!({ "proxyMode": 3 }),
            json!({ "proxyMode": "bogus" }),
        ] {
            assert_eq!(
                parse_proxy_settings(&v).mode,
                ProxyMode::Env,
                "脏值回退 env: {v}"
            );
        }
        assert_eq!(
            parse_proxy_settings(&json!({ "proxyMode": "off" })).mode,
            ProxyMode::Off
        );
        // custom 合法：url 前缀 http(s)://，noProxy 缺省补标准名单
        let s = parse_proxy_settings(
            &json!({ "proxyMode": "custom", "proxyUrl": "http://127.0.0.1:7890" }),
        );
        assert_eq!(
            (s.mode, s.url.as_str()),
            (ProxyMode::Custom, "http://127.0.0.1:7890")
        );
        assert_eq!(s.no_proxy, DEFAULT_NO_PROXY, "custom 缺 noProxy → 标准名单");
        let s = parse_proxy_settings(
            &json!({ "proxyMode": "custom", "proxyUrl": "http://p:1", "noProxy": "a.com" }),
        );
        assert_eq!(s.no_proxy, "a.com");
        // custom 脏 url（无 scheme / socks5）→ 降级 env
        for bad in ["", "127.0.0.1:7890", "socks5://p:1080"] {
            let v = json!({ "proxyMode": "custom", "proxyUrl": bad });
            assert_eq!(
                parse_proxy_settings(&v).mode,
                ProxyMode::Env,
                "脏 url 降级 env: {bad}"
            );
        }
    }

    #[test]
    fn no_proxy_host_matching() {
        let list = "localhost,.bigmodel.cn,8.8.8.8,10.0.0.0/8,192.168.0.0/16";
        for h in [
            "localhost",
            "open.bigmodel.cn",
            "bigmodel.cn",
            "8.8.8.8",
            "10.9.21.3",
            "192.168.1.1",
        ] {
            assert!(host_matches_no_proxy(h, list), "{h} 应命中");
        }
        for h in [
            "alocalhost",
            "xbigmodel.cn",
            "notbigmodel.cn",
            "8.8.8.9",
            "11.0.0.1",
            "192.169.0.1",
            "example.com",
        ] {
            assert!(!host_matches_no_proxy(h, list), "{h} 不应命中");
        }
        assert!(host_matches_no_proxy("any.host", "*"), "* 全匹配");
        assert!(!host_matches_no_proxy("x.com", ""), "空名单不匹配");
    }

    #[test]
    fn fetch_client_build_modes() {
        // env / off / custom 名单命中 → 构建成功（无网络副作用）
        for (mode, url, host) in [
            (ProxyMode::Env, "", "github.com"),
            (ProxyMode::Off, "", "github.com"),
            (
                ProxyMode::Custom,
                "http://127.0.0.1:7890",
                "open.bigmodel.cn",
            ), // 名单命中→直连
        ] {
            let p = ProxySettings {
                mode,
                url: url.into(),
                no_proxy: DEFAULT_NO_PROXY.into(),
            };
            build_fetch_client(&p, host).unwrap_or_else(|e| panic!("{mode:?} 构建: {e}"));
        }
        // custom 非法 url → 明确报错（parse 已拦 socks5，此处兜底 reqwest 解析失败）
        let p = ProxySettings {
            mode: ProxyMode::Custom,
            url: "http://[bad".into(),
            no_proxy: "".into(),
        };
        assert!(build_fetch_client(&p, "github.com").is_err());
        // off / 名单命中 → is_direct=true（失败不再直连重试）
        let p = ProxySettings {
            mode: ProxyMode::Off,
            url: String::new(),
            no_proxy: String::new(),
        };
        assert!(
            build_fetch_client(&p, "github.com").unwrap().1,
            "off → 直连"
        );
        let p = ProxySettings {
            mode: ProxyMode::Custom,
            url: "http://p:1".into(),
            no_proxy: DEFAULT_NO_PROXY.into(),
        };
        assert!(
            build_fetch_client(&p, "open.bigmodel.cn").unwrap().1,
            "名单命中 → 直连"
        );
        assert!(
            !build_fetch_client(&p, "github.com").unwrap().1,
            "名单未命中 → 走代理"
        );
    }
}
