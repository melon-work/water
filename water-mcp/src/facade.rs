// ── #water-mcp RPC 面：server CRUD/test + executeTool + 启动发现注入 ──

use std::sync::Arc;

use serde_json::{json, Value};

use crate::process::McpServer;
use crate::protocol::{
    injected_tool_name, merge_edit, resolve_original_tool_name, McpError, ServerConfig,
    ServerConfigEcho, ServerStatus,
};
use crate::rpc::call_plugin_rpc;
use crate::State;

pub async fn handle_request(
    method: &str,
    params: Value,
    state: &Arc<State>,
) -> Result<Value, McpError> {
    match method {
        "initialize" => Ok(json!({
            "name": "Water MCP",
            "version": env!("CARGO_PKG_VERSION"),
            "capabilities": { "methods": [
                "mcp/server/add", "mcp/server/update", "mcp/server/remove", "mcp/server/list",
                "mcp/server/test", "mcp/server/restart", "mcp/executeTool"
            ]}
        })),

        "health/ping" => Ok(json!({ "status": "ok" })),

        "mcp/server/add" => {
            let cfg: ServerConfig = serde_json::from_value(params.clone())
                .map_err(|e| McpError::Invalid(format!("配置反序列化失败: {e}")))?;
            if let Err(e) = cfg.validate() {
                return Err(McpError::Invalid(e));
            }
            state.config.upsert(cfg.clone()).map_err(McpError::Internal)?;
            // 立即拉起（失败仅记录——server 可后补修复）
            match start_and_register(state, &cfg).await {
                Ok(n) => Ok(json!({ "ok": true, "tools": n })),
                Err(e) => {
                    tracing::warn!("[mcp {}] 启动失败（配置已保存）: {}", cfg.id, e);
                    Ok(json!({ "ok": true, "tools": 0, "warning": e }))
                }
            }
        }

        // 编辑既有 server：参数/校验对称 add；按 id 替换整条目。与 add 的两点差异：
        // 1. id 须已存在（-32161——捕获面板外的删除竞态；add 负责创建）；
        // 2. headers 留空=沿用已存（明文不回显，前端无法回填——merge_edit）。
        // 复用 add 不可行：其 upsert+start 直接替换运行实例 map 句柄不杀旧进程
        // （孤儿进程 + 旧注册工具残留），update 采用 restart 的先杀后拉语义。
        "mcp/server/update" => {
            let incoming: ServerConfig = serde_json::from_value(params.clone())
                .map_err(|e| McpError::Invalid(format!("配置反序列化失败: {e}")))?;
            if let Err(e) = incoming.validate() {
                return Err(McpError::Invalid(e));
            }
            let existing = state.config.load().into_iter().find(|c| c.id == incoming.id)
                .ok_or_else(|| McpError::ServerNotFound(incoming.id.clone()))?;
            let cfg = merge_edit(&existing, incoming);
            if let Some((_, mut srv)) = state.servers.remove(&cfg.id) {
                srv.kill().await;
            }
            state.config.upsert(cfg.clone()).map_err(McpError::Internal)?;
            match start_and_register(state, &cfg).await {
                Ok(n) => Ok(json!({ "ok": true, "tools": n })),
                Err(e) => {
                    tracing::warn!("[mcp {}] 更新后启动失败（配置已保存）: {}", cfg.id, e);
                    Ok(json!({ "ok": true, "tools": 0, "warning": e }))
                }
            }
        }

        "mcp/server/remove" => {
            let id = params["id"].as_str().unwrap_or("");
            if id.is_empty() {
                return Err(McpError::Invalid("缺少 id".into()));
            }
            if let Some(mut srv) = state.servers.remove(id) {
                srv.1.kill().await;
            }
            state.config.remove(id).map_err(McpError::Internal)?;
            unregister(state, id).await;
            Ok(json!({ "ok": true }))
        }

        "mcp/server/list" => {
            let mut out: Vec<ServerStatus> = Vec::new();
            let configs = state.config.load();
            let mut seen = std::collections::HashSet::new();
            for entry in state.servers.iter() {
                let s = entry.value();
                out.push(ServerStatus {
                    id: s.id().to_string(),
                    state: if s.is_running() && s.state() == "running" { "running".into() } else { "down".into() },
                    transport: s.transport().to_string(),
                    tool_count: s.tools().len(),
                    pid: s.pid(),
                    last_error: s.last_error().map(String::from),
                    config: configs.iter().find(|c| c.id == s.id()).map(ServerConfigEcho::from),
                });
                seen.insert(s.id().to_string());
            }
            for cfg in &configs {
                if !seen.contains(&cfg.id) {
                    out.push(ServerStatus {
                        id: cfg.id.clone(), state: "down".into(), transport: cfg.transport().to_string(),
                        tool_count: 0, pid: None, last_error: None,
                        config: Some(ServerConfigEcho::from(cfg)),
                    });
                }
            }
            Ok(json!({ "servers": out }))
        }

        "mcp/server/test" => {
            let id = params["id"].as_str().unwrap_or("");
            let cfg = state.config.load().into_iter().find(|c| c.id == id)
                .ok_or_else(|| McpError::ServerNotFound(id.into()))?;
            match start_and_register(state, &cfg).await {
                Ok(n) => Ok(json!({ "ok": true, "tools": n })),
                Err(e) => Err(McpError::SpawnFailed(e)),
            }
        }

        // 重启：杀旧拉新（server 升级/schema 漂移后重发现——registryVersion 递增）
        "mcp/server/restart" => {
            let id = params["id"].as_str().unwrap_or("");
            let cfg = state.config.load().into_iter().find(|c| c.id == id)
                .ok_or_else(|| McpError::ServerNotFound(id.into()))?;
            if let Some((_, mut srv)) = state.servers.remove(id) {
                srv.kill().await;
            }
            let n = start_and_register(state, &cfg).await
                .map_err(McpError::SpawnFailed)?;
            Ok(json!({ "ok": true, "tools": n }))
        }

        // tools 执行链回调（source=mcp:<id>——guard 审批在 tools 链内，本插件无安全逻辑）
        "mcp/executeTool" => {
            tracing::info!("[mcp] executeTool 进入: serverId={:?} name={:?}", params["serverId"].as_str(), params["name"].as_str());
            let server_id = params["serverId"].as_str().unwrap_or("").to_string();
            let name = params["name"].as_str().unwrap_or("").to_string();
            if server_id.is_empty() || name.is_empty() {
                return Err(McpError::Invalid("缺少 serverId/name".into()));
            }
            let args = params["args"].clone();
            // server 存活检查（崩溃隔离：down → failed 回执 reason=serverDown）
            let mut srv = match state.servers.get_mut(&server_id) {
                Some(s) => s,
                None => return Err(McpError::ServerDown(format!("{server_id} 未运行"))),
            };
            // 注入名不可逆（sanitize 丢下划线等信息）——按发现清单反查原始名；
            // 反查不到（清单漂移）按注入名直传（远端自报错，不吞）
            let tool_name = resolve_original_tool_name(srv.tools(), &server_id, &name)
                .unwrap_or_else(|| name.clone());
            // 图片缓存目录（设计 §2.6）：image 块落盘转 ImageRef 随结果回传 water-tools
            let img_cache = crate::images::image_cache_dir(&state.data_dir);
            match srv.call_tool(&tool_name, args, &img_cache).await {
                Ok((text, is_error, images)) => {
                    let mut out = json!({
                        "content": text, "isError": is_error,
                        "summary": format!("{} {}", name, if is_error { "✗" } else { "✓" }),
                    });
                    // images 非空才出字段（与 water-tools 输入侧 serde default 对称，
                    // 旧链路无图结果 wire 形状零漂移）
                    if !images.is_empty() {
                        out["images"] = serde_json::to_value(&images)
                            .unwrap_or_else(|_| json!([]));
                    }
                    Ok(out)
                }
                Err(e) => {
                    if e.contains("serverDown") {
                        Err(McpError::ServerDown(format!("{server_id}: {e}")))
                    } else {
                        // 调用失败按工具失败回执（is_error 内容，不抛协议错——tools 链回喂 LLM）
                        Ok(json!({
                            "content": format!("MCP 工具调用失败: {e}"),
                            "isError": true, "summary": "error",
                        }))
                    }
                }
            }
        }

        other => Err(McpError::Internal(format!("unknown method: {other}"))),
    }
}

/// 拉起 server + 握手发现 + tools/register 注入（默认 C 级——预留清单 #4，
/// M4 复评 P0 按 §1 档位基准修正：A=只读自动放行而非须审批）
pub async fn start_and_register(state: &Arc<State>, cfg: &ServerConfig) -> Result<usize, String> {
    let srv = McpServer::start(cfg).await?;
    let tools = srv.tools().to_vec();
    let n = tools.len();
    // 注入描述符（风险一律 C 级——M4 复评 P0 勘误：注入内容来自不可信第三方
    // server，声明不采信；C=各姿势均须审批（仅 FullAccess 直通）。register 侧
    // 另有 mcp 通道强制钳 C 兜底，此处为诚实声明；设计 §3.1/§4b 原"A 级须审批"
    // 与 guard 决策矩阵矛盾（Ask/Agent×A=Allow），见 未公开的设计文档 §1）
    let descriptors: Vec<Value> = tools.iter().map(|t| json!({
        "name": injected_tool_name(&cfg.id, &t.name),
        "description": if t.description.is_empty() { format!("MCP tool {}.{}", cfg.id, t.name) } else { t.description.clone() },
        "parametersSchema": if t.input_schema.get("type").and_then(|v| v.as_str()) == Some("object") {
            t.input_schema.clone()
        } else {
            json!({ "type": "object" })
        },
        "risk": { "level": "c", "refineable": false },
        "source": format!("mcp:{}", cfg.id),
        "version": "",
    })).collect();
    state.servers.insert(cfg.id.clone(), srv);
    if n > 0 {
        let reg = call_plugin_rpc(state, "#water-tools", "tools/register", json!({
            "source": format!("mcp:{}", cfg.id),
            "tools": descriptors,
        }), 10).await
            .map_err(|e| format!("tools/register 失败: {e}"))?;
        tracing::info!("[mcp {}] 注入 {} 工具（registryVersion={}）",
            cfg.id, n, reg["registryVersion"]);
    }
    Ok(n)
}

async fn unregister(state: &Arc<State>, server_id: &str) {
    if let Err(e) = call_plugin_rpc(state, "#water-tools", "tools/unregister", json!({
        "source": format!("mcp:{server_id}"),
    }), 10).await {
        tracing::warn!("[mcp {server_id}] unregister 失败: {e}");
    }
}

/// 启动：装载配置逐个拉起（best-effort，不阻塞主链路）
pub async fn startup_boot(state: Arc<State>) {
    for attempt in 0..5 {
        tokio::time::sleep(std::time::Duration::from_secs(3 + attempt)).await;
        // 先探 tools 是否就绪（health/ping）
        if let Err(e) = call_plugin_rpc(&state, "#water-tools", "tools/list", json!({}), 10).await {
            tracing::warn!("等 #water-tools 就绪重试 {}/5: {}", attempt + 1, e);
            continue;
        }
        let configs = state.config.load();
        if configs.is_empty() {
            tracing::info!("[mcp] 无已配置 server");
            return;
        }
        for cfg in configs {
            // 运行期已由 add/restart 拉起的跳过（启动装载重试与运行期管理竞态——
            // 重复 spawn 会替换掉刚管理过的进程句柄）
            if state.servers.contains_key(&cfg.id) {
                tracing::info!("[mcp {}] 已运行，启动装载跳过", cfg.id);
                continue;
            }
            match start_and_register(&state, &cfg).await {
                Ok(n) => tracing::info!("[mcp {}] 启动注入 {} 工具", cfg.id, n),
                Err(e) => tracing::warn!("[mcp {}] 启动失败（跳过）: {}", cfg.id, e),
            }
        }
        return;
    }
    tracing::error!("[mcp] #water-tools 未就绪，启动注入放弃");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::process::ConfigStore;
    use dashmap::DashMap;
    use std::collections::HashMap;

    /// 测试 State：tx 通道无人消费（update 失败路径在 spawn 即折，不会等 rpc 回执）
    fn test_state(dir: &std::path::Path) -> Arc<State> {
        let (tx, _rx) = tokio::sync::mpsc::channel(16);
        Arc::new(State {
            rpc: crate::rpc::new_rpc(tx.clone()),
            tx,
            config: ConfigStore::new(dir),
            servers: DashMap::new(),
            data_dir: dir.to_path_buf(),
        })
    }

    /// update 对不存在 id → -32161（add 负责创建，update 语义分离）
    #[tokio::test]
    async fn update_rejects_unknown_id() {
        let tmp = tempfile::tempdir().unwrap();
        let state = test_state(tmp.path());
        let err = handle_request("mcp/server/update", serde_json::json!({
            "id": "ghost", "command": "npx",
        }), &state).await.unwrap_err();
        assert_eq!(err.code(), -32161);
        // 校验仍前置于存在性检查之外（对称 add：先反序列化/校验）——非法配置 -32160
        let err = handle_request("mcp/server/update", serde_json::json!({
            "id": "ghost", "command": "npx", "url": "https://x/mcp",
        }), &state).await.unwrap_err();
        assert_eq!(err.code(), -32160);
    }

    /// update 编辑路径（离线）：stdio ghost 命令 spawn 即失败 → 配置已保存 + warning；
    /// headers 留空沿用已存（由 http 条目切 stdio 触发，不涉网）
    #[tokio::test]
    async fn update_saves_config_and_keeps_headers_when_spawn_fails() {
        let tmp = tempfile::tempdir().unwrap();
        let state = test_state(tmp.path());
        let mut headers = HashMap::new();
        headers.insert("Authorization".to_string(), "Bearer sk-x".to_string());
        state.config.upsert(ServerConfig {
            id: "web-search".into(), command: None, args: vec![],
            env: HashMap::new(), cwd: None,
            url: Some("https://old/mcp".into()), headers,
        }).unwrap();

        let r = handle_request("mcp/server/update", serde_json::json!({
            "id": "web-search", "command": "definitely-ghost-cmd-xyz", "args": ["--v2"],
        }), &state).await.unwrap();
        assert_eq!(r["ok"], serde_json::json!(true));
        assert!(r["warning"].is_string(), "ghost 命令启动失败须以 warning 回执（配置保留）");

        // 落盘断言：传输切换生效 + headers 沿用已存（留空=不修改）
        let saved = state.config.load();
        assert_eq!(saved.len(), 1);
        assert_eq!(saved[0].command.as_deref(), Some("definitely-ghost-cmd-xyz"));
        assert_eq!(saved[0].args, vec!["--v2".to_string()]);
        assert_eq!(saved[0].url, None);
        assert_eq!(saved[0].headers.get("Authorization").map(|s| s.as_str()), Some("Bearer sk-x"));
    }

    /// list 附 config 回显（headers 除外）——mcp-detail 数据源契约
    #[tokio::test]
    async fn list_echoes_config_without_headers() {
        let tmp = tempfile::tempdir().unwrap();
        let state = test_state(tmp.path());
        let mut headers = HashMap::new();
        headers.insert("Authorization".to_string(), "Bearer sk-x".to_string());
        state.config.upsert(ServerConfig {
            id: "web-search".into(), command: None, args: vec![],
            env: HashMap::new(), cwd: None,
            url: Some("https://x/mcp".into()), headers,
        }).unwrap();

        let r = handle_request("mcp/server/list", serde_json::json!({}), &state).await.unwrap();
        let s = &r["servers"][0];
        assert_eq!(s["id"], "web-search");
        assert_eq!(s["transport"], "http");
        assert_eq!(s["config"]["url"], "https://x/mcp");
        assert!(s.get("headers").is_none(), "headers 明文不回传");
        assert!(!s.to_string().contains("sk-x"), "密钥值不得出现在 list wire");

        // capabilities 方法清单含 update
        let init = handle_request("initialize", serde_json::json!({}), &state).await.unwrap();
        let methods = init["capabilities"]["methods"].as_array().unwrap();
        assert!(methods.iter().any(|m| m == "mcp/server/update"));
    }
}
