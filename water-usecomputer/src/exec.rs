// ── executeTool 分发器（设计 §3.2 工具面 + 坐标契约 + D19/D20）──
// 回调参数形状（water-tools chain.rs:584-592）：name/args/rootPath/sessionId/turnId/
// posture/subagent/allowApproval/callId[/model]——本插件只消费 name/args/sessionId。
// 响应字段与 chain.rs parse_provider_output 完全对齐：content/isError/summary[/images]。
// 工具失败 = isError=true + content=JSON{code,error,message,retryable}（码表见 protocol.rs）。

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use serde_json::{json, Value};
use tokio::sync::mpsc;

use melon_protocol::Frame;

/// 相对路径 → 绝对路径（cwd 相对解析；ImageRef 契约要求绝对）
fn absolutize(p: &std::path::Path) -> String {
    if p.is_absolute() {
        return p.to_string_lossy().into_owned();
    }
    std::env::current_dir()
        .map(|cwd| cwd.join(p).to_string_lossy().into_owned())
        .unwrap_or_else(|_| p.to_string_lossy().into_owned())
}

use crate::cache;
use crate::capture::{self, CaptureError, ShotFormat};
use crate::coords::{geometry_changed, to_physical, DisplayRect};
use crate::inject;
use crate::keys;
use crate::latch::InputLatch;
use crate::protocol::{err, session_of, tool_failure, tool_ok, ImageRef};

/// 每会话截图上下文（D6：display 省略时绑定最近截图的 display；
//  per-display 各自记最近一次截图的图像空间——坐标定义在该 display 最近截图上）
#[derive(Debug, Clone)]
pub struct ShotCtx {
    pub phys: DisplayRect,
    pub img_w: u32,
    pub img_h: u32,
    /// 最近一次截图的绝对路径（P2 live view：lastShot 供审批卡取图）
    pub path: String,
}

#[derive(Debug, Default)]
pub struct SessionShots {
    pub last_display: usize,
    pub per_display: HashMap<usize, ShotCtx>,
}

pub struct State {
    pub tx: mpsc::Sender<Frame>,
    pub data_dir: PathBuf,
    /// 会话态截图上下文（进程重启即清空——首轮坐标动作须先截图）
    pub sessions: Mutex<HashMap<String, SessionShots>>,
    /// active-session 闩（D19：输入类工具互斥；截图/displays 不受限）
    pub latch: InputLatch,
}

/// 协议级错误（分发/参数层；-32189 段内兜底）
#[derive(Debug)]
pub struct UcError(pub String);

impl UcError {
    pub fn code(&self) -> i64 {
        err::INTERNAL
    }
}

impl std::fmt::Display for UcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "usecomputer internal: {}", self.0)
    }
}

/// RPC 面（生命周期 + executeTool）；shutdown 由 main 循环特判。
pub async fn handle_request(method: &str, params: Value, state: &Arc<State>) -> Result<Value, UcError> {
    match method {
        "initialize" => Ok(json!({
            "name": "Water Use Computer",
            "version": env!("CARGO_PKG_VERSION"),
            "capabilities": { "methods": [
                "tools/executeTool", "initialize", "health/ping", "shutdown",
                "computer/displays", "computer/liveFrame", "computer/lastShot", "computer/readShot",
            ]}
        })),
        "health/ping" => Ok(json!({ "status": "ok" })),
        "tools/executeTool" => execute_tool(state, &params).await,
        // P2 live view 只读面（非工具链，无审批）：面板预览 / 审批卡缩略图
        "computer/displays" => crate::live::displays(params).await,
        "computer/liveFrame" => crate::live::live_frame(params).await,
        "computer/lastShot" => crate::live::last_shot(state, params),
        "computer/readShot" => crate::live::read_shot(state, params),
        other => Err(UcError(format!("unknown method: {other}"))),
    }
}

async fn execute_tool(state: &Arc<State>, params: &Value) -> Result<Value, UcError> {
    let name = params["name"].as_str().unwrap_or("").to_string();
    let args = params.get("args").cloned().unwrap_or(json!({}));
    let session = session_of(params);
    match name.as_str() {
        "computer_displays" => Ok(tool_displays().await),
        "computer_screenshot" => Ok(tool_screenshot(state, &session, &args).await),
        "computer_click" | "computer_move" | "computer_scroll" => {
            Ok(tool_coord_action(state, &session, &name, &args).await)
        }
        "computer_type" => Ok(tool_text_action(state, &session, "computer_type", &args).await),
        "computer_key" => Ok(tool_key_action(state, &session, "computer_key", &args).await),
        other => Err(UcError(format!("unknown tool: {other}"))),
    }
}

// ── 错误映射 ──

fn capture_err(e: CaptureError) -> Value {
    match e {
        CaptureError::NoInteractiveDisplay(m) => {
            tool_failure(err::NO_INTERACTIVE_DISPLAY, "no_interactive_display",
                format!("{m}。可行动建议：检查是否在交互桌面会话（非 headless 服务/锁屏），或让用户解锁屏幕后重试。"), false)
        }
        CaptureError::CaptureFailed(m) => {
            tool_failure(err::CAPTURE_FAILED, "capture_failed",
                format!("屏幕采集失败：{m}。DXGI 与 GDI 均未成功；可稍后重试，持续失败请诊断显卡驱动/远程会话环境。"), true)
        }
        CaptureError::UnsupportedPlatform => {
            tool_failure(err::UNSUPPORTED_PLATFORM, "unsupported_platform",
                "computer_* 仅支持 Windows / Linux(X11) 交互会话；Wayland 需等 uinput 路线（P2），或改在支持的平台上调用。", false)
        }
    }
}

fn inject_err(m: String) -> Value {
    tool_failure(err::INJECTION_FAILED, "injection_failed",
        format!("输入注入失败：{m}。注意：UAC/安全桌面（v1 声明不覆盖）会静默无效，由下一轮截图自发现；其余可重试。"), true)
}

fn busy_err(holder: &str) -> Value {
    tool_failure(err::SESSION_BUSY, "session_busy",
        format!("另一会话（{holder}）正持有输入控制（active-session 闩）。等待其结束、空闲 120s 自动释放或用户介入后重试。"), true)
}

fn no_ctx_err(target: Option<usize>) -> Value {
    let which = target.map(|d| format!("显示器 {d} 尚无")).unwrap_or_else(|| "该会话尚无".to_string());
    tool_failure(err::NO_SCREENSHOT_CONTEXT, "no_screenshot_context",
        format!("{which}截图上下文——坐标 x,y 定义在最近一次 computer_screenshot 输出图像的像素空间，请先对该显示器调用 computer_screenshot 建立参照。"), false)
}

fn geometry_err(detail: String) -> Value {
    tool_failure(err::DISPLAY_GEOMETRY_CHANGED, "display_geometry_changed",
        format!("显示器几何与最近截图时不一致（{detail}；热拔插/改分辨率）。旧坐标参照已失效，请重新调用 computer_screenshot 后再执行动作。"), false)
}

fn coord_err(detail: String) -> Value {
    tool_failure(err::COORDINATE_OUT_OF_RANGE, "coordinate_out_of_range", detail, false)
}

// ── 纯参数辅助 ──

/// delayMs：缺省 0，clamp 0..=5000
fn clamp_delay(v: &Value) -> u64 {
    v["delayMs"].as_i64().unwrap_or(0).clamp(0, 5000) as u64
}

/// screenshotAfter 缺省 true（D20）
fn screenshot_after(v: &Value) -> bool {
    v["screenshotAfter"].as_bool().unwrap_or(true)
}

fn opt_usize(v: &Value, key: &str) -> Option<usize> {
    v[key].as_u64().map(|x| x as usize)
}

fn opt_i64(v: &Value, key: &str) -> Option<i64> {
    v[key].as_i64()
}

fn need_i64(v: &Value, key: &str) -> Result<i64, Value> {
    opt_i64(v, key).ok_or_else(|| {
        tool_failure(err::INTERNAL, "internal_error", format!("缺少必填参数 {key}"), false)
    })
}

/// 截图产物（blocking 管线输出 → async 侧更新会话绑定）
struct ShotOutcome {
    image: ImageRef,
    meta: Value,
    display: usize,
    ctx: ShotCtx,
}

/// 截图管线（spawn_blocking 内）：枚举 → 定目标 → 采集 → 编码 → 落盘 → 顺带清理。
/// display_opt=None 时取会话绑定（由调用方传入 binding_last）或主屏。
fn take_screenshot_blocking(
    data_dir: PathBuf,
    session_dir: String,
    display_opt: Option<usize>,
    binding_last: Option<usize>,
    format: ShotFormat,
    with_overlay: bool,
) -> Result<ShotOutcome, CaptureError> {
    let displays = capture::enumerate_displays()?;
    // 目标：显式 > 会话绑定 > 主屏
    let idx = match display_opt.or(binding_last) {
        Some(i) => i,
        None => displays
            .iter()
            .find(|d| d.primary)
            .map(|d| d.index)
            .or_else(|| displays.first().map(|d| d.index))
            .ok_or_else(|| CaptureError::NoInteractiveDisplay("无可用显示器".into()))?,
    };
    let Some(info) = displays.get(idx) else {
        return Err(CaptureError::CaptureFailed(format!(
            "display 索引 {idx} 超范围（当前共 {} 台，见 computer_displays）", displays.len()
        )));
    };
    let frame = capture::capture_display(info)?;
    let shot = capture::encode_shot(frame, format, with_overlay)?;
    // 落盘 + 顺带清理（每 session 保 20 张 + 全局 24h TTL）
    let root = cache::screenshots_root(&data_dir);
    let dir = root.join(&session_dir);
    let seq = cache::next_seq(&dir);
    let path = cache::save_shot(&root, &session_dir, seq, shot.format.ext(), &shot.bytes)?;
    let (removed_s, removed_t) = cache::maintain(&root, &session_dir, SystemTime::now());
    if removed_s + removed_t > 0 {
        tracing::debug!("[usecomputer] 截图清理：session {removed_s} 张 / TTL {removed_t} 张");
    }
    let info2 = *info;
    let (w, h) = (shot.width, shot.height);
    let meta = json!({
        "display": idx,
        "width": w,
        "height": h,
        "scale": shot.scale,
        "origin": { "x": info2.origin_x, "y": info2.origin_y },
        "format": match shot.format { ShotFormat::Jpeg => "jpeg", ShotFormat::Png => "png" },
    });
    let abs_path = absolutize(&path);
    Ok(ShotOutcome {
        image: ImageRef {
            // 契约要求绝对路径（设计 §2.1）——同 CWD 的进程链内相对路径也能解析，
            // 但账本回放/异机消费会断；此处统一 absolutize
            path: abs_path.clone(),
            media_type: shot.format.media_type().to_string(),
            width: w,
            height: h,
        },
        meta,
        display: idx,
        ctx: ShotCtx { phys: info2.rect(), img_w: w, img_h: h, path: abs_path },
    })
}

/// async 截图：blocking 管线 + 会话绑定更新（D6）
async fn take_screenshot(
    state: &Arc<State>,
    session: &str,
    display_opt: Option<usize>,
    format: ShotFormat,
    with_overlay: bool,
) -> Result<ShotOutcome, Value> {
    let session_dir = cache::safe_session_name(session);
    let binding_last = {
        let g = state.sessions.lock().unwrap();
        g.get(session).map(|s| s.last_display)
    };
    let data_dir = state.data_dir.clone();
    let out = tokio::task::spawn_blocking(move || {
        take_screenshot_blocking(data_dir, session_dir, display_opt, binding_last, format, with_overlay)
    })
    .await
    .map_err(|e| tool_failure(err::INTERNAL, "internal_error", format!("blocking 任务失败: {e}"), false))?
    .map_err(capture_err)?;
    // 绑定更新：last_display + per_display 各自最新
    let mut g = state.sessions.lock().unwrap();
    let entry = g.entry(session.to_string()).or_default();
    entry.last_display = out.display;
    entry.per_display.insert(out.display, out.ctx.clone());
    Ok(out)
}

// ── 工具实现 ──

/// computer_displays：显示器清单（A 级，不采集内容）
async fn tool_displays() -> Value {
    match tokio::task::spawn_blocking(capture::enumerate_displays).await {
        Ok(Ok(list)) => {
            let displays: Vec<Value> = list.iter().map(|d| json!({
                "index": d.index,
                "origin": { "x": d.origin_x, "y": d.origin_y },
                "width": d.width,
                "height": d.height,
                "scale": d.scale,
                "primary": d.primary,
            })).collect();
            tool_ok(
                json!({ "displays": displays }).to_string(),
                format!("displays {}", list.len()),
                &[],
            )
        }
        Ok(Err(e)) => capture_err(e),
        Err(e) => tool_failure(err::INTERNAL, "internal_error", format!("blocking 任务失败: {e}"), false),
    }
}

/// computer_screenshot（B 级）
async fn tool_screenshot(state: &Arc<State>, session: &str, args: &Value) -> Value {
    let Some(format) = ShotFormat::parse(args["format"].as_str()) else {
        return tool_failure(err::INTERNAL, "internal_error",
            "format 非法（须 jpeg 或 png，缺省 jpeg）", false);
    };
    let overlay = args["overlay"].as_bool().unwrap_or(true);
    let display = opt_usize(args, "display");
    match take_screenshot(state, session, display, format, overlay).await {
        Ok(out) => tool_ok(
            out.meta.to_string(),
            format!("computer_screenshot ✓ {}x{} {}", out.image.width, out.image.height,
                out.image.media_type.trim_start_matches("image/")),
            std::slice::from_ref(&out.image),
        ),
        Err(v) => v,
    }
}

/// 坐标动作（click/move/scroll；C 级）：绑定/几何校验 → 换算 → 闩（临注入前）→ 注入 → delay → screenshotAfter
async fn tool_coord_action(state: &Arc<State>, session: &str, name: &str, args: &Value) -> Value {

    // 目标 display + 截图上下文（D6：显式 > 绑定；坐标定义在目标 display 最近截图上）
    let (target, ctx) = {
        let g = state.sessions.lock().unwrap();
        let Some(shots) = g.get(session) else {
            return no_ctx_err(None);
        };
        match opt_usize(args, "display") {
            Some(d) => match shots.per_display.get(&d) {
                Some(c) => (d, c.clone()),
                None => return no_ctx_err(Some(d)),
            },
            None => match shots.per_display.get(&shots.last_display) {
                Some(c) => (shots.last_display, c.clone()),
                None => return no_ctx_err(None),
            },
        }
    };

    // 参数提取（scroll 的 x,y 可选；click/move 必填）
    let opt_xy = name == "computer_scroll";
    let need_xy = !opt_xy;
    if opt_xy && (opt_i64(args, "x").is_some() != opt_i64(args, "y").is_some()) {
        return tool_failure(err::INTERNAL, "internal_error",
            "x 与 y 须同时给出（定位滚动）或同时省略（当前位置滚动）", false);
    }
    let x = match opt_i64(args, "x") {
        Some(v) => v,
        None if need_xy => return need_i64(args, "x").unwrap_err(),
        None => 0,
    };
    let y = match opt_i64(args, "y") {
        Some(v) => v,
        None if need_xy => return need_i64(args, "y").unwrap_err(),
        None => 0,
    };

    // 动作执行（blocking：枚举几何 + 校验 + 换算 + 注入）
    let button = if name == "computer_click" {
        match inject::MouseBtn::parse(args["button"].as_str()) {
            Some(b) => b,
            None => return tool_failure(err::INTERNAL, "internal_error",
                "button 非法（须 left/middle/right，缺省 left）", false),
        }
    } else {
        inject::MouseBtn::Left
    };
    let count = args["count"].as_i64().unwrap_or(1).clamp(1, 2) as u8;
    let (dx, dy) = if opt_xy {
        match (need_i64(args, "dx"), need_i64(args, "dy")) {
            (Ok(a), Ok(b)) => (a, b),
            (Err(v), _) | (_, Err(v)) => return v,
        }
    } else {
        (0, 0)
    };

    let scroll_at_current = opt_xy && opt_i64(args, "x").is_none() && opt_i64(args, "y").is_none();
    let name_owned = name.to_string();
    let st = Arc::clone(state);
    let sess = session.to_string();
    let action_result = tokio::task::spawn_blocking(move || -> Result<(), Value> {
        // 动作执行时重新枚举显示器几何（热拔插/改分辨率检出，绝不静默点错）
        let displays = capture::enumerate_displays().map_err(capture_err)?;
        let Some(info) = displays.get(target) else {
            return Err(geometry_err(format!("显示器 {target} 已不存在（当前共 {} 台）", displays.len())));
        };
        if geometry_changed(info.rect(), ctx.phys) {
            return Err(geometry_err(format!(
                "显示器 {target}：截图时 {}x{}@({},{}), 当前 {}x{}@({},{})",
                ctx.phys.width, ctx.phys.height, ctx.phys.origin_x, ctx.phys.origin_y,
                info.width, info.height, info.origin_x, info.origin_y
            )));
        }
        // 图像空间 → 物理坐标（scroll 无 x,y → 当前位置，不换算）
        let phys_xy = if scroll_at_current {
            None
        } else {
            Some(to_physical(x, y, ctx.img_w, ctx.img_h, &info.rect()).map_err(|_| {
                coord_err(format!(
                    "坐标 ({x},{y}) 超出目标显示器最近截图图像范围（{w}x{h}，display {target}）",
                    w = ctx.img_w, h = ctx.img_h
                ))
            })?)
        };
        // D19 闩：校验全过后、临注入前才持闩——校验失败（无上下文/几何变化/越界）不得占闩
        if let Err(busy) = st.latch.acquire(&sess, Instant::now()) {
            return Err(busy_err(&busy.holder));
        }
        // 注入
        let inject_res: Result<(), String> = (|| {
            if let Some((px, py)) = phys_xy {
                inject::mouse_move(px, py)?;
            }
            match name_owned.as_str() {
                "computer_click" => inject::mouse_click(button, count),
                "computer_move" => Ok(()),
                "computer_scroll" => inject::mouse_scroll(
                    dx.clamp(i32::MIN as i64, i32::MAX as i64) as i32,
                    dy.clamp(i32::MIN as i64, i32::MAX as i64) as i32,
                ),
                _ => Ok(()),
            }
        })();
        inject_res.map_err(inject_err)
    })
    .await;
    match action_result {
        Ok(Ok(())) => {}
        Ok(Err(v)) => return v,
        Err(e) => return tool_failure(err::INTERNAL, "internal_error", format!("blocking 任务失败: {e}"), false),
    }

    // delayMs（等启动/动画）
    let delay = clamp_delay(args);
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }

    // D20 screenshotAfter：动作+新图原子步（验证截图取动作目标 display——同步重绑会话）。
    // computer_move 例外：纯移动无回传（schema 亦无该参数——工具面定义）
    let after = name != "computer_move" && screenshot_after(args);
    let mut action_json = json!({ "action": name.trim_start_matches("computer_"), "ok": true, "display": target });
    if !after {
        if name == "computer_click" {
            action_json["button"] = json!(args["button"].as_str().unwrap_or("left"));
            action_json["count"] = json!(count);
        }
        return tool_ok(action_json.to_string(), format!("{name} ✓"), &[]);
    }
    match take_screenshot(state, session, Some(target), ShotFormat::Jpeg, true).await {
        Ok(out) => {
            let mut meta = out.meta;
            if let Some(m) = meta.as_object_mut() {
                for (k, v) in action_json.as_object().unwrap() {
                    if k != "display" {
                        m.insert(k.clone(), v.clone());
                    }
                }
            }
            tool_ok(meta.to_string(), format!("{name} ✓ (+screenshot)"), std::slice::from_ref(&out.image))
        }
        // 动作已成功执行——截图失败不得报 is_error（错误语义会诱导模型重试=重复点击，
        // 最坏分支）；降级为 screenshotFailed 标注，由模型决定是否重截
        Err(v) => {
            let reason = serde_json::from_str::<Value>(v["content"].as_str().unwrap_or(""))
                .ok()
                .and_then(|c| c["error"].as_str().map(String::from))
                .unwrap_or_else(|| "capture_failed".into());
            action_json["screenshotFailed"] = json!(reason);
            tool_ok(action_json.to_string(), format!("{name} ✓ (screenshot failed)"), &[])
        }
    }
}

/// computer_type（unicode 直发；C 级）：闩 → 注入 → delay → screenshotAfter
async fn tool_text_action(state: &Arc<State>, session: &str, name: &str, args: &Value) -> Value {
    let Some(text) = args["text"].as_str() else {
        return tool_failure(err::INTERNAL, "internal_error", "缺少必填参数 text", false);
    };
    if text.contains('\0') {
        return tool_failure(err::INTERNAL, "internal_error", "text 不能包含 NUL 字符", false);
    }
    // D19 闩：参数校验后临注入前持闩（校验失败不占闩）
    if let Err(busy) = state.latch.acquire(session, Instant::now()) {
        return busy_err(&busy.holder);
    }
    if !text.is_empty() {
        if let Err(e) = tokio::task::spawn_blocking({ let t = text.to_string(); move || inject::type_text(&t) })
            .await
            .map_err(|e| format!("blocking 任务失败: {e}"))
            .and_then(|r| r)
        {
            return inject_err(e);
        }
    }
    finish_after_action(state, session, name, args, json!({ "action": "type", "ok": true, "chars": text.chars().count() })).await
}

/// computer_key（VK 组合键；C 级）
async fn tool_key_action(state: &Arc<State>, session: &str, name: &str, args: &Value) -> Value {
    let Some(names) = args["keys"].as_array() else {
        return tool_failure(err::INTERNAL, "internal_error", "缺少必填参数 keys（数组）", false);
    };
    let names: Vec<String> = names.iter().filter_map(|v| v.as_str().map(String::from)).collect();
    let parsed = match keys::parse_combo(&names) {
        Ok(p) => p,
        Err(bad) => {
            return tool_failure(err::UNKNOWN_KEY, "unknown_key",
                format!("未知键名 '{bad}'。支持键表：{}", keys::SUPPORTED_KEYS.join(" / ")), false)
        }
    };
    // D19 闩：键名校验后临注入前持闩（校验失败不占闩）
    if let Err(busy) = state.latch.acquire(session, Instant::now()) {
        return busy_err(&busy.holder);
    }
    if let Err(e) = tokio::task::spawn_blocking(move || inject::key_combo(&parsed))
        .await
        .map_err(|e| format!("blocking 任务失败: {e}"))
        .and_then(|r| r)
    {
        return inject_err(e);
    }
    finish_after_action(state, session, name, args, json!({ "action": "key", "ok": true, "keys": names })).await
}

/// 动作成功后的 delay + screenshotAfter 收尾（type/key 共用；绑定 display 优先，无绑定主屏）
async fn finish_after_action(
    state: &Arc<State>,
    session: &str,
    name: &str,
    args: &Value,
    mut action_json: Value,
) -> Value {
    let delay = clamp_delay(args);
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    if !screenshot_after(args) {
        return tool_ok(action_json.to_string(), format!("{name} ✓"), &[]);
    }
    let binding_last = {
        let g = state.sessions.lock().unwrap();
        g.get(session).map(|s| s.last_display)
    };
    match take_screenshot(state, session, binding_last, ShotFormat::Jpeg, true).await {
        Ok(out) => {
            let mut meta = out.meta;
            if let Some(m) = meta.as_object_mut() {
                for (k, v) in action_json.as_object().unwrap() {
                    if k != "display" {
                        m.insert(k.clone(), v.clone());
                    }
                }
            }
            tool_ok(meta.to_string(), format!("{name} ✓ (+screenshot)"), std::slice::from_ref(&out.image))
        }
        Err(v) => {
            let reason = serde_json::from_str::<Value>(v["content"].as_str().unwrap_or(""))
                .ok()
                .and_then(|c| c["error"].as_str().map(String::from))
                .unwrap_or_else(|| "capture_failed".into());
            action_json["screenshotFailed"] = json!(reason);
            tool_ok(action_json.to_string(), format!("{name} ✓ (screenshot failed)"), &[])
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// delayMs clamp：缺省 0；负数/超上限钳到边界
    #[test]
    fn delay_clamp() {
        assert_eq!(clamp_delay(&json!({})), 0);
        assert_eq!(clamp_delay(&json!({"delayMs": 300})), 300);
        assert_eq!(clamp_delay(&json!({"delayMs": 9999})), 5000);
        assert_eq!(clamp_delay(&json!({"delayMs": -5})), 0);
    }

    /// screenshotAfter 缺省 true（D20）
    #[test]
    fn screenshot_after_default_true() {
        assert!(screenshot_after(&json!({})));
        assert!(screenshot_after(&json!({"screenshotAfter": true})));
        assert!(!screenshot_after(&json!({"screenshotAfter": false})));
    }

    /// 工具 JSON 契约（contributes/tools 一工具一 json）：可解析、name=文件主干、
    /// 五字段齐备、schema type=object、risk 级别正确（A/B/C 分级即全部护栏，§5）
    #[test]
    fn contributes_tools_shape() {
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "\\contributes\\tools");
        let mut files = 0;
        for e in std::fs::read_dir(dir).unwrap().flatten() {
            let path = e.path();
            if path.extension().map(|x| x == "json").unwrap_or(false) {
                files += 1;
                let stem = path.file_stem().unwrap().to_string_lossy().to_string();
                let raw = std::fs::read_to_string(&path).unwrap();
                let v: Value = serde_json::from_str(&raw)
                    .unwrap_or_else(|e| panic!("{stem}: {e}"));
                assert_eq!(v["name"], json!(stem), "{stem}: name 必须等于文件名主干");
                assert!(v["description"].as_str().map(|s| !s.is_empty()).unwrap_or(false), "{stem}");
                assert_eq!(v["parametersSchema"]["type"], json!("object"), "{stem}");
                assert!(v["version"].as_str().is_some(), "{stem}");
                let level = v["risk"]["level"].as_str().unwrap();
                let expected = match stem.as_str() {
                    "computer_displays" => "a",
                    "computer_screenshot" => "b",
                    _ => "c",
                };
                assert_eq!(level, expected, "{stem}: 风险分级");
            }
        }
        assert_eq!(files, 7, "7 个工具一文件");
        // computer_key 的 keys 枚举 = keys::SUPPORTED_KEYS（schema 即支持键表）
        let key_json: Value = serde_json::from_str(
            &std::fs::read_to_string(
                std::path::Path::new(dir).join("computer_key.json"),
            ).unwrap(),
        ).unwrap();
        let schema_keys: Vec<String> = key_json["parametersSchema"]["properties"]["keys"]["items"]["enum"]
            .as_array().unwrap().iter()
            .map(|v| v.as_str().unwrap().to_string()).collect();
        let expect: Vec<String> = keys::SUPPORTED_KEYS.iter().map(|s| s.to_string()).collect();
        assert_eq!(schema_keys, expect, "keys schema 枚举与 keys::SUPPORTED_KEYS 逐项一致");
    }

    /// 会话绑定数据面：per_display 各自最新 + last_display 指针（D6 纯数据操作回归）
    #[test]
    fn session_shots_binding_shape() {
        let mut g: HashMap<String, SessionShots> = HashMap::new();
        let e = g.entry("s1".into()).or_default();
        e.last_display = 0;
        e.per_display.insert(0, ShotCtx { phys: DisplayRect { origin_x: 0, origin_y: 0, width: 1920, height: 1080 }, img_w: 1536, img_h: 864, path: String::new() });
        e.per_display.insert(1, ShotCtx { phys: DisplayRect { origin_x: 1920, origin_y: -200, width: 1366, height: 768 }, img_w: 1366, img_h: 768, path: String::new() });
        let e = g.get("s1").unwrap();
        assert_eq!(e.last_display, 0);
        // display 省略 → last（0）；显式 1 → 1 的 ctx
        let c1 = e.per_display.get(&1).unwrap();
        assert_eq!(c1.phys.origin_y, -200);
    }
}
