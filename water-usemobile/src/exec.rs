// ── executeTool 分发器（设计 §3.2 工具面 + 坐标契约 D4 + serial 解析序 D5 +
//    screenshotAfter D8 + per-serial 闩 D11）──
// 回调参数形状（water-tools chain.rs:584-592）：name/args/rootPath/sessionId/...
// ——本插件只消费 name/args/sessionId。响应字段与 chain.rs parse_provider_output
// 完全对齐：content/isError/summary[/images]。
// 工具失败 = isError=true + content=JSON{code,error,message,retryable}（码表见 protocol.rs）。

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use serde_json::{json, Value};
use tokio::sync::mpsc;

use melon_protocol::Frame;

use crate::adb::{self, AdbError};
use crate::cache;
use crate::keys;
use crate::latch::InputLatch;
use crate::parse::{
    self, device_shell_text, remap_point, resolve_serial, validate_text, DeviceLine, SerialError,
    ShotCtx, TextError,
};
use crate::protocol::{err, session_of, tool_failure, tool_ok, ImageRef};
use crate::shot::{self, ShotFormat};

/// uiautomator dump 固定临时文件（覆写 + 读后删，不积累残留）
const DUMP_DEVICE_PATH: &str = "/data/local/tmp/usemobile-ui.xml";
/// uiDump 默认/钳制（schema min 1000 / max 1000000）
const DUMP_MAX_CHARS_DEFAULT: usize = 200_000;

/// 相对路径 → 绝对路径（cwd 相对解析；ImageRef 契约要求绝对）
fn absolutize(p: &std::path::Path) -> String {
    if p.is_absolute() {
        return p.to_string_lossy().into_owned();
    }
    std::env::current_dir()
        .map(|cwd| cwd.join(p).to_string_lossy().into_owned())
        .unwrap_or_else(|_| p.to_string_lossy().into_owned())
}

/// 每会话绑定态：serial → 最近截图 dims/scale + last_serial 指针
///（进程内态，重启清空——照 usecomputer per-display 绑定的做法）
#[derive(Debug, Default)]
pub struct MobileSession {
    pub last_serial: Option<String>,
    pub per_serial: HashMap<String, ShotCtx>,
}

pub struct State {
    pub tx: mpsc::Sender<Frame>,
    pub data_dir: PathBuf,
    /// 会话绑定态（进程重启即清空——首轮坐标动作须先截图）
    pub sessions: Mutex<HashMap<String, MobileSession>>,
    /// per-serial 输入闩（D11：输入类互斥；截图/devices/uiDump 不受限）
    pub latch: InputLatch,
    /// 剪贴板输入通道（P2 中文输入：scrcpy server 懒启动，设计 §13）
    pub scrcpy: crate::scrcpy::ScrcpyHub,
    /// 解锁上下文缓存（P2 凭据直传解锁：触摸设备/锁屏布局，设计 §15）
    pub unlock: crate::unlock::UnlockHub,
}

impl State {
    pub fn new(tx: mpsc::Sender<Frame>, data_dir: PathBuf) -> Self {
        State {
            tx,
            data_dir,
            sessions: Mutex::new(HashMap::new()),
            latch: InputLatch::new(),
                    scrcpy: crate::scrcpy::ScrcpyHub::default(),
            unlock: crate::unlock::UnlockHub::default(),
        }
    }
}

/// 协议级错误（分发/参数层；-32199 段内兜底）
#[derive(Debug)]
pub struct UmError(pub String);

impl UmError {
    pub fn code(&self) -> i64 {
        err::INTERNAL
    }
}

impl std::fmt::Display for UmError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "usemobile internal: {}", self.0)
    }
}

/// RPC 面（生命周期 + executeTool）；shutdown 由 main 循环特判。
pub async fn handle_request(method: &str, params: Value, state: &Arc<State>) -> Result<Value, UmError> {
    match method {
        "initialize" => Ok(json!({
            "name": "Water Use Mobile",
            "version": env!("CARGO_PKG_VERSION"),
            "capabilities": { "methods": [
                "tools/executeTool", "initialize", "health/ping", "shutdown",
                "mobile/devices", "mobile/liveFrame", "mobile/lastShot", "mobile/readShot",
            ]}
        })),
        "health/ping" => Ok(json!({ "status": "ok" })),
        "tools/executeTool" => execute_tool(state, &params).await,
        // P2 live view 只读面（非工具链，无审批；设计 §14）
        "mobile/devices" => {
            let adb = crate::adb::resolve_adb()
                .ok_or_else(|| UmError("adb 不可用（安装 platform-tools 或设 WATER_USEMOBILE_ADB）".into()))?;
            crate::live::devices(&adb).await
        }
        "mobile/liveFrame" => crate::live::live_frame(state, params).await,
        "mobile/lastShot" => crate::live::last_shot(state, params),
        "mobile/readShot" => crate::live::read_shot(state, params),
        other => Err(UmError(format!("unknown method: {other}"))),
    }
}

async fn execute_tool(state: &Arc<State>, params: &Value) -> Result<Value, UmError> {
    let name = params["name"].as_str().unwrap_or("").to_string();
    let args = params.get("args").cloned().unwrap_or(json!({}));
    let session = session_of(params);
    match name.as_str() {
        "mobile_devices" => Ok(tool_devices().await),
        "mobile_screenshot" => Ok(tool_screenshot(state, &session, &args).await),
        "mobile_tap" => Ok(tool_tap(state, &session, &args).await),
        "mobile_swipe" => Ok(tool_swipe(state, &session, &args).await),
        "mobile_text" => Ok(tool_text(state, &session, &args).await),
        "mobile_unlock" => Ok(crate::unlock::tool_unlock(state, &session, &args).await),
        "mobile_key" => Ok(tool_key(state, &session, &args).await),
        "mobile_uiDump" => Ok(tool_ui_dump(state, &session, &args).await),
        other => Err(UmError(format!("unknown tool: {other}"))),
    }
}

// ── adb 通用段 ──

/// adb 解析（D14）；全不中/env 指向不存在 → -32190
fn adb_or_fail() -> Result<PathBuf, Value> {
    adb::resolve_adb().ok_or_else(|| {
        tool_failure(
            err::ADB_UNAVAILABLE,
            "adb_unavailable",
            "adb 不可用：WATER_USEMOBILE_ADB 未设置或指向的路径不存在，PATH 与常见安装位置均未找到 adb。可行动建议：安装 Android platform-tools 并加入 PATH，或设置 WATER_USEMOBILE_ADB 指向 adb 可执行文件绝对路径。",
            false,
        )
    })
}

fn adb_spawn_err(m: String) -> Value {
    tool_failure(
        err::ADB_UNAVAILABLE,
        "adb_unavailable",
        format!("{m}。可行动建议：确认 WATER_USEMOBILE_ADB 指向的 adb 可执行（权限/平台）。"),
        false,
    )
}

/// `adb devices -l` → 解析结果；adb 层失败 → -32190（环境类，可行动）
async fn devices_list(adb: &std::path::Path) -> Result<Vec<DeviceLine>, Value> {
    match adb::run(adb, &["devices", "-l"], adb::T_DEVICES).await {
        Ok(out) if out.code == 0 => Ok(parse::parse_devices_l(&out.stdout_str())),
        Ok(out) => Err(tool_failure(
            err::ADB_UNAVAILABLE,
            "adb_unavailable",
            format!(
                "adb 命令执行失败（devices，exit {}）：{}。可行动建议：检查 adb 安装与版本（adb version）后重试。",
                out.code,
                out.stderr_str().trim()
            ),
            true,
        )),
        Err(AdbError::Timeout(s)) => Err(tool_failure(
            err::ADB_UNAVAILABLE,
            "adb_unavailable",
            format!("adb devices 超时（{s}s）已击杀。可行动建议：确认 adb server（5037）可运行后重试。"),
            true,
        )),
        Err(AdbError::Spawn(m)) => Err(adb_spawn_err(m)),
    }
}

/// `wm size` → Option<(w,h)>（Override 优先；失败/不可解析 → None）
async fn wm_size(adb: &std::path::Path, serial: &str) -> Option<(u32, u32)> {
    let out = adb::run(adb, &["-s", serial, "shell", "wm", "size"], adb::T_WM_SIZE).await.ok()?;
    if out.code != 0 {
        return None;
    }
    parse::parse_wm_size(&out.stdout_str())
}

/// serial 解析序 D5：显式 > 会话绑定 > 唯一 connected；解析成功即更新会话绑定
pub(crate) struct Target {
    pub(crate) adb: PathBuf,
    pub(crate) serial: String,
}

pub(crate) async fn resolve_target(
    state: &Arc<State>,
    session: &str,
    explicit: Option<&str>,
) -> Result<Target, Value> {
    let adb = adb_or_fail()?;
    let devices = devices_list(&adb).await?;
    let binding = {
        let g = state.sessions.lock().unwrap();
        g.get(session).and_then(|s| s.last_serial.clone())
    };
    let dev = match resolve_serial(explicit, binding.as_deref(), &devices) {
        Ok(d) => d,
        Err(SerialError::NotConnected(m)) => {
            return Err(tool_failure(
                err::DEVICE_NOT_CONNECTED,
                "device_not_connected",
                format!("{m}。可行动建议：检查 USB 连接/无线调试配对与手机端 USB 调试开关，然后重试 mobile_devices。"),
                false,
            ))
        }
        Err(SerialError::Unauthorized(s)) => {
            return Err(tool_failure(
                err::DEVICE_UNAUTHORIZED,
                "device_unauthorized",
                format!("设备 '{s}' 为 unauthorized。可行动建议：在手机上确认 USB 调试授权弹窗（勾选始终允许此计算机）后重试。"),
                false,
            ))
        }
        Err(SerialError::Ambiguous(n)) => {
            return Err(tool_failure(
                err::DEVICE_AMBIGUOUS,
                "device_ambiguous",
                format!("检测到 {n} 台连接设备且未指定 serial。可行动建议：先调用 mobile_devices 查看清单，再在工具调用中显式传 serial。"),
                false,
            ))
        }
    };
    let serial = dev.serial.clone();
    // 会话绑定更新（该会话最近一次截图/动作的 serial；进程内态）
    state
        .sessions
        .lock()
        .unwrap()
        .entry(session.to_string())
        .or_default()
        .last_serial = Some(serial.clone());
    Ok(Target { adb, serial })
}

// ── 纯参数辅助 ──

/// delayMs：缺省 0，clamp 0..=5000
fn clamp_delay(v: &Value) -> u64 {
    v["delayMs"].as_i64().unwrap_or(0).clamp(0, 5000) as u64
}

/// screenshotAfter 缺省 true（D8）
fn screenshot_after(v: &Value) -> bool {
    v["screenshotAfter"].as_bool().unwrap_or(true)
}

fn opt_i64(v: &Value, key: &str) -> Option<i64> {
    v[key].as_i64()
}

fn internal_err(msg: impl Into<String>) -> Value {
    tool_failure(err::INTERNAL, "internal_error", msg, false)
}

// ── 截图管线 ──

struct ShotOutcome {
    image: ImageRef,
    meta: Value,
}

/// 截图：screencap（魔数校验）→ wm size（物理，缺失回落帧 dims）→ 缩放/叠加/编码
/// → 落缓存 → 更新会话绑定态。黑帧（FLAG_SECURE/锁屏）合法 PNG 照传不报错。
async fn take_screenshot(
    state: &Arc<State>,
    session: &str,
    target: &Target,
    format: ShotFormat,
    with_overlay: bool,
) -> Result<ShotOutcome, Value> {
    let png = match adb::run(&target.adb, &["-s", &target.serial, "exec-out", "screencap", "-p"], adb::T_SCREENCAP).await {
        Ok(out) if out.code == 0 => out.stdout,
        Ok(out) => {
            return Err(tool_failure(
                err::CAPTURE_FAILED,
                "capture_failed",
                format!("screencap 失败（exit {}）：{}。可行动建议：确认设备连接与解锁状态后重试。", out.code, out.stderr_str().trim()),
                true,
            ))
        }
        Err(AdbError::Timeout(s)) => {
            return Err(tool_failure(err::CAPTURE_FAILED, "capture_failed",
                format!("screencap 超时（{s}s）已击杀。可行动建议：稍后重试。"), true))
        }
        Err(AdbError::Spawn(m)) => return Err(adb_spawn_err(m)),
    };
    let wm = wm_size(&target.adb, &target.serial).await;
    let session_dir = cache::safe_session_name(session);
    let data_dir = state.data_dir.clone();
    let serial = target.serial.clone();
    let (shot, abs_path) = tokio::task::spawn_blocking(move || -> Result<(shot::ShotBytes, String), Value> {
        let s = shot::encode_png_frame(&png, wm, format, with_overlay).map_err(|e| match e {
            shot::ShotError::NotPng => tool_failure(err::CAPTURE_FAILED, "capture_failed",
                "screencap 输出非 PNG（魔数校验失败——error 文本混入？）。可行动建议：稍后重试；持续失败请用 mobile_devices 确认设备状态。", true),
            shot::ShotError::Decode(m) => tool_failure(err::CAPTURE_FAILED, "capture_failed",
                format!("{m}。可行动建议：稍后重试。"), true),
        })?;
        let root = cache::screenshots_root(&data_dir);
        let seq = cache::next_seq(&root.join(&session_dir));
        let path = cache::save_shot(&root, &session_dir, seq, s.format.ext(), &s.bytes)
            .map_err(|e| internal_err(format!("截图写盘失败: {e}")))?;
        let (removed_s, removed_t) = cache::maintain(&root, &session_dir, SystemTime::now());
        if removed_s + removed_t > 0 {
            tracing::debug!("[usemobile] 截图清理：session {removed_s} 张 / TTL {removed_t} 张");
        }
        Ok((s, absolutize(&path)))
    })
    .await
    .map_err(|e| internal_err(format!("blocking 任务失败: {e}")))??;

    let image = ImageRef {
        path: abs_path,
        media_type: shot.format.media_type().to_string(),
        width: shot.width,
        height: shot.height,
    };
    let ctx = ShotCtx {
        img_w: shot.width,
        img_h: shot.height,
        scale: shot.scale,
        phys_w: shot.phys_w,
        phys_h: shot.phys_h,
    };
    let meta = json!({
        "serial": serial,
        "width": shot.width,
        "height": shot.height,
        "scale": shot.scale,
        "format": match shot.format { ShotFormat::Jpeg => "jpeg", ShotFormat::Png => "png" },
    });
    // 绑定态更新：last_serial + per_serial 最新
    {
        let mut g = state.sessions.lock().unwrap();
        let entry = g.entry(session.to_string()).or_default();
        entry.last_serial = Some(target.serial.clone());
        entry.per_serial.insert(target.serial.clone(), ctx);
    }
    Ok(ShotOutcome { image, meta })
}

// ── 工具实现 ──

/// mobile_devices（A 级）：devices -l 解析 + 逐台 connected 补 wm size
///（Override 优先；unauthorized/offline 台 model/product/分辨率缺省）
async fn tool_devices() -> Value {
    let adb = match adb_or_fail() {
        Ok(p) => p,
        Err(v) => return v,
    };
    let devices = match devices_list(&adb).await {
        Ok(d) => d,
        Err(v) => return v,
    };
    let mut list = Vec::with_capacity(devices.len());
    for d in &devices {
        let size = if d.state == "device" {
            wm_size(&adb, &d.serial).await
        } else {
            None
        };
        list.push(json!({
            "serial": d.serial,
            "state": d.state,
            "model": d.model,
            "product": d.product,
            "width": size.map(|s| s.0),
            "height": size.map(|s| s.1),
        }));
    }
    tool_ok(
        json!({ "devices": list }).to_string(),
        format!("devices {}", list.len()),
        &[],
    )
}

/// mobile_screenshot（B 级）
async fn tool_screenshot(state: &Arc<State>, session: &str, args: &Value) -> Value {
    let Some(format) = ShotFormat::parse(args["format"].as_str()) else {
        return internal_err("format 非法（须 jpeg 或 png，缺省 jpeg）");
    };
    let overlay = args["overlay"].as_bool().unwrap_or(true);
    let explicit = args["serial"].as_str().map(String::from);
    let target = match resolve_target(state, session, explicit.as_deref()).await {
        Ok(t) => t,
        Err(v) => return v,
    };
    match take_screenshot(state, session, &target, format, overlay).await {
        Ok(out) => tool_ok(
            out.meta.to_string(),
            format!(
                "mobile_screenshot ✓ {} {}x{} {}",
                target.serial,
                out.image.width,
                out.image.height,
                out.image.media_type.trim_start_matches("image/"),
            ),
            std::slice::from_ref(&out.image),
        ),
        Err(v) => v,
    }
}

/// 坐标上下文查取 + 错误构造（-32195 两面：无上下文 / 越界含旋转失配）
fn ctx_of(state: &Arc<State>, session: &str, serial: &str) -> Option<ShotCtx> {
    let g = state.sessions.lock().unwrap();
    g.get(session).and_then(|s| s.per_serial.get(serial).copied())
}

fn no_ctx_err(serial: &str) -> Value {
    tool_failure(
        err::COORDINATE_CONTEXT_INVALID,
        "coordinate_context_invalid",
        format!("该会话尚无设备 '{serial}' 的截图上下文——坐标 x,y 定义在最近一次 mobile_screenshot 输出图像的像素空间，请先对该设备调用 mobile_screenshot 建立参照。"),
        false,
    )
}

fn coord_err(x: i64, y: i64, ctx: &ShotCtx, serial: &str) -> Value {
    tool_failure(
        err::COORDINATE_CONTEXT_INVALID,
        "coordinate_context_invalid",
        format!("坐标 ({x},{y}) 超出设备 '{serial}' 最近截图图像范围（{}x{}）——多为横竖屏旋转后沿用陈旧坐标。可行动建议：重新 mobile_screenshot 后按新图坐标执行。", ctx.img_w, ctx.img_h),
        false,
    )
}

pub(crate) fn busy_err(serial: &str, holder: &str) -> Value {
    tool_failure(
        err::SESSION_BUSY,
        "session_busy",
        format!("设备 '{serial}' 的输入正被另一会话（{holder}）占用（per-serial 输入闩）。可行动建议：等待其结束或空闲 120s 自动释放后重试（可重试错误）。"),
        true,
    )
}

pub(crate) fn inject_err(detail: String) -> Value {
    tool_failure(
        err::INJECTION_FAILED,
        "injection_failed",
        format!("输入注入失败：{detail}。注意：锁屏/安全锁（PIN/指纹）下注入会被静默拒绝——截图全黑时先 mobile_key wakeup；安全锁需人工解锁后继续。"),
        true,
    )
}

fn text_err(e: TextError) -> Value {
    let msg = match e {
        TextError::NonAscii => "text 含非 ASCII 字符（input text 仅支持 ASCII——中文/国际字符不支持）。替代策略：用 mobile_uiDump 定位控件后 mobile_tap 点击（如从候选词列表点选），或请用户手动输入。".to_string(),
        TextError::Percent => "text 含 '%'——input text 无字面 % 转义手段（%s 被命令自身消费为空格）。可行动建议：改用不含 % 的表述，或用 mobile_uiDump 定位等效控件点击。".to_string(),
        TextError::TooLong(n) => format!("text 长度 {n} 超过单次上限 {} 字符。可行动建议：分块多次输入（每段 ≤200 字符）。", parse::TEXT_MAX_CHARS),
        TextError::ControlChar => "text 含控制字符（换行/制表符等）。替代策略：用 mobile_key enter 提交/换行。".to_string(),
        TextError::Empty => "text 为空。如需删除字符请用 mobile_key del。".to_string(),
    };
    tool_failure(err::TEXT_UNSUPPORTED, "text_unsupported", msg, false)
}

/// mobile_tap（C 级）：ctx 查取 → 回映射校验 → 闩 → input tap → delay → screenshotAfter
async fn tool_tap(state: &Arc<State>, session: &str, args: &Value) -> Value {
    let (Some(x), Some(y)) = (opt_i64(args, "x"), opt_i64(args, "y")) else {
        return internal_err("缺少必填参数 x/y");
    };
    let explicit = args["serial"].as_str().map(String::from);
    let target = match resolve_target(state, session, explicit.as_deref()).await {
        Ok(t) => t,
        Err(v) => return v,
    };
    let Some(ctx) = ctx_of(state, session, &target.serial) else {
        return no_ctx_err(&target.serial);
    };
    let Ok((px, py)) = remap_point(x, y, &ctx) else {
        return coord_err(x, y, &ctx, &target.serial);
    };
    // D11 闩：校验全过后、临注入前才持闩（校验失败不占闩）
    if let Err(busy) = state.latch.acquire(&target.serial, session, Instant::now()) {
        return busy_err(&busy.serial, &busy.holder);
    }
    let (pxs, pys) = (px.to_string(), py.to_string());
    match adb::run(&target.adb, &["-s", &target.serial, "shell", "input", "tap", &pxs, &pys], adb::T_INPUT).await {
        Ok(out) if out.code == 0 => {}
        Ok(out) => return inject_err(format!("input tap 退出码 {}：{}", out.code, out.stderr_str().trim())),
        Err(AdbError::Timeout(s)) => return inject_err(format!("input tap 超时（{s}s）")),
        Err(AdbError::Spawn(m)) => return adb_spawn_err(m),
    }
    finish_after_action(
        state,
        session,
        "mobile_tap",
        args,
        &target,
        json!({ "action": "tap", "ok": true, "x": x, "y": y, "phys": [px, py], "serial": target.serial }),
    )
    .await
}

/// mobile_swipe（C 级）：四点回映射校验 → 闩 → input swipe → delay → screenshotAfter
async fn tool_swipe(state: &Arc<State>, session: &str, args: &Value) -> Value {
    let (Some(fx), Some(fy), Some(tx), Some(ty)) = (
        opt_i64(args, "fromX"),
        opt_i64(args, "fromY"),
        opt_i64(args, "toX"),
        opt_i64(args, "toY"),
    ) else {
        return internal_err("缺少必填参数 fromX/fromY/toX/toY");
    };
    let dur = args["durationMs"].as_i64().unwrap_or(300).clamp(0, 10_000);
    let explicit = args["serial"].as_str().map(String::from);
    let target = match resolve_target(state, session, explicit.as_deref()).await {
        Ok(t) => t,
        Err(v) => return v,
    };
    let Some(ctx) = ctx_of(state, session, &target.serial) else {
        return no_ctx_err(&target.serial);
    };
    let mut mapped = Vec::with_capacity(2);
    for (x, y) in [(fx, fy), (tx, ty)] {
        match remap_point(x, y, &ctx) {
            Ok(p) => mapped.push(p),
            Err(_) => return coord_err(x, y, &ctx, &target.serial),
        }
    }
    let [(pfx, pfy), (ptx, pty)] = [mapped[0], mapped[1]];
    if let Err(busy) = state.latch.acquire(&target.serial, session, Instant::now()) {
        return busy_err(&busy.serial, &busy.holder);
    }
    let (a, b, c, d, e) = (pfx.to_string(), pfy.to_string(), ptx.to_string(), pty.to_string(), dur.to_string());
    match adb::run(&target.adb, &["-s", &target.serial, "shell", "input", "swipe", &a, &b, &c, &d, &e], adb::T_INPUT).await {
        Ok(out) if out.code == 0 => {}
        Ok(out) => return inject_err(format!("input swipe 退出码 {}：{}", out.code, out.stderr_str().trim())),
        Err(AdbError::Timeout(s)) => return inject_err(format!("input swipe 超时（{s}s）")),
        Err(AdbError::Spawn(m)) => return adb_spawn_err(m),
    }
    finish_after_action(
        state,
        session,
        "mobile_swipe",
        args,
        &target,
        json!({ "action": "swipe", "ok": true, "from": [fx, fy], "to": [tx, ty], "durationMs": dur, "phys": [[pfx, pfy], [ptx, pty]], "serial": target.serial }),
    )
    .await
}

/// mobile_text（C 级）：ASCII 快路（input text）| 中文/含 % 走剪贴板路（scrcpy，§13）
async fn tool_text(state: &Arc<State>, session: &str, args: &Value) -> Value {
    let Some(text) = args["text"].as_str() else {
        return internal_err("缺少必填参数 text");
    };
    let use_clipboard = match validate_text(text) {
        Ok(()) => false,
        // 剪贴板路接管：不经输入法（绕开 IME 兼容性），% 与非 ASCII 均可
        Err(parse::TextError::NonAscii) | Err(parse::TextError::Percent) => true,
        Err(e) => return text_err(e),
    };
    let explicit = args["serial"].as_str().map(String::from);
    let target = match resolve_target(state, session, explicit.as_deref()).await {
        Ok(t) => t,
        Err(v) => return v,
    };
    if let Err(busy) = state.latch.acquire(&target.serial, session, Instant::now()) {
        return busy_err(&busy.serial, &busy.holder);
    }
    if use_clipboard {
        if let Err(reason) = state.scrcpy.send_text(&target.adb, &target.serial, text).await {
            return tool_failure(
                err::TEXT_UNSUPPORTED,
                "text_unsupported",
                format!("剪贴板输入路失败：{reason}。可行动建议：确认 scrcpy/scrcpy-server-v1.17 随插件分发；或改用纯 ASCII 不含 % 的文本经输入法通道。"),
                false,
            );
        }
    } else {
        let quoted = device_shell_text(text);
        match adb::run(&target.adb, &["-s", &target.serial, "shell", "input", "text", &quoted], adb::T_INPUT).await {
            Ok(out) if out.code == 0 => {}
            Ok(out) => return inject_err(format!("input text 退出码 {}：{}", out.code, out.stderr_str().trim())),
            Err(AdbError::Timeout(s)) => return inject_err(format!("input text 超时（{s}s）")),
            Err(AdbError::Spawn(m)) => return adb_spawn_err(m),
        }
    }
    finish_after_action(
        state,
        session,
        "mobile_text",
        args,
        &target,
        json!({ "action": "text", "ok": true, "chars": text.chars().count(),
                "route": if use_clipboard { "clipboard" } else { "ime" }, "serial": target.serial }),
    )
    .await
}

/// mobile_key（C 级）：键表校验（未知 → -32197）→ 闩 → 按序逐键 input keyevent
async fn tool_key(state: &Arc<State>, session: &str, args: &Value) -> Value {
    let Some(raw) = args["keys"].as_array() else {
        return internal_err("缺少必填参数 keys（数组）");
    };
    if raw.is_empty() {
        return internal_err("keys 不能为空");
    }
    let mut names: Vec<String> = Vec::with_capacity(raw.len());
    for v in raw {
        let Some(s) = v.as_str() else {
            return internal_err("keys 须为字符串数组");
        };
        names.push(s.to_string());
    }
    let mut codes: Vec<(&str, i32)> = Vec::with_capacity(names.len());
    for n in &names {
        match keys::keycode(n) {
            Some(c) => codes.push((n.as_str(), c)),
            None => {
                return tool_failure(
                    err::INJECTION_FAILED,
                    "injection_failed",
                    format!("未知键名 '{n}'。支持键表：{}。", keys::SUPPORTED_KEYS.join(" / ")),
                    false,
                )
            }
        }
    }
    let explicit = args["serial"].as_str().map(String::from);
    let target = match resolve_target(state, session, explicit.as_deref()).await {
        Ok(t) => t,
        Err(v) => return v,
    };
    if let Err(busy) = state.latch.acquire(&target.serial, session, Instant::now()) {
        return busy_err(&busy.serial, &busy.holder);
    }
    for (_, code) in &codes {
        let cs = code.to_string();
        match adb::run(&target.adb, &["-s", &target.serial, "shell", "input", "keyevent", &cs], adb::T_INPUT).await {
            Ok(out) if out.code == 0 => {}
            Ok(out) => return inject_err(format!("input keyevent {code} 退出码 {}：{}", out.code, out.stderr_str().trim())),
            Err(AdbError::Timeout(s)) => return inject_err(format!("input keyevent {code} 超时（{s}s）")),
            Err(AdbError::Spawn(m)) => return adb_spawn_err(m),
        }
    }
    finish_after_action(
        state,
        session,
        "mobile_key",
        args,
        &target,
        json!({ "action": "key", "ok": true, "keys": names, "serial": target.serial }),
    )
    .await
}

/// 动作成功后的 delay + screenshotAfter 收尾（D8：默认回传新图=原子步；
/// 附图失败降级 content 标注 screenshotFailed 而非 is_error——防诱导重试=重复点击）
pub(crate) async fn finish_after_action(
    state: &Arc<State>,
    session: &str,
    name: &str,
    args: &Value,
    target: &Target,
    mut action_json: Value,
) -> Value {
    let delay = clamp_delay(args);
    if delay > 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    if !screenshot_after(args) {
        return tool_ok(action_json.to_string(), format!("{name} ✓"), &[]);
    }
    match take_screenshot(state, session, target, ShotFormat::Jpeg, true).await {
        Ok(out) => {
            let mut meta = out.meta;
            if let Some(m) = meta.as_object_mut() {
                for (k, v) in action_json.as_object().unwrap() {
                    m.insert(k.clone(), v.clone());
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

/// mobile_uiDump（B 级）：dump（30s 慢操作）→ exec-out cat → rm 读后删 → 截断。
/// 失败文案两分（评审 F8）：idle state（动画中，稍后重试）vs 疑似 FLAG_SECURE。
async fn tool_ui_dump(state: &Arc<State>, session: &str, args: &Value) -> Value {
    let max_chars = args["maxChars"]
        .as_u64()
        .map(|v| (v as usize).clamp(1000, 1_000_000))
        .unwrap_or(DUMP_MAX_CHARS_DEFAULT);
    let explicit = args["serial"].as_str().map(String::from);
    let target = match resolve_target(state, session, explicit.as_deref()).await {
        Ok(t) => t,
        Err(v) => return v,
    };
    // dump：stdout 通常为空，成功消息在 stderr（"UI hierchary dumped ..."）——
    // 判定看退出码 + 输出关键字（cat 文件存在性兜底）
    match adb::run(&target.adb, &["-s", &target.serial, "shell", "uiautomator", "dump", DUMP_DEVICE_PATH], adb::T_DUMP).await {
        Ok(out) if out.code == 0 => {
            let combined = format!("{}{}", out.stdout_str(), out.stderr_str());
            // exit 0 但带 ERROR 行（部分形态无文件产出）——按失败归类
            if combined.to_lowercase().contains("error") && !combined.to_lowercase().contains("dumped") {
                return dump_failure(&combined);
            }
        }
        Ok(out) => {
            let combined = format!("{}{}", out.stdout_str(), out.stderr_str());
            return dump_failure(&combined);
        }
        Err(AdbError::Timeout(s)) => {
            return tool_failure(
                err::CAPTURE_FAILED,
                "capture_failed",
                format!("uiautomator dump 超时（{s}s）已击杀——界面可能长时间未空闲。可行动建议：稍后重试。"),
                true,
            )
        }
        Err(AdbError::Spawn(m)) => return adb_spawn_err(m),
    }
    // cat 读回（exec-out 二进制透传）
    let xml = match adb::run(&target.adb, &["-s", &target.serial, "exec-out", "cat", DUMP_DEVICE_PATH], adb::T_CAT).await {
        Ok(out) if out.code == 0 => out.stdout_str(),
        Ok(out) => {
            return tool_failure(
                err::CAPTURE_FAILED,
                "capture_failed",
                format!("dump 文件读取失败（cat exit {}：{}）。可行动建议：稍后重试。", out.code, out.stderr_str().trim()),
                true,
            )
        }
        Err(AdbError::Timeout(s)) => {
            return tool_failure(err::CAPTURE_FAILED, "capture_failed",
                format!("dump 文件读取超时（{s}s）。可行动建议：稍后重试。"), true)
        }
        Err(AdbError::Spawn(m)) => return adb_spawn_err(m),
    };
    // 读后删（best-effort，不积累残留；失败不影响结果）
    let _ = adb::run(&target.adb, &["-s", &target.serial, "shell", "rm", DUMP_DEVICE_PATH], adb::T_RM).await;
    if xml.trim().is_empty() {
        return tool_failure(
            err::CAPTURE_FAILED,
            "capture_failed",
            "dump 产出为空——疑似禁截屏页（FLAG_SECURE）或无可 dump 内容。可行动建议：切换页面后重试；纯像素观察仍可用 mobile_screenshot。",
            false,
        );
    }
    // 截断（按字符，防 XML 半个字符；content 标注 truncated）
    let total = xml.chars().count();
    let (xml_out, truncated) = if total > max_chars {
        (xml.chars().take(max_chars).collect::<String>(), true)
    } else {
        (xml, false)
    };
    let chars = xml_out.chars().count();
    tool_ok(
        json!({ "serial": target.serial, "chars": chars, "truncated": truncated, "xml": xml_out }).to_string(),
        format!("mobile_uiDump ✓ {chars} chars{}", if truncated { " (truncated)" } else { "" }),
        &[],
    )
}

/// dump 失败分类：idle state（动画中/未空闲）→ 可重试；其余 → 疑似 FLAG_SECURE
fn dump_failure(combined: &str) -> Value {
    if combined.to_lowercase().contains("idle state") {
        tool_failure(
            err::CAPTURE_FAILED,
            "capture_failed",
            "dump failed: could not get idle state（界面动画中/未空闲）。可行动建议：等待界面稳定后稍后重试。",
            true,
        )
    } else {
        tool_failure(
            err::CAPTURE_FAILED,
            "capture_failed",
            format!("uiautomator dump 失败：{}——疑似禁截屏页（FLAG_SECURE）。可行动建议：切换页面后重试；纯像素观察仍可用 mobile_screenshot。", combined.trim()),
            false,
        )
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

    /// screenshotAfter 缺省 true（D8）
    #[test]
    fn screenshot_after_default_true() {
        assert!(screenshot_after(&json!({})));
        assert!(screenshot_after(&json!({"screenshotAfter": true})));
        assert!(!screenshot_after(&json!({"screenshotAfter": false})));
    }

    /// 工具 JSON 契约（contributes/tools 一工具一 json）：可解析、name=文件主干、
    /// 五字段齐备、schema type=object、risk 分级正确（A/B/C 分级即全部护栏，§5）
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
                    "mobile_devices" => "a",
                    "mobile_screenshot" | "mobile_uiDump" => "b",
                    _ => "c",
                };
                assert_eq!(level, expected, "{stem}: 风险分级");
            }
        }
        // #270 增 mobile_unlock → 8（main 既有断言漏更——随五批 PR 顺手修复）
        assert_eq!(files, 8, "8 个工具一文件（含 mobile_unlock）");
        // mobile_key 的 keys 枚举 = keys::SUPPORTED_KEYS（schema 即支持键表）
        let key_json: Value = serde_json::from_str(
            &std::fs::read_to_string(std::path::Path::new(dir).join("mobile_key.json")).unwrap(),
        )
        .unwrap();
        let schema_keys: Vec<String> = key_json["parametersSchema"]["properties"]["keys"]["items"]["enum"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        let expect: Vec<String> = keys::SUPPORTED_KEYS.iter().map(|s| s.to_string()).collect();
        assert_eq!(schema_keys, expect, "keys schema 枚举与 keys::SUPPORTED_KEYS 逐项一致");
    }

    /// 会话绑定数据面：per_serial 各自最新 + last_serial 指针（纯数据操作回归）
    #[test]
    fn session_binding_shape() {
        let mut g: HashMap<String, MobileSession> = HashMap::new();
        let e = g.entry("s1".into()).or_default();
        e.last_serial = Some("usb1".into());
        e.per_serial.insert(
            "usb1".into(),
            ShotCtx { img_w: 1080, img_h: 1920, scale: 1.0, phys_w: 1080, phys_h: 1920 },
        );
        e.per_serial.insert(
            "big1".into(),
            ShotCtx { img_w: 864, img_h: 1920, scale: 1.25, phys_w: 1080, phys_h: 2400 },
        );
        let e = g.get("s1").unwrap();
        assert_eq!(e.last_serial.as_deref(), Some("usb1"));
        let c = e.per_serial.get("big1").unwrap();
        assert_eq!(c.scale, 1.25);
        // 绑定序列化视角：绑定即 last_serial（进程内态，重启清空——无持久化断言需求）
        assert_ne!(e.last_serial.as_deref(), Some("big1"));
    }
}

// ── fake adb 全链集成测试（§6 ⑧ + 闩 + 环境门）──
// env 注入：WATER_USEMOBILE_ADB 指向 examples/fake_adb 构建产物；行为由
// FAKE_ADB_MODE 切换、调用记录落 FAKE_ADB_LOG 断言。绝不触碰真机 adb。
#[cfg(test)]
mod fake_adb_tests {
    use super::*;
    use crate::adb::TEST_ENV_LOCK;
    use image::GenericImageView as _;

    /// fake adb example 构建产物路径（cargo test 会先编译 examples）
    fn fake_adb_exe() -> PathBuf {
        let exe = if cfg!(windows) { "fake_adb.exe" } else { "fake_adb" };
        let target_dir = std::env::var_os("CARGO_TARGET_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target"));
        let p = target_dir.join("debug").join("examples").join(exe);
        assert!(p.is_file(), "fake adb example 未构建：{}（cargo test 先编译 examples）", p.display());
        p
    }

    struct EnvReset {
        keys: [(&'static str, Option<String>); 3],
    }

    impl EnvReset {
        fn save() -> Self {
            EnvReset {
                keys: [
                    ("WATER_USEMOBILE_ADB", std::env::var("WATER_USEMOBILE_ADB").ok()),
                    ("FAKE_ADB_MODE", std::env::var("FAKE_ADB_MODE").ok()),
                    ("FAKE_ADB_LOG", std::env::var("FAKE_ADB_LOG").ok()),
                ],
            }
        }
        fn restore(self) {
            for (k, v) in self.keys {
                match v {
                    Some(s) => std::env::set_var(k, s),
                    None => std::env::remove_var(k),
                }
            }
        }
    }

    fn setup(mode: &str, log: &std::path::Path) {
        std::env::set_var("WATER_USEMOBILE_ADB", fake_adb_exe());
        std::env::set_var("FAKE_ADB_MODE", mode);
        std::env::set_var("FAKE_ADB_LOG", log);
    }

    async fn call(state: &Arc<State>, session: &str, name: &str, args: Value) -> Value {
        execute_tool(state, &json!({ "name": name, "args": args, "sessionId": session }))
            .await
            .unwrap()
    }

    fn make_state(data_dir: &std::path::Path) -> (Arc<State>, mpsc::Receiver<Frame>) {
        let (tx, rx) = mpsc::channel(512);
        (Arc::new(State::new(tx, data_dir.to_path_buf())), rx)
    }

    /// isError=true 时解出 content JSON 并断言码
    fn assert_err(v: &Value, code: i64) -> Value {
        assert_eq!(v["isError"], json!(true), "应 isError：{v}");
        let c: Value = serde_json::from_str(v["content"].as_str().unwrap()).unwrap();
        assert_eq!(c["code"], json!(code), "码不符：{v}");
        c
    }

    fn content_of(v: &Value) -> Value {
        serde_json::from_str(v["content"].as_str().unwrap()).unwrap()
    }

    fn read_log(p: &std::path::Path) -> String {
        std::fs::read_to_string(p).unwrap_or_default()
    }

    /// §6 ⑧ 全链（ok 台 usb1：wm Override 1080x1920 → scale=1 恒等）：
    /// devices → screenshot → tap → text → key → swipe → uiDump
    #[tokio::test]
    async fn chain_full_link_ok_device() {
        let _g = crate::adb::test_env_guard();
        let env = EnvReset::save();
        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("adb.log");
        setup("ok", &log);
        let (state, _rx) = make_state(tmp.path());

        // devices：1 台，wm size Override 优先（1080x1920，非 Physical 720x1280）
        let v = call(&state, "chain1", "mobile_devices", json!({})).await;
        assert_eq!(v["isError"], json!(false));
        let c = content_of(&v);
        assert_eq!(c["devices"].as_array().unwrap().len(), 1);
        assert_eq!(c["devices"][0]["serial"], json!("usb1"));
        assert_eq!(c["devices"][0]["state"], json!("device"));
        assert_eq!(c["devices"][0]["model"], json!("FAKE_usb1"));
        assert_eq!(c["devices"][0]["width"], json!(1080));
        assert_eq!(c["devices"][0]["height"], json!(1920));

        // screenshot：无 serial → 唯一设备自动选中；1080x1920 恰上限不缩 → scale=1
        let v = call(&state, "chain1", "mobile_screenshot", json!({})).await;
        assert_eq!(v["isError"], json!(false), "{v}");
        let c = content_of(&v);
        assert_eq!(c["serial"], json!("usb1"));
        assert_eq!(c["width"], json!(1080));
        assert_eq!(c["height"], json!(1920));
        assert_eq!(c["scale"], json!(1.0));
        assert_eq!(c["format"], json!("jpeg"));
        let img = &v["images"][0];
        assert_eq!(img["mediaType"], json!("image/jpeg"));
        assert_eq!(img["width"], json!(1080));
        let decoded = image::open(img["path"].as_str().unwrap()).unwrap();
        assert_eq!(decoded.dimensions(), (1080, 1920), "落盘文件可解码且 dims 与元数据一致");
        let p = img["path"].as_str().unwrap().replace('\\', "/");
        assert!(p.contains("usemobile/screenshots/chain1/0001.jpg"), "落点形状：{p}");

        // tap：图坐标 (540,960) → scale=1 → 物理 (540,960)；screenshotAfter 附新图
        let v = call(&state, "chain1", "mobile_tap", json!({ "x": 540, "y": 960 })).await;
        assert_eq!(v["isError"], json!(false), "{v}");
        assert!(read_log(&log).contains("input tap 540 960"), "log: {}", read_log(&log));
        let c = content_of(&v);
        assert_eq!(c["action"], json!("tap"));
        assert_eq!(c["serial"], json!("usb1"));
        assert!(v["images"].as_array().map(|a| !a.is_empty()).unwrap_or(false), "screenshotAfter 附图");

        // text：空格→%s + 单引号包裹
        let v = call(&state, "chain1", "mobile_text", json!({ "text": "hello world" })).await;
        assert_eq!(v["isError"], json!(false), "{v}");
        assert!(read_log(&log).contains("input text 'hello%sworld'"), "log: {}", read_log(&log));

        // key：按序单键 keyevent 4/66
        let v = call(&state, "chain1", "mobile_key", json!({ "keys": ["back", "enter"] })).await;
        assert_eq!(v["isError"], json!(false), "{v}");
        let lg = read_log(&log);
        assert!(lg.contains("input keyevent 4"), "log: {lg}");
        assert!(lg.contains("input keyevent 66"), "log: {lg}");

        // swipe：durationMs 500 透传
        let v = call(&state, "chain1", "mobile_swipe", json!({
            "fromX": 100, "fromY": 800, "toX": 100, "toY": 400, "durationMs": 500,
            "screenshotAfter": false,
        })).await;
        assert_eq!(v["isError"], json!(false), "{v}");
        assert!(read_log(&log).contains("input swipe 100 800 100 400 500"), "log: {}", read_log(&log));

        // uiDump：xml 含 bounds/text；rm 读后删
        let v = call(&state, "chain1", "mobile_uiDump", json!({})).await;
        assert_eq!(v["isError"], json!(false), "{v}");
        let c = content_of(&v);
        assert_eq!(c["serial"], json!("usb1"));
        assert_eq!(c["truncated"], json!(false));
        assert!(c["xml"].as_str().unwrap().contains("[0,0][1080,1920]"));
        assert!(c["xml"].as_str().unwrap().contains("Settings"));
        assert!(read_log(&log).contains("uiautomator dump /data/local/tmp/usemobile-ui.xml"));
        assert!(read_log(&log).contains("rm /data/local/tmp/usemobile-ui.xml"), "读后删");

        env.restore();
    }

    /// 缩放回映射全链（big 台 1080x2400 → 图 864x1920，scale=1.25）——D4 实证
    #[tokio::test]
    async fn chain_scaled_remapping() {
        let _g = crate::adb::test_env_guard();
        let env = EnvReset::save();
        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("adb.log");
        setup("big", &log);
        let (state, _rx) = make_state(tmp.path());

        let v = call(&state, "sc", "mobile_screenshot", json!({})).await;
        assert_eq!(v["isError"], json!(false), "{v}");
        let c = content_of(&v);
        assert_eq!(c["serial"], json!("big1"));
        assert_eq!(c["width"], json!(864));
        assert_eq!(c["height"], json!(1920));
        assert_eq!(c["scale"], json!(1.25));
        // 图 (432,960) → 物理 (540,1200)
        let v = call(&state, "sc", "mobile_tap", json!({ "x": 432, "y": 960, "screenshotAfter": false })).await;
        assert_eq!(v["isError"], json!(false), "{v}");
        assert!(read_log(&log).contains("input tap 540 1200"), "log: {}", read_log(&log));
        env.restore();
    }

    /// serial 解析序与环境门错误路径：-32193 / -32191（失联+空列表）/ -32192 / -32190
    #[tokio::test]
    async fn serial_and_env_error_paths() {
        let _g = crate::adb::test_env_guard();
        let env = EnvReset::save();
        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("adb.log");

        // 两台无绑定 → -32193；显式可解；显式失联 → -32191
        setup("two", &log);
        let (state, _rx) = make_state(tmp.path());
        let v = call(&state, "fresh", "mobile_screenshot", json!({})).await;
        let c = assert_err(&v, -32193);
        assert!(c["message"].as_str().unwrap().contains("mobile_devices"));
        let v = call(&state, "fresh", "mobile_screenshot", json!({ "serial": "usb1" })).await;
        assert_eq!(v["isError"], json!(false), "{v}");
        let v = call(&state, "fresh", "mobile_screenshot", json!({ "serial": "nope" })).await;
        assert_err(&v, -32191);
        // 会话绑定已建立（usb1）→ 省略 serial 用绑定
        let v = call(&state, "fresh", "mobile_screenshot", json!({})).await;
        assert_eq!(v["isError"], json!(false), "{v}");

        // 空设备列表 → -32191
        setup("empty", &log);
        let (state2, _rx) = make_state(tmp.path());
        let v = call(&state2, "s", "mobile_devices", json!({})).await;
        assert_eq!(v["isError"], json!(false));
        assert_eq!(content_of(&v)["devices"].as_array().unwrap().len(), 0);
        let v = call(&state2, "s", "mobile_screenshot", json!({})).await;
        assert_err(&v, -32191);

        // unauthorized → -32192；devices 输出 model/分辨率缺省
        setup("unauth", &log);
        let (state3, _rx) = make_state(tmp.path());
        let v = call(&state3, "s", "mobile_devices", json!({})).await;
        let d = &content_of(&v)["devices"][0];
        assert_eq!(d["state"], json!("unauthorized"));
        assert_eq!(d["model"], json!(()));
        assert_eq!(d["width"], json!(()));
        let v = call(&state3, "s", "mobile_screenshot", json!({})).await;
        assert_err(&v, -32192);

        // adb env 指向不存在路径 → -32190
        std::env::set_var("WATER_USEMOBILE_ADB", "/definitely/not/here/adb.exe");
        let (state4, _rx) = make_state(tmp.path());
        let v = call(&state4, "s", "mobile_devices", json!({})).await;
        let c = assert_err(&v, -32190);
        assert!(c["message"].as_str().unwrap().contains("WATER_USEMOBILE_ADB"));

        env.restore();
    }

    /// 采集/注入/文本错误路径：-32196（非 PNG / dump idle / dump 空）、-32197、-32198、-32195
    #[tokio::test]
    async fn tool_error_paths() {
        let _g = crate::adb::test_env_guard();
        let env = EnvReset::save();
        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("adb.log");

        // screencap 输出非 PNG（error 文本混入）→ -32196
        setup("noscreencap", &log);
        let (state, _rx) = make_state(tmp.path());
        let v = call(&state, "s", "mobile_screenshot", json!({})).await;
        assert_err(&v, -32196);

        // input 非零退出 → -32197
        setup("badinput", &log);
        let (state2, _rx) = make_state(tmp.path());
        let v = call(&state2, "s", "mobile_screenshot", json!({})).await;
        assert_eq!(v["isError"], json!(false), "{v}");
        let v = call(&state2, "s", "mobile_tap", json!({ "x": 100, "y": 100 })).await;
        assert_err(&v, -32197);

        // dump idle state → -32196（文案 idle，retryable）
        setup("dumpidle", &log);
        let (state3, _rx) = make_state(tmp.path());
        let v = call(&state3, "s", "mobile_uiDump", json!({})).await;
        let c = assert_err(&v, -32196);
        assert!(c["message"].as_str().unwrap().contains("idle state"));
        assert_eq!(c["retryable"], json!(true));

        // dump 产出为空 → -32196（文案 FLAG_SECURE）
        setup("dumpempty", &log);
        let (state4, _rx) = make_state(tmp.path());
        let v = call(&state4, "s", "mobile_uiDump", json!({})).await;
        let c = assert_err(&v, -32196);
        assert!(c["message"].as_str().unwrap().contains("FLAG_SECURE"));

        // ok 台：text 非法各态 → -32198；无 ctx/越界 tap → -32195；未知键 → -32197
        setup("ok", &log);
        let (state5, _rx) = make_state(tmp.path());
        for bad in ["100%", "你好", "", "a\tb"] {
            let v = call(&state5, "s", "mobile_text", json!({ "text": bad })).await;
            assert_err(&v, -32198);
        }
        let long = "a".repeat(201);
        let v = call(&state5, "s", "mobile_text", json!({ "text": long })).await;
        let c = assert_err(&v, -32198);
        assert!(c["message"].as_str().unwrap().contains("分块"));
        // 无截图上下文 tap
        let v = call(&state5, "noc", "mobile_tap", json!({ "x": 10, "y": 10 })).await;
        let c = assert_err(&v, -32195);
        assert!(c["message"].as_str().unwrap().contains("mobile_screenshot"));
        // 建上下文后越界（1080x1920 图）→ -32195（旋转失配同路径）
        let v = call(&state5, "noc", "mobile_screenshot", json!({})).await;
        assert_eq!(v["isError"], json!(false));
        let v = call(&state5, "noc", "mobile_tap", json!({ "x": 1500, "y": 100 })).await;
        assert_err(&v, -32195);
        // 未知键名 → -32197
        let v = call(&state5, "noc", "mobile_key", json!({ "keys": ["f5"] })).await;
        let c = assert_err(&v, -32197);
        assert!(c["message"].as_str().unwrap().contains("支持键表"));

        env.restore();
    }

    /// uiDump 截断：maxChars=1000 → truncated=true
    #[tokio::test]
    async fn ui_dump_truncation() {
        let _g = crate::adb::test_env_guard();
        let env = EnvReset::save();
        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("adb.log");
        setup("ok", &log);
        let (state, _rx) = make_state(tmp.path());
        let v = call(&state, "s", "mobile_uiDump", json!({ "maxChars": 1000 })).await;
        assert_eq!(v["isError"], json!(false), "{v}");
        let c = content_of(&v);
        assert_eq!(c["truncated"], json!(true));
        assert_eq!(c["chars"].as_u64(), Some(1000));
        env.restore();
    }

    /// 闩（D11）：同 serial 第二会话 -32194（retryable）；异 serial 不互斥；
    /// 截图/枚举/dump 不受限
    #[tokio::test]
    async fn latch_semantics() {
        let _g = crate::adb::test_env_guard();
        let env = EnvReset::save();
        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("adb.log");

        setup("ok", &log);
        let (state, _rx) = make_state(tmp.path());
        // 会话 A 建立上下文并 tap（持闩 usb1）
        let v = call(&state, "sA", "mobile_screenshot", json!({})).await;
        assert_eq!(v["isError"], json!(false));
        let v = call(&state, "sA", "mobile_tap", json!({ "x": 100, "y": 100, "screenshotAfter": false })).await;
        assert_eq!(v["isError"], json!(false), "{v}");
        // 会话 B：screenshot 不受限；tap 同 serial → -32194
        let v = call(&state, "sB", "mobile_screenshot", json!({})).await;
        assert_eq!(v["isError"], json!(false), "截图不经闩");
        let v = call(&state, "sB", "mobile_devices", json!({})).await;
        assert_eq!(v["isError"], json!(false), "枚举不经闩");
        let v = call(&state, "sB", "mobile_uiDump", json!({})).await;
        assert_eq!(v["isError"], json!(false), "dump 不经闩");
        let v = call(&state, "sB", "mobile_tap", json!({ "x": 100, "y": 100 })).await;
        let c = assert_err(&v, -32194);
        assert_eq!(c["retryable"], json!(true));
        assert!(c["message"].as_str().unwrap().contains("sA"), "文案含持闩会话：{}", c["message"]);

        // 异 serial 不互斥：sA（仍在 120s 窗口内持 usb1）继续操作 usb1，
        // 同时 sB2 在另一台 tcp 设备上输入成功——两 serial 闩状态独立
        setup("two", &log);
        let v = call(&state, "sA", "mobile_screenshot", json!({ "serial": "usb1" })).await;
        assert_eq!(v["isError"], json!(false));
        let v = call(&state, "sA", "mobile_tap", json!({ "x": 100, "y": 100, "serial": "usb1", "screenshotAfter": false })).await;
        assert_eq!(v["isError"], json!(false), "同会话（sA）续期 usb1 应通过：{v}");
        let v = call(&state, "sB2", "mobile_screenshot", json!({ "serial": "192.168.1.5:5555" })).await;
        assert_eq!(v["isError"], json!(false), "{v}");
        let v = call(&state, "sB2", "mobile_tap", json!({ "x": 100, "y": 100, "serial": "192.168.1.5:5555", "screenshotAfter": false })).await;
        assert_eq!(v["isError"], json!(false), "异 serial 不互斥（sA 持 usb1 期间 sB2 用 tcp）：{v}");
        // 反证：sB2 仍不能碰 usb1（先给 sB2 建 usb1 截图上下文——截图不经闩；
        // ctx 校验在闩之前，校验全过才触闩，故 -32195 不会抢先）
        let v = call(&state, "sB2", "mobile_screenshot", json!({ "serial": "usb1" })).await;
        assert_eq!(v["isError"], json!(false), "{v}");
        let v = call(&state, "sB2", "mobile_tap", json!({ "x": 100, "y": 100, "serial": "usb1", "screenshotAfter": false })).await;
        assert_err(&v, -32194);

        env.restore();
    }
}
