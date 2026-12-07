// ── 输出解析纯函数（设计 §3.3：解析纯函数化，单测主体，CI 无需硬件）──
// devices -l 行解析（serial/state/model/product 键值、字段可缺省、tcp serial 形态）、
// wm size 解析（Physical/Override 双行，Override 优先）、PNG 魔数校验（防 error 文本
// 混入 stdout 被当图片）、text 支持子集判定与设备 shell 转义（D6）、serial 解析序
//（D5：显式 > 会话绑定 > 唯一设备）、坐标回映射（D4 单标量）。

// ── devices -l 解析 ──

/// 一台设备的解析结果（model/product 可缺省——unauthorized/offline 台常见）
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeviceLine {
    pub serial: String,
    /// device / unauthorized / offline；白名单外透传原文（recovery/sideload 等）
    pub state: String,
    pub model: Option<String>,
    pub product: Option<String>,
}

/// `adb devices -l` stdout 行解析：
/// - 首行 "List of devices attached" 与空行跳过；
/// - "* daemon ..." / "* server ..." 前缀行跳过（adb server 拉起消息）；
/// - 其余行：第一列 serial、第二列 state、余列 key:value（model:/product:/device:/transport_id:）；
/// - 不足两列的行跳过（不 panic——输出形态随 adb 版本演进）。
pub fn parse_devices_l(output: &str) -> Vec<DeviceLine> {
    let mut out = Vec::new();
    for line in output.lines() {
        let line = line.trim_end();
        if line.trim().is_empty() || line.starts_with("List of devices") || line.starts_with('*') {
            continue;
        }
        let mut toks = line.split_whitespace();
        let (Some(serial), Some(state)) = (toks.next(), toks.next()) else {
            continue;
        };
        let mut model = None;
        let mut product = None;
        for tok in toks {
            // key:value 形态；未知键忽略（device:/transport_id: 等）
            if let Some(v) = tok.strip_prefix("model:") {
                model = Some(v.to_string());
            } else if let Some(v) = tok.strip_prefix("product:") {
                product = Some(v.to_string());
            }
        }
        out.push(DeviceLine {
            serial: serial.to_string(),
            state: state.to_string(),
            model,
            product,
        });
    }
    out
}

// ── wm size 解析 ──

/// `adb shell wm size` stdout 解析 → (宽, 高)；Override 行存在则优先（设计 §3.2）。
/// 无可解析行 → None。
pub fn parse_wm_size(output: &str) -> Option<(u32, u32)> {
    let mut physical = None;
    let mut override_size = None;
    for line in output.lines() {
        let body = line.split(':').nth(1).unwrap_or("").trim();
        let dim = parse_wxh(body);
        if line.starts_with("Override size:") {
            override_size = dim;
        } else if line.starts_with("Physical size:") {
            physical = dim;
        }
    }
    override_size.or(physical)
}

/// "1080x1920" → (1080, 1920)
fn parse_wxh(s: &str) -> Option<(u32, u32)> {
    let (w, h) = s.split_once('x')?;
    let (w, h): (u32, u32) = (w.trim().parse().ok()?, h.trim().parse().ok()?);
    if w == 0 || h == 0 {
        return None;
    }
    Some((w, h))
}

// ── PNG 魔数校验（§3.3 评审 F7：防 error 文本混入 stdout 被当图片）──

pub fn is_png(bytes: &[u8]) -> bool {
    bytes.len() > 8 && bytes.starts_with(b"\x89PNG\r\n\x1a\n")
}

// ── text 支持子集（D6：仅 ASCII 且不含 %；空格→%s；shell 元字符插件侧转义）──

/// 单次输入字符数上限（设备侧 ARG_MAX 约束，超长报错提示分块）
pub const TEXT_MAX_CHARS: usize = 200;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TextError {
    /// 非 ASCII（中文等国际字符——替代：uiDump 定位+点击或用户手动输入）
    NonAscii,
    /// 含 %（%s 被命令自身消费，字面 % 无转义手段）
    Percent,
    /// 超长（实际字符数；分块多次输入）
    TooLong(usize),
    /// 含控制字符（除空格外 ASCII 控制区不可靠）
    ControlChar,
    /// 空文本
    Empty,
}

/// 判定 text 是否在 input text 支持子集内
pub fn validate_text(s: &str) -> Result<(), TextError> {
    if s.is_empty() {
        return Err(TextError::Empty);
    }
    if !s.is_ascii() {
        return Err(TextError::NonAscii);
    }
    if s.contains('%') {
        return Err(TextError::Percent);
    }
    if s.chars().any(|c| c.is_ascii_control()) {
        return Err(TextError::ControlChar);
    }
    let n = s.chars().count();
    if n > TEXT_MAX_CHARS {
        return Err(TextError::TooLong(n));
    }
    Ok(())
}

/// 设备 shell 安全形：空格→%s 后整体单引号包裹（内嵌 ' → '\''）。
/// 经由 adb shell 拼接送设备 /bin/sh 解析，单引号内 $ ` \ " 均为字面量；
/// %s 由 input 命令自身转回空格。validate 通过后调用。
pub fn device_shell_text(s: &str) -> String {
    let replaced = s.replace(' ', "%s");
    let mut out = String::with_capacity(replaced.len() + 2);
    out.push('\'');
    for c in replaced.chars() {
        if c == '\'' {
            out.push_str("'\\''");
        } else {
            out.push(c);
        }
    }
    out.push('\'');
    out
}

// ── serial 解析序（D5：显式 > 会话绑定 > 唯一 connected 设备）──

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SerialError {
    /// -32191：列表空 / 显式或绑定 serial 已失联 / offline 等不可用态
    NotConnected(String),
    /// -32192：unauthorized（手机上确认 USB 调试授权弹窗）
    Unauthorized(String),
    /// -32193：多台 connected 且无绑定（附台数）
    Ambiguous(usize),
}

/// 解析目标设备。绑定态由调用方传入（该会话最近一次截图/动作的 serial）。
/// 选中后再做状态门：device 通过 / unauthorized → -32192 / 其余 → -32191。
pub fn resolve_serial<'a>(
    explicit: Option<&str>,
    binding: Option<&str>,
    devices: &'a [DeviceLine],
) -> Result<&'a DeviceLine, SerialError> {
    if devices.is_empty() {
        return Err(SerialError::NotConnected(
            "设备列表为空——检查 USB 连接/无线调试配对后重试 mobile_devices".into(),
        ));
    }
    if let Some(s) = explicit {
        return match devices.iter().find(|d| d.serial == s) {
            Some(d) => state_gate(d),
            None => Err(SerialError::NotConnected(format!(
                "显式 serial '{s}' 已失联——检查连接后用 mobile_devices 重枚举"
            ))),
        };
    }
    if let Some(b) = binding {
        return match devices.iter().find(|d| d.serial == b) {
            Some(d) => state_gate(d),
            None => Err(SerialError::NotConnected(format!(
                "会话绑定设备 '{b}' 已失联——用 mobile_devices 重枚举后显式传 serial"
            ))),
        };
    }
    // 无显式无绑定：恰一台 connected 自动选中
    let connected: Vec<&DeviceLine> = devices.iter().filter(|d| d.state == "device").collect();
    match connected.len() {
        1 => state_gate(connected[0]),
        0 => {
            if let Some(d) = devices.iter().find(|d| d.state == "unauthorized") {
                return Err(SerialError::Unauthorized(d.serial.clone()));
            }
            Err(SerialError::NotConnected(
                "无可用（connected）设备——检查连接（offline/失联）后重试 mobile_devices".into(),
            ))
        }
        n => Err(SerialError::Ambiguous(n)),
    }
}

fn state_gate(d: &DeviceLine) -> Result<&DeviceLine, SerialError> {
    match d.state.as_str() {
        "device" => Ok(d),
        "unauthorized" => Err(SerialError::Unauthorized(d.serial.clone())),
        other => Err(SerialError::NotConnected(format!(
            "设备 '{}' 状态为 '{other}'（非 connected）——检查连接后重试 mobile_devices",
            d.serial
        ))),
    }
}

// ── 坐标回映射（D4：单标量换算，x,y 定义在缩放后截图像素空间）──

/// 某设备最近一次截图的坐标上下文（会话绑定态；进程重启清空）
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ShotCtx {
    /// 截图输出图像 dims（模型看到的坐标系）
    pub img_w: u32,
    pub img_h: u32,
    /// 物理像素 / 图像像素（单标量回映射依据，随截图元数据透出）
    pub scale: f64,
    /// 设备物理分辨率（wm size；结果 clamp 基准）
    pub phys_w: u32,
    pub phys_h: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoordError {
    /// 坐标超出最近截图 dims（含旋转失配——横竖屏切换后按陈旧坐标乱点）
    OutOfRange,
}

/// 图像像素 → 设备物理像素：phys = img_xy × scale，四舍五入取整，clamp 进物理矩形。
/// 越界（负 / ≥ 图 dims）→ Err（主要拦截旋转失配）。无上下文 -32195 由调用方在
/// 查不到 ShotCtx 时先报（消息不同：先截图 vs 越界）。
pub fn remap_point(x: i64, y: i64, ctx: &ShotCtx) -> Result<(i32, i32), CoordError> {
    if x < 0 || y < 0 || x >= ctx.img_w as i64 || y >= ctx.img_h as i64 {
        return Err(CoordError::OutOfRange);
    }
    let px = (x as f64 * ctx.scale).round() as i32;
    let py = (y as f64 * ctx.scale).round() as i32;
    Ok((
        px.clamp(0, ctx.phys_w as i32 - 1),
        py.clamp(0, ctx.phys_h as i32 - 1),
    ))
}

/// 截图缩放比（物理/图像，元数据透出）：round 到 4 位小数免浮点尾噪
pub fn capture_scale(phys_w: u32, img_w: u32) -> f64 {
    if img_w == 0 {
        return 1.0;
    }
    let v = phys_w as f64 / img_w as f64;
    (v * 10_000.0).round() / 10_000.0
}

/// 截图缩放目标尺寸：最长边 ≤ max_long_side（保比例）；不超则原样返回。
pub fn scaled_size(w: u32, h: u32, max_long_side: u32) -> (u32, u32) {
    if w == 0 || h == 0 {
        return (w.max(1), h.max(1));
    }
    let long = w.max(h);
    if long <= max_long_side {
        return (w, h);
    }
    let s = max_long_side as f64 / long as f64;
    let nw = ((w as f64 * s).round() as u32).max(1);
    let nh = ((h as f64 * s).round() as u32).max(1);
    (nw, nh)
}


// ── mobile_unlock（P2 凭据直传解锁，§15）：getevent 协议发现与锁屏布局解析 ──

/// getevent -pl 中的多点触摸设备（ABS_MT_POSITION_X/Y 所在；单点 stylus/qbt 无 MT 即排除）
#[derive(Debug, Clone, PartialEq)]
pub struct TouchDevice {
    pub path: String,
    pub x_min: i64,
    pub x_max: i64,
    pub y_min: i64,
    pub y_max: i64,
}

/// 解析 `getevent -pl`：逐设备块扫描，取首个声明 ABS_MT_POSITION_X 与 Y 的设备
///（排除仅 ABS_X/Y 的 stylus/指纹键设备——Mi 5 实测三类并存）。
pub fn parse_touch_device(pl: &str) -> Option<TouchDevice> {
    let mut cur: Option<TouchDevice> = None;
    let mut has_x = false;
    let mut has_y = false;
    for line in pl.lines() {
        let t = line.trim();
        if let Some(rest) = t.strip_prefix("add device") {
            // 新设备块：上一块若齐备则收货
            if let (Some(d), true, true) = (&cur, has_x, has_y) {
                return Some(d.clone());
            }
            cur = None; has_x = false; has_y = false;
            let path = rest.split(':').nth(1)?.trim().to_string();
            cur = Some(TouchDevice { path, x_min: 0, x_max: 0, y_min: 0, y_max: 0 });
        } else if let Some(v) = t.strip_prefix("ABS_MT_POSITION_X") {
            let d = cur.as_mut()?;
            (d.x_min, d.x_max) = parse_min_max(v);
            has_x = true;
        } else if let Some(v) = t.strip_prefix("ABS_MT_POSITION_Y") {
            let d = cur.as_mut()?;
            (d.y_min, d.y_max) = parse_min_max(v);
            has_y = true;
        }
    }
    if let (Some(d), true, true) = (&cur, has_x, has_y) {
        return Some(d.clone());
    }
    None
}

fn parse_min_max(rest: &str) -> (i64, i64) {
    // "     : value 0, min 0, max 1079, fuzz ..." —— 数字序列为 value/min/max/...
    let nums: Vec<i64> = rest
        .split(|c: char| !(c.is_ascii_digit() || c == '-'))
        .filter(|s| !s.is_empty())
        .filter_map(|s| s.parse().ok())
        .collect();
    (nums.get(1).copied().unwrap_or(0), nums.get(2).copied().unwrap_or(0))
}

/// bounds="[l,t][r,b]" 解析（含逗号——uiautomator dump 的正则坑见 §10a-4）
pub fn parse_bounds(s: &str) -> Option<(i64, i64, i64, i64)> {
    // "[l,t][r,b]" → 剥首 [ 后按 ] 切两段再各按 , 拆
    let inner = s.trim().trim_start_matches('[');
    let mut parts = inner.split(']');
    let a = parts.next()?;                       // "l,t"
    let b = parts.next()?.trim_start_matches('['); // "r,b"（剥残留 [）
    let (l, t) = a.split_once(',')?;
    let (r, bt) = b.split_once(',')?;
    Some((l.trim().parse().ok()?, t.trim().parse().ok()?, r.trim().parse().ok()?, bt.trim().parse().ok()?))
}

/// 图案锁盘：AOSP 标准类名 LockPatternView（跨 OEM；MIUI 的 resource-id 亦匹配作双保险）
pub fn parse_pattern_bounds(xml: &str) -> Option<(i64, i64, i64, i64)> {
    for seg in xml.split("<node") {
        if seg.contains("LockPatternView") || seg.contains("lockPatternView") {
            let b = attr_value(seg, "bounds")?;
            return parse_bounds(&b);
        }
    }
    None
}

/// 取节点属性值（含引号原样："…"）。uiautomator dump 属性为普通双引号（§10a-4 实证）
fn attr_value(seg: &str, key: &str) -> Option<String> {
    let marker = format!("{key}=\"");
    let v = seg.split(&marker).nth(1)?;
    // bounds 值本身含 "]" 后接下一属性或 "/>"——取到下一个 `" ` 或 `"/>`
    let end = v.find("\" ").or_else(|| v.find("\"/>"))?;
    Some(v[..end].to_string())
}

/// PIN 键盘：收集 text 为单数字 0-9 的节点中心，十键齐备才认可（keyguard PIN 页 dump 实测可得）
pub fn parse_pin_pad(xml: &str) -> Option<Vec<(u8, i64, i64)>> {
    let mut out: Vec<(u8, i64, i64)> = Vec::new();
    for seg in xml.split("<node") {
        let Some(text) = attr_value(seg, "text") else { continue };
        if text.len() != 1 || !text.as_bytes()[0].is_ascii_digit() {
            continue;
        }
        let Some(b) = attr_value(seg, "bounds").and_then(|b| parse_bounds(&b)) else { continue };
        let (l, t, r, bt) = b;
        if r > l && bt > t {
            out.push((text.parse().unwrap(), (l + r) / 2, (t + bt) / 2));
        }
    }
    (out.len() == 10).then_some(out)
}

/// 屏幕像素 → 触摸设备单位（getevent 范围线性映射）
pub fn scale_to_units(px: i64, screen: i64, dev_min: i64, dev_max: i64) -> i64 {
    if screen <= 0 || dev_max <= dev_min {
        return px;
    }
    // 屏幕像素闭区间 [0, screen-1] → 设备闭区间 [dev_min, dev_max]（整除丢 1px 坑）
    dev_min + px * (dev_max - dev_min + 1) / screen
}

#[cfg(test)]
mod tests {
    use super::*;

    // ① devices -l 解析：多设备 / 空列表 / unauthorized / offline / tcp serial / 字段缺省

    #[test]
    fn parse_devices_full_form() {
        // Mi 5 真机实形（设计 §10）
        let out = "List of devices attached\n\
                   49ec52f0\tdevice product:gemini model:MI_5 device:gemini transport_id:1\n";
        let ds = parse_devices_l(out);
        assert_eq!(
            ds,
            vec![DeviceLine {
                serial: "49ec52f0".into(),
                state: "device".into(),
                model: Some("MI_5".into()),
                product: Some("gemini".into()),
            }]
        );
    }

    #[test]
    fn parse_devices_multi_and_tcp() {
        let out = "List of devices attached\n\
                   usb1 device product:p1 model:M1 device:d1 transport_id:1\n\
                   192.168.1.5:5555 device product:p2 model:M2 device:d2 transport_id:2\n\
                   emulator-5554 offline\n";
        let ds = parse_devices_l(out);
        assert_eq!(ds.len(), 3);
        assert_eq!(ds[1].serial, "192.168.1.5:5555"); // tcp（无线调试）形态
        assert_eq!(ds[2].state, "offline");
        assert_eq!(ds[2].model, None); // offline 台字段缺省
        assert_eq!(ds[2].product, None);
    }

    #[test]
    fn parse_devices_unauthorized_and_empty() {
        let ds = parse_devices_l("List of devices attached\nabc123 unauthorized\n");
        assert_eq!(ds.len(), 1);
        assert_eq!(ds[0].state, "unauthorized");
        assert_eq!(ds[0].model, None);
        assert_eq!(ds[0].product, None);
        // 空列表
        assert!(parse_devices_l("List of devices attached\n\n").is_empty());
        // daemon 拉起消息行与残行不炸不进列表
        let ds = parse_devices_l("* daemon not running; starting now at tcp:5037\n* daemon started successfully\nList of devices attached\nusb1 device\njunk\n");
        assert_eq!(ds.len(), 1);
        assert_eq!(ds[0].serial, "usb1");
        // 白名单外状态透传原文
        let ds = parse_devices_l("List of devices attached\ns1 recovery\n");
        assert_eq!(ds[0].state, "recovery");
    }

    // ② wm size：Physical/Override 双行，Override 优先

    #[test]
    fn parse_wm_size_variants() {
        assert_eq!(parse_wm_size("Physical size: 1080x1920\n"), Some((1080, 1920)));
        assert_eq!(
            parse_wm_size("Physical size: 720x1280\nOverride size: 1080x1920\n"),
            Some((1080, 1920)), // Override 优先
        );
        assert_eq!(parse_wm_size("Physical size: 1080x2400\nOverride size: 1080x2340\n"), Some((1080, 2340)));
        // 仅 Override（罕见形态）也可解析
        assert_eq!(parse_wm_size("Override size: 800x600\n"), Some((800, 600)));
        // 无可解析行 / 零尺寸 / 乱输出
        assert_eq!(parse_wm_size(""), None);
        assert_eq!(parse_wm_size("Physical size: 0x0\n"), None);
        assert_eq!(parse_wm_size("error: no devices found\n"), None);
    }

    // ③ PNG 魔数校验：拒非图片输出（error 文本混入 stdout）

    #[test]
    fn png_magic() {
        assert!(is_png(b"\x89PNG\r\n\x1a\n\x00\x00"));
        assert!(!is_png(b"/bin/sh: screencap: not found\n"));
        assert!(!is_png(b""));
        assert!(!is_png(b"\x89PNG")); // 只有魔数前缀、无完整头也拒
        assert!(!is_png(b"error: closed\n\x89PNG\r\n\x1a\n\x00\x00")); // 前缀混入也拒
    }

    // ④ text 支持子集判定与转义

    #[test]
    fn text_validate_legal() {
        assert_eq!(validate_text("hello"), Ok(()));
        assert_eq!(validate_text("hello world 123"), Ok(()));
        assert_eq!(validate_text("don't \"quote\" & $var `bt` \\slash"), Ok(()));
        let max = "a".repeat(TEXT_MAX_CHARS);
        assert_eq!(validate_text(&max), Ok(())); // 恰上限
    }

    #[test]
    fn text_validate_illegal() {
        assert_eq!(validate_text(""), Err(TextError::Empty));
        assert_eq!(validate_text("你好"), Err(TextError::NonAscii));
        assert_eq!(validate_text("café"), Err(TextError::NonAscii));
        assert_eq!(validate_text("100%"), Err(TextError::Percent));
        assert_eq!(validate_text("a %s b"), Err(TextError::Percent));
        assert_eq!(validate_text("a\tb"), Err(TextError::ControlChar));
        assert_eq!(validate_text("a\nb"), Err(TextError::ControlChar));
        assert_eq!(validate_text(&"a".repeat(201)), Err(TextError::TooLong(201)));
    }

    #[test]
    fn text_device_shell_escaping() {
        // 空格→%s（input 命令自身转回空格），整体单引号包裹
        assert_eq!(device_shell_text("hello"), "'hello'");
        assert_eq!(device_shell_text("hello world"), "'hello%sworld'");
        assert_eq!(device_shell_text("a  b"), "'a%s%sb'");
        // 引号/元字符在单引号内为字面量；内嵌单引号 '\'' 转义
        assert_eq!(device_shell_text("don't"), "'don'\\''t'");
        assert_eq!(device_shell_text("$x `y` \"z\" &a |b ;c \\d"), "'$x%s`y`%s\"z\"%s&a%s|b%s;c%s\\d'");
    }

    // ⑥ serial 解析序三态（显式 > 绑定 > 唯一；多台无绑定 -32193）

    fn dev(serial: &str, state: &str) -> DeviceLine {
        DeviceLine { serial: serial.into(), state: state.into(), model: None, product: None }
    }

    #[test]
    fn serial_resolution_order() {
        let list = [dev("usb1", "device"), dev("tcp1:5555", "device")];
        // 显式最优先
        assert_eq!(resolve_serial(Some("tcp1:5555"), Some("usb1"), &list).unwrap().serial, "tcp1:5555");
        // 绑定次之
        assert_eq!(resolve_serial(None, Some("usb1"), &list).unwrap().serial, "usb1");
        // 多台无显式无绑定 → Ambiguous(-32193)
        assert_eq!(resolve_serial(None, None, &list), Err(SerialError::Ambiguous(2)));
        // 恰一台自动选中（含 unauthorized 台不计入 connected 唯一性判定）
        let one = [dev("usb1", "device"), dev("u1", "unauthorized")];
        assert_eq!(resolve_serial(None, None, &one).unwrap().serial, "usb1");
        let only = [dev("usb1", "device")];
        assert_eq!(resolve_serial(None, None, &only).unwrap().serial, "usb1");
    }

    #[test]
    fn serial_resolution_errors() {
        // 空列表
        assert!(matches!(
            resolve_serial(None, None, &[]),
            Err(SerialError::NotConnected(_))
        ));
        // 显式 serial 失联
        assert!(matches!(
            resolve_serial(Some("nope"), None, &[dev("usb1", "device")]),
            Err(SerialError::NotConnected(_))
        ));
        // 绑定失联（不静默落到唯一设备——报错并指路）
        assert!(matches!(
            resolve_serial(None, Some("gone"), &[dev("usb1", "device")]),
            Err(SerialError::NotConnected(_))
        ));
        // unauthorized：显式选中后状态门拦截
        assert_eq!(
            resolve_serial(Some("u1"), None, &[dev("u1", "unauthorized")]),
            Err(SerialError::Unauthorized("u1".into()))
        );
        // 无 connected 且有 unauthorized → Unauthorized（比 NotConnected 更可行动）
        assert!(matches!(
            resolve_serial(None, None, &[dev("u1", "unauthorized")]),
            Err(SerialError::Unauthorized(_))
        ));
        // 全 offline → NotConnected
        assert!(matches!(
            resolve_serial(None, None, &[dev("o1", "offline")]),
            Err(SerialError::NotConnected(_))
        ));
    }

    // ⑦ 坐标回映射与校验（img→phys 单标量换算、越界、边界值恰好命中、旋转失配）

    fn ctx(img_w: u32, img_h: u32, scale: f64, phys_w: u32, phys_h: u32) -> ShotCtx {
        ShotCtx { img_w, img_h, scale, phys_w, phys_h }
    }

    #[test]
    fn remap_identity_scale() {
        // Mi 5 实形：1080x1920 物理不缩放（scale=1）
        let c = ctx(1080, 1920, 1.0, 1080, 1920);
        assert_eq!(remap_point(0, 0, &c).unwrap(), (0, 0));
        assert_eq!(remap_point(1079, 1919, &c).unwrap(), (1079, 1919)); // 边界值恰好命中
        assert_eq!(remap_point(540, 960, &c).unwrap(), (540, 960));
    }

    #[test]
    fn remap_scaled_up() {
        // 1080x2400 物理 → 864x1920 图（scale=1.25）
        let c = ctx(864, 1920, 1.25, 1080, 2400);
        assert_eq!(remap_point(432, 960, &c).unwrap(), (540, 1200)); // 图心 → 物理中心
        assert_eq!(remap_point(100, 100, &c).unwrap(), (125, 125));
        // 边界：图最后一行/列映射不越物理界（clamp 兜底）
        let (px, py) = remap_point(863, 1919, &c).unwrap();
        assert!(px <= 1079 && py <= 2399);
        // 缩放比取整一致性
        assert_eq!(capture_scale(1080, 864), 1.25);
    }

    #[test]
    fn remap_rounding() {
        // 2400x1080 物理横屏 → 1920x864 图（scale=1.25）
        let c = ctx(1920, 864, 1.25, 2400, 1080);
        // 767*1.25=958.75→959；345*1.25=431.25→431（四舍五入取整）
        assert_eq!(remap_point(767, 345, &c).unwrap(), (959, 431));
        assert_eq!(remap_point(768, 344, &c).unwrap(), (960, 430));
    }

    #[test]
    fn remap_out_of_range_and_rotation_mismatch() {
        let c = ctx(864, 1920, 1.25, 1080, 2400);
        assert_eq!(remap_point(-1, 0, &c), Err(CoordError::OutOfRange));
        assert_eq!(remap_point(0, -1, &c), Err(CoordError::OutOfRange));
        assert_eq!(remap_point(864, 0, &c), Err(CoordError::OutOfRange)); // 恰超界
        assert_eq!(remap_point(0, 1920, &c), Err(CoordError::OutOfRange));
        // 旋转失配拦截：竖屏 ctx (864x1920) 上给出横屏坐标 (1500, 800) → 越界
        assert_eq!(remap_point(1500, 800, &c), Err(CoordError::OutOfRange));
    }

    /// scaled_size 矩阵：超限缩、不超原样、竖屏、恰好上限
    #[test]
    fn scaled_size_matrix() {
        assert_eq!(scaled_size(1080, 2400, 1920), (864, 1920)); // 竖屏缩放（主流 1080x2400）
        assert_eq!(scaled_size(1080, 1920, 1920), (1080, 1920)); // 恰好上限不缩（Mi 5）
        assert_eq!(scaled_size(2400, 1080, 1920), (1920, 864)); // 横屏
        assert_eq!(scaled_size(720, 1280, 1920), (720, 1280)); // 小于上限不缩
        assert_eq!(scaled_size(0, 0, 1920), (1, 1));
        assert_eq!(capture_scale(1080, 1080), 1.0);
    }
}
