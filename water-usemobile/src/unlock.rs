// ── P2 mobile_unlock（§15）：凭据直传解锁——会话内给定图案/PIN，即用即弃零持久化 ──
// 链路（全部真机实证，§10a/§15）：wakeup → 上滑调出凭据页（若未在）→ uiDump 定位
//   图案盘/PIN 键（FLAG_SECURE 页截图全黑但 dump 可用）→ sendevent 连续轨迹/点按
//   （input keyevent 无按键保持语义画不了折线图案）→ dumpsys 核实解锁。
// 两阶段防误画（功能可靠性而非安全约束）：
//   发现段（缓存 per-serial）：dump 拿布局 bounds——此段不画（图案盘数秒无触摸即缩回，
//     跨往返画必失焦；且 bounds 未证实就画 = 错误图案计数，MIUI 连错 5 次 30s 锁定）；
//   执行段：bounds 已缓存 → 单条 adb shell 全链（唤醒/上滑/画）零往返，节奏沿 spike 定值。

use std::collections::HashMap;
use std::sync::Mutex;

use serde_json::{json, Value};
use std::sync::Arc;

use crate::adb::{self};
use crate::exec::{finish_after_action, resolve_target, State, Target};
use crate::parse::{self, TouchDevice};

/// sendevent 常量（type B 多点协议；Mi 5 synaptics_dsx 实证）
const EV_SYN: &str = "0";
const EV_KEY: &str = "1";
const EV_ABS: &str = "3";
const ABS_MT_SLOT: &str = "47";
const ABS_MT_TOUCH_MAJOR: &str = "48";
const ABS_MT_POSITION_X: &str = "53";
const ABS_MT_POSITION_Y: &str = "54";
const ABS_MT_TRACKING_ID: &str = "57";
const BTN_TOOL_FINGER: &str = "325";
const BTN_TOUCH: &str = "330";
const SYN_REPORT: &str = "0";

/// per-serial 解锁上下文（发现段产物；进程重启清空）
#[derive(Debug, Clone, Default)]
pub struct UnlockCtx {
    touch: Option<TouchDevice>,
    /// 图案盘 bounds（l,t,r,b 屏幕像素）
    pattern: Option<(i64, i64, i64, i64)>,
    /// PIN 十键中心（数字→屏幕像素）
    pin: Option<Vec<(u8, i64, i64)>>,
}

#[derive(Default)]
pub struct UnlockHub {
    pub ctx: Mutex<HashMap<String, UnlockCtx>>,
}

/// 凭据形（二选一）
pub enum Credential {
    Pattern(String),
    Pin(String),
}

/// 图案序列 → 九宫格中心点列（bounds 三等分；dots 1-9）
pub fn pattern_points(seq: &str, b: (i64, i64, i64, i64)) -> Option<Vec<(i64, i64)>> {
    let (l, t, r, bt) = b;
    if r <= l || bt <= t {
        return None;
    }
    let cw = (r - l) / 3;
    let ch = (bt - t) / 3;
    let mut pts = Vec::with_capacity(seq.len());
    for c in seq.chars() {
        let d = c.to_digit(10)?;
        if !(1..=9).contains(&d) {
            return None;
        }
        let (row, col) = (((d - 1) / 3) as i64, ((d - 1) % 3) as i64);
        pts.push((l + col * cw + cw / 2, t + row * ch + ch / 2));
    }
    (pts.len() >= 4).then_some(pts)
}

/// 屏幕像素 → 设备单位
fn u(px: i64, screen: i64, dmin: i64, dmax: i64) -> i64 {
    parse::scale_to_units(px, screen, dmin, dmax)
}

/// 图案轨迹脚本（sh；E 简写 + 20px 插值 + down…move…up 完整 type B 序列）
pub fn pattern_script(dev: &TouchDevice, pts: &[(i64, i64)], screen_w: i64, screen_h: i64) -> String {
    let mut l = vec![format!("E={}", dev.path)];
    let (x0, y0) = (pts[0].0, pts[0].1);
    let (ux, uy) = (u(x0, screen_w, dev.x_min, dev.x_max), u(y0, screen_h, dev.y_min, dev.y_max));
    l.push(format!("sendevent $E {EV_ABS} {ABS_MT_SLOT} 0"));
    l.push(format!("sendevent $E {EV_ABS} {ABS_MT_TRACKING_ID} 5000"));
    l.push(format!("sendevent $E {EV_ABS} {ABS_MT_POSITION_X} {ux}"));
    l.push(format!("sendevent $E {EV_ABS} {ABS_MT_POSITION_Y} {uy}"));
    l.push(format!("sendevent $E {EV_ABS} {ABS_MT_TOUCH_MAJOR} 40"));
    l.push(format!("sendevent $E {EV_KEY} {BTN_TOOL_FINGER} 1"));
    l.push(format!("sendevent $E {EV_KEY} {BTN_TOUCH} 1"));
    l.push(format!("sendevent $E {EV_SYN} {SYN_REPORT} 0"));
    for w in pts.windows(2) {
        let ((x1, y1), (x2, y2)) = (w[0], w[1]);
        let dist = ((x2 - x1).pow(2) + (y2 - y1).pow(2)) as f64;
        let n = ((dist.sqrt() / 20.0) as usize).max(1);
        for i in 1..=n {
            let x = x1 + (x2 - x1) * i as i64 / n as i64;
            let y = y1 + (y2 - y1) * i as i64 / n as i64;
            l.push(format!("sendevent $E {EV_ABS} {ABS_MT_POSITION_X} {}", u(x, screen_w, dev.x_min, dev.x_max)));
            l.push(format!("sendevent $E {EV_ABS} {ABS_MT_POSITION_Y} {}", u(y, screen_h, dev.y_min, dev.y_max)));
            l.push(format!("sendevent $E {EV_SYN} {SYN_REPORT} 0"));
        }
    }
    l.push(format!("sendevent $E {EV_ABS} {ABS_MT_TRACKING_ID} -1"));
    l.push(format!("sendevent $E {EV_KEY} {BTN_TOOL_FINGER} 0"));
    l.push(format!("sendevent $E {EV_KEY} {BTN_TOUCH} 0"));
    l.push(format!("sendevent $E {EV_SYN} {SYN_REPORT} 0"));
    l.join("\n") + "\n"
}

/// PIN 点按脚本（逐键 down/up + 键间 sleep；尾部 enter 兜底——MIUI 正确长度自动提交）
pub fn pin_script(dev: &TouchDevice, centers: &[(u8, i64, i64)], digits: &str, screen_w: i64, screen_h: i64) -> Option<String> {
    let mut l = vec![format!("E={}", dev.path)];
    for c in digits.chars() {
        let d = c.to_digit(10)? as u8;
        let (_, px, py) = centers.iter().find(|(k, _, _)| *k == d)?;
        let (ux, uy) = (u(*px, screen_w, dev.x_min, dev.x_max), u(*py, screen_h, dev.y_min, dev.y_max));
        l.push(format!("sendevent $E {EV_ABS} {ABS_MT_SLOT} 0"));
        l.push(format!("sendevent $E {EV_ABS} {ABS_MT_TRACKING_ID} 5000"));
        l.push(format!("sendevent $E {EV_ABS} {ABS_MT_POSITION_X} {ux}"));
        l.push(format!("sendevent $E {EV_ABS} {ABS_MT_POSITION_Y} {uy}"));
        l.push(format!("sendevent $E {EV_ABS} {ABS_MT_TOUCH_MAJOR} 40"));
        l.push(format!("sendevent $E {EV_KEY} {BTN_TOOL_FINGER} 1"));
        l.push(format!("sendevent $E {EV_KEY} {BTN_TOUCH} 1"));
        l.push(format!("sendevent $E {EV_SYN} {SYN_REPORT} 0"));
        l.push(format!("sendevent $E {EV_ABS} {ABS_MT_TRACKING_ID} -1"));
        l.push(format!("sendevent $E {EV_KEY} {BTN_TOOL_FINGER} 0"));
        l.push(format!("sendevent $E {EV_KEY} {BTN_TOUCH} 0"));
        l.push(format!("sendevent $E {EV_SYN} {SYN_REPORT} 0"));
        l.push("sleep 0.12".into());
    }
    l.push("sleep 0.15".into());
    l.push("input keyevent 66".into());
    Some(l.join("\n") + "\n")
}

fn keyguard_showing(out: &adb::CmdOut) -> bool {
    out.stdout_str().contains("isStatusBarKeyguard=true")
}

fn unlocked(out: &adb::CmdOut) -> bool {
    out.stdout_str().contains("isStatusBarKeyguard=false")
}

/// 发现段：dump 拿锁屏布局（不画）。返回 (pattern_bounds, pin_pad)
async fn discover_layout(adb_path: &std::path::Path, serial: &str) -> Result<(Option<(i64, i64, i64, i64)>, Option<Vec<(u8, i64, i64)>>), String> {
    // 唤醒 + 上滑调出凭据页（若在时钟页）；已在凭据页时这滑会被图案盘忽略或成无效触——
    // 发现段不画图案，误触不计数（MIUI 图案按下未拖出即取消）
    adb::run(adb_path, &["-s", serial, "shell",
        "input keyevent 224; sleep 0.7; input swipe 540 1400 540 400 300; sleep 0.8; uiautomator dump /data/local/tmp/usemobile-ui.xml"],
        adb::T_DUMP).await.map_err(|e| format!("dump 命令失败：{e}"))?;
    let cat = adb::run(adb_path, &["-s", serial, "exec-out", "cat", "/data/local/tmp/usemobile-ui.xml"], adb::T_CAT)
        .await.map_err(|e| format!("cat dump 失败：{e}"))?;
    let xml = cat.stdout_str();
    Ok((parse::parse_pattern_bounds(&xml), parse::parse_pin_pad(&xml)))
}

/// mobile_unlock 主流程
pub async fn tool_unlock(state: &Arc<State>, session: &str, args: &Value) -> Value {
    let (cred, desc) = match (args["pattern"].as_str(), args["pin"].as_str()) {
        (Some(p), None) => {
            if !p.chars().all(|c| c.is_ascii_digit() && ('1'..='9').contains(&c)) || p.len() < 4 {
                return crate::exec::inject_err("pattern 须为 1-9 数字串（≥4 位九宫格序列）".to_string());
            }
            (Credential::Pattern(p.to_string()), format!("pattern({p})"))
        }
        (None, Some(pin)) => {
            if pin.len() < 4 || pin.len() > 16 || !pin.chars().all(|c| c.is_ascii_digit()) {
                return crate::exec::inject_err("pin 须为 4-16 位数字串".to_string());
            }
            (Credential::Pin(pin.to_string()), "pin(****)".into())
        }
        _ => {
            return crate::exec::inject_err("参数二选一：pattern（九宫格数字序列）或 pin（数字 PIN）".to_string())
        }
    };
    let explicit = args["serial"].as_str().map(String::from);
    let target: Target = match resolve_target(state, session, explicit.as_deref()).await {
        Ok(t) => t,
        Err(v) => return v,
    };
    if let Err(busy) = state.latch.acquire(&target.serial, session, std::time::Instant::now()) {
        return crate::exec::busy_err(&busy.serial, &busy.holder);
    }

    let r = unlock_inner(state, session, &target, &cred).await;
    let ok = matches!(&r, Ok(true));
    let note = match &r {
        Ok(true) => "已解锁".to_string(),
        Ok(false) => "凭据已注入但仍处锁屏（凭据错误或布局不匹配；连续失败会触发系统锁定，建议人工核对后再试）".to_string(),
        Err(e) => e.clone(),
    };
    let mut meta = json!({ "action": "unlock", "ok": ok, "credential": desc, "detail": note, "serial": target.serial });
    if let Err(e) = &r {
        meta["error"] = json!(e);
    }
    // 解锁成功后截图可见；失败时截图多为全黑（FLAG_SECURE）——仍回传统一形态
    let mut args2 = args.clone();
    args2["screenshotAfter"] = json!(true);
    crate::exec::finish_after_action(state, session, "mobile_unlock", &args2, &target, meta).await
}

async fn unlock_inner(state: &Arc<State>, session: &str, target: &Target, cred: &Credential) -> Result<bool, String> {
    let adb_path = &target.adb;
    let serial = &target.serial;
    // 已解锁：直接成功（幂等）
    if let Ok(out) = adb::run(adb_path, &["-s", serial, "shell", "dumpsys window policy"], adb::T_WM_SIZE).await {
        if unlocked(&out) {
            return Ok(true);
        }
    }
    // 屏幕尺寸（轨迹单位换算基准；wm size 失败用 ShotCtx 兜底——都不在用 1080x1920 假设）
    let (sw, sh) = screen_dims(adb_path, serial, state, session).await;

    // 触摸设备发现（缓存）：clone 后立即释锁——std MutexGuard 不可跨 await
    let cached: Option<UnlockCtx> = {
        let ctxs = state.unlock.ctx.lock().unwrap();
        ctxs.get(serial).filter(|c| c.touch.is_some()).cloned()
    };
    if let Some(c) = cached {
        let d = c.touch.as_ref().unwrap();
        if try_execute(adb_path, serial, cred, d, &c.pattern, &c.pin, sw, sh).await? {
            return Ok(true);
        }
    }
    // 触摸设备未缓存：getevent 发现 + 布局发现（一次 dump 两用）
    let ge = adb::run(adb_path, &["-s", serial, "shell", "getevent -pl"], adb::T_WM_SIZE)
        .await.map_err(|e| format!("getevent 失败：{e}"))?;
    let dev = parse::parse_touch_device(&ge.stdout_str())
        .ok_or_else(|| "未找到多点触摸设备（getevent -pl 无 ABS_MT_POSITION 设备）".to_string())?;
    let (pat, pin) = discover_layout(adb_path, serial).await?;
    if pat.is_none() && pin.is_none() {
        return Err("锁屏 dump 未识别到图案盘或 PIN 键盘（可能为密码锁/特殊 OEM 布局，仅支持九宫格与数字 PIN）".into());
    }
    let ok = try_execute(adb_path, serial, cred, &dev, &pat, &pin, sw, sh).await?;
    state.unlock.ctx.lock().unwrap().insert(serial.clone(), UnlockCtx {
        touch: Some(dev), pattern: pat, pin,
    });
    Ok(ok)
}

async fn screen_dims(adb_path: &std::path::Path, serial: &str, state: &Arc<State>, session: &str) -> (i64, i64) {
    if let Ok(out) = adb::run(adb_path, &["-s", serial, "shell", "wm size"], adb::T_WM_SIZE).await {
        if let Some((w, h)) = parse::parse_wm_size(&out.stdout_str()) {
            return (w as i64, h as i64);
        }
    }
    // 会话截图上下文兜底（物理分辨率字段）
    if let Some(ms) = state.sessions.lock().unwrap().get(session) {
        if let Some(s) = &ms.last_serial {
            if let Some(c) = ms.per_serial.get(s) {
                return (c.phys_w as i64, c.phys_h as i64);
            }
        }
    }
    (1080, 1920)
}

/// 执行段：单链（唤醒→上滑→画/点按→核实）。返回是否解锁成功。
async fn try_execute(
    adb_path: &std::path::Path, serial: &str, cred: &Credential,
    dev: &TouchDevice,
    pat: &Option<(i64, i64, i64, i64)>,
    pin: &Option<Vec<(u8, i64, i64)>>,
    sw: i64, sh: i64,
) -> Result<bool, String> {
    let script = match (cred, pat, pin) {
        (Credential::Pattern(seq), Some(b), _) => {
            let pts = pattern_points(seq, *b).ok_or("图案序列无效")?;
            pattern_script(dev, &pts, sw, sh)
        }
        (Credential::Pin(digits), _, Some(p)) => {
            pin_script(dev, p, digits, sw, sh).ok_or("PIN 序列无效")?
        }
        (Credential::Pattern(_), None, _) => return Err("布局缓存缺图案盘 bounds（先跑发现段）".into()),
        (Credential::Pin(_), _, None) => return Err("布局缓存缺 PIN 键位（先跑发现段）".into()),
    };
    // 脚本经 stdin 不可——adb shell 参数传；写本地临时文件 push（设备侧即用即删）
    let local = std::env::temp_dir().join(format!("usemobile-unlock-{}.sh", std::process::id()));
    std::fs::write(&local, script).map_err(|e| format!("临时脚本写入失败：{e}"))?;
    let local_s = local.to_string_lossy().to_string();
    adb::run(adb_path, &["-s", serial, "push", &local_s, "/data/local/tmp/usemobile-unlock.sh"], adb::T_PUSH)
        .await.map_err(|e| format!("push 解锁脚本失败：{e}"))?;
    let _ = std::fs::remove_file(&local);
    // 单链：唤醒→上滑→画（节奏沿 spike 定值：0.7/0.6s；图案盘数秒缩回——零往返）
    let chain = "input keyevent 224; sleep 0.7; input swipe 540 1400 540 400 300; sleep 0.6; \
                 sh /data/local/tmp/usemobile-unlock.sh; rm -f /data/local/tmp/usemobile-unlock.sh; \
                 sleep 0.8; dumpsys window policy";
    let out = adb::run(adb_path, &["-s", serial, "shell", chain], adb::T_DUMP).await
        .map_err(|e| format!("解锁链执行失败：{e}"))?;
    if out.code != 0 {
        return Err(format!("解锁链退出码 {}：{}", out.code, out.stderr_str().trim()));
    }
    Ok(unlocked(&out) && !keyguard_showing(&out))
}

#[cfg(test)]
mod tests {
    use super::*;

    const GETEVENT_FIXTURE: &str = include_str!("../tests_fixtures/getevent_mi5.txt");
    const PATTERN_XML_FIXTURE: &str = include_str!("../tests_fixtures/lock_pattern_mi5.xml");

    fn dev() -> TouchDevice {
        TouchDevice { path: "/dev/input/event2".into(), x_min: 0, x_max: 1079, y_min: 0, y_max: 1919 }
    }

    #[test]
    fn touch_device_discovery_from_real_fixture() {
        let d = parse::parse_touch_device(GETEVENT_FIXTURE).unwrap();
        assert_eq!(d.path, "/dev/input/event2"); // synaptics_dsx（stylus/qbt 无 MT 被排除）
        assert_eq!((d.x_min, d.x_max, d.y_min, d.y_max), (0, 1079, 0, 1919));
    }

    #[test]
    fn pattern_bounds_from_real_fixture() {
        let b = parse::parse_pattern_bounds(PATTERN_XML_FIXTURE).unwrap();
        assert_eq!(b, (105, 852, 975, 1722));
        // 九宫格中心（spike 定值回归：1=(250,997) … 8=(540,1577)）
        let pts = pattern_points("14863", b).unwrap();
        assert_eq!(pts[0], (250, 997));
        assert_eq!(pts[1], (250, 1287));
        assert_eq!(pts[2], (540, 1577));
        assert_eq!(pts[3], (830, 1287));
        assert_eq!(pts[4], (830, 997));
        assert!(pattern_points("123", b).is_none()); // <4 点
        assert!(pattern_points("12a5", b).is_none()); // 非 1-9
    }

    #[test]
    fn pattern_script_shape() {
        let pts = pattern_points("14863", (105, 852, 975, 1722)).unwrap();
        let s = pattern_script(&dev(), &pts, 1080, 1920);
        assert!(s.starts_with("E=/dev/input/event2\n"));
        // down 序：slot→tracking→xy→major→finger→touch→syn
        let head: Vec<&str> = s.lines().take(8).collect();
        assert!(head[1].contains("47 0"));       // MT_SLOT
        assert!(head[2].contains("57 5000"));    // TRACKING_ID
        assert!(head[3].ends_with("250"));       // 首点 x（1:1 直映）
        assert!(head[4].ends_with("997"));
        assert!(s.contains("-1"));               // 抬起
        assert!(s.trim_end().ends_with("sendevent $E 0 0 0"));
    }

    #[test]
    fn pin_pad_parse_and_script() {
        let xml = r#"<node text="1" bounds="[100,900][200,1000]"/><node text="2" bounds="[300,900][400,1000]"/>"#
            .to_string()
            + r#"<node text="3" bounds="[500,900][600,1000]"/><node text="4" bounds="[100,1100][200,1200]"/>"#
            + r#"<node text="5" bounds="[300,1100][400,1200]"/><node text="6" bounds="[500,1100][600,1200]"/>"#
            + r#"<node text="7" bounds="[100,1300][200,1400]"/><node text="8" bounds="[300,1300][400,1400]"/>"#
            + r#"<node text="9" bounds="[500,1300][600,1400]"/><node text="0" bounds="[300,1500][400,1600]"/>"#;
        let pad = parse::parse_pin_pad(&xml).unwrap();
        assert_eq!(pad.len(), 10);
        let s = pin_script(&dev(), &pad, "1357", 1080, 1920).unwrap();
        assert_eq!(s.matches("57 5000").count(), 4); // 四键各一次 down
        assert!(s.contains("input keyevent 66"));     // enter 兜底
    }

    #[test]
    fn keyguard_state_parse() {
        let mk = |s: &str| adb::CmdOut { code: 0, stdout: s.as_bytes().to_vec(), stderr: vec![] };
        assert!(keyguard_showing(&mk("mStatusBar=Window{x} isStatusBarKeyguard=true")));
        assert!(unlocked(&mk("isStatusBarKeyguard=false")));
        assert!(!unlocked(&mk("isStatusBarKeyguard=true")));
    }
}
