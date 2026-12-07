// fake adb —— 水-usemobile 插件测试专用（设计 §6 ⑧：env 注入假 adb 覆盖命令面全链）
// 行为由 FAKE_ADB_MODE 切换，调用记录落 FAKE_ADB_LOG（追加）供断言；
// 模式：ok（1 台 usb1）/ two（2 台）/ big（1080x2400）/ unauth / offline / empty /
// noscreencap（screencap 输出非 PNG 文本）/ badinput（input 非零退出）/
// dumpidle（dump 报 idle state）/ dumpempty（dump 成功但文件为空）。
// 仅被 cargo test 构建与调用，绝不触碰真机。

use std::collections::HashMap;
use std::io::Write as _;
use std::sync::Mutex;

use image::ImageEncoder as _;

const DUMP_PATH: &str = "/data/local/tmp/usemobile-ui.xml";

/// dump XML（>1000 字符——覆盖 maxChars 截断路径；重复行保证长度）
fn dump_xml() -> String {
    let mut xml = String::from(
        "<?xml version='1.0' encoding='UTF-8' standalone='yes' ?>\n<hierarchy rotation=\"0\">\n\
        <node index=\"0\" text=\"\" resource-id=\"\" class=\"android.widget.Frame\" bounds=\"[0,0][1080,1920]\" clickable=\"false\" />\n\
        <node index=\"1\" text=\"Settings\" resource-id=\"android:id/title\" class=\"android.widget.TextView\" bounds=\"[100,200][300,500]\" clickable=\"true\" />\n",
    );
    for i in 2..60 {
        xml.push_str(&format!(
            "<node index=\"{i}\" text=\"row-{i}\" resource-id=\"com.fake:id/item{i}\" class=\"android.widget.TextView\" bounds=\"[0,{}][1080,{}]\" clickable=\"true\" />\n",
            i * 30,
            i * 30 + 28,
        ));
    }
    xml.push_str("</hierarchy>\n");
    xml
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mode = std::env::var("FAKE_ADB_MODE").unwrap_or_else(|_| "ok".to_string());
    // 调用记录（断言面：-s 前缀、转义后的 text、keyevent 码、dump/rm 等）
    if let Ok(log) = std::env::var("FAKE_ADB_LOG") {
        if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(&log) {
            let _ = writeln!(f, "adb {}", args.join(" "));
        }
    }
    let code = dispatch(&args, &mode);
    std::process::exit(code);
}

fn eq(args: &[String], pat: &[&str]) -> bool {
    args.len() == pat.len() && args.iter().zip(pat).all(|(a, p)| a == p)
}

fn starts(args: &[String], pat: &[&str]) -> bool {
    args.len() >= pat.len() && args.iter().zip(pat).all(|(a, p)| a == p)
}

fn dispatch(args: &[String], mode: &str) -> i32 {
    if starts(args, &["devices"]) {
        print!("{}", devices_output(mode));
        return 0;
    }
    if starts(args, &["-s"]) && args.len() >= 2 {
        let serial = &args[1];
        let rest = &args[2..];
        if eq(rest, &["shell", "wm", "size"]) {
            print!("{}", wm_of(serial));
            return 0;
        }
        if eq(rest, &["exec-out", "screencap", "-p"]) {
            if mode == "noscreencap" {
                print!("error: closed"); // 非 PNG 文本混入 stdout（魔数校验应拦）
                return 0;
            }
            let (w, h) = phys_of(serial);
            let png = png_of(w, h);
            std::io::stdout().write_all(&png).expect("write png");
            return 0;
        }
        if starts(rest, &["shell", "input"]) {
            if mode == "badinput" {
                eprintln!("Error: Invalid arguments");
                return 1;
            }
            return 0;
        }
        if starts(rest, &["shell", "uiautomator", "dump"]) {
            if mode == "dumpidle" {
                println!("ERROR: could not get idle state.");
                return 1;
            }
            // 真机实形：stdout 空、消息在 stderr（"hierchary" 为 Android 侧原文拼写）
            eprintln!("UI hierchary dumped to: {DUMP_PATH}");
            return 0;
        }
        if eq(rest, &["exec-out", "cat", DUMP_PATH]) {
            if mode != "dumpempty" {
                print!("{}", dump_xml());
            }
            return 0;
        }
        if starts(rest, &["shell", "rm"]) {
            return 0;
        }
        return 0;
    }
    0
}

fn device_line(serial: &str) -> String {
    format!("{serial} device product:fakeprod model:FAKE_{serial} device:fake transport_id:1")
}

fn devices_output(mode: &str) -> String {
    let mut out = String::from("List of devices attached\n");
    match mode {
        "two" => {
            out += &device_line("usb1");
            out.push('\n');
            out += &device_line("192.168.1.5:5555");
            out.push('\n');
        }
        "big" => {
            out += &device_line("big1");
            out.push('\n');
        }
        "unauth" => out += "u1 unauthorized\n",
        "offline" => out += "o1 offline\n",
        "empty" => {}
        _ => {
            out += &device_line("usb1");
            out.push('\n');
        }
    }
    out
}

fn wm_of(serial: &str) -> &'static str {
    match serial {
        // usb1 带 Override（测 Override 优先：物理按 1080x1920 而非 Physical 720x1280）
        "usb1" => "Physical size: 720x1280\nOverride size: 1080x1920\n",
        "192.168.1.5:5555" => "Physical size: 1080x2340\n",
        "big1" => "Physical size: 1080x2400\n",
        _ => "Physical size: 1080x1920\n",
    }
}

fn phys_of(serial: &str) -> (u32, u32) {
    match serial {
        "usb1" => (1080, 1920),
        "192.168.1.5:5555" => (1080, 2340),
        "big1" => (1080, 2400),
        _ => (1080, 1920),
    }
}

/// 条纹测试图（16px 周期——压缩快、解码可校验 dims），按尺寸缓存
fn png_of(w: u32, h: u32) -> Vec<u8> {
    static CACHE: Mutex<Option<HashMap<(u32, u32), Vec<u8>>>> = Mutex::new(None);
    let mut g = CACHE.lock().unwrap();
    let cache = g.get_or_insert_with(HashMap::new);
    if let Some(v) = cache.get(&(w, h)) {
        return v.clone();
    }
    let img = image::RgbImage::from_fn(w, h, |x, y| {
        let v = (((x / 16) + (y / 16)) % 256) as u8;
        image::Rgb([v, 255 - v, (v / 2) + 40])
    });
    let mut buf = Vec::new();
    image::codecs::png::PngEncoder::new(&mut buf)
        .write_image(img.as_raw(), w, h, image::ExtendedColorType::Rgb8)
        .expect("png encode");
    cache.insert((w, h), buf.clone());
    buf
}
