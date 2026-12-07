// ── P2 中文输入：scrcpy server 剪贴板路（设计 §13，spike 2026-10-26 真机实证）──
// 路线：push scrcpy-server(1.17, Apache-2.0) → app_process 前台监听（免 root 免装 APK）
//   → adb forward → 视频 socket（读 1 字节配对）+ 控制 socket
//   → SET_CLIPBOARD(type=8, paste=1) → server 代按 PASTE（Android ≥ 7）。
// 完全不经输入法——绕开 IME 兼容性（百度输入法吞空格/撇号污染，§10a 实测）。
// 生命周期：控制 socket 关闭 server 自退出（scrcpy 设计行为）——插件侧 idle 回收
//   主动断开即触发；kill 兜底防 adb 客户端悬挂。

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::adb;

pub const SCRCPY_VERSION: &str = "1.17";
/// 27183 是 scrcpy 本尊端口，错开避撞
pub const SCRCPY_PORT: u16 = 47183;
const DEVICE_JAR: &str = "/data/local/tmp/usemobile-scrcpy-server";
const IDLE: Duration = Duration::from_secs(60);
/// 1.17 期望 15 个位置参数（Server.createOptions）：
/// version log_level max_size bit_rate max_fps locked_orientation tunnel_forward crop
/// send_frame_meta control display_id show_touches stay_awake codec_options encoder_name
const SERVER_ARGS: &[&str] = &[
    SCRCPY_VERSION, "info", "512", "8000000", "30", "-1", "true", "-", "false", "true",
    "0", "false", "false", "-", "-",
];

/// SET_CLIPBOARD 报文：type=8 + paste 标志 + len(4, 大端) + utf8（1.17 ControlMessageReader）
pub fn encode_set_clipboard(text: &str, paste: bool) -> Vec<u8> {
    let payload = text.as_bytes();
    let mut buf = Vec::with_capacity(6 + payload.len());
    buf.push(8);
    buf.push(u8::from(paste));
    buf.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    buf.extend_from_slice(payload);
    buf
}

/// server jar 定位：env 覆盖 > cwd 相对 `scrcpy/scrcpy-server-v1.17`。
/// 返回绝对路径——adb 子进程的 cwd 是中性目录（adb::command），相对路径交给它会解析到别处；
/// 补全基准取插件自身 cwd，与上面 is_file() 的判定基准一致。
pub fn locate_jar() -> Option<PathBuf> {
    [
        std::env::var("WATER_USEMOBILE_SCRCPY_SERVER").ok().map(PathBuf::from),
        Some(PathBuf::from("scrcpy").join(format!("scrcpy-server-v{SCRCPY_VERSION}"))),
    ]
    .into_iter()
    .flatten()
    .find(|p| p.is_file())
    .map(|p| adb::absolute_from_cwd(&p))
}

struct LiveConn {
    /// adb shell app_process 持有进程（kill_on_drop；正常路径 server 自退它也退）
    child: tokio::process::Child,
    /// 视频 socket 持有（1.17 无 video=false；小帧率不读无碍，Drop 即回收）
    _video: TcpStream,
    control: TcpStream,
    last_used: Instant,
}

#[derive(Default)]
pub struct ScrcpyHub {
    conns: tokio::sync::Mutex<HashMap<String, LiveConn>>,
}

impl ScrcpyHub {
    /// 剪贴板输入（懒启动 server；连接失活自动重建）
    pub async fn send_text(&self, adb_path: &Path, serial: &str, text: &str) -> Result<(), String> {
        self.sweep().await;
        // 复用活连接；写失败（server 已退/连接僵死）→ 丢弃重建
        {
            let mut conns = self.conns.lock().await;
            if let Some(conn) = conns.get_mut(serial) {
                let msg = encode_set_clipboard(text, true);
                match tokio::time::timeout(Duration::from_secs(5), conn.control.write_all(&msg)).await {
                    Ok(Ok(())) => {
                        conn.last_used = Instant::now();
                        return Ok(());
                    }
                    _ => {
                        if let Some(mut dead) = conns.remove(serial) {
                            let _ = dead.child.kill().await;
                        }
                    }
                }
            }
        }
        self.start_and_send(adb_path, serial, text).await
    }

    async fn start_and_send(&self, adb_path: &Path, serial: &str, text: &str) -> Result<(), String> {
        let jar = locate_jar()
            .ok_or_else(|| "scrcpy-server jar 未找到（scrcpy/scrcpy-server-v1.17；可设 WATER_USEMOBILE_SCRCPY_SERVER 指定绝对路径）".to_string())?;
        // 0) 清我们自己的残留实例：scrcpy server 完成一对连接即关监听（DesktopConnection
        //    finally close），僵实例会挡新 bind 且旧转发连上即 EOF。按独一 CLASSPATH 路径
        //    匹配——绝不波及用户自己的 scrcpy（localabstract 同名但 cmdline 无此路径）。
        let _ = adb::run(adb_path, &["-s", serial, "shell", "pkill -f usemobile-scrcpy-server"], adb::T_INPUT).await;
        // 0.5) 唤醒屏幕：server 的视频编码器在灭屏下初始化失败自杀（spike 实测
        //      CodecException → 监听不再出现）。KEYCODE_WAKEUP 对已亮屏无副作用。
        let _ = adb::run(adb_path, &["-s", serial, "shell", "input keyevent 224"], adb::T_INPUT).await;
        // 1) push（幂等；设备端旧文件被覆盖即可，不校验哈希——版本随插件升级原子替换）
        let src = jar.to_string_lossy().to_string();
        adb::run(adb_path, &["-s", serial, "push", &src, DEVICE_JAR], adb::T_PUSH)
            .await
            .map_err(|e| format!("push scrcpy-server 失败：{e}"))?;
        // 2) forward 固定端口（冲突=已有会话占用，重建路径已先 kill，罕见）
        let port = SCRCPY_PORT.to_string();
        adb::run(adb_path, &["-s", serial, "forward", &format!("tcp:{port}"), "localabstract:scrcpy"], adb::T_FORWARD)
            .await
            .map_err(|e| format!("adb forward 失败：{e}"))?;
        // 3) 起 server（adb shell 常驻子进程；server 监听 localabstract 等两连）
        //    经 adb::command 构造：这条同样是 adb 客户端，也可能拉起 server，cwd 须与其余调用一致
        let classpath = format!("CLASSPATH={DEVICE_JAR}");
        let mut child = adb::command(adb_path)
            .args(["-s", serial, "shell", &classpath, "app_process", "/",
                   "com.genymobile.scrcpy.Server"])
            .args(SERVER_ARGS)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| format!("启动 scrcpy server 失败：{e}"))?;
        // 4) 双 socket：先视频（服务端接受后写 1 字节 0——读它即确认配对）后控制。
        //    坑：adb forward 的本地连接先于设备监听建立时立即 EOF——连接成功≠监听就绪，
        //    配对字节必须纳入重试循环（connect→读 1.2s→EOF/超时→关连接重来）。
        let addr = format!("127.0.0.1:{port}");
        let mut video = match connect_paired(&addr, 10).await {
            Ok(v) => v,
            Err(e) => {
                let _ = child.kill().await;
                return Err(format!("视频 socket 配对失败（{e}）——server 未按预期启动"));
            }
        };
        let _ = &mut video;
        let control = match connect_retry(&addr, 5).await {
            Ok(c) => c,
            Err(e) => {
                let _ = child.kill().await;
                return Err(e);
            }
        };
        let mut control = control;
        let msg = encode_set_clipboard(text, true);
        tokio::time::timeout(Duration::from_secs(5), control.write_all(&msg))
            .await
            .map_err(|_| "控制 socket 写超时".to_string())?
            .map_err(|e| format!("控制 socket 写失败：{e}"))?;
        self.conns.lock().await.insert(
            serial.to_string(),
            LiveConn { child, _video: video, control, last_used: Instant::now() },
        );
        Ok(())
    }

    /// idle 回收：超时连接 Drop（socket 关 → server 自退；child kill_on_drop 兜底）
    pub async fn sweep(&self) {
        self.conns.lock().await.retain(|_, c| c.last_used.elapsed() < IDLE);
    }

    /// 全量清理（插件 shutdown）
    pub async fn shutdown(&self) {
        let drained: Vec<LiveConn> = self.conns.lock().await.drain().map(|(_, v)| v).collect();
        for mut c in drained {
            let _ = c.child.kill().await;
        }
    }
}

/// 视频连接 + 配对字节（server 接受后写 0）：本地连接成功但设备未监听 → EOF，
/// 必须带字节验证整体重试
async fn connect_paired(addr: &str, tries: u8) -> Result<TcpStream, String> {
    let mut last = String::new();
    for _ in 0..tries {
        if let Ok(mut s) = tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(addr)).await {
            if let Ok(stream) = s {
                let mut st = stream;
                match tokio::time::timeout(Duration::from_millis(1200), st.read_u8()).await {
                    Ok(Ok(0)) => return Ok(st),
                    Ok(Ok(_)) => { last = "配对字节非 0".into(); }
                    Ok(Err(e)) => { last = format!("读失败 {e}"); }
                    Err(_) => { last = "字节未达".into(); }
                }
            } else {
                last = "连接失败".into();
            }
        } else {
            last = "连接超时".into();
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    Err(last)
}

async fn connect_retry(addr: &str, tries: u8) -> Result<TcpStream, String> {
    let mut last = String::new();
    for _ in 0..tries {
        match tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(addr)).await {
            Ok(Ok(s)) => return Ok(s),
            Ok(Err(e)) => last = e.to_string(),
            Err(_) => last = "连接超时".into(),
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    Err(format!("连接 {addr} 失败（{last}）——scrcpy server 未监听"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_matches_1_17_wire_format() {
        // type=8, paste=1, len 大端, utf8
        let b = encode_set_clipboard("你好a", true);
        assert_eq!(&b[..2], &[8, 1]);
        assert_eq!(&b[2..6], &7u32.to_be_bytes());
        assert_eq!(&b[6..], "你好a".as_bytes());
        let b2 = encode_set_clipboard("x", false);
        assert_eq!(b2, vec![8, 0, 0, 0, 0, 1, b'x']);
    }

    #[tokio::test]
    async fn clipboard_msg_roundtrip_over_duplex() {
        // 报文经一次真实 socket IO 往返（完整 server 链路由真机冒烟覆盖，设计 §13）
        let (mut client, mut server) = tokio::io::duplex(64);
        client.write_all(&encode_set_clipboard("中文%100", true)).await.unwrap();
        let mut buf = [0u8; 32];
        let n = server.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], &encode_set_clipboard("中文%100", true)[..]);
    }
}
