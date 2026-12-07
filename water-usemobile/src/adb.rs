// ── adb 封装层（设计 §3.3：D14 解析序 + 命令表与超时 + tokio 子进程）──
// 解析序：env WATER_USEMOBILE_ADB（绝对路径覆盖；指向不存在路径 → 直接不可用，
// 不回落 PATH——防静默掩盖配置错误）> PATH 上的 adb > 常见安装位置探测（仅诊断日志）。
// 全不中 → -32190。命令统一经 tokio 子进程、stdout/stderr 分离捕获、超时击杀。
// adb server 生命周期：不主动 kill-server（5037 单例 server 与用户自有 adb 共享）。
// 子进程 cwd：全部 adb 调用经 command() 构造——中性 cwd（系统临时目录）+ 程序路径绝对化，
// 否则 server 继承安装目录并在 IDE 退出后长期占着它（见 neutral_cwd）。

use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::process::Command;

// ── 命令表超时（设计 §3.3）──

pub const T_DEVICES: Duration = Duration::from_secs(10);
pub const T_SCREENCAP: Duration = Duration::from_secs(15);
pub const T_INPUT: Duration = Duration::from_secs(10);
pub const T_WM_SIZE: Duration = Duration::from_secs(10);
pub const T_DUMP: Duration = Duration::from_secs(30);
pub const T_CAT: Duration = Duration::from_secs(15);
pub const T_RM: Duration = Duration::from_secs(10);
pub const T_PUSH: Duration = Duration::from_secs(20);
pub const T_FORWARD: Duration = Duration::from_secs(10);

// ── adb 二进制解析（D14）──

/// 每次调用现解析（env 读取 + 少量 stat；可测面：不缓存启动期快照）。
/// env WATER_USEMOBILE_ADB 存在但文件不存在 → None（-32190，不回落）。
pub fn resolve_adb() -> Option<PathBuf> {
    if let Some(v) = std::env::var_os("WATER_USEMOBILE_ADB") {
        let p = PathBuf::from(&v);
        if p.is_file() {
            return Some(p);
        }
        tracing::warn!(
            "[usemobile] WATER_USEMOBILE_ADB 指向不存在的路径: {} —— 视为 adb 不可用（不回落 PATH，防掩盖配置错误）",
            p.display()
        );
        return None;
    }
    if let Some(p) = std::env::var_os("PATH").and_then(|path| scan_path(&path.to_string_lossy())) {
        return Some(p);
    }
    for loc in common_locations() {
        if loc.is_file() {
            tracing::info!("[usemobile] 常见安装位置命中 adb: {}", loc.display());
            return Some(loc);
        }
    }
    tracing::info!("[usemobile] PATH 与常见位置均未命中 adb（探测仅诊断日志）");
    None
}

/// PATH 扫描（纯函数 + 文件存在性）：逐目录找 adb.exe（Windows）/ adb（其余）。
/// 目录分隔符 Windows ';' 其余 ':'。
pub fn scan_path(path_var: &str) -> Option<PathBuf> {
    let sep = if cfg!(windows) { ';' } else { ':' };
    let name = if cfg!(windows) { "adb.exe" } else { "adb" };
    for dir in path_var.split(sep) {
        if dir.is_empty() {
            continue;
        }
        let cand = Path::new(dir).join(name);
        if cand.is_file() {
            return Some(cand);
        }
    }
    None
}

/// 常见安装位置探测清单（命中仅作诊断日志；env 扩展在调用侧展开）
pub fn common_locations() -> Vec<PathBuf> {
    let mut out = Vec::new();
    if cfg!(windows) {
        // LOCALAPPDATA（Android Studio 默认 SDK 位）与 ANDROID_HOME/ANDROID_SDK_ROOT
        for base in [
            std::env::var_os("LOCALAPPDATA").map(|v| PathBuf::from(v).join("Android").join("Sdk")),
            std::env::var_os("ANDROID_HOME").map(PathBuf::from),
            std::env::var_os("ANDROID_SDK_ROOT").map(PathBuf::from),
        ]
        .into_iter()
        .flatten()
        {
            out.push(base.join("platform-tools").join("adb.exe"));
        }
    } else {
        if let Some(home) = std::env::var_os("HOME") {
            out.push(PathBuf::from(home).join("Android").join("Sdk").join("platform-tools").join("adb"));
        }
        out.push(PathBuf::from("/usr/lib/android-sdk/platform-tools/adb"));
        out.push(PathBuf::from("/opt/homebrew/bin/adb"));
    }
    out
}

// ── 命令执行 ──

#[derive(Debug)]
pub struct CmdOut {
    pub code: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

impl CmdOut {
    pub fn stdout_str(&self) -> String {
        String::from_utf8_lossy(&self.stdout).into_owned()
    }
    pub fn stderr_str(&self) -> String {
        String::from_utf8_lossy(&self.stderr).into_owned()
    }
}

/// adb 层失败（exec.rs 映射 -32190/-32196/-32197 视命令语境）。
/// 注：非零退出码不是 AdbError——run 返回 Ok(CmdOut)，由调用方按命令语境处置。
#[derive(Debug)]
pub enum AdbError {
    /// 进程拉起失败（二进制不可执行 / 权限）→ -32190
    Spawn(String),
    /// 超时（附秒数；超时即击杀——uiautomator dump 慢操作可能挂起）
    Timeout(u64),
}

impl std::fmt::Display for AdbError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AdbError::Spawn(m) => write!(f, "{m}"),
            AdbError::Timeout(s) => write!(f, "超时 {s}s"),
        }
    }
}

// ── 子进程 cwd ──

/// adb 子进程的中性 cwd（None = 系统临时目录不可用，维持继承插件 cwd）。
///
/// 为什么不能让它继承：adb 客户端发现 5037 上没有 server 时会自动把 server 拉起来，
/// 而 server 继承客户端的 cwd。这个 server 是与用户自有 adb 共享的单例、不随 IDE 退出
///（见模块头），存活可达数天——cwd 若是安装目录，IDE 退出后它仍占着：Windows 上被
/// 占用的目录及其全部上级都无法改名/删除（目录内文件不受影响），升级/迁移安装目录
/// 时被拒且看不出是谁占的（2026-11-25 桌面端部署实录）。Unix 没有这把锁，但 cwd 落在
/// 挂载点上同样会挡 umount，故各平台统一走系统临时目录。
///
/// 取 std::env::temp_dir()（Windows：%TEMP%；Unix：$TMPDIR 或 /tmp）：其上级链（用户
/// 目录 / 根）常规下不会被改名；清理临时文件只动目录内文件，不受 cwd 占用影响。
/// adb 自身的落盘（密钥、adb.log）按环境变量/用户目录定位，不写 cwd。
fn neutral_cwd() -> Option<PathBuf> {
    let dir = std::env::temp_dir();
    dir.is_dir().then_some(dir)
}

/// 相对路径按插件进程自身的 cwd 补全成绝对路径（已是绝对则原样返回）。
///
/// adb 子进程的 cwd 会被改到中性目录（见 command），凡要交给它的本地路径都必须先定成
/// 绝对：程序名（Rust 文档明示「相对程序名 + current_dir」的解析口径平台相关且不稳定）
/// 与 push 的源文件。基准取插件 cwd——与 resolve_adb()/locate_jar() 判 is_file() 一致。
pub(crate) fn absolute_from_cwd(p: &Path) -> PathBuf {
    if p.is_absolute() {
        return p.to_path_buf();
    }
    std::env::current_dir()
        .map(|cwd| cwd.join(p))
        .unwrap_or_else(|_| p.to_path_buf())
}

/// Windows 隐藏控制台闪窗（无 UI 环境；CREATE_NO_WINDOW——tokio Command 原生方法）
#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

/// adb 命令统一构造：程序路径绝对化 + 中性 cwd + Windows 隐藏控制台。
/// 全部 adb 调用（run() 与 scrcpy 常驻 shell）都必须经此——漏一条就等于把安装目录
/// 交给 server 继承。
pub(crate) fn command(adb: &Path) -> Command {
    let mut cmd = Command::new(absolute_from_cwd(adb));
    if let Some(dir) = neutral_cwd() {
        cmd.current_dir(dir);
    }
    #[cfg(windows)]
    cmd.creation_flags(CREATE_NO_WINDOW);
    cmd
}

/// 执行一条 adb 命令（args 不含 adb 程序名）。超时击杀子进程后返回 Err(Timeout)。
pub async fn run(adb: &Path, args: &[&str], timeout: Duration) -> Result<CmdOut, AdbError> {
    let mut cmd = command(adb);
    cmd.args(args);
    let child = cmd
        .kill_on_drop(true)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .map_err(|e| AdbError::Spawn(format!("adb 进程拉起失败: {e}")))?;
    let secs = timeout.as_secs();
    match tokio::time::timeout(timeout, child.wait_with_output()).await {
        Err(_) => Err(AdbError::Timeout(secs)), // kill_on_drop 交由 drop 击杀
        Ok(Err(e)) => Err(AdbError::Spawn(format!("adb 等待失败: {e}"))),
        Ok(Ok(out)) => {
            let code = out.status.code().unwrap_or(-1);
            Ok(CmdOut {
                code,
                stdout: out.stdout,
                stderr: out.stderr,
            })
        }
    }
}

/// env 是进程全局——所有触碰 env 的测试（本模块 + exec.rs 集成测试）共用此锁串行
#[cfg(test)]
pub(crate) static TEST_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// 毒化容忍取锁（单测失败持锁 panic 不级联掩盖后续真实结果）
#[cfg(test)]
pub(crate) fn test_env_guard() -> std::sync::MutexGuard<'static, ()> {
    TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// PATH 扫描：目录内 adb 可执行命中；分隔符与平台名（Windows adb.exe）
    #[test]
    fn scan_path_finds_adb() {
        let tmp = tempfile::tempdir().unwrap();
        let name = if cfg!(windows) { "adb.exe" } else { "adb" };
        std::fs::write(tmp.path().join(name), b"#!/bin/sh\n").unwrap();
        let sep = if cfg!(windows) { ";" } else { ":" };
        let path_var = format!("{}{}{}", tmp.path().to_string_lossy(), sep, "/nonexistent");
        let found = scan_path(&path_var).unwrap();
        assert_eq!(found, tmp.path().join(name));
        // 多目录取首个命中
        let path_var2 = format!("/nonexistent{sep}{}", tmp.path().to_string_lossy());
        assert!(scan_path(&path_var2).is_some());
        // 无命中
        assert!(scan_path("/nonexistent1:/nonexistent2").is_none());
        assert!(scan_path("").is_none());
    }

    /// resolve_adb：WATER_USEMOBILE_ADB 指向存在文件 → 直接命中（优先级最高）。
    #[test]
    fn resolve_env_override() {
        let _g = test_env_guard();
        let tmp = tempfile::tempdir().unwrap();
        let fake = tmp.path().join("fake-adb");
        std::fs::write(&fake, b"x").unwrap();
        let key = "WATER_USEMOBILE_ADB";
        let old = std::env::var_os(key);
        std::env::set_var(key, &fake);
        let got = resolve_adb();
        match old {
            Some(v) => std::env::set_var(key, v),
            None => std::env::remove_var(key),
        }
        assert_eq!(got, Some(fake));
    }

    /// resolve_adb：env 指向不存在路径 → None（不回落 PATH）——§6 环境门 -32190 路径
    #[test]
    fn resolve_env_nonexistent_is_none() {
        let _g = test_env_guard();
        let key = "WATER_USEMOBILE_ADB";
        let old = std::env::var_os(key);
        std::env::set_var(key, "/definitely/not/here/adb");
        let got = resolve_adb();
        match old {
            Some(v) => std::env::set_var(key, v),
            None => std::env::remove_var(key),
        }
        assert!(got.is_none(), "env 指向不存在路径必须直接不可用（不静默回落）");
    }

    /// run：真实子进程执行——参数透传 + stdout 捕获 + 非零退出码透传
    ///（Windows 走 .bat 交 CreateProcess→cmd；Unix 走 chmod 755 的 sh 脚本）
    #[tokio::test]
    async fn run_captures_stdout_and_exit_code() {
        let tmp = tempfile::tempdir().unwrap(); // 须活到 run() 之后（块作用域陷阱）
        let script = if cfg!(windows) {
            let p = tmp.path().join("fake.bat");
            std::fs::write(&p, "@echo hello-from-fake\r\n@exit /b 3\r\n").unwrap();
            p.to_string_lossy().into_owned()
        } else {
            let p = tmp.path().join("fake.sh");
            std::fs::write(&p, "#!/bin/sh\necho hello-from-fake\nexit 3\n").unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mut perm = std::fs::metadata(&p).unwrap().permissions();
                perm.set_mode(0o755);
                std::fs::set_permissions(&p, perm).unwrap();
            }
            p.to_string_lossy().into_owned()
        };
        let out = run(Path::new(&script), &[], T_INPUT).await.unwrap();
        assert_eq!(out.code, 3);
        assert_eq!(out.stdout_str().trim(), "hello-from-fake");
    }

    /// 子进程 cwd = 系统临时目录，不再继承插件自身 cwd——否则 adb 自动拉起的 server
    /// 会把安装目录当 cwd 长期占着（IDE 退出后仍在）
    #[tokio::test]
    async fn child_runs_in_neutral_cwd() {
        let expected = neutral_cwd().expect("测试环境须有系统临时目录");
        let script = if cfg!(windows) {
            let p = tmp_script("usemobile-cwd-probe", "bat", "@cd\r\n@exit /b 0\r\n");
            p.to_string_lossy().into_owned()
        } else {
            let p = tmp_script("usemobile-cwd-probe", "sh", "#!/bin/sh\npwd\n");
            make_executable(&p);
            p.to_string_lossy().into_owned()
        };
        let out = run(Path::new(&script), &[], T_INPUT).await.unwrap();
        let _ = std::fs::remove_file(&script);
        assert_eq!(out.code, 0, "stderr: {}", out.stderr_str());
        let got = std::fs::canonicalize(out.stdout_str().trim()).unwrap();
        let want = std::fs::canonicalize(&expected).unwrap();
        assert_eq!(got, want);
    }

    /// 相对程序名按插件进程 cwd 补全成绝对：子进程 cwd 已改走，相对名的解析口径
    /// 平台相关且不稳定（Rust 文档明示），不能留给平台去猜
    #[test]
    fn absolute_from_cwd_joins_relative_and_keeps_absolute() {
        let cwd = std::env::current_dir().unwrap();
        assert_eq!(absolute_from_cwd(Path::new("scrcpy/x.jar")), cwd.join("scrcpy").join("x.jar"));
        let abs = cwd.join("adb.exe");
        assert_eq!(absolute_from_cwd(&abs), abs);
    }
}

/// 测试辅助：在系统临时目录写一个脚本（调用方负责清理）
#[cfg(test)]
fn tmp_script(stem: &str, ext: &str, body: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("{stem}-{}.{ext}", std::process::id()));
    std::fs::write(&p, body).unwrap();
    p
}

/// 测试辅助：Unix 下给脚本加执行位（其余平台空实现——测试用 cfg! 运行期分支，两支都要编译）
#[cfg(test)]
#[cfg(unix)]
fn make_executable(p: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let mut perm = std::fs::metadata(p).unwrap().permissions();
    perm.set_mode(0o755);
    std::fs::set_permissions(p, perm).unwrap();
}

#[cfg(test)]
#[cfg(not(unix))]
fn make_executable(_p: &Path) {}
