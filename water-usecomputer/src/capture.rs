// ── 屏幕采集（设计 §3.3 D16：DXGI Desktop Duplication 主路 + GDI 兜底）──
// cfg(windows)：IDXGIFactory1→EnumAdapters→EnumOutputs，output.GetDesc().DesktopCoordinates
//   得 origin；每 display 一个 duplication 实例懒建缓存；AcquireNextFrame 拷帧
//   BGRA→RGB8（staging texture Map），超时重试一次，两轮超时用缓存帧（屏幕未变时
//   缓存帧=当前帧），仍无帧 → GDI 兜底（GetDC(NULL)+BitBlt 到 DIB，按 display rect）。
// cfg(target_os="linux")：x11rb（X11 协议纯 Rust 直连，无 libX11 链接）——RandR CRTCs
//   枚举显示器（origin/尺寸/primary），root window ZPixmap get_image 按 crtc 区域取帧
//   （BGR→RGB）；无 DISPLAY/XAUTHORITY → NoInteractiveDisplay 附可行动提示（服务进程
//   须经交互会话环境运行）。Wayland 不支持（uinput 留 P2）。
// 其他平台（mac 等）：返回 UnsupportedPlatform（-32187）——crate 全平台可编译。
// 采集与编码均在调用方 spawn_blocking 中执行（帧拷贝/缩放/编码为重 IO）。

use image::{codecs::jpeg::JpegEncoder, RgbImage};

use crate::coords::{capture_scale, scaled_size, DisplayRect};
use crate::overlay;

/// 截图最长边上限（§9 接地参数沉淀：per-display + 缩放）
pub const MAX_LONG_SIDE: u32 = 1920;
/// JPEG 质量
pub const JPEG_QUALITY: u8 = 85;

/// 显示器描述（computer_displays 输出 / 几何比对基准）
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DisplayInfo {
    pub index: usize,
    pub origin_x: i32,
    pub origin_y: i32,
    pub width: u32,
    pub height: u32,
    /// DPI 缩放（1.0 / 1.25 / 1.5 ...）
    pub scale: f64,
    pub primary: bool,
}

impl DisplayInfo {
    pub fn rect(&self) -> DisplayRect {
        DisplayRect {
            origin_x: self.origin_x,
            origin_y: self.origin_y,
            width: self.width,
            height: self.height,
        }
    }
}

/// 采集错误（exec.rs 映射错误码）
#[derive(Debug)]
pub enum CaptureError {
    /// 采集初始化失败/无交互桌面（枚举不到显示器 / 工厂创建失败）→ -32180
    NoInteractiveDisplay(String),
    /// 采集失败（DXGI/GDI 均失败）→ -32184
    CaptureFailed(String),
    /// 非 Windows 平台 → -32187（仅 cfg(not(windows)) 桩构造——Linux 编译门控面）
    #[allow(dead_code)]
    UnsupportedPlatform,
}

impl From<std::io::Error> for CaptureError {
    fn from(e: std::io::Error) -> Self {
        CaptureError::CaptureFailed(format!("缓存写盘失败: {e}"))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShotFormat {
    Jpeg,
    Png,
}

impl ShotFormat {
    pub fn parse(v: Option<&str>) -> Option<Self> {
        match v {
            None | Some("jpeg") => Some(ShotFormat::Jpeg),
            Some("png") => Some(ShotFormat::Png),
            Some(_) => None,
        }
    }
    pub fn ext(self) -> &'static str {
        match self {
            ShotFormat::Jpeg => "jpg",
            ShotFormat::Png => "png",
        }
    }
    pub fn media_type(self) -> &'static str {
        match self {
            ShotFormat::Jpeg => "image/jpeg",
            ShotFormat::Png => "image/png",
        }
    }
}

/// 采集产物（原图物理分辨率 + 编码结果）
pub struct ShotBytes {
    pub bytes: Vec<u8>,
    pub format: ShotFormat,
    /// 编码图宽高（≤1920 缩放后；坐标契约的图像空间）
    pub width: u32,
    pub height: u32,
    /// 物理像素 / 图像像素（坐标换算基准，随 content 元数据透出）
    pub scale: f64,
}

/// 编码管线（跨平台纯函数）：物理帧 → 最长边 ≤1920 缩放 → 坐标参照叠加 → 编码。
/// overlay=true 时叠加网格（dims 不变——overlay 铁律）。
pub fn encode_shot(
    frame: RgbImage,
    format: ShotFormat,
    with_overlay: bool,
) -> Result<ShotBytes, CaptureError> {
    let (pw, ph) = frame.dimensions();
    if pw == 0 || ph == 0 {
        return Err(CaptureError::CaptureFailed("空帧".into()));
    }
    let (tw, th) = scaled_size(pw, ph, MAX_LONG_SIDE);
    let mut img = if (tw, th) == (pw, ph) {
        frame
    } else {
        // CatmullRom：质量/速度均衡（VLM grounding 需要锐利边缘）
        image::imageops::resize(&frame, tw, th, image::imageops::FilterType::CatmullRom)
    };
    if with_overlay {
        overlay::apply_overlay(&mut img);
    }
    let (w, h) = img.dimensions();
    let mut bytes: Vec<u8> = Vec::new();
    match format {
        ShotFormat::Jpeg => {
            let enc = JpegEncoder::new_with_quality(&mut bytes, JPEG_QUALITY);
            img.write_with_encoder(enc)
                .map_err(|e| CaptureError::CaptureFailed(format!("jpeg 编码失败: {e}")))?;
        }
        ShotFormat::Png => {
            use image::ImageEncoder as _;
            image::codecs::png::PngEncoder::new(&mut bytes)
                .write_image(img.as_raw(), w, h, image::ExtendedColorType::Rgb8)
                .map_err(|e| CaptureError::CaptureFailed(format!("png 编码失败: {e}")))?;
        }
    }
    Ok(ShotBytes { bytes, format, width: w, height: h, scale: capture_scale(pw, w) })
}

// ── 平台面 ──

#[cfg(windows)]
mod imp {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};

    use image::RgbImage;
    use windows::core::{Interface, Result as WResult};
    use windows::Win32::Foundation::{LPARAM, RECT};
    use windows::Win32::Graphics::Direct3D::{D3D_DRIVER_TYPE_UNKNOWN, D3D_FEATURE_LEVEL_11_0};
    use windows::Win32::Graphics::Direct3D11::{
        ID3D11Device, ID3D11DeviceContext, ID3D11Texture2D, D3D11CreateDevice, D3D11_CPU_ACCESS_READ,
        D3D11_MAP_READ, D3D11_MAPPED_SUBRESOURCE, D3D11_TEXTURE2D_DESC, D3D11_USAGE_STAGING,
    };
    use windows::Win32::Graphics::Dxgi::Common::{DXGI_FORMAT_B8G8R8A8_UNORM, DXGI_SAMPLE_DESC};
    use windows::Win32::Graphics::Dxgi::{
        CreateDXGIFactory1, IDXGIAdapter, IDXGIFactory1, IDXGIOutput, IDXGIOutput1,
        IDXGIOutputDuplication, IDXGIResource, DXGI_ERROR_ACCESS_LOST, DXGI_ERROR_WAIT_TIMEOUT,
        DXGI_OUTDUPL_DESC, DXGI_OUTDUPL_FRAME_INFO, DXGI_OUTPUT_DESC,
    };
    use windows::Win32::Graphics::Gdi::{
        EnumDisplayMonitors, GetMonitorInfoW, HMONITOR, MONITORINFO,
    };
    use windows::Win32::UI::HiDpi::{GetDpiForMonitor, MDT_EFFECTIVE_DPI};

    use super::{CaptureError, DisplayInfo};

    /// 占位错误（Option 解包失败等不应发生路径）
    fn win_err(msg: &str) -> windows::core::Error {
        windows::core::Error::new(windows::core::HRESULT(0x8000_4005u32 as i32), msg) // E_FAIL
    }

    // ── 显示器枚举（GDI EnumDisplayMonitors：虚拟屏几何权威源）──

    /// 枚举显示器（枚举序即 index；主屏带 primary 标记，DPI 缩放经 GetDpiForMonitor）。
    /// 空结果/枚举失败 → NoInteractiveDisplay（D18：显式可行动报错）。
    pub fn enumerate_displays() -> Result<Vec<DisplayInfo>, CaptureError> {
        struct Ctx {
            monitors: Vec<(isize, RECT)>, // (HMONITOR 原始值, rcMonitor)
        }
        unsafe extern "system" fn cb(
            hmon: HMONITOR,
            _hdc: windows::Win32::Graphics::Gdi::HDC,
            rc: *mut RECT,
            lp: LPARAM,
        ) -> windows::core::BOOL {
            let ctx = &mut *(lp.0 as *mut Ctx);
            ctx.monitors.push((hmon.0 as isize, *rc));
            windows::core::BOOL(1)
        }
        let mut ctx = Ctx { monitors: Vec::new() };
        let ok = unsafe {
            EnumDisplayMonitors(None, None, Some(cb), LPARAM(&mut ctx as *mut Ctx as isize))
        };
        if !ok.as_bool() || ctx.monitors.is_empty() {
            return Err(CaptureError::NoInteractiveDisplay(
                "未枚举到任何显示器（无交互桌面/会话锁屏或 headless 环境），computer_* 采集类工具不可用".into(),
            ));
        }

        let mut out = Vec::with_capacity(ctx.monitors.len());
        for (i, (hmon_raw, rc)) in ctx.monitors.into_iter().enumerate() {
            let hmon = HMONITOR(hmon_raw as *mut _);
            let mut mi = MONITORINFO {
                cbSize: std::mem::size_of::<MONITORINFO>() as u32,
                ..Default::default()
            };
            let primary = unsafe { GetMonitorInfoW(hmon, &mut mi).as_bool() }
                && (mi.dwFlags & 1 /* MONITORINFOF_PRIMARY */ ) != 0;
            let scale = dpi_scale(hmon).unwrap_or(1.0);
            out.push(DisplayInfo {
                index: i,
                origin_x: rc.left,
                origin_y: rc.top,
                width: (rc.right - rc.left).max(0) as u32,
                height: (rc.bottom - rc.top).max(0) as u32,
                scale: (scale * 10_000.0).round() / 10_000.0,
                primary,
            });
        }
        Ok(out)
    }

    fn dpi_scale(hmon: HMONITOR) -> Option<f64> {
        let (mut dx, mut _dy) = (0u32, 0u32);
        unsafe { GetDpiForMonitor(hmon, MDT_EFFECTIVE_DPI, &mut dx, &mut _dy).ok()? };
        Some(dx as f64 / 96.0)
    }

    // ── DXGI Desktop Duplication（主路）──

    type RectKey = (i32, i32, u32, u32);

    struct DuplEntry {
        duplication: IDXGIOutputDuplication,
        context: ID3D11DeviceContext,
        staging: ID3D11Texture2D,
        width: u32,
        height: u32,
        /// 最近一次成功帧拷贝（超时兜底：屏幕未变时缓存帧=当前帧）
        last: Option<RgbImage>,
    }

    fn cache() -> &'static Mutex<HashMap<RectKey, DuplEntry>> {
        static CACHE: OnceLock<Mutex<HashMap<RectKey, DuplEntry>>> = OnceLock::new();
        CACHE.get_or_init(|| Mutex::new(HashMap::new()))
    }

    /// 采集目标显示器（按 DisplayInfo.rect 匹配 DXGI output；无匹配/采集失败 → GDI 兜底）
    pub fn capture_display(info: &DisplayInfo) -> Result<RgbImage, CaptureError> {
        let rect = info.rect();
        let key: RectKey = (rect.origin_x, rect.origin_y, rect.width, rect.height);

        // 懒建/复用 duplication 实例（每 display 一个）
        let mut map = cache().lock().unwrap();
        if !map.contains_key(&key) {
            match build_duplication(&key) {
                Ok(entry) => {
                    map.insert(key, entry);
                }
                Err(e) => {
                    // 无 DXGI output 匹配（纯软件适配器/远程会话等）→ 直接 GDI
                    tracing::debug!("[usecomputer] duplication 建立失败走 GDI: {e}");
                }
            }
        }
        if let Some(entry) = map.get_mut(&key) {
            match acquire_frame(entry, 50) {
                AcqOutcome::Frame(img) => return Ok(img),
                AcqOutcome::Timeout => {
                    // 超时重试一次（设计 §3.3：AcquireNextFrame 超时重试一次）
                    match acquire_frame(entry, 200) {
                        AcqOutcome::Frame(img) => return Ok(img),
                        AcqOutcome::Timeout => {
                            // 两轮超时 = 屏幕自上次成功帧未变 → 缓存帧即当前帧
                            if let Some(last) = &entry.last {
                                return Ok(last.clone());
                            }
                        }
                        AcqOutcome::Hard(e) => {
                            tracing::warn!("[usecomputer] duplication 采集硬错误走 GDI: {e}");
                            map.remove(&key);
                        }
                    }
                }
                AcqOutcome::Hard(e) => {
                    tracing::warn!("[usecomputer] duplication 采集硬错误走 GDI: {e}");
                    map.remove(&key);
                }
            }
        }
        // GDI 兜底
        gdi_capture(rect.origin_x, rect.origin_y, rect.width, rect.height)
    }

    enum AcqOutcome {
        Frame(RgbImage),
        Timeout,
        Hard(windows::core::Error),
    }

    fn acquire_frame(entry: &mut DuplEntry, timeout_ms: u32) -> AcqOutcome {
        let mut info = DXGI_OUTDUPL_FRAME_INFO::default();
        let mut resource: Option<IDXGIResource> = None;
        let res = match unsafe { entry.duplication.AcquireNextFrame(timeout_ms, &mut info, &mut resource) } {
            Ok(()) => resource,
            Err(e) => {
                return if e.code() == DXGI_ERROR_WAIT_TIMEOUT {
                    AcqOutcome::Timeout
                } else {
                    AcqOutcome::Hard(e) // 含 ACCESS_LOST（全屏独占/模式切换）→ 上层弃实例走 GDI
                };
            }
        };
        let Some(res) = res else {
            let _ = unsafe { entry.duplication.ReleaseFrame() };
            return AcqOutcome::Hard(win_err("AcquireNextFrame 未返回资源"));
        };
        let outcome = (|| -> AcqOutcome {
            let tex = match res.cast::<ID3D11Texture2D>() {
                Ok(t) => t,
                Err(e) => return AcqOutcome::Hard(e),
            };
            unsafe {
                entry.context.CopyResource(&entry.staging, &tex);
                let mut mapped = D3D11_MAPPED_SUBRESOURCE::default();
                if let Err(e) = entry.context.Map(&entry.staging, 0, D3D11_MAP_READ, 0, Some(&mut mapped)) {
                    return AcqOutcome::Hard(e);
                }
                let img = bgra_to_rgb(
                    mapped.pData as *const u8,
                    mapped.RowPitch as usize,
                    entry.width,
                    entry.height,
                );
                entry.context.Unmap(&entry.staging, 0);
                AcqOutcome::Frame(img)
            }
        })();
        let _ = unsafe { entry.duplication.ReleaseFrame() };
        if let AcqOutcome::Frame(img) = &outcome {
            entry.last = Some(img.clone());
        }
        outcome
    }

    fn bgra_to_rgb(src: *const u8, pitch: usize, w: u32, h: u32) -> RgbImage {
        let mut rgb = vec![0u8; (w as usize) * (h as usize) * 3];
        for y in 0..h as usize {
            let row = unsafe { std::slice::from_raw_parts(src.add(y * pitch), w as usize * 4) };
            for x in 0..w as usize {
                let (o, d) = (x * 4, (y * w as usize + x) * 3);
                rgb[d] = row[o + 2]; // R
                rgb[d + 1] = row[o + 1]; // G
                rgb[d + 2] = row[o]; // B
            }
        }
        RgbImage::from_raw(w, h, rgb).unwrap_or_default()
    }

    /// 建立 duplication：枚举 adapter/output，DesktopCoordinates 精确匹配目标 rect；
    /// 在该 adapter 上建 D3D11 设备（驱动类型 UNKNOWN——adapter 非空时的要求）→
    /// DuplicateOutput → staging 纹理（D3D11_USAGE_STAGING + CPU_ACCESS_READ）。
    fn build_duplication(key: &RectKey) -> WResult<DuplEntry> {
        unsafe {
            let factory: IDXGIFactory1 = CreateDXGIFactory1()?;
            let mut ai = 0u32;
            loop {
                let adapter = match factory.EnumAdapters1(ai) {
                    Ok(a) => a,
                    Err(_) => break,
                };
                let mut oi = 0u32;
                loop {
                    let output: IDXGIOutput = match adapter.EnumOutputs(oi) {
                        Ok(o) => o,
                        Err(_) => break,
                    };
                    oi += 1;
                    let desc: DXGI_OUTPUT_DESC = output.GetDesc()?;
                    if !desc.AttachedToDesktop.as_bool() {
                        continue;
                    }
                    let rc = desc.DesktopCoordinates;
                    if (rc.left, rc.top, (rc.right - rc.left).max(0) as u32, (rc.bottom - rc.top).max(0) as u32)
                        != *key
                    {
                        continue;
                    }
                    // 匹配：建设备 + duplication
                    let adapter_base = adapter.cast::<IDXGIAdapter>()?;
                    let mut device: Option<ID3D11Device> = None;
                    let mut context: Option<ID3D11DeviceContext> = None;
                    D3D11CreateDevice(
                        &adapter_base,
                        D3D_DRIVER_TYPE_UNKNOWN,
                        Default::default(),
                        Default::default(),
                        Some(&[D3D_FEATURE_LEVEL_11_0]),
                        7, // D3D11_SDK_VERSION
                        Some(&mut device),
                        None,
                        Some(&mut context),
                    )?;
                    let device = device.ok_or_else(|| win_err("D3D11CreateDevice 未返回设备"))?;
                    let context = context.ok_or_else(|| win_err("D3D11CreateDevice 未返回上下文"))?;
                    let output1: IDXGIOutput1 = output.cast::<IDXGIOutput1>()?;
                    let duplication = output1.DuplicateOutput(&device)?;
                    let dupl_desc: DXGI_OUTDUPL_DESC = duplication.GetDesc();
                    let width = dupl_desc.ModeDesc.Width;
                    let height = dupl_desc.ModeDesc.Height;
                    let staging_desc = D3D11_TEXTURE2D_DESC {
                        Width: width,
                        Height: height,
                        MipLevels: 1,
                        ArraySize: 1,
                        Format: DXGI_FORMAT_B8G8R8A8_UNORM,
                        SampleDesc: DXGI_SAMPLE_DESC { Count: 1, Quality: 0 },
                        Usage: D3D11_USAGE_STAGING,
                        BindFlags: 0,
                        CPUAccessFlags: D3D11_CPU_ACCESS_READ.0 as u32,
                        MiscFlags: 0,
                    };
                    let mut staging: Option<ID3D11Texture2D> = None;
                    device.CreateTexture2D(&staging_desc, None, Some(&mut staging))?;
                    let staging = staging.ok_or_else(|| win_err("CreateTexture2D 未返回纹理"))?;
                    return Ok(DuplEntry { duplication, context, staging, width, height, last: None });
                }
                ai += 1;
            }
            // 无匹配 output（EnumAdapters/EnumOutputs 尽头）
            Err(DXGI_ERROR_ACCESS_LOST.into())
        }
    }

    // ── GDI 兜底（GetDC(NULL)+BitBlt 到 DIB，按 display rect）──

    fn gdi_capture(origin_x: i32, origin_y: i32, w: u32, h: u32) -> Result<RgbImage, CaptureError> {
        use windows::Win32::Graphics::Gdi::{
            BI_RGB, BITMAPINFO, BITMAPINFOHEADER, CAPTUREBLT, CreateCompatibleDC,
            CreateDIBSection, DeleteDC, DeleteObject, DIB_RGB_COLORS, GetDC, HGDIOBJ, ReleaseDC,
            ROP_CODE, SRCCOPY, SelectObject, BitBlt,
        };

        if w == 0 || h == 0 {
            return Err(CaptureError::CaptureFailed("空显示器矩形".into()));
        }
        unsafe {
            let screen = GetDC(None);
            if screen.is_invalid() {
                return Err(CaptureError::CaptureFailed("GetDC 失败（无交互桌面）".into()));
            }
            let mem = CreateCompatibleDC(Some(screen));
            let bmi = BITMAPINFO {
                bmiHeader: BITMAPINFOHEADER {
                    biSize: std::mem::size_of::<BITMAPINFOHEADER>() as u32,
                    biWidth: w as i32,
                    biHeight: -(h as i32), // top-down
                    biPlanes: 1,
                    biBitCount: 32,
                    biCompression: BI_RGB.0,
                    ..Default::default()
                },
                ..Default::default()
            };
            let mut bits: *mut core::ffi::c_void = std::ptr::null_mut();
            let hbmp = CreateDIBSection(Some(mem), &bmi, DIB_RGB_COLORS, &mut bits, None, 0)
                .map_err(|e| CaptureError::CaptureFailed(format!("CreateDIBSection 失败: {e}")))?;
            if bits.is_null() {
                let _ = DeleteObject(HGDIOBJ(hbmp.0));
                let _ = DeleteDC(mem);
                let _ = ReleaseDC(None, screen);
                return Err(CaptureError::CaptureFailed("DIB 缓冲为空".into()));
            }
            let old = SelectObject(mem, HGDIOBJ(hbmp.0));
            let blt = BitBlt(
                mem,
                0,
                0,
                w as i32,
                h as i32,
                Some(screen),
                origin_x,
                origin_y,
                ROP_CODE(SRCCOPY.0 | CAPTUREBLT.0),
            );
            let mut img: Option<RgbImage> = None;
            if blt.is_ok() {
                let src = std::slice::from_raw_parts(bits as *const u8, (w as usize) * (h as usize) * 4);
                img = Some(bgra_to_rgb(src.as_ptr(), w as usize * 4, w, h));
            }
            SelectObject(mem, old);
            let _ = DeleteObject(HGDIOBJ(hbmp.0));
            let _ = DeleteDC(mem);
            let _ = ReleaseDC(None, screen);
            img.ok_or_else(|| CaptureError::CaptureFailed("BitBlt 失败".into()))
        }
    }
}

#[cfg(windows)]
pub use imp::capture_display;
#[cfg(windows)]
pub use imp::enumerate_displays;

// ── Linux(X11)：RandR 枚举 + root ZPixmap 取帧 ──

#[cfg(target_os = "linux")]
mod imp_linux {
    use image::RgbImage;
    use x11rb::connection::Connection;
    use x11rb::protocol::randr::ConnectionExt as _;
    use x11rb::protocol::xproto::{ConnectionExt as _, ImageFormat};

    use super::{CaptureError, DisplayInfo};

    fn connect() -> Result<(x11rb::rust_connection::RustConnection, usize), CaptureError> {
        x11rb::connect(None).map_err(|e| {
            CaptureError::NoInteractiveDisplay(format!(
                "X11 连接失败（{e}）——服务进程需要 DISPLAY 与 XAUTHORITY 指向交互会话（systemd 服务加 Environment=DISPLAY=:0 XAUTHORITY=<用户会话授权文件>）；Wayland 不支持（D18）"
            ))
        })
    }

    /// 枚举显示器：RandR 活动 CRTCs（origin/尺寸）+ primary output 标主屏。
    /// index 连续化重排（跳过未启用 crtc 的洞——会话/面板按 index 引用）。
    pub fn enumerate_displays() -> Result<Vec<DisplayInfo>, CaptureError> {
        let (conn, screen_num) = connect()?;
        let root = conn.setup().roots[screen_num].root;
        let res = conn
            .randr_get_screen_resources(root)
            .map_err(|e| CaptureError::NoInteractiveDisplay(format!("RandR 查询失败: {e}")))?
            .reply()
            .map_err(|e| CaptureError::NoInteractiveDisplay(format!("RandR 应答失败: {e}")))?;
        let primary_out = conn
            .randr_get_output_primary(root)
            .ok()
            .and_then(|c| c.reply().ok())
            .map(|r| r.output);
        let mut out = Vec::new();
        for &crtc in &res.crtcs {
            let info = match conn.randr_get_crtc_info(crtc, 0) {
                Ok(c) => match c.reply() {
                    Ok(i) => i,
                    Err(_) => continue,
                },
                Err(_) => continue,
            };
            if info.width == 0 || info.height == 0 {
                continue; // 未启用的 crtc
            }
            let primary = primary_out.map_or(false, |po| info.outputs.contains(&po));
            out.push(DisplayInfo {
                index: 0, // 稍后统一连续化
                origin_x: info.x as i32,
                origin_y: info.y as i32,
                width: info.width as u32,
                height: info.height as u32,
                scale: 1.0, // X11 无系统 DPI 虚拟化，坐标即像素
                primary,
            });
        }
        if out.is_empty() {
            // 无活动 CRTC 的回落：无物理输出的虚拟 X（Xorg dummy / rustdesk 无头形态——
            // screen 自身有效且 gnome-shell 在渲染）。整屏作单一伪显示器，坐标语义不变。
            let screen_geom = &conn.setup().roots[screen_num];
            let (sw, sh) = (screen_geom.width_in_pixels as u32, screen_geom.height_in_pixels as u32);
            if sw == 0 || sh == 0 {
                return Err(CaptureError::NoInteractiveDisplay(
                    "X screen 无有效几何（交互会话不存在或无显示输出）".into(),
                ));
            }
            out.push(DisplayInfo {
                index: 0,
                origin_x: 0,
                origin_y: 0,
                width: sw,
                height: sh,
                scale: 1.0,
                primary: true,
            });
        }
        for (i, d) in out.iter_mut().enumerate() {
            d.index = i;
        }
        Ok(out)
    }

    /// 捕获指定 crtc 区域：root window ZPixmap get_image（root 坐标系统一覆盖所有
    /// crtc，负 origin 天然支持）。depth 24/32 常见为 4 字节像素（BGRX），3 字节兜底。
    pub fn capture_display(info: &DisplayInfo) -> Result<RgbImage, CaptureError> {
        let (conn, screen_num) = connect()?;
        let root = conn.setup().roots[screen_num].root;
        let w = u16::try_from(info.width).unwrap_or(u16::MAX);
        let h = u16::try_from(info.height).unwrap_or(u16::MAX);
        let img = conn
            .get_image(ImageFormat::Z_PIXMAP, root, info.origin_x as i16, info.origin_y as i16, w, h, !0)
            .map_err(|e| CaptureError::CaptureFailed(format!("XGetImage 失败: {e}")))?
            .reply()
            .map_err(|e| CaptureError::CaptureFailed(format!("XGetImage 应答失败: {e}")))?;
        let (buf, depth): (&[u8], u8) = (img.data.as_ref(), img.depth);
        let (wu, hu) = (w as usize, h as usize);
        let px = wu * hu;
        let mut out = RgbImage::new(w as u32, h as u32);
        let bpp = if buf.len() >= px * 4 {
            4usize
        } else if buf.len() >= px * 3 {
            3
        } else {
            return Err(CaptureError::CaptureFailed(format!(
                "意外像素布局 depth={depth} len={}（预期 {} 字节）",
                buf.len(),
                px * 4
            )));
        };
        for y in 0..hu {
            for x in 0..wu {
                let i = (y * wu + x) * bpp;
                // ZPixmap 小端：B,G,R(,pad)
                out.put_pixel(x as u32, y as u32, image::Rgb([buf[i + 2], buf[i + 1], buf[i]]));
            }
        }
        Ok(out)
    }
}

#[cfg(target_os = "linux")]
pub use imp_linux::{capture_display, enumerate_displays};

// ── 其他平台（mac 等）：全量 -32187 桩（编译门控面）──

#[cfg(not(any(windows, target_os = "linux")))]
pub fn enumerate_displays() -> Result<Vec<DisplayInfo>, CaptureError> {
    Err(CaptureError::UnsupportedPlatform)
}
#[cfg(not(any(windows, target_os = "linux")))]
pub fn capture_display(_info: &DisplayInfo) -> Result<RgbImage, CaptureError> {
    Err(CaptureError::UnsupportedPlatform)
}

#[cfg(test)]
mod tests {
    use super::*;
    use image::{GenericImageView, Rgb};

    /// ShotFormat 解析矩阵
    #[test]
    fn format_parse() {
        assert_eq!(ShotFormat::parse(None), Some(ShotFormat::Jpeg));
        assert_eq!(ShotFormat::parse(Some("jpeg")), Some(ShotFormat::Jpeg));
        assert_eq!(ShotFormat::parse(Some("png")), Some(ShotFormat::Png));
        assert_eq!(ShotFormat::parse(Some("webp")), None);
        assert_eq!(ShotFormat::Jpeg.media_type(), "image/jpeg");
        assert_eq!(ShotFormat::Png.media_type(), "image/png");
    }

    /// 编码管线：缩放（2560→1920）+ dims + 缩放比 + 可解码往返
    #[test]
    fn encode_shot_scales_and_encodes() {
        let frame = RgbImage::from_fn(2560, 1440, |x, y| Rgb([(x % 256) as u8, (y % 256) as u8, 64]));
        let shot = encode_shot(frame, ShotFormat::Jpeg, false).unwrap();
        assert_eq!((shot.width, shot.height), (1920, 1080));
        assert_eq!(shot.scale, 1.3333);
        assert!(!shot.bytes.is_empty());
        // 字节流可解码回同尺寸（jpeg 有损但 dims 保留）
        let decoded = image::load_from_memory(&shot.bytes).unwrap();
        assert_eq!(decoded.dimensions(), (1920, 1080));

        // 不超限不缩
        let shot = encode_shot(RgbImage::from_pixel(1366, 768, Rgb([1, 2, 3])), ShotFormat::Jpeg, false).unwrap();
        assert_eq!((shot.width, shot.height), (1366, 768));
        assert_eq!(shot.scale, 1.0);

        // png（叠加开——dims 不变铁律在 overlay 侧单测，此处回归可解码）
        let shot = encode_shot(RgbImage::from_pixel(100, 50, Rgb([9, 9, 9])), ShotFormat::Png, true).unwrap();
        assert_eq!(shot.format.media_type(), "image/png");
        let decoded = image::load_from_memory(&shot.bytes).unwrap();
        assert_eq!(decoded.dimensions(), (100, 50));
    }

    /// 空帧拒绝
    #[test]
    fn encode_shot_rejects_empty() {
        assert!(matches!(
            encode_shot(RgbImage::new(0, 0), ShotFormat::Jpeg, false),
            Err(CaptureError::CaptureFailed(_))
        ));
    }
}
