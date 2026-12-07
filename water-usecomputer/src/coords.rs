// ── 坐标换算纯函数（设计 §3.2 坐标契约；G1 单测面）──
// 核心契约：x,y 定义在目标 display 最近一次 computer_screenshot 输出图像的像素空间
//（含 overlay，dims 不变）；物理坐标 = origin + (x,y) × (物理宽/图像宽)。
// 越界（图外）拒绝；geometry 比对检出热拔插/改分辨率（动作执行时重新枚举）。

use serde::{Deserialize, Serialize};

/// 显示器桌面矩形（虚拟屏坐标系，物理像素；origin 可为负——副屏在主屏左侧/上方时）
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DisplayRect {
    pub origin_x: i32,
    pub origin_y: i32,
    pub width: u32,
    pub height: u32,
}

/// 几何比对：origin/尺寸任一变化即视为变化（热拔插/改分辨率检出）。
/// 动作执行时重新枚举显示器几何，与最近截图时不一致 → 显式 -32182，绝不静默点错。
pub fn geometry_changed(a: DisplayRect, b: DisplayRect) -> bool {
    a != b
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoordError {
    /// 坐标越界（图外）→ -32183
    OutOfRange,
}

/// 图像像素 → 虚拟屏物理像素：phys = origin + img_xy × (phys_size / img_size)。
/// 四舍五入取整；结果 clamp 进显示器矩形（belt-and-braces，正常路径 ratio ≥ 1 不触界）。
pub fn to_physical(
    img_x: i64,
    img_y: i64,
    img_w: u32,
    img_h: u32,
    phys: &DisplayRect,
) -> Result<(i32, i32), CoordError> {
    if img_w == 0 || img_h == 0 {
        return Err(CoordError::OutOfRange);
    }
    if img_x < 0 || img_y < 0 || img_x >= img_w as i64 || img_y >= img_h as i64 {
        return Err(CoordError::OutOfRange);
    }
    let fx = img_x as f64 * phys.width as f64 / img_w as f64;
    let fy = img_y as f64 * phys.height as f64 / img_h as f64;
    let px = phys.origin_x + fx.round() as i32;
    let py = phys.origin_y + fy.round() as i32;
    let max_x = phys.origin_x + phys.width as i32 - 1;
    let max_y = phys.origin_y + phys.height as i32 - 1;
    Ok((px.clamp(phys.origin_x, max_x), py.clamp(phys.origin_y, max_y)))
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

/// 截图缩放比（物理/图像，供 screenshot content 元数据）：round 到 4 位小数免浮点尾噪
pub fn capture_scale(phys_w: u32, img_w: u32) -> f64 {
    if img_w == 0 {
        return 1.0;
    }
    let v = phys_w as f64 / img_w as f64;
    (v * 10_000.0).round() / 10_000.0
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 单屏 1:1（无缩放）：原点平移 + 全域四角
    #[test]
    fn single_display_identity_scale() {
        let phys = DisplayRect { origin_x: 0, origin_y: 0, width: 1920, height: 1080 };
        assert_eq!(to_physical(0, 0, 1920, 1080, &phys).unwrap(), (0, 0));
        assert_eq!(to_physical(1919, 1079, 1920, 1080, &phys).unwrap(), (1919, 1079));
        assert_eq!(to_physical(960, 540, 1920, 1080, &phys).unwrap(), (960, 540));
    }

    /// 副屏负原点布局（如 (-120,-1080)）：物理坐标 = 负 origin + 图内偏移
    #[test]
    fn secondary_display_negative_origin() {
        let phys = DisplayRect { origin_x: -120, origin_y: -1080, width: 1920, height: 1080 };
        assert_eq!(to_physical(0, 0, 1920, 1080, &phys).unwrap(), (-120, -1080));
        assert_eq!(
            to_physical(1919, 1079, 1920, 1080, &phys).unwrap(),
            (-120 + 1919, -1080 + 1079)
        );
        // 图内点 (100, 200) → (-20, -880)
        assert_eq!(to_physical(100, 200, 1920, 1080, &phys).unwrap(), (-20, -880));
    }

    /// 缩放换算：1920 物理 → 1536 图（1.25×），图心 → 物理中心
    #[test]
    fn scaled_display_conversion() {
        let phys = DisplayRect { origin_x: 0, origin_y: 0, width: 1920, height: 1080 };
        let (iw, ih) = scaled_size(1920, 1080, 1536);
        assert_eq!((iw, ih), (1536, 864));
        assert_eq!(capture_scale(1920, iw), 1.25);
        // 图 (768, 432) → 物理 (960, 540)
        assert_eq!(to_physical(768, 432, iw, ih, &phys).unwrap(), (960, 540));
        // 图 (100, 100) → 物理 (125, 125)
        assert_eq!(to_physical(100, 100, iw, ih, &phys).unwrap(), (125, 125));
    }

    /// 越界拒绝：负坐标 / 图右下角之外 / 零尺寸图
    #[test]
    fn out_of_range_rejected() {
        let phys = DisplayRect { origin_x: 500, origin_y: 500, width: 800, height: 600 };
        let (iw, ih) = (800, 600);
        assert_eq!(to_physical(-1, 0, iw, ih, &phys), Err(CoordError::OutOfRange));
        assert_eq!(to_physical(0, -1, iw, ih, &phys), Err(CoordError::OutOfRange));
        assert_eq!(to_physical(iw as i64, 0, iw, ih, &phys), Err(CoordError::OutOfRange));
        assert_eq!(to_physical(0, ih as i64, iw, ih, &phys), Err(CoordError::OutOfRange));
        assert_eq!(to_physical(0, 0, 0, 0, &phys), Err(CoordError::OutOfRange));
    }

    /// 几何变化检出：origin 或尺寸任一变化；完全一致不报
    #[test]
    fn geometry_change_detection() {
        let a = DisplayRect { origin_x: 0, origin_y: 0, width: 1920, height: 1080 };
        assert!(!geometry_changed(a, a));
        assert!(geometry_changed(a, DisplayRect { origin_x: -120, ..a })); // origin 变（副屏重排）
        assert!(geometry_changed(a, DisplayRect { width: 2560, ..a })); // 分辨率变
        assert!(geometry_changed(a, DisplayRect { height: 1200, ..a }));
    }

    /// scaled_size 矩阵：超限缩、不超原样、竖屏、零尺寸
    #[test]
    fn scaled_size_matrix() {
        assert_eq!(scaled_size(2560, 1440, 1920), (1920, 1080));
        assert_eq!(scaled_size(3840, 2160, 1920), (1920, 1080));
        assert_eq!(scaled_size(1920, 1080, 1920), (1920, 1080)); // 恰好上限不缩
        assert_eq!(scaled_size(1366, 768, 1920), (1366, 768)); // 小于上限不缩
        assert_eq!(scaled_size(1080, 3840, 1920), (540, 1920)); // 竖屏
        assert_eq!(scaled_size(0, 0, 1920), (1, 1));
        assert_eq!(capture_scale(1366, 1366), 1.0);
        assert_eq!(capture_scale(2560, 1920), 1.3333);
    }
}
