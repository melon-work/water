// ── 坐标参照叠加（设计 §9 P0.5 参数沉淀：对冲视觉模型向心偏置）──
// 默认开：网格线每 100px（1px，白/黑各描一次低透明度——任意底色保可见）+
// 顶/左边缘内侧每 100px 标注坐标数字（3x5 位图字模，半透明底条）。
// 铁律：不得增加画布尺寸——叠加后 dims 必须与未叠加完全一致（所有绘制都在图内）。
// 纯像素操作（image crate，跨平台可测）。

use image::{Rgb, RgbImage};

/// 网格步长（图像像素空间——即模型看到的坐标系）
pub const GRID_STEP: u32 = 100;

/// 单数字 3x5 字模（行主序：5 行，每行 3 位，高位在左）
fn font_digit(d: u8) -> [[bool; 3]; 5] {
    const ROWS: [[&str; 5]; 10] = [
        ["111", "101", "101", "101", "111"], // 0
        ["010", "110", "010", "010", "111"], // 1
        ["111", "001", "111", "100", "111"], // 2
        ["111", "001", "111", "001", "111"], // 3
        ["101", "101", "111", "001", "001"], // 4
        ["111", "100", "111", "001", "111"], // 5
        ["111", "100", "111", "101", "111"], // 6
        ["111", "001", "001", "001", "001"], // 7
        ["111", "101", "111", "101", "111"], // 8
        ["111", "101", "111", "001", "111"], // 9
    ];
    let mut out = [[false; 3]; 5];
    for (y, row) in ROWS[d as usize].iter().enumerate() {
        for (x, c) in row.chars().enumerate() {
            out[y][x] = c == '1';
        }
    }
    out
}

/// alpha 混合写入单像素（src over dst）
fn blend(px: &mut Rgb<u8>, color: [u8; 3], alpha: f32) {
    for i in 0..3 {
        px.0[i] = (color[i] as f32 * alpha + px.0[i] as f32 * (1.0 - alpha)).round() as u8;
    }
}

/// 叠加坐标参照（原位修改；dims 不变）。
/// 网格：x,y ∈ {100, 200, ...} 的 1px 竖/横线，rgba(255,255,255,0.15) 与
/// rgba(0,0,0,0.15) 双描一次（浅底/深底均可见）；
/// 标注：顶边 x=k×100、左边 y=k×100 处绘制坐标数字（黑 0.45 底条 + 白 0.9 字模）。
pub fn apply_overlay(img: &mut RgbImage) {
    let (w, h) = img.dimensions();

    // 网格线（先画，被标注覆盖）
    let step = GRID_STEP;
    let mut x = step;
    while x < w {
        for y in 0..h {
            let px = img.get_pixel_mut(x, y);
            blend(px, [255, 255, 255], 0.15);
            blend(px, [0, 0, 0], 0.15);
        }
        x += step;
    }
    let mut y = step;
    while y < h {
        for x in 0..w {
            let px = img.get_pixel_mut(x, y);
            blend(px, [255, 255, 255], 0.15);
            blend(px, [0, 0, 0], 0.15);
        }
        y += step;
    }

    // 顶边标注：x = k×100 处标 "x 值"
    let mut gx = step;
    while gx < w {
        draw_label(img, gx + 2, 2, &gx.to_string());
        gx += step;
    }
    // 左边标注：y = k×100 处标 "y 值"（不旋转，沿左缘向右读）
    let mut gy = step;
    while gy < h {
        draw_label(img, 2, gy + 2, &gy.to_string());
        gy += step;
    }
}

/// 标注：黑 0.45 底条（7px 高）+ 白 0.9 数字（3x5 字模，4px 步进）
fn draw_label(img: &mut RgbImage, x0: u32, y0: u32, text: &str) {
    let (w, h) = img.dimensions();
    let len = text.len() as u32;
    if len == 0 {
        return;
    }
    let text_w = len * 4 - 1;
    // 底条
    for y in y0.saturating_sub(1)..(y0 + 6).min(h) {
        for x in x0.saturating_sub(1)..(x0 + text_w + 1).min(w) {
            blend(img.get_pixel_mut(x, y), [0, 0, 0], 0.45);
        }
    }
    // 字模
    for (i, c) in text.chars().enumerate() {
        let Some(d) = c.to_digit(10) else { continue };
        let glyph = font_digit(d as u8);
        let bx = x0 + i as u32 * 4;
        for (gy, row) in glyph.iter().enumerate() {
            for (gx, on) in row.iter().enumerate() {
                if *on {
                    let (px, py) = (bx + gx as u32, y0 + gy as u32);
                    if px < w && py < h {
                        blend(img.get_pixel_mut(px, py), [255, 255, 255], 0.9);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use image::Rgb;

    /// 叠加后 dims 不变（铁律：坐标契约依赖图像 dims 与截图元数据一致）
    #[test]
    fn overlay_keeps_dims() {
        for (w, h) in [(250, 250), (100, 100), (99, 61), (1920, 1080), (1, 1), (3, 3)] {
            let mut img = RgbImage::from_pixel(w, h, Rgb([10, 20, 30]));
            apply_overlay(&mut img);
            assert_eq!(img.dimensions(), (w, h), "({w},{h}) dims 不得变化");
        }
    }

    /// 网格像素存在：纯色底上 (100, 50) 被网格线改写，非网格点 (50, 50) 保持原色
    #[test]
    fn grid_pixels_written() {
        let base = Rgb([10, 20, 30]);
        let mut img = RgbImage::from_pixel(250, 250, base);
        apply_overlay(&mut img);
        assert_ne!(*img.get_pixel(100, 50), base, "竖网格线 x=100 应被改写");
        assert_ne!(*img.get_pixel(50, 100), base, "横网格线 y=100 应被改写");
        assert_ne!(*img.get_pixel(200, 200), base, "交点 (200,200) 应被改写");
        assert_eq!(*img.get_pixel(50, 50), base, "非网格点保持原色");
    }

    /// 标注存在：顶边 "100" 标注区有字模像素（非底色）；白色字模经 0.9 混合接近白
    #[test]
    fn edge_labels_drawn() {
        let base = Rgb([0, 0, 0]);
        let mut img = RgbImage::from_pixel(400, 400, base);
        apply_overlay(&mut img);
        // 顶边标注 "100"（x≈102..114, y≈2..6）内应有接近白的字模像素
        let mut found_white = false;
        for y in 2..7 {
            for x in 102..120 {
                let p = img.get_pixel(x, y).0;
                if p[0] > 200 && p[1] > 200 && p[2] > 200 {
                    found_white = true;
                }
            }
        }
        assert!(found_white, "顶边坐标标注字模应存在");
        // 左边标注 "100"（x≈2..16, y≈102..106）
        let mut found = false;
        for y in 102..110 {
            for x in 2..16 {
                let p = img.get_pixel(x, y).0;
                if p[0] > 200 && p[1] > 200 && p[2] > 200 {
                    found = true;
                }
            }
        }
        assert!(found, "左缘坐标标注字模应存在");
    }

    /// 小图不越界不 panic（1px、3px 图；标注/网格全部被 clamp 在图内）
    #[test]
    fn tiny_images_no_panic() {
        let mut img = RgbImage::from_pixel(1, 1, Rgb([255, 0, 0]));
        apply_overlay(&mut img);
        assert_eq!(img.dimensions(), (1, 1));
        let mut img = RgbImage::from_pixel(3, 2, Rgb([0, 255, 0]));
        apply_overlay(&mut img);
        assert_eq!(img.dimensions(), (3, 2));
    }
}
