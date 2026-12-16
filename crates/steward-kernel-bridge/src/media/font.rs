use image::{Rgb, RgbImage};

// Five columns per glyph, shared by the frame badges and plot axes.
fn glyph(c: char) -> [u8; 7] {
    match c {
        '0' => [14, 17, 19, 21, 25, 17, 14],
        '1' => [4, 12, 4, 4, 4, 4, 14],
        '2' => [14, 17, 1, 2, 4, 8, 31],
        '3' => [30, 1, 1, 14, 1, 1, 30],
        '4' => [2, 6, 10, 18, 31, 2, 2],
        '5' => [31, 16, 16, 30, 1, 1, 30],
        '6' => [14, 16, 16, 30, 17, 17, 14],
        '7' => [31, 1, 2, 4, 8, 8, 8],
        '8' => [14, 17, 17, 14, 17, 17, 14],
        '9' => [14, 17, 17, 15, 1, 1, 14],
        '#' => [10, 10, 31, 10, 31, 10, 10],
        '.' => [0, 0, 0, 0, 0, 6, 6],
        ':' => [0, 6, 6, 0, 6, 6, 0],
        '-' => [0, 0, 0, 31, 0, 0, 0],
        's' => [0, 0, 15, 16, 14, 1, 30],
        'k' => [16, 16, 18, 20, 24, 20, 18],
        'H' => [17, 17, 17, 31, 17, 17, 17],
        'z' => [0, 0, 31, 2, 4, 8, 31],
        _ => [0; 7],
    }
}

pub fn text(canvas: &mut RgbImage, mut x: u32, y: u32, label: &str, scale: u32) {
    for c in label.chars() {
        if x + scale * 5 > canvas.width() || y + scale * 7 > canvas.height() {
            break;
        }
        for (row, bits) in glyph(c).into_iter().enumerate() {
            for col in 0..5 {
                if bits & (16 >> col) != 0 {
                    for dy in 0..scale {
                        for dx in 0..scale {
                            canvas.put_pixel(
                                x + col * scale + dx,
                                y + row as u32 * scale + dy,
                                Rgb([255; 3]),
                            );
                        }
                    }
                }
            }
        }
        x += scale * 6;
    }
}
