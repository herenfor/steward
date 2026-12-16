use super::{FrameInput, ImageRequest, Preview, font};
use crate::display_error;
use base64::{Engine, prelude::BASE64_STANDARD};
use image::{
    AnimationDecoder, DynamicImage, ImageDecoder, ImageFormat, Limits, Rgb, RgbImage,
    codecs::gif::GifDecoder,
    imageops::{FilterType::CatmullRom, overlay},
};
use serde_json::{Value, json};
use std::io::Cursor;

fn single(mut image: DynamicImage, options: &ImageRequest, mut metadata: Value) -> Result<Preview, String> {
    if let Some([x, y, w, h]) = options.crop {
        if x >= image.width() || y >= image.height() || w == 0 || h == 0 {
            return Err("crop must start inside the image and have positive width and height".into());
        }
        image = image.crop_imm(x, y, w.min(image.width() - x), h.min(image.height() - y));
        metadata["crop"] = json!([x, y, image.width(), image.height()]);
    }
    let edge = options.max_edge.unwrap_or(1600);
    if image.width().max(image.height()) > edge {
        image = image.resize(edge, edge, CatmullRom);
    }
    Ok(Preview { image, metadata, lossless: options.crop.is_some() })
}

pub(crate) fn inspect(input: ImageRequest) -> Result<Preview, String> {
    let count = input.frames.unwrap_or(9);
    if !(1..=16).contains(&count) || input.max_edge == Some(0) {
        return Err("frames must be 1..16 and max_edge must be positive".into());
    }
    let bytes = BASE64_STANDARD.decode(&input.data_b64).map_err(display_error)?;
    let format = image::guess_format(&bytes).map_err(display_error)?;
    let mut metadata = json!({"format":format!("{format:?}").to_uppercase(), "byte_size":bytes.len()});
    if format != ImageFormat::Gif {
        let image = image::load_from_memory_with_format(&bytes, format).map_err(display_error)?;
        metadata["orig_width"] = image.width().into();
        metadata["orig_height"] = image.height().into();
        metadata["color"] = format!("{:?}", image.color()).into();
        return single(image, &input, metadata);
    }

    // First pass keeps timing only, not a movie's worth of RGBA buffers.
    let decode = || -> Result<_, String> {
        let mut decoder = GifDecoder::new(Cursor::new(&bytes)).map_err(display_error)?;
        decoder.set_limits(Limits::default()).map_err(display_error)?;
        Ok(decoder.into_frames())
    };
    let mut times = Vec::new();
    let mut millis = 0u64;
    for frame in decode()? {
        let frame = frame.map_err(display_error)?;
        let (w, h) = frame.buffer().dimensions();
        if times.is_empty() {
            metadata["orig_width"] = w.into();
            metadata["orig_height"] = h.into();
            metadata["color"] = "Rgba8".into();
        }
        if (times.len() as u64 + 1) * w as u64 * h as u64 > 500_000_000 {
            return Err("animated GIF exceeds the decode limit".into());
        }
        times.push(millis as f64 / 1000.0);
        let (n, d) = frame.delay().numer_denom_ms();
        millis += if n == 0 { 100 } else { u64::from(n / d) };
    }
    if times.is_empty() {
        return Err("empty GIF".into());
    }
    let duration = millis as f64 / 1000.0;
    let (start, end) = input.window.bounds(duration)?;
    let first = times.partition_point(|&t| t <= start) - 1;
    let last = times.partition_point(|&t| t < end) - 1;
    metadata["frame_count"] = times.len().into();
    metadata["duration_sec"] = duration.into();
    if first == last || count == 1 || input.crop.is_some() {
        let index =
            if first < last && start - times[first] > times[first + 1] - start { first + 1 } else { first };
        let frame = decode()?.nth(index).ok_or("missing GIF frame")?.map_err(display_error)?;
        metadata["sampled_timestamps"] = json!([times[index]]);
        return single(frame.into_buffer().into(), &input, metadata);
    }

    let count = count.min(last - first + 1);
    let mut indices = Vec::with_capacity(count);
    for i in 0..count {
        let target = start + (end - start) * i as f64 / (count - 1).max(1) as f64;
        let index = times.partition_point(|&t| t <= target) - 1;
        let lower = indices.last().map_or(first, |&n| n + 1);
        indices.push(index.clamp(lower, last + 1 - (count - i)));
    }
    let mut frames = decode()?.enumerate();
    let tiles = indices.iter().map(|&i| {
        let (_, frame) = frames.find(|(n, _)| *n == i).ok_or("missing GIF frame")?;
        Ok((frame.map_err(display_error)?.into_buffer().into(), badge(i, times[i])))
    });
    metadata["sampled_timestamps"] = json!(indices.iter().map(|&i| times[i]).collect::<Vec<_>>());
    sheet(tiles, count, input.max_edge, metadata)
}

fn badge(index: usize, time: f64) -> String {
    format!("#{index:03} {time:.2}s")
}

pub(crate) fn compose(frames: Vec<FrameInput>, max_edge: Option<u32>) -> Result<Preview, String> {
    let count = frames.len();
    let timestamps: Vec<_> = frames.iter().map(|f| f.timestamp_sec).collect();
    let tiles = frames.into_iter().enumerate().map(|(i, frame)| {
        let bytes = match (frame.data_b64, frame.path) {
            (Some(data), None) => BASE64_STANDARD.decode(data).map_err(display_error)?,
            (None, Some(path)) => std::fs::read(path).map_err(display_error)?,
            _ => return Err("expected path or data_b64 for each frame".into()),
        };
        let label = frame.label.unwrap_or_else(|| badge(i, frame.timestamp_sec.unwrap_or_default()));
        Ok((image::load_from_memory(&bytes).map_err(display_error)?, label))
    });
    sheet(tiles, count, max_edge, json!({"frame_count":count, "sampled_timestamps":timestamps}))
}

fn sheet(
    mut tiles: impl Iterator<Item = Result<(DynamicImage, String), String>>,
    count: usize,
    max_edge: Option<u32>,
    metadata: Value,
) -> Result<Preview, String> {
    if !(1..=16).contains(&count) {
        return Err("contact sheet requires 1..16 frames".into());
    }
    let edge = max_edge.unwrap_or(1800).min(1800);
    let cols = (count as f64).sqrt().ceil() as u32;
    let rows = (count as u32).div_ceil(cols);
    if edge < 32 * cols {
        return Err("max_edge too small for contact sheet".into());
    }
    let first = tiles.next().unwrap()?;
    let max_w = edge / cols - 4;
    let max_h = edge / rows - 4;
    let ratio = (max_w as f64 / first.0.width() as f64).min(max_h as f64 / first.0.height() as f64);
    let w = (first.0.width() as f64 * ratio).round() as u32;
    let h = (first.0.height() as f64 * ratio).round() as u32;
    let (w, h) = (w.max(160.min(max_w)), h.max(90.min(max_h)));
    let mut canvas = RgbImage::from_pixel(cols * (w + 4), rows * (h + 4), Rgb([24, 28, 36]));
    for (i, tile) in std::iter::once(Ok(first)).chain(tiles).enumerate() {
        let (image, label) = tile?;
        let x = (i as u32 % cols) * (w + 4) + 2;
        let y = (i as u32 / cols) * (h + 4) + 2;
        let thumb = image.resize(w, h, CatmullRom).into_rgb8();
        overlay(
            &mut canvas,
            &thumb,
            (x + (w - thumb.width()) / 2).into(),
            (y + (h - thumb.height()) / 2).into(),
        );
        let scale = if w >= 200 { 2 } else { 1 };
        let label: String = label.chars().take(((w - 8) / (scale * 6)) as usize).collect();
        let plate = RgbImage::from_pixel(
            8 + label.chars().count() as u32 * 6 * scale,
            8 + 7 * scale,
            Rgb([8, 10, 14]),
        );
        overlay(&mut canvas, &plate, x.into(), y.into());
        font::text(&mut canvas, x + 4, y + 4, &label, scale);
    }
    Ok(Preview { image: canvas.into(), metadata, lossless: true })
}
