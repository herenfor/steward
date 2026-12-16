pub(super) mod audio;
mod font;
pub(super) mod visual;

use crate::display_error;
use image::{DynamicImage, ImageFormat, codecs::jpeg::JpegEncoder};
use serde::Deserialize;
use serde_json::Value;
use std::io::Cursor;
use steward_kernel_sqlite::SqliteStore;

#[derive(Debug, Deserialize)]
struct Window {
    start_sec: Option<f64>,
    end_sec: Option<f64>,
}

impl Window {
    fn bounds(&self, duration: f64) -> Result<(f64, f64), String> {
        let start = self.start_sec.unwrap_or_default();
        let end = self.end_sec.unwrap_or(duration).min(duration);
        if start < 0.0 || start >= end {
            return Err(format!("expected 0 <= start_sec < end_sec within {duration:.3}s"));
        }
        Ok((start, end))
    }
}

#[derive(Debug, Deserialize)]
pub struct ImageRequest {
    data_b64: String,
    crop: Option<[u32; 4]>,
    frames: Option<usize>,
    max_edge: Option<u32>,
    #[serde(flatten)]
    window: Window,
}

#[derive(Debug, Deserialize)]
pub struct FrameInput {
    data_b64: Option<String>,
    path: Option<std::path::PathBuf>,
    label: Option<String>,
    #[serde(alias = "timestamp", alias = "time_sec")]
    timestamp_sec: Option<f64>,
}

#[derive(Debug, Deserialize)]
pub struct AudioRequest {
    data_b64: String,
    format: Option<String>,
    sample_rate: Option<u32>,
    channels: Option<u16>,
    // Origin of an already-windowed ffmpeg PCM stream.
    offset_sec: Option<f64>,
    #[serde(flatten)]
    window: Window,
}

pub(super) struct Preview {
    image: DynamicImage,
    metadata: Value,
    lossless: bool,
}

impl Preview {
    pub(super) fn store(self, store: &mut SqliteStore) -> Result<Value, String> {
        let Self { image, mut metadata, lossless } = self;
        let mut bytes = Vec::new();
        image.write_to(&mut Cursor::new(&mut bytes), ImageFormat::Png).map_err(display_error)?;
        let mut mime = "image/png";
        if !lossless && !image.color().has_alpha() && bytes.len() > 64 * 1024 {
            let mut jpeg = Vec::new();
            JpegEncoder::new_with_quality(&mut jpeg, 86)
                .encode_image(&image.to_rgb8())
                .map_err(display_error)?;
            if jpeg.len() < bytes.len() {
                bytes = jpeg;
                mime = "image/jpeg";
            }
        }
        metadata["width"] = image.width().into();
        metadata["height"] = image.height().into();
        metadata["mime_type"] = mime.into();
        metadata["blob_sha256"] = store.put_blob(bytes).map_err(display_error)?.into();
        Ok(metadata)
    }
}
