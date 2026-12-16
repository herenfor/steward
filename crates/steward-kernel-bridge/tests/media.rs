use base64::{Engine, prelude::BASE64_STANDARD};
use image::{Delay, Frame, ImageFormat, Rgb, RgbImage, Rgba, RgbaImage, codecs::gif::GifEncoder};
use serde_json::{Value, json};
use std::io::Cursor;
use steward_kernel_bridge::Bridge;

fn call(db: &mut Bridge, request: Value) -> Value {
    let response = db.handle_json(&request.to_string());
    assert!(response.ok, "{:?}", response.error);
    response.result.unwrap()
}

fn pixels(db: &mut Bridge, result: &Value) -> RgbImage {
    let blob = call(db, json!({"op":"read_blob", "sha256":result["blob_sha256"]}));
    let bytes = BASE64_STANDARD.decode(blob["data_b64"].as_str().unwrap()).unwrap();
    assert_eq!(blob["size"], bytes.len());
    assert_eq!(result["mime_type"], "image/png");
    image::load_from_memory_with_format(&bytes, ImageFormat::Png).unwrap().into_rgb8()
}

#[test]
fn native_crop_clamps_and_preserves_source_pixels() {
    let mut db = Bridge::open(":memory:").unwrap();
    let mut image = RgbImage::new(2000, 100);
    image.put_pixel(1999, 99, Rgb([23, 129, 211]));
    for format in [ImageFormat::Png, ImageFormat::Bmp, ImageFormat::WebP] {
        let mut buf = Cursor::new(Vec::new());
        image.write_to(&mut buf, format).unwrap();
        let mut req = json!({"op":"inspect_media", "data_b64":BASE64_STANDARD.encode(buf.get_ref())});
        let full = call(&mut db, req.clone());
        assert_eq!(full["orig_width"], 2000);
        assert_eq!(pixels(&mut db, &full).dimensions(), (1600, 80));
        req["crop"] = json!([1998, 97, 100, 100]);
        let cropped = call(&mut db, req.clone());
        let crop = pixels(&mut db, &cropped);
        assert_eq!(crop.dimensions(), (2, 3));
        assert_eq!(crop.get_pixel(1, 2), image.get_pixel(1999, 99));
        for invalid in [[2000, 0, 1, 1], [1, 0, 0, 1], [0, 100, 5, 5]] {
            req["crop"] = json!(invalid);
            assert!(!db.handle_json(&req.to_string()).ok);
        }
    }
}

#[test]
fn opaque_photos_choose_smaller_jpeg_but_native_crops_stay_lossless() {
    let mut db = Bridge::open(":memory:").unwrap();
    let mut seed = 1u32;
    let rgb = RgbImage::from_fn(384, 256, |_, _| {
        seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
        Rgb([(seed >> 24) as u8, (seed >> 16) as u8, (seed >> 8) as u8])
    });
    let mut buf = Cursor::new(Vec::new());
    rgb.write_to(&mut buf, ImageFormat::Png).unwrap();
    let mut req = json!({"op":"inspect_media", "data_b64":BASE64_STANDARD.encode(buf.into_inner())});
    let photo = call(&mut db, req.clone());
    assert_eq!(photo["mime_type"], "image/jpeg");
    req["crop"] = json!([0, 0, 384, 256]);
    let result = call(&mut db, req);
    assert_eq!(pixels(&mut db, &result), rgb);
}

#[test]
fn gif_delay_sampling_badges_and_single_frame_drill_down() {
    let mut bytes = Vec::new();
    {
        let mut encoder = GifEncoder::new(&mut bytes);
        for (red, ms) in [(10, 100), (50, 300), (100, 200), (200, 100)] {
            let tile = RgbaImage::from_pixel(32, 20, Rgba([red, 0, 0, 255]));
            encoder.encode_frame(Frame::from_parts(tile, 0, 0, Delay::from_numer_denom_ms(ms, 1))).unwrap();
        }
    }
    let mut db = Bridge::open(":memory:").unwrap();
    let mut req = json!({"op":"inspect_media", "data_b64":BASE64_STANDARD.encode(bytes),
                         "max_edge":400, "start_sec":0.1, "end_sec":0.6, "frames":2});
    let result = call(&mut db, req.clone());
    assert_eq!(result["frame_count"], 4);
    assert_eq!(result["duration_sec"], 0.7);
    assert_eq!(result["sampled_timestamps"], json!([0.1, 0.4]));
    let sheet = pixels(&mut db, &result);
    assert_eq!(sheet.width(), 400);
    for (x, red) in [(0, 50), (200, 100)] {
        assert_eq!(sheet.get_pixel(x + 100, 60)[0], red);
        assert_eq!(sheet.get_pixel(x + 2, 2), &Rgb([8, 10, 14]));
        assert!((x..x + 100).any(|col| *sheet.get_pixel(col, 7) == Rgb([255; 3])));
    }
    req["frames"] = json!(1);
    req["start_sec"] = json!(0.39);
    req["crop"] = json!([5, 6, 3, 4]);
    let detail = call(&mut db, req);
    assert_eq!(detail["sampled_timestamps"], json!([0.4]));
    assert_eq!(pixels(&mut db, &detail), RgbImage::from_pixel(3, 4, Rgb([100, 0, 0])));
}

fn wav(encoding: u16, bits: u16, data: &[u8]) -> Vec<u8> {
    let mut bytes = b"RIFF".to_vec();
    bytes.extend((36 + data.len() as u32).to_le_bytes());
    bytes.extend(b"WAVEfmt \x10\0\0\0");
    bytes.extend(encoding.to_le_bytes());
    bytes.extend(2u16.to_le_bytes());
    bytes.extend(8000u32.to_le_bytes());
    bytes.extend((2000 * u32::from(bits)).to_le_bytes());
    bytes.extend((bits / 4).to_le_bytes());
    bytes.extend(bits.to_le_bytes());
    bytes.extend(b"data");
    bytes.extend((data.len() as u32).to_le_bytes());
    bytes.extend(data);
    bytes
}

#[test]
fn stereo_wav_acoustics_silence_clipping_and_frequency_plot() {
    let mut data = vec![0; 4 * 2400];
    for i in 0..1600 {
        let tone = (16384.0 * (std::f64::consts::TAU * i as f64 / 8.0).sin()) as i16;
        data.extend(tone.to_le_bytes());
        data.extend(if i == 0 { i16::MAX } else { tone }.to_le_bytes());
    }
    let mut db = Bridge::open(":memory:").unwrap();
    let result = call(
        &mut db,
        json!({"op":"inspect_audio", "start_sec":0.1,
        "data_b64":BASE64_STANDARD.encode(wav(1, 16, &data))}),
    );
    let metrics = &result["metrics"];
    assert_eq!(metrics["sample_rate"], 8000);
    assert_eq!(metrics["channels"], 2);
    assert_eq!(metrics["duration_sec"], 0.4);
    assert_eq!(metrics["clipped_samples"], 1);
    assert_eq!(metrics["silence_intervals"], json!([[0.1, 0.3]]));
    assert!(metrics["peak_dbfs"].as_f64().unwrap().abs() < 0.01);
    assert!((metrics["rms_dbfs"].as_f64().unwrap() + 12.04).abs() < 0.05);
    let plot = pixels(&mut db, &result);
    assert_eq!(plot.dimensions(), (1200, 640));
    assert!(plot.get_pixel(614, 10)[0] > 200);
    assert!(plot.get_pixel(901, 531)[0] > 200); // 1 kHz, 1/4 of Nyquist
    assert!(plot.get_pixel(901, 400)[0] < 100);
}
