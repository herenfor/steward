use super::{AudioRequest, Preview, font};
use crate::display_error;
use base64::{Engine, prelude::BASE64_STANDARD};
use image::{Rgb, RgbImage};
use serde_json::json;
use std::f64::consts::TAU;

struct Signal<'a> {
    data: &'a [u8],
    rate: u32,
    channels: u16,
    width: usize,
    float: bool,
}

impl<'a> Signal<'a> {
    fn wav(bytes: &'a [u8]) -> Result<Self, String> {
        if !bytes.starts_with(b"RIFF") || bytes.get(8..12) != Some(b"WAVE") {
            return Err("expected a RIFF WAVE file".into());
        }
        let (mut fmt, mut data) = (None, None);
        let mut rest = &bytes[12..];
        while rest.len() >= 8 {
            let len = u32::from_le_bytes(rest[4..8].try_into().unwrap()) as usize;
            let chunk = rest.get(8..8 + len).ok_or("truncated WAV chunk")?;
            match &rest[..4] {
                b"fmt " if len >= 16 => fmt = Some(chunk),
                b"data" => data = Some(chunk),
                _ => {}
            }
            rest = rest.get(8 + len + len % 2..).unwrap_or_default();
        }
        let fmt = fmt.ok_or("missing WAV fmt chunk")?;
        let word = |i| u16::from_le_bytes([fmt[i], fmt[i + 1]]);
        let mut encoding = word(0);
        if encoding == 0xfffe && fmt.len() >= 40 {
            // WAVE_FORMAT_EXTENSIBLE
            encoding = word(24);
        }
        let bits = word(14);
        if !matches!((encoding, bits), (1, 8 | 16 | 24 | 32) | (3, 32)) {
            return Err("WAV must contain 8/16/24/32-bit PCM or 32-bit float samples".into());
        }
        Ok(Self {
            data: data.ok_or("missing WAV data chunk")?,
            rate: u32::from_le_bytes(fmt[4..8].try_into().unwrap()),
            channels: word(2),
            width: usize::from(bits / 8),
            float: encoding == 3,
        })
    }

    fn samples(&self, frame: &'a [u8]) -> impl Iterator<Item = f64> + '_ {
        frame.chunks_exact(self.width).map(|b| match b {
            [a] => (f64::from(*a) - 128.0) / 128.0,
            [a, b] => f64::from(i16::from_le_bytes([*a, *b])) / 32768.0,
            [a, b, c] => f64::from(i32::from_le_bytes([0, *a, *b, *c])) / 2147483648.0,
            _ if self.float => f64::from(f32::from_le_bytes(b.try_into().unwrap())),
            _ => f64::from(i32::from_le_bytes(b.try_into().unwrap())) / 2147483648.0,
        })
    }
}

const LEFT: u32 = 64;
const WIDTH: usize = 1100;
const N: usize = 1024;
const GRID: Rgb<u8> = Rgb([83, 91, 111]);

fn dbfs(amplitude: f64) -> f64 {
    20.0 * amplitude.max(1e-6).log10()
}

pub(crate) fn inspect(input: AudioRequest) -> Result<Preview, String> {
    let bytes = BASE64_STANDARD.decode(input.data_b64).map_err(display_error)?;
    let signal = match input.format.as_deref().unwrap_or("wav") {
        "wav" => Signal::wav(&bytes)?,
        "s16le" => Signal {
            data: &bytes,
            rate: input.sample_rate.unwrap_or(16000),
            channels: input.channels.unwrap_or(1),
            width: 2,
            float: false,
        },
        _ => return Err("expected wav or s16le audio".into()),
    };
    let stride = signal.width * usize::from(signal.channels);
    if signal.rate == 0 || stride == 0 || signal.data.len() % stride != 0 {
        return Err("invalid sample rate, channels or partial audio frame".into());
    }
    let rate = f64::from(signal.rate);
    let duration = (signal.data.len() / stride) as f64 / rate;
    let (start, end) = input.window.bounds(duration)?;
    let first = (start * rate).round() as usize;
    let last = (end * rate).round() as usize;
    if first == last {
        return Err("empty audio window".into());
    }
    let count = last - first;
    let frame = |i: usize| &signal.data[(first + i) * stride..(first + i + 1) * stride];
    let time = |i: usize| input.offset_sec.unwrap_or_default() + (first + i) as f64 / rate;
    let positive_rail = if signal.float { 1.0 } else { 1.0 - 2f64.powi(1 - 8 * signal.width as i32) };
    let (mut peak, mut energy, mut clipped) = (0f64, 0.0, 0u64);
    let mut silent_since = None;
    let mut intervals = Vec::new();
    let mut silence = |index: usize, quiet: bool| {
        if quiet {
            silent_since.get_or_insert(index);
        } else if let Some(begin) = silent_since.take()
            && (index - begin) as f64 >= rate * 0.15
            && intervals.len() < 12
        {
            intervals.push([time(begin), time(index)]);
        }
    };

    let mut plot = RgbImage::from_pixel(1200, 640, Rgb([14, 18, 30]));
    let spectrum = Spectrum::new();
    let y = |v: f64| (150.0 - 125.0 * v.clamp(-1.0, 1.0)).round() as u32;
    for col in 0..WIDTH {
        let x = LEFT + col as u32;
        let a = col * count / WIDTH;
        let b = (col + 1) * count / WIDTH;
        let (mut lo, mut hi, mut sum) = (f64::INFINITY, f64::NEG_INFINITY, 0.0);
        let before = clipped;
        // Preserve both rails and measure energy across channels, even in anti-phase stereo.
        for i in a..b.max(a + 1) {
            let mut level = 0f64;
            for v in signal.samples(frame(i)) {
                if !v.is_finite() {
                    return Err("non-finite WAV sample".into());
                }
                lo = lo.min(v);
                hi = hi.max(v);
                level = level.max(v.abs());
                sum += v * v;
                if b > a && (v <= -1.0 || v >= positive_rail) {
                    clipped += 1;
                }
            }
            if b > a {
                peak = peak.max(level);
                silence(i, level < 0.0031622776601683794); // -50 dBFS
            }
        }
        if b > a {
            energy += sum;
        }
        let rms = (sum / ((b - a).max(1) * usize::from(signal.channels)) as f64).sqrt();
        for row in y(hi)..=y(lo) {
            plot.put_pixel(x, row, Rgb([26, 128, 174]));
        }
        for row in y(rms)..=y(-rms) {
            plot.put_pixel(x, row, Rgb([113, 233, 220]));
        }
        if clipped != before {
            for row in 8..24 {
                plot.put_pixel(x, row, Rgb([255, 63, 61]));
            }
        }
        spectrum.column(&mut plot, x, |j| {
            let i = (a + b) / 2 + j;
            if (N / 2..count + N / 2).contains(&i) {
                signal.samples(frame(i - N / 2)).sum::<f64>() / f64::from(signal.channels)
            } else {
                0.0
            }
        });
    }
    silence(count, false);
    axes(&mut plot, rate, time(0), time(count));
    let metrics = json!({
        "start_sec":time(0), "end_sec":time(count), "duration_sec":count as f64 / rate,
        "sample_rate":signal.rate, "channels":signal.channels, "peak_dbfs":dbfs(peak),
        "rms_dbfs":dbfs((energy / (count * usize::from(signal.channels)) as f64).sqrt()),
        "clipped_samples":clipped, "silence_intervals":intervals,
    });
    Ok(Preview {
        image: plot.into(),
        metadata: json!({"metrics":metrics,"duration_sec":duration}),
        lossless: true,
    })
}

fn axes(plot: &mut RgbImage, rate: f64, start: f64, end: f64) {
    for (row, label) in [(25, "1"), (150, "0"), (275, "-1")] {
        font::text(plot, 26, row - 7, label, 2);
    }
    for i in 0..=5 {
        let x = LEFT + (i * WIDTH / 5) as u32;
        for row in (25..276).chain(325..601).step_by(4) {
            plot.put_pixel(x, row, GRID);
        }
        let label = format!("{:.2}s", start + (end - start) * i as f64 / 5.0);
        let left = (x - 32).min(1200u32.saturating_sub(label.len() as u32 * 12));
        for top in [290, 614] {
            font::text(plot, left, top, &label, 2);
        }
    }
    for i in 0..=4 {
        let row = 600 - i * 69;
        let hz = rate * f64::from(i) / 8.0;
        let label = if hz >= 1000.0 { format!("{:.1}kHz", hz / 1000.0) } else { format!("{hz:.0}Hz") };
        font::text(plot, 5, row - 3, &label, 1);
        for x in (LEFT..LEFT + WIDTH as u32).step_by(8) {
            plot.put_pixel(x, row, GRID);
        }
    }
}

struct Spectrum {
    hann: [f64; N],
    roots: [(f64, f64); N / 2],
}

impl Spectrum {
    fn new() -> Self {
        Self {
            hann: std::array::from_fn(|i| 0.5 - 0.5 * (TAU * i as f64 / (N - 1) as f64).cos()),
            roots: std::array::from_fn(|i| (-TAU * i as f64 / N as f64).sin_cos()),
        }
    }

    fn column(&self, image: &mut RgbImage, x: u32, sample: impl Fn(usize) -> f64) {
        // Bit-reversed Hann window, then iterative radix-2 FFT butterflies.
        let mut bins = [(0.0, 0.0); N];
        for (i, w) in self.hann.iter().enumerate() {
            bins[i.reverse_bits() >> (usize::BITS - N.ilog2())].0 = sample(i) * w;
        }
        let mut span = 2;
        while span <= N {
            for chunk in bins.chunks_exact_mut(span) {
                let (left, right) = chunk.split_at_mut(span / 2);
                for (j, (a, b)) in left.iter_mut().zip(right).enumerate() {
                    let (s, c) = self.roots[j * N / span];
                    let (re, im) = (b.0 * c - b.1 * s, b.0 * s + b.1 * c);
                    *b = (a.0 - re, a.1 - im);
                    *a = (a.0 + re, a.1 + im);
                }
            }
            span *= 2;
        }
        for row in 0..276 {
            let (re, im) = bins[row * (N / 2) / 276];
            let db = dbfs(re.hypot(im) * 4.0 / N as f64);
            image.put_pixel(x, 600 - row as u32, magma((db + 90.0) / 90.0));
        }
    }
}

fn magma(level: f64) -> Rgb<u8> {
    const COLORS: [[f64; 3]; 6] = [
        [4., 3., 16.],
        [47., 17., 99.],
        [130., 37., 129.],
        [211., 67., 105.],
        [251., 135., 97.],
        [252., 253., 191.],
    ];
    let value = level.clamp(0.0, 1.0) * 5.0;
    let i = (value as usize).min(4);
    Rgb(std::array::from_fn(|c| {
        let base = COLORS[i][c];
        (base + (value - i as f64) * (COLORS[i + 1][c] - base)) as u8
    }))
}
