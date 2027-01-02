"""Media inspection from verified bytes. Only the kernel stores rendered pixels."""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import math
import os
import platform
import shutil
import tempfile
from fractions import Fraction
from pathlib import Path

from agent_runtime.process import run_command

MAX_BYTES = 256 * 1024 * 1024
IMAGES = {'.png', '.jpg', '.jpeg', '.webp', '.bmp', '.gif'}
VIDEO = {'.mp4', '.webm', '.mov', '.mkv', '.m4v', '.avi'}
AUDIO = {'.mp3', '.ogg', '.flac', '.m4a', '.aac', '.opus'}
SUPPORTED = IMAGES | VIDEO | AUDIO | {'.wav'}


def _encode(data: bytes) -> str:
    return base64.b64encode(data).decode('ascii')


def attachment(preview: dict, *, source_key: str | None = None, source_sha256: str | None = None) -> dict:
    item = {k: preview[k] for k in ('mime_type', 'blob_sha256', 'width', 'height')}
    key = preview.get('source_key') if source_key is None else source_key
    sha = preview.get('source_sha256') if source_sha256 is None else source_sha256
    if key is not None:
        item['source_key'] = str(key)
    if sha is not None:
        item['source_sha256'] = str(sha)
    return item


def _options(args: dict) -> dict:
    crop = args.get('crop')
    if crop is not None and not (isinstance(crop, list) and len(crop) == 4
                                 and all(type(n) is int and n >= 0 for n in crop) and min(crop[2:]) > 0):
        raise ValueError('crop requires [x, y, width, height] in pixels with positive width and height')
    frames = args.get('frames', 9)
    if type(frames) is not int or not 1 <= frames <= 16:
        raise ValueError('frames must be an integer between 1 and 16')
    start, end = args.get('start_sec', 0), args.get('end_sec')
    if type(start) not in (int, float) or not math.isfinite(start) or start < 0:
        raise ValueError('start_sec must be a non-negative number')
    if end is not None and (type(end) not in (int, float) or not math.isfinite(end) or end <= start):
        raise ValueError('end_sec must be greater than start_sec')
    return dict(crop=crop, frames=1 if crop else frames, start_sec=start, end_sec=end)


def _visual(preview, header):
    times = preview.get('sampled_timestamps')
    if times:
        kind = 'contact sheet' if len(times) > 1 else 'single frame'
        header += f"\n{kind} at " + ', '.join(f'{t:.3f}s' for t in times)
    if crop := preview.get('crop'):
        header += f'\ncrop {crop}'
    size = preview['width'], preview['height']
    if not times or len(times) == 1:
        native = tuple(crop[2:]) if crop else (preview['orig_width'], preview['orig_height'])
        header += ' (1:1)' if size == native else ' (downscaled)'
    text = f"{header}\nPreview: {size[0]}x{size[1]} {preview['mime_type']}"
    return text, [attachment(preview)]


def _audio(db, data, header, **options):
    result = db.request('inspect_audio', data_b64=_encode(data), **options)
    m = result['metrics']
    silence = ', '.join(f'{a:.3f}–{b:.3f}s' for a, b in m['silence_intervals']) or 'none'
    if options['format'] == 'wav':
        header += f", duration {result['duration_sec']:.3f}s"
    text = (f"{header}\nWaveform + spectrogram: {m['start_sec']:.3f}–{m['end_sec']:.3f}s "
            f"({m['duration_sec']:.3f}s), {m['sample_rate']} Hz, {m['channels']} channel(s)\n"
            f"Peak {m['peak_dbfs']:.2f} dBFS, RMS {m['rms_dbfs']:.2f} dBFS, "
            f"clipped samples: {m['clipped_samples']}\nSilence intervals: {silence}")
    return text, [attachment(result)]


async def inspect(db, suffix: str, data: bytes, arguments: dict, env: dict, *,
                  source_key: str | None = None, source_sha256: str | None = None) -> tuple[str, list[dict]]:
    if len(data) > MAX_BYTES:
        raise ValueError('media exceeds the 256 MiB read limit')
    options = _options(arguments)
    if suffix in IMAGES:
        result = await asyncio.to_thread(db.request, 'inspect_media', data_b64=_encode(data), **options)
        header = (f"{result['format']} {result['orig_width']}x{result['orig_height']} "
                  f"{result['color']}, {result['byte_size']} bytes")
        if result.get('frame_count', 1) > 1:
            header += f", {result['frame_count']} frames, {result['duration_sec']:.3f}s"
        text, images = _visual(result, header)
    else:
        header = f'{suffix[1:].upper()}, {len(data)} bytes'
        if suffix == '.wav':
            text, images = await asyncio.to_thread(_audio, db, data, header, format='wav',
                                                   start_sec=options['start_sec'], end_sec=options['end_sec'])
        else:
            ffmpeg, probe = (_find(name, env) for name in ('ffmpeg', 'ffprobe'))
            if not ffmpeg or not probe:
                return f'{header}; header {data[:16].hex(" ")}. Install ffmpeg and ffprobe to preview.', []
            # Both programs only ever see this copy, never the path supplied to read.
            with tempfile.TemporaryDirectory(prefix='steward-media-') as directory:
                with tempfile.NamedTemporaryFile(dir=directory, suffix=suffix, delete=False) as stream:
                    await asyncio.to_thread(stream.write, data)
                text, images = await _container(db, stream.name, header, env, ffmpeg, probe, **options)
    if source_key is not None and images:
        sha = source_sha256 if source_sha256 is not None else hashlib.sha256(data).hexdigest()
        images = [attachment(img, source_key=source_key, source_sha256=sha) for img in images]
    return text, images


def _find(name, env):
    search = env.get('PATH', os.defpath)
    for command in (env.get('STEWARD_' + name.upper()), name):
        if command and (path := shutil.which(command, path=search)):
            return path
    if 'microsoft' in platform.release().lower() or env.get('WSL_DISTRO_NAME'):
        exe = name + '.exe'
        return shutil.which(exe, path=search) or next((str(p) for p in Path('/mnt/c').glob(f'ffmpeg*/bin/{exe}')
                                                       if os.access(p, os.X_OK)), None)
    return None


async def _run(env, *args):
    result = await run_command(list(args), env=env, timeout=12, max_output=64 * 1024 * 1024,
                               stdin=asyncio.subprocess.DEVNULL)
    if result.status == 'TIMEOUT' or result.stdout_truncated:
        raise ValueError(f'{Path(args[0]).name} exceeded the time or output limit')
    if result.returncode:
        raise ValueError(f"{Path(args[0]).name}: {result.stderr[:400].decode(errors='replace').strip()}")
    return result.stdout


async def _container(db, path, header, env, ffmpeg, probe, *, crop, frames, start_sec, end_sec):
    windows = None
    if any(cmd.lower().endswith('.exe') for cmd in (ffmpeg, probe)):
        windows = (await _run(env, 'wslpath', '-w', str(path))).decode().strip()

    def source(command):
        return windows if command.lower().endswith('.exe') else str(path)

    # Exclude network protocols and playlist/concat demuxers for untrusted inputs.
    limits = ('-protocol_whitelist', 'file', '-format_whitelist',
              'mov,mp4,m4a,3gp,3g2,mj2,matroska,webm,avi,mp3,ogg,flac,aac')
    # ffprobe doesn't implement -nostdin; DEVNULL above applies to both programs.
    fields = ('format=duration:stream=index,codec_type,codec_name,width,height,avg_frame_rate,'
              'r_frame_rate,sample_rate,channels,duration:stream_disposition=attached_pic')
    info = json.loads(await _run(env, probe, '-v', 'error', *limits, '-show_entries', fields,
                                 '-of', 'json', source(probe)))
    streams = info.get('streams', [])
    video = next((s for s in streams if s['codec_type'] == 'video'
                  and not s.get('disposition', {}).get('attached_pic')), None)
    audio = next((s for s in streams if s['codec_type'] == 'audio'), None)
    if not (video or audio):
        raise ValueError('no audio or video stream')
    duration = float((video or audio).get('duration') or info.get('format', {}).get('duration') or 0)
    end = min(duration, end_sec or duration) if duration else end_sec
    if end is not None and start_sec >= end:
        raise ValueError(f'start_sec is outside the {duration:.3f}s recording')
    header += f', duration {duration:.3f}s' if duration else ', unknown duration'
    if audio:
        header += (f"\nAudio: {audio['codec_name']}, {audio.get('sample_rate', '?')} Hz, "
                   f"{audio.get('channels', '?')} channel(s)")

    def extract(time, *args):
        return _run(env, ffmpeg, '-nostdin', '-v', 'error', *limits, '-ss', f'{time:.6f}',
                    '-i', source(ffmpeg), *args, 'pipe:1')

    if not video:
        length = min(180, end - start_sec) if end else 180
        pcm = await extract(start_sec, '-t', str(length), '-vn', '-ac', '1', '-ar', '16000', '-f', 's16le')
        return await asyncio.to_thread(_audio, db, pcm, header, format='s16le', sample_rate=16000,
                                       channels=1, offset_sec=start_sec)

    rates = (video.get('avg_frame_rate'), video.get('r_frame_rate'))
    fps = next((float(Fraction(rate)) for rate in rates if rate and rate != '0/0'), 0)
    header += f"\nVideo: {video['codec_name']}, {video['width']}x{video['height']}, {fps:.3f} fps"
    if not end and frames > 1:
        raise ValueError('unknown video duration; specify end_sec or frames=1')
    step = 1 / fps if fps else 0.05
    last = max(start_sec, (end or start_sec) - step)
    if end and fps:
        frames = min(frames, max(1, round((end - start_sec) * fps)))
    tiles = []
    for i in range(frames):
        time = start_sec + (last - start_sec) * i / max(1, frames - 1)
        args = ['-map', f"0:{video['index']}", '-frames:v', '1', '-an']
        if frames > 1:
            args += ['-vf', "scale='min(900,iw)':'min(900,ih)':force_original_aspect_ratio=decrease"]
        png = await extract(time, *args, '-f', 'image2pipe', '-c:v', 'png')
        if not png:
            raise ValueError(f'no video frame at {time:.3f}s')
        if frames == 1:
            preview = await asyncio.to_thread(db.request, 'inspect_media', data_b64=_encode(png), crop=crop)
            preview['sampled_timestamps'] = [time]
            return _visual(preview, header)
        number = round(time * fps) if fps else i
        tiles.append(dict(data_b64=_encode(png), label=f'#{number:03} {time:.2f}s', timestamp_sec=time))
    sheet = await asyncio.to_thread(db.request, 'compose_contact_sheet', frames=tiles)
    return _visual(sheet, header)
