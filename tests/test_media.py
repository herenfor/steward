"""Multimodal read, CAS event pointers and both vision projections."""
import asyncio
import base64
import hashlib
import io
import json
import os
import struct
import subprocess
import wave
import zlib
from pathlib import Path
from types import SimpleNamespace

import pytest

from agent_runtime.batch import BatchRunner
from steward import Store, Tools, context, llm, loop, mcp, media, snapshots
from steward.dag import VerificationContract
from steward.llm import ModelReply, ToolCall


def png(width=12, height=8):
    def chunk(tag, data):
        return struct.pack('>I', len(data)) + tag + data + struct.pack('>I', zlib.crc32(tag + data))

    header = struct.pack('>IIBBBBB', width, height, 8, 2, 0, 0, 0)
    raw = (b'\0' + b'\xff\x77\0' * width) * height
    return b'\x89PNG\r\n\x1a\n' + chunk(b'IHDR', header) + chunk(b'IDAT', zlib.compress(raw)) + chunk(b'IEND', b'')


JPEG = base64.b64decode(
    '/9j/4AAQSkZJRgABAgAAAQABAAD//gAPTGF2YzYyLjMuMTAxAP/bAEMACAQEBAQEBQUFBQUFBgYGBgYGBgYGBgYGBgcH'
    'BwgICAcHBwYGBwcICAgICQkJCAgICAkJCgoKDAwLCw4ODhERFP/EAEwAAQEAAAAAAAAAAAAAAAAAAAAGAQEBAAAAAAAAAA'
    'AAAAAAAAAGBxABAAAAAAAAAAAAAAAAAAAAABEBAAAAAAAAAAAAAAAAAAAAAP/AABEIAAoAEAMBIgACEQADEQD/2gAMAwEAAhEDEQA/AIsATX9//9k=')


def gif():
    # 1x1, two palette entries, alternating 100ms frames.
    head = b'GIF89a\x01\0\x01\0\x80\0\0\0\0\0\xff\0\0'
    frame = b'!\xf9\x04\0\x0a\0\0\0,\0\0\0\0\x01\0\x01\0\0\x02\x02'
    return head + b''.join(frame + bytes([code, 1, 0]) for code in (68, 76, 68, 76)) + b';'


@pytest.fixture
def repo(tmp_path):
    root = tmp_path / 'workspace'
    root.mkdir()
    with Store(tmp_path / 'session.db', blob_pool=tmp_path / 'blobs.db') as store:
        yield store, root


def read(tools, name, **options):
    inv = tools.invocation('read', dict(file_path=str(name), **options), 'read-id')
    text = asyncio.run(inv.spec.tool())
    return text, tools.pop_media('read-id')


def pixels(store, images):
    image, = images
    assert 'data' not in image and image['mime_type'] == 'image/png'
    raw = base64.b64decode(store.hydrate_image(image)['data'])
    assert raw.startswith(b'\x89PNG') and hashlib.sha256(raw).hexdigest() == image['blob_sha256']
    return struct.unpack('>II', raw[16:24])


def test_images_crop_snapshot_and_scope(repo, tmp_path):
    store, root = repo
    (root / 'screen.PNG').write_bytes(png(3200, 80))
    (root / 'photo.jpg').write_bytes(JPEG)
    (root / 'icon.svg').write_text('<svg/>')
    mount = tmp_path / 'mount'
    mount.mkdir()
    (mount / 'mounted.png').write_bytes(png())
    (root / 'link.png').symlink_to(mount / 'mounted.png')
    (mount / 'bad.png').symlink_to(root / 'screen.PNG')
    tools = Tools(db=store.db, workspace=root, read_roots=[mount])
    props = tools.definitions()[0]['function']['parameters']['properties']
    assert {'start_sec', 'end_sec', 'frames', 'crop', 'offset', 'outline', 'limit'} <= props.keys()
    assert '1: <svg/>' in read(tools, 'icon.svg')[0]
    text, images = read(tools, 'screen.PNG')
    assert '3200x80' in text and 'downscaled' in text and pixels(store, images) == (1600, 40)
    text, images = read(tools, 'photo.jpg', crop=[10, 5, 12, 2])
    assert 'JPEG 16x10' in text and '1:1' in text and pixels(store, images) == (6, 2)
    assert pixels(store, read(tools, mount / 'mounted.png')[1]) == (12, 8)
    for path in ('link.png', mount / 'bad.png'):
        assert 'symlink' in read(tools, path)[0]
    for opts in [dict(crop=[-1, 0, 1, 1]), dict(crop=[16, 1, 1, 1]), dict(frames=True),
                 dict(frames=17), dict(end_sec=1, start_sec=1), dict(start_sec=-1)]:
        text, images = read(tools, 'photo.jpg', **opts)
        assert text.startswith('Error:') and not images
    tree = snapshots.capture(store.db, root)
    (root / 'screen.PNG').unlink()
    diskless = Tools(db=store.db, tree_id=tree, snapshot_root=root, read_only_probe=True, spill_dir=None)
    assert pixels(store, read(diskless, root / 'screen.PNG', crop=[8, 8, 50, 20])[1]) == (50, 20)
    assert snapshots.read_bytes(store.db, tree, 'photo.jpg') == JPEG
    with pytest.raises(ValueError, match='too large'):
        snapshots.read_bytes(store.db, tree, 'photo.jpg', max_bytes=2)


def test_native_gif_window_and_audio_without_ffmpeg(repo, monkeypatch):
    store, root = repo
    monkeypatch.setattr(media, '_find', lambda *_: pytest.fail('native formats must not probe ffmpeg'))
    (root / 'loop.gif').write_bytes(gif())
    buffer = io.BytesIO()
    with wave.open(buffer, 'wb') as writer:
        writer.setparams((1, 2, 8000, 0, 'NONE', ''))
        writer.writeframes(b'\0\0' * 2400 + b'\xff\x7f\0\x80' * 800)
    (root / 'clip.wav').write_bytes(buffer.getvalue())
    tools = Tools(db=store.db, tree_id=snapshots.capture(store.db, root), spill_dir=None)
    text, images = read(tools, 'loop.gif', frames=2, start_sec=0.1, end_sec=0.3)
    assert '4 frames' in text and 'contact sheet at 0.100s, 0.200s' in text
    assert 1 < max(pixels(store, images)) <= 1800
    text, images = read(tools, 'loop.gif', frames=1, start_sec=0.3)
    assert 'single frame at 0.300s' in text and pixels(store, images) == (1, 1)
    text, images = read(tools, 'clip.wav', start_sec=0.1, end_sec=0.4)
    assert pixels(store, images) == (1200, 640)
    assert 'spectrogram' in text and '8000 Hz' in text and 'RMS -4.77 dBFS' in text
    assert 'clipped samples: 800' in text and '0.100–0.300s' in text


def test_concurrent_read_and_mcp_images_commit_and_project_both_apis(repo):
    store, root = repo
    (root / 'a.png').write_bytes(png(20, 30))
    data = base64.b64encode(png()).decode()
    bus = mcp.McpBus({})
    bus.clients['test'] = SimpleNamespace(request=lambda method, _: (
        {'contents': [{'uri': 'mock://img', 'mimeType': 'image/png', 'blob': data}]} if method == 'resources/read'
        else {'content': [{'type': 'text', 'text': 'hello'}, {'type': 'image', 'mimeType': 'image/png', 'data': data}]}))
    bus._tools['test'] = {'shot': {'annotations': {'readOnlyHint': True}}}
    tools = mcp.McpTools(db=store.db, workspace=root, mcp_bus=bus)
    branch = store.create_root(root)
    store.append_user(branch, 'look', images=[{'mime_type': 'image/png', 'data': data}])
    calls = [ToolCall('a', 'read', {'file_path': 'a.png'}),
             ToolCall('b', 'mcp_call', {'server': 'test', 'tool': 'shot'}),
             ToolCall('c', 'write', {'file_path': 'note', 'content': 'ok'}),
             ToolCall('d', 'mcp_call', {'server': 'test', 'uri': 'mock://img'})]

    async def reply(*args, **kwargs):
        return ModelReply(tool_calls=calls, reasoning='visual plan')

    asyncio.run(loop.step(store, branch, SimpleNamespace(complete=reply), tools, BatchRunner(3)))
    raw = store.raw_chain(branch)
    assert data not in json.dumps(raw) and not tools.pop_media(f'{branch}:a')
    node = raw[-1]['messages']
    assert [m['role'] for m in node][-6:] == ['tool', 'tool', 'context', 'tool', 'tool', 'context']
    assert all(isinstance(m['content'], str) and 'images' not in m for m in node if m['role'] == 'tool')
    assert 'hello' in node[-5]['content'] and 'a, b' in node[-4]['content']
    assert [img['width'] for m in node if m.get('tool_media') for img in m['images']] == [20, 12, 12]
    messages = context.build_step_messages(store, branch, None, tools, VerificationContract(None, ()), None)
    chat = llm._clean_messages(messages)
    assert not any('tool_media' in m for m in chat)
    assistant = next(i for i, m in enumerate(chat) if m['role'] == 'assistant')
    assert chat[assistant]['reasoning_content'] == 'visual plan'
    assert [m['role'] for m in chat[assistant + 1:]] == ['tool'] * 4 + ['user'] * 2
    assert chat[-1]['content'][1]['image_url']['url'].startswith('data:image/png;base64,')
    _, items = llm._responses_input(messages, 'vision')
    assert items[-1]['content'][1]['type'] == 'input_image'
    assert items[-1]['content'][1]['image_url'] == chat[-1]['content'][1]['image_url']['url']
    outputs = [item['output'] for item in items if item.get('type') == 'function_call_output']
    assert len(outputs) == 4 and all(type(o) is str for o in outputs)


def test_window_evicts_individual_images_before_hydration_and_respects_fold(repo, monkeypatch):
    store, _ = repo
    branch = store.create_root(None)
    tools = Tools(db=store.db, permissions='read-only')
    images = [dict(mime_type='image/png', data=base64.b64encode(png(w)).decode()) for w in range(1, 13)]
    store.append_user(branch, 'pin this', images=images[:1])
    for group in [images[1:3], images[3:6], images[6:]]:
        head = store.append_node(branch, [dict(role='context', content='preview', tool_media=True, images=group)])
    loaded = []
    request = store.db.request

    def observe(op, **kw):
        if op == 'read_blob':
            loaded.append(kw['sha256'])
        return request(op, **kw)

    monkeypatch.setattr(store.db, 'request', observe)
    messages, _ = context.prepare_step_messages(store, branch, None, tools, None, None)
    assert 'images' not in messages[1] and 'evicted' in messages[1]['content']
    assert 'images' not in messages[2] and 'evicted' in messages[2]['content']
    assert len(messages[3]['images']) == 6
    assert len(loaded) == 7
    assert [img['data'] for m in messages for img in m.get('images', [])] == [
        img['data'] for img in [images[0], *images[-6:]]]
    assert 'images' in store.projection(branch)[1]
    store.record_fold(branch, head, None, 'summary')
    folded = context.build_step_messages(store, branch, None, tools, None, None)
    assert not any(m.get('tool_media') for m in folded) and len(loaded) == 8


def test_ffmpeg_arguments_staging_limits_and_missing_fallback(repo, monkeypatch):
    store, root = repo
    original = root / 'untrusted.mp4'
    original.write_bytes(b'container')
    tools = Tools(db=store.db, workspace=root, permissions='read-only')
    monkeypatch.setattr(media, '_find', lambda *_: None)
    text, images = read(tools, original)
    assert '9 bytes' in text and 'ffmpeg' in text and not images
    monkeypatch.setattr(media, '_find', lambda name, _: name)
    staged = []

    async def fake(argv, **kwargs):
        assert kwargs['stdin'] == asyncio.subprocess.DEVNULL and 0 < kwargs['timeout'] < 30
        if argv[0] == 'ffprobe':
            path = Path(argv[-1])
            assert path != original and path.read_bytes() == b'container'
            assert path.parent.stat().st_mode & 0o777 == 0o700
            staged.append(path)
            out = json.dumps({'format': {'duration': '3600'}, 'streams': [
                {'index': 0, 'codec_type': 'audio', 'codec_name': 'aac'}]}).encode()
        else:
            assert '-nostdin' in argv and argv[argv.index('-i') + 1] == str(staged[-1])
            assert '-vn' in argv and 's16le' in argv and float(argv[argv.index('-t') + 1]) == 180
            out = b'\0\0' * 1600
        return SimpleNamespace(stdout=out, returncode=0, status='DONE', stdout_truncated=False)

    monkeypatch.setattr(media, 'run_command', fake)
    text, images = read(tools, original, start_sec=10)
    assert '10.000–10.100s' in text and pixels(store, images) == (1200, 640)
    assert not staged[0].exists()
    (root / 'alias.mp4').symlink_to(original)
    assert 'symlink' in read(tools, 'alias.mp4')[0] and len(staged) == 1


@pytest.mark.parametrize('kind', ['video', 'crop', 'audio'])
def test_real_ffmpeg_pipeline(repo, kind):
    store, root = repo
    ffmpeg = media._find('ffmpeg', os.environ)
    if not ffmpeg or not media._find('ffprobe', os.environ):
        pytest.skip('optional ffmpeg/ffprobe not installed')
    tools = Tools(db=store.db, workspace=root)
    args = [ffmpeg, '-nostdin', '-v', 'error', '-f', 'lavfi', '-i', 'sine=duration=1']
    if kind == 'audio':
        path = root / 'tone.flac'
        args += ['-f', 'flac']
    else:
        path = root / 'movie.mp4'
        args += ['-f', 'lavfi', '-i', 'testsrc=size=64x48:rate=5:duration=1', '-c:v', 'mpeg4',
                 '-movflags', 'frag_keyframe+empty_moov', '-f', 'mp4']
    path.write_bytes(subprocess.check_output([*args, 'pipe:1'], timeout=3))
    opts = {'crop': [3, 2, 13, 8]} if kind == 'crop' else {'frames': 2}
    text, images = read(tools, path, start_sec=0.2, end_sec=0.8, **opts)
    assert 'Audio:' in text, text
    if kind == 'audio':
        assert 'spectrogram' in text and '16000 Hz' in text and pixels(store, images) == (1200, 640)
    elif kind == 'crop':
        assert 'single frame' in text and pixels(store, images) == (13, 8)
    else:
        assert '64x48' in text and 'contact sheet at 0.200s, ' in text
        # AAC priming can slightly change the reported average frame rate.
        assert 0.5 < float(text.split('0.200s, ')[1].split('s')[0]) < 0.8
        assert max(pixels(store, images)) <= 1800


def test_workspace_write_external_media_and_mount_symlink_containment(repo, tmp_path):
    store, root = repo
    scratch = tmp_path / 'promo-scratch'
    scratch.mkdir()
    shot = scratch / 'frame.png'
    shot.write_bytes(png(40, 24))

    # Default workspace-write permits explicit external host media reads (including ../ paths), matching text read.
    ws_tools = Tools(db=store.db, workspace=root, permissions='workspace-write')
    rel_ext = os.path.relpath(shot, root)
    text, images = read(ws_tools, rel_ext)
    assert 'PNG 40x24' in text and pixels(store, images) == (40, 24)

    # read-only still blocks external paths outside workspace.
    ro_tools = Tools(db=store.db, workspace=root, permissions='read-only')
    err_text, err_imgs = read(ro_tools, str(shot))
    assert err_text.startswith('Error:') and not err_imgs

    # --read-dir mount enforces O_NOFOLLOW containment against internal symlinks escaping the mount.
    mount_dir = tmp_path / 'mounted-docs'
    mount_dir.mkdir()
    (mount_dir / 'ok.png').write_bytes(png(20, 16))
    (mount_dir / 'escape.png').symlink_to(shot)
    mounted_tools = Tools(db=store.db, workspace=root, permissions='read-only', read_roots=[mount_dir])
    ok_text, ok_imgs = read(mounted_tools, str(mount_dir / 'ok.png'))
    assert 'PNG 20x16' in ok_text and pixels(store, ok_imgs) == (20, 16)
    esc_text, esc_imgs = read(mounted_tools, str(mount_dir / 'escape.png'))
    assert esc_text.startswith('Error:') and not esc_imgs

