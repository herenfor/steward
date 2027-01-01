"""O(1) bounded-memory streaming line reader, previewer, grepper, and RAM sparse index.

Zero disk sidecars, zero SQLite tables:
- Process-wide LRU sparse line-offset cache bounded strictly to <= 16 files x 2,048 uint64
  checkpoints (<= 256 KiB total offset payload across the entire process lifetime).
- Fixed 64 KiB chunk streaming with per-chunk CR frame collapsing and mega-line overflow
  so 100 MB+ single-line progress bars or minified dumps stay within < 256 KiB heap.
"""
from __future__ import annotations

from array import array
import codecs
from collections import OrderedDict, deque
from dataclasses import dataclass
import os
import re
import threading
import time
from typing import BinaryIO, Callable

CHUNK_BYTES = 65_536
MEGA_FRAME_BYTES = 32_768
INITIAL_STRIDE = 1_024
MAX_CHECKPOINTS = 2_048
MAX_CACHED_FILES = 16
MIN_INDEX_FILE_BYTES = 65_536
_SGR = re.compile(rb"\x1b\[[0-9:;]*m")


@dataclass(slots=True)
class SparseLineIndex:
    stride: int
    total_lines: int
    offsets: array  # 'Q' uint64 byte offsets: offsets[j] == start byte of 1-based line (1 + j * stride)


class _IndexBuilder:
    __slots__ = ("stride", "offsets", "next_cp", "lf_count", "total_bytes", "ended_lf")

    def __init__(self) -> None:
        self.stride = INITIAL_STRIDE
        self.offsets = array("Q")
        self.next_cp = 0
        self.lf_count = 0
        self.total_bytes = 0
        self.ended_lf = False

    def feed_chunk(self, buf: bytes) -> None:
        n = len(buf)
        if n == 0:
            return
        if self.total_bytes == 0:
            self.offsets.append(0)
            self.next_cp = self.stride
        base_pos = self.total_bytes
        n_lf = buf.count(b"\n")
        if self.lf_count + n_lf >= self.next_cp:
            search_from = 0
            rem_to_cp = self.next_cp - self.lf_count
            while True:
                idx = -1
                for _ in range(rem_to_cp):
                    idx = buf.find(b"\n", search_from)
                    if idx < 0:
                        break
                    search_from = idx + 1
                if idx < 0:
                    break
                self._record(base_pos + idx + 1)
                rem_to_cp = self.stride
        self.lf_count += n_lf
        self.total_bytes += n
        self.ended_lf = buf[-1] == 0x0A

    def _record(self, byte_offset: int) -> None:
        if len(self.offsets) == MAX_CHECKPOINTS:
            for j in range(MAX_CHECKPOINTS // 2):
                self.offsets[j] = self.offsets[2 * j]
            del self.offsets[MAX_CHECKPOINTS // 2 :]
            self.stride *= 2
        self.offsets.append(byte_offset)
        self.next_cp = len(self.offsets) * self.stride

    def finish(self) -> SparseLineIndex:
        total_lines = self.lf_count + (1 if self.total_bytes > 0 and not self.ended_lf else 0)
        if self.offsets and self.offsets[-1] >= self.total_bytes:
            self.offsets.pop()
        return SparseLineIndex(self.stride, total_lines, self.offsets)


_CACHE_LOCK = threading.Lock()
_INDEX_CACHE: OrderedDict[tuple[int, int, int, int], SparseLineIndex] = OrderedDict()


def _stat_key(fd: int) -> tuple[int, int, int, int] | None:
    try:
        st = os.fstat(fd)
    except OSError:
        return None
    if st.st_size < MIN_INDEX_FILE_BYTES:
        return None
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns)


def get_cached_index(fd: int) -> SparseLineIndex | None:
    key = _stat_key(fd)
    if key is None:
        return None
    with _CACHE_LOCK:
        entry = _INDEX_CACHE.get(key)
        if entry is not None:
            _INDEX_CACHE.move_to_end(key)
        return entry


def put_cached_index(fd: int, key0: tuple[int, int, int, int] | None, index: SparseLineIndex) -> None:
    if key0 is None or _stat_key(fd) != key0:
        return
    with _CACHE_LOCK:
        _INDEX_CACHE[key0] = index
        _INDEX_CACHE.move_to_end(key0)
        while len(_INDEX_CACHE) > MAX_CACHED_FILES:
            _INDEX_CACHE.popitem(last=False)


_SGR_PARAM_RE = re.compile(rb"^[0-9:;]*$")


def _strip_sgr_streaming(data: bytes, carry: bytes, long_digits: int, *, final: bool) -> tuple[bytes, bytes, int, int]:
    """Strip ANSI SGR sequences across chunk boundaries with O(1) carry memory.

    Returns (clean_bytes, new_carry, new_long_digits, dropped_literal_ascii_count).
    """
    extra_ascii = 0
    if long_digits > 0:
        i = 0
        n = len(data)
        while i < n and data[i] in b"0123456789:;":
            i += 1
        long_digits += i
        if i == n:
            return (b"", b"", 0, 2 + long_digits) if final else (b"", b"", long_digits, 0)
        if data[i] == 0x6D:  # 'm' closes long SGR
            data = data[i + 1 :]
        else:
            extra_ascii = 2 + long_digits
            data = data[i:]
        long_digits = 0
    if not carry and b"\x1b" not in data:
        return data, b"", 0, extra_ascii
    buf = carry + data
    if not final:
        esc = buf.rfind(b"\x1b")
        if esc >= 0:
            tail = buf[esc:]
            if tail == b"\x1b" or (tail.startswith(b"\x1b[") and _SGR_PARAM_RE.match(tail[2:])):
                head = _SGR.sub(b"", buf[:esc]) if esc else b""
                if len(tail) > 258:
                    return head, b"", len(tail) - 2, extra_ascii
                return head, tail, 0, extra_ascii
    return _SGR.sub(b"", buf), b"", 0, extra_ascii


class _MegaReadAcc:
    __slots__ = ("is_spill", "max_chars", "decoder", "prefix_parts", "prefix_len",
                 "orig_len", "pending_cr", "sgr_carry", "sgr_long")

    def __init__(self, is_spill: bool, max_chars: int) -> None:
        self.is_spill = is_spill
        self.max_chars = max_chars
        errors = "replace" if is_spill else "strict"
        self.decoder = codecs.getincrementaldecoder("utf-8")(errors)
        self.prefix_parts: list[str] = []
        self.prefix_len = 0
        self.orig_len = 0
        self.pending_cr = 0
        self.sgr_carry = b""
        self.sgr_long = 0

    def _emit_text(self, text: str) -> None:
        if not text:
            return
        if not self.is_spill and self.pending_cr:
            need = max(0, self.max_chars - self.prefix_len)
            if need:
                take = min(self.pending_cr, need)
                self.prefix_parts.append("\r" * take)
                self.prefix_len += take
            self.orig_len += self.pending_cr
            self.pending_cr = 0
        need = self.max_chars - self.prefix_len
        if need > 0:
            part = text[:need]
            self.prefix_parts.append(part)
            self.prefix_len += len(part)
        self.orig_len += len(text)

    def feed(self, data: bytes, *, final: bool = False) -> None:
        if self.is_spill:
            clean, self.sgr_carry, self.sgr_long, extra = _strip_sgr_streaming(
                data, self.sgr_carry, self.sgr_long, final=final,
            )
            if extra:
                self.orig_len += extra
            for off in range(0, len(clean), 8192):
                last = final and (off + 8192 >= len(clean))
                self._emit_text(self.decoder.decode(clean[off : off + 8192], final=last))
            if final and not clean:
                self._emit_text(self.decoder.decode(b"", final=True))
            return
        core = data.rstrip(b"\r")
        trailing_cr = len(data) - len(core)
        if core:
            for off in range(0, len(core), 8192):
                self._emit_text(self.decoder.decode(core[off : off + 8192], final=False))
        self.pending_cr += trailing_cr
        if final:
            tail_txt = self.decoder.decode(b"", final=True)
            if tail_txt:
                self._emit_text(tail_txt)
            self.pending_cr = 0

    def result(self) -> tuple[str, int]:
        return "".join(self.prefix_parts), self.orig_len


def _decode_fast_line(raw: bytes, *, is_spill: bool, max_chars: int) -> tuple[str, int]:
    if is_spill:
        core = raw.rstrip(b"\r")
        cr = core.rfind(b"\r")
        if cr >= 0:
            core = core[cr + 1 :]
        if b"\x1b" in core:
            core = _SGR.sub(b"", core)
        text = core.decode("utf-8", "replace")
    else:
        text = raw.rstrip(b"\r").decode("utf-8", "strict")
    return text[:max_chars], len(text)


class _BoundedLineSplitter:
    """Splits arbitrary byte chunks on b'\\n' with O(1) memory per line."""

    __slots__ = ("is_spill", "max_chars", "frame", "pending_cr", "mega")

    def __init__(self, *, is_spill: bool, max_chars: int) -> None:
        self.is_spill = is_spill
        self.max_chars = max_chars
        self.frame = bytearray()
        self.pending_cr = False
        self.mega: _MegaReadAcc | None = None

    def has_partial(self) -> bool:
        return bool(self.frame) or self.pending_cr or (self.mega is not None)

    def feed_segment(self, seg: bytes) -> None:
        if not seg:
            return
        if self.is_spill:
            core = seg.rstrip(b"\r")
            trail_cr = len(core) != len(seg)
            if not core:
                if trail_cr:
                    self.pending_cr = True
                return
            cr = core.rfind(b"\r")
            if cr >= 0:
                self.mega = None
                self.frame.clear()
                self.frame.extend(core[cr + 1 :])
                self.pending_cr = trail_cr
            else:
                if self.pending_cr:
                    self.mega = None
                    self.frame.clear()
                self.frame.extend(core)
                self.pending_cr = trail_cr
        else:
            if self.mega is not None and seg[0] == 0x0D and self.mega.decoder.getstate()[0]:
                self.mega.decoder.decode(b"", final=True)
            self.frame.extend(seg)

        if len(self.frame) > MEGA_FRAME_BYTES:
            if self.mega is None:
                self.mega = _MegaReadAcc(self.is_spill, self.max_chars)
            if not self.is_spill and self.frame[-1] == 0x0D and self.mega.decoder.getstate()[0]:
                pass
            self.mega.feed(bytes(self.frame), final=False)
            self.frame.clear()

    def finish_line(self) -> tuple[str, int]:
        self.pending_cr = False
        if self.mega is not None:
            if self.frame:
                if not self.is_spill and self.frame[0] == 0x0D and self.mega.decoder.getstate()[0]:
                    self.mega.decoder.decode(b"", final=True)
                self.mega.feed(bytes(self.frame), final=True)
                self.frame.clear()
            else:
                self.mega.feed(b"", final=True)
            res = self.mega.result()
            self.mega = None
            return res
        raw = bytes(self.frame)
        self.frame.clear()
        return _decode_fast_line(raw, is_spill=self.is_spill, max_chars=self.max_chars)


def read_stream_paged(
    stream: BinaryIO,
    *,
    is_spill: bool,
    offset: int,
    limit: int,
    max_read_bytes: int,
    max_line_chars: int,
    outline: bool = False,
    markdown: bool = False,
    outline_fn: Callable[[str, bool], str | None] | None = None,
) -> str:
    with stream:
        fd = stream.fileno()
        cached = get_cached_index(fd)
        cap_chars = 4096 if outline else max_line_chars
        splitter = _BoundedLineSplitter(is_spill=is_spill, max_chars=cap_chars)
        selected: list[tuple[int, str]] = []
        used = 0
        done = False
        more_symbols = False

        def on_line(line_no: int, prefix: str, orig_len: int) -> None:
            nonlocal used, done, more_symbols
            if outline:
                assert outline_fn is not None
                sig = outline_fn(prefix, markdown)
                if sig is None:
                    return
                sz = len(f"{line_no}: {sig}\n".encode("utf-8"))
                if len(selected) == limit or used + sz > max_read_bytes:
                    more_symbols = True
                    done = True
                    return
                selected.append((line_no, sig))
                used += sz
                return
            line = (
                prefix[:max_line_chars] + f" ... [line truncated from {orig_len} chars]"
                if orig_len > max_line_chars
                else prefix
            )
            sz = len(f"{line_no}: {line}\n".encode("utf-8"))
            if len(selected) == limit or used + sz > max_read_bytes:
                done = True
                return
            selected.append((line_no, line))
            used += sz

        total = _scan_read_stream(fd, cached, offset, splitter, on_line, lambda: done)

    if total == 0:
        return "(End of file - total 0 lines)"
    if offset > total or (not outline and not selected):
        raise ValueError(f"offset {offset} is beyond end of file ({total} lines)")
    if outline:
        if not selected:
            return f"(No structural symbols found in lines {offset}-{total} of {total}; call read without outline=true.)"
        last = selected[-1][0]
        body = "\n".join(f"{n}: {s}" for n, s in selected)
        footer = (
            f"(Outline showing {len(selected)} symbols through line {last} of {total} lines. "
            f"Use offset={last + 1} for more symbols, or read with offset/limit to inspect code.)"
            if more_symbols
            else f"(Outline complete - {len(selected)} symbols across {total} lines. Use read with offset/limit to inspect code.)"
        )
        return f"{body}\n\n{footer}"
    first, last = selected[0][0], selected[-1][0]
    body = "\n".join(f"{n}: {s}" for n, s in selected)
    footer = (
        f"(End of file - total {total} lines)"
        if last >= total
        else f"(Showing lines {first}-{last} of {total}. Use offset={last + 1} to continue, or outline=true for symbol map.)"
    )
    return f"{body}\n\n{footer}"


def _scan_read_stream(
    fd: int,
    cached: SparseLineIndex | None,
    offset: int,
    splitter: _BoundedLineSplitter,
    on_line: Callable[[int, str, int], None],
    is_done: Callable[[], bool],
) -> int:
    if cached is not None:
        total = cached.total_lines
        if total == 0 or offset > total:
            return total
        cp_idx = min(len(cached.offsets) - 1, (offset - 1) // cached.stride)
        os.lseek(fd, cached.offsets[cp_idx], os.SEEK_SET)
        cur_line = 1 + cp_idx * cached.stride
        builder = None
        key0 = None
    else:
        key0 = _stat_key(fd)
        builder = _IndexBuilder()
        try:
            os.lseek(fd, 0, os.SEEK_SET)
        except OSError:
            pass
        cur_line = 1

    while True:
        if cached is not None and is_done():
            break
        buf = os.read(fd, CHUNK_BYTES)
        if not buf:
            break
        if builder is not None:
            builder.feed_chunk(buf)
        if is_done():
            continue
        if cur_line < offset:
            n_lf = buf.count(b"\n")
            if cur_line + n_lf < offset:
                cur_line += n_lf
                continue
            pos = 0
            for _ in range(offset - cur_line):
                pos = buf.find(b"\n", pos) + 1
            buf = buf[pos:]
            cur_line = offset
            if not buf:
                continue
        pos = 0
        while (nl := buf.find(b"\n", pos)) >= 0:
            splitter.feed_segment(buf[pos:nl])
            p_txt, o_len = splitter.finish_line()
            on_line(cur_line, p_txt, o_len)
            cur_line += 1
            pos = nl + 1
            if is_done():
                break
        if not is_done() and pos < len(buf):
            splitter.feed_segment(buf[pos:])

    if not is_done() and cur_line >= offset and splitter.has_partial():
        p_txt, o_len = splitter.finish_line()
        on_line(cur_line, p_txt, o_len)
    if builder is not None:
        idx = builder.finish()
        put_cached_index(fd, key0, idx)
        return idx.total_lines
    return cached.total_lines  # type: ignore[union-attr]


class _MegaPreviewAcc:
    __slots__ = ("head_cap", "tail_cap", "decoder", "sgr_carry", "sgr_long",
                 "head_buf", "tail_buf", "rendered_len")

    def __init__(self, head_cap: int, tail_cap: int) -> None:
        self.head_cap = head_cap
        self.tail_cap = tail_cap
        self.decoder = codecs.getincrementaldecoder("utf-8")("replace")
        self.sgr_carry = b""
        self.sgr_long = 0
        self.head_buf = bytearray()
        self.tail_buf = bytearray()
        self.rendered_len = 0

    def _push_utf8(self, enc: bytes) -> None:
        if not enc:
            return
        n = len(enc)
        self.rendered_len += n
        if len(self.head_buf) < self.head_cap:
            take = min(n, self.head_cap - len(self.head_buf))
            self.head_buf.extend(enc[:take])
        if self.tail_cap > 0:
            if n >= self.tail_cap:
                self.tail_buf.clear()
                self.tail_buf.extend(enc[-self.tail_cap :])
            else:
                over = len(self.tail_buf) + n - self.tail_cap
                if over > 0:
                    del self.tail_buf[:over]
                self.tail_buf.extend(enc)

    def feed(self, data: bytes, *, final: bool = False) -> None:
        clean, self.sgr_carry, self.sgr_long, extra = _strip_sgr_streaming(
            data, self.sgr_carry, self.sgr_long, final=final,
        )
        if extra:
            self.rendered_len += extra
        for off in range(0, len(clean), 8192):
            last = final and (off + 8192 >= len(clean))
            sub = clean[off : off + 8192]
            if not self.decoder.getstate()[0] and sub.isascii():
                self._push_utf8(sub)
                if last:
                    self.decoder.decode(b"", final=True)
            else:
                txt = self.decoder.decode(sub, final=last)
                if txt:
                    self._push_utf8(txt.encode("utf-8"))
        if final and not clean:
            txt = self.decoder.decode(b"", final=True)
            if txt:
                self._push_utf8(txt.encode("utf-8"))

    def finish(self) -> tuple[int, bytes, bytes]:
        self._push_utf8(b"\n")
        return self.rendered_len, bytes(self.head_buf), bytes(self.tail_buf)


def bash_preview_stream(
    stream: BinaryIO,
    spill: object,
    *,
    max_bytes: int,
    head_bytes: int,
    tail_bytes: int,
    tip: str,
) -> tuple[str, bool]:
    fd = None
    key0 = None
    builder = None
    try:
        fd = stream.fileno()
        key0 = _stat_key(fd)
        if key0 is not None:
            builder = _IndexBuilder()
    except (AttributeError, OSError):
        fd = None

    head_cap = max(max_bytes, head_bytes)
    opening: list[bytes] = []
    tail: deque[bytes] = deque()
    size = opening_size = tail_size = total = last_len = 0
    first = last_tail = b""
    frame = bytearray()
    pending_cr = False
    mega: _MegaPreviewAcc | None = None

    def commit_line() -> None:
        nonlocal pending_cr, mega, total, size, opening_size, tail_size, first, last_len, last_tail
        pending_cr = False
        total += 1
        if mega is not None:
            mega.feed(bytes(frame), final=True)
            frame.clear()
            rlen, lhead, ltail = mega.finish()
            mega = None
        else:
            clean = bytes(frame)
            frame.clear()
            if b"\x1b" in clean:
                clean = _SGR.sub(b"", clean)
            if not clean.isascii():
                clean = clean.decode("utf-8", "replace").encode("utf-8")
            line_b = clean + b"\n"
            rlen = len(line_b)
            lhead = line_b[:head_cap]
            ltail = line_b[-tail_bytes:] if tail_bytes else b""
        size += rlen
        if total == 1:
            first = lhead[:head_bytes]
        if size <= max_bytes:
            opening.append(lhead)
            opening_size = size
        tail.append(ltail)
        tail_size += len(ltail)
        while tail_size > tail_bytes:
            tail_size -= len(tail.popleft())
        last_len, last_tail = rlen, ltail

    def feed_seg(seg: bytes) -> None:
        nonlocal pending_cr, mega
        if not seg:
            return
        core = seg.rstrip(b"\r")
        t_cr = len(core) != len(seg)
        if not core:
            if t_cr:
                pending_cr = True
            return
        cr = core.rfind(b"\r")
        if cr >= 0:
            mega = None
            frame.clear()
            frame.extend(core[cr + 1 :])
            pending_cr = t_cr
        else:
            if pending_cr:
                mega = None
                frame.clear()
            frame.extend(core)
            pending_cr = t_cr
        if len(frame) > MEGA_FRAME_BYTES:
            if mega is None:
                mega = _MegaPreviewAcc(head_cap, tail_bytes)
            mega.feed(bytes(frame), final=False)
            frame.clear()

    def commit_complete_raw(raw: bytes) -> None:
        nonlocal total, size, opening_size, tail_size, first, last_len, last_tail
        total += 1
        core = raw.rstrip(b"\r")
        cr = core.rfind(b"\r")
        if cr >= 0:
            core = core[cr + 1 :]
        if b"\x1b" in core:
            core = _SGR.sub(b"", core)
        if not core.isascii():
            core = core.decode("utf-8", "replace").encode("utf-8")
        line_b = core + b"\n"
        rlen = len(line_b)
        size += rlen
        if total == 1:
            first = line_b[:head_bytes]
        if size <= max_bytes:
            opening.append(line_b[:head_cap])
            opening_size = size
        ltail = line_b[-tail_bytes:] if tail_bytes else b""
        tail.append(ltail)
        tail_size += len(ltail)
        while tail_size > tail_bytes:
            tail_size -= len(tail.popleft())
        last_len, last_tail = rlen, ltail

    while True:
        buf = stream.read(CHUNK_BYTES)
        if not buf:
            break
        if builder is not None:
            builder.feed_chunk(buf)
        if b"\n" not in buf:
            feed_seg(buf)
            continue
        parts = buf.split(b"\n")
        if frame or pending_cr or mega is not None:
            feed_seg(parts[0])
            commit_line()
        else:
            commit_complete_raw(parts[0])
        for mid in parts[1:-1]:
            commit_complete_raw(mid)
        if parts[-1]:
            feed_seg(parts[-1])

    if frame or pending_cr or mega is not None:
        commit_line()
    if fd is not None and builder is not None:
        put_cached_index(fd, key0, builder.finish())

    if size <= max_bytes:
        return b"".join(opening).decode("utf-8"), False
    while opening_size > head_bytes:
        opening_size -= len(opening.pop())
    prefix = b"".join(opening).decode("utf-8") if opening else first.decode("utf-8", "ignore") + "…\n"
    start = len(opening) + 1
    cur_tip = tip

    def marker(end: int) -> str:
        return f"...[truncated lines {start}-{end} of {total}; read offset={start}; full output at {spill}]...{cur_tip}\n"

    room = min(tail_bytes, max_bytes - len((prefix + marker(total)).encode("utf-8")))
    if room <= 0:
        start = 1
        cur_tip = ""
        return marker(total), True
    if last_len > room:
        return prefix + marker(total) + last_tail[-room:].decode("utf-8", "ignore"), True
    while tail_size > room:
        tail_size -= len(tail.popleft())
    return prefix + marker(total - len(tail)) + b"".join(tail).decode("utf-8"), True


class _MegaGrepAcc:
    """O(1) memory sliding-window matcher for single lines exceeding 64 KiB."""

    __slots__ = ("is_spill", "regex", "anchored_start", "decoder", "sgr_carry", "sgr_long",
                 "prefix", "overlap", "hit", "window_idx", "pending_cr")

    def __init__(self, *, is_spill: bool, regex: re.Pattern[str]) -> None:
        self.is_spill = is_spill
        self.regex = regex
        pat = regex.pattern
        self.anchored_start = pat.startswith(("^", r"\A")) and not (regex.flags & re.MULTILINE)
        self.decoder = codecs.getincrementaldecoder("utf-8")("replace" if is_spill else "strict")
        self.sgr_carry = b""
        self.sgr_long = 0
        self.prefix = ""
        self.overlap = ""
        self.hit = False
        self.window_idx = 0
        self.pending_cr = 0

    def _feed_text(self, txt: str, *, can_match: bool) -> None:
        if not txt:
            return
        if not self.is_spill and self.pending_cr:
            crs = "\r" * min(self.pending_cr, max(0, 2048))
            if len(self.prefix) < 501:
                take = min(self.pending_cr, 501 - len(self.prefix))
                self.prefix += "\r" * take
            txt = crs + txt
            self.pending_cr = 0
        if len(self.prefix) < 501:
            self.prefix += txt[: 501 - len(self.prefix)]
        if can_match and not self.hit:
            if self.window_idx == 0 or not self.anchored_start:
                win = self.overlap + txt
                if self.regex.search(win):
                    self.hit = True
                self.overlap = win[-2048:]
            self.window_idx += 1

    def feed(self, data: bytes, *, final: bool, can_match: bool) -> None:
        if self.is_spill:
            clean, self.sgr_carry, self.sgr_long, _ = _strip_sgr_streaming(
                data, self.sgr_carry, self.sgr_long, final=final,
            )
            for off in range(0, len(clean), 16384):
                last = final and (off + 16384 >= len(clean))
                self._feed_text(self.decoder.decode(clean[off : off + 16384], final=last), can_match=can_match)
            if final and not clean:
                self._feed_text(self.decoder.decode(b"", final=True), can_match=can_match)
            return
        core = data.rstrip(b"\r")
        t_cr = len(data) - len(core)
        if core:
            for off in range(0, len(core), 16384):
                self._feed_text(self.decoder.decode(core[off : off + 16384], final=False), can_match=can_match)
        if t_cr and self.decoder.getstate()[0]:
            self.decoder.decode(b"", final=True)
        self.pending_cr += t_cr
        if final:
            tail = self.decoder.decode(b"", final=True)
            if tail:
                self._feed_text(tail, can_match=can_match)
            self.pending_cr = 0


def grep_stream_file(
    stream: BinaryIO,
    display: str,
    regex: re.Pattern[str],
    context: tuple[int, int],
    chunks: list[str],
    used: int,
    match_count: int,
    *,
    is_spill: bool,
    max_matches: int,
    max_grep_bytes: int,
    on_chunk_bytes: Callable[[int], None] | None = None,
    tick: Callable[[], None] | None = None,
) -> tuple[int, int, bool]:
    before, after = context
    pending: deque[tuple[int, str]] = deque(maxlen=before)
    through = 0
    line_no = 0
    saved_len, saved_used, saved_matches = len(chunks), used, match_count
    frame = bytearray()
    pending_cr = False
    mega: _MegaGrepAcc | None = None
    stopped_early = False

    def emit(num: int, text: str, marker: str = "-") -> bool:
        nonlocal used
        chunk = f"{display}{marker}{num}{marker} {text}"
        sz = len(chunk.encode("utf-8"))
        if used + sz > max_grep_bytes:
            return False
        chunks.append(chunk)
        used += sz
        return True

    def handle_line(num: int, hit: bool, disp_line: str) -> bool:
        nonlocal match_count, through, stopped_early
        if not hit and num > through and not before:
            return True
        if len(disp_line) > 500:
            disp_line = disp_line[:500] + " ... [line truncated]"
        if hit:
            match_count += 1
            through = num + after
            while pending:
                if not emit(*pending.popleft()):
                    stopped_early = True
                    return False
        elif num > through:
            pending.append((num, disp_line))
            return True
        if not emit(num, disp_line, ":" if hit else "-"):
            stopped_early = True
            return False
        if match_count >= max_matches and num >= through:
            stopped_early = True
            return False
        return True

    def feed_partial(seg: bytes) -> None:
        nonlocal pending_cr, mega
        if not seg:
            return
        if is_spill:
            core = seg.rstrip(b"\r")
            t_cr = len(core) != len(seg)
            if not core:
                if t_cr:
                    pending_cr = True
                return
            cr = core.rfind(b"\r")
            if cr >= 0:
                mega = None
                frame.clear()
                frame.extend(core[cr + 1 :])
                pending_cr = t_cr
            else:
                if pending_cr:
                    mega = None
                    frame.clear()
                frame.extend(core)
                pending_cr = t_cr
        else:
            if mega is not None and seg[0] == 0x0D and mega.decoder.getstate()[0]:
                mega.decoder.decode(b"", final=True)
            frame.extend(seg)
        if len(frame) > MEGA_FRAME_BYTES:
            if mega is None:
                mega = _MegaGrepAcc(is_spill=is_spill, regex=regex)
            mega.feed(bytes(frame), final=False, can_match=match_count < max_matches)
            frame.clear()

    def finish_partial() -> bool:
        nonlocal pending_cr, mega, line_no
        pending_cr = False
        line_no += 1
        can_m = match_count < max_matches
        if mega is not None:
            if frame:
                if not is_spill and frame[0] == 0x0D and mega.decoder.getstate()[0]:
                    mega.decoder.decode(b"", final=True)
                mega.feed(bytes(frame), final=True, can_match=can_m)
                frame.clear()
            else:
                mega.feed(b"", final=True, can_match=can_m)
            hit, disp = mega.hit, mega.prefix
            mega = None
            return handle_line(line_no, hit, disp)
        raw = bytes(frame)
        frame.clear()
        txt, _ = _decode_fast_line(raw, is_spill=is_spill, max_chars=len(raw) + 1)
        return handle_line(line_no, bool(can_m and regex.search(txt)), txt)

    try:
        while True:
            if tick is not None:
                tick()
            buf = stream.read(32_768)
            if not buf:
                break
            if on_chunk_bytes is not None:
                on_chunk_bytes(len(buf))
            if not is_spill and b"\0" in buf:
                del chunks[saved_len:]
                return saved_matches, saved_used, False
            nl0 = buf.find(b"\n")
            if nl0 < 0:
                feed_partial(buf)
                continue
            feed_partial(buf[:nl0])
            if not finish_partial():
                break
            nl_last = buf.rfind(b"\n")
            if nl_last > nl0:
                mid = buf[nl0 + 1 : nl_last]
                if b"\r" not in mid:
                    blk = (_SGR.sub(b"", mid) if (is_spill and b"\x1b" in mid) else mid).decode(
                        "utf-8", "replace" if is_spill else "strict",
                    )
                    for row in blk.split("\n"):
                        line_no += 1
                        hit = match_count < max_matches and bool(regex.search(row))
                        if not handle_line(line_no, hit, row):
                            break
                    if stopped_early:
                        break
                else:
                    for raw_row in mid.split(b"\n"):
                        line_no += 1
                        txt, _ = _decode_fast_line(raw_row, is_spill=is_spill, max_chars=len(raw_row) + 1)
                        hit = match_count < max_matches and bool(regex.search(txt))
                        if not handle_line(line_no, hit, txt):
                            break
                    if stopped_early:
                        break
            if nl_last + 1 < len(buf):
                feed_partial(buf[nl_last + 1 :])
        if not stopped_early and (frame or pending_cr or mega is not None):
            finish_partial()
        if stopped_early and not is_spill:
            look = stream.read(32_768)
            if b"\0" in look:
                del chunks[saved_len:]
                return saved_matches, saved_used, False
            if look:
                k = 0
                while k < min(3, len(look)) and 0x80 <= look[k] < 0xC0:
                    k += 1
                codecs.getincrementaldecoder("utf-8")("strict").decode(look[k:], final=False)
    except UnicodeDecodeError:
        del chunks[saved_len:]
        return saved_matches, saved_used, False
    return match_count, used, stopped_early or match_count >= max_matches
