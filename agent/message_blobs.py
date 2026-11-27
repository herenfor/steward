"""Lossless storage of large message bodies in the node's SQLite transaction."""
import hashlib
import zlib

INLINE_BYTES = 4096


def initialize(store):
    store.db.execute("""CREATE TABLE IF NOT EXISTS context_message_blobs (
        sha256 TEXT PRIMARY KEY, size INTEGER NOT NULL, content BLOB NOT NULL)""")


def externalize(store, messages):
    stored = []
    for message in messages:
        content = message.get("content")
        payload = content.encode("utf-8") if isinstance(content, str) else b""
        if len(payload) > INLINE_BYTES:
            sha = hashlib.sha256(payload).hexdigest()
            if not store.db.execute("SELECT 1 FROM context_message_blobs WHERE sha256=?", (sha,)).fetchone():
                store.db.execute("INSERT INTO context_message_blobs VALUES (?, ?, ?)",
                                 (sha, len(payload), zlib.compress(payload)))
            message = {**message, "content": {"__blob__": sha, "size": len(payload)}}
        stored.append(message)
    return stored


def hydrate(store, messages):
    for message in messages:
        content = message.get("content")
        if not isinstance(content, dict) or set(content) != {"__blob__", "size"}:
            continue
        sha, size = content["__blob__"], content["size"]
        if not isinstance(sha, str) or type(size) is not int or size <= INLINE_BYTES:
            continue
        row = store.db.execute("SELECT size, content FROM context_message_blobs WHERE sha256=?", (sha,)).fetchone()
        if row is None:
            # Older callers could store JSON content verbatim.
            continue
        payload = zlib.decompress(row[1])
        if row[0] != size or len(payload) != size or hashlib.sha256(payload).hexdigest() != sha:
            raise ValueError("context message blob does not match its reference")
        message["content"] = payload.decode("utf-8")
    return messages
