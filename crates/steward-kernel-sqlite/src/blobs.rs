use std::collections::HashMap;
use std::fs;
use std::io::{Read, Write};
use std::path::Path;
use std::time::{Duration, Instant};

use flate2::{Compression, read::ZlibDecoder, write::ZlibEncoder};
use rusqlite::{CachedStatement, Connection, ErrorCode, OpenFlags, OptionalExtension, Transaction, params};
use steward_kernel::{StoreError, sha256_hex};

use crate::snapshot::{io_error, sql_error};
use crate::{COMPRESS_THRESHOLD, SqliteStoreError};

pub(crate) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS artifact_blobs (
    sha256 TEXT PRIMARY KEY, size INTEGER NOT NULL,
    compressed INTEGER NOT NULL DEFAULT 0, content BLOB NOT NULL)";

pub(crate) fn open_pool(path: &Path, create: bool) -> Result<Connection, SqliteStoreError> {
    let pool = if create {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(io_error)?;
        }
        Connection::open(path)?
    } else {
        Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?
    };
    pool.execute_batch("PRAGMA busy_timeout=5000; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON")?;
    // Concurrent first opens can race the lock upgrade to WAL. SQLite's
    // busy handler is not called for that upgrade; retry just this pragma.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match pool.query_row("PRAGMA journal_mode=WAL", [], |r| r.get::<_, String>(0)) {
            Ok(mode) if mode == "wal" => break,
            Ok(_) => return Err(StoreError::Backend("blob pool requires WAL mode".into()).into()),
            Err(e) if e.sqlite_error_code() == Some(ErrorCode::DatabaseBusy) && Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(e) => return Err(e.into()),
        }
    }
    let session: bool = pool.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='artifact_trees')", [], |r| r.get(0),
    )?;
    if session {
        return Err(StoreError::Backend("blob pool path points to a session database".into()).into());
    }
    if create {
        pool.execute_batch(SCHEMA)?;
    }
    Ok(pool)
}

pub(crate) fn blob_exists(db: &Connection, hash: &str) -> Result<bool, StoreError> {
    db.prepare_cached("SELECT EXISTS(SELECT 1 FROM artifact_blobs WHERE sha256=?)")
        .and_then(|mut q| q.query_row([hash], |r| r.get(0)))
        .map_err(sql_error)
}

pub(crate) struct Blob {
    size: usize,
    compressed: bool,
    content: Vec<u8>,
}

impl Blob {
    fn encode(content: Vec<u8>) -> Result<Self, StoreError> {
        let size = content.len();
        if size > COMPRESS_THRESHOLD {
            let mut encoder = ZlibEncoder::new(Vec::new(), Compression::new(6));
            encoder.write_all(&content).map_err(io_error)?;
            let z = encoder.finish().map_err(io_error)?;
            if z.len() < size {
                return Ok(Self { size, compressed: true, content: z });
            }
        }
        Ok(Self { size, compressed: false, content })
    }

    pub(crate) fn decode(self, hash: &str) -> Result<Vec<u8>, StoreError> {
        let data = if self.compressed {
            let mut data = Vec::new();
            ZlibDecoder::new(self.content.as_slice())
                .read_to_end(&mut data)
                .map_err(io_error)?;
            data
        } else {
            self.content
        };
        if data.len() != self.size || sha256_hex(&data) != hash {
            return Err(StoreError::Backend(format!("artifact blob is corrupt: {hash}")));
        }
        Ok(data)
    }

    fn insert(self, tx: &Transaction<'_>, hash: &str) -> Result<usize, StoreError> {
        tx.prepare_cached("INSERT INTO artifact_blobs(sha256,size,compressed,content) VALUES (?,?,?,?)
                           ON CONFLICT(sha256) DO NOTHING")
            .and_then(|mut q| q.execute(params![hash, self.size, self.compressed, self.content]))
            .map_err(sql_error)
    }
}

pub(crate) struct BlobReader<'a>(CachedStatement<'a>);

impl<'a> BlobReader<'a> {
    pub(crate) fn new(db: &'a Connection) -> Result<Self, StoreError> {
        db.prepare_cached("SELECT size,compressed,content FROM artifact_blobs WHERE sha256=?")
            .map(Self)
            .map_err(sql_error)
    }

    pub(crate) fn fetch(&mut self, hash: &str) -> Result<Blob, StoreError> {
        self.0.query_row([hash], |r| Ok(Blob {
            size: r.get(0)?, compressed: r.get(1)?, content: r.get(2)?,
        })).optional().map_err(sql_error)?
            .ok_or_else(|| StoreError::Backend(format!("artifact blob is not stored: {hash}")))
    }
}

pub(crate) fn load_blob(db: &Connection, hash: &str) -> Result<Vec<u8>, StoreError> {
    BlobReader::new(db)?.fetch(hash)?.decode(hash)
}

pub(crate) fn copy_blob(src: &Connection, dst: &Transaction<'_>, hash: &str) -> Result<usize, StoreError> {
    let bytes = load_blob(src, hash)?;
    if blob_exists(dst, hash)? {
        return Ok(0);
    }
    Blob::encode(bytes)?.insert(dst, hash)
}

#[derive(Default)]
pub(crate) struct BlobBatch(HashMap<String, Blob>);

impl BlobBatch {
    pub(crate) fn stage(&mut self, db: &Connection, hash: &str, bytes: Vec<u8>) -> Result<(), StoreError> {
        if !self.0.contains_key(hash) && !blob_exists(db, hash)? {
            self.0.insert(hash.to_owned(), Blob::encode(bytes)?);
        }
        Ok(())
    }

    fn insert(self, tx: &Transaction<'_>) -> Result<(), StoreError> {
        for (hash, blob) in self.0 {
            blob.insert(tx, &hash)?;
        }
        Ok(())
    }

    pub(crate) fn put_blobs_batch(self, session: &Transaction<'_>, pool: Option<&mut Connection>) -> Result<(), StoreError> {
        if self.0.is_empty() {
            return Ok(());
        }
        if let Some(pool) = pool {
            let tx = pool.transaction().map_err(sql_error)?;
            self.insert(&tx)?;
            tx.commit().map_err(sql_error)
        } else {
            self.insert(session)
        }
    }
}

pub(crate) fn referenced(db: &Connection) -> rusqlite::Result<Vec<String>> {
    db.prepare("SELECT DISTINCT e.value->>'$.sha256' FROM artifact_trees,
        json_each(entries, CASE json_type(entries) WHEN 'array' THEN '$' ELSE '$.upserts' END) e
        WHERE NOT coalesce(e.value->>'$.external', 0)")?
        .query_map([], |r| r.get(0))?
        .collect()
}
