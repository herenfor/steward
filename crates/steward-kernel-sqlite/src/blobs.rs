use std::collections::HashMap;
use std::fs;
use std::io::{Read, Write};
use std::path::Path;

use flate2::{Compression, read::ZlibDecoder, write::ZlibEncoder};
use rusqlite::{CachedStatement, Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior, params};
use steward_kernel::{StoreError, sha256_hex};

use crate::snapshot::{io_error, sql_error};
use crate::{COMPRESS_THRESHOLD, SqliteStoreError, journal};

pub(crate) const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS artifact_blobs (
    sha256 TEXT PRIMARY KEY, size INTEGER NOT NULL,
    compressed INTEGER NOT NULL DEFAULT 0, content BLOB NOT NULL)";

pub(crate) fn storage_mode(db: &Connection) -> Result<&'static str, SqliteStoreError> {
    if !crate::has_table(db, "store_meta")? {
        return Ok("inline");
    }
    let mode: Option<String> = db.query_row(
        "SELECT value FROM store_meta WHERE key='blob_storage'", [], |r| r.get(0),
    ).optional()?;
    match mode.as_deref() {
        None | Some("inline") => Ok("inline"),
        Some("pool.v1") => Ok("pool.v1"),
        Some(other) => Err(StoreError::Backend(format!("unknown blob_storage: {other}")).into()),
    }
}

pub(crate) fn read_pool(path: &Path) -> Result<Connection, SqliteStoreError> {
    let pool = journal::read_view(path)?;
    validate_pool(&pool, false)?;
    Ok(pool)
}

pub(crate) fn open_pool(path: &Path, create: bool) -> Result<Connection, SqliteStoreError> {
    let mut pool = if create {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(io_error)?;
        }
        Connection::open(path)?
    } else {
        Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?
    };
    journal::busy_timeout(&pool)?;
    validate_pool(&pool, create)?;
    pool.set_transaction_behavior(TransactionBehavior::Immediate);
    pool.execute_batch("PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON")?;
    journal::configure_journal_mode(&pool)?;
    if create {
        pool.execute_batch(SCHEMA)?;
    }
    Ok(pool)
}

pub(crate) fn validate_pool(pool: &Connection, create: bool) -> Result<(), SqliteStoreError> {
    let session: bool = pool.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='artifact_trees')", [], |r| r.get(0),
    )?;
    if session {
        return Err(StoreError::Backend("blob pool path points to a session database".into()).into());
    }
    let table: Option<String> = pool.query_row(
        "SELECT type FROM sqlite_schema WHERE name='artifact_blobs'", [], |r| r.get(0),
    ).optional()?;
    let columns = pool.prepare("PRAGMA table_info(artifact_blobs)")?
        .query_map([], |r| Ok((r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, bool>(3)?, r.get::<_, u32>(5)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let expected = [("sha256", "TEXT", 1), ("size", "INTEGER", 0),
        ("compressed", "INTEGER", 0), ("content", "BLOB", 0)];
    let valid = table.as_deref() == Some("table") && columns.len() == expected.len()
        && columns.iter().zip(expected).all(|((name, kind, not_null, pk), (n, k, p))|
            name == n && kind.eq_ignore_ascii_case(k) && *pk == p && (p == 1 || *not_null));
    if !(valid || (create && table.is_none())) {
        return Err(StoreError::Backend("blob pool requires a valid artifact_blobs schema".into()).into());
    }
    Ok(())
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

impl crate::SqliteStore {
    pub fn put_blob(&mut self, bytes: Vec<u8>) -> Result<String, SqliteStoreError> {
        self.ensure_writable()?;
        let hash = sha256_hex(&bytes);
        let db = self.pool.as_mut().unwrap_or(&mut self.connection);
        if !blob_exists(db, &hash)? {
            let blob = Blob::encode(bytes)?;
            let tx = db.transaction()?;
            blob.insert(&tx, &hash)?;
            tx.commit()?;
        }
        Ok(hash)
    }

    pub fn read_blob(&self, hash: &str) -> Result<Vec<u8>, StoreError> {
        load_blob(crate::SnapshotSource::blobs(self), hash)
    }

    /// Canonical, distinct missing hashes, in first-requested order. This is a
    /// presence check, not a substitute for verifying the bytes on read.
    pub fn missing_blobs(&self, mut sha256: Vec<String>) -> Result<Vec<String>, StoreError> {
        if sha256.len() > 65_536 {
            return Err(StoreError::Backend("missing_blobs accepts at most 65536 hashes".into()));
        }
        if sha256.is_empty() {
            return Ok(Vec::new());
        }
        for hash in &mut sha256 {
            if hash.len() != 64 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(StoreError::Backend("expected a 64-digit hexadecimal SHA-256".into()));
            }
            hash.make_ascii_lowercase();
        }
        // Validated hex needs no JSON escaping. One parameter avoids SQLite's
        // variable limit and one statement sees a consistent view of the pool.
        let hashes = format!("[\"{}\"]", sha256.join("\",\""));
        crate::SnapshotSource::blobs(self)
            .prepare_cached("SELECT e.value FROM json_each(?1) e
                WHERE NOT EXISTS (SELECT 1 FROM artifact_blobs WHERE sha256=e.value)
                GROUP BY e.value ORDER BY min(e.key)")
            .map_err(sql_error)?
            .query_map([hashes], |r| r.get(0)).map_err(sql_error)?
            .collect::<rusqlite::Result<_>>().map_err(sql_error)
    }
}

pub(crate) fn referenced(db: &Connection) -> rusqlite::Result<Vec<String>> {
    let mut sql = String::from("SELECT DISTINCT e.value->>'$.sha256' FROM artifact_trees,
        json_each(entries, CASE json_type(entries) WHEN 'array' THEN '$' ELSE '$.upserts' END) e
        WHERE NOT coalesce(e.value->>'$.external', 0)");
    if crate::has_table(db, "events")? {
        sql.push_str(" UNION SELECT i.value->>'$.blob_sha256' FROM events,
            json_each(payload, '$.images') i
            WHERE instr(payload, 'blob_sha256') > 0 AND json_valid(payload)
              AND i.type = 'object' AND i.value->>'$.blob_sha256' IS NOT NULL");
    }
    db.prepare(&sql)?
        .query_map([], |r| r.get(0))?
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{SqliteStore, maintenance, test_support::Temp};

    #[test]
    fn rejected_pool_identity_never_changes_journal_or_schema() {
        let dir = Temp::new();
        let path = dir.0.join("session.db");
        let db = Connection::open(&path).unwrap();
        db.execute_batch("PRAGMA journal_mode=DELETE; CREATE TABLE artifact_trees(id TEXT)").unwrap();
        for create in [true, false] {
            assert!(open_pool(&path, create).err().unwrap().to_string().contains("session database"));
            assert_eq!(db.query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0)).unwrap(), "delete");
            assert_eq!(db.query_row("SELECT count(*) FROM sqlite_schema WHERE name='artifact_blobs'", [], |r| r.get::<_, u32>(0)).unwrap(), 0);
        }
        db.execute_batch("DROP TABLE artifact_trees").unwrap();
        assert!(open_pool(&path, false).err().unwrap().to_string().contains("valid artifact_blobs schema"));
        db.execute_batch("CREATE TABLE artifact_blobs(sha256 TEXT)").unwrap();
        for create in [true, false] {
            assert!(open_pool(&path, create).is_err());
        }
        db.execute_batch("DROP TABLE artifact_blobs; CREATE VIEW artifact_blobs AS SELECT 'x' AS sha256, 1 AS size, 0 AS compressed, X'78' AS content").unwrap();
        for create in [true, false] {
            assert!(open_pool(&path, create).is_err());
        }
        assert_eq!(db.query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0)).unwrap(), "delete");
    }

    #[test]
    fn session_pool_aliases_are_rejected_before_writes() {
        let dir = Temp::new();
        let path = dir.0.join("session.db");
        assert!(SqliteStore::open_with_pool(&path, Some(&path)).is_err());
        assert!(!path.exists());
        let db = Connection::open(&path).unwrap();
        db.execute_batch("CREATE TABLE artifact_trees(id TEXT)").unwrap();
        for link in ["hard.db", "sym.db"] {
            let alias = dir.0.join(link);
            if link == "hard.db" { fs::hard_link(&path, &alias).unwrap(); }
            else { std::os::unix::fs::symlink(&path, &alias).unwrap(); }
            assert!(SqliteStore::open_with_pool(&path, Some(&alias)).is_err());
            assert!(maintenance::migrate_session(&path, &alias).is_err());
        }
        assert_eq!(db.query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0)).unwrap(), "delete");
    }

    #[test]
    fn writable_pool_uses_immediate_transactions_and_shared_timeout() {
        let dir = Temp::new();
        let path = dir.0.join("pool.db");
        let mut pool = open_pool(&path, true).unwrap();
        assert_eq!(pool.query_row("PRAGMA busy_timeout", [], |r| r.get::<_, u32>(0)).unwrap(), 15_000);
        let tx = pool.transaction().unwrap();
        let other = Connection::open(&path).unwrap();
        other.busy_timeout(std::time::Duration::ZERO).unwrap();
        assert_eq!(other.execute_batch("BEGIN IMMEDIATE").unwrap_err().sqlite_error_code(), Some(rusqlite::ErrorCode::DatabaseBusy));
        tx.rollback().unwrap();
    }
}
