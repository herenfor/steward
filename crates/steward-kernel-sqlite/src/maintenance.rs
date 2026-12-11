//! Offline maintenance primitives. The caller must quiesce writers for migration
//! and sweep (a pool commit can legitimately precede its session reference).
use std::{collections::HashSet, fs, path::Path};

use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use steward_kernel::StoreError;

use crate::blobs::{copy_blob, load_blob, open_pool, referenced};
use crate::{SqliteStoreError, io_error};

type Result<T> = std::result::Result<T, SqliteStoreError>;

fn read_only(path: &Path) -> Result<Connection> {
    Ok(Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?)
}

fn mode(db: &Connection) -> Result<Option<String>> {
    let present: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='store_meta')", [], |r| r.get(0))?;
    if !present { return Ok(None); }
    Ok(db.query_row("SELECT value FROM store_meta WHERE key='blob_storage'", [], |r| r.get(0)).optional()?)
}

fn hashes(db: &Connection) -> Result<Vec<String>> {
    Ok(db.prepare("SELECT sha256 FROM artifact_blobs")?.query_map([], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?)
}

fn bytes(db: &Connection) -> Result<u64> {
    Ok(db.query_row("SELECT page_count * page_size FROM pragma_page_count, pragma_page_size", [], |r| r.get(0))?)
}

fn compact(db: &Connection) -> Result<()> {
    db.execute_batch("VACUUM; PRAGMA wal_checkpoint(TRUNCATE)")?;
    Ok(())
}

pub struct Migration {
    pub skipped: bool,
    pub blobs_copied: usize,
    pub bytes_before: u64,
    pub bytes_after: u64,
}

pub fn migrate_session(path: &Path, pool_path: &Path) -> Result<Migration> {
    let mut session = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    let tx = session.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let before = bytes(&tx)?;
    match mode(&tx)?.as_deref() {
        Some("pool.v1") => return Ok(Migration { skipped: true, blobs_copied: 0, bytes_before: before, bytes_after: before }),
        Some("inline") | None => (),
        Some(other) => return Err(StoreError::Backend(format!("unknown blob_storage: {other}")).into()),
    }
    let mut pool = open_pool(pool_path, true)?;
    let copying = pool.transaction()?;
    let mut copied = 0;
    for hash in hashes(&tx)? {
        copied += copy_blob(&tx, &copying, &hash)?;
    }
    copying.commit()?;
    for hash in referenced(&tx)? {
        load_blob(&pool, &hash)?;
    }
    tx.execute_batch("CREATE TABLE IF NOT EXISTS store_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
        INSERT OR REPLACE INTO store_meta VALUES ('blob_storage','pool.v1'); DELETE FROM artifact_blobs;")?;
    tx.commit()?;
    compact(&session)?;
    Ok(Migration { skipped: false, blobs_copied: copied, bytes_before: before, bytes_after: bytes(&session)? })
}

pub struct Sweep {
    pub kept_blobs: usize,
    pub removed_blobs: usize,
    pub bytes_before: u64,
    pub bytes_after: u64,
}

pub fn sweep_pool(path: &Path, sessions: &Path, dry_run: bool) -> Result<Sweep> {
    let mut live = HashSet::new();
    for file in fs::read_dir(sessions).map_err(io_error)? {
        let path = file.map_err(io_error)?.path();
        if path.extension().is_some_and(|ext| ext == "db") {
            live.extend(referenced(&read_only(&path)?)?);
        }
    }
    let mut pool = if dry_run { read_only(path)? } else { open_pool(path, false)? };
    let tx = pool.transaction()?;
    let before = bytes(&tx)?;
    let all = hashes(&tx)?;
    let total = all.len();
    let mut removed = 0;
    for hash in all.into_iter().filter(|hash| !live.contains(hash)) {
        removed += 1;
        if !dry_run { tx.prepare_cached("DELETE FROM artifact_blobs WHERE sha256=?")?.execute([hash])?; }
    }
    tx.commit()?;
    if !dry_run { compact(&pool)?; }
    Ok(Sweep { kept_blobs: total - removed, removed_blobs: removed, bytes_before: before, bytes_after: bytes(&pool)? })
}

pub fn export_inline(path: &Path, pool_path: &Path, out: &Path) -> Result<usize> {
    let source = read_only(path)?;
    if mode(&source)?.as_deref() != Some("pool.v1") {
        return Err(StoreError::Backend("export requires a pool.v1 session".into()).into());
    }
    let pool = read_only(pool_path)?;
    let filename = out.to_str().ok_or_else(|| StoreError::InvalidPath("non-UTF-8 export path".into()))?;
    fs::File::create_new(out).map_err(io_error)?;
    let result = (|| {
        source.execute("VACUUM INTO ?", [filename])?;
        let mut copy = Connection::open(out)?;
        let tx = copy.transaction()?;
        let refs = referenced(&tx)?;
        for hash in &refs {
            copy_blob(&pool, &tx, hash)?;
            load_blob(&tx, hash)?;
        }
        tx.execute("UPDATE store_meta SET value='inline' WHERE key='blob_storage'", [])?;
        tx.commit()?;
        Ok(refs.len())
    })();
    if result.is_err() { let _ = fs::remove_file(out); }
    result
}
