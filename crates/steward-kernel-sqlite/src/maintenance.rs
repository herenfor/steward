//! Offline maintenance primitives. The caller must quiesce writers for migration
//! and sweep (a pool commit can legitimately precede its session reference).
use std::{collections::HashSet, fs, path::Path};

use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use steward_kernel::StoreError;

use crate::blobs::{copy_blob, load_blob, open_pool, referenced, validate_pool};
use crate::{SqliteStoreError, io_error, journal};

type Result<T> = std::result::Result<T, SqliteStoreError>;

fn read_only(path: &Path) -> Result<Connection> {
    let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    journal::busy_timeout(&db)?;
    Ok(db)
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
    db.execute_batch("VACUUM")?;
    let mode: String = db.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
    if mode.eq_ignore_ascii_case("wal") {
        db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")?;
    }
    Ok(())
}

pub struct Migration {
    pub skipped: bool,
    pub blobs_copied: usize,
    pub bytes_before: u64,
    pub bytes_after: u64,
}

pub fn migrate_session(path: &Path, pool_path: &Path) -> Result<Migration> {
    journal::distinct_files(path, pool_path)?;
    let mut session = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    journal::busy_timeout(&session)?;
    journal::configure_journal_mode(&session)?;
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
    validate_pool(&pool, false)?;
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
        journal::busy_timeout(&copy)?;
        journal::configure_journal_mode(&copy)?;
        copy.set_transaction_behavior(TransactionBehavior::Immediate);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::Temp;

    #[test]
    fn dry_sweep_is_read_only_and_preserves_rollback_journals() {
        let dir = Temp::new();
        let path = dir.0.join("pool.db");
        let sessions = dir.0.join("sessions");
        fs::create_dir(&sessions).unwrap();
        let db = Connection::open(&path).unwrap();
        db.execute_batch(crate::blobs::SCHEMA).unwrap();
        db.execute_batch("INSERT INTO artifact_blobs VALUES ('orphan', 1, 0, X'78')").unwrap();
        let before = fs::read(&path).unwrap();
        let stats = sweep_pool(&path, &sessions, true).unwrap();
        assert_eq!(stats.removed_blobs, 1);
        assert_eq!(fs::read(&path).unwrap(), before);
        let ro = read_only(&path).unwrap();
        assert!(ro.execute_batch("DELETE FROM artifact_blobs").is_err());
        assert_eq!(ro.query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0)).unwrap(), "delete");
        assert_eq!(ro.query_row("PRAGMA busy_timeout", [], |r| r.get::<_, u32>(0)).unwrap(), 15_000);
    }

    #[test]
    fn compact_supports_all_journal_modes() {
        let dir = Temp::new();
        let db = Connection::open(dir.0.join("db")).unwrap();
        for mode in ["DELETE", "TRUNCATE", "MEMORY", "WAL"] {
            let effective: String = db.query_row(&format!("PRAGMA journal_mode={mode}"), [], |r| r.get(0)).unwrap();
            assert_eq!(effective, mode.to_ascii_lowercase());
            compact(&db).unwrap();
            assert_eq!(db.query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0)).unwrap(), effective);
        }
    }
}
