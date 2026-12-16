//! Offline maintenance primitives. The caller must quiesce writers for migration
//! and sweep (a pool commit can legitimately precede its session reference).
use std::collections::{BTreeSet, HashSet};
use std::fs;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::Path;

use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use steward_kernel::StoreError;

use crate::blobs::{copy_blob, load_blob, open_pool, read_pool, referenced, storage_mode, validate_pool};
use crate::{SqliteStoreError, has_table, io_error, journal, journal::read_only};

type Result<T> = std::result::Result<T, SqliteStoreError>;

// A read-only WAL connection can still create -shm and -wal. With writers fenced,
// use immutable only on checkpointed files. Replay pending journals in private.
fn preview<T>(path: &Path, read: impl FnOnce(&mut Connection) -> Result<T>) -> Result<T> {
    // SQLite resolves the file: URIs used by older --sweep-pool callers too.
    let db = read_only(path)?;
    let path = db.path().filter(|p| !p.is_empty())
        .ok_or_else(|| StoreError::InvalidPath("expected an on-disk SQLite database".into()))?;
    let mut journals = Vec::new();
    for suffix in ["-wal", "-journal"] {
        let file = format!("{path}{suffix}");
        match fs::metadata(&file) {
            Ok(meta) if meta.len() != 0 => journals.push((file, suffix)),
            Ok(_) => (),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(io_error(e)),
        }
    }
    if journals.is_empty() {
        return read(&mut journal::immutable(path)?);
    }
    let dir = std::env::temp_dir().join(steward_kernel::new_id("steward-inspect-"));
    fs::DirBuilder::new().mode(0o700).create(&dir).map_err(io_error)?;
    let result = (|| {
        let copy = dir.join("copy.db");
        fs::copy(path, &copy).map_err(io_error)?;
        for (file, suffix) in journals {
            fs::copy(file, dir.join(format!("copy.db{suffix}"))).map_err(io_error)?;
        }
        read(&mut read_only(&copy)?)
    })();
    fs::remove_dir_all(dir).map_err(io_error)?;
    result
}

pub struct Inspection {
    pub blob_storage: &'static str,
    pub inline_bytes: Option<u64>,
    pub legacy_logs: Vec<String>,
}

pub fn inspect_session(path: &Path) -> Result<Inspection> {
    preview(path, |db| {
        let blob_storage = storage_mode(db)?;
        let inline_bytes = if blob_storage == "pool.v1" {
            None
        } else if has_table(db, "artifact_blobs")? {
            Some(db.query_row("SELECT coalesce(sum(length(content)),0) FROM artifact_blobs", [], |r| r.get(0))?)
        } else {
            Some(0)
        };
        let mut logs = BTreeSet::new();
        // Quote both identifiers in SQLite, including embedded double quotes.
        let mut columns = db.prepare(r#"SELECT printf('"%w"',t.name), printf('"%w"',c.name)
            FROM sqlite_schema t, pragma_table_info(t.name) c
            WHERE t.type='table' AND upper(c.type)='TEXT'"#)?;
        for pair in columns.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
            let (table, column) = pair?;
            let mut query = db.prepare(&format!(
                "SELECT {column} FROM main.{table} WHERE typeof({column})='text' AND instr({column},'bash-')"
            ))?;
            let mut rows = query.query([])?;
            while let Some(row) = rows.next()? {
                let rusqlite::types::ValueRef::Text(bytes) = row.get_ref(0)? else { continue };
                let text = String::from_utf8_lossy(bytes);
                // Match bash-[\w.-]+\.log in live text, including paths in JSON.
                for word in text.split(|c: char| !c.is_alphanumeric() && !matches!(c, '_' | '.' | '-')) {
                    if let Some(start) = word.find("bash-")
                        && let Some(end) = word.rfind(".log")
                        && end > start + "bash-".len()
                    {
                        logs.insert(word[start..end + 4].to_owned());
                    }
                }
            }
        }
        Ok(Inspection { blob_storage, inline_bytes, legacy_logs: logs.into_iter().collect() })
    })
}

fn prune_scratch(db: &Connection) -> Result<usize> {
    if !has_table(db, "workspace_stat_cache")? {
        return Ok(0);
    }
    let workspaces = db.prepare("SELECT DISTINCT workspace FROM workspace_stat_cache")?
        .query_map([], |row| row.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
    let mut removed = 0;
    for workspace in workspaces {
        let path = Path::new(&workspace);
        let scratch = path.iter().any(|part| part.to_str().is_some_and(|s|
            s.starts_with("steward-race-") || s.starts_with("steward-split-")));
        if scratch && matches!(path.try_exists(), Ok(false)) {
            removed += db.execute("DELETE FROM workspace_stat_cache WHERE workspace=?", [workspace])?;
        }
    }
    Ok(removed)
}

pub fn prune_stat_cache(path: &Path) -> Result<usize> {
    let mut db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    journal::busy_timeout(&db)?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let removed = prune_scratch(&tx)?;
    tx.commit()?;
    Ok(removed)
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
    prune_scratch(&tx)?;
    if storage_mode(&tx)? == "pool.v1" {
        tx.commit()?;
        return Ok(Migration { skipped: true, blobs_copied: 0, bytes_before: before, bytes_after: bytes(&session)? });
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
            let refs = if dry_run {
                preview(&path, |db| Ok(referenced(db)?))?
            } else {
                referenced(&read_only(&path)?)?
            };
            live.extend(refs);
        }
    }
    if dry_run {
        return preview(path, |pool| {
            validate_pool(pool, false)?;
            sweep(pool, &live, true)
        });
    }
    sweep(&mut open_pool(path, false)?, &live, false)
}

fn sweep(pool: &mut Connection, live: &HashSet<String>, dry_run: bool) -> Result<Sweep> {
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
    if !dry_run { compact(pool)?; }
    Ok(Sweep { kept_blobs: total - removed, removed_blobs: removed, bytes_before: before, bytes_after: bytes(pool)? })
}

pub fn export_inline(path: &Path, pool_path: &Path, out: &Path) -> Result<usize> {
    export_inline_with_meta(path, pool_path, out, None, None)
}

pub fn export_inline_with_meta(
    path: &Path,
    pool_path: &Path,
    out: &Path,
    active_branch: Option<&str>,
    workspace_exclusions: Option<&str>,
) -> Result<usize> {
    let source = read_only(path)?;
    if storage_mode(&source)? != "pool.v1" {
        return Err(StoreError::Backend("export requires a pool.v1 session".into()).into());
    }
    let pool = read_pool(pool_path)?;
    let parent = out.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
    let dir = fs::File::open(parent).map_err(io_error)?;
    let temp = parent.join(format!("{}.tmp", steward_kernel::new_id(".steward-export-")));
    let filename = temp.to_str().ok_or_else(|| StoreError::InvalidPath("non-UTF-8 export path".into()))?;
    let file = fs::OpenOptions::new().create_new(true).write(true).mode(0o600).open(&temp).map_err(io_error)?;
    let result: Result<usize> = (|| {
        source.execute("VACUUM INTO ?", [filename])?;
        let mut copy = Connection::open_with_flags(&temp, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        journal::busy_timeout(&copy)?;
        // The published file must contain the commit without any WAL sidecar.
        copy.execute_batch("PRAGMA journal_mode=DELETE")?;
        let tx = copy.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let refs = referenced(&tx)?;
        for hash in &refs {
            copy_blob(&pool, &tx, hash)?;
            load_blob(&tx, hash)?;
        }
        tx.execute("INSERT OR REPLACE INTO store_meta VALUES ('blob_storage','inline')", [])?;
        let branch = match active_branch {
            Some(id) => Some(id.to_owned()),
            None if has_table(&tx, "branches")? => tx.query_row(
                "SELECT id FROM branches ORDER BY created_ms DESC,rowid DESC LIMIT 1", [], |r| r.get(0),
            ).optional()?,
            None => None,
        };
        if let Some(id) = branch {
            tx.execute("INSERT OR REPLACE INTO store_meta VALUES ('exported_active_branch',?)", [id])?;
        }
        if let Some(json) = workspace_exclusions {
            if !tx.query_row("SELECT json_valid(?)", [json], |r| r.get::<_, bool>(0))? {
                return Err(StoreError::Backend("invalid --workspace-exclusions JSON".into()).into());
            }
            tx.execute("INSERT OR REPLACE INTO store_meta VALUES ('workspace_exclusions',?)", [json])?;
        }
        prune_scratch(&tx)?;
        tx.commit()?;
        copy.close().map_err(|(_, e)| e)?;
        file.sync_all().map_err(io_error)?;
        drop(file);
        fs::hard_link(&temp, out).map_err(io_error)?;
        Ok(refs.len())
    })();
    let cleanup = fs::remove_file(&temp);
    let count = result?;
    cleanup.map_err(io_error)?;
    dir.sync_all().map_err(io_error)?;
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{SqliteStore, WorkspaceInput, read_text, test_support::Temp};
    use std::os::unix::fs::PermissionsExt;
    use steward_kernel::EventStore;

    fn files(dir: &Path) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
        fs::read_dir(dir).unwrap().map(|entry| entry.unwrap().path())
            .filter(|p| p.is_file()).map(|p| (p.clone(), fs::read(p).unwrap())).collect()
    }

    #[test]
    fn inspection_and_dry_sweep_read_wal_without_touching_either_database() {
        let dir = Temp::new();
        let sessions = dir.0.join("sessions");
        fs::create_dir(&sessions).unwrap();
        let path = sessions.join("session ?#%.db");
        let pool = dir.0.join("pool.db");
        let db = Connection::open(&path).unwrap();
        db.execute_batch("PRAGMA journal_mode=WAL").unwrap();
        db.execute_batch(crate::blobs::SCHEMA).unwrap();
        db.execute_batch(r#"INSERT INTO artifact_blobs VALUES ('a',20,1,X'010203');
            CREATE TABLE artifact_trees(entries TEXT);
            INSERT INTO artifact_trees VALUES ('[{"sha256":"a"}]');
            CREATE TABLE "odd""table"("text""column" text, other BLOB);
            INSERT INTO "odd""table" VALUES ('bash-deleted.log',NULL);
            DELETE FROM "odd""table";
            INSERT INTO "odd""table" VALUES ('/logs/bash-z_1.2.log, bash-中.log bash-z_1.2.log bash-.log', 'bash-ignore.log');"#).unwrap();
        let blobs = Connection::open(&pool).unwrap();
        blobs.execute_batch("PRAGMA journal_mode=WAL").unwrap();
        blobs.execute_batch(crate::blobs::SCHEMA).unwrap();
        blobs.execute_batch("INSERT INTO artifact_blobs VALUES ('a',1,0,X'78'),('b',1,0,X'79')").unwrap();
        let check = || {
            let before = (files(&sessions), files(&dir.0));
            let info = inspect_session(&path).unwrap();
            assert_eq!(info.blob_storage, "inline");
            assert_eq!(info.inline_bytes, Some(3));
            assert_eq!(info.legacy_logs, ["bash-z_1.2.log", "bash-中.log"]);
            let stats = sweep_pool(&pool, &sessions, true).unwrap();
            assert_eq!((stats.kept_blobs, stats.removed_blobs), (1, 1));
            assert_eq!(before, (files(&sessions), files(&dir.0)));
        };
        assert!(dir.0.join("pool.db-wal").exists());
        check();
        drop((db, blobs));
        assert!(!dir.0.join("pool.db-wal").exists());
        for file in [&path, &pool] {
            fs::set_permissions(file, fs::Permissions::from_mode(0o400)).unwrap();
        }
        check();
    }

    #[test]
    fn prune_and_migration_only_drop_retired_scratch_rows() {
        let dir = Temp::new();
        let db = dir.0.join("session.db");
        let pool = dir.0.join("pool.db");
        let mut store = SqliteStore::open(&db).unwrap();
        for name in ["steward-race-old/w1", "steward-split-old", "steward-race-live/w2", "my-steward-split-old"] {
            let ws = dir.0.join(name);
            fs::create_dir_all(&ws).unwrap();
            fs::write(ws.join("a"), "one").unwrap();
            fs::write(ws.join("b"), "two").unwrap();
            store.capture(&ws, None, &[]).unwrap();
            if !name.contains("live") { fs::remove_dir_all(ws).unwrap(); }
        }
        drop(store);
        assert_eq!(prune_stat_cache(&db).unwrap(), 4);
        assert_eq!(prune_stat_cache(&db).unwrap(), 0);
        fs::remove_dir_all(dir.0.join("steward-race-live")).unwrap();
        migrate_session(&db, &pool).unwrap();
        let rows: Vec<String> = read_only(&db).unwrap().prepare("SELECT workspace FROM workspace_stat_cache")
            .unwrap().query_map([], |r| r.get(0)).unwrap().collect::<rusqlite::Result<_>>().unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|p| p.ends_with("my-steward-split-old")));
    }

    #[test]
    fn sweep_and_export_include_event_images_and_snapshot_bytes() {
        use steward_kernel::{Event, EventKind};
        let dir = Temp::new();
        let sessions = dir.0.join("sessions");
        let ws = dir.0.join("work");
        fs::create_dir(&sessions).unwrap();
        fs::create_dir(&ws).unwrap();
        let session = sessions.join("one.db");
        let pool = dir.0.join("blobs.db");
        let out = dir.0.join("out.db");
        fs::write(ws.join("raw"), [255, 0, 1]).unwrap();
        fs::write(ws.join("big"), vec![0; crate::MAX_BLOB_BYTES as usize + 1]).unwrap();
        let mut store = SqliteStore::open_with_pool(&session, Some(&pool)).unwrap();
        let branch = store.create_root_input(WorkspaceInput::Path(ws.clone()), None).unwrap();
        let tree = store.branch(&branch).unwrap().workspace.unwrap().id;
        fs::remove_dir_all(ws).unwrap();
        let hash = store.put_blob(vec![7; 8192]).unwrap();
        store.put_blob(b"orphan".to_vec()).unwrap();
        let payload = format!(r#"{{"images":[{{"blob_sha256":"{hash}"}},{{"blob_sha256":"{hash}"}}]}}"#);
        let events = vec![Event::new(EventKind::UserMessage, payload, 0),
                          Event::new(EventKind::ToolResult, "invalid json blob_sha256", 0)];
        store.append(&branch, events, None, None).unwrap();
        drop(store);
        let result = sweep_pool(&pool, &sessions, false).unwrap();
        assert_eq!((result.kept_blobs, result.removed_blobs), (2, 1));
        assert_eq!(export_inline(&session, &pool, &out).unwrap(), 2);
        let copy = SqliteStore::open_read_only(&out, None).unwrap();
        assert_eq!(copy.read_blob(&hash).unwrap(), vec![7; 8192]);
        assert_eq!(crate::read_bytes(&copy, &tree, "raw", Some(3)).unwrap(), (3, Some(vec![255, 0, 1])));
        assert_eq!(crate::read_bytes(&copy, &tree, "raw", Some(2)).unwrap(), (3, None));
        assert_eq!(crate::read_bytes(&copy, &tree, "big", None).unwrap().1, None);
    }

    #[test]
    fn export_verifies_before_publication_and_preserves_recovery_hints() {
        let dir = Temp::new();
        let session = dir.0.join("session.db");
        let pool = dir.0.join("pool.db");
        let out = dir.0.join("out.db");
        let ws = dir.0.join("work");
        fs::create_dir(&ws).unwrap();
        fs::write(ws.join("note"), "ok").unwrap();
        let mut store = SqliteStore::open_with_pool(&session, Some(&pool)).unwrap();
        let first = store.create_root_input(WorkspaceInput::Path(ws), None).unwrap();
        let tree = store.branch(&first).unwrap().workspace.unwrap().id;
        let last = store.create_root(None, None).unwrap();
        drop(store);
        let info = inspect_session(&session).unwrap();
        assert_eq!((info.blob_storage, info.inline_bytes), ("pool.v1", None));
        let meta = |db: &Connection, key: &str| db.query_row(
            "SELECT value FROM store_meta WHERE key=?", [key], |r| r.get::<_, String>(0),
        ).unwrap();
        assert_eq!(export_inline(&session, &pool, &out).unwrap(), 1);
        assert_eq!(meta(&read_only(&out).unwrap(), "exported_active_branch"), last);
        let before = fs::read(&out).unwrap();
        assert!(export_inline_with_meta(&session, &pool, &out, Some(&first), None).is_err());
        assert_eq!(fs::read(&out).unwrap(), before);
        fs::remove_file(&out).unwrap();
        let exclusions = r#"["private","tmp"]"#;
        export_inline_with_meta(&session, &pool, &out, Some(&first), Some(exclusions)).unwrap();
        assert_eq!(fs::metadata(&out).unwrap().permissions().mode() & 0o777, 0o600);
        let copy = SqliteStore::open_read_only(&out, None).unwrap();
        assert_eq!(meta(copy.connection(), "blob_storage"), "inline");
        assert_eq!(meta(copy.connection(), "exported_active_branch"), first);
        assert_eq!(meta(copy.connection(), "workspace_exclusions"), exclusions);
        assert_eq!(read_text(&copy, &tree, "note").unwrap(), "ok");
        drop(copy);
        fs::remove_file(&out).unwrap();
        assert!(export_inline_with_meta(&session, &pool, &out, None, Some("{")).is_err());
        assert!(!out.exists());
        Connection::open(&pool).unwrap().execute_batch("UPDATE artifact_blobs SET content=X'0000'").unwrap();
        assert!(export_inline(&session, &pool, &out).unwrap_err().to_string().contains("corrupt"));
        assert!(!out.exists());
        assert!(!files(&dir.0).keys().any(|p| p.file_name().unwrap().to_string_lossy().starts_with(".steward-export-")));
    }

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
