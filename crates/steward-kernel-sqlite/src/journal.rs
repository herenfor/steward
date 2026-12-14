//! Connection policy shared by sessions, blob pools, and offline maintenance.
use std::ffi::OsStr;
use std::fs;
use std::os::unix::{ffi::OsStrExt, fs::{FileExt, MetadataExt}};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use rusqlite::{Connection, ErrorCode, OpenFlags};
use steward_kernel::StoreError;

use crate::SqliteStoreError;

pub(crate) fn busy_timeout(db: &Connection) -> Result<(), SqliteStoreError> {
    db.busy_timeout(Duration::from_millis(15_000))?;
    Ok(())
}

pub(crate) fn read_only(path: &Path) -> Result<Connection, SqliteStoreError> {
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI;
    let db = Connection::open_with_flags(path, flags)?;
    busy_timeout(&db)?;
    Ok(db)
}

pub(crate) fn immutable(path: &str) -> Result<Connection, SqliteStoreError> {
    let escaped = path.replace('%', "%25").replace('?', "%3F").replace('#', "%23");
    read_only(Path::new(&format!("file:{escaped}?immutable=1")))
}

pub(crate) fn read_view(path: &Path) -> Result<Connection, SqliteStoreError> {
    let db = read_only(path)?;
    let file = db.path().filter(|p| !p.is_empty())
        .ok_or_else(|| StoreError::InvalidPath("expected an on-disk SQLite database".into()))?;
    // Keep SQLite locking for live WAL readers and rollback-journal databases.
    for suffix in ["-wal", "-shm", "-journal"] {
        if Path::new(&format!("{file}{suffix}")).try_exists().map_err(crate::io_error)? {
            return Ok(db);
        }
    }
    // SQLite header bytes 18 and 19 are both 2 in WAL mode. A schema query
    // on a checkpointed WAL database would otherwise create -wal and -shm.
    let mut versions = [0; 2];
    fs::File::open(file).and_then(|f| f.read_at(&mut versions, 18)).map_err(crate::io_error)?;
    if versions == [2, 2] {
        immutable(file)
    } else {
        Ok(db)
    }
}

fn resolved_path(path: &Path) -> std::io::Result<PathBuf> {
    match fs::canonicalize(path) {
        Ok(path) => Ok(path),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let parent = path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
            Ok(fs::canonicalize(parent)?.join(path.file_name().unwrap_or_default()))
        }
        Err(e) => Err(e),
    }
}

pub(crate) fn distinct_files(session: &Path, pool: &Path) -> Result<(), SqliteStoreError> {
    let same = match (fs::metadata(session), fs::metadata(pool)) {
        (Ok(a), Ok(b)) => a.dev() == b.dev() && a.ino() == b.ino(),
        _ => match (resolved_path(session), resolved_path(pool)) {
            (Ok(a), Ok(b)) => a == b,
            _ => session == pool,
        },
    };
    if same {
        return Err(StoreError::Backend("session and blob pool must be different physical files".into()).into());
    }
    Ok(())
}

fn unescape(field: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(field.len());
    let mut i = 0;
    while i < field.len() {
        if field[i] == b'\\' && i + 3 < field.len() {
            let decoded = match &field[i + 1..i + 4] {
                b"040" => Some(b' '),
                b"011" => Some(b'\t'),
                b"012" => Some(b'\n'),
                b"134" => Some(b'\\'),
                _ => None,
            };
            if let Some(byte) = decoded {
                out.push(byte);
                i += 4;
                continue;
            }
        }
        out.push(field[i]);
        i += 1;
    }
    out
}

/// Split raw fields before unescaping. Match mountpoints by path components.
fn filesystem(raw: &[u8], path: &Path, mountinfo: bool) -> Option<String> {
    let mut best = None;
    let mut depth = 0;
    for line in raw.split(|b| *b == b'\n') {
        let fields: Vec<_> = line.split(u8::is_ascii_whitespace).filter(|f| !f.is_empty()).collect();
        let (mount, kind) = if mountinfo {
            let Some(separator) = fields.iter().position(|f| *f == b"-") else { continue };
            if separator < 6 || fields.len() < separator + 4 { continue; }
            (fields[4], fields[separator + 1])
        } else {
            if fields.len() < 6 { continue; }
            (fields[1], fields[2])
        };
        let mount = unescape(mount);
        let mount = Path::new(OsStr::from_bytes(&mount));
        let length = mount.components().count();
        if mount.is_absolute() && path.starts_with(mount) && length >= depth {
            best = std::str::from_utf8(kind).ok().map(str::to_owned);
            depth = length;
        }
    }
    best
}

fn is_local(kind: Option<&str>) -> bool {
    matches!(kind,
        Some("ext2" | "ext3" | "ext4" | "xfs" | "btrfs" | "zfs" | "tmpfs" | "ramfs"
            | "overlay" | "f2fs" | "bcachefs" | "ubifs" | "jffs2" | "ufs"))
}

pub(crate) fn is_local_linux_fs(path: &Path) -> bool {
    if !cfg!(target_os = "linux") { return false; }
    let Ok(path) = resolved_path(path) else { return false };
    let kind = fs::read("/proc/self/mountinfo").ok().and_then(|raw| filesystem(&raw, &path, true))
        .or_else(|| fs::read("/proc/self/mounts").ok().and_then(|raw| filesystem(&raw, &path, false)));
    is_local(kind.as_deref())
}

fn stat_cache_policy(value: Option<&str>, local: impl FnOnce() -> bool) -> Result<bool, StoreError> {
    match value.unwrap_or("auto").to_ascii_lowercase().as_str() {
        "auto" => Ok(local()),
        "on" => Ok(true),
        "off" => Ok(false),
        other => Err(StoreError::Backend(format!(
            "invalid STEWARD_STAT_CACHE value {other:?}; expected auto, on, or off"
        ))),
    }
}

pub(crate) fn reuse_stat_cache(workspace: &Path) -> Result<bool, StoreError> {
    let value = std::env::var_os("STEWARD_STAT_CACHE");
    let value = value.as_deref().map(OsStr::to_string_lossy);
    stat_cache_policy(value.as_deref(), || is_local_linux_fs(workspace))
}

pub(crate) fn configure_journal_mode(db: &Connection) -> Result<(), SqliteStoreError> {
    let requested = std::env::var("STEWARD_SQLITE_JOURNAL")
        .map(Some)
        .or_else(|e| match e {
            std::env::VarError::NotPresent => Ok(None),
            _ => Err(StoreError::Backend("invalid STEWARD_SQLITE_JOURNAL value".into())),
        })?;
    configure(db, requested.as_deref())
}

fn configure(db: &Connection, requested: Option<&str>) -> Result<(), SqliteStoreError> {
    let explicit = requested.map(str::to_ascii_uppercase);
    let mode = match explicit.as_deref() {
        Some(mode @ ("WAL" | "DELETE" | "TRUNCATE" | "MEMORY")) => mode,
        Some(value) => return Err(StoreError::Backend(format!(
            "invalid STEWARD_SQLITE_JOURNAL value {value:?}; expected WAL, DELETE, TRUNCATE, or MEMORY"
        )).into()),
        None if db.path().is_some_and(|p| !p.is_empty() && is_local_linux_fs(Path::new(p))) => "WAL",
        None => "DELETE",
    };
    // Concurrent first opens can race the lock upgrade to WAL. SQLite may not
    // invoke its busy handler for that upgrade, so retry just this pragma.
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        match db.query_row(&format!("PRAGMA journal_mode={mode}"), [], |r| r.get::<_, String>(0)) {
            Ok(effective) => {
                // An in-memory database always reports MEMORY in automatic mode.
                if effective.eq_ignore_ascii_case(mode)
                    || (requested.is_none() && db.path().is_none_or(|p| p.is_empty())) {
                    return Ok(());
                }
                return Err(StoreError::Backend(format!(
                    "SQLite journal mode {mode} could not take effect (effective mode {effective})"
                )).into());
            }
            Err(e) if mode == "WAL" && e.sqlite_error_code() == Some(ErrorCode::DatabaseBusy)
                && Instant::now() < deadline => std::thread::sleep(Duration::from_millis(10)),
            Err(e) => return Err(e.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mount_tables_split_before_unescape_and_choose_deepest_component() {
        for (escaped, decoded) in [("space\\040dir", "space dir"), ("tab\\011dir", "tab\tdir"),
            ("line\\012dir", "line\ndir"), ("slash\\134dir", "slash\\dir")] {
            let path = PathBuf::from(format!("/mnt/{decoded}/db"));
            let info = format!("1 0 0:1 / / rw - ext4 /dev/root rw\n2 1 0:2 / /mnt/{escaped} rw shared:1 - nfs4 server:/ rw\n");
            let mounts = format!("/dev/root / ext4 rw 0 0\nserver:/ /mnt/{escaped} nfs4 rw 0 0\n");
            for (raw, is_info) in [(info.as_bytes(), true), (mounts.as_bytes(), false)] {
                assert_eq!(filesystem(raw, &path, is_info).as_deref(), Some("nfs4"));
                assert_eq!(filesystem(raw, Path::new(&format!("/mnt/{decoded}suffix/db")), is_info).as_deref(), Some("ext4"));
            }
        }
        let raw = b"1 0 0:1 / / rw - nfs remote rw\n2 1 0:2 / /local rw - ext4 /dev/a rw\n3 2 0:3 / /local/nested rw - cifs remote rw\n";
        let local = |path: &str| is_local(filesystem(raw, Path::new(path), true).as_deref());
        assert!(local("/local/db"));
        assert!(!local("/local/nested/db"));
        for mode in [None, Some("AuTo")] {
            assert!(stat_cache_policy(mode, || local("/local/work")).unwrap());
            assert!(!stat_cache_policy(mode, || local("/work")).unwrap());
        }
        assert!(stat_cache_policy(Some("ON"), || false).unwrap());
        assert!(!stat_cache_policy(Some("Off"), || true).unwrap());
        for bad in ["", "yes", "1"] {
            assert!(stat_cache_policy(Some(bad), || true).unwrap_err().to_string().contains("invalid STEWARD_STAT_CACHE"));
        }
        for fs in ["nfs", "nfs4", "lustre", "gpfs", "cifs", "smb3", "ceph", "9p", "beegfs", "glusterfs", "fuse.sshfs", "afs", "ocfs2", "gfs2", "unknown"] {
            assert!(!is_local(Some(fs)));
        }
        assert!(!is_local(None));
        assert_eq!(filesystem(b"malformed", Path::new("/db"), true), None);
    }

    #[test]
    fn explicit_modes_are_validated_and_verified() {
        let db = Connection::open_in_memory().unwrap();
        for mode in ["", "auto", "garbage"] {
            assert!(configure(&db, Some(mode)).unwrap_err().to_string().contains("invalid STEWARD_SQLITE_JOURNAL"));
        }
        configure(&db, Some("mEmOrY")).unwrap();
        assert!(configure(&db, Some("WAL")).unwrap_err().to_string().contains("could not take effect"));
        busy_timeout(&db).unwrap();
        assert_eq!(db.query_row("PRAGMA busy_timeout", [], |r| r.get::<_, u32>(0)).unwrap(), 15_000);
        let dir = crate::test_support::Temp::new();
        let db = Connection::open(dir.0.join("db")).unwrap();
        for mode in ["wal", "dElEtE", "TRUNCATE", "memory"] {
            configure(&db, Some(mode)).unwrap();
            assert_eq!(db.query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0)).unwrap(), mode.to_ascii_lowercase());
        }
    }

    #[test]
    fn resolves_existing_files_and_new_files_under_symlinked_parents() {
        let dir = crate::test_support::Temp::new();
        let real = dir.0.join("real");
        fs::create_dir(&real).unwrap();
        let link = dir.0.join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        assert_eq!(resolved_path(&link.join("new.db")).unwrap(), real.join("new.db"));
        fs::write(real.join("db"), b"").unwrap();
        assert_eq!(resolved_path(&link.join("db")).unwrap(), real.join("db"));
    }
}
