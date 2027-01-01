use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::SnapshotSource;
use crate::blobs::{self, Blob, BlobBatch, BlobReader, blob_exists, load_blob};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use steward_kernel::{
    IgnoreRule, Sha256, StoreError, can_keep_tracked, directory_patterns, is_ignored, may_reinclude,
    merge_text_kway, normalise_path, parse_rules, sha256_hex, unified_diff,
};

pub const MAX_BLOB_BYTES: u64 = 2 * 1024 * 1024;
pub const MAX_WORKSPACE_FILES: u64 = 50_000;
pub const MAX_WORKSPACE_INLINE_BYTES: u64 = 1_073_741_824;
pub const MAX_WORKSPACE_TOTAL_BYTES: u64 = 16 * 1_073_741_824;
pub const COMPRESS_THRESHOLD: usize = 4 * 1024;
pub const CHECKPOINT_INTERVAL: u32 = 32;
const RACY_WINDOW_NS: u64 = 1_000_000_000;
const CAPTURE_CHANGED: &str = "workspace changed during snapshot capture";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OverlaySpec {
    pub base_tree_id: String,
    pub upper_dir: PathBuf,
    pub merged_dev_ino: (u64, u64),
    pub upper_dev_ino: (u64, u64),
    pub base_entries: Arc<BTreeMap<String, TreeEntry>>,
    pub tracked: Arc<HashSet<String>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TreeEntry {
    pub path: String,
    pub sha256: String,
    pub size: u64,
    pub mode: u32,
    pub external: bool,
}

#[derive(Debug)]
pub struct DiffEntry {
    pub path: String,
    pub diff: String,
    /// The per-file limit shortened or replaced this patch.
    pub truncated: bool,
}

#[derive(Debug)]
pub struct DiffBatch {
    pub changed_files: Vec<String>,
    pub entries: Vec<DiffEntry>,
    /// The file count or total byte limit cut the requested output short.
    pub truncated: bool,
}

#[derive(Debug)]
pub struct GrepCandidates {
    pub blobs: BTreeMap<String, String>,
    pub files: Vec<(String, String)>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TreeStats {
    pub trees: u64,
    pub tree_json_bytes: u64,
    pub keyframes: u64,
    pub deltas: u64,
    pub keyframe_bytes: u64,
    pub delta_bytes: u64,
    pub blobs: u64,
    pub blob_bytes: u64,
    pub stored_bytes: u64,
    pub cached_paths: u64,
    pub cached_workspaces: u64,
}

#[derive(Clone, Debug)]
struct FileMeta {
    path: String,
    absolute: PathBuf,
    dev: u64,
    ino: u64,
    size: u64,
    mode: u32,
    mtime_ns: u64,
    ctime_ns: u64,
}

impl PartialEq for FileMeta {
    fn eq(&self, other: &Self) -> bool {
        self.path == other.path
            && self.dev == other.dev
            && self.ino == other.ino
            && self.size == other.size
            && self.mode == other.mode
            && self.mtime_ns == other.mtime_ns
            && self.ctime_ns == other.ctime_ns
    }
}
impl Eq for FileMeta {}

pub fn ensure_schema(connection: &Connection) -> Result<(), rusqlite::Error> {
    connection.execute_batch(blobs::SCHEMA)?;
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS artifact_trees (
            tree_id TEXT PRIMARY KEY,
            entries TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS workspace_stat_cache (
            workspace TEXT NOT NULL,
            path TEXT NOT NULL,
            dev INTEGER NOT NULL,
            ino INTEGER NOT NULL,
            size INTEGER NOT NULL,
            mode INTEGER NOT NULL,
            mtime_ns INTEGER NOT NULL,
            ctime_ns INTEGER NOT NULL,
            sha256 TEXT NOT NULL,
            captured_ns INTEGER NOT NULL,
            PRIMARY KEY (workspace, path)
        );
        CREATE INDEX IF NOT EXISTS stat_cache_workspace ON workspace_stat_cache(workspace);",
    )
}

pub(crate) fn reject_symlink_ancestors(path: &Path) -> Result<(), StoreError> {
    for ancestor in path.ancestors() {
        if ancestor.is_symlink() {
            return Err(StoreError::InvalidPath(format!(
                "symlink in workspace path: {}",
                ancestor.display()
            )));
        }
    }
    Ok(())
}

pub fn validate_workspace(path: &Path) -> Result<PathBuf, StoreError> {
    reject_symlink_ancestors(path)?;
    let root = path
        .canonicalize()
        .map_err(|error| StoreError::Backend(error.to_string()))?;
    if !root.is_dir() {
        return Err(StoreError::InvalidPath(
            "workspace must be a directory".to_owned(),
        ));
    }
    Ok(root)
}

pub fn capture(
    connection: &mut Connection,
    workspace: &Path,
    base_tree_id: Option<&str>,
    protected: &[PathBuf],
) -> Result<String, StoreError> {
    capture_with_pool(connection, None, workspace, base_tree_id, protected)
}

pub(crate) fn capture_with_pool(
    connection: &mut Connection,
    mut pool: Option<&mut Connection>,
    workspace: &Path,
    base_tree_id: Option<&str>,
    protected: &[PathBuf],
) -> Result<String, StoreError> {
    let mut retries = 0;
    loop {
        match capture_once(connection, pool.as_deref_mut(), workspace, base_tree_id, protected) {
            Err(StoreError::Backend(message))
                if message.starts_with(CAPTURE_CHANGED) && retries < 3 =>
            {
                retries += 1;
                thread::sleep(Duration::from_millis(15));
            }
            result => return result,
        }
    }
}

fn capture_once(
    connection: &mut Connection,
    pool: Option<&mut Connection>,
    workspace: &Path,
    base_tree_id: Option<&str>,
    protected: &[PathBuf],
) -> Result<String, StoreError> {
    let root = validate_workspace(workspace)?;
    let reuse_cache = crate::journal::reuse_stat_cache(&root)?;
    let mut excluded = excluded_paths(connection, &root, protected)?;
    if let Some(pool) = pool.as_deref() {
        excluded.extend(pool_paths(pool)?);
    }
    let base_entries = match base_tree_id {
        Some(id) => load_entries(connection, id)?,
        None => BTreeMap::new(),
    };
    let tracked = base_entries
        .keys()
        .filter(|p| can_keep_tracked(p))
        .cloned()
        .collect();
    let captured_ns = now_ns();
    let transaction = connection.transaction().map_err(sql_error)?;
    let blobs = pool.as_deref().unwrap_or(&transaction);
    let mut batch = BlobBatch::default();
    // Even when reuse is disabled, refresh source hints for external files.
    let cache = if reuse_cache {
        read_cache(&transaction, &root)?
    } else {
        transaction.execute("DELETE FROM workspace_stat_cache WHERE workspace=?1", [root.to_string_lossy()])
            .map_err(sql_error)?;
        HashMap::new()
    };
    let files = scan(&root, &excluded, &tracked)?.files;
    let mut entries = Vec::with_capacity(files.len());
    let mut updates = Vec::new();
    for file in &files {
        let external = file.size > MAX_BLOB_BYTES;
        let prior = cache.get(&file.path);
        let reusable = prior.filter(|cached| {
            file_matches_cached(file, cached)
                && file.mtime_ns.saturating_add(RACY_WINDOW_NS) < cached.captured_ns
        });
        let sha256 = if let Some(cached) = reusable
            && (external || blob_exists(blobs, &cached.sha256)?)
        {
            cached.sha256.clone()
        } else {
            let (hash, payload) = read_stable(&file.absolute, file)?;
            if let Some(bytes) = payload {
                batch.stage(blobs, &hash, bytes)?;
            }
            updates.push((file, hash.clone(), captured_ns));
            hash
        };
        entries.push(TreeEntry {
            path: file.path.clone(),
            sha256,
            size: file.size,
            mode: file.mode,
            external,
        });
    }
    if files != scan(&root, &excluded, &tracked)?.files {
        return Err(StoreError::Backend(CAPTURE_CHANGED.into()));
    }
    let full_json = encode_keyframe(&entries);
    batch.put_blobs_batch(&transaction, pool)?;
    let tree_id = sha256_hex(full_json.as_bytes());
    let current_paths: HashSet<String> = entries.iter().map(|entry| entry.path.clone()).collect();
    if !tree_exists(&transaction, &tree_id)? {
        let base_depth = base_tree_id
            .map(|id| tree_depth(&transaction, id))
            .transpose()?
            .unwrap_or(0);
        if let Some(base) = base_tree_id.filter(|_| base_depth + 1 < CHECKPOINT_INTERVAL) {
            let upserts = entries
                .iter()
                .filter(|e| base_entries.get(&e.path) != Some(*e))
                .cloned()
                .collect::<Vec<_>>();
            let deletes = base_entries
                .keys()
                .filter(|p| !current_paths.contains(*p))
                .map(|p| format!("\"{}\"", json_escape(p)))
                .collect::<Vec<_>>()
                .join(",");
            let depth = base_depth + 1;
            let delta = format!(
                r#"{{"base":"{}","depth":{},"upserts":{},"deletes":[{}]}}"#,
                json_escape(base),
                depth,
                encode_keyframe(&upserts),
                deletes
            );
            transaction
                .execute(
                    "INSERT INTO artifact_trees(tree_id,entries) VALUES (?1,?2)",
                    params![tree_id, delta],
                )
                .map_err(sql_error)?;
        } else {
            transaction
                .execute(
                    "INSERT INTO artifact_trees(tree_id,entries) VALUES (?1,?2)",
                    params![tree_id, full_json],
                )
                .map_err(sql_error)?;
        }
    }
    for (file, hash, captured) in updates {
        transaction.execute(
            "INSERT OR REPLACE INTO workspace_stat_cache(workspace,path,dev,ino,size,mode,mtime_ns,ctime_ns,sha256,captured_ns) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
            params![root.to_string_lossy(), file.path, file.dev, file.ino, file.size, file.mode, file.mtime_ns, file.ctime_ns, hash, captured],
        ).map_err(sql_error)?;
    }
    for path in cache.keys().filter(|path| !current_paths.contains(*path)) {
        transaction
            .execute(
                "DELETE FROM workspace_stat_cache WHERE workspace=?1 AND path=?2",
                params![root.to_string_lossy(), path],
            )
            .map_err(sql_error)?;
    }
    transaction.commit().map_err(sql_error)?;
    Ok(tree_id)
}

#[cfg(target_os = "linux")]
fn overlay_xattr(path: &Path, suffix: &str) -> Result<Option<Vec<u8>>, ()> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    unsafe extern "C" {
        fn lgetxattr(
            path: *const std::ffi::c_char,
            name: *const std::ffi::c_char,
            value: *mut std::ffi::c_void,
            size: usize,
        ) -> isize;
    }
    let c_path = CString::new(path.as_os_str().as_bytes()).map_err(|_| ())?;
    for prefix in ["user.overlay.", "trusted.overlay."] {
        let c_name = CString::new(format!("{prefix}{suffix}")).map_err(|_| ())?;
        let mut buf = [0u8; 256];
        let n = unsafe { lgetxattr(c_path.as_ptr(), c_name.as_ptr(), buf.as_mut_ptr().cast(), buf.len()) };
        if n >= 0 {
            return Ok(Some(buf[..n as usize].to_vec()));
        }
        match std::io::Error::last_os_error().raw_os_error() {
            Some(61 | 95) => continue, // ENODATA | ENOTSUP/EOPNOTSUPP
            Some(34) => {
                // ERANGE: query exact size and retry dynamically.
                let needed = unsafe { lgetxattr(c_path.as_ptr(), c_name.as_ptr(), std::ptr::null_mut(), 0) };
                if needed < 0 || needed > 65536 {
                    return Err(());
                }
                let mut dyn_buf = vec![0u8; needed as usize];
                let n2 = unsafe {
                    lgetxattr(c_path.as_ptr(), c_name.as_ptr(), dyn_buf.as_mut_ptr().cast(), dyn_buf.len())
                };
                if n2 >= 0 {
                    dyn_buf.truncate(n2 as usize);
                    return Ok(Some(dyn_buf));
                }
                return Err(());
            }
            _ => return Err(()),
        }
    }
    Ok(None)
}

#[cfg(target_os = "linux")]
struct OverlayDelta {
    deletions_exact: HashSet<String>,
    deletions_prefix: Vec<String>,
    files: Vec<FileMeta>,
}

#[cfg(target_os = "linux")]
fn scan_overlay_upper(
    merged_root: &Path,
    upper_root: &Path,
    excluded: &HashSet<PathBuf>,
    tracked: &HashSet<String>,
) -> Result<Option<OverlayDelta>, StoreError> {
    if merged_root.ancestors().any(|p| excluded.contains(p)) {
        return Err(StoreError::InvalidPath(format!(
            "protected workspace: {}",
            merged_root.display()
        )));
    }
    let mut scan = Scan::new();
    let mut rules = Vec::new();
    scan.load_rules(&mut rules, merged_root, "");
    let mut delta = OverlayDelta {
        deletions_exact: HashSet::new(),
        deletions_prefix: Vec::new(),
        files: Vec::new(),
    };
    if !scan_overlay_upper_dir(
        merged_root,
        upper_root,
        upper_root,
        &mut rules,
        excluded,
        tracked,
        &mut scan,
        &mut delta,
    )? {
        return Ok(None);
    }
    delta.files.sort_by(|l, r| l.path.cmp(&r.path));
    delta.deletions_prefix.sort();
    let mut compact_prefixes: Vec<String> = Vec::with_capacity(delta.deletions_prefix.len());
    for pref in delta.deletions_prefix {
        if !compact_prefixes.last().is_some_and(|prev| pref.starts_with(prev)) {
            compact_prefixes.push(pref);
        }
    }
    delta.deletions_prefix = compact_prefixes;
    Ok(Some(delta))
}

#[cfg(target_os = "linux")]
#[allow(clippy::too_many_arguments)]
fn scan_overlay_upper_dir(
    merged_root: &Path,
    upper_root: &Path,
    current_upper: &Path,
    rules: &mut Vec<IgnoreRule>,
    excluded: &HashSet<PathBuf>,
    tracked: &HashSet<String>,
    scan: &mut Scan,
    delta: &mut OverlayDelta,
) -> Result<bool, StoreError> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};

    for child in fs::read_dir(current_upper).map_err(scan_error)? {
        let child = child.map_err(scan_error)?;
        let upper_path = child.path();
        let rel_os = upper_path
            .strip_prefix(upper_root)
            .map_err(|e| StoreError::InvalidPath(e.to_string()))?;
        let Some(rel_raw) = rel_os.to_str() else {
            continue;
        };
        let relative = rel_raw.replace(std::path::MAIN_SEPARATOR, "/");
        let file_name = child.file_name();
        if file_name == ".gitignore" || file_name == ".stewardignore" {
            return Ok(false);
        }
        let merged_path = merged_root.join(&relative);
        if excluded.contains(&merged_path) {
            delta.deletions_exact.insert(relative.clone());
            delta.deletions_prefix.push(format!("{relative}/"));
            continue;
        }
        let u_meta = fs::symlink_metadata(&upper_path).map_err(scan_error)?;
        let ft = u_meta.file_type();
        if (ft.is_char_device() && u_meta.rdev() == 0) || ft.is_symlink() {
            delta.deletions_exact.insert(relative.clone());
            delta.deletions_prefix.push(format!("{relative}/"));
            continue;
        }
        if u_meta.is_dir() {
            delta.deletions_exact.insert(relative.clone());
            let Ok(opaque) = overlay_xattr(&upper_path, "opaque") else {
                return Ok(false);
            };
            let Ok(redirect) = overlay_xattr(&upper_path, "redirect") else {
                return Ok(false);
            };
            let is_opaque = opaque.as_deref() == Some(b"y");
            let is_redirect = redirect.is_some_and(|v| !v.is_empty());
            if is_opaque || is_redirect {
                delta.deletions_prefix.push(format!("{relative}/"));
            }
            let ignored = is_ignored(&relative, rules, true);
            if !ignored
                || may_reinclude(&relative, rules)
                || tracked
                    .iter()
                    .any(|item| item.starts_with(&format!("{relative}/")))
            {
                let inherited = rules.len();
                if !ignored {
                    scan.load_rules(rules, &merged_path, &relative);
                }
                if is_redirect {
                    let mut sub = Scan::new();
                    scan_dir(merged_root, &merged_path, rules, excluded, tracked, &mut sub)?;
                    delta.files.extend(sub.files);
                } else if !scan_overlay_upper_dir(
                    merged_root,
                    upper_root,
                    &upper_path,
                    rules,
                    excluded,
                    tracked,
                    scan,
                    delta,
                )? {
                    rules.truncate(inherited);
                    return Ok(false);
                }
                rules.truncate(inherited);
            } else {
                delta.deletions_prefix.push(format!("{relative}/"));
            }
        } else if u_meta.is_file() {
            delta.deletions_prefix.push(format!("{relative}/"));
            if !is_ignored(&relative, rules, false) || tracked.contains(&relative) {
                if normalise_path(&relative).as_deref() != Ok(relative.as_str()) {
                    if tracked.contains(&relative) {
                        return Err(StoreError::InvalidPath(relative));
                    }
                    delta.deletions_exact.insert(relative);
                    continue;
                }
                let m_meta = fs::symlink_metadata(&merged_path).map_err(scan_error)?;
                if m_meta.is_file() && !m_meta.file_type().is_symlink() {
                    delta.files.push(file_meta(&merged_path, relative, &m_meta)?);
                } else {
                    delta.deletions_exact.insert(relative);
                }
            } else {
                delta.deletions_exact.insert(relative);
            }
        } else {
            delta.deletions_exact.insert(relative.clone());
            delta.deletions_prefix.push(format!("{relative}/"));
        }
    }
    Ok(true)
}

#[cfg(target_os = "linux")]
fn capture_overlay_once(
    connection: &mut Connection,
    pool: Option<&mut Connection>,
    workspace: &Path,
    spec: &OverlaySpec,
    base_tree_id: Option<&str>,
    protected: &[PathBuf],
) -> Result<Option<String>, StoreError> {
    if base_tree_id.is_none() {
        return Ok(None);
    }
    let root = validate_workspace(workspace)?;
    let upper_root = validate_workspace(&spec.upper_dir)?;
    let Ok(root_meta) = fs::symlink_metadata(&root) else {
        return Ok(None);
    };
    let Ok(upper_meta) = fs::symlink_metadata(&upper_root) else {
        return Ok(None);
    };
    if (metadata_dev(&root_meta), metadata_ino(&root_meta)) != spec.merged_dev_ino
        || (metadata_dev(&upper_meta), metadata_ino(&upper_meta)) != spec.upper_dev_ino
    {
        return Ok(None);
    }
    let reuse_cache = crate::journal::reuse_stat_cache(&root)?;
    let mut excluded = excluded_paths(connection, &root, protected)?;
    if let Some(pool) = pool.as_deref() {
        excluded.extend(pool_paths(pool)?);
    }
    let delta_base_id = base_tree_id.or(Some(spec.base_tree_id.as_str()));
    let custom_delta_base = match delta_base_id {
        Some(id) if id != spec.base_tree_id => Some(load_entries(connection, id)?),
        _ => None,
    };
    let tracked_cow;
    let tracked: &HashSet<String> = if let Some(extra) = &custom_delta_base {
        let mut set = (*spec.tracked).clone();
        set.extend(extra.keys().filter(|p| can_keep_tracked(p)).cloned());
        tracked_cow = set;
        &tracked_cow
    } else {
        &spec.tracked
    };

    let Some(delta) = scan_overlay_upper(&root, &upper_root, &excluded, tracked)? else {
        return Ok(None);
    };

    let any_excluded = spec.base_entries.keys().any(|k| excluded.contains(&root.join(k)));
    let any_deleted = (!delta.deletions_exact.is_empty()
        && delta.deletions_exact.iter().any(|k| spec.base_entries.contains_key(k)))
        || (!delta.deletions_prefix.is_empty()
            && delta.deletions_prefix.iter().any(|pref| {
                spec.base_entries
                    .range(pref.clone()..)
                    .next()
                    .is_some_and(|(k, _)| k.starts_with(pref))
            }));
    if reuse_cache && delta.files.is_empty() && !any_deleted && !any_excluded {
        let mut budget = WorkspaceScanBudget::new();
        for entry in spec.base_entries.values() {
            budget.include(&root, &entry.path, entry.size)?;
        }
        let Some(recheck) = scan_overlay_upper(&root, &upper_root, &excluded, tracked)? else {
            return Ok(None);
        };
        if recheck.files.is_empty()
            && recheck.deletions_exact == delta.deletions_exact
            && recheck.deletions_prefix == delta.deletions_prefix
        {
            return Ok(Some(spec.base_tree_id.clone()));
        }
        return Err(StoreError::Backend(CAPTURE_CHANGED.into()));
    }
    let delta_base_entries: &BTreeMap<String, TreeEntry> =
        custom_delta_base.as_ref().unwrap_or(&spec.base_entries);

    let captured_ns = now_ns();
    let transaction = connection.transaction().map_err(sql_error)?;
    let blobs = pool.as_deref().unwrap_or(&transaction);
    let mut batch = BlobBatch::default();
    let cache = if reuse_cache {
        read_cache(&transaction, &root)?
    } else {
        transaction
            .execute(
                "DELETE FROM workspace_stat_cache WHERE workspace=?1",
                [root.to_string_lossy()],
            )
            .map_err(sql_error)?;
        HashMap::new()
    };

    let mut staged_entries = Vec::with_capacity(delta.files.len());
    let mut updates = Vec::new();
    for file in &delta.files {
        let external = file.size > MAX_BLOB_BYTES;
        let prior = cache.get(&file.path);
        let reusable = prior.filter(|cached| {
            file_matches_cached(file, cached)
                && file.mtime_ns.saturating_add(RACY_WINDOW_NS) < cached.captured_ns
        });
        let sha256 = if let Some(cached) = reusable
            && (external || blob_exists(blobs, &cached.sha256)?)
        {
            cached.sha256.clone()
        } else {
            let (hash, payload) = read_stable(&file.absolute, file)?;
            if let Some(bytes) = payload {
                batch.stage(blobs, &hash, bytes)?;
            }
            updates.push((file, hash.clone(), captured_ns));
            hash
        };
        staged_entries.push(TreeEntry {
            path: file.path.clone(),
            sha256,
            size: file.size,
            mode: file.mode,
            external,
        });
    }

    let Some(recheck) = scan_overlay_upper(&root, &upper_root, &excluded, tracked)? else {
        return Ok(None);
    };
    if delta.files != recheck.files
        || delta.deletions_exact != recheck.deletions_exact
        || delta.deletions_prefix != recheck.deletions_prefix
    {
        return Err(StoreError::Backend(CAPTURE_CHANGED.into()));
    }

    let mut merged_entries = (*spec.base_entries).clone();
    if any_excluded || !delta.deletions_exact.is_empty() || !delta.deletions_prefix.is_empty() {
        merged_entries.retain(|k, _| {
            !excluded.contains(&root.join(k))
                && !delta.deletions_exact.contains(k)
                && !delta.deletions_prefix.iter().any(|pref| k.starts_with(pref))
        });
    }
    for entry in staged_entries {
        merged_entries.insert(entry.path.clone(), entry);
    }

    let mut budget = WorkspaceScanBudget::new();
    for entry in merged_entries.values() {
        budget.include(&root, &entry.path, entry.size)?;
    }

    let entries: Vec<TreeEntry> = merged_entries.into_values().collect();
    let full_json = encode_keyframe(&entries);
    batch.put_blobs_batch(&transaction, pool)?;
    let tree_id = sha256_hex(full_json.as_bytes());
    let current_paths: HashSet<String> = entries.iter().map(|e| e.path.clone()).collect();
    if !tree_exists(&transaction, &tree_id)? {
        let base_depth = delta_base_id
            .map(|id| tree_depth(&transaction, id))
            .transpose()?
            .unwrap_or(0);
        if let Some(base) = delta_base_id.filter(|_| base_depth + 1 < CHECKPOINT_INTERVAL) {
            let upserts = entries
                .iter()
                .filter(|e| delta_base_entries.get(&e.path) != Some(*e))
                .cloned()
                .collect::<Vec<_>>();
            let deletes = delta_base_entries
                .keys()
                .filter(|p| !current_paths.contains(*p))
                .map(|p| format!("\"{}\"", json_escape(p)))
                .collect::<Vec<_>>()
                .join(",");
            let depth = base_depth + 1;
            let delta_json = format!(
                r#"{{"base":"{}","depth":{},"upserts":{},"deletes":[{}]}}"#,
                json_escape(base),
                depth,
                encode_keyframe(&upserts),
                deletes
            );
            transaction
                .execute(
                    "INSERT INTO artifact_trees(tree_id,entries) VALUES (?1,?2)",
                    params![tree_id, delta_json],
                )
                .map_err(sql_error)?;
        } else {
            transaction
                .execute(
                    "INSERT INTO artifact_trees(tree_id,entries) VALUES (?1,?2)",
                    params![tree_id, full_json],
                )
                .map_err(sql_error)?;
        }
    }
    for (file, hash, captured) in updates {
        transaction.execute(
            "INSERT OR REPLACE INTO workspace_stat_cache(workspace,path,dev,ino,size,mode,mtime_ns,ctime_ns,sha256,captured_ns) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
            params![root.to_string_lossy(), file.path, file.dev, file.ino, file.size, file.mode, file.mtime_ns, file.ctime_ns, hash, captured],
        ).map_err(sql_error)?;
    }
    for path in cache.keys().filter(|path| !current_paths.contains(*path)) {
        transaction
            .execute(
                "DELETE FROM workspace_stat_cache WHERE workspace=?1 AND path=?2",
                params![root.to_string_lossy(), path],
            )
            .map_err(sql_error)?;
    }
    transaction.commit().map_err(sql_error)?;
    Ok(Some(tree_id))
}

pub(crate) fn capture_overlay_or_full(
    connection: &mut Connection,
    mut pool: Option<&mut Connection>,
    workspace: &Path,
    spec: Option<&OverlaySpec>,
    base_tree_id: Option<&str>,
    protected: &[PathBuf],
) -> Result<String, StoreError> {
    #[cfg(target_os = "linux")]
    if let Some(spec) = spec {
        let mut retries = 0;
        loop {
            match capture_overlay_once(
                connection,
                pool.as_deref_mut(),
                workspace,
                spec,
                base_tree_id,
                protected,
            ) {
                Ok(Some(tree_id)) => return Ok(tree_id),
                Ok(None) => break,
                Err(StoreError::Backend(message))
                    if message.starts_with(CAPTURE_CHANGED) && retries < 3 =>
                {
                    retries += 1;
                    thread::sleep(Duration::from_millis(15));
                }
                Err(err) => return Err(err),
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = spec;
    capture_with_pool(connection, pool, workspace, base_tree_id, protected)
}

pub(crate) fn without_venv(connection: &Connection, tree_id: &str) -> Result<String, StoreError> {
    let mut entries = load_entries(connection, tree_id)?;
    let count = entries.len();
    entries.retain(|path, _| !path.rsplit('/').skip(1).any(|part| part == ".venv"));
    if entries.len() == count {
        return Ok(tree_id.to_owned());
    }
    intern_keyframe(connection, entries.into_values().collect())
}

fn intern_keyframe(connection: &Connection, entries: Vec<TreeEntry>) -> Result<String, StoreError> {
    let json = encode_keyframe(&entries);
    let id = sha256_hex(json.as_bytes());
    connection
        .execute(
            "INSERT OR IGNORE INTO artifact_trees(tree_id,entries) VALUES (?1,?2)",
            params![id, json],
        )
        .map_err(sql_error)?;
    Ok(id)
}

#[derive(Debug, PartialEq, Eq)]
pub struct MergeResult {
    pub tree_id: String,
    pub merged_files: Vec<String>,
    pub conflicts: Vec<MergeConflict>,
    pub approximate_files: Vec<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct MergeConflict {
    pub path: String,
    pub kind: ConflictKind,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ConflictKind {
    AddAdd(Vec<(usize, TreeEntry)>),
    DeleteModify {
        deleters: Vec<usize>,
        modifiers: Vec<usize>,
    },
    ModeConflict(Vec<(usize, u32)>),
    BinaryConflict(Vec<(usize, TreeEntry)>),
    BlobTooLarge {
        size: usize,
        proposals: Vec<(usize, TreeEntry)>,
    },
    TextConflict {
        base_range: [usize; 2],
        merged_range: [usize; 2],
        base_excerpt: Excerpt,
        proposals: Vec<(usize, Excerpt)>,
        approximate_alignment: bool,
    },
    PathTopology(Vec<(usize, Vec<String>)>),
}

#[derive(Debug, PartialEq, Eq)]
pub struct Excerpt {
    pub text: String,
    pub byte_len: usize,
    pub truncated: bool,
}

impl Excerpt {
    fn new(bytes: &[u8]) -> Self {
        const LIMIT: usize = 4096;
        let text = String::from_utf8_lossy(&bytes[..bytes.len().min(LIMIT)]);
        // Invalid bytes can expand to three-byte replacement characters.
        let mut end = text.len().min(LIMIT);
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        Self {
            text: text[..end].to_owned(),
            byte_len: bytes.len(),
            truncated: bytes.len() > LIMIT || end < text.len(),
        }
    }
}

// Keep each path's decision together until the topology pass can commit or discard it.
#[derive(Default)]
struct PathMerge {
    entry: Option<TreeEntry>,
    blob: Option<Vec<u8>>,
    conflicts: Vec<ConflictKind>,
    approximate: bool,
}

impl PathMerge {
    fn take(entry: Option<&TreeEntry>) -> Self {
        Self {
            entry: entry.cloned(),
            ..Self::default()
        }
    }
}

fn metadata(writers: &[(usize, &TreeEntry)]) -> Vec<(usize, TreeEntry)> {
    writers.iter().map(|&(i, e)| (i, e.clone())).collect()
}

fn merge_content(
    connection: &Connection,
    base: &TreeEntry,
    writers: &[(usize, &TreeEntry)],
) -> Result<PathMerge, StoreError> {
    let Some(&(_, first)) = writers.first() else {
        return Ok(PathMerge::take(Some(base)));
    };
    if writers.iter().all(|(_, e)| e.sha256 == first.sha256) {
        return Ok(PathMerge::take(Some(first)));
    }
    let binary = || PathMerge {
        conflicts: vec![ConflictKind::BinaryConflict(metadata(writers))],
        ..PathMerge::take(Some(base))
    };
    if base.external || writers.iter().any(|(_, e)| e.external) {
        return Ok(binary());
    }
    let old = load_blob(connection, &base.sha256)?;
    if old.contains(&0) {
        return Ok(binary());
    }
    let mut blobs = BTreeMap::new();
    for (_, e) in writers {
        if let std::collections::btree_map::Entry::Vacant(slot) = blobs.entry(&e.sha256) {
            let bytes = load_blob(connection, &e.sha256)?;
            if bytes.contains(&0) {
                return Ok(binary());
            }
            slot.insert(bytes);
        }
    }
    let proposals: Vec<_> = writers
        .iter()
        .map(|(i, e)| (*i, blobs[&e.sha256].as_slice()))
        .collect();
    let merged = merge_text_kway(&old, &proposals);
    let mut plan = PathMerge {
        approximate: merged.approximate,
        ..PathMerge::take(Some(base))
    };
    if merged.bytes.len() as u64 > MAX_BLOB_BYTES {
        plan.conflicts.push(ConflictKind::BlobTooLarge {
            size: merged.bytes.len(),
            proposals: metadata(writers),
        });
        return Ok(plan);
    }
    let entry = plan.entry.as_mut().unwrap();
    entry.sha256 = sha256_hex(&merged.bytes);
    entry.size = merged.bytes.len() as u64;
    plan.blob = Some(merged.bytes);
    for c in merged.conflicts {
        plan.conflicts.push(ConflictKind::TextConflict {
            base_range: [c.base_start, c.base_end],
            merged_range: [c.merged_start, c.merged_end],
            base_excerpt: Excerpt::new(&c.base_bytes),
            proposals: c
                .proposals
                .into_iter()
                .map(|(i, bytes)| (i, Excerpt::new(&bytes)))
                .collect(),
            approximate_alignment: merged.approximate,
        });
    }
    Ok(plan)
}

fn merge_path(
    connection: &Connection,
    base: Option<&TreeEntry>,
    writers: &[(usize, Option<&TreeEntry>)],
) -> Result<PathMerge, StoreError> {
    let Some(&(_, first)) = writers.first() else {
        return Ok(PathMerge::take(base));
    };
    if writers.iter().all(|&(_, e)| e == first) {
        return Ok(PathMerge::take(first));
    }
    let present: Vec<_> = writers
        .iter()
        .filter_map(|&(i, e)| e.map(|e| (i, e)))
        .collect();
    let Some(base) = base else {
        return Ok(PathMerge {
            conflicts: vec![ConflictKind::AddAdd(metadata(&present))],
            ..PathMerge::default()
        });
    };
    if present.len() < writers.len() {
        return Ok(PathMerge {
            conflicts: vec![ConflictKind::DeleteModify {
                deleters: writers
                    .iter()
                    .filter_map(|(i, e)| e.is_none().then_some(*i))
                    .collect(),
                modifiers: present.iter().map(|(i, _)| *i).collect(),
            }],
            ..PathMerge::take(Some(base))
        });
    }

    let content: Vec<_> = present
        .iter()
        .copied()
        .filter(|(_, e)| e.sha256 != base.sha256)
        .collect();
    let mut plan = merge_content(connection, base, &content)?;
    let base_mode = base.mode & 0o7777;
    let modes: Vec<_> = present
        .iter()
        .map(|(i, e)| (*i, e.mode & 0o7777))
        .filter(|(_, m)| *m != base_mode)
        .collect();
    plan.entry.as_mut().unwrap().mode = match modes.first() {
        None => base_mode,
        Some(&(_, mode)) if modes.iter().all(|&(_, m)| m == mode) => mode,
        _ => {
            plan.conflicts.insert(0, ConflictKind::ModeConflict(modes));
            base_mode
        }
    };
    Ok(plan)
}

fn prefixes(path: &str) -> impl Iterator<Item = &str> {
    path.match_indices('/').map(|(i, _)| &path[..i])
}

type EntryMap = BTreeMap<String, TreeEntry>;

fn restore_topology(
    plans: &mut BTreeMap<String, PathMerge>,
    base: &EntryMap,
    slices: &[(usize, EntryMap)],
) {
    // The first file prefix of each retained file is already the outermost offender.
    let roots: BTreeSet<String> = plans
        .iter()
        .filter(|(_, plan)| plan.entry.is_some())
        .filter_map(|(q, _)| {
            prefixes(q)
                .find(|p| plans.get(*p).is_some_and(|plan| plan.entry.is_some()))
                .map(str::to_owned)
        })
        .collect();
    if roots.is_empty() {
        return;
    }
    let mut competing = BTreeMap::<String, BTreeMap<usize, Vec<String>>>::new();
    for (path, plan) in plans.iter_mut() {
        let mut ancestors = prefixes(path).chain(std::iter::once(path.as_str()));
        let Some(root) = ancestors.find(|p| roots.contains(*p)) else {
            continue;
        };
        let original = base.get(path);
        *plan = PathMerge::take(original);
        let sides = competing.entry(root.to_owned()).or_default();
        for (i, slice) in slices {
            if slice.get(path) != original {
                sides.entry(*i).or_default().push(path.clone());
            }
        }
    }
    for (root, sides) in competing {
        let kind = ConflictKind::PathTopology(sides.into_iter().collect());
        plans.get_mut(&root).unwrap().conflicts.push(kind);
    }
}

pub fn merge_trees(
    connection: &mut Connection,
    base_tree: &str,
    slices: &[(usize, String)],
) -> Result<MergeResult, StoreError> {
    merge_with_pool(connection, None, base_tree, slices)
}

pub(crate) fn merge_with_pool(
    connection: &mut Connection,
    pool: Option<&mut Connection>,
    base_tree: &str,
    slices: &[(usize, String)],
) -> Result<MergeResult, StoreError> {
    let mut order: Vec<_> = slices.iter().collect();
    order.sort_unstable_by_key(|(i, _)| *i);
    if order.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err(StoreError::Backend("duplicate slice index".into()));
    }
    let tx = connection.transaction().map_err(sql_error)?;
    let blobs = pool.as_deref().unwrap_or(&tx);
    let mut batch = BlobBatch::default();
    let base = load_entries(&tx, base_tree)?;
    let slices: Vec<_> = order
        .into_iter()
        .map(|(i, tree)| Ok((*i, load_entries(&tx, tree)?)))
        .collect::<Result<_, StoreError>>()?;
    let paths: BTreeSet<_> = base
        .keys()
        .chain(slices.iter().flat_map(|(_, m)| m.keys()))
        .cloned()
        .collect();
    let mut plans = BTreeMap::new();
    for path in paths {
        let original = base.get(&path);
        let writers: Vec<_> = slices
            .iter()
            .map(|(i, m)| (*i, m.get(&path)))
            .filter(|(_, e)| *e != original)
            .collect();
        let plan = merge_path(blobs, original, &writers)?;
        plans.insert(path, plan);
    }
    restore_topology(&mut plans, &base, &slices);

    let mut entries = Vec::new();
    let mut conflicts = Vec::new();
    let mut merged_files = Vec::new();
    let mut approximate_files = Vec::new();
    for (path, plan) in plans {
        if base.get(&path) != plan.entry.as_ref() {
            merged_files.push(path.clone());
        }
        if plan.approximate {
            approximate_files.push(path.clone());
        }
        for kind in plan.conflicts {
            conflicts.push(MergeConflict {
                path: path.clone(),
                kind,
            });
        }
        if let Some(entry) = plan.entry {
            if let Some(bytes) = plan.blob {
                batch.stage(blobs, &entry.sha256, bytes)?;
            }
            entries.push(entry);
        }
    }
    batch.put_blobs_batch(&tx, pool)?;
    let tree_id = intern_keyframe(&tx, entries)?;
    tx.commit().map_err(sql_error)?;
    Ok(MergeResult {
        tree_id,
        conflicts,
        merged_files,
        approximate_files,
    })
}

pub fn entries(connection: &Connection, tree_id: &str) -> Result<Vec<TreeEntry>, StoreError> {
    Ok(load_entries(connection, tree_id)?.into_values().collect())
}

pub fn list_files(connection: &Connection, tree_id: &str) -> Result<Vec<String>, StoreError> {
    Ok(load_entries(connection, tree_id)?.into_keys().collect())
}

pub fn read_bytes(
    db: &impl SnapshotSource, tree_id: &str, path: &str, max_bytes: Option<u64>,
) -> Result<(u64, Option<Vec<u8>>), StoreError> {
    let path = normalise_path(path).map_err(StoreError::InvalidPath)?;
    let entry = load_entries(db.session(), tree_id)?
        .remove(&path)
        .ok_or_else(|| StoreError::Backend(format!("path not in snapshot: {path}")))?;
    if entry.external || max_bytes.is_some_and(|limit| entry.size > limit) {
        return Ok((entry.size, None));
    }
    Ok((entry.size, Some(load_blob(db.blobs(), &entry.sha256)?)))
}

pub fn read_text(db: &impl SnapshotSource, tree_id: &str, path: &str) -> Result<String, StoreError> {
    let bytes = read_bytes(db, tree_id, path, None)?.1.ok_or_else(|| {
        StoreError::Backend(format!("file is external (too large to store): {path}"))
    })?;
    String::from_utf8(bytes)
        .map_err(|_| StoreError::Backend(format!("file is not valid UTF-8 text: {path}")))
}

pub fn grep_candidates(
    db: &impl SnapshotSource,
    tree_id: &str,
    paths: &[String],
    literals: &[String],
    max_bytes: Option<u64>,
) -> Result<GrepCandidates, StoreError> {
    let entries = load_entries(db.session(), tree_id)?;
    let limit = max_bytes.unwrap_or(MAX_BLOB_BYTES);
    let paths: Vec<_> = if paths.is_empty() {
        entries.keys().collect()
    } else {
        paths.iter().collect()
    };
    let mut files = Vec::new();
    let mut seen = HashSet::new();
    let mut rows = Vec::new();
    let mut reader = BlobReader::new(db.blobs())?;
    for path in paths {
        let path = normalise_path(path).map_err(StoreError::InvalidPath)?;
        let Some(entry) = entries.get(&path) else {
            continue;
        };
        if entry.external || entry.size > limit {
            continue;
        }
        if seen.insert(&entry.sha256) {
            rows.push((entry.sha256.as_str(), reader.fetch(&entry.sha256)?));
        }
        files.push((path, entry.sha256.clone()));
    }

    let filter = |chunk: Vec<(&str, Blob)>| -> Result<_, StoreError> {
        let mut blobs = BTreeMap::new();
        for (sha, blob) in chunk {
            let bytes = blob.decode(sha)?;
            if bytes.len() as u64 > limit || bytes.contains(&0) {
                continue;
            }
            if let Some(text) = String::from_utf8(bytes)
                .ok()
                .filter(|text| literals.iter().all(|lit| text.contains(lit.as_str())))
            {
                blobs.insert(sha.to_owned(), text);
            }
        }
        Ok(blobs)
    };
    let blobs = if rows.len() < 16 {
        filter(rows)?
    } else {
        let workers = thread::available_parallelism().map_or(1, usize::from);
        let chunk_size = rows.len().div_ceil(workers);
        thread::scope(|scope| {
            let mut tasks = Vec::new();
            let mut rows = rows.into_iter();
            while rows.len() > 0 {
                let chunk = rows.by_ref().take(chunk_size).collect();
                tasks.push(scope.spawn(move || filter(chunk)));
            }
            let mut blobs = BTreeMap::new();
            for task in tasks {
                blobs.extend(
                    task.join()
                        .map_err(|_| StoreError::Backend("grep worker panicked".into()))??,
                );
            }
            Ok::<_, StoreError>(blobs)
        })?
    };
    files.retain(|(_, sha)| blobs.contains_key(sha));
    Ok(GrepCandidates { blobs, files })
}

fn tree_changes(
    connection: &Connection,
    base: Option<&str>,
    head: Option<&str>,
) -> Result<(EntryMap, EntryMap, Vec<String>), StoreError> {
    if base == head {
        return Ok(Default::default());
    }
    let before = match base {
        Some(id) => load_entries(connection, id)?,
        None => BTreeMap::new(),
    };
    let after = match head {
        Some(id) => load_entries(connection, id)?,
        None => BTreeMap::new(),
    };
    let changed = before
        .keys()
        .chain(after.keys())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|path| before.get(*path) != after.get(*path))
        .cloned()
        .collect();
    Ok((before, after, changed))
}

pub fn changed_files(
    connection: &Connection,
    base: Option<&str>,
    head: Option<&str>,
) -> Result<Vec<String>, StoreError> {
    let (_, _, changed) = tree_changes(connection, base, head)?;
    Ok(changed)
}

fn truncate_utf8(diff: &mut String, mut limit: usize) -> bool {
    if diff.len() <= limit {
        return false;
    }
    while !diff.is_char_boundary(limit) {
        limit -= 1;
    }
    diff.truncate(limit);
    diff.shrink_to_fit();
    true
}

/// Compare once, then render changed paths in request order (all in tree order by default).
pub fn diff_batch(
    db: &impl SnapshotSource,
    base: Option<&str>,
    head: Option<&str>,
    paths: &[String],
    max_files: Option<usize>,
    max_bytes: Option<usize>,
    max_file_bytes: Option<usize>,
) -> Result<DiffBatch, StoreError> {
    let (before, after, changed_files) = tree_changes(db.session(), base, head)?;
    let mut requested = Vec::new();
    for path in paths {
        let path = normalise_path(path).map_err(StoreError::InvalidPath)?;
        if changed_files.binary_search(&path).is_ok() {
            requested.push(path);
        }
    }
    let targets = if paths.is_empty() {
        &changed_files
    } else {
        &requested
    };
    let mut entries = Vec::new();
    let mut remaining = max_bytes.unwrap_or(usize::MAX);
    let mut truncated = false;
    for path in targets {
        if max_files == Some(entries.len()) || remaining == 0 {
            truncated = true;
            break;
        }
        let left = before.get(path);
        let right = after.get(path);
        let old_size = left.map_or(0, |entry| entry.size);
        let new_size = right.map_or(0, |entry| entry.size);
        // Avoid the quadratic edit script before loading either large blob.
        let omit = max_file_bytes.is_some_and(|limit| {
            old_size.max(new_size) > (limit as u64).saturating_mul(8).max(524_288)
                && !left.is_some_and(|entry| entry.external)
                && !right.is_some_and(|entry| entry.external)
        });
        let mut diff = if omit {
            format!(
                "--- base/{path}\n+++ head/{path}\n\
                 ... [large file diff omitted ({old_size} -> {new_size} bytes); read file directly if needed]\n"
            )
        } else {
            diff_entry(db.blobs(), path, left, right)?
        };
        let file_truncated =
            omit || max_file_bytes.is_some_and(|limit| truncate_utf8(&mut diff, limit));
        truncated = truncate_utf8(&mut diff, remaining);
        remaining -= diff.len();
        entries.push(DiffEntry {
            path: path.clone(),
            diff,
            truncated: file_truncated,
        });
        if truncated {
            break;
        }
    }
    Ok(DiffBatch {
        changed_files,
        entries,
        truncated,
    })
}

pub fn file_diff(
    db: &impl SnapshotSource,
    base: Option<&str>,
    head: Option<&str>,
    path: &str,
) -> Result<String, StoreError> {
    let connection = db.session();
    let path = normalise_path(path).map_err(StoreError::InvalidPath)?;
    let before = match base {
        Some(id) => load_entries(connection, id)?,
        None => BTreeMap::new(),
    };
    let after = match head {
        Some(id) => load_entries(connection, id)?,
        None => BTreeMap::new(),
    };
    diff_entry(db.blobs(), &path, before.get(&path), after.get(&path))
}

pub fn tree_diff(
    db: &impl SnapshotSource,
    base: Option<&str>,
    head: Option<&str>,
) -> Result<String, StoreError> {
    let (before, after, paths) = tree_changes(db.session(), base, head)?;
    let mut output = String::new();
    for path in paths {
        output.push_str(&diff_entry(
            db.blobs(),
            &path,
            before.get(&path),
            after.get(&path),
        )?);
    }
    Ok(output)
}

// Fork destinations may gain other writers after the initial emptiness check.
#[derive(Default)]
pub(crate) struct ForkWrites(Vec<(PathBuf, fs::Metadata)>);

impl ForkWrites {
    pub(crate) fn create_dir(&mut self, path: &Path) -> Result<(), StoreError> {
        fs::create_dir(path).map_err(io_error)?;
        let metadata = path.symlink_metadata().map_err(io_error)?;
        if !metadata.is_dir() {
            return Err(StoreError::InvalidPath(path.display().to_string()));
        }
        self.0.push((path.to_owned(), metadata));
        Ok(())
    }

    pub(crate) fn rollback(self) -> Result<(), StoreError> {
        use std::io::ErrorKind::{DirectoryNotEmpty, NotFound};
        for (path, original) in self.0.into_iter().rev() {
            if reject_symlink_ancestors(&path).is_err() {
                continue;
            }
            let current = match path.symlink_metadata() {
                Err(e) if e.kind() == NotFound => continue,
                result => result.map_err(io_error)?,
            };
            if !same_fork_output(&current, &original) {
                continue;
            }
            let removed = if original.is_dir() {
                fs::remove_dir(path)
            } else {
                fs::remove_file(path)
            };
            if let Err(e) = removed
                && !matches!(e.kind(), NotFound | DirectoryNotEmpty)
            {
                return Err(io_error(e));
            }
        }
        Ok(())
    }
}

pub(crate) fn dev_ino(meta: &fs::Metadata) -> (u64, u64) {
    (metadata_dev(meta), metadata_ino(meta))
}

fn same_fork_output(current: &fs::Metadata, original: &fs::Metadata) -> bool {
    current.file_type() == original.file_type()
        && metadata_dev(current) == metadata_dev(original)
        && metadata_ino(current) == metadata_ino(original)
        && current.created().ok() == original.created().ok()
        && (original.is_dir()
            || (current.len() == original.len()
                && current.modified().ok() == original.modified().ok()))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MaterializeDurability {
    Durable,
    Scratch,
}

/// Only for disposable, exclusively owned workspaces. Never use for publication.
pub fn materialize_scratch(
    db: &impl SnapshotSource,
    tree_id: &str,
    targets: &[PathBuf],
    strict_external: bool,
) -> Result<Vec<String>, StoreError> {
    if targets.is_empty() {
        return Err(StoreError::InvalidPath("expected scratch targets".into()));
    }
    let mut roots = BTreeSet::new();
    for target in targets {
        reject_symlink_ancestors(target)?;
        let root = std::path::absolute(target).map_err(io_error)?;
        if root.components().any(|c| c == std::path::Component::ParentDir)
            || !roots.insert(root)
        {
            return Err(StoreError::InvalidPath("invalid or duplicate scratch target".into()));
        }
        if target.try_exists().map_err(io_error)?
            && (!target.is_dir() || fs::read_dir(target).map_err(io_error)?.next().is_some())
        {
            return Err(StoreError::InvalidPath("fork workspace must be empty".into()));
        }
    }
    if roots.iter().any(|p| p.ancestors().skip(1).any(|a| roots.contains(a))) {
        return Err(StoreError::InvalidPath("nested scratch targets".into()));
    }
    #[cfg(unix)]
    let mut identities = HashSet::new();
    for root in &roots {
        fs::create_dir_all(root).map_err(io_error)?;
        reject_symlink_ancestors(root)?;
        // Different spellings can name the same directory on a case-insensitive
        // filesystem (or through an existing bind mount).
        #[cfg(unix)]
        {
            let info = root.metadata().map_err(io_error)?;
            if !identities.insert((metadata_dev(&info), metadata_ino(&info))) {
                return Err(StoreError::InvalidPath("aliased scratch targets".into()));
            }
        }
        if fs::read_dir(root).map_err(io_error)?.next().is_some() {
            return Err(StoreError::InvalidPath("fork workspace must be empty".into()));
        }
    }
    let targets: Vec<_> = targets.iter().map(PathBuf::as_path).collect();
    materialize_files(
        db, tree_id, &targets, &[], strict_external, MaterializeDurability::Scratch, None,
    )
}

pub fn prepare_overlay_scratch(
    db: &impl SnapshotSource,
    tree_id: &str,
    lower_tree_id: &str,
    lower_workspace: &Path,
    uppers: &[PathBuf],
    hide_paths: &[String],
    strict_external: bool,
) -> Result<(Vec<String>, Vec<String>, bool), StoreError> {
    if uppers.is_empty() {
        return Err(StoreError::InvalidPath("expected overlay upper targets".into()));
    }
    let lower_root = validate_workspace(lower_workspace)?;
    let mut roots = BTreeSet::new();
    for upper in uppers {
        reject_symlink_ancestors(upper)?;
        let root = std::path::absolute(upper).map_err(io_error)?;
        if root.components().any(|c| c == std::path::Component::ParentDir)
            || root.starts_with(&lower_root)
            || lower_root.starts_with(&root)
            || !roots.insert(root)
        {
            return Err(StoreError::InvalidPath("invalid or overlapping overlay upper target".into()));
        }
        if upper.try_exists().map_err(io_error)?
            && (!upper.is_dir() || fs::read_dir(upper).map_err(io_error)?.next().is_some())
        {
            return Err(StoreError::InvalidPath("overlay upper directory must be empty".into()));
        }
    }
    if roots.iter().any(|p| p.ancestors().skip(1).any(|a| roots.contains(a))) {
        return Err(StoreError::InvalidPath("nested overlay upper targets".into()));
    }
    for root in &roots {
        fs::create_dir_all(root).map_err(io_error)?;
        reject_symlink_ancestors(root)?;
    }

    let connection = db.session();
    let target_entries = db.cached_tree_entries(tree_id)?;
    let lower_entries = if lower_tree_id == tree_id {
        Arc::clone(&target_entries)
    } else {
        Arc::new(load_entries(connection, lower_tree_id)?)
    };

    let has_target_at_or_under = |candidate: &str| -> bool {
        if target_entries.contains_key(candidate) {
            return true;
        }
        let prefix = format!("{candidate}/");
        target_entries
            .range(prefix.clone()..)
            .next()
            .is_some_and(|(k, _)| k.starts_with(&prefix))
    };

    let mut raw_whiteouts = BTreeSet::new();
    for path in lower_entries.keys() {
        if !target_entries.contains_key(path) {
            raw_whiteouts.insert(path.clone());
        }
    }
    for raw in hide_paths {
        let h = normalise_path(raw).map_err(StoreError::InvalidPath)?;
        if lower_root.join(&h).symlink_metadata().is_ok() {
            raw_whiteouts.insert(h);
        }
    }

    let mut whiteouts = BTreeSet::new();
    for candidate in raw_whiteouts {
        if has_target_at_or_under(&candidate)
            || prefixes(&candidate).any(|anc| target_entries.contains_key(anc) || whiteouts.contains(anc))
        {
            continue;
        }
        whiteouts.insert(candidate);
    }

    let cache = if target_entries.values().any(|e| e.external) {
        Some(read_cache(connection, &lower_root)?)
    } else {
        None
    };

    let mut delta_paths = Vec::new();
    let mut intact = Vec::with_capacity(target_entries.len());
    for (p, e) in target_entries.iter() {
        let same_in_lower = lower_entries.get(p) == Some(e) && (!e.external || {
            let disk = lower_root.join(p);
            matches!(
                (fs::symlink_metadata(&disk), cache.as_ref().and_then(|c| c.get(p))),
                (Ok(meta), Some(cached))
                    if meta.is_file()
                        && cached.sha256 == e.sha256
                        && metadata_dev(&meta) == cached.dev
                        && metadata_ino(&meta) == cached.ino
                        && meta.len() == e.size
                        && metadata_mode(&meta) == cached.mode
                        && metadata_mode(&meta) == e.mode
                        && metadata_mtime(&meta) == cached.mtime_ns
                        && metadata_ctime(&meta) == cached.ctime_ns
            )
        });
        if same_in_lower {
            intact.push(p.clone());
        } else {
            delta_paths.push(p.clone());
        }
    }
    if !delta_paths.is_empty() {
        let upper_refs: Vec<_> = uppers.iter().map(PathBuf::as_path).collect();
        let materialized = materialize_files(
            db,
            tree_id,
            &upper_refs,
            &delta_paths,
            strict_external,
            MaterializeDurability::Scratch,
            None,
        )?;
        intact.extend(materialized);
        intact.sort_unstable();
    }

    let complete = intact.len() == target_entries.len();
    Ok((
        intact,
        whiteouts.into_iter().collect(),
        complete,
    ))
}

pub fn materialize(
    db: &impl SnapshotSource,
    tree_id: &str,
    target: &Path,
    paths: &[String],
) -> Result<Vec<String>, StoreError> {
    materialize_into(db, tree_id, target, paths, false, None)
}

pub fn materialize_strict(
    db: &impl SnapshotSource,
    tree_id: &str,
    target: &Path,
    paths: &[String],
) -> Result<Vec<String>, StoreError> {
    materialize_into(db, tree_id, target, paths, true, None)
}

pub(crate) fn materialize_into(
    db: &impl SnapshotSource,
    tree_id: &str,
    target: &Path,
    paths: &[String],
    strict_external: bool,
    fork: Option<&mut ForkWrites>,
) -> Result<Vec<String>, StoreError> {
    reject_symlink_ancestors(target)?;
    if target.exists() && !target.is_dir() {
        return Err(StoreError::InvalidPath(
            "materialize target must be a directory".to_owned(),
        ));
    }
    fs::create_dir_all(target).map_err(io_error)?;
    materialize_files(
        db, tree_id, &[target], paths, strict_external, MaterializeDurability::Durable, fork,
    )
}

fn materialize_files(
    db: &impl SnapshotSource,
    tree_id: &str,
    targets: &[&Path],
    paths: &[String],
    strict_external: bool,
    durability: MaterializeDurability,
    mut fork: Option<&mut ForkWrites>,
) -> Result<Vec<String>, StoreError> {
    let connection = db.session();
    let selected = if paths.is_empty() {
        None
    } else {
        Some(
            paths
                .iter()
                .map(|path| normalise_path(path).map_err(StoreError::InvalidPath))
                .collect::<Result<Vec<_>, _>>()?,
        )
    };
    let mut all: Vec<_> = load_entries(connection, tree_id)?.into_values().collect();
    // Keep at most one decoded blob resident, even for non-adjacent duplicates.
    // Durable callers retain the original installation order.
    if durability == MaterializeDurability::Scratch {
        all.sort_unstable_by(|a, b| a.sha256.cmp(&b.sha256));
    }
    let mut written = Vec::new();
    let mut previous = None;
    let mut bytes = Vec::new();
    let mut first: Option<File> = None;
    'entries: for entry in &all {
        let path = &entry.path;
        if selected.as_ref().is_some_and(|items| {
            !items
                .iter()
                .any(|item| path == item || path.starts_with(&format!("{item}/")))
        }) {
            continue;
        }
        if previous != Some((&entry.sha256, entry.external)) {
            first = None;
            if !entry.external {
                bytes = load_blob(db.blobs(), &entry.sha256)?;
                #[cfg(test)]
                materialize_tests::DECODES.set(materialize_tests::DECODES.get() + 1);
            }
            previous = Some((&entry.sha256, entry.external));
        }
        for target in targets {
            let destination = safe_destination(target, path, fork.as_deref_mut())?;
            let temporary = tempfile_path(&destination);
            let (mut file, cloned) = create_output(&temporary, first.as_ref())?;
            let write_result = (|| {
                if !cloned {
                    if !entry.external {
                        file.write_all(&bytes).map_err(io_error)?;
                    } else if let Some(source) = &mut first {
                        source.rewind().map_err(io_error)?;
                        std::io::copy(source, &mut file).map_err(io_error)?;
                    } else if !copy_external(connection, entry, &mut file)? {
                        if strict_external {
                            return Err(StoreError::Backend(format!("cannot materialize external file: {path}")));
                        }
                        return Ok(false);
                    }
                }
                set_mode(&temporary, entry.mode)?;
                if durability == MaterializeDurability::Durable {
                    file.sync_all().map_err(io_error)?;
                    #[cfg(test)]
                    materialize_tests::SYNCS.set(materialize_tests::SYNCS.get() + 1);
                }
                if let Some(fork) = fork.as_deref_mut() {
                    let metadata = file.metadata().map_err(io_error)?;
                    // Install without replacing a concurrent writer's file.
                    fs::hard_link(&temporary, &destination).map_err(io_error)?;
                    fork.0.push((destination, metadata));
                    fs::remove_file(&temporary).map_err(io_error)?;
                } else {
                    if durability == MaterializeDurability::Scratch && first.is_none() {
                        first = Some(file);
                    } else {
                        drop(file);
                    }
                    fs::rename(&temporary, &destination).map_err(io_error)?;
                }
                Ok(true)
            })();
            match write_result {
                Ok(true) => (),
                Ok(false) => {
                    fs::remove_file(&temporary).map_err(io_error)?;
                    continue 'entries;
                }
                Err(error) => {
                    let _ = fs::remove_file(&temporary);
                    return Err(error);
                }
            }
        }
        written.push(path.clone());
    }
    if durability == MaterializeDurability::Scratch {
        written.sort_unstable();
    }
    Ok(written)
}

// A clone always creates a distinct inode. Unsupported filesystems and cross-device
// copies are ordinary fallbacks, never reasons to hard-link the source.
fn create_output(path: &Path, source: Option<&File>) -> Result<(File, bool), StoreError> {
    #[cfg(target_os = "macos")]
    if let Some(source) = source {
        use std::ffi::{CString, c_char};
        use std::os::fd::AsRawFd;
        unsafe extern "C" {
            fn fclonefileat(src: i32, dir: i32, dst: *const c_char, flags: u32) -> i32;
        }
        let dst = CString::new(path.as_os_str().as_encoded_bytes())
            .map_err(|_| StoreError::InvalidPath(path.display().to_string()))?;
        // Darwin AT_FDCWD. fclonefileat requires a non-existent destination.
        if unsafe { fclonefileat(source.as_raw_fd(), -2, dst.as_ptr(), 0) } == 0 {
            if let Ok(file) = File::open(path) {
                return Ok((file, true));
            }
            fs::remove_file(path).map_err(io_error)?;
        }
    }
    let file = File::create_new(path).map_err(io_error)?;
    #[cfg(target_os = "linux")]
    if let Some(source) = source {
        use std::ffi::c_ulong;
        use std::os::fd::AsRawFd;
        unsafe extern "C" {
            fn ioctl(fd: i32, request: c_ulong, ...) -> i32;
        }
        const FICLONE: c_ulong = 0x4004_9409; // _IOW(0x94, 9, int)
        // Both descriptors remain open throughout the synchronous ioctl.
        if unsafe { ioctl(file.as_raw_fd(), FICLONE, source.as_raw_fd()) } == 0 {
            return Ok((file, true));
        }
    }
    Ok((file, false))
}

/// Best-effort dependency seed. A failed or over-budget seed is never used.
pub fn clone_tree_cow(source: &Path, target: &Path) -> Result<(), StoreError> {
    let root = validate_workspace(source)?;
    reject_symlink_ancestors(target)?;
    let parent = target.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
    let parent = validate_workspace(parent)?;
    if parent.starts_with(&root) {
        return Err(StoreError::InvalidPath("nested dependency clone".into()));
    }
    fs::create_dir(target).map_err(io_error)?;
    let result = clone_dependencies(&root, target);
    if result.is_err() {
        fs::remove_dir_all(target).map_err(io_error)?;
    }
    result
}

fn clone_dependencies(root: &Path, target: &Path) -> Result<(), StoreError> {
    let mut files = positive_env_limit("STEWARD_MAX_DEP_FILES", 50_000);
    let mut bytes = positive_env_limit("STEWARD_MAX_DEP_COPY_BYTES", 256 * 1024 * 1024);
    let over_budget = || StoreError::Backend("dependency clone budget exceeded".into());
    let mut pending = vec![root.to_owned()];
    while let Some(dir) = pending.pop() {
        let relative = dir.strip_prefix(root).unwrap();
        for item in fs::read_dir(&dir).map_err(io_error)? {
            files = files.checked_sub(1).ok_or_else(over_budget)?;
            let item = item.map_err(io_error)?;
            let mut src = item.path();
            let dst = target.join(relative).join(item.file_name());
            let kind = item.file_type().map_err(io_error)?;
            if kind.is_dir() {
                fs::create_dir(&dst).map_err(io_error)?;
                pending.push(src);
                continue;
            }
            if kind.is_symlink() {
                let Ok(resolved) = src.canonicalize() else { continue };
                if let Ok(local) = resolved.strip_prefix(root) {
                    // Rebase even absolute links. Never reproduce a link out to live files.
                    #[cfg(unix)]
                    {
                        let mut link = PathBuf::from(".");
                        for _ in relative.components() {
                            link.push("..");
                        }
                        std::os::unix::fs::symlink(link.join(local), &dst).map_err(io_error)?;
                    }
                    continue;
                }
                // venv interpreters commonly point outside the environment. Copy the
                // executable itself, not a writable alias or an arbitrary linked tree.
                if relative != Path::new("bin") || !item.file_name().to_string_lossy().starts_with("python")
                    || !resolved.file_name().is_some_and(|s| s.to_string_lossy().starts_with("python"))
                    || !resolved.is_file()
                {
                    continue;
                }
                src = resolved;
            } else if !kind.is_file() {
                continue;
            }
            let input = File::open(src).map_err(io_error)?;
            let meta = input.metadata().map_err(io_error)?;
            let (mut output, cloned) = create_output(&dst, Some(&input))?;
            if !cloned {
                bytes = bytes.checked_sub(meta.len()).ok_or_else(over_budget)?;
                let n = std::io::copy(&mut input.take(meta.len()), &mut output).map_err(io_error)?;
                if n != meta.len() {
                    return Err(StoreError::Backend("dependency changed while cloning".into()));
                }
            }
            set_mode(&dst, metadata_mode(&meta) & 0o777)?;
        }
    }
    Ok(())
}

fn copy_external(
    connection: &Connection,
    entry: &TreeEntry,
    output: &mut File,
) -> Result<bool, StoreError> {
    let mut query = connection
        .prepare("SELECT workspace, path FROM workspace_stat_cache WHERE sha256 = ?1")
        .map_err(sql_error)?;
    let sources = query
        .query_map([&entry.sha256], |row| {
            Ok(Path::new(&row.get::<_, String>(0)?).join(row.get::<_, String>(1)?))
        })
        .map_err(sql_error)?;
    let mut buffer = [0; 64 * 1024];
    for path in sources {
        let path = path.map_err(sql_error)?;
        if reject_symlink_ancestors(&path).is_err()
            || !path
                .metadata()
                .is_ok_and(|m| m.is_file() && m.len() == entry.size)
        {
            continue;
        }
        let Ok(mut source) = File::open(path) else {
            continue;
        };
        let mut hash = Sha256::new();
        let mut size = 0;
        output.set_len(0).map_err(io_error)?;
        output.rewind().map_err(io_error)?;
        while let Ok(count) = source.read(&mut buffer) {
            if count == 0 {
                if size == entry.size && hash.finalize_hex() == entry.sha256 {
                    return Ok(true);
                }
                break;
            }
            size += count as u64;
            if size > entry.size {
                break;
            }
            hash.update(&buffer[..count]);
            output.write_all(&buffer[..count]).map_err(io_error)?;
        }
    }
    Ok(false)
}

pub fn tree_stats(db: &impl SnapshotSource) -> Result<TreeStats, StoreError> {
    let connection = db.session();
    let mut stats = TreeStats::default();
    let row = connection.query_row("SELECT COUNT(*), COALESCE(SUM(length(CAST(entries AS BLOB))),0), COALESCE(SUM(json_type(entries)='array'),0) FROM artifact_trees", [], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?))).map_err(sql_error)?;
    stats.trees = row.0 as u64;
    stats.tree_json_bytes = row.1 as u64;
    stats.keyframes = row.2 as u64;
    stats.deltas = stats.trees.saturating_sub(stats.keyframes);
    stats.keyframe_bytes = connection.query_row("SELECT COALESCE(SUM(length(CAST(entries AS BLOB))),0) FROM artifact_trees WHERE json_type(entries)='array'", [], |row| row.get::<_, i64>(0)).map_err(sql_error)? as u64;
    stats.delta_bytes = connection.query_row("SELECT COALESCE(SUM(length(CAST(entries AS BLOB))),0) FROM artifact_trees WHERE json_type(entries)='object'", [], |row| row.get::<_, i64>(0)).map_err(sql_error)? as u64;
    let mut sizes = db.blobs()
        .prepare("SELECT size,length(content) FROM artifact_blobs WHERE sha256=?")
        .map_err(sql_error)?;
    for hash in blobs::referenced(connection).map_err(sql_error)? {
        let (size, stored): (u64, u64) = sizes
            .query_row([hash], |r| Ok((r.get(0)?, r.get(1)?)))
            .map_err(sql_error)?;
        stats.blobs += 1;
        stats.blob_bytes += size;
        stats.stored_bytes += stored;
    }
    let cache = connection
        .query_row(
            "SELECT COUNT(*),COUNT(DISTINCT workspace) FROM workspace_stat_cache",
            [],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )
        .map_err(sql_error)?;
    stats.cached_paths = cache.0 as u64;
    stats.cached_workspaces = cache.1 as u64;
    Ok(stats)
}

pub(crate) fn load_entries_map(
    connection: &Connection,
    tree_id: &str,
) -> Result<BTreeMap<String, TreeEntry>, StoreError> {
    load_entries(connection, tree_id)
}

pub(crate) fn tracked_from_entries(entries: &BTreeMap<String, TreeEntry>) -> HashSet<String> {
    entries
        .keys()
        .filter(|p| can_keep_tracked(p))
        .cloned()
        .collect()
}

fn load_entries(
    connection: &Connection,
    tree_id: &str,
) -> Result<BTreeMap<String, TreeEntry>, StoreError> {
    let mut layers = Vec::new();
    let mut current = Some(tree_id.to_owned());
    while let Some(id) = current {
        if layers.len() >= CHECKPOINT_INTERVAL as usize {
            return Err(StoreError::Backend("tree exceeds delta depth limit".into()));
        }
        let (parent, json): (Option<String>, String) = connection
            .query_row(
                "SELECT json_extract(entries,'$.base'),entries FROM artifact_trees WHERE tree_id=?1",
                [&id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(sql_error)?
            .ok_or_else(|| StoreError::Backend(format!("unknown artifact tree: {id}")))?;
        layers.push((parent.is_some(), json));
        current = parent;
    }
    let mut result = BTreeMap::new();
    let mut deletes = connection
        .prepare("SELECT value FROM json_each(?1,'$.deletes')")
        .map_err(sql_error)?;
    let mut upserts = connection.prepare("SELECT value->>'$.path',value->>'$.sha256',value->>'$.size',value->>'$.mode',coalesce(value->>'$.external',0) FROM json_each(?1,?2)").map_err(sql_error)?;
    for (delta, json) in layers.into_iter().rev() {
        if delta {
            for path in deletes
                .query_map([&json], |row| row.get::<_, String>(0))
                .map_err(sql_error)?
            {
                result.remove(&path.map_err(sql_error)?);
            }
        }
        let selector = if delta { "$.upserts" } else { "$" };
        for entry in upserts
            .query_map(params![json, selector], |row| {
                Ok(TreeEntry {
                    path: row.get(0)?,
                    sha256: row.get(1)?,
                    size: row.get(2)?,
                    mode: row.get(3)?,
                    external: row.get(4)?,
                })
            })
            .map_err(sql_error)?
        {
            let entry = entry.map_err(sql_error)?;
            result.insert(entry.path.clone(), entry);
        }
    }
    Ok(result)
}

fn tree_depth(connection: &Connection, tree_id: &str) -> Result<u32, StoreError> {
    connection
        .query_row(
            "SELECT coalesce(json_extract(entries,'$.depth'),0) FROM artifact_trees WHERE tree_id=?1",
            [tree_id],
            |row| row.get::<_, i64>(0),
        )
        .map(|value| value as u32)
        .optional()
        .map_err(sql_error)?
        .ok_or_else(|| StoreError::Backend(format!("unknown artifact tree: {tree_id}")))
}
fn tree_exists(transaction: &Transaction<'_>, tree_id: &str) -> Result<bool, StoreError> {
    transaction
        .query_row(
            "SELECT 1 FROM artifact_trees WHERE tree_id=?1",
            [tree_id],
            |_| Ok(()),
        )
        .optional()
        .map(|value| value.is_some())
        .map_err(sql_error)
}

fn encode_keyframe(entries: &[TreeEntry]) -> String {
    let mut json = String::from("[");
    for (index, entry) in entries.iter().enumerate() {
        if index > 0 {
            json.push(',');
        }
        json.push('{');
        if entry.external {
            json.push_str("\"external\":true,");
        }
        json.push_str(&format!(
            "\"mode\":{},\"path\":\"{}\",\"sha256\":\"{}\",\"size\":{}",
            entry.mode,
            json_escape(&entry.path),
            entry.sha256,
            entry.size
        ));
        json.push('}');
    }
    json.push(']');
    json
}
fn json_escape(value: &str) -> String {
    let mut output = String::new();
    for ch in value.chars() {
        match ch {
            '"' => output.push_str("\\\""),
            '\\' => output.push_str("\\\\"),
            '\n' => output.push_str("\\n"),
            '\r' => output.push_str("\\r"),
            '\t' => output.push_str("\\t"),
            '\x08' => output.push_str("\\b"),
            '\x0c' => output.push_str("\\f"),
            c if c < ' ' => output.push_str(&format!("\\u{:04x}", c as u32)),
            c => output.push(c),
        }
    }
    output
}
fn diff_entry(
    connection: &Connection,
    path: &str,
    before: Option<&TreeEntry>,
    after: Option<&TreeEntry>,
) -> Result<String, StoreError> {
    if before.is_some_and(|left| {
        after.is_some_and(|right| left.sha256 == right.sha256 && left.mode == right.mode)
    }) {
        return Ok(String::new());
    }
    if before.is_some_and(|left| {
        after.is_some_and(|right| left.sha256 == right.sha256 && left.mode != right.mode)
    }) {
        return Ok(format!(
            "--- base/{path}\n+++ head/{path}\n@@ mode @@\n-{:04o}\n+{:04o}\n",
            before.unwrap().mode,
            after.unwrap().mode
        ));
    }
    let left = match before {
        Some(entry) if entry.external => {
            return Ok(format!(
                "External file base/{path} changed (content not stored, sha256 {})\n",
                entry.sha256
            ));
        }
        Some(entry) => Some(load_blob(connection, &entry.sha256)?),
        None => None,
    };
    let right = match after {
        Some(entry) if entry.external => {
            return Ok(format!(
                "External file head/{path} changed (content not stored, sha256 {})\n",
                entry.sha256
            ));
        }
        Some(entry) => Some(load_blob(connection, &entry.sha256)?),
        None => None,
    };
    Ok(unified_diff(path, left.as_deref(), right.as_deref()))
}

fn read_cache(
    connection: &Connection,
    root: &Path,
) -> Result<HashMap<String, CachedStat>, StoreError> {
    let mut statement = connection.prepare("SELECT path,dev,ino,size,mode,mtime_ns,ctime_ns,sha256,captured_ns FROM workspace_stat_cache WHERE workspace=?1").map_err(sql_error)?;
    let rows = statement
        .query_map([root.to_string_lossy().to_string()], |row| {
            Ok((
                row.get::<_, String>(0)?,
                CachedStat {
                    dev: row.get(1)?,
                    ino: row.get(2)?,
                    size: row.get(3)?,
                    mode: row.get(4)?,
                    mtime_ns: row.get(5)?,
                    ctime_ns: row.get(6)?,
                    sha256: row.get(7)?,
                    captured_ns: row.get(8)?,
                },
            ))
        })
        .map_err(sql_error)?;
    rows.collect::<Result<HashMap<_, _>, _>>()
        .map_err(sql_error)
}
struct CachedStat {
    dev: u64,
    ino: u64,
    size: u64,
    mode: u32,
    mtime_ns: u64,
    ctime_ns: u64,
    sha256: String,
    captured_ns: u64,
}
fn file_matches_cached(file: &FileMeta, cached: &CachedStat) -> bool {
    file.dev == cached.dev
        && file.ino == cached.ino
        && file.size == cached.size
        && file.mode == cached.mode
        && file.mtime_ns == cached.mtime_ns
        && file.ctime_ns == cached.ctime_ns
}

struct Scan {
    files: Vec<FileMeta>,
    patterns: Vec<String>,
    budget: WorkspaceScanBudget,
}

impl Scan {
    fn new() -> Self {
        Self {
            files: Vec::new(),
            patterns: Vec::new(),
            budget: WorkspaceScanBudget::new(),
        }
    }

    fn load_rules(&mut self, rules: &mut Vec<IgnoreRule>, dir: &Path, scope: &str) {
        let local = directory_patterns(dir, scope);
        rules.extend(parse_rules(&local));
        self.patterns.extend(local);
    }
}

struct WorkspaceScanBudget {
    max_files: u64,
    max_inline_bytes: u64,
    files: u64,
    inline_bytes: u64,
    total_bytes: u64,
}

impl WorkspaceScanBudget {
    fn new() -> Self {
        Self {
            max_files: positive_env_limit("STEWARD_MAX_WORKSPACE_FILES", MAX_WORKSPACE_FILES),
            max_inline_bytes: positive_env_limit(
                "STEWARD_MAX_WORKSPACE_INLINE_BYTES",
                MAX_WORKSPACE_INLINE_BYTES,
            ),
            files: 0,
            inline_bytes: 0,
            total_bytes: 0,
        }
    }

    fn include(&mut self, directory: &Path, relative: &str, size: u64) -> Result<(), StoreError> {
        let files = self.files.saturating_add(1);
        let total_bytes = self.total_bytes.saturating_add(size);
        let inline_bytes = if size <= MAX_BLOB_BYTES {
            self.inline_bytes.saturating_add(size)
        } else {
            self.inline_bytes
        };
        if files > self.max_files
            || inline_bytes > self.max_inline_bytes
            || total_bytes > MAX_WORKSPACE_TOTAL_BYTES
        {
            return Err(StoreError::InvalidPath(format!(
                "workspace snapshot budget exceeded: directory {} while scanning {} ({} non-ignored files, {} inline bytes, {} total bytes); select a specific sub-workspace/worktree or configure STEWARD_MAX_WORKSPACE_FILES (and STEWARD_MAX_WORKSPACE_INLINE_BYTES for inline bytes) for an explicit large-monorepo opt-in",
                directory.display(), relative, files, inline_bytes, total_bytes,
            )));
        }
        self.files = files;
        self.inline_bytes = inline_bytes;
        self.total_bytes = total_bytes;
        Ok(())
    }
}

fn positive_env_limit(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

fn scan(
    root: &Path,
    excluded: &HashSet<PathBuf>,
    tracked: &HashSet<String>,
) -> Result<Scan, StoreError> {
    let mut result = Scan::new();
    if root.ancestors().any(|p| excluded.contains(p)) {
        return Err(StoreError::InvalidPath(format!("protected workspace: {}", root.display())));
    }
    let mut rules = Vec::new();
    result.load_rules(&mut rules, root, "");
    scan_dir(root, root, &mut rules, excluded, tracked, &mut result)?;
    result
        .files
        .sort_by(|left, right| left.path.cmp(&right.path));
    Ok(result)
}

fn scan_dir(
    root: &Path,
    current: &Path,
    rules: &mut Vec<IgnoreRule>,
    excluded: &HashSet<PathBuf>,
    tracked: &HashSet<String>,
    result: &mut Scan,
) -> Result<(), StoreError> {
    for child in fs::read_dir(current).map_err(scan_error)? {
        let child = child.map_err(scan_error)?;
        let path = child.path();
        if excluded.contains(&path) {
            continue;
        }
        let metadata = fs::symlink_metadata(&path).map_err(scan_error)?;
        if metadata.file_type().is_symlink() {
            continue;
        }
        let relative = path
            .strip_prefix(root)
            .map_err(|e| StoreError::InvalidPath(e.to_string()))?;
        let Some(relative) = relative.to_str() else {
            continue;
        };
        let relative = relative.replace(std::path::MAIN_SEPARATOR, "/");
        if metadata.is_dir() {
            let ignored = is_ignored(&relative, rules, true);
            if !ignored
                || may_reinclude(&relative, rules)
                || tracked
                    .iter()
                    .any(|item| item.starts_with(&format!("{relative}/")))
            {
                let inherited = rules.len();
                if !ignored {
                    result.load_rules(rules, &path, &relative);
                }
                scan_dir(root, &path, rules, excluded, tracked, result)?;
                rules.truncate(inherited);
            }
        } else if metadata.is_file()
            && (!is_ignored(&relative, rules, false) || tracked.contains(&relative))
        {
            if normalise_path(&relative).as_deref() != Ok(relative.as_str()) {
                if tracked.contains(&relative) {
                    return Err(StoreError::InvalidPath(relative));
                }
                continue;
            }
            result.budget.include(current, &relative, metadata.len())?;
            result.files.push(file_meta(&path, relative, &metadata)?);
        }
    }
    Ok(())
}
fn file_meta(
    path: &Path,
    relative: String,
    metadata: &fs::Metadata,
) -> Result<FileMeta, StoreError> {
    Ok(FileMeta {
        path: relative,
        absolute: path.to_owned(),
        dev: metadata_dev(metadata),
        ino: metadata_ino(metadata),
        size: metadata.len(),
        mode: metadata_mode(metadata),
        mtime_ns: metadata_mtime(metadata),
        ctime_ns: metadata_ctime(metadata),
    })
}
fn read_stable(path: &Path, expected: &FileMeta) -> Result<(String, Option<Vec<u8>>), StoreError> {
    let mut file = File::open(path).map_err(scan_error)?;
    let before = file.metadata().map_err(io_error)?;
    if !same_metadata(&before, expected) {
        return Err(StoreError::Backend(format!(
            "{CAPTURE_CHANGED}: {}",
            path.display()
        )));
    }
    let mut hasher = Sha256::new();
    let mut payload = if expected.size <= MAX_BLOB_BYTES {
        Some(Vec::with_capacity(expected.size as usize))
    } else {
        None
    };
    let mut buffer = [0u8; 64 * 1024];
    let mut total_read = 0u64;
    loop {
        let count = file.read(&mut buffer).map_err(io_error)?;
        if count == 0 {
            break;
        }
        total_read = total_read.saturating_add(count as u64);
        if total_read > expected.size {
            return Err(StoreError::Backend(format!(
                "{CAPTURE_CHANGED}: {}",
                path.display()
            )));
        }
        hasher.update(&buffer[..count]);
        if let Some(data) = payload.as_mut() {
            data.extend_from_slice(&buffer[..count]);
        }
    }
    let after = fs::symlink_metadata(path).map_err(scan_error)?;
    if !same_metadata(&file.metadata().map_err(io_error)?, expected)
        || !same_metadata(&after, expected)
    {
        return Err(StoreError::Backend(format!(
            "{CAPTURE_CHANGED}: {}",
            path.display()
        )));
    }
    Ok((hasher.finalize_hex(), payload))
}
fn same_metadata(metadata: &fs::Metadata, expected: &FileMeta) -> bool {
    metadata_dev(metadata) == expected.dev
        && metadata_ino(metadata) == expected.ino
        && metadata.len() == expected.size
        && metadata_mode(metadata) == expected.mode
        && metadata_mtime(metadata) == expected.mtime_ns
        && metadata_ctime(metadata) == expected.ctime_ns
}
pub fn workspace_files(
    connection: &Connection,
    workspace: &Path,
    protected: &[PathBuf],
) -> Result<Vec<String>, StoreError> {
    let root = validate_workspace(workspace)?;
    let excluded = excluded_paths(connection, &root, protected)?;
    let files = scan(&root, &excluded, &HashSet::new())?.files;
    Ok(files.into_iter().map(|f| f.path).collect())
}

pub fn ignore_patterns(workspace: &Path) -> Result<Vec<String>, StoreError> {
    let root = validate_workspace(workspace)?;
    Ok(scan(&root, &HashSet::new(), &HashSet::new())?.patterns)
}

fn excluded_paths(
    connection: &Connection,
    root: &Path,
    protected: &[PathBuf],
) -> Result<HashSet<PathBuf>, StoreError> {
    let mut result: HashSet<_> = database_files(connection)?.into_iter().collect();
    for item in protected {
        result.insert(
            if item.is_absolute() {
                item.clone()
            } else {
                root.join(item)
            }
            .canonicalize()
            .unwrap_or_else(|_| root.join(item)),
        );
    }
    Ok(result)
}

pub fn database_files(connection: &Connection) -> Result<Vec<PathBuf>, StoreError> {
    let mut result = BTreeSet::new();
    for row in connection
        .prepare("PRAGMA database_list")
        .map_err(sql_error)?
        .query_map([], |row| row.get::<_, String>(2))
        .map_err(sql_error)?
    {
        let file = row.map_err(sql_error)?;
        if file.is_empty() {
            continue;
        }
        let path = PathBuf::from(file.clone())
            .canonicalize()
            .unwrap_or_else(|_| PathBuf::from(file));
        result.insert(path.clone());
        result.insert(PathBuf::from(format!("{}-wal", path.display())));
        result.insert(PathBuf::from(format!("{}-shm", path.display())));
        result.insert(PathBuf::from(format!("{}-journal", path.display())));
    }
    Ok(result.into_iter().collect())
}
pub(crate) fn pool_paths(pool: &Connection) -> Result<Vec<PathBuf>, StoreError> {
    let mut paths = database_files(pool)?;
    if let Some(dir) = pool.path().and_then(|p| Path::new(p).parent())
        && dir.ends_with("blobs") && let Some(state) = dir.parent() {
        paths.extend([dir.to_owned(), state.join("storage.lock"), state.join("spill")]);
    }
    Ok(paths)
}

fn safe_destination(
    root: &Path,
    relative: &str,
    mut fork: Option<&mut ForkWrites>,
) -> Result<PathBuf, StoreError> {
    let relative = normalise_path(relative).map_err(StoreError::InvalidPath)?;
    // POSIX colons are data, not Windows drive-relative paths or NTFS streams.
    if cfg!(windows) && relative.contains(':') {
        return Err(StoreError::InvalidPath(relative));
    }
    let path = root.join(
        relative
            .split('/')
            .collect::<Vec<_>>()
            .join(std::path::MAIN_SEPARATOR_STR),
    );
    let mut current = root.to_owned();
    for component in Path::new(&relative)
        .parent()
        .into_iter()
        .flat_map(|path| path.components())
    {
        current.push(component.as_os_str());
        if current.is_symlink() {
            return Err(StoreError::InvalidPath(format!(
                "refusing to traverse symlink: {relative}"
            )));
        }
        if let Some(fork) = fork.as_deref_mut()
            && !current.is_dir()
        {
            fork.create_dir(&current)?;
        }
    }
    if path.is_symlink() {
        return Err(StoreError::InvalidPath(format!(
            "refusing to materialize over symlink: {relative}"
        )));
    }
    if fork.is_none()
        && let Some(parent) = path.parent()
    {
        fs::create_dir_all(parent).map_err(io_error)?;
    }
    Ok(path)
}
fn tempfile_path(destination: &Path) -> PathBuf {
    destination.with_file_name(format!(".steward-{}", steward_kernel::new_id("tmp")))
}
fn set_mode(path: &Path, mode: u32) -> Result<(), StoreError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).map_err(io_error)?;
    }
    #[cfg(not(unix))]
    {
        let _ = (path, mode);
    }
    Ok(())
}
pub(crate) fn io_error(error: std::io::Error) -> StoreError {
    StoreError::Backend(error.to_string())
}
fn scan_error(error: std::io::Error) -> StoreError {
    if error.kind() == std::io::ErrorKind::NotFound {
        StoreError::Backend(CAPTURE_CHANGED.into())
    } else {
        io_error(error)
    }
}
pub(crate) fn sql_error(error: rusqlite::Error) -> StoreError {
    StoreError::Backend(error.to_string())
}
fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

#[cfg(unix)]
fn metadata_dev(metadata: &fs::Metadata) -> u64 {
    use std::os::unix::fs::MetadataExt;
    metadata.dev()
}
#[cfg(not(unix))]
fn metadata_dev(_: &fs::Metadata) -> u64 {
    0
}
#[cfg(unix)]
fn metadata_ino(metadata: &fs::Metadata) -> u64 {
    use std::os::unix::fs::MetadataExt;
    metadata.ino()
}
#[cfg(not(unix))]
fn metadata_ino(_: &fs::Metadata) -> u64 {
    0
}
#[cfg(unix)]
fn metadata_mode(metadata: &fs::Metadata) -> u32 {
    use std::os::unix::fs::MetadataExt;
    metadata.mode() & 0o7777
}
#[cfg(not(unix))]
fn metadata_mode(metadata: &fs::Metadata) -> u32 {
    if metadata.permissions().readonly() {
        0o444
    } else {
        0o666
    }
}
#[cfg(unix)]
fn metadata_mtime(metadata: &fs::Metadata) -> u64 {
    use std::os::unix::fs::MetadataExt;
    metadata.mtime_nsec().max(0) as u64 + metadata.mtime().max(0) as u64 * 1_000_000_000
}
#[cfg(not(unix))]
fn metadata_mtime(_: &fs::Metadata) -> u64 {
    0
}
#[cfg(unix)]
fn metadata_ctime(metadata: &fs::Metadata) -> u64 {
    use std::os::unix::fs::MetadataExt;
    metadata.ctime_nsec().max(0) as u64 + metadata.ctime().max(0) as u64 * 1_000_000_000
}
#[cfg(not(unix))]
fn metadata_ctime(_: &fs::Metadata) -> u64 {
    0
}

#[cfg(test)]
mod materialize_tests {
    use super::*;
    use crate::{SqliteStore, test_support::Temp};
    use std::cell::Cell;

    thread_local! {
        pub(super) static DECODES: Cell<usize> = const { Cell::new(0) };
        pub(super) static SYNCS: Cell<usize> = const { Cell::new(0) };
    }

    #[test]
    fn scratch_decodes_once_per_blob_and_only_durable_outputs_sync() {
        let temp = Temp::new();
        let root = temp.0.canonicalize().unwrap();
        let mut store = SqliteStore::in_memory().unwrap();
        for (name, byte) in [("a", 1), ("b", 2), ("c", 1)] {
            fs::write(root.join(name), vec![byte; 8192]).unwrap();
        }
        let tree = store.capture(&root, None, &[]).unwrap();
        let targets = ["c0", "c1", "c2"].map(|dir| root.join(dir));
        materialize_scratch(&store, &tree, &targets, true).unwrap();
        assert_eq!((DECODES.get(), SYNCS.get()), (2, 0));
        materialize(&store, &tree, &root.join("public"), &[]).unwrap();
        materialize_strict(&store, &tree, &root.join("strict"), &[]).unwrap();
        assert_eq!(SYNCS.get(), 6);
    }
}
