mod blobs;
mod journal;
pub mod maintenance;
mod snapshot;

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use steward_kernel::{
    Anchor, Branch, BranchId, BranchState, Claim, ClaimId, Event, EventKind, EventStore, Fold,
    FoldId, ForkOptions, InboxId, InboxMessage, Node, NodeId, Receipt, ReceiptId, StoreError,
    WorkspaceRef,
};

pub use snapshot::{
    CHECKPOINT_INTERVAL, COMPRESS_THRESHOLD, ConflictKind, DiffBatch, DiffEntry, Excerpt,
    GrepCandidates, MAX_BLOB_BYTES, MergeConflict, MergeResult, OverlaySpec, TreeEntry, TreeStats,
    capture, changed_files, clone_tree_cow, database_files, diff_batch, entries, file_diff,
    grep_candidates, ignore_patterns, list_files, materialize, materialize_scratch,
    materialize_strict, merge_trees, prepare_overlay_scratch, read_bytes, read_text, tree_diff,
    tree_stats, workspace_files,
};

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS store_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS nodes (id TEXT PRIMARY KEY, parent TEXT REFERENCES nodes(id), workspace_id TEXT, supersedes TEXT, created_ms INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS events (node_id TEXT NOT NULL REFERENCES nodes(id) ON DELETE CASCADE, sequence INTEGER NOT NULL, kind TEXT NOT NULL, payload TEXT NOT NULL, version INTEGER NOT NULL, created_ms INTEGER NOT NULL, PRIMARY KEY (node_id, sequence));
CREATE TABLE IF NOT EXISTS branches (id TEXT PRIMARY KEY, head_id TEXT NOT NULL REFERENCES nodes(id), workspace_root TEXT, system_prompt TEXT, state TEXT NOT NULL, created_ms INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS folds (id INTEGER PRIMARY KEY AUTOINCREMENT, branch_id TEXT NOT NULL REFERENCES branches(id), checkpoint_node_id TEXT NOT NULL REFERENCES nodes(id), workspace_id TEXT, receipt TEXT NOT NULL, created_ms INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS claims (id TEXT PRIMARY KEY, branch_id TEXT NOT NULL REFERENCES branches(id), node_id TEXT NOT NULL REFERENCES nodes(id), text TEXT NOT NULL, anchors TEXT NOT NULL, reported INTEGER NOT NULL DEFAULT 0, created_ms INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS receipts (id INTEGER PRIMARY KEY AUTOINCREMENT, branch_id TEXT NOT NULL REFERENCES branches(id), node_id TEXT NOT NULL REFERENCES nodes(id), command TEXT NOT NULL, exit_code INTEGER NOT NULL, workspace_id TEXT, output TEXT NOT NULL DEFAULT '', created_ms INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS verification_locks (branch_id TEXT PRIMARY KEY REFERENCES branches(id), baseline_tree_id TEXT, commands TEXT NOT NULL, warned INTEGER NOT NULL DEFAULT 1);
CREATE TABLE IF NOT EXISTS inbox (id INTEGER PRIMARY KEY AUTOINCREMENT, branch_id TEXT NOT NULL REFERENCES branches(id), content TEXT NOT NULL, supersedes INTEGER NOT NULL DEFAULT 0, consumed INTEGER NOT NULL DEFAULT 0, created_ms INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS nodes_parent ON nodes(parent);
CREATE INDEX IF NOT EXISTS branches_created ON branches(created_ms, id);
CREATE INDEX IF NOT EXISTS folds_branch ON folds(branch_id, id);
CREATE INDEX IF NOT EXISTS claims_branch ON claims(branch_id, reported);
CREATE INDEX IF NOT EXISTS receipts_branch ON receipts(branch_id, id);
CREATE INDEX IF NOT EXISTS inbox_branch ON inbox(branch_id, consumed, id);
"#;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkspaceInput {
    None,
    Ref(WorkspaceRef),
    Path(PathBuf),
}

pub struct SqliteStore {
    pub(crate) connection: Connection,
    pool: Option<Connection>,
    overlays: BTreeMap<PathBuf, OverlaySpec>,
    tree_cache: RefCell<Option<(String, Arc<BTreeMap<String, TreeEntry>>)>>,
}

#[derive(Debug)]
pub struct ReceiptInput {
    pub command: String,
    pub exit_code: i32,
    pub workspace: Option<String>,
    pub output: String,
}

#[derive(Debug, Default)]
pub struct AppendExtras {
    pub receipts: Vec<ReceiptInput>,
    pub consume_inbox_ids: Vec<InboxId>,
    pub report_claim_ids: Vec<ClaimId>,
}

/// A bare session connection is the legacy, inline snapshot backend.
pub trait SnapshotSource {
    fn session(&self) -> &Connection;
    fn blobs(&self) -> &Connection;
    fn cached_tree_entries(
        &self,
        tree_id: &str,
    ) -> Result<Arc<BTreeMap<String, TreeEntry>>, StoreError> {
        Ok(Arc::new(snapshot::load_entries_map(self.session(), tree_id)?))
    }
}

impl SnapshotSource for Connection {
    fn session(&self) -> &Connection {
        self
    }
    fn blobs(&self) -> &Connection {
        self
    }
}

impl SnapshotSource for SqliteStore {
    fn session(&self) -> &Connection {
        &self.connection
    }
    fn blobs(&self) -> &Connection {
        self.pool.as_ref().unwrap_or(&self.connection)
    }
    fn cached_tree_entries(
        &self,
        tree_id: &str,
    ) -> Result<Arc<BTreeMap<String, TreeEntry>>, StoreError> {
        if let Some((cached_id, map)) = self.tree_cache.borrow().as_ref()
            && cached_id == tree_id
        {
            return Ok(Arc::clone(map));
        }
        let loaded = Arc::new(snapshot::load_entries_map(&self.connection, tree_id)?);
        *self.tree_cache.borrow_mut() = Some((tree_id.to_owned(), Arc::clone(&loaded)));
        Ok(loaded)
    }
}

pub type VerificationLock = (Option<String>, String, bool);

impl SqliteStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, SqliteStoreError> {
        Self::open_with_pool(path, None)
    }
    pub fn open_with_pool(
        path: impl AsRef<Path>,
        pool: Option<&Path>,
    ) -> Result<Self, SqliteStoreError> {
        if let Some(pool) = pool {
            journal::distinct_files(path.as_ref(), pool)?;
        }
        Self::initialize(Connection::open(path)?, pool)
    }
    pub fn open_read_only(
        path: impl AsRef<Path>,
        pool: Option<&Path>,
    ) -> Result<Self, SqliteStoreError> {
        let connection = journal::read_view(path.as_ref())?;
        let pool = if blobs::storage_mode(&connection)? == "pool.v1" {
            let pool = pool.ok_or_else(|| StoreError::Backend("pool.v1 session requires --blob-pool <path>".into()))?;
            journal::distinct_files(path.as_ref(), pool)?;
            Some(blobs::read_pool(pool)?)
        } else {
            None
        };
        Ok(Self {
            connection,
            pool,
            overlays: BTreeMap::new(),
            tree_cache: RefCell::new(None),
        })
    }
    pub fn ensure_writable(&self) -> Result<(), SqliteStoreError> {
        if self.connection.is_readonly(rusqlite::MAIN_DB)? {
            return Err(StoreError::Backend("store is opened read-only".into()).into());
        }
        Ok(())
    }
    pub fn in_memory() -> Result<Self, SqliteStoreError> {
        Self::open(":memory:")
    }
    pub fn connection(&self) -> &Connection {
        &self.connection
    }
    pub fn database_files(&self) -> Result<Vec<PathBuf>, StoreError> {
        let mut files = database_files(&self.connection)?;
        if let Some(pool) = &self.pool {
            files.extend(snapshot::pool_paths(pool)?);
        }
        Ok(files)
    }
    pub fn from_connection(connection: Connection) -> Result<Self, SqliteStoreError> {
        Self::initialize(connection, None)
    }
    fn initialize(
        mut connection: Connection,
        pool_path: Option<&Path>,
    ) -> Result<Self, SqliteStoreError> {
        connection.set_transaction_behavior(TransactionBehavior::Immediate);
        if let (Some(path), Some(pool)) = (connection.path().filter(|p| !p.is_empty()), pool_path) {
            journal::distinct_files(Path::new(path), pool)?;
        }
        journal::busy_timeout(&connection)?;
        connection.execute_batch("PRAGMA foreign_keys=ON;")?;
        let on_disk = connection.path().is_some_and(|path| !path.is_empty());
        if on_disk {
            journal::configure_journal_mode(&connection)?;
        }
        let migration = connection.transaction()?;
        let new_db: bool = migration.query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM sqlite_schema)", [], |r| r.get(0),
        )?;
        migration.execute_batch(SCHEMA)?;
        snapshot::ensure_schema(&migration)?;
        let pool = match (blobs::storage_mode(&migration)?, pool_path) {
            ("inline", Some(path)) if new_db && on_disk => {
                let pool = blobs::open_pool(path, true)?;
                migration.execute("INSERT INTO store_meta VALUES ('blob_storage','pool.v1')", [])?;
                Some(pool)
            }
            ("pool.v1", Some(path)) => Some(blobs::open_pool(path, false)?),
            ("pool.v1", None) => {
                return Err(StoreError::Backend("pool.v1 session requires --blob-pool <path>".into()).into());
            }
            _ => None,
        };
        if !has_column(&migration, "receipts", "origin_id")? {
            migration.execute_batch(
                "ALTER TABLE receipts ADD COLUMN origin_id INTEGER REFERENCES receipts(id)",
            )?;
        }
        // Existing verification locks were created only after a rejected completion.
        if !has_column(&migration, "verification_locks", "warned")? {
            migration.execute_batch(
                "ALTER TABLE verification_locks ADD COLUMN warned INTEGER NOT NULL DEFAULT 1",
            )?;
        }
        migration.commit()?;
        Ok(Self {
            connection,
            pool,
            overlays: BTreeMap::new(),
            tree_cache: RefCell::new(None),
        })
    }

    pub fn create_root_input(
        &mut self,
        input: WorkspaceInput,
        system_prompt: Option<String>,
    ) -> Result<BranchId, SqliteStoreError> {
        self.ensure_writable()?;
        let (workspace, root) = match input {
            WorkspaceInput::None => (None, None),
            WorkspaceInput::Ref(reference) => (Some(reference), None),
            WorkspaceInput::Path(path) => {
                let root = snapshot::validate_workspace(&path)?;
                let tree = self.capture(&root, None, &[])?;
                (
                    Some(WorkspaceRef::new(tree)),
                    Some(root.to_string_lossy().into_owned()),
                )
            }
        };
        self.insert_root(workspace, root, system_prompt)
    }

    pub fn fork_with_workspace(
        &mut self,
        node: &NodeId,
        workspace_dir: Option<&Path>,
        system_prompt: Option<String>,
        carry_history: bool,
        source_branch: Option<&str>,
    ) -> Result<BranchId, SqliteStoreError> {
        self.ensure_writable()?;
        let source = self.node(node)?;
        let parent = self.fork_parent(node, carry_history, source_branch)?;
        let Some(path) = workspace_dir else {
            return self.insert_fork(&source, None, system_prompt, parent);
        };
        snapshot::reject_symlink_ancestors(path)?;
        let mut writes = snapshot::ForkWrites::default();
        if !path.exists() {
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent).map_err(io_error)?;
            }
            writes.create_dir(path)?;
        } else if !path.is_dir() {
            return Err(StoreError::InvalidPath(
                "fork workspace must be a non-symlink directory".into(),
            )
            .into());
        } else if fs::read_dir(path).map_err(io_error)?.next().is_some() {
            return Err(StoreError::InvalidPath("fork workspace must be empty".into()).into());
        }
        let result = (|| {
            if let Some(workspace) = &source.workspace {
                snapshot::materialize_into(
                    self,
                    &workspace.id,
                    path,
                    &[],
                    true,
                    Some(&mut writes),
                )?;
            }
            let root = fs::canonicalize(path)
                .map_err(io_error)?
                .to_string_lossy()
                .into_owned();
            self.insert_fork(&source, Some(root), system_prompt, parent)
        })();
        if result.is_err() {
            writes.rollback()?;
        }
        result
    }

    pub fn fork_in_place(
        &mut self,
        node: &NodeId,
        workspace_root: &Path,
        system_prompt: Option<String>,
        carry_history: bool,
        source_branch: Option<&str>,
    ) -> Result<BranchId, SqliteStoreError> {
        self.fork_in_place_with_snapshot(
            node,
            workspace_root,
            system_prompt,
            carry_history,
            None,
            source_branch,
        )
    }

    pub fn fork_in_place_with_snapshot(
        &mut self,
        node: &NodeId,
        workspace_root: &Path,
        system_prompt: Option<String>,
        carry_history: bool,
        workspace: Option<WorkspaceRef>,
        source_branch: Option<&str>,
    ) -> Result<BranchId, SqliteStoreError> {
        self.ensure_writable()?;
        let mut source = self.node(node)?;
        if let Some(workspace) = workspace {
            snapshot::entries(&self.connection, &workspace.id)?;
            source.workspace = Some(workspace);
        }
        let parent = self.fork_parent(node, carry_history, source_branch)?;
        let root = snapshot::validate_workspace(workspace_root)?;
        self.insert_fork(
            &source,
            Some(root.to_string_lossy().into_owned()),
            system_prompt,
            parent,
        )
    }

    fn fork_parent(
        &self,
        node: &NodeId,
        carry: bool,
        source_branch: Option<&str>,
    ) -> Result<Option<Branch>, SqliteStoreError> {
        if !carry {
            return Ok(None);
        }
        let Some(id) = source_branch else {
            return self.branch_at(node).map(Some);
        };
        let branch = self.read_branch(id)?;
        if !is_ancestor(&self.connection, node, &branch.head)? {
            return Err(StoreError::NotAncestor(node.clone()).into());
        }
        Ok(Some(branch))
    }

    pub fn record_claim(
        &mut self,
        branch: &BranchId,
        text: &str,
        paths: &[String],
    ) -> Result<ClaimId, SqliteStoreError> {
        self.ensure_writable()?;
        if text.trim().is_empty() || text.chars().count() > 1000 || paths.is_empty() {
            return Err(StoreError::InvalidClaim(
                "text must be 1..=1000 chars and paths must be non-empty".to_owned(),
            )
            .into());
        }
        let transaction = self.connection.transaction()?;
        let (node, tree): (String, Option<String>) = transaction.query_row("SELECT n.id,n.workspace_id FROM branches b JOIN nodes n ON n.id=b.head_id WHERE b.id=?1", [branch], |r| Ok((r.get(0)?,r.get(1)?))).optional()?.ok_or_else(|| StoreError::UnknownBranch(branch.clone()))?;
        let tree = tree
            .ok_or_else(|| StoreError::InvalidClaim("branch has no workspace snapshot".into()))?;
        let by_path: BTreeMap<String, TreeEntry> = snapshot::entries(&transaction, &tree)?
            .into_iter()
            .map(|entry| (entry.path.clone(), entry))
            .collect();
        let mut anchors = Vec::new();
        for path in paths {
            let normalized =
                steward_kernel::normalise_path(path).map_err(StoreError::InvalidPath)?;
            let entry = by_path.get(&normalized).ok_or_else(|| {
                StoreError::InvalidClaim(format!("path is absent from snapshot: {normalized}"))
            })?;
            anchors.push(Anchor {
                path: normalized,
                sha256: entry.sha256.clone(),
            });
        }
        let id = steward_kernel::new_id("c");
        transaction.execute("INSERT INTO claims(id,branch_id,node_id,text,anchors,reported,created_ms) VALUES (?1,?2,?3,?4,?5,0,?6)", params![id, branch, node, text, encode_anchors(&anchors), now_ms()])?;
        transaction.commit()?;
        Ok(id)
    }

    pub fn stale_claims(&mut self, branch: &BranchId) -> Result<Vec<Claim>, SqliteStoreError> {
        self.stale_claims_mode(branch, true)
    }

    pub fn stale_claims_mode(
        &mut self,
        branch: &BranchId,
        mark_reported: bool,
    ) -> Result<Vec<Claim>, SqliteStoreError> {
        let transaction = if mark_reported {
            self.ensure_writable()?;
            self.connection.transaction()?
        } else {
            self.connection.transaction_with_behavior(TransactionBehavior::Deferred)?
        };
        let tree: Option<String> = transaction.query_row("SELECT n.workspace_id FROM branches b JOIN nodes n ON n.id=b.head_id WHERE b.id=?1", [branch], |row| row.get(0)).optional()?.ok_or_else(|| StoreError::UnknownBranch(branch.clone()))?;
        let current: BTreeMap<_, _> = tree
            .map(|id| snapshot::entries(&transaction, &id))
            .transpose()?
            .unwrap_or_default()
            .into_iter()
            .map(|e| (e.path, e.sha256))
            .collect();
        let mut statement = transaction.prepare("SELECT id,node_id,text,anchors,created_ms FROM claims WHERE branch_id=?1 AND reported=0 ORDER BY created_ms ASC,rowid ASC")?;
        let rows: Vec<(String, String, String, String, i64)> = statement
            .query_map([branch], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            })?
            .collect::<Result<_, _>>()?;
        drop(statement);
        let mut stale = Vec::new();
        for (id, node_id, text, encoded, created_ms) in rows {
            let anchors = decode_anchors(&encoded)?;
            if anchors
                .iter()
                .any(|anchor| current.get(&anchor.path) != Some(&anchor.sha256))
            {
                if mark_reported {
                    transaction.execute("UPDATE claims SET reported=1 WHERE id=?1", [&id])?;
                }
                stale.push(Claim {
                    id,
                    branch_id: branch.clone(),
                    node_id,
                    text,
                    anchors,
                    reported: mark_reported,
                    created_ms,
                });
            }
        }
        transaction.commit()?;
        Ok(stale)
    }

    pub fn append_atomic(
        &mut self,
        branch: &BranchId,
        events: Vec<Event>,
        workspace: Option<WorkspaceRef>,
        supersedes: Option<NodeId>,
        extras: AppendExtras,
    ) -> Result<(NodeId, Vec<ReceiptId>), SqliteStoreError> {
        self.ensure_writable()?;
        if events.is_empty() {
            return Err(StoreError::EmptyEvents.into());
        }
        let tx = self.connection.transaction()?;
        let (parent, inherited, state): (String, Option<String>, String) = tx.query_row(
            "SELECT n.id,n.workspace_id,b.state FROM branches b JOIN nodes n ON n.id=b.head_id WHERE b.id=?1",
            [branch], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).optional()?.ok_or_else(|| StoreError::UnknownBranch(branch.clone()))?;
        BranchState::from_name(&state).map_err(|e| StoreError::InvalidState(e.to_string()))?;
        let workspace = workspace.map(|w| w.id).or(inherited);
        let node = steward_kernel::new_id("n");
        tx.execute("INSERT INTO nodes(id,parent,workspace_id,supersedes,created_ms) VALUES (?1,?2,?3,?4,?5)",
            params![node, parent, workspace, supersedes, now_ms()])?;
        Self::insert_node_events(&tx, &node, &events)?;
        tx.execute("UPDATE branches SET head_id=?1 WHERE id=?2", params![node, branch])?;

        let mut ids = Vec::with_capacity(extras.receipts.len());
        for r in extras.receipts {
            ids.push(Self::insert_receipt(&tx, branch, &node, &r.command, r.exit_code,
                r.workspace.as_deref().or(workspace.as_deref()), &r.output)?);
        }
        // A competing consumer invalidates the prepared boundary messages.
        for id in extras.consume_inbox_ids {
            if tx.execute("UPDATE inbox SET consumed=1 WHERE branch_id=?1 AND id=?2 AND consumed=0",
                params![branch, id])? != 1 {
                return Err(StoreError::Backend(format!("inbox message is not pending: {id}")).into());
            }
        }
        for id in extras.report_claim_ids {
            if tx.execute("UPDATE claims SET reported=1 WHERE branch_id=?1 AND id=?2 AND reported=0",
                params![branch, id])? != 1 {
                return Err(StoreError::Backend(format!("claim is not pending: {id}")).into());
            }
        }
        tx.commit()?;
        Ok((node, ids))
    }

    pub fn record_receipt(
        &mut self,
        branch: &BranchId,
        node: &NodeId,
        command: &str,
        exit_code: i32,
        workspace: Option<WorkspaceRef>,
        output: &str,
    ) -> Result<ReceiptId, SqliteStoreError> {
        self.ensure_writable()?;
        let workspace = workspace.or(self.node(node)?.workspace);
        self.branch(branch)?;
        Self::insert_receipt(&self.connection, branch, node, command, exit_code,
            workspace.as_ref().map(|w| w.id.as_str()), output)
    }
    fn insert_receipt(
        db: &Connection,
        branch: &str,
        node: &str,
        command: &str,
        exit_code: i32,
        workspace: Option<&str>,
        output: &str,
    ) -> Result<ReceiptId, SqliteStoreError> {
        let command: String = command.chars().take(4000).collect();
        let start = output.char_indices().rev().nth(8191).map_or(0, |(i, _)| i);
        Ok(db.query_row("INSERT INTO receipts(branch_id,node_id,command,exit_code,workspace_id,output,created_ms) VALUES (?1,?2,?3,?4,?5,?6,?7) RETURNING id",
            params![branch,node,command,exit_code,workspace,&output[start..],now_ms()], |r| r.get(0))?)
    }
    pub fn receipts(
        &self,
        branch: &BranchId,
        limit: Option<usize>,
    ) -> Result<Vec<Receipt>, SqliteStoreError> {
        let legacy = self.connection.is_readonly(rusqlite::MAIN_DB)?
            && !has_column(&self.connection, "receipts", "origin_id")?;
        let sql = if legacy {
            if !has_table(&self.connection, "receipts")? {
                return Ok(Vec::new());
            }
            "SELECT id,node_id,command,exit_code,workspace_id,output,created_ms,id,branch_id
             FROM (SELECT * FROM receipts WHERE branch_id=?1 ORDER BY id DESC LIMIT ?2) ORDER BY id ASC"
        } else {
            "SELECT r.id,r.node_id,r.command,r.exit_code,r.workspace_id,r.output,r.created_ms,
                    coalesce(origin.id,r.id),coalesce(origin.branch_id,r.branch_id)
             FROM (SELECT * FROM receipts WHERE branch_id=?1 ORDER BY id DESC LIMIT ?2) r
             LEFT JOIN receipts origin ON origin.id=r.origin_id ORDER BY r.id ASC"
        };
        let mut statement = self.connection.prepare(sql)?;
        let rows = statement.query_map(
            params![
                branch,
                limit.map_or(-1, |n| i64::try_from(n).unwrap_or(i64::MAX))
            ],
            |row| {
                Ok(Receipt {
                    id: row.get(0)?,
                    branch_id: branch.clone(),
                    node_id: row.get(1)?,
                    command: row.get(2)?,
                    exit_code: row.get(3)?,
                    workspace: row.get::<_, Option<String>>(4)?.map(WorkspaceRef::new),
                    output: row.get(5)?,
                    created_ms: row.get(6)?,
                    execution_id: row.get(7)?,
                    execution_branch_id: row.get(8)?,
                })
            },
        )?;
        Ok(rows.collect::<Result<_, _>>()?)
    }
    pub fn verification_lock(
        &self,
        branch: &BranchId,
    ) -> Result<Option<VerificationLock>, SqliteStoreError> {
        let sql = if self.connection.is_readonly(rusqlite::MAIN_DB)?
            && !has_column(&self.connection, "verification_locks", "warned")?
        {
            if !has_table(&self.connection, "verification_locks")? {
                return Ok(None);
            }
            "SELECT baseline_tree_id, commands, 1 FROM verification_locks WHERE branch_id=?1"
        } else {
            "SELECT baseline_tree_id, commands, warned FROM verification_locks WHERE branch_id=?1"
        };
        Ok(self
            .connection
            .query_row(
                sql,
                [branch],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?)
    }

    pub fn require_verification(
        &mut self,
        branch: &BranchId,
        baseline: Option<&str>,
        commands: &str,
        warned: bool,
    ) -> Result<(), SqliteStoreError> {
        self.ensure_writable()?;
        self.connection.execute(
            "INSERT INTO verification_locks(branch_id,baseline_tree_id,commands,warned) VALUES (?1,?2,?3,?4)
             ON CONFLICT(branch_id) DO UPDATE SET warned=MAX(warned,excluded.warned),
             commands=CASE WHEN commands='[]' THEN excluded.commands ELSE commands END",
            params![branch, baseline, commands, warned],
        )?;
        Ok(())
    }

    pub fn clear_verification(&mut self, branch: &BranchId) -> Result<(), SqliteStoreError> {
        self.ensure_writable()?;
        self.connection.execute(
            "DELETE FROM verification_locks WHERE branch_id=?1",
            [branch],
        )?;
        Ok(())
    }

    pub fn race_base(&self, tree: &str) -> Result<String, SqliteStoreError> {
        self.ensure_writable()?;
        Ok(snapshot::without_venv(&self.connection, tree)?)
    }

    pub fn enqueue_inbox(
        &mut self,
        branch: &BranchId,
        content: &str,
        supersedes: bool,
    ) -> Result<InboxId, SqliteStoreError> {
        self.ensure_writable()?;
        if content.trim().is_empty() {
            return Err(StoreError::EmptyInboxContent.into());
        }
        self.branch(branch)?;
        let transaction = self.connection.transaction()?;
        if supersedes {
            transaction.execute(
                "UPDATE inbox SET consumed=1 WHERE branch_id=?1 AND consumed=0",
                [branch],
            )?;
        }
        transaction.execute("INSERT INTO inbox(branch_id,content,supersedes,consumed,created_ms) VALUES (?1,?2,?3,0,?4)", params![branch,content,i64::from(supersedes),now_ms()])?;
        let id = transaction.last_insert_rowid();
        transaction.commit()?;
        Ok(id)
    }
    pub fn pending_inbox(&self, branch: &BranchId) -> Result<Vec<InboxMessage>, SqliteStoreError> {
        self.branch(branch)?;
        Self::read_inbox(&self.connection, branch)
    }
    fn read_inbox(db: &Connection, branch: &BranchId) -> Result<Vec<InboxMessage>, SqliteStoreError> {
        let mut statement = db.prepare("SELECT id,content,supersedes,created_ms FROM inbox WHERE branch_id=?1 AND consumed=0 ORDER BY id ASC")?;
        let rows = statement.query_map([branch], |row| Ok(InboxMessage {
            id: row.get(0)?,
            branch_id: branch.clone(),
            content: row.get(1)?,
            supersedes: row.get(2)?,
            consumed: false,
            created_ms: row.get(3)?,
        }))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }
    pub fn consume_inbox(
        &mut self,
        branch: &BranchId,
    ) -> Result<Vec<InboxMessage>, SqliteStoreError> {
        self.ensure_writable()?;
        self.branch(branch)?;
        let transaction = self.connection.transaction()?;
        let mut messages = Self::read_inbox(&transaction, branch)?;
        transaction.execute(
            "UPDATE inbox SET consumed=1 WHERE branch_id=?1 AND consumed=0",
            [branch],
        )?;
        transaction.commit()?;
        for message in &mut messages {
            message.consumed = true;
        }
        Ok(messages)
    }
    pub fn branches(&self) -> Result<Vec<Branch>, SqliteStoreError> {
        let mut statement = self.connection.prepare(
            "SELECT b.id, b.head_id, b.workspace_root, b.system_prompt, b.state, b.created_ms, n.workspace_id
             FROM branches b JOIN nodes n ON n.id = b.head_id
             ORDER BY b.created_ms ASC, b.rowid ASC",
        )?;
        let rows = statement.query_map([], |row| {
            let state: String = row.get(4)?;
            Ok(Branch {
                id: row.get(0)?,
                head: row.get(1)?,
                workspace_root: row.get(2)?,
                system_prompt: row.get(3)?,
                state: BranchState::from_name(&state).map_err(|_| rusqlite::Error::InvalidQuery)?,
                created_ms: row.get(5)?,
                workspace: row.get::<_, Option<String>>(6)?.map(WorkspaceRef::new),
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    pub fn clear_tree_cache(&self) {
        *self.tree_cache.borrow_mut() = None;
    }

    pub fn register_overlays_batch(
        &mut self,
        base_tree_id: String,
        mounts: &[(PathBuf, PathBuf)],
    ) -> Result<(), SqliteStoreError> {
        let mut resolved = Vec::with_capacity(mounts.len());
        for (workspace, upper_dir) in mounts {
            let root = fs::canonicalize(workspace).map_err(io_error)?;
            let upper = fs::canonicalize(upper_dir).map_err(io_error)?;
            let rm = fs::symlink_metadata(&root).map_err(io_error)?;
            let um = fs::symlink_metadata(&upper).map_err(io_error)?;
            resolved.push((
                root,
                upper,
                snapshot::dev_ino(&rm),
                snapshot::dev_ino(&um),
            ));
        }
        let result = (|| -> Result<(Arc<BTreeMap<String, TreeEntry>>, Arc<std::collections::HashSet<String>>), SqliteStoreError> {
            if let Some(existing) = self
                .overlays
                .values()
                .find(|s| s.base_tree_id == base_tree_id)
            {
                Ok((Arc::clone(&existing.base_entries), Arc::clone(&existing.tracked)))
            } else {
                let entries = self.cached_tree_entries(&base_tree_id)?;
                let tracked = Arc::new(snapshot::tracked_from_entries(&entries));
                Ok((entries, tracked))
            }
        })();
        self.clear_tree_cache();
        let (base_entries, tracked) = result?;
        for (root, upper, merged_dev_ino, upper_dev_ino) in resolved {
            self.overlays.insert(
                root,
                OverlaySpec {
                    base_tree_id: base_tree_id.clone(),
                    upper_dir: upper,
                    merged_dev_ino,
                    upper_dev_ino,
                    base_entries: Arc::clone(&base_entries),
                    tracked: Arc::clone(&tracked),
                },
            );
        }
        Ok(())
    }

    pub fn register_overlay(
        &mut self,
        workspace: &Path,
        upper_dir: &Path,
        base_tree_id: String,
    ) -> Result<(), SqliteStoreError> {
        self.register_overlays_batch(
            base_tree_id,
            &[(workspace.to_path_buf(), upper_dir.to_path_buf())],
        )
    }

    pub fn unregister_overlays(&mut self, workspaces: &[PathBuf]) {
        for ws in workspaces {
            if let Ok(canon) = fs::canonicalize(ws) {
                self.overlays.remove(&canon);
            }
            self.overlays.remove(ws);
        }
        self.clear_tree_cache();
    }

    pub fn capture(
        &mut self,
        workspace: &Path,
        base_tree_id: Option<&str>,
        protected: &[PathBuf],
    ) -> Result<String, SqliteStoreError> {
        self.ensure_writable()?;
        let spec = fs::canonicalize(workspace)
            .ok()
            .and_then(|canon| self.overlays.get(&canon))
            .cloned();
        Ok(snapshot::capture_overlay_or_full(
            &mut self.connection,
            self.pool.as_mut(),
            workspace,
            spec.as_ref(),
            base_tree_id,
            protected,
        )?)
    }

    pub fn merge_trees(
        &mut self,
        base_tree: &str,
        slices: &[(usize, String)],
    ) -> Result<MergeResult, SqliteStoreError> {
        self.ensure_writable()?;
        Ok(snapshot::merge_with_pool(
            &mut self.connection,
            self.pool.as_mut(),
            base_tree,
            slices,
        )?)
    }

    pub fn grep_candidates(
        &self,
        tree_id: &str,
        paths: &[String],
        literals: &[String],
        max_bytes: Option<u64>,
    ) -> Result<GrepCandidates, SqliteStoreError> {
        Ok(snapshot::grep_candidates(
            self,
            tree_id,
            paths,
            literals,
            max_bytes,
        )?)
    }

    fn insert_root(
        &mut self,
        workspace: Option<WorkspaceRef>,
        root: Option<String>,
        prompt: Option<String>,
    ) -> Result<BranchId, SqliteStoreError> {
        self.ensure_writable()?;
        let now = now_ms();
        let node_id = steward_kernel::new_id("n");
        let branch_id = steward_kernel::new_id("b");
        let transaction = self.connection.transaction()?;
        transaction.execute(
            "INSERT INTO nodes(id,parent,workspace_id,created_ms) VALUES (?1,NULL,?2,?3)",
            params![node_id, workspace.as_ref().map(|value| &value.id), now],
        )?;
        transaction.execute("INSERT INTO branches(id,head_id,workspace_root,system_prompt,state,created_ms) VALUES (?1,?2,?3,?4,'READY',?5)", params![branch_id,node_id,root,prompt,now])?;
        transaction.commit()?;
        Ok(branch_id)
    }
    fn insert_fork(
        &mut self,
        source: &Node,
        root: Option<String>,
        prompt: Option<String>,
        parent: Option<Branch>,
    ) -> Result<BranchId, SqliteStoreError> {
        let prompt = prompt.or_else(|| parent.as_ref().and_then(|b| b.system_prompt.clone()));
        let now = now_ms();
        let node_id = steward_kernel::new_id("n");
        let branch_id = steward_kernel::new_id("b");
        let transaction = self.connection.transaction()?;
        transaction.execute(
            "INSERT INTO nodes(id,parent,workspace_id,created_ms) VALUES (?1,?2,?3,?4)",
            params![
                node_id,
                parent.as_ref().map(|_| &source.id),
                source.workspace.as_ref().map(|value| &value.id),
                now
            ],
        )?;
        transaction.execute("INSERT INTO branches(id,head_id,workspace_root,system_prompt,state,created_ms) VALUES (?1,?2,?3,?4,'READY',?5)", params![branch_id,node_id,root,prompt,now])?;
        if let Some(parent_branch) = parent.map(|b| b.id) {
            transaction.execute("WITH RECURSIVE ancestors(id,depth) AS (
                VALUES (?1,0) UNION ALL SELECT n.parent,a.depth+1 FROM nodes n JOIN ancestors a ON n.id=a.id
                WHERE n.parent IS NOT NULL AND a.depth < 100000) INSERT INTO folds(branch_id,checkpoint_node_id,workspace_id,receipt,created_ms) SELECT ?2,checkpoint_node_id,workspace_id,receipt,created_ms FROM folds WHERE branch_id=?3 AND checkpoint_node_id IN (SELECT id FROM ancestors) ORDER BY id", params![source.id,branch_id,parent_branch])?;
            transaction.execute("WITH RECURSIVE ancestors(id,depth) AS (
                VALUES (?1,0) UNION ALL SELECT n.parent,a.depth+1 FROM nodes n JOIN ancestors a ON n.id=a.id
                WHERE n.parent IS NOT NULL AND a.depth < 100000) INSERT INTO receipts(branch_id,node_id,command,exit_code,workspace_id,output,created_ms,origin_id) SELECT ?2,node_id,command,exit_code,workspace_id,output,created_ms,coalesce(origin_id,id) FROM receipts WHERE branch_id=?3 AND node_id IN (SELECT id FROM ancestors) ORDER BY id", params![source.id,branch_id,parent_branch])?;
        }
        transaction.commit()?;
        Ok(branch_id)
    }
    fn insert_node_events(
        transaction: &Transaction<'_>,
        node_id: &str,
        events: &[Event],
    ) -> Result<(), SqliteStoreError> {
        for (sequence, event) in events.iter().enumerate() {
            transaction.execute("INSERT INTO events(node_id,sequence,kind,payload,version,created_ms) VALUES (?1,?2,?3,?4,?5,?6)", params![node_id,sequence as i64,event.kind.as_str(),event.payload,event.version,event.created_ms])?;
        }
        Ok(())
    }
    fn read_nodes(
        &self,
        head: Option<&str>,
        branch: Option<&str>,
        ancestors: bool,
    ) -> Result<Vec<Node>, SqliteStoreError> {
        let mut statement = self.connection.prepare("WITH RECURSIVE chain(id,parent,workspace_id,supersedes,created_ms,depth) AS (SELECT id,parent,workspace_id,supersedes,created_ms,0 FROM nodes WHERE id=coalesce(?1,(SELECT head_id FROM branches WHERE id=?2)) UNION ALL SELECT n.id,n.parent,n.workspace_id,n.supersedes,n.created_ms,c.depth+1 FROM nodes n JOIN chain c ON n.id=c.parent WHERE ?3 AND c.depth < 100000) SELECT c.id,c.parent,c.workspace_id,c.supersedes,c.created_ms,e.sequence,e.kind,e.payload,e.version,e.created_ms FROM chain c LEFT JOIN events e ON e.node_id=c.id ORDER BY c.depth DESC,e.sequence ASC")?;
        let rows = statement.query_map(params![head, branch, ancestors], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, i64>(4)?,
                row.get::<_, Option<i64>>(5)?,
                row.get::<_, Option<String>>(6)?,
                row.get::<_, Option<String>>(7)?,
                row.get::<_, Option<u16>>(8)?,
                row.get::<_, Option<i64>>(9)?,
            ))
        })?;
        let mut nodes = Vec::new();
        for row in rows {
            let row = row?;
            if ancestors && nodes.is_empty() && row.1.is_some() {
                return Err(StoreError::Backend(
                    "node history did not reach a root within the recursion limit".into(),
                )
                .into());
            }
            if nodes.last().is_none_or(|node: &Node| node.id != row.0) {
                nodes.push(Node {
                    id: row.0.clone(),
                    parent: row.1.clone(),
                    workspace: row.2.clone().map(WorkspaceRef::new),
                    supersedes: row.3.clone(),
                    created_ms: row.4,
                    events: Vec::new(),
                });
            }
            if let (Some(kind), Some(payload), Some(version), Some(created_ms)) =
                (row.6, row.7, row.8, row.9)
            {
                nodes.last_mut().expect("node inserted").events.push(Event {
                    kind: EventKind::from_name(kind),
                    payload,
                    version,
                    created_ms,
                });
            }
        }
        if nodes.is_empty() {
            return Err(match branch {
                Some(id) => StoreError::UnknownBranch(id.to_owned()),
                None => StoreError::UnknownNode(head.unwrap_or_default().to_owned()),
            }
            .into());
        }
        Ok(nodes)
    }
    fn read_branch(&self, id: &str) -> Result<Branch, SqliteStoreError> {
        self.connection.query_row(
            "SELECT b.id,b.head_id,b.workspace_root,b.system_prompt,b.state,b.created_ms,n.workspace_id
             FROM branches b JOIN nodes n ON n.id=b.head_id WHERE b.id=?1", [id], |row| {
                let state: String = row.get(4)?;
                Ok(Branch { id: row.get(0)?, head: row.get(1)?, workspace_root: row.get(2)?, system_prompt: row.get(3)?,
                    state: BranchState::from_name(&state).map_err(|_| rusqlite::Error::InvalidQuery)?, created_ms: row.get(5)?,
                    workspace: row.get::<_,Option<String>>(6)?.map(WorkspaceRef::new) })
            }).optional()?.ok_or_else(|| StoreError::UnknownBranch(id.to_owned()).into())
    }
    fn read_folds(&self, branch: &str) -> Result<Vec<Fold>, SqliteStoreError> {
        let mut statement = self.connection.prepare("SELECT id,checkpoint_node_id,workspace_id,receipt,created_ms FROM folds WHERE branch_id=?1 ORDER BY id ASC")?;
        let rows = statement.query_map([branch], |row| {
            Ok(Fold {
                id: row.get(0)?,
                branch_id: branch.to_owned(),
                checkpoint_node_id: row.get(1)?,
                workspace: row.get::<_, Option<String>>(2)?.map(WorkspaceRef::new),
                receipt: row.get(3)?,
                created_ms: row.get(4)?,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }
    fn insert_fold(
        &mut self,
        branch: &str,
        checkpoint: &str,
        workspace: Option<WorkspaceRef>,
        receipt: String,
    ) -> Result<FoldId, SqliteStoreError> {
        self.ensure_writable()?;
        if receipt.trim().is_empty() {
            return Err(StoreError::EmptyReceipt.into());
        }
        let transaction = self.connection.transaction()?;
        let (head, inherited): (String, Option<String>) = transaction.query_row("SELECT n.id,n.workspace_id FROM branches b JOIN nodes n ON n.id=b.head_id WHERE b.id=?1", [branch], |r| Ok((r.get(0)?,r.get(1)?))).optional()?.ok_or_else(|| StoreError::UnknownBranch(branch.to_owned()))?;
        let prior: Option<String> = transaction
            .query_row(
                "SELECT checkpoint_node_id FROM folds WHERE branch_id=?1 ORDER BY id DESC LIMIT 1",
                [branch],
                |row| row.get(0),
            )
            .optional()?;
        let monotonic = match prior {
            Some(prior) => is_ancestor(&transaction, &prior, checkpoint)?,
            None => true,
        };
        if !monotonic || !is_ancestor(&transaction, checkpoint, &head)? {
            return Err(StoreError::NotAncestor(checkpoint.to_owned()).into());
        }
        transaction.execute("INSERT INTO folds(branch_id,checkpoint_node_id,workspace_id,receipt,created_ms) VALUES (?1,?2,?3,?4,?5)", params![branch,checkpoint,workspace.map(|w| w.id).or(inherited),receipt,now_ms()])?;
        let id = transaction.last_insert_rowid();
        transaction.commit()?;
        Ok(id)
    }
    fn find_branch_at(&self, node: &str) -> Result<Branch, SqliteStoreError> {
        let id = self.connection.query_row("WITH RECURSIVE descendants(id,depth) AS (
                SELECT id,0 FROM nodes WHERE id=?1 UNION ALL SELECT n.id,d.depth+1 FROM nodes n JOIN descendants d ON n.parent=d.id
                WHERE d.depth < 100000) SELECT id FROM branches WHERE head_id IN (SELECT id FROM descendants) ORDER BY rowid DESC LIMIT 1", [node], |row| row.get::<_, String>(0)).optional()?.ok_or_else(|| StoreError::UnknownNode(node.to_owned()))?;
        self.read_branch(&id)
    }
}

impl EventStore for SqliteStore {
    type Error = SqliteStoreError;
    fn node(&self, id: &NodeId) -> Result<Node, Self::Error> {
        let mut nodes = self.read_nodes(Some(id), None, false)?;
        nodes
            .pop()
            .ok_or_else(|| StoreError::UnknownNode(id.clone()).into())
    }
    fn branch(&self, id: &BranchId) -> Result<Branch, Self::Error> {
        self.read_branch(id)
    }
    fn raw_chain(&self, branch: &BranchId) -> Result<Vec<Node>, Self::Error> {
        self.read_nodes(None, Some(branch), true)
    }
    fn history_with_folds(&self, branch: &BranchId) -> Result<(Vec<Node>, Vec<Fold>), Self::Error> {
        let snapshot =
            Transaction::new_unchecked(&self.connection, TransactionBehavior::Deferred)?;
        let chain = self.raw_chain(branch)?;
        let folds = self.read_folds(branch)?;
        snapshot.commit()?;
        Ok((chain, folds))
    }
    fn create_root(
        &mut self,
        workspace: Option<WorkspaceRef>,
        system_prompt: Option<String>,
    ) -> Result<BranchId, Self::Error> {
        self.insert_root(workspace, None, system_prompt)
    }
    fn fork(&mut self, node: &NodeId, options: ForkOptions<'_>) -> Result<BranchId, Self::Error> {
        self.fork_with_workspace(
            node,
            None,
            options.system_prompt,
            options.carry_history,
            options.source_branch,
        )
    }
    fn append(
        &mut self,
        branch: &BranchId,
        events: Vec<Event>,
        workspace: Option<WorkspaceRef>,
        supersedes: Option<NodeId>,
    ) -> Result<NodeId, Self::Error> {
        self.append_atomic(branch, events, workspace, supersedes, AppendExtras::default())
            .map(|(node, _)| node)
    }
    fn set_state(&mut self, branch: &BranchId, state: BranchState) -> Result<(), Self::Error> {
        self.ensure_writable()?;
        let transaction = self.connection.transaction()?;
        let current = transaction
            .query_row("SELECT state FROM branches WHERE id=?1", [branch], |row| {
                row.get::<_, String>(0)
            })
            .optional()?
            .ok_or_else(|| StoreError::UnknownBranch(branch.clone()))?;
        let current = BranchState::from_name(&current)
            .map_err(|error| StoreError::InvalidState(error.to_string()))?;
        if current != state && !current.can_transition_to(state) {
            return Err(StoreError::InvalidTransition {
                from: current,
                to: state,
            }
            .into());
        }
        transaction.execute(
            "UPDATE branches SET state=?1 WHERE id=?2",
            params![state.as_str(), branch],
        )?;
        if state == BranchState::Complete {
            transaction.execute(
                "DELETE FROM verification_locks WHERE branch_id=?1",
                [branch],
            )?;
        }
        transaction.commit()?;
        Ok(())
    }
    fn folds(&self, branch: &BranchId) -> Result<Vec<Fold>, Self::Error> {
        self.read_folds(branch)
    }
    fn record_fold(
        &mut self,
        branch: &BranchId,
        checkpoint: &NodeId,
        workspace: Option<WorkspaceRef>,
        receipt: String,
    ) -> Result<FoldId, Self::Error> {
        self.insert_fold(branch, checkpoint, workspace, receipt)
    }
    fn branch_at(&self, node: &NodeId) -> Result<Branch, Self::Error> {
        self.find_branch_at(node)
    }
    fn root_workspace(&self, branch: &BranchId) -> Result<Option<WorkspaceRef>, Self::Error> {
        Ok(self
            .raw_chain(branch)?
            .first()
            .and_then(|node| node.workspace.clone()))
    }
}

fn has_table(db: &Connection, name: &str) -> rusqlite::Result<bool> {
    db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?)", [name], |r| r.get(0))
}

fn has_column(db: &Connection, table: &str, column: &str) -> rusqlite::Result<bool> {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1) WHERE name=?2)",
        [table, column], |r| r.get(0),
    )
}

fn is_ancestor(connection: &Connection, ancestor: &str, head: &str) -> rusqlite::Result<bool> {
    connection.query_row("WITH RECURSIVE ancestors(id,depth) AS (
        VALUES (?1,0) UNION ALL SELECT n.parent,a.depth+1 FROM nodes n JOIN ancestors a ON n.id=a.id
        WHERE n.parent IS NOT NULL AND a.depth < 100000) SELECT EXISTS(SELECT 1 FROM ancestors WHERE id=?2)", params![head,ancestor], |row| row.get(0))
}

fn encode_anchors(anchors: &[Anchor]) -> String {
    anchors
        .iter()
        .map(|anchor| format!("{}|{}", hex_encode(anchor.path.as_bytes()), anchor.sha256))
        .collect::<Vec<_>>()
        .join("\n")
}
fn decode_anchors(value: &str) -> Result<Vec<Anchor>, SqliteStoreError> {
    value
        .lines()
        .map(|line| {
            let (path, hash) = line
                .split_once('|')
                .ok_or_else(|| StoreError::Backend("invalid claim anchors".to_owned()))?;
            Ok(Anchor {
                path: String::from_utf8(hex_decode(path)?)
                    .map_err(|_| StoreError::Backend("invalid claim path".to_owned()))?,
                sha256: hash.to_owned(),
            })
        })
        .collect::<Result<_, StoreError>>()
        .map_err(Into::into)
}
fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8] = b"0123456789abcdef";
    bytes
        .iter()
        .flat_map(|byte| {
            [
                HEX[(byte >> 4) as usize] as char,
                HEX[(byte & 15) as usize] as char,
            ]
        })
        .collect()
}
fn hex_decode(value: &str) -> Result<Vec<u8>, StoreError> {
    let (pairs, remainder) = value.as_bytes().as_chunks::<2>();
    if !remainder.is_empty() {
        return Err(StoreError::Backend("invalid hex".to_owned()));
    }
    pairs.iter()
        .map(|chunk| {
            let high = (chunk[0] as char)
                .to_digit(16)
                .ok_or_else(|| StoreError::Backend("invalid hex".to_owned()))?;
            let low = (chunk[1] as char)
                .to_digit(16)
                .ok_or_else(|| StoreError::Backend("invalid hex".to_owned()))?;
            Ok((high * 16 + low) as u8)
        })
        .collect()
}
fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
fn io_error(error: std::io::Error) -> SqliteStoreError {
    StoreError::Backend(error.to_string()).into()
}

#[derive(Debug)]
pub enum SqliteStoreError {
    Sqlite(rusqlite::Error),
    Core(StoreError),
}
impl fmt::Display for SqliteStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sqlite(error) => write!(f, "sqlite error: {error}"),
            Self::Core(error) => write!(f, "kernel store error: {error}"),
        }
    }
}
impl std::error::Error for SqliteStoreError {}
impl From<rusqlite::Error> for SqliteStoreError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Sqlite(error)
    }
}
impl From<StoreError> for SqliteStoreError {
    fn from(error: StoreError) -> Self {
        Self::Core(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::test_support::Temp;

    #[test]
    fn read_only_skips_schema_and_opens_only_required_pools() {
        let dir = Temp::new();
        let path = dir.0.join("old.db");
        let pool = dir.0.join("pool.db");
        assert!(SqliteStore::open_read_only(&path, None).is_err());
        assert!(!path.exists());
        Connection::open(&path).unwrap().execute_batch("CREATE TABLE old(id TEXT)").unwrap();
        let before = fs::read(&path).unwrap();
        let legacy = SqliteStore::open_read_only(&path, Some(&pool)).unwrap();
        assert!(!has_table(legacy.connection(), "store_meta").unwrap());
        assert!(legacy.receipts(&"b".into(), None).unwrap().is_empty());
        assert!(legacy.verification_lock(&"b".into()).unwrap().is_none());
        assert!(!pool.exists());
        drop(legacy);
        assert_eq!(fs::read(&path).unwrap(), before);
        Connection::open(&path).unwrap().execute_batch("
            CREATE TABLE verification_locks(branch_id,baseline_tree_id,commands);
            INSERT INTO verification_locks VALUES ('b',NULL,'[]');
            CREATE TABLE receipts(id,branch_id,node_id,command,exit_code,workspace_id,output,created_ms);
            INSERT INTO receipts VALUES (7,'b','n','cmd',0,NULL,'',1);").unwrap();
        let legacy = SqliteStore::open_read_only(&path, None).unwrap();
        assert_eq!(legacy.receipts(&"b".into(), None).unwrap()[0].execution_id, 7);
        assert!(legacy.verification_lock(&"b".into()).unwrap().unwrap().2);
        assert!(!has_column(legacy.connection(), "receipts", "origin_id").unwrap());
        assert!(!has_column(legacy.connection(), "verification_locks", "warned").unwrap());

        let session = dir.0.join("session.db");
        drop(SqliteStore::open_with_pool(&session, Some(&pool)).unwrap());
        let missing = SqliteStore::open_read_only(&session, None).err().unwrap();
        assert!(missing.to_string().contains("requires --blob-pool"));
        assert!(SqliteStore::open_read_only(&session, Some(&path)).is_err());
        let store = SqliteStore::open_read_only(&session, Some(&pool)).unwrap();
        for db in [store.connection(), store.blobs()] {
            assert!(db.is_readonly(rusqlite::MAIN_DB).unwrap());
            assert_eq!(db.query_row("PRAGMA busy_timeout", [], |r| r.get::<_, u32>(0)).unwrap(), 15_000);
            assert!(db.execute_batch("CREATE TABLE forbidden(id TEXT)").is_err());
        }
        drop(store);
        assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 3);

        let mut writer = SqliteStore::open_with_pool(&session, Some(&pool)).unwrap();
        let b = writer.create_root(None, None).unwrap();
        let reader = SqliteStore::open_read_only(&session, Some(&pool)).unwrap();
        assert!(reader.branch(&b).is_ok());
        writer.enqueue_inbox(&b, "live", false).unwrap();
        assert_eq!(reader.pending_inbox(&b).unwrap()[0].content, "live");
    }

    #[test]
    fn append_commits_or_rolls_back_all_boundary_rows_together() {
        let dir = Temp::new();
        let file = dir.0.join("note");
        fs::write(&file, "before").unwrap();
        let mut store = SqliteStore::in_memory().unwrap();
        let branch = store.create_root_input(WorkspaceInput::Path(dir.0.clone()), None).unwrap();
        let claim = store.record_claim(&branch, "before", &["note".into()]).unwrap();
        fs::write(file, "after").unwrap();
        let tree = store.capture(&dir.0, None, &[]).unwrap();
        let events = || vec![Event::new(EventKind::UserMessage, "boundary", 1)];
        let head = store.append(&branch, events(), Some(WorkspaceRef::new(&tree)), None).unwrap();
        let first = store.enqueue_inbox(&branch, "first", false).unwrap();
        let second = store.enqueue_inbox(&branch, "second", false).unwrap();
        let other = store.create_root(None, None).unwrap();
        let foreign = store.enqueue_inbox(&other, "other", false).unwrap();
        let extras = || AppendExtras {
            receipts: vec![
                ReceiptInput { command: "甲".repeat(4001), exit_code: 0, workspace: None,
                    output: format!("cut{}", "乙".repeat(8192)) },
                ReceiptInput { command: "check".into(), exit_code: 1, workspace: Some("override".into()),
                    output: "error".into() },
            ],
            consume_inbox_ids: vec![first],
            report_claim_ids: vec![claim.clone()],
        };
        let unchanged = |store: &mut SqliteStore| {
            assert_eq!(store.branch(&branch).unwrap().head, head);
            assert_eq!(store.connection().query_row("SELECT count(*) FROM nodes", [], |r| r.get::<_, usize>(0)).unwrap(), 3);
            assert_eq!(store.connection().query_row("SELECT count(*) FROM events", [], |r| r.get::<_, usize>(0)).unwrap(), 1);
            assert!(store.receipts(&branch, None).unwrap().is_empty());
            let messages = store.pending_inbox(&branch).unwrap();
            assert_eq!(messages.iter().map(|m| m.id).collect::<Vec<_>>(), [first, second]);
            assert!(messages.iter().all(|m| !m.consumed));
            let stale = store.stale_claims_mode(&branch, false).unwrap();
            assert_eq!(stale.len(), 1);
            assert_eq!(stale[0].id, claim);
            assert!(!stale[0].reported);
        };
        assert!(store.append_atomic(&"missing".into(), events(), None, None, extras()).is_err());
        store.connection().execute("UPDATE branches SET state='INVALID' WHERE id=?", [&branch]).unwrap();
        assert!(store.append_atomic(&branch, events(), None, None, extras()).is_err());
        store.connection().execute("UPDATE branches SET state='READY' WHERE id=?", [&branch]).unwrap();
        unchanged(&mut store);
        store.connection().execute_batch("CREATE TRIGGER reject BEFORE INSERT ON receipts
            WHEN NEW.exit_code=1 BEGIN SELECT RAISE(ABORT, 'reject receipt'); END").unwrap();
        let error = store.append_atomic(&branch, events(), None, None, extras()).unwrap_err();
        assert!(error.to_string().contains("reject receipt"));
        unchanged(&mut store);
        store.connection().execute_batch("DROP TRIGGER reject").unwrap();
        let mut wrong_branch = extras();
        wrong_branch.consume_inbox_ids.push(foreign);
        assert!(store.append_atomic(&branch, events(), None, None, wrong_branch).is_err());
        assert_eq!(store.pending_inbox(&other).unwrap()[0].id, foreign);
        // Fail after the head, events, receipts, inbox and first claim have changed.
        let mut bad_claim = extras();
        bad_claim.report_claim_ids.push("missing".into());
        assert!(store.append_atomic(&branch, events(), None, None, bad_claim).is_err());
        unchanged(&mut store);

        let (node, ids) = store.append_atomic(&branch, events(), None, None, extras()).unwrap();
        assert_eq!(store.branch(&branch).unwrap().head, node);
        assert_eq!(store.node(&node).unwrap().parent, Some(head));
        let rows = store.receipts(&branch, None).unwrap();
        assert_eq!(ids, rows.iter().map(|r| r.id).collect::<Vec<_>>());
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|r| r.node_id == node));
        assert_eq!(rows[0].command, "甲".repeat(4000));
        assert_eq!(rows[0].output, "乙".repeat(8192));
        assert_eq!(rows[0].workspace.as_ref().unwrap().id, tree);
        assert_eq!(rows[1].workspace.as_ref().unwrap().id, "override");
        assert!(store.stale_claims(&branch).unwrap().is_empty());
        let pending = store.pending_inbox(&branch).unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, second);
    }
}

#[cfg(test)]
mod test_support {
    use super::*;

    pub(crate) struct Temp(pub PathBuf);
    impl Temp {
        pub(crate) fn new() -> Self {
            let path = std::env::temp_dir().join(steward_kernel::new_id("platform-test-"));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
}
