mod blobs;
mod journal;
pub mod maintenance;
mod snapshot;

use std::collections::BTreeMap;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use steward_kernel::{
    Anchor, Branch, BranchId, BranchState, Claim, ClaimId, Event, EventKind, EventStore, Fold,
    FoldId, ForkOptions, InboxId, InboxMessage, Node, NodeId, Receipt, ReceiptId, StoreError,
    WorkspaceRef,
};

pub use snapshot::{
    CHECKPOINT_INTERVAL, COMPRESS_THRESHOLD, ConflictKind, Excerpt, GrepCandidates, MAX_BLOB_BYTES,
    MergeConflict, MergeResult, TreeEntry, TreeStats, capture, changed_files, database_files,
    entries, file_diff, grep_candidates, ignore_patterns, list_files, materialize, merge_trees,
    read_text, tree_diff, tree_stats, workspace_files,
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
}

/// A bare session connection is the legacy, inline snapshot backend.
pub trait SnapshotSource {
    fn session(&self) -> &Connection;
    fn blobs(&self) -> &Connection;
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
        connection.set_transaction_behavior(rusqlite::TransactionBehavior::Immediate);
        if let (Some(path), Some(pool)) = (connection.path().filter(|p| !p.is_empty()), pool_path) {
            journal::distinct_files(Path::new(path), pool)?;
        }
        journal::busy_timeout(&connection)?;
        connection.execute_batch("PRAGMA foreign_keys=ON;")?;
        journal::configure_journal_mode(&connection)?;
        let on_disk = connection.path().is_some_and(|path| !path.is_empty());
        let migration = connection.transaction()?;
        let new_db: bool = migration.query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM sqlite_schema)", [], |r| r.get(0),
        )?;
        migration.execute_batch(SCHEMA)?;
        snapshot::ensure_schema(&migration)?;
        let mode: Option<String> = migration.query_row(
            "SELECT value FROM store_meta WHERE key='blob_storage'", [], |r| r.get(0),
        ).optional()?;
        let pool = match (mode.as_deref(), pool_path) {
            (None, Some(path)) if new_db && on_disk => {
                let pool = blobs::open_pool(path, true)?;
                migration.execute("INSERT INTO store_meta VALUES ('blob_storage','pool.v1')", [])?;
                Some(pool)
            }
            (Some("pool.v1"), Some(path)) => Some(blobs::open_pool(path, false)?),
            (Some("pool.v1"), None) => {
                return Err(StoreError::Backend("pool.v1 session requires --blob-pool <path>".into()).into());
            }
            (None | Some("inline"), _) => None,
            (Some(mode), _) => return Err(StoreError::Backend(format!("unknown blob_storage: {mode}")).into()),
        };
        let has_origin: bool = migration.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('receipts') WHERE name='origin_id')",
            [],
            |row| row.get(0),
        )?;
        if !has_origin {
            migration.execute_batch(
                "ALTER TABLE receipts ADD COLUMN origin_id INTEGER REFERENCES receipts(id)",
            )?;
        }
        // Existing verification locks were created only after a rejected completion.
        let has_warned: bool = migration.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('verification_locks') WHERE name='warned')",
            [], |row| row.get(0),
        )?;
        if !has_warned {
            migration.execute_batch(
                "ALTER TABLE verification_locks ADD COLUMN warned INTEGER NOT NULL DEFAULT 1",
            )?;
        }
        migration.commit()?;
        Ok(Self { connection, pool })
    }

    pub fn create_root_input(
        &mut self,
        input: WorkspaceInput,
        system_prompt: Option<String>,
    ) -> Result<BranchId, SqliteStoreError> {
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
        let transaction = self.connection.transaction()?;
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
                transaction.execute("UPDATE claims SET reported=1 WHERE id=?1", [&id])?;
                stale.push(Claim {
                    id,
                    branch_id: branch.clone(),
                    node_id,
                    text,
                    anchors,
                    reported: true,
                    created_ms,
                });
            }
        }
        transaction.commit()?;
        Ok(stale)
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
        let workspace = workspace.or(self.node(node)?.workspace);
        self.branch(branch)?;
        let command: String = command.chars().take(4000).collect();
        let chars: Vec<char> = output.chars().collect();
        let output = chars[chars.len().saturating_sub(8192)..]
            .iter()
            .collect::<String>();
        self.connection.execute("INSERT INTO receipts(branch_id,node_id,command,exit_code,workspace_id,output,created_ms) VALUES (?1,?2,?3,?4,?5,?6,?7)", params![branch,node,command,exit_code,workspace.map(|value| value.id),output,now_ms()])?;
        Ok(self.connection.last_insert_rowid())
    }
    pub fn receipts(
        &self,
        branch: &BranchId,
        limit: Option<usize>,
    ) -> Result<Vec<Receipt>, SqliteStoreError> {
        let mut statement = self.connection.prepare(
            "SELECT r.id,r.node_id,r.command,r.exit_code,r.workspace_id,r.output,r.created_ms,
                    coalesce(origin.id,r.id),coalesce(origin.branch_id,r.branch_id)
             FROM (SELECT * FROM receipts WHERE branch_id=?1 ORDER BY id DESC LIMIT ?2) r
             LEFT JOIN receipts origin ON origin.id=r.origin_id ORDER BY r.id ASC",
        )?;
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
        Ok(self
            .connection
            .query_row(
                "SELECT baseline_tree_id, commands, warned FROM verification_locks WHERE branch_id=?1",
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
        self.connection.execute(
            "INSERT INTO verification_locks(branch_id,baseline_tree_id,commands,warned) VALUES (?1,?2,?3,?4)
             ON CONFLICT(branch_id) DO UPDATE SET warned=MAX(warned,excluded.warned),
             commands=CASE WHEN commands='[]' THEN excluded.commands ELSE commands END",
            params![branch, baseline, commands, warned],
        )?;
        Ok(())
    }

    pub fn clear_verification(&mut self, branch: &BranchId) -> Result<(), SqliteStoreError> {
        self.connection.execute(
            "DELETE FROM verification_locks WHERE branch_id=?1",
            [branch],
        )?;
        Ok(())
    }

    pub fn race_base(&self, tree: &str) -> Result<String, SqliteStoreError> {
        Ok(snapshot::without_venv(&self.connection, tree)?)
    }

    pub fn enqueue_inbox(
        &mut self,
        branch: &BranchId,
        content: &str,
        supersedes: bool,
    ) -> Result<InboxId, SqliteStoreError> {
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
    pub fn consume_inbox(
        &mut self,
        branch: &BranchId,
    ) -> Result<Vec<InboxMessage>, SqliteStoreError> {
        self.branch(branch)?;
        let transaction = self.connection.transaction()?;
        let mut statement = transaction.prepare("SELECT id,content,supersedes,created_ms FROM inbox WHERE branch_id=?1 AND consumed=0 ORDER BY id ASC")?;
        let rows: Vec<(i64, String, i64, i64)> = statement
            .query_map([branch], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })?
            .collect::<Result<_, _>>()?;
        drop(statement);
        transaction.execute(
            "UPDATE inbox SET consumed=1 WHERE branch_id=?1 AND consumed=0",
            [branch],
        )?;
        transaction.commit()?;
        Ok(rows
            .into_iter()
            .map(|row| InboxMessage {
                id: row.0,
                branch_id: branch.clone(),
                content: row.1,
                supersedes: row.2 != 0,
                consumed: true,
                created_ms: row.3,
            })
            .collect())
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

    pub fn capture(
        &mut self,
        workspace: &Path,
        base_tree_id: Option<&str>,
        protected: &[PathBuf],
    ) -> Result<String, SqliteStoreError> {
        Ok(snapshot::capture_with_pool(
            &mut self.connection,
            self.pool.as_mut(),
            workspace,
            base_tree_id,
            protected,
        )?)
    }

    pub fn merge_trees(
        &mut self,
        base_tree: &str,
        slices: &[(usize, String)],
    ) -> Result<MergeResult, SqliteStoreError> {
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
            Transaction::new_unchecked(&self.connection, rusqlite::TransactionBehavior::Deferred)?;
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
        if events.is_empty() {
            return Err(StoreError::EmptyEvents.into());
        }
        let transaction = self.connection.transaction()?;
        let (parent, inherited): (String, Option<String>) = transaction.query_row("SELECT n.id,n.workspace_id FROM branches b JOIN nodes n ON n.id=b.head_id WHERE b.id=?1", [branch], |row| Ok((row.get(0)?,row.get(1)?))).optional()?.ok_or_else(|| StoreError::UnknownBranch(branch.clone()))?;
        let node_id = steward_kernel::new_id("n");
        transaction.execute("INSERT INTO nodes(id,parent,workspace_id,supersedes,created_ms) VALUES (?1,?2,?3,?4,?5)", params![node_id,parent,workspace.map(|w| w.id).or(inherited),supersedes,now_ms()])?;
        Self::insert_node_events(&transaction, &node_id, &events)?;
        transaction.execute(
            "UPDATE branches SET head_id=?1 WHERE id=?2",
            params![node_id, branch],
        )?;
        transaction.commit()?;
        Ok(node_id)
    }
    fn set_state(&mut self, branch: &BranchId, state: BranchState) -> Result<(), Self::Error> {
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
    if !value.len().is_multiple_of(2) {
        return Err(StoreError::Backend("invalid hex".to_owned()));
    }
    value
        .as_bytes()
        .chunks_exact(2)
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
