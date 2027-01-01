mod media;

use std::collections::{HashMap, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use base64::{Engine, prelude::BASE64_STANDARD};
use serde::{Deserialize, Serialize};
use steward_kernel::symbols::{self, Language, SCANNER_VERSION, ScanConfidence, SymbolFact, SymbolScan};
use steward_kernel::{BranchState, Event, EventKind, EventStore, WorkspaceRef};
use steward_kernel_sqlite::{
    AppendExtras, ConflictKind, MAX_BLOB_BYTES, MergeConflict, ReceiptInput, SqliteStore,
    SqliteStoreError, TreeEntry, changed_files, clone_tree_cow, diff_batch, entries, file_diff,
    list_files, materialize, materialize_scratch, materialize_strict, prepare_overlay_scratch,
    read_bytes, read_text, tree_diff, tree_stats,
};

#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Request {
    #[cfg(test)]
    Panic,
    Ping,
    CreateRoot {
        workspace: Option<String>,
        workspace_dir: Option<String>,
        workspace_ref: Option<String>,
        system_prompt: Option<String>,
    },
    Append {
        branch: String,
        events: Vec<WireEvent>,
        workspace: Option<String>,
        supersedes: Option<String>,
        #[serde(default)]
        receipts: Vec<WireReceipt>,
        #[serde(default)]
        consume_inbox_ids: Vec<i64>,
        #[serde(default)]
        report_claim_ids: Vec<WireClaimId>,
    },
    Fork {
        node: String,
        source_branch: Option<String>,
        carry_history: bool,
        workspace_dir: Option<String>,
        system_prompt: Option<String>,
    },
    ForkInPlace {
        node: String,
        source_branch: Option<String>,
        carry_history: bool,
        workspace_root: String,
        system_prompt: Option<String>,
        workspace: Option<String>,
    },
    VerificationLock {
        branch: String,
    },
    RequireVerification {
        branch: String,
        baseline: Option<String>,
        #[serde(default)]
        commands: Vec<String>,
        warned: Option<bool>,
    },
    ClearVerification {
        branch: String,
    },
    RaceBase {
        tree_id: String,
    },
    Branch {
        branch: String,
    },
    Branches,
    Node {
        node: String,
    },
    BranchAt {
        node: String,
    },
    RootWorkspace {
        branch: String,
    },
    RawChain {
        branch: String,
    },
    Projection {
        branch: String,
    },
    YoungEvents {
        branch: String,
    },
    SetState {
        branch: String,
        state: String,
    },
    RecordFold {
        branch: String,
        checkpoint_node: String,
        workspace: Option<String>,
        receipt: String,
    },
    Folds {
        branch: String,
    },
    RecordClaim {
        branch: String,
        text: String,
        paths: Vec<String>,
    },
    StaleClaims {
        branch: String,
        mark_reported: Option<bool>,
    },
    RecordReceipt {
        branch: String,
        node: String,
        command: String,
        exit_code: i32,
        workspace: Option<String>,
        output: String,
    },
    Receipts {
        branch: String,
        limit: Option<usize>,
    },
    EnqueueInbox {
        branch: String,
        content: String,
        supersedes: bool,
    },
    PendingInbox {
        branch: String,
    },
    ConsumeInbox {
        branch: String,
    },
    Capture {
        workspace_dir: String,
        base_tree_id: Option<String>,
        #[serde(default)]
        protected: Vec<String>,
    },
    MergeTrees {
        base_tree: String,
        slices: Vec<MergeSlice>,
    },
    WorkspaceFiles {
        workspace_dir: PathBuf,
        #[serde(default)]
        protected: Vec<PathBuf>,
    },
    IgnorePatterns {
        workspace_dir: PathBuf,
    },
    IsIgnored {
        relative: String,
        patterns: Vec<String>,
        is_dir: bool,
    },
    DatabaseFiles,
    ListFiles {
        tree_id: String,
    },
    Entries {
        tree_id: String,
    },
    ReadText {
        tree_id: String,
        path: String,
    },
    ReadBytes {
        tree_id: String,
        path: String,
        max_bytes: Option<u64>,
    },
    PutBlob { data_b64: String },
    ReadBlob { sha256: String },
    MissingBlobs { sha256: Vec<String> },
    TreeSymbols {
        tree_id: String,
        paths: Vec<String>,
    },
    TreeSymbolImpact {
        base_tree_id: Option<String>,
        target_tree_id: String,
        review_diff_sha256: Option<String>,
        max_bytes: Option<u64>,
        max_files: Option<usize>,
        max_items: Option<usize>,
        max_references: Option<usize>,
    },
    InspectMedia(media::ImageRequest),
    InspectAudio(media::AudioRequest),
    ComposeContactSheet {
        frames: Vec<media::FrameInput>,
        max_edge: Option<u32>,
    },
    GrepCandidates {
        tree_id: String,
        #[serde(default)]
        paths: Vec<String>,
        #[serde(default)]
        literals: Vec<String>,
        max_bytes: Option<u64>,
    },
    ChangedFiles {
        base_tree: Option<String>,
        head_tree: Option<String>,
    },
    DiffBatch {
        base_tree: Option<String>,
        head_tree: Option<String>,
        #[serde(default)]
        paths: Vec<String>,
        max_files: Option<usize>,
        max_bytes: Option<usize>,
        max_file_bytes: Option<usize>,
    },
    FileDiff {
        base_tree: Option<String>,
        head_tree: Option<String>,
        path: String,
    },
    TreeDiff {
        base_tree: Option<String>,
        head_tree: Option<String>,
    },
    MaterializeScratch {
        tree_id: String,
        #[serde(default)]
        targets: Vec<PathBuf>,
        #[serde(default)]
        strict_external: bool,
        #[serde(default)]
        overlay: Option<WireOverlayPrep>,
    },
    PrepareOverlayScratch {
        tree_id: String,
        lower_tree_id: String,
        lower_workspace: PathBuf,
        uppers: Vec<PathBuf>,
        #[serde(default)]
        hide_paths: Vec<String>,
        #[serde(default)]
        strict_external: bool,
    },
    RegisterOverlays {
        base_tree_id: String,
        mounts: Vec<WireOverlayMount>,
    },
    UnregisterOverlays {
        workspaces: Vec<PathBuf>,
    },
    CloneTreeCow {
        source: PathBuf,
        target: PathBuf,
    },
    Materialize {
        tree_id: String,
        target: String,
        #[serde(default)]
        paths: Vec<String>,
        #[serde(default)]
        strict_external: bool,
    },
    TreeStats,
}

#[derive(Debug, Deserialize)]
pub struct MergeSlice {
    pub slice: usize,
    pub tree_id: String,
}

#[derive(Debug, Deserialize)]
pub struct WireOverlayPrep {
    pub lower_tree_id: String,
    pub lower_workspace: PathBuf,
    pub uppers: Vec<PathBuf>,
    #[serde(default)]
    pub hide_paths: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct WireOverlayMount {
    pub workspace: PathBuf,
    pub upper_dir: PathBuf,
}

#[derive(Debug, Deserialize)]
pub struct WireReceipt {
    pub command: String,
    pub exit_code: i32,
    pub workspace: Option<String>,
    pub output: String,
}

// Kernel claims use opaque text IDs. Numeric wire IDs also bind as SQLite TEXT.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum WireClaimId {
    Text(String),
    Integer(i64),
}

#[derive(Debug, Deserialize)]
pub struct WireEvent {
    pub kind: String,
    pub payload: String,
    #[serde(default = "default_version")]
    pub version: u16,
    pub created_ms: i64,
}

#[derive(Debug, Serialize)]
pub struct Response {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

pub struct Bridge {
    store: SqliteStore,
    symbols: SymbolCache,
}

impl Bridge {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, SqliteStoreError> {
        Self::open_with_pool(path, None)
    }
    pub fn open_with_pool(
        path: impl AsRef<Path>,
        pool: Option<&Path>,
    ) -> Result<Self, SqliteStoreError> {
        Ok(Self {
            store: SqliteStore::open_with_pool(path, pool)?,
            symbols: SymbolCache::default(),
        })
    }
    pub fn open_read_only(path: impl AsRef<Path>, pool: Option<&Path>) -> Result<Self, SqliteStoreError> {
        Ok(Self {
            store: SqliteStore::open_read_only(path, pool)?,
            symbols: SymbolCache::default(),
        })
    }
    pub fn handle_json(&mut self, line: &str) -> Response {
        let result = serde_json::from_str(line)
            .map_err(|error| format!("invalid request: {error}"))
            .and_then(|request| {
                catch_unwind(AssertUnwindSafe(|| self.handle(request)))
                    .map_err(|_| "kernel request panicked".to_owned())?
            });
        match result {
            Ok(result) => Response {
                ok: true,
                result: Some(result),
                error: None,
            },
            Err(error) => Response {
                ok: false,
                result: None,
                error: Some(error),
            },
        }
    }

    pub fn handle(&mut self, request: Request) -> Result<serde_json::Value, String> {
        match request {
            #[cfg(test)]
            Request::Panic => panic!("forced handler panic"),
            Request::Ping => Ok(serde_json::json!({"service":"steward-kernel","version":1})),
            Request::CreateRoot {
                workspace,
                workspace_dir,
                workspace_ref,
                system_prompt,
            } => {
                let input = if let Some(path) = workspace_dir.or_else(|| {
                    workspace
                        .as_ref()
                        .filter(|value| PathBuf::from(value).is_dir())
                        .cloned()
                }) {
                    steward_kernel_sqlite::WorkspaceInput::Path(path.into())
                } else if let Some(reference) = workspace_ref.or(workspace) {
                    steward_kernel_sqlite::WorkspaceInput::Ref(WorkspaceRef::new(reference))
                } else {
                    steward_kernel_sqlite::WorkspaceInput::None
                };
                Ok(
                    serde_json::json!({"branch": self.store.create_root_input(input, system_prompt).map_err(display_error)?}),
                )
            }
            Request::Append {
                branch,
                events,
                workspace,
                supersedes,
                receipts,
                consume_inbox_ids,
                report_claim_ids,
            } => {
                let events = events.into_iter().map(Event::from).collect();
                let extras = AppendExtras {
                    receipts: receipts.into_iter().map(|r| ReceiptInput {
                        command: r.command, exit_code: r.exit_code, workspace: r.workspace, output: r.output,
                    }).collect(),
                    consume_inbox_ids,
                    report_claim_ids: report_claim_ids.into_iter().map(|id| match id {
                        WireClaimId::Text(id) => id,
                        WireClaimId::Integer(id) => id.to_string(),
                    }).collect(),
                };
                let (node, receipt_ids) = self
                    .store
                    .append_atomic(
                        &branch,
                        events,
                        workspace.map(WorkspaceRef::new),
                        supersedes,
                        extras,
                    )
                    .map_err(display_error)?;
                let mut result = serde_json::json!({"node": node});
                if !receipt_ids.is_empty() {
                    result["receipt_ids"] = receipt_ids.into();
                }
                Ok(result)
            }
            Request::Fork {
                node,
                source_branch,
                carry_history,
                workspace_dir,
                system_prompt,
            } => {
                let branch = self.store.fork_with_workspace(
                    &node,
                    workspace_dir.as_deref().map(std::path::Path::new),
                    system_prompt,
                    carry_history,
                    source_branch.as_deref(),
                );
                Ok(serde_json::json!({"branch": branch.map_err(display_error)?}))
            }
            Request::ForkInPlace {
                node,
                source_branch,
                carry_history,
                workspace_root,
                system_prompt,
                workspace,
            } => {
                let branch = self.store.fork_in_place_with_snapshot(
                    &node,
                    std::path::Path::new(&workspace_root),
                    system_prompt,
                    carry_history,
                    workspace.map(WorkspaceRef::new),
                    source_branch.as_deref(),
                );
                Ok(serde_json::json!({"branch": branch.map_err(display_error)?}))
            }
            Request::VerificationLock { branch } => {
                let lock = self
                    .store
                    .verification_lock(&branch)
                    .map_err(display_error)?;
                match lock {
                    Some((baseline, encoded, warned)) => {
                        let commands: Vec<String> =
                            serde_json::from_str(&encoded).map_err(display_error)?;
                        Ok(
                            serde_json::json!({"required":true,"baseline":baseline,"commands":commands,"warned":warned}),
                        )
                    }
                    None => Ok(serde_json::json!({"required":false,"commands":[]})),
                }
            }
            Request::RequireVerification {
                branch,
                baseline,
                commands,
                warned,
            } => {
                self.store
                    .require_verification(
                        &branch,
                        baseline.as_deref(),
                        &serde_json::to_string(&commands).map_err(display_error)?,
                        warned.unwrap_or(true),
                    )
                    .map_err(display_error)?;
                Ok(serde_json::json!({}))
            }
            Request::ClearVerification { branch } => {
                self.store
                    .clear_verification(&branch)
                    .map_err(display_error)?;
                Ok(serde_json::json!({}))
            }
            Request::RaceBase { tree_id } => Ok(
                serde_json::json!({"tree_id": self.store.race_base(&tree_id).map_err(display_error)?}),
            ),
            Request::Branch { branch } => Ok(wire_branch(
                &self.store.branch(&branch).map_err(display_error)?,
            )),
            Request::Branches => Ok(serde_json::json!({
                "branches": self.store.branches().map_err(display_error)?
                    .iter()
                    .map(wire_branch)
                    .collect::<Vec<_>>()
            })),
            Request::Node { node } => {
                Ok(wire_node(&self.store.node(&node).map_err(display_error)?))
            }
            Request::BranchAt { node } => Ok(wire_branch(
                &self.store.branch_at(&node).map_err(display_error)?,
            )),
            Request::RootWorkspace { branch } => Ok(
                serde_json::json!({"workspace": self.store.root_workspace(&branch).map_err(display_error)?.map(|value| value.id)}),
            ),
            Request::RawChain { branch } => Ok(
                serde_json::json!({"nodes": self.store.raw_chain(&branch).map_err(display_error)?.iter().map(wire_node).collect::<Vec<_>>() }),
            ),
            Request::Projection { branch } => Ok(
                serde_json::json!({"events": self.store.projection(&branch).map_err(display_error)?.iter().map(wire_event).collect::<Vec<_>>() }),
            ),
            Request::YoungEvents { branch } => Ok(
                serde_json::json!({"events": self.store.young_events(&branch).map_err(display_error)?.iter().map(|(node,event)| serde_json::json!({"node_id":node,"event":wire_event(event)})).collect::<Vec<_>>() }),
            ),
            Request::SetState { branch, state } => {
                let state = BranchState::from_name(&state).map_err(display_error)?;
                self.store
                    .set_state(&branch, state)
                    .map_err(display_error)?;
                Ok(serde_json::json!({"state":state.as_str()}))
            }
            Request::RecordFold {
                branch,
                checkpoint_node,
                workspace,
                receipt,
            } => Ok(
                serde_json::json!({"fold_id": self.store.record_fold(&branch, &checkpoint_node, workspace.map(WorkspaceRef::new), receipt).map_err(display_error)?}),
            ),
            Request::Folds { branch } => Ok(
                serde_json::json!({"folds": self.store.folds(&branch).map_err(display_error)?.iter().map(wire_fold).collect::<Vec<_>>() }),
            ),
            Request::RecordClaim {
                branch,
                text,
                paths,
            } => Ok(
                serde_json::json!({"claim_id": self.store.record_claim(&branch, &text, &paths).map_err(display_error)?}),
            ),
            Request::StaleClaims { branch, mark_reported } => Ok(
                serde_json::json!({"claims": self.store.stale_claims_mode(&branch, mark_reported.unwrap_or(true)).map_err(display_error)?.iter().map(wire_claim).collect::<Vec<_>>() }),
            ),
            Request::RecordReceipt {
                branch,
                node,
                command,
                exit_code,
                workspace,
                output,
            } => Ok(
                serde_json::json!({"receipt_id": self.store.record_receipt(&branch, &node, &command, exit_code, workspace.map(WorkspaceRef::new), &output).map_err(display_error)?}),
            ),
            Request::Receipts { branch, limit } => Ok(
                serde_json::json!({"receipts": self.store.receipts(&branch, limit).map_err(display_error)?.iter().map(wire_receipt).collect::<Vec<_>>() }),
            ),
            Request::EnqueueInbox {
                branch,
                content,
                supersedes,
            } => Ok(
                serde_json::json!({"inbox_id": self.store.enqueue_inbox(&branch, &content, supersedes).map_err(display_error)?}),
            ),
            Request::PendingInbox { branch } => Ok(
                serde_json::json!({"messages": self.store.pending_inbox(&branch).map_err(display_error)?.iter().map(wire_inbox).collect::<Vec<_>>() }),
            ),
            Request::ConsumeInbox { branch } => Ok(
                serde_json::json!({"messages": self.store.consume_inbox(&branch).map_err(display_error)?.iter().map(wire_inbox).collect::<Vec<_>>() }),
            ),
            Request::Capture {
                workspace_dir,
                base_tree_id,
                protected,
            } => {
                let protected = protected.into_iter().map(PathBuf::from).collect::<Vec<_>>();
                let path = PathBuf::from(workspace_dir);
                Ok(
                    serde_json::json!({"tree_id": self.store.capture(&path, base_tree_id.as_deref(), &protected).map_err(display_error)?}),
                )
            }
            Request::MergeTrees { base_tree, slices } => {
                let slices: Vec<_> = slices.into_iter().map(|s| (s.slice, s.tree_id)).collect();
                let result = self
                    .store
                    .merge_trees(&base_tree, &slices)
                    .map_err(display_error)?;
                Ok(serde_json::json!({
                    "tree_id": result.tree_id,
                    "merged_files": result.merged_files,
                    "conflicts": result.conflicts.iter().map(wire_conflict).collect::<Vec<_>>(),
                    "approximate_files": result.approximate_files,
                }))
            }
            Request::WorkspaceFiles {
                workspace_dir,
                mut protected,
            } => {
                protected.extend(self.store.database_files().map_err(display_error)?);
                Ok(serde_json::json!({"files": steward_kernel_sqlite::workspace_files(self.store.connection(), &workspace_dir, &protected).map_err(display_error)?}))
            }
            Request::IgnorePatterns { workspace_dir } => Ok(serde_json::json!(
                steward_kernel_sqlite::ignore_patterns(&workspace_dir).map_err(display_error)?
            )),
            Request::IsIgnored {
                relative,
                patterns,
                is_dir,
            } => Ok(serde_json::json!(steward_kernel::is_ignored(
                &relative,
                &steward_kernel::parse_rules(patterns),
                is_dir
            ))),
            Request::DatabaseFiles => Ok(
                serde_json::json!({"files": self.store.database_files().map_err(display_error)?}),
            ),
            Request::ListFiles { tree_id } => Ok(
                serde_json::json!({"files": list_files(self.store.connection(), &tree_id).map_err(display_error)?}),
            ),
            Request::Entries { tree_id } => Ok(
                serde_json::json!({"entries": entries(self.store.connection(), &tree_id).map_err(display_error)?.iter().map(wire_entry).collect::<Vec<_>>() }),
            ),
            Request::ReadText { tree_id, path } => Ok(
                serde_json::json!({"text": read_text(&self.store, &tree_id, &path).map_err(display_error)?}),
            ),
            Request::ReadBytes { tree_id, path, max_bytes } => {
                let (size, bytes) = read_bytes(&self.store, &tree_id, &path, max_bytes).map_err(display_error)?;
                Ok(serde_json::json!({"size":size, "external":bytes.is_none(),
                    "data_b64":BASE64_STANDARD.encode(bytes.unwrap_or_default())}))
            }
            Request::PutBlob { data_b64 } => {
                let bytes = BASE64_STANDARD.decode(data_b64).map_err(display_error)?;
                let size = bytes.len();
                let hash = self.store.put_blob(bytes).map_err(display_error)?;
                Ok(serde_json::json!({"size":size, "sha256":hash}))
            }
            Request::ReadBlob { sha256 } => {
                let bytes = self.store.read_blob(&sha256).map_err(display_error)?;
                Ok(serde_json::json!({"size":bytes.len(), "data_b64":BASE64_STANDARD.encode(bytes)}))
            }
            Request::MissingBlobs { sha256 } => Ok(serde_json::json!({
                "missing": self.store.missing_blobs(sha256).map_err(display_error)?
            })),
            Request::TreeSymbols { tree_id, paths } => self.tree_symbols(&tree_id, paths),
            Request::TreeSymbolImpact {
                base_tree_id, target_tree_id, review_diff_sha256,
                max_bytes, max_files, max_items, max_references,
            } => {
                let base = match (base_tree_id, review_diff_sha256) {
                    (Some(base), None) => base,
                    (None, Some(hash)) => {
                        let Some(base) = self.symbols.review_base(&target_tree_id, &hash) else {
                            return Ok(serde_json::json!({"changes": [], "truncated": true}));
                        };
                        base
                    }
                    _ => return Err("expected base_tree_id or review_diff_sha256".into()),
                };
                self.tree_symbol_impact(&base, &target_tree_id, ImpactBudget {
                    bytes: max_bytes.unwrap_or(SCAN_BYTES).min(SCAN_BYTES),
                    files: max_files.unwrap_or(2000).min(2000),
                    items: max_items.unwrap_or(128).min(128),
                    references: max_references.unwrap_or(16).min(16),
                    truncated: false,
                })
            }
            Request::InspectMedia(input) => media::visual::inspect(input)?.store(&mut self.store),
            Request::InspectAudio(input) => media::audio::inspect(input)?.store(&mut self.store),
            Request::ComposeContactSheet { frames, max_edge } => {
                media::visual::compose(frames, max_edge)?.store(&mut self.store)
            }
            Request::GrepCandidates {
                tree_id,
                paths,
                literals,
                max_bytes,
            } => {
                let result = self
                    .store
                    .grep_candidates(&tree_id, &paths, &literals, max_bytes)
                    .map_err(display_error)?;
                Ok(serde_json::json!({"blobs": result.blobs, "files": result.files}))
            }
            Request::ChangedFiles {
                base_tree,
                head_tree,
            } => Ok(
                serde_json::json!({"files": changed_files(self.store.connection(), base_tree.as_deref(), head_tree.as_deref()).map_err(display_error)?}),
            ),
            Request::DiffBatch {
                base_tree,
                head_tree,
                paths,
                max_files,
                max_bytes,
                max_file_bytes,
            } => {
                let batch = diff_batch(
                    &self.store,
                    base_tree.as_deref(),
                    head_tree.as_deref(),
                    &paths,
                    max_files,
                    max_bytes,
                    max_file_bytes,
                )
                .map_err(display_error)?;
                // A history-free review projection has the candidate and the
                // rendered patch, not the author's chosen baseline. Remember
                // only the provenance of complete bounded diffs, never text.
                if let (Some(base), Some(target)) = (base_tree, head_tree)
                    && paths.is_empty() && max_bytes.is_some() && max_file_bytes.is_some()
                    && !batch.entries.is_empty() && !batch.truncated
                    && batch.entries.iter().all(|e| !e.truncated)
                {
                    let mut digest = steward_kernel::Sha256::new();
                    for entry in &batch.entries {
                        digest.update(entry.diff.as_bytes());
                    }
                    if self.symbols.diffs.len() == 16 {
                        self.symbols.diffs.pop_front();
                    }
                    self.symbols.diffs.push_back((target, digest.finalize_hex(), base));
                }
                let mut result = serde_json::json!({
                    "changed_files": batch.changed_files, "truncated": batch.truncated,
                });
                result["entries"] = batch.entries.into_iter().map(|entry| {
                    serde_json::json!({"path": entry.path, "diff": entry.diff, "truncated": entry.truncated})
                }).collect();
                Ok(result)
            }
            Request::FileDiff {
                base_tree,
                head_tree,
                path,
            } => Ok(
                serde_json::json!({"diff": file_diff(&self.store, base_tree.as_deref(), head_tree.as_deref(), &path).map_err(display_error)?}),
            ),
            Request::TreeDiff {
                base_tree,
                head_tree,
            } => Ok(
                serde_json::json!({"diff": tree_diff(&self.store, base_tree.as_deref(), head_tree.as_deref()).map_err(display_error)?}),
            ),
            Request::MaterializeScratch {
                tree_id,
                targets,
                strict_external,
                overlay,
            } => {
                self.store.ensure_writable().map_err(display_error)?;
                if let Some(ovl) = overlay {
                    let prep = prepare_overlay_scratch(
                        &self.store,
                        &tree_id,
                        &ovl.lower_tree_id,
                        &ovl.lower_workspace,
                        &ovl.uppers,
                        &ovl.hide_paths,
                        strict_external,
                    );
                    if prep.is_err() {
                        self.store.clear_tree_cache();
                    }
                    let (paths, whiteouts, complete) = prep.map_err(display_error)?;
                    Ok(serde_json::json!({"paths": paths, "whiteouts": whiteouts, "complete": complete}))
                } else {
                    let paths = materialize_scratch(&self.store, &tree_id, &targets, strict_external)
                        .map_err(display_error)?;
                    Ok(serde_json::json!({"paths": paths}))
                }
            }
            Request::PrepareOverlayScratch {
                tree_id,
                lower_tree_id,
                lower_workspace,
                uppers,
                hide_paths,
                strict_external,
            } => {
                self.store.ensure_writable().map_err(display_error)?;
                let prep = prepare_overlay_scratch(
                    &self.store,
                    &tree_id,
                    &lower_tree_id,
                    &lower_workspace,
                    &uppers,
                    &hide_paths,
                    strict_external,
                );
                if prep.is_err() {
                    self.store.clear_tree_cache();
                }
                let (paths, whiteouts, complete) = prep.map_err(display_error)?;
                Ok(serde_json::json!({"paths": paths, "whiteouts": whiteouts, "complete": complete}))
            }
            Request::RegisterOverlays { base_tree_id, mounts } => {
                self.store.ensure_writable().map_err(display_error)?;
                let pairs: Vec<(PathBuf, PathBuf)> = mounts
                    .into_iter()
                    .map(|m| (m.workspace, m.upper_dir))
                    .collect();
                self.store
                    .register_overlays_batch(base_tree_id, &pairs)
                    .map_err(display_error)?;
                Ok(serde_json::json!({}))
            }
            Request::UnregisterOverlays { workspaces } => {
                self.store.unregister_overlays(&workspaces);
                Ok(serde_json::json!({}))
            }
            Request::CloneTreeCow { source, target } => {
                self.store.ensure_writable().map_err(display_error)?;
                clone_tree_cow(&source, &target).map_err(display_error)?;
                Ok(serde_json::json!({}))
            }
            Request::Materialize {
                tree_id,
                target,
                paths,
                strict_external,
            } => {
                self.store.ensure_writable().map_err(display_error)?;
                let path = PathBuf::from(target);
                let written = if strict_external {
                    materialize_strict(&self.store, &tree_id, &path, &paths)
                } else {
                    materialize(&self.store, &tree_id, &path, &paths)
                };
                Ok(serde_json::json!({"paths": written.map_err(display_error)?}))
            }
            Request::TreeStats => {
                let stats = tree_stats(&self.store).map_err(display_error)?;
                Ok(
                    serde_json::json!({"trees":stats.trees,"tree_json_bytes":stats.tree_json_bytes,"keyframes":stats.keyframes,"deltas":stats.deltas,"keyframe_bytes":stats.keyframe_bytes,"delta_bytes":stats.delta_bytes,"blobs":stats.blobs,"blob_bytes":stats.blob_bytes,"stored_bytes":stats.stored_bytes,"cached_paths":stats.cached_paths,"cached_workspaces":stats.cached_workspaces}),
                )
            }
        }
    }
}

const SCAN_BYTES: u64 = 32 * 1024 * 1024;
const CACHE_BYTES: usize = 64 * 1024 * 1024;
const CACHE_ENTRIES: usize = 4096;
type ScanKey = (String, Language, u32);

#[derive(Default)]
struct SymbolCache {
    scans: HashMap<ScanKey, Arc<SymbolScan>>,
    fifo: VecDeque<(ScanKey, usize)>,
    bytes: usize,
    diffs: VecDeque<(String, String, String)>,
}

impl SymbolCache {
    fn review_base(&self, target: &str, hash: &str) -> Option<String> {
        let mut matches = self.diffs.iter().filter(|(t, h, _)| t == target && h == hash);
        let base = &matches.next()?.2;
        matches.all(|(_, _, other)| other == base).then(|| base.clone())
    }

    fn insert(&mut self, key: ScanKey, scan: Arc<SymbolScan>) {
        // Counting files alone lets a few token-dense blobs dominate memory.
        let bytes = scan.identifiers.capacity() * size_of::<symbols::Identifier>()
            + scan.identifiers.iter().map(|i| i.name.len()).sum::<usize>()
            + scan.symbols.capacity() * size_of::<SymbolFact>()
            + scan.symbols.iter().map(|s| {
                s.name.capacity() + s.signature.capacity() + s.parent.as_ref().map_or(0, String::capacity)
            }).sum::<usize>();
        if bytes > CACHE_BYTES {
            return;
        }
        while self.fifo.len() >= CACHE_ENTRIES || self.bytes + bytes > CACHE_BYTES {
            let Some((old, size)) = self.fifo.pop_front() else { break };
            self.scans.remove(&old);
            self.bytes -= size;
        }
        self.bytes += bytes;
        self.fifo.push_back((key.clone(), bytes));
        self.scans.insert(key, scan);
    }
}

struct ImpactBudget {
    bytes: u64,
    files: usize,
    items: usize,
    references: usize,
    truncated: bool,
}

impl ImpactBudget {
    // Charge logical source bytes even on a cache hit so results don't depend
    // on which other trees this bridge has seen.
    fn admit(&mut self, bytes: u64) -> bool {
        if self.files == 0 || bytes > self.bytes {
            self.truncated = true;
            return false;
        }
        self.files -= 1;
        self.bytes -= bytes;
        true
    }
}

#[derive(Serialize)]
struct Reference<'a> {
    path: &'a str,
    line: usize,
}

#[derive(Serialize)]
struct SymbolChange<'a> {
    path: &'a str,
    change: &'static str,
    kind: &'static str,
    parent: Option<String>,
    name: String,
    before: String,
    after: Option<String>,
    references: Vec<Reference<'a>>,
}

type SymbolKey<'a> = (&'static str, Option<&'a str>, &'a str);

fn symbol_key(s: &SymbolFact) -> SymbolKey<'_> {
    (s.kind, s.parent.as_deref(), &s.name)
}

fn signatures(facts: &[SymbolFact]) -> HashMap<SymbolKey<'_>, Option<&str>> {
    // Overloads or repeated local names have no unique lexical pairing.
    let mut index = HashMap::new();
    for fact in facts {
        index.entry(symbol_key(fact)).and_modify(|v| *v = None).or_insert(Some(fact.signature.as_str()));
    }
    index
}

fn inline(entry: &TreeEntry) -> bool {
    !entry.external && entry.size <= MAX_BLOB_BYTES
}

impl Bridge {
    fn scan_entry(&mut self, entry: &TreeEntry, lang: Language) -> Result<(Arc<SymbolScan>, bool), String> {
        // Availability is path/tree metadata, not a property of the digest.
        if !inline(entry) || lang == Language::Unknown {
            return Ok((Arc::new(symbols::scan(&[], Language::Unknown)), false));
        }
        let key = (entry.sha256.clone(), lang, SCANNER_VERSION);
        if let Some(scan) = self.symbols.scans.get(&key) {
            return Ok((Arc::clone(scan), true));
        }
        let bytes = self.store.read_blob(&entry.sha256).map_err(display_error)?;
        if bytes.len() as u64 != entry.size {
            return Err(format!("snapshot blob size mismatch: {}", entry.path));
        }
        let scan = Arc::new(symbols::scan(&bytes, lang));
        self.symbols.insert(key, Arc::clone(&scan));
        Ok((scan, false))
    }

    fn tree_symbols(&mut self, tree: &str, paths: Vec<String>) -> Result<serde_json::Value, String> {
        if paths.len() > CACHE_ENTRIES {
            return Err("tree_symbols accepts at most 4096 paths".into());
        }
        let tree = entries(self.store.connection(), tree).map_err(display_error)?;
        let mut files = Vec::new();
        let mut hits = 0;
        let mut bytes = SCAN_BYTES;
        let mut facts = 0;
        for path in paths {
            let path = steward_kernel::normalise_path(&path)?;
            let i = tree.binary_search_by(|e| e.path.cmp(&path))
                .map_err(|_| format!("path not in snapshot: {path}"))?;
            let entry = &tree[i];
            let lang = Language::from_path(&path);
            if inline(entry) && lang != Language::Unknown {
                bytes = bytes.checked_sub(entry.size).ok_or("tree_symbols exceeds source byte limit")?;
            }
            let (scan, hit) = self.scan_entry(entry, lang)?;
            hits += usize::from(hit);
            facts += scan.symbols.len();
            if facts > 65_536 {
                return Err("tree_symbols exceeds symbol limit".into());
            }
            let symbols = scan.symbols.iter().map(|s| serde_json::json!({
                "kind": s.kind, "name": s.name, "signature": s.signature,
                "start_line": s.start_line, "end_line": s.end_line, "parent": s.parent,
            })).collect::<Vec<_>>();
            files.push(serde_json::json!({
                "path": path, "sha256": entry.sha256, "language": format!("{lang:?}").to_ascii_lowercase(),
                "confidence": format!("{:?}", scan.confidence), "symbols": symbols,
            }));
        }
        Ok(serde_json::json!({"files": files, "cache_hits": hits, "scanner_version": SCANNER_VERSION}))
    }

    fn tree_symbol_impact(&mut self, base: &str, target: &str, mut budget: ImpactBudget)
        -> Result<serde_json::Value, String>
    {
        let before = entries(self.store.connection(), base).map_err(display_error)?;
        let after = entries(self.store.connection(), target).map_err(display_error)?;
        let target: HashMap<_, _> = after.iter().map(|e| (e.path.as_str(), e)).collect();
        let mut changes = Vec::new();
        let mut untouched = Vec::new();
        // Entries are path-sorted. Added files can neither lose a definition
        // nor be untouched. Only an absent path (not a failed scan) is deletion.
        for old in &before {
            let lang = Language::from_path(&old.path);
            if matches!(lang, Language::Unknown | Language::Markdown) || !inline(old) {
                continue;
            }
            let new = target.get(old.path.as_str()).copied();
            if new.is_some_and(|e| !inline(e)) {
                continue;
            }
            if let Some(new) = new && new.sha256 == old.sha256 {
                untouched.push((new, lang));
                continue;
            }
            if changes.len() == budget.items || !budget.admit(old.size + new.map_or(0, |e| e.size)) {
                budget.truncated = true;
                continue;
            }
            let left = self.scan_entry(old, lang)?.0;
            let right = new.map(|e| self.scan_entry(e, lang)).transpose()?.map(|r| r.0);
            if left.confidence != ScanConfidence::Complete
                || right.as_ref().is_some_and(|s| s.confidence != ScanConfidence::Complete)
            {
                continue;
            }
            let mut previous = signatures(&left.symbols);
            let current = right.as_ref().map(|s| signatures(&s.symbols)).unwrap_or_default();
            for fact in &left.symbols {
                let key = symbol_key(fact);
                let Some(Some(was)) = previous.remove(&key) else { continue };
                let now = match current.get(&key) {
                    Some(Some(sig)) if *sig != was => Some((*sig).to_owned()),
                    None => None,
                    _ => continue,
                };
                if changes.len() == budget.items {
                    budget.truncated = true;
                    break;
                }
                changes.push(SymbolChange {
                    path: &old.path,
                    change: if now.is_some() { "modified" } else { "removed" },
                    kind: fact.kind,
                    parent: fact.parent.clone(),
                    name: fact.name.clone(),
                    before: was.into(),
                    after: now,
                    references: Vec::new(),
                });
            }
        }

        let mut wanted: HashMap<String, Vec<usize>> = HashMap::new();
        for (i, change) in changes.iter().enumerate() {
            wanted.entry(change.name.clone()).or_default().push(i);
        }
        if !wanted.is_empty() {
            'files: for (file, lang) in untouched {
                if budget.references == 0 || budget.files == 0 {
                    budget.truncated = true;
                    break;
                }
                if !budget.admit(file.size) {
                    continue;
                }
                let scan = self.scan_entry(file, lang)?.0;
                for id in scan.identifiers.iter().filter(|i| !i.declaration) {
                    let Some(indices) = wanted.get(id.name.as_ref()) else { continue };
                    for &i in indices {
                        let refs = &mut changes[i].references;
                        if refs.last().is_some_and(|r| r.path == file.path && r.line == id.line) {
                            continue;
                        }
                        refs.push(Reference { path: &file.path, line: id.line });
                        budget.references -= 1;
                        if budget.references == 0 {
                            budget.truncated = true;
                            break 'files;
                        }
                    }
                }
            }
        }
        Ok(serde_json::json!({"changes": changes, "truncated": budget.truncated}))
    }
}

impl From<WireEvent> for Event {
    fn from(event: WireEvent) -> Self {
        Self {
            kind: EventKind::from_name(event.kind),
            payload: event.payload,
            version: event.version,
            created_ms: event.created_ms,
        }
    }
}
fn default_version() -> u16 {
    1
}
fn display_error<E: std::fmt::Display>(error: E) -> String {
    error.to_string()
}
fn wire_event(event: &Event) -> serde_json::Value {
    serde_json::json!({"kind":event.kind.as_str(),"payload":event.payload,"version":event.version,"created_ms":event.created_ms})
}
fn wire_node(node: &steward_kernel::Node) -> serde_json::Value {
    serde_json::json!({"id":node.id,"parent":node.parent,"workspace":node.workspace.as_ref().map(|value| &value.id),"supersedes":node.supersedes,"created_ms":node.created_ms,"events":node.events.iter().map(wire_event).collect::<Vec<_>>()})
}
fn wire_branch(branch: &steward_kernel::Branch) -> serde_json::Value {
    serde_json::json!({"id":branch.id,"head":branch.head,"workspace":branch.workspace.as_ref().map(|w| &w.id),"workspace_root":branch.workspace_root,"system_prompt":branch.system_prompt,"state":branch.state.as_str(),"created_ms":branch.created_ms})
}
fn wire_fold(fold: &steward_kernel::Fold) -> serde_json::Value {
    serde_json::json!({"id":fold.id,"branch_id":fold.branch_id,"checkpoint_node_id":fold.checkpoint_node_id,"workspace":fold.workspace.as_ref().map(|value| &value.id),"receipt":fold.receipt,"created_ms":fold.created_ms})
}
fn wire_claim(claim: &steward_kernel::Claim) -> serde_json::Value {
    serde_json::json!({"id":claim.id,"branch_id":claim.branch_id,"node_id":claim.node_id,"text":claim.text,"reported":claim.reported,"created_ms":claim.created_ms,"anchors":claim.anchors.iter().map(|anchor| serde_json::json!({"path":anchor.path,"sha256":anchor.sha256})).collect::<Vec<_>>()})
}
fn wire_receipt(receipt: &steward_kernel::Receipt) -> serde_json::Value {
    serde_json::json!({"id":receipt.id,"execution_id":receipt.execution_id,"execution_branch_id":receipt.execution_branch_id,"branch_id":receipt.branch_id,"node_id":receipt.node_id,"command":receipt.command,"exit_code":receipt.exit_code,"workspace":receipt.workspace.as_ref().map(|value| &value.id),"output":receipt.output,"created_ms":receipt.created_ms})
}
fn wire_inbox(message: &steward_kernel::InboxMessage) -> serde_json::Value {
    serde_json::json!({"id":message.id,"branch_id":message.branch_id,"content":message.content,"supersedes":message.supersedes,"consumed":message.consumed,"created_ms":message.created_ms})
}
fn wire_entry(entry: &TreeEntry) -> serde_json::Value {
    serde_json::json!({"path":entry.path,"sha256":entry.sha256,"size":entry.size,"mode":entry.mode,"external":entry.external})
}

fn wire_sides<T>(
    sides: &[(usize, T)],
    fields: impl Fn(&T) -> serde_json::Value,
) -> Vec<serde_json::Value> {
    sides
        .iter()
        .map(|(i, side)| {
            let mut proposal = fields(side);
            proposal["slice"] = serde_json::json!(i);
            proposal
        })
        .collect()
}

fn wire_conflict(conflict: &MergeConflict) -> serde_json::Value {
    use serde_json::json;
    let mut value = match &conflict.kind {
        ConflictKind::AddAdd(sides) => json!({
            "kind": "add_add", "proposals": wire_sides(sides, wire_entry),
        }),
        ConflictKind::DeleteModify {
            deleters,
            modifiers,
        } => json!({"kind": "delete_modify", "deleters": deleters, "modifiers": modifiers}),
        ConflictKind::ModeConflict(sides) => json!({
            "kind": "mode_conflict", "proposals": wire_sides(sides, |mode| json!({"mode": mode})),
        }),
        ConflictKind::BinaryConflict(sides) => json!({
            "kind": "binary_conflict", "proposals": wire_sides(sides, wire_entry),
        }),
        ConflictKind::BlobTooLarge { size, proposals } => json!({
            "kind": "blob_too_large", "size": size, "proposals": wire_sides(proposals, wire_entry),
        }),
        ConflictKind::TextConflict {
            base_range,
            merged_range,
            base_excerpt,
            proposals,
            approximate_alignment,
        } => json!({
            "kind": "text_conflict", "base_range": base_range, "merged_range": merged_range,
            "base_excerpt": base_excerpt.text, "base_byte_len": base_excerpt.byte_len,
            "base_truncated": base_excerpt.truncated,
            "proposals": wire_sides(proposals, |p| json!({
                "excerpt": p.text, "byte_len": p.byte_len, "truncated": p.truncated,
            })),
            "approximate_alignment": approximate_alignment,
        }),
        ConflictKind::PathTopology(sides) => json!({
            "kind": "path_topology", "proposals": wire_sides(sides, |paths| json!({"paths": paths})),
        }),
    };
    value["path"] = json!(conflict.path);
    value
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn handler_panic_does_not_end_session() {
        let mut bridge = Bridge::open(":memory:").unwrap();
        let response = bridge.handle_json(r#"{"op":"panic"}"#);
        assert!(!response.ok);
        assert_eq!(response.error.as_deref(), Some("kernel request panicked"));
        assert!(bridge.handle_json(r#"{"op":"ping"}"#).ok);
    }
    #[test]
    fn bridge_handles_core_and_bad_requests() {
        let path =
            std::env::temp_dir().join(format!("steward-bridge-{}.db", steward_kernel::new_id("t")));
        let mut bridge = Bridge::open(&path).unwrap();
        assert!(bridge.handle_json(r#"{"op":"ping"}"#).ok);
        let root = bridge.handle_json(r#"{"op":"create_root","workspace_ref":"tree-0"}"#);
        assert!(root.ok);
        let branch = root.result.unwrap()["branch"].as_str().unwrap().to_owned();
        let append = serde_json::json!({"op":"append","branch":branch,"events":[{"kind":"user_message","payload":"hello","created_ms":1}]});
        let appended = bridge.handle_json(&append.to_string());
        assert!(appended.ok);
        let node = appended.result.unwrap()["node"]
            .as_str()
            .unwrap()
            .to_owned();
        let forked = bridge.handle_json(
            &serde_json::json!({"op":"fork","node":node,"carry_history":false,"system_prompt":"reviewer"}).to_string(),
        );
        assert!(forked.ok);
        let fork_branch = forked.result.unwrap()["branch"]
            .as_str()
            .unwrap()
            .to_owned();
        let listed = bridge.handle_json(r#"{"op":"branches"}"#);
        assert!(listed.ok);
        let listed_branches = listed.result.unwrap()["branches"]
            .as_array()
            .unwrap()
            .clone();
        assert_eq!(listed_branches.len(), 2);
        assert_eq!(listed_branches[0]["id"].as_str(), Some(branch.as_str()));
        assert_eq!(
            listed_branches[1]["id"].as_str(),
            Some(fork_branch.as_str())
        );
        assert_eq!(
            listed_branches[1]["system_prompt"].as_str(),
            Some("reviewer")
        );
        let projection =
            bridge.handle_json(&serde_json::json!({"op":"projection","branch":branch}).to_string());
        assert_eq!(
            projection.result.unwrap()["events"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert!(!bridge.handle_json("{bad").ok);
        let _ = std::fs::remove_file(path);
    }
}
