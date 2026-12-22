//! Deterministic, synchronous Steward kernel primitives.

mod diff;
mod hash;
mod ids;
mod ignore;
mod model;
mod path;
mod store;
pub mod symbols;

pub use diff::{ByteSpan, TextConflict, TextMerge, diff_spans, merge_text_kway, unified_diff};
pub use hash::{Sha256, sha256, sha256_hex};
pub use ids::new_id;
pub use ignore::{
    IgnoreRule, can_keep_tracked, directory_patterns, hard_excluded, is_ignored, may_reinclude,
    parse_rule, parse_rules, read_ignore_rules,
};
pub use model::{
    Anchor, Branch, BranchId, BranchState, Claim, ClaimId, Event, EventKind, Fold, FoldId,
    ForkOptions, InboxId, InboxMessage, ModelError, Node, NodeId, Receipt, ReceiptId, StepResult,
    WorkspaceRef,
};
pub use path::{is_safe_relative, normalise_path};
pub use store::{EventStore, MemoryStore, StoreError};
