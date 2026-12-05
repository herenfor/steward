use std::fmt;

pub type NodeId = String;
pub type BranchId = String;
pub type FoldId = i64;
pub type ClaimId = String;
pub type ReceiptId = i64;
pub type InboxId = i64;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkspaceRef {
    pub id: String,
}
impl WorkspaceRef {
    pub fn new(id: impl Into<String>) -> Self {
        Self { id: id.into() }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    pub kind: EventKind,
    pub payload: String,
    pub version: u16,
    pub created_ms: i64,
}
impl Event {
    pub fn new(kind: EventKind, payload: impl Into<String>, created_ms: i64) -> Self {
        Self {
            kind,
            payload: payload.into(),
            version: 1,
            created_ms,
        }
    }
    pub fn is_user_message(&self) -> bool {
        matches!(self.kind, EventKind::UserMessage)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EventKind {
    UserMessage,
    AssistantMessage,
    ToolCall,
    ToolResult,
    StateChange,
    WorkspaceRef,
    FoldReceipt,
    Extension(String),
}
impl EventKind {
    pub fn extension(name: impl Into<String>) -> Result<Self, ModelError> {
        let name = name.into();
        if name.trim().is_empty() {
            return Err(ModelError::EmptyExtensionName);
        }
        Ok(Self::Extension(name))
    }
    pub fn as_str(&self) -> &str {
        match self {
            Self::UserMessage => "user_message",
            Self::AssistantMessage => "assistant_message",
            Self::ToolCall => "tool_call",
            Self::ToolResult => "tool_result",
            Self::StateChange => "state_change",
            Self::WorkspaceRef => "workspace_ref",
            Self::FoldReceipt => "fold_receipt",
            Self::Extension(name) => name,
        }
    }
    pub fn from_name(name: impl AsRef<str>) -> Self {
        match name.as_ref() {
            "user_message" => Self::UserMessage,
            "assistant_message" => Self::AssistantMessage,
            "tool_call" => Self::ToolCall,
            "tool_result" => Self::ToolResult,
            "state_change" => Self::StateChange,
            "workspace_ref" => Self::WorkspaceRef,
            "fold_receipt" => Self::FoldReceipt,
            extension => Self::Extension(extension.to_owned()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Node {
    pub id: NodeId,
    pub parent: Option<NodeId>,
    pub events: Vec<Event>,
    pub workspace: Option<WorkspaceRef>,
    pub supersedes: Option<NodeId>,
    pub created_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Branch {
    pub id: BranchId,
    pub head: NodeId,
    pub workspace: Option<WorkspaceRef>,
    pub workspace_root: Option<String>,
    pub system_prompt: Option<String>,
    pub state: BranchState,
    pub created_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForkOptions<'a> {
    pub carry_history: bool,
    pub system_prompt: Option<String>,
    pub source_branch: Option<&'a str>,
}
impl Default for ForkOptions<'_> {
    fn default() -> Self {
        Self {
            carry_history: true,
            system_prompt: None,
            source_branch: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fold {
    pub id: FoldId,
    pub branch_id: BranchId,
    pub checkpoint_node_id: NodeId,
    pub workspace: Option<WorkspaceRef>,
    pub receipt: String,
    pub created_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Anchor {
    pub path: String,
    pub sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Claim {
    pub id: ClaimId,
    pub branch_id: BranchId,
    pub node_id: NodeId,
    pub text: String,
    pub anchors: Vec<Anchor>,
    pub reported: bool,
    pub created_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub id: ReceiptId,
    pub execution_id: ReceiptId,
    pub execution_branch_id: BranchId,
    pub branch_id: BranchId,
    pub node_id: NodeId,
    pub command: String,
    pub exit_code: i32,
    pub workspace: Option<WorkspaceRef>,
    pub output: String,
    pub created_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InboxMessage {
    pub id: InboxId,
    pub branch_id: BranchId,
    pub content: String,
    pub supersedes: bool,
    pub consumed: bool,
    pub created_ms: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BranchState {
    Ready,
    Running,
    Complete,
    Failed,
    Incomplete,
}
impl BranchState {
    pub fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (
                Self::Ready,
                Self::Running | Self::Complete | Self::Failed | Self::Incomplete
            )
                | (
                    Self::Running,
                    Self::Complete | Self::Failed | Self::Incomplete
                )
                | (
                    Self::Incomplete,
                    Self::Running | Self::Complete | Self::Failed
                )
                | (Self::Complete | Self::Failed, Self::Ready)
        )
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ready => "READY",
            Self::Running => "RUNNING",
            Self::Complete => "COMPLETE",
            Self::Failed => "FAILED",
            Self::Incomplete => "INCOMPLETE",
        }
    }
    pub fn from_name(value: &str) -> Result<Self, ModelError> {
        match value {
            "READY" => Ok(Self::Ready),
            "RUNNING" => Ok(Self::Running),
            "COMPLETE" => Ok(Self::Complete),
            "FAILED" => Ok(Self::Failed),
            "INCOMPLETE" => Ok(Self::Incomplete),
            other => Err(ModelError::InvalidState(other.to_owned())),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StepResult {
    Complete,
    NeedsMoreSteps,
    Failed,
    Cancelled,
    BudgetExhausted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ModelError {
    EmptyExtensionName,
    InvalidState(String),
}
impl fmt::Display for ModelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyExtensionName => write!(f, "extension event name must not be empty"),
            Self::InvalidState(value) => write!(f, "invalid branch state: {value}"),
        }
    }
}
impl std::error::Error for ModelError {}

#[cfg(test)]
mod tests {
    use super::BranchState;

    #[test]
    fn multi_turn_and_terminal_transitions_are_explicit() {
        assert!(BranchState::Complete.can_transition_to(BranchState::Ready));
        assert!(!BranchState::Complete.can_transition_to(BranchState::Running));
        assert!(BranchState::Incomplete.can_transition_to(BranchState::Complete));
        assert!(BranchState::Incomplete.can_transition_to(BranchState::Failed));
        assert!(BranchState::Failed.can_transition_to(BranchState::Ready));
        assert!(!BranchState::Failed.can_transition_to(BranchState::Running));
    }
}
