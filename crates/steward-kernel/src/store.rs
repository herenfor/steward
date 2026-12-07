use std::collections::{HashMap, HashSet};
use std::fmt;

use crate::ids::new_id;
use crate::model::{
    Branch, BranchId, BranchState, Event, EventKind, Fold, FoldId, ForkOptions, Node, NodeId,
    WorkspaceRef,
};

pub trait EventStore {
    type Error;
    fn node(&self, id: &NodeId) -> Result<Node, Self::Error>;
    fn branch(&self, id: &BranchId) -> Result<Branch, Self::Error>;
    fn raw_chain(&self, branch: &BranchId) -> Result<Vec<Node>, Self::Error>;
    fn history_with_folds(&self, branch: &BranchId) -> Result<(Vec<Node>, Vec<Fold>), Self::Error> {
        Ok((self.raw_chain(branch)?, self.folds(branch)?))
    }
    fn projection(&self, branch: &BranchId) -> Result<Vec<Event>, Self::Error> {
        let (chain, folds) = self.history_with_folds(branch)?;
        Ok(project(&chain, &folds))
    }
    fn young_events(&self, branch: &BranchId) -> Result<Vec<(NodeId, Event)>, Self::Error> {
        let (chain, folds) = self.history_with_folds(branch)?;
        let start = latest_fold(&chain, &folds).map_or(0, |(end, _)| end);
        Ok(chain
            .into_iter()
            .skip(start)
            .flat_map(|n| n.events.into_iter().map(move |e| (n.id.clone(), e)))
            .collect())
    }
    fn create_root(
        &mut self,
        workspace: Option<WorkspaceRef>,
        system_prompt: Option<String>,
    ) -> Result<BranchId, Self::Error>;
    fn fork(&mut self, node: &NodeId, options: ForkOptions<'_>) -> Result<BranchId, Self::Error>;
    fn append(
        &mut self,
        branch: &BranchId,
        events: Vec<Event>,
        workspace: Option<WorkspaceRef>,
        supersedes: Option<NodeId>,
    ) -> Result<NodeId, Self::Error>;
    fn set_state(&mut self, branch: &BranchId, state: BranchState) -> Result<(), Self::Error>;
    fn folds(&self, branch: &BranchId) -> Result<Vec<Fold>, Self::Error>;
    fn record_fold(
        &mut self,
        branch: &BranchId,
        checkpoint: &NodeId,
        workspace: Option<WorkspaceRef>,
        receipt: String,
    ) -> Result<FoldId, Self::Error>;
    fn branch_at(&self, node: &NodeId) -> Result<Branch, Self::Error>;
    fn root_workspace(&self, branch: &BranchId) -> Result<Option<WorkspaceRef>, Self::Error>;
}

fn latest_fold<'a>(chain: &[Node], folds: &'a [Fold]) -> Option<(usize, &'a Fold)> {
    folds.iter().rev().find_map(|f| {
        chain
            .iter()
            .position(|n| n.id == f.checkpoint_node_id)
            .map(|i| (i + 1, f))
    })
}

fn project(chain: &[Node], folds: &[Fold]) -> Vec<Event> {
    let latest = latest_fold(chain, folds);
    let (prefix, tail) = chain.split_at(latest.map_or(0, |(end, _)| end));
    let mut events = Vec::new();
    if let Some((_, fold)) = latest {
        events.extend(
            prefix
                .iter()
                .flat_map(|n| &n.events)
                .find(|e| e.is_user_message())
                .cloned(),
        );
        events.push(Event::new(
            EventKind::FoldReceipt,
            fold.receipt.clone(),
            fold.created_ms,
        ));
    }
    events.extend(tail.iter().flat_map(|n| n.events.iter().cloned()));
    events
}

#[derive(Default)]
pub struct MemoryStore {
    nodes: HashMap<NodeId, Node>,
    branches: HashMap<BranchId, Branch>,
    folds: HashMap<BranchId, Vec<Fold>>,
    next_fold: FoldId,
    creation_order: Vec<BranchId>,
}

impl MemoryStore {
    fn chain_ids(&self, head: &NodeId) -> Result<Vec<NodeId>, StoreError> {
        let mut current = Some(head.clone());
        let mut reverse = Vec::new();
        let mut seen = HashSet::new();
        while let Some(id) = current {
            if !seen.insert(id.clone()) {
                return Err(StoreError::CorruptHistory(id));
            }
            let node = self.node(&id)?;
            current = node.parent;
            reverse.push(id);
        }
        reverse.reverse();
        Ok(reverse)
    }
    fn chain(&self, branch: &BranchId) -> Result<Vec<Node>, StoreError> {
        self.chain_ids(&self.branch(branch)?.head)?
            .iter()
            .map(|id| self.node(id))
            .collect()
    }
}

impl EventStore for MemoryStore {
    type Error = StoreError;
    fn node(&self, id: &NodeId) -> Result<Node, Self::Error> {
        self.nodes
            .get(id)
            .cloned()
            .ok_or_else(|| StoreError::UnknownNode(id.clone()))
    }
    fn branch(&self, id: &BranchId) -> Result<Branch, Self::Error> {
        self.branches
            .get(id)
            .cloned()
            .ok_or_else(|| StoreError::UnknownBranch(id.clone()))
    }
    fn raw_chain(&self, branch: &BranchId) -> Result<Vec<Node>, Self::Error> {
        self.chain(branch)
    }
    fn create_root(
        &mut self,
        workspace: Option<WorkspaceRef>,
        system_prompt: Option<String>,
    ) -> Result<BranchId, Self::Error> {
        let now = now_ms();
        let node_id = new_id("n");
        let branch_id = new_id("b");
        self.nodes.insert(
            node_id.clone(),
            Node {
                id: node_id.clone(),
                parent: None,
                events: Vec::new(),
                workspace: workspace.clone(),
                supersedes: None,
                created_ms: now,
            },
        );
        self.creation_order.push(branch_id.clone());
        self.branches.insert(
            branch_id.clone(),
            Branch {
                id: branch_id.clone(),
                head: node_id,
                workspace,
                workspace_root: None,
                system_prompt,
                state: BranchState::Ready,
                created_ms: now,
            },
        );
        Ok(branch_id)
    }
    fn fork(&mut self, node: &NodeId, options: ForkOptions<'_>) -> Result<BranchId, Self::Error> {
        let source = self.node(node)?;
        let now = now_ms();
        let node_id = new_id("n");
        let branch_id = new_id("b");
        let mut prompt = options.system_prompt;
        if options.carry_history {
            let branch = if let Some(id) = options.source_branch {
                let branch = self.branch(&id.to_owned())?;
                if !self.chain_ids(&branch.head)?.contains(node) {
                    return Err(StoreError::NotAncestor(node.clone()));
                }
                branch
            } else {
                self.branch_at(node)?
            };
            prompt = prompt.or(branch.system_prompt);
            let ancestors: HashSet<_> = self.chain_ids(node)?.into_iter().collect();
            for mut fold in self
                .folds(&branch.id)?
                .into_iter()
                .filter(|f| ancestors.contains(&f.checkpoint_node_id))
            {
                self.next_fold += 1;
                fold.id = self.next_fold;
                fold.branch_id = branch_id.clone();
                self.folds.entry(branch_id.clone()).or_default().push(fold);
            }
        }
        self.nodes.insert(
            node_id.clone(),
            Node {
                id: node_id.clone(),
                parent: options.carry_history.then(|| source.id.clone()),
                events: Vec::new(),
                workspace: source.workspace.clone(),
                supersedes: None,
                created_ms: now,
            },
        );
        self.creation_order.push(branch_id.clone());
        self.branches.insert(
            branch_id.clone(),
            Branch {
                id: branch_id.clone(),
                head: node_id,
                workspace_root: None,
                workspace: source.workspace,
                system_prompt: prompt,
                state: BranchState::Ready,
                created_ms: now,
            },
        );
        Ok(branch_id)
    }
    fn append(
        &mut self,
        branch: &BranchId,
        events: Vec<Event>,
        workspace: Option<WorkspaceRef>,
        supersedes: Option<NodeId>,
    ) -> Result<NodeId, Self::Error> {
        if events.is_empty() {
            return Err(StoreError::EmptyEvents);
        }
        let parent = self.branch(branch)?;
        let workspace = workspace.or(parent.workspace);
        let node_id = new_id("n");
        self.nodes.insert(
            node_id.clone(),
            Node {
                id: node_id.clone(),
                parent: Some(parent.head),
                events,
                workspace: workspace.clone(),
                supersedes,
                created_ms: now_ms(),
            },
        );
        let current = self.branches.get_mut(branch).expect("branch checked");
        current.head = node_id.clone();
        current.workspace = workspace;
        Ok(node_id)
    }
    fn set_state(&mut self, branch: &BranchId, state: BranchState) -> Result<(), Self::Error> {
        let current = self.branch(branch)?.state;
        if current != state && !current.can_transition_to(state) {
            return Err(StoreError::InvalidTransition {
                from: current,
                to: state,
            });
        }
        self.branches.get_mut(branch).expect("branch checked").state = state;
        Ok(())
    }
    fn folds(&self, branch: &BranchId) -> Result<Vec<Fold>, Self::Error> {
        self.branch(branch)?;
        Ok(self.folds.get(branch).cloned().unwrap_or_default())
    }
    fn record_fold(
        &mut self,
        branch: &BranchId,
        checkpoint: &NodeId,
        workspace: Option<WorkspaceRef>,
        receipt: String,
    ) -> Result<FoldId, Self::Error> {
        if receipt.trim().is_empty() {
            return Err(StoreError::EmptyReceipt);
        }
        let current = self.branch(branch)?;
        let chain = self.chain_ids(&current.head)?;
        let Some(index) = chain.iter().position(|id| id == checkpoint) else {
            return Err(StoreError::NotAncestor(checkpoint.clone()));
        };
        if let Some(prior) = self.folds.get(branch).and_then(|folds| folds.last())
            && !chain[..=index].contains(&prior.checkpoint_node_id)
        {
            return Err(StoreError::NotAncestor(checkpoint.clone()));
        }
        self.next_fold += 1;
        let fold = Fold {
            id: self.next_fold,
            branch_id: branch.clone(),
            checkpoint_node_id: checkpoint.clone(),
            workspace: workspace.or(current.workspace),
            receipt,
            created_ms: now_ms(),
        };
        self.folds.entry(branch.clone()).or_default().push(fold);
        Ok(self.next_fold)
    }
    fn branch_at(&self, node: &NodeId) -> Result<Branch, Self::Error> {
        for id in self.creation_order.iter().rev() {
            let branch = self.branch(id)?;
            if self.chain_ids(&branch.head)?.iter().any(|id| id == node) {
                return Ok(branch);
            }
        }
        Err(StoreError::UnknownNode(node.clone()))
    }
    fn root_workspace(&self, branch: &BranchId) -> Result<Option<WorkspaceRef>, Self::Error> {
        Ok(self
            .raw_chain(branch)?
            .first()
            .and_then(|node| node.workspace.clone()))
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreError {
    UnknownNode(NodeId),
    UnknownBranch(BranchId),
    CorruptHistory(NodeId),
    InvalidTransition { from: BranchState, to: BranchState },
    InvalidState(String),
    InvalidPath(String),
    EmptyEvents,
    EmptyInboxContent,
    EmptyReceipt,
    NotAncestor(NodeId),
    InvalidClaim(String),
    Backend(String),
}
impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownNode(id) => write!(f, "unknown node: {id}"),
            Self::UnknownBranch(id) => write!(f, "unknown branch: {id}"),
            Self::CorruptHistory(id) => write!(f, "cycle in node history at: {id}"),
            Self::InvalidTransition { from, to } => {
                write!(f, "invalid branch transition from {from:?} to {to:?}")
            }
            Self::InvalidState(value) => write!(f, "invalid persisted branch state: {value}"),
            Self::InvalidPath(value) => write!(f, "invalid path: {value}"),
            Self::EmptyInboxContent => write!(f, "inbox content must not be blank"),
            Self::EmptyEvents => write!(f, "events must not be empty"),
            Self::EmptyReceipt => write!(f, "receipt must not be empty"),
            Self::NotAncestor(id) => write!(f, "node is not an ancestor of branch head: {id}"),
            Self::InvalidClaim(value) => write!(f, "invalid claim: {value}"),
            Self::Backend(value) => write!(f, "backend error: {value}"),
        }
    }
}
impl std::error::Error for StoreError {}

#[cfg(test)]
mod tests {
    use super::*;
    fn message(text: &str) -> Event {
        Event::new(EventKind::UserMessage, text, 1)
    }
    #[test]
    fn append_inherits_workspace_and_rejects_empty_events() {
        let mut store = MemoryStore::default();
        let branch = store
            .create_root(Some(WorkspaceRef::new("tree-0")), None)
            .unwrap();
        let node = store
            .append(&branch, vec![message("hello")], None, None)
            .unwrap();
        assert_eq!(store.node(&node).unwrap().workspace.unwrap().id, "tree-0");
        assert!(matches!(
            store.append(&branch, Vec::new(), None, None),
            Err(StoreError::EmptyEvents)
        ));
    }
    #[test]
    fn fold_projection_keeps_first_task_and_tail() {
        let mut store = MemoryStore::default();
        let branch = store.create_root(None, None).unwrap();
        store
            .append(&branch, vec![message("task")], None, None)
            .unwrap();
        let checkpoint = store
            .append(&branch, vec![message("old")], None, None)
            .unwrap();
        store
            .record_fold(&branch, &checkpoint, None, "receipt".to_owned())
            .unwrap();
        store
            .append(&branch, vec![message("new")], None, None)
            .unwrap();
        let projection = store.projection(&branch).unwrap();
        assert_eq!(
            projection
                .iter()
                .filter_map(|event| event.is_user_message().then_some(event.payload.as_str()))
                .collect::<Vec<_>>(),
            vec!["task", "new"]
        );
        assert_eq!(store.young_events(&branch).unwrap().len(), 1);
    }
}
