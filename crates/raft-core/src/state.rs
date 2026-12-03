use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use tokio::sync::oneshot;

use crate::error::ConsensusError;
use crate::state_machine::StateMachine;

use crate::log::{LogEntry, RaftLog};
use crate::persistence::{RaftPersistence, RaftRecord};
use crate::rpc::{AppendEntries, AppendEntriesReply, RequestVote, RequestVoteReply};
use crate::timer::reset_election_deadline_for;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeState {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone)]
pub enum OutgoingMessage {
    RequestVote { to: u64, req: RequestVote },
    AppendEntries { to: u64, req: AppendEntries },
}

pub struct RaftNode {
    pub id: u64,
    pub peers: Vec<u64>,

    pub state: NodeState,
    pub current_term: u64,
    pub voted_for: Option<u64>,

    pub current_leader: Option<u64>,

    pub log: RaftLog,
    pub commit_index: u64,
    pub last_applied: u64,

    pub next_index: HashMap<u64, u64>,
    pub match_index: HashMap<u64, u64>,

    pub votes_received: HashSet<u64>,

    pub election_deadline: Instant,
    pub last_heartbeat: Instant,

    pub state_machine: Option<Box<dyn StateMachine>>,

    pub(crate) pending_proposals: HashMap<u64, oneshot::Sender<Result<(), ConsensusError>>>,
    pub(crate) pending_reads: Vec<oneshot::Sender<Result<u64, ConsensusError>>>,

    persistence: Option<RaftPersistence>,
    outbox: Vec<OutgoingMessage>,
}

impl RaftNode {
    pub fn new(id: u64, peers: Vec<u64>) -> Self {
        let now = Instant::now();
        Self {
            id,
            peers,
            state: NodeState::Follower,
            current_term: 0,
            voted_for: None,
            current_leader: None,
            log: RaftLog::new(),
            commit_index: 0,
            last_applied: 0,
            next_index: HashMap::new(),
            match_index: HashMap::new(),
            votes_received: HashSet::new(),
            election_deadline: reset_election_deadline_for(id),
            last_heartbeat: now,
            state_machine: None,
            pending_proposals: HashMap::new(),
            pending_reads: Vec::new(),
            persistence: None,
            outbox: Vec::new(),
        }
    }

    pub fn with_persistence(
        id: u64,
        peers: Vec<u64>,
        wal_path: &Path,
    ) -> Result<Self, ConsensusError> {
        let mut node = Self::new(id, peers);

        let records = RaftPersistence::read_all(wal_path)?;
        if !records.is_empty() {
            tracing::info!(
                node = id,
                count = records.len(),
                "raft wal: replaying records"
            );
        }
        node.replay(records);

        node.persistence = Some(RaftPersistence::open(wal_path)?);
        Ok(node)
    }

    pub fn with_state_machine(
        id: u64,
        peers: Vec<u64>,
        wal_path: &Path,
        state_machine: Box<dyn StateMachine>,
    ) -> Result<Self, ConsensusError> {
        let mut node = Self::with_persistence(id, peers, wal_path)?;
        node.state_machine = Some(state_machine);
        Ok(node)
    }

    pub fn state_machine(&self) -> Option<&dyn StateMachine> {
        self.state_machine.as_deref()
    }

    fn replay(&mut self, records: Vec<RaftRecord>) {
        for record in records {
            match record {
                RaftRecord::HardState { term, voted_for } => {
                    if term >= self.current_term {
                        self.current_term = term;
                        self.voted_for = voted_for;
                    }
                }
                RaftRecord::AppendEntry { entry } => {
                    self.apply_append_record(entry);
                }
            }
        }
    }

    fn apply_append_record(&mut self, entry: LogEntry) {
        let last = self.log.last_index();

        if entry.index <= last {
            if self.log.term_at(entry.index) == entry.term {
                return;
            }
            self.log.truncate_from(entry.index);
        }

        if entry.index == self.log.last_index() + 1 {
            self.log.append(entry);
        } else {
            tracing::error!(
                node = self.id,
                index = entry.index,
                last_index = self.log.last_index(),
                "raft wal replay: gap in log — record skipped"
            );
        }
    }

    pub(crate) fn persist_hard_state(&mut self) {
        let Some(p) = self.persistence.as_mut() else {
            return;
        };
        let record = RaftRecord::HardState {
            term: self.current_term,
            voted_for: self.voted_for,
        };
        if let Err(e) = p.append(&record) {
            tracing::error!(node = self.id, "persist hard state failed: {e}");
        }
    }

    pub(crate) fn persist_append(&mut self, entry: &LogEntry) {
        let Some(p) = self.persistence.as_mut() else {
            return;
        };
        let record = RaftRecord::AppendEntry {
            entry: entry.clone(),
        };
        if let Err(e) = p.append(&record) {
            tracing::error!(node = self.id, "persist append failed: {e}");
        }
    }

    pub fn cluster_size(&self) -> usize {
        self.peers.len() + 1
    }

    pub fn majority(&self) -> usize {
        self.cluster_size() / 2 + 1
    }

    pub fn take_outbox(&mut self) -> Vec<OutgoingMessage> {
        std::mem::take(&mut self.outbox)
    }

    pub(crate) fn push_out(&mut self, msg: OutgoingMessage) {
        self.outbox.push(msg);
    }

    pub fn is_leader(&self) -> bool {
        self.state == NodeState::Leader
    }

    pub fn current_leader(&self) -> Option<u64> {
        self.current_leader
    }

    pub fn last_applied_for_index(&self) -> u64 {
        self.last_applied
    }

    pub(crate) fn observe_term(&mut self, term: u64) -> bool {
        if term > self.current_term {
            self.step_down(term);
            true
        } else {
            false
        }
    }

    pub(crate) fn step_down(&mut self, term: u64) {
        self.current_term = term;
        self.voted_for = None;
        self.state = NodeState::Follower;
        self.current_leader = None;
        self.fail_all_proposals("leadership lost");
        for tx in self.pending_reads.drain(..) {
            let _ = tx.send(Err(ConsensusError::NotLeader));
        }
        self.election_deadline = reset_election_deadline_for(self.id);
        self.persist_hard_state();
    }

    pub fn force_election_timeout(&mut self) {
        self.election_deadline = std::time::Instant::now();
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn majority_for_3_nodes() {
        let n = RaftNode::new(1, vec![2, 3]);
        assert_eq!(n.cluster_size(), 3);
        assert_eq!(n.majority(), 2);
    }

    #[test]
    fn majority_for_5_nodes() {
        let n = RaftNode::new(1, vec![2, 3, 4, 5]);
        assert_eq!(n.majority(), 3);
    }

    #[test]
    fn observe_term_resets_vote() {
        let mut n = RaftNode::new(1, vec![2, 3]);
        n.current_term = 5;
        n.voted_for = Some(2);
        n.state = NodeState::Leader;

        assert!(n.observe_term(7));
        assert_eq!(n.current_term, 7);
        assert_eq!(n.voted_for, None);
        assert_eq!(n.state, NodeState::Follower);

        assert!(!n.observe_term(7));
        assert!(!n.observe_term(3));
        assert_eq!(n.current_term, 7);
    }
}