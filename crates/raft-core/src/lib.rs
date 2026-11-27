pub mod error;
pub mod state_machine;
pub mod election;
pub mod replication;
pub mod log;
pub mod rpc;
pub mod persistence;
pub mod state;
pub mod proposal;
mod timer;
mod tick;
mod raft;

pub use error::{ConsensusError, Result};
pub use state_machine::StateMachine;
pub use state::RaftNode;

pub use log::LogEntry;
pub use rpc::{AppendEntries, AppendEntriesReply, RequestVote, RequestVoteReply};
pub use state::{NodeState, OutgoingMessage};