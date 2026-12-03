use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::collections::HashMap;
use arc_swap::ArcSwap;
use tokio::sync::Mutex;
use raft_core::{RaftNode, ConsensusError};
use crate::metadata_state_machine::{MetadataStateMachine, ShardInfo, MetadataCommand, MetadataResponse};

#[derive(Debug, thiserror::Error)]
pub enum MetadataError {
    #[error("this node is not the leader")]
    NotLeader,
    #[error("raft error: {0}")]
    Raft(#[from] ConsensusError),
    #[error("no quorum — distributed queries unavailable")]
    NoQuorum,
    #[error("unexpected response: {0:?}")]
    UnexpectedResponse(MetadataResponse),
}

pub struct MetadataClient {
    raft: Arc<Mutex<RaftNode>>,
    cached: ArcSwap<HashMap<u64, ShardInfo>>,
    last_commit: AtomicU64,
}

impl MetadataClient {
    pub fn new(raft: Arc<Mutex<RaftNode>>) -> Self {
        Self {
            raft,
            cached: ArcSwap::from_pointee(HashMap::new()),
            last_commit: AtomicU64::new(0),
        }
    }

    pub async fn read_consistent(&self) -> Result<Arc<HashMap<u64, ShardInfo>>, MetadataError> {
        let mut raft = self.raft.lock().await;

        if !raft.is_leader() {
            return Err(MetadataError::NotLeader);
        }

        let rx = raft.read_index()?;
        let commit_index = rx.await.map_err(|_| MetadataError::NoQuorum)??;

        let sm_bytes = raft.state_machine()
            .ok_or(MetadataError::Raft(ConsensusError::Apply("no state machine".into())))?
            .snapshot();

        let map: HashMap<u64, ShardInfo> = bincode::deserialize(&sm_bytes)
            .map_err(|e| MetadataError::Raft(ConsensusError::Encode(e.to_string())))?;

        self.cached.store(Arc::new(map.clone()));
        self.last_commit.store(commit_index, Ordering::SeqCst);
        Ok(Arc::new(map))
    }

    pub fn read_cached(&self) -> Arc<HashMap<u64, ShardInfo>> {
        self.cached.load_full()
    }

    pub async fn register_shard(&self, shard_id: u64, time_range: (i64, i64)) -> Result<(), MetadataError> {
        let cmd = MetadataCommand::RegisterShard { shard_id, time_range };
        let bytes = bincode::serialize(&cmd).unwrap();
        let mut raft = self.raft.lock().await;

        let rx = raft.propose_with_waiter(bytes)?;
        rx.await.map_err(|_| MetadataError::NoQuorum)??;
        Ok(())
    }
}