use thiserror::Error;


#[derive(Debug, Error)]
pub enum ConsensusError {
    #[error("node is not the leader")]
    NotLeader,

    #[error("no leader elected")]
    NoLeader,

    #[error("storage error: {0}")]
    Storage(String),

    #[error("encoding error: {0}")]
    Encode(String),

    #[error("apply error: {0}")]
    Apply(String),

    #[error("rpc error: {0}")]
    Rpc(String),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

pub type Result<T> = std::result::Result<T, ConsensusError>;