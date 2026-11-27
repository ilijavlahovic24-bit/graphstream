use crate::error::ConsensusError;

pub trait StateMachine: Send + Sync + 'static {
    /// Apply the command. Must be deterministic.
    fn apply(&mut self, command: &[u8]) -> Result<Vec<u8>, ConsensusError>;

    /// Optional snapshot for log compaction.
    fn snapshot(&self) -> Vec<u8> {
        Vec::new()
    }

    /// Restore from snapshot. No-op if not implemented.
    fn restore(&mut self, _snapshot: &[u8]) -> Result<(), ConsensusError> {
        Ok(())
    }
}