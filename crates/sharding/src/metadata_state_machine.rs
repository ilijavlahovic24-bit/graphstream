use raft_core::{StateMachine, ConsensusError};
use serde::{Serialize, Deserialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MetadataCommand {
    RegisterShard { shard_id: u64, time_range: (i64, i64) },
    UpdateHealth { shard_id: u64, healthy: bool },
    UpdateWatermark { shard_id: u64, watermark: i64 },
    DeregisterShard { shard_id: u64 },
    BeginDrain { shard_id: u64 },
    EndDrain { shard_id: u64 },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MetadataResponse {
    Ok,
    ShardNotFound,
    ShardAlreadyExists,
    TimeRangeOverlap { conflicting_shard: u64 },
    WatermarkRegression { current: i64, proposed: i64 },
    InvalidTransition { from: ShardStatus, to: ShardStatus },
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum ShardStatus {
    Up,
    Draining,
    Recovering,
    Down,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardInfo {
    pub time_range: (i64, i64),
    pub status: ShardStatus,
    pub watermark: i64,
}

#[derive(Debug, Default, Clone)]
pub struct MetadataStateMachine {
    shards: HashMap<u64, ShardInfo>,
}

impl MetadataStateMachine {
    pub fn shard_map(&self) -> HashMap<u64, ShardInfo> {
        self.shards.clone()
    }

    pub fn queryable_shards_in_range(&self, range: (i64, i64)) -> Vec<u64> {
        self.shards.iter()
            .filter(|(_, info)| {
                info.status == ShardStatus::Up && ranges_overlap(info.time_range, range)
            })
            .map(|(id, _)| *id)
            .collect()
    }
}

fn ranges_overlap(a: (i64, i64), b: (i64, i64)) -> bool {
    a.0 < b.1 && b.0 < a.1
}

impl StateMachine for MetadataStateMachine {
    fn apply(&mut self, command: &[u8]) -> Result<Vec<u8>, ConsensusError> {
        let cmd: MetadataCommand = bincode::deserialize(command)
            .map_err(|e| ConsensusError::Encode(e.to_string()))?;

        let response = match cmd {
            MetadataCommand::RegisterShard { shard_id, time_range } => {
                if self.shards.contains_key(&shard_id) {
                    MetadataResponse::ShardAlreadyExists
                } else if let Some((&existing, _)) = self.shards.iter().find(|(_, info)| {
                    ranges_overlap(info.time_range, time_range)
                }) {
                    MetadataResponse::TimeRangeOverlap { conflicting_shard: existing }
                } else {
                    self.shards.insert(shard_id, ShardInfo {
                        time_range,
                        status: ShardStatus::Up,
                        watermark: time_range.0,
                    });
                    MetadataResponse::Ok
                }
            }
            MetadataCommand::UpdateHealth { shard_id, healthy } => {
                match self.shards.get_mut(&shard_id) {
                    Some(s) => {
                        s.status = if healthy { ShardStatus::Up } else { ShardStatus::Down };
                        MetadataResponse::Ok
                    }
                    None => MetadataResponse::ShardNotFound,
                }
            }
            MetadataCommand::UpdateWatermark { shard_id, watermark } => {
                match self.shards.get_mut(&shard_id) {
                    Some(s) if watermark >= s.watermark => {
                        s.watermark = watermark;
                        MetadataResponse::Ok
                    }
                    Some(s) => MetadataResponse::WatermarkRegression {
                        current: s.watermark,
                        proposed: watermark,
                    },
                    None => MetadataResponse::ShardNotFound,
                }
            }
            MetadataCommand::DeregisterShard { shard_id } => {
                self.shards.remove(&shard_id);
                MetadataResponse::Ok
            }
            MetadataCommand::BeginDrain { shard_id } => {
                match self.shards.get_mut(&shard_id) {
                    Some(s) if s.status == ShardStatus::Up => {
                        s.status = ShardStatus::Draining;
                        MetadataResponse::Ok
                    }
                    Some(s) => MetadataResponse::InvalidTransition {
                        from: s.status,
                        to: ShardStatus::Draining,
                    },
                    None => MetadataResponse::ShardNotFound,
                }
            }
            MetadataCommand::EndDrain { shard_id } => {
                match self.shards.get_mut(&shard_id) {
                    Some(s) if s.status == ShardStatus::Draining => {
                        s.status = ShardStatus::Up;
                        MetadataResponse::Ok
                    }
                    Some(s) => MetadataResponse::InvalidTransition {
                        from: s.status,
                        to: ShardStatus::Up,
                    },
                    None => MetadataResponse::ShardNotFound,
                }
            }
        };

        bincode::serialize(&response)
            .map_err(|e| ConsensusError::Encode(e.to_string()))
    }

    fn snapshot(&self) -> Vec<u8> {
        bincode::serialize(&self.shards).unwrap_or_default()
    }

    fn restore(&mut self, snapshot: &[u8]) -> Result<(), ConsensusError> {
        self.shards = bincode::deserialize(snapshot)
            .map_err(|e| ConsensusError::Apply(format!("restore failed: {e}")))?;
        Ok(())
    }
}