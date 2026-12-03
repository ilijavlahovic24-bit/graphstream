use std::sync::Arc;

use temporal_graph::TemporalGraph;
use sharding::{ShardCluster, TimeWindowShard};
use sharding::metadata_client::{MetadataClient, MetadataError};
use sharding::metadata_state_machine::ShardStatus;

use crate::distributed_planner::extract_time_range;
use crate::engine::QueryEngine;
use crate::error::TqlError;
use crate::result::{QueryResult, Row};
use tql_parser::ast::Query;

#[derive(Debug, thiserror::Error)]
pub enum DistributedError {
    #[error("metadata unavailable: {reason}")]
    MetadataUnavailable { reason: String },

    #[error("no shards available for time range: {reason}")]
    NoShardsAvailable { reason: String },

    #[error("not the metadata leader — retry on leader")]
    RetryOnLeader,

    #[error("internal: {0}")]
    Internal(String),

    #[error("query error: {0}")]
    Query(#[from] TqlError),

    #[error("partial failure: {succeeded} shards succeeded, {failed:?} failed")]
    PartialFailure {
        succeeded: usize,
        failed: Vec<(u64, TqlError)>,
    },
}

pub struct DistributedQueryEngine {
    metadata: Arc<MetadataClient>,
    cluster: Arc<ShardCluster>,
}

impl DistributedQueryEngine {
    pub fn new(metadata: Arc<MetadataClient>, cluster: Arc<ShardCluster>) -> Self {
        Self { metadata, cluster }
    }

    pub fn cluster(&self) -> &ShardCluster {
        &self.cluster
    }

    pub async fn query(&self, tql: &str) -> Result<QueryResult, DistributedError> {
        let ast = tql_parser::parse(tql)
            .map_err(|e| DistributedError::Query(TqlError::from(e)))?;
        self.execute(&ast).await
    }

    pub async fn execute(&self, q: &Query) -> Result<QueryResult, DistributedError> {
        let shard_ids = self.plan(q).await?;

        let mut merged = QueryResult { columns: Vec::new(), rows: Vec::new() };
        let mut failed_shards = Vec::new();
        let mut succeeded_count = 0;

        for shard_id in shard_ids {
            // POPRAVLJENO: Castujemo s.id u u64 jer TimeWindowShard.id verovatno koristi u32
            match self.cluster.shards().find(|s| s.id as u64 == shard_id) {
                Some(shard) => {
                    match self.run_on_shard(shard, q) {
                        Ok(local) => {
                            merge_into(&mut merged, local);
                            succeeded_count += 1;
                        }
                        Err(e) => {
                            failed_shards.push((shard_id, e));
                        }
                    }
                }
                None => {
                    failed_shards.push((shard_id, TqlError::TypeMismatch {
                        context: "distributed execution".into(),
                        detail: format!("shard {} is in metadata but not in local cluster", shard_id),
                    }));
                }
            }
        }

        if !failed_shards.is_empty() {
            return Err(DistributedError::PartialFailure {
                succeeded: succeeded_count,
                failed: failed_shards,
            });
        }

        Ok(merged)
    }

    async fn plan(&self, q: &Query) -> Result<Vec<u64>, DistributedError> {
        let range = extract_time_range(q.where_clause.as_ref());

        let shard_map = self.metadata.read_consistent().await.map_err(|e| match e {
            MetadataError::NotLeader => DistributedError::RetryOnLeader,
            MetadataError::NoQuorum => DistributedError::MetadataUnavailable {
                reason: "no quorum in metadata Raft group".into(),
            },
            _ => DistributedError::Internal(e.to_string()),
        })?;

        let mut target_ids = Vec::new();

        if range.is_unbounded() {
            for (&id, info) in shard_map.iter() {
                if info.status == ShardStatus::Up {
                    target_ids.push(id);
                }
            }
        } else {
            let from = range.from.unwrap();
            let to = range.to.unwrap_or(from);
            let from_ms = from.and_utc().timestamp_millis();
            let to_ms = to.and_utc().timestamp_millis();

            for (&id, info) in shard_map.iter() {
                if info.status == ShardStatus::Up
                    && ranges_overlap(info.time_range, (from_ms, to_ms))
                {
                    target_ids.push(id);
                }
            }
        }

        if target_ids.is_empty() {
            return Err(DistributedError::NoShardsAvailable {
                reason: "all shards covering this range are Draining/Down/Recovering or no shards exist".into(),
            });
        }

        target_ids.sort();
        Ok(target_ids)
    }

    fn run_on_shard(&self, shard: &TimeWindowShard, q: &Query) -> Result<QueryResult, TqlError> {
        let graph: Arc<TemporalGraph> = Arc::new(shard.graph().clone());
        let engine = QueryEngine::new(graph);
        engine.execute(q)
    }
}

fn merge_into(dst: &mut QueryResult, src: QueryResult) {
    if src.rows.is_empty() && src.columns.is_empty() {
        return;
    }
    if dst.columns.is_empty() {
        dst.columns = src.columns;
    }
    dst.rows.extend(src.rows);
}

fn ranges_overlap(a: (i64, i64), b: (i64, i64)) -> bool {
    a.0 < b.1 && b.0 < a.1
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    use chrono::{Duration, NaiveDate, NaiveDateTime};
    use serde_json::Value;

    // POPRAVLJENO: Uvozimo raft_core unutar test modula
    use raft_core::{RaftNode, NodeState};
    use sharding::metadata_state_machine::{MetadataCommand, MetadataStateMachine};

    fn t(secs: i64) -> NaiveDateTime {
        NaiveDate::from_ymd_opt(2024, 1, 1)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap()
            + Duration::seconds(secs)
    }

    fn props() -> HashMap<String, Value> {
        HashMap::new()
    }

    async fn setup_metadata(shards: Vec<(u64, (i64, i64))>) -> Arc<MetadataClient> {
        let mut node = RaftNode::new(1, vec![]);
        node.state = NodeState::Leader;
        node.current_term = 1;
        node.state_machine = Some(Box::new(MetadataStateMachine::default()));

        let raft = Arc::new(tokio::sync::Mutex::new(node));
        let client = MetadataClient::new(raft.clone());

        for (id, range) in shards {
            let cmd = MetadataCommand::RegisterShard { shard_id: id, time_range: range };
            let bytes = bincode::serialize(&cmd).unwrap();
            // POPRAVLJENO: propose vraća Option<u64>, dodajemo let _ =
            let _ = raft.lock().await.propose(bytes);
        }

        Arc::new(client)
    }

    async fn cluster_with_two_shards() -> (Arc<ShardCluster>, Arc<MetadataClient>) {
        let mut c = ShardCluster::new(
            Duration::seconds(60),
            Duration::seconds(0),
            t(0),
        ).unwrap();

        c.ingest_node(t(10), "Host", props()).unwrap();
        c.ingest_node(t(20), "Host", props()).unwrap();
        c.ingest_node(t(90), "Host", props()).unwrap();
        c.ingest_node(t(100), "Host", props()).unwrap();

        let start_ms = t(0).and_utc().timestamp_millis();
        let end_ms = t(120).and_utc().timestamp_millis();
        let mid_ms = t(60).and_utc().timestamp_millis();

        let meta = setup_metadata(vec![
            (0, (start_ms, mid_ms)),
            (1, (mid_ms, end_ms)),
        ]).await;

        (Arc::new(c), meta)
    }

    #[tokio::test]
    async fn match_all_hosts_spans_both_shards() {
        let (cluster, meta) = cluster_with_two_shards().await;
        let engine = DistributedQueryEngine::new(meta, cluster);
        let res = engine.query("MATCH (a:Host) RETURN a").await.unwrap();
        assert_eq!(res.rows.len(), 4);
    }

    #[tokio::test]
    async fn empty_cluster_returns_explicit_error() {
        let cluster = Arc::new(
            ShardCluster::new(Duration::seconds(60), Duration::seconds(0), t(0)).unwrap()
        );
        let meta = setup_metadata(vec![]).await;
        let engine = DistributedQueryEngine::new(meta, cluster);

        let res = engine.query("MATCH (a:Host) RETURN a").await;

        assert!(matches!(res, Err(DistributedError::NoShardsAvailable { .. })));
    }

    #[tokio::test]
    async fn planner_selects_only_relevant_shards() {
        let (cluster, meta) = cluster_with_two_shards().await;
        let engine = DistributedQueryEngine::new(meta, cluster);

        let q = tql_parser::parse(
            "MATCH (a:Host) \
             WHERE a.created BETWEEN 1704067215000, 1704067225000 \
             RETURN a",
        ).unwrap();

        let shard_ids = engine.plan(&q).await.unwrap();
        assert_eq!(shard_ids.len(), 1, "expected only shard 0 to participate");
        assert_eq!(shard_ids[0], 0);
    }

    #[tokio::test]
    async fn planner_returns_all_shards_when_unbounded() {
        let (cluster, meta) = cluster_with_two_shards().await;
        let engine = DistributedQueryEngine::new(meta, cluster);

        let q = tql_parser::parse("MATCH (a:Host) RETURN a").unwrap();
        let shard_ids = engine.plan(&q).await.unwrap();
        assert_eq!(shard_ids.len(), 2);
    }
}