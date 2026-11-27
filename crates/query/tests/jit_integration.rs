//! Integration tests for JIT. Verifies JIT output matches tree-walk exactly,
//! and that fallback kicks in for unsupported constructs.
//!
//! Run with: `cargo test -p query --features jit --test jit_integration`

#![cfg(feature = "jit")]

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{Duration, NaiveDate, NaiveDateTime};
use serde_json::json;
use temporal_graph::TemporalGraph;
use tql_parser::parse;

use query::engine::QueryEngine;

fn epoch() -> NaiveDateTime {
    NaiveDate::from_ymd_opt(1970, 1, 1).unwrap().and_hms_opt(0, 0, 0).unwrap()
}

fn ts(ms: i64) -> NaiveDateTime {
    epoch() + Duration::milliseconds(ms)
}

/// Build a graph with N edges, each with varying `correlation` (f64) and
/// `critical` (bool) properties. Serves as the workload for differential
/// testing JIT vs tree-walk.
fn build_test_graph(n_edges: usize) -> Arc<TemporalGraph> {
    let mut g = TemporalGraph::new(100); // 100 MB

    // Nodes (pretpostavljamo da add_node vraća NodeId)
    let mut props = HashMap::new();
    props.insert("critical".to_string(), json!(true));
    let n0 = g.add_node("a", props);

    let mut props = HashMap::new();
    props.insert("critical".to_string(), json!(false));
    let n1 = g.add_node("b", props);

    let mut props = HashMap::new();
    props.insert("critical".to_string(), json!(true));
    let n2 = g.add_node("c", props);

    let mut props = HashMap::new();
    props.insert("critical".to_string(), json!(false));
    let n3 = g.add_node("d", props);

    let nodes = [n0, n1, n2, n3];

    // Edges
    for i in 0..n_edges {
        let correlation = (i as f64) / (n_edges as f64); // 0.0 .. 1.0
        let critical = i % 3 == 0;
        let weight = (i % 10) as f64 / 10.0;

        let mut props = HashMap::new();
        props.insert("correlation".to_string(), json!(correlation));
        props.insert("critical".to_string(), json!(critical));
        props.insert("weight".to_string(), json!(weight));

        let src = nodes[i % 4];
        let tgt = nodes[(i + 1) % 4];
        let start = ts((i as i64) * 1000);
        let end = ts((i as i64) * 1000 + 500);

        g.add_edge(src, tgt, "r", start, end, props);
    }

    Arc::new(g)
}

fn assert_same_results(graph: Arc<TemporalGraph>, tql: &str) {
    let tw = QueryEngine::new(graph.clone());
    let jit = QueryEngine::new_with_jit(graph.clone());

    let q = parse(tql).expect("parse");
    let r_tw = tw.execute(&q).expect("tree-walk execute");
    let r_jit = jit.execute(&q).expect("jit execute");

    assert_eq!(r_tw.columns, r_jit.columns, "column mismatch for: {}", tql);
    assert_eq!(
        r_tw.rows.len(), r_jit.rows.len(),
        "row count mismatch for: {} (tw={}, jit={})",
        tql, r_tw.rows.len(), r_jit.rows.len()
    );

    // Row-by-row cell comparison
    for (i, (a, b)) in r_tw.rows.iter().zip(r_jit.rows.iter()).enumerate() {
        assert_eq!(a.cells.len(), b.cells.len(), "cell count mismatch at row {} for: {}", i, tql);
        for (j, (ca, cb)) in a.cells.iter().zip(b.cells.iter()).enumerate() {
            assert_eq!(
                format!("{:?}", ca), format!("{:?}", cb),
                "cell ({},{}) mismatch for: {}", i, j, tql
            );
        }
    }
}

// ─── Tests ────────────────────────────────────────────────────────────

#[test]
fn jit_matches_treewalk_simple_numeric_gt() {
    let g = build_test_graph(100);
    assert_same_results(g, "MATCH (a)-[r]->(b) WHERE r.correlation > 0.8 RETURN a, b");
}

#[test]
fn jit_matches_treewalk_simple_numeric_lt() {
    let g = build_test_graph(100);
    assert_same_results(g, "MATCH (a)-[r]->(b) WHERE r.correlation < 0.2 RETURN a, b");
}

#[test]
fn jit_matches_treewalk_bool_eq() {
    let g = build_test_graph(100);
    assert_same_results(g, "MATCH (a)-[r]->(b) WHERE r.critical = true RETURN a, b");
}

#[test]
fn jit_matches_treewalk_and_two_props() {
    let g = build_test_graph(100);
    assert_same_results(
        g,
        "MATCH (a)-[r]->(b) WHERE r.correlation > 0.5 AND r.critical = true RETURN a, b",
    );
}

#[test]
fn jit_matches_treewalk_three_props() {
    let g = build_test_graph(200);
    assert_same_results(
        g,
        "MATCH (a)-[r]->(b) WHERE r.correlation > 0.3 AND r.critical = false AND r.weight > 0.5 RETURN a, b",
    );
}

#[test]
fn jit_matches_treewalk_node_property() {
    let g = build_test_graph(50);
    assert_same_results(g, "MATCH (a)-[r]->(b) WHERE a.critical = true RETURN a, b");
}

#[test]
fn jit_matches_treewalk_ne_operator() {
    let g = build_test_graph(100);
    assert_same_results(g, "MATCH (a)-[r]->(b) WHERE r.correlation != 0.5 RETURN a, b");
}

#[test]
fn jit_matches_treewalk_ge_le() {
    let g = build_test_graph(100);
    assert_same_results(g.clone(), "MATCH (a)-[r]->(b) WHERE r.correlation >= 0.4 RETURN a, b");
    assert_same_results(g, "MATCH (a)-[r]->(b) WHERE r.correlation <= 0.6 RETURN a, b");
}

// ─── Fallback tests ───────────────────────────────────────────────────

#[test]
fn jit_falls_back_for_temporal_condition() {
    let g = build_test_graph(50);
    let jit_engine = QueryEngine::new_with_jit(g);
    let q = parse(
        "MATCH (a)-[r]->(b) WHERE r.start WITHIN 100ms RETURN a, b"
    ).expect("parse");
    let result = jit_engine.execute(&q);
    assert!(result.is_ok(), "fallback should not error: {:?}", result.err());
}

#[test]
fn jit_falls_back_for_property_vs_property() {
    let g = build_test_graph(50);
    let jit_engine = QueryEngine::new_with_jit(g);
    let q = parse(
        "MATCH (a)-[r]->(b) WHERE r.correlation = r.weight RETURN a, b"
    ).expect("parse");
    let result = jit_engine.execute(&q);
    assert!(result.is_ok(), "fallback should not error: {:?}", result.err());
}

// ─── Cache behavior ───────────────────────────────────────────────────

#[test]
fn jit_cache_hits_on_repeated_query() {
    let g = build_test_graph(100);
    let engine = QueryEngine::new_with_jit(g);
    let tql = "MATCH (a)-[r]->(b) WHERE r.correlation > 0.5 RETURN a, b";
    let q = parse(tql).expect("parse");

    engine.execute(&q).expect("first execute");
    let (hits_1, misses_1) = engine.jit_stats().unwrap();
    assert_eq!(misses_1, 1, "first query should be a miss");
    assert_eq!(hits_1, 0, "first query should have no hits");

    engine.execute(&q).expect("second execute");
    let (hits_2, misses_2) = engine.jit_stats().unwrap();
    assert_eq!(misses_2, 1, "second query should not compile again");
    assert_eq!(hits_2, 1, "second query should hit cache");
}

#[test]
fn treewalk_engine_has_no_jit_stats() {
    let g = build_test_graph(10);
    let engine = QueryEngine::new(g);
    assert!(engine.jit_stats().is_none(), "plain engine should not have JIT");
}

// ─── Correctness under edge cases ─────────────────────────────────────

#[test]
fn jit_handles_empty_result_gracefully() {
    let g = build_test_graph(50);
    assert_same_results(g, "MATCH (a)-[r]->(b) WHERE r.correlation > 1.5 RETURN a, b");
}

#[test]
fn jit_handles_all_match() {
    let g = build_test_graph(50);
    assert_same_results(g, "MATCH (a)-[r]->(b) WHERE r.correlation >= 0.0 RETURN a, b");
}

#[test]
fn jit_handles_missing_property() {
    let g = build_test_graph(20);
    assert_same_results(g, "MATCH (a)-[r]->(b) WHERE r.missing > 0.5 RETURN a, b");
}