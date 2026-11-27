//! LLVM JIT for TQL WHERE clauses.

pub mod ir;
pub mod lower;
pub mod typecheck;
pub mod codegen;
pub mod cache;

pub use cache::{JitError, QueryCache};
pub use codegen::CompiledKernel;

use temporal_graph::TemporalGraph;
use crate::binding::{Binding, BoundValue};
use serde_json::Value as JsonValue;

/// Pre-extracted batch: flat typed arrays per slot.
pub struct ExtractedBatch {
    /// F64 slots, laid out as [slot0[0..n], slot1[0..n], ...]
    pub f64_data: Vec<f64>,
    /// Bool slots (0/1), laid out as [slot0[0..n], slot1[0..n], ...]
    pub bool_data: Vec<u8>,
    pub n: usize,
    pub n_f64_slots: usize,
    pub n_bool_slots: usize,
}

pub fn extract_batch(
    slots: &[ir::SlotDef],
    bindings: &[Binding],
    graph: &TemporalGraph,
) -> ExtractedBatch {
    let n = bindings.len();
    let n_f64_slots = slots.iter().filter(|s| matches!(s, ir::SlotDef::F64 { .. })).count();
    let n_bool_slots = slots.iter().filter(|s| matches!(s, ir::SlotDef::Bool { .. })).count();

    let mut f64_data = vec![f64::NAN; n_f64_slots * n];
    let mut bool_data = vec![0u8; n_bool_slots * n];

    let mut f64_idx = 0;
    let mut bool_idx = 0;

    for slot in slots {
        match slot {
            ir::SlotDef::F64 { binding, property } => {
                for (i, b) in bindings.iter().enumerate() {
                    f64_data[f64_idx * n + i] = extract_f64(b, binding, property, graph);
                }
                f64_idx += 1;
            }
            ir::SlotDef::Bool { binding, property } => {
                for (i, b) in bindings.iter().enumerate() {
                    bool_data[bool_idx * n + i] = extract_bool(b, binding, property, graph) as u8;
                }
                bool_idx += 1;
            }
        }
    }

    ExtractedBatch { f64_data, bool_data, n, n_f64_slots, n_bool_slots }
}

pub fn run_kernel(kernel: &CompiledKernel, batch: &ExtractedBatch) -> Vec<bool> {
    let mut out = vec![0u8; batch.n];
    unsafe {
        (kernel.func)(
            batch.f64_data.as_ptr(),
            batch.bool_data.as_ptr(),
            batch.n,
            out.as_mut_ptr(),
        );
    }
    out.into_iter().map(|b| b != 0).collect()
}

fn extract_f64(b: &Binding, binding: &str, property: &str, graph: &TemporalGraph) -> f64 {
    match b.get(binding) {
        Some(BoundValue::Node(id)) => graph.node(id)
            .and_then(|n| n.properties.get(property))
            .and_then(|v| v.as_f64().or_else(|| v.as_i64().map(|n| n as f64)))
            .unwrap_or(f64::NAN),
        Some(BoundValue::Edge(id, iv)) => graph.edge(id)
            .and_then(|e| e.intervals.iter().find(|x| x.start_time == iv.start && x.end_time == iv.end))
            .and_then(|x| x.properties.get(property))
            .and_then(|v| v.as_f64().or_else(|| v.as_i64().map(|n| n as f64)))
            .unwrap_or(f64::NAN),
        None => f64::NAN,
    }
}

fn extract_bool(b: &Binding, binding: &str, property: &str, graph: &TemporalGraph) -> bool {
    match b.get(binding) {
        Some(BoundValue::Node(id)) => graph.node(id)
            .and_then(|n| n.properties.get(property))
            .and_then(|v| v.as_bool())
            .unwrap_or(false),
        Some(BoundValue::Edge(id, iv)) => graph.edge(id)
            .and_then(|e| e.intervals.iter().find(|x| x.start_time == iv.start && x.end_time == iv.end))
            .and_then(|x| x.properties.get(property))
            .and_then(|v| v.as_bool())
            .unwrap_or(false),
        None => false,
    }
}