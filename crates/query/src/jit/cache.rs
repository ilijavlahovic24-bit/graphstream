use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use lru::LruCache;
use tql_parser::ast::*;

use super::codegen::{CodegenError, CompiledKernel, JitCompiler};
use super::lower::{lower_where, LowerError};
use super::typecheck::{typecheck, TypeError};

#[derive(Debug, thiserror::Error)]
pub enum JitError {
    #[error("lowering: {0}")]
    Lower(#[from] LowerError),
    #[error("typecheck: {0}")]
    Type(#[from] TypeError),
    #[error("codegen: {0}")]
    Codegen(#[from] CodegenError),
}

pub struct QueryCache {
    inner: Mutex<LruCache<[u8; 32], Arc<CompiledKernel>>>,
    compiler: JitCompiler,
    hits: AtomicU64,
    misses: AtomicU64,
    compiled: AtomicU64,
}

impl QueryCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: Mutex::new(LruCache::new(NonZeroUsize::new(capacity).unwrap())),
            compiler: JitCompiler::new(),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            compiled: AtomicU64::new(0),
        }
    }

    pub fn get_or_compile(
        &self,
        w: &WhereClause,
    ) -> Result<Arc<CompiledKernel>, JitError> {
        let key = hash_where(w);

        // Lock se drži samo za lookup, ne tokom kompajliranja.
        {
            let mut cache = self.inner.lock().unwrap();
            if let Some(kernel) = cache.get(&key) {
                self.hits.fetch_add(1, Ordering::Relaxed);
                return Ok(Arc::clone(kernel));
            }
        }

        self.misses.fetch_add(1, Ordering::Relaxed);

        let program = lower_where(w)?;
        typecheck(&program)?;
        let kernel = Arc::new(self.compiler.compile(&program)?);

        let mut cache = self.inner.lock().unwrap();
        // Ako je neka druga nit u međuvremenu kompajlirala isti upit, koristi njen kernel.
        if let Some(existing) = cache.get(&key) {
            return Ok(Arc::clone(existing));
        }
        cache.put(key, Arc::clone(&kernel));
        self.compiled.fetch_add(1, Ordering::Relaxed);

        Ok(kernel)
    }

    pub fn stats(&self) -> (u64, u64) {
        (self.hits.load(Ordering::Relaxed), self.misses.load(Ordering::Relaxed))
    }

    pub fn compiled(&self) -> u64 {
        self.compiled.load(Ordering::Relaxed)
    }
}

// ─── Deterministički heš za WhereClause ────────────────────────────────

fn hash_where(w: &WhereClause) -> [u8; 32] {
    let mut out = [0u8; 32];
    for salt in 0..4usize {
        let mut hasher = DefaultHasher::new();
        (salt as u64).hash(&mut hasher);
        hash_where_clause(w, &mut hasher);
        let h = hasher.finish();
        out[salt * 8..salt * 8 + 8].copy_from_slice(&h.to_le_bytes());
    }
    out
}

fn hash_where_clause(w: &WhereClause, hasher: &mut impl Hasher) {
    for cond in &w.conditions {
        hash_condition(cond, hasher);
    }
}

fn hash_condition(c: &Condition, hasher: &mut impl Hasher) {
    match c {
        Condition::At(x) => {
            0u8.hash(hasher);
            hash_time_expr(&x.subject, hasher);
            hash_time_expr(&x.instant, hasher);
        }
        Condition::Between(x) => {
            1u8.hash(hasher);
            hash_time_expr(&x.subject, hasher);
            hash_time_expr(&x.t1, hasher);
            hash_time_expr(&x.t2, hasher);
        }
        Condition::During(x) => {
            2u8.hash(hasher);
            hash_time_expr(&x.subject, hasher);
            hash_time_expr(&x.t1, hasher);
            hash_time_expr(&x.t2, hasher);
        }
        Condition::Ordering(x) => {
            3u8.hash(hasher);
            hash_time_expr(&x.left, hasher);
            hash_time_expr(&x.right, hasher);
            hash_order(&x.order, hasher);
        }
        Condition::Within(x) => {
            4u8.hash(hasher);
            hash_time_expr(&x.t1, hasher);
            hash_time_expr(&x.t2, hasher);
            hash_duration(&x.duration, hasher);
            hash_cmp_op(&x.op, hasher);
        }
        Condition::Diff(x) => {
            5u8.hash(hasher);
            hash_time_expr(&x.t1, hasher);
            hash_time_expr(&x.t2, hasher);
            hash_property_ref(&x.property, hasher);
            hash_cmp_op(&x.op, hasher);
            hash_value(&x.value, hasher);
        }
        Condition::Property(x) => {
            6u8.hash(hasher);
            hash_property_condition(x, hasher);
        }
    }
}

fn hash_property_condition(pc: &PropertyCondition, hasher: &mut impl Hasher) {
    match pc {
        PropertyCondition::Value { left, op, right } => {
            0u8.hash(hasher);
            hash_property_ref(left, hasher);
            hash_cmp_op(op, hasher);
            hash_value(right, hasher);
        }
        PropertyCondition::Property { left, op, right } => {
            1u8.hash(hasher);
            hash_property_ref(left, hasher);
            hash_cmp_op(op, hasher);
            hash_property_ref(right, hasher);
        }
    }
}

fn hash_time_expr(te: &TimeExpr, hasher: &mut impl Hasher) {
    match te {
        TimeExpr::Timestamp(ts) => {
            0u8.hash(hasher);
            ts.hash(hasher);
        }
        TimeExpr::Variable(s) => {
            1u8.hash(hasher);
            s.hash(hasher);
        }
        TimeExpr::Property(pref) => {
            2u8.hash(hasher);
            hash_property_ref(pref, hasher);
        }
    }
}

fn hash_property_ref(pref: &PropertyRef, hasher: &mut impl Hasher) {
    pref.binding.hash(hasher);
    pref.property.hash(hasher);
}

fn hash_cmp_op(op: &ComparisonOp, hasher: &mut impl Hasher) {
    let v = match op {
        ComparisonOp::Eq => 0u8,
        ComparisonOp::NotEq => 1,
        ComparisonOp::Lt => 2,
        ComparisonOp::Le => 3,
        ComparisonOp::Gt => 4,
        ComparisonOp::Ge => 5,
    };
    v.hash(hasher);
}

fn hash_value(v: &Value, hasher: &mut impl Hasher) {
    match v {
        Value::Int(i) => { 0u8.hash(hasher); i.hash(hasher); }
        Value::Float(f) => { 1u8.hash(hasher); f.to_bits().hash(hasher); }
        Value::String(s) => { 2u8.hash(hasher); s.hash(hasher); }
        Value::Bool(b) => { 3u8.hash(hasher); b.hash(hasher); }
        Value::Null => { 4u8.hash(hasher); }
    }
}

fn hash_duration(d: &Duration, hasher: &mut impl Hasher) {
    d.value.to_bits().hash(hasher);
    hash_time_unit(&d.unit, hasher);
}

fn hash_time_unit(u: &TimeUnit, hasher: &mut impl Hasher) {
    let v = match u {
        TimeUnit::Milliseconds => 0u8,
        TimeUnit::Seconds => 1,
        TimeUnit::Minutes => 2,
        TimeUnit::Hours => 3,
        TimeUnit::Days => 4,
    };
    v.hash(hasher);
}

fn hash_order(o: &Order, hasher: &mut impl Hasher) {
    let v = match o {
        Order::Before => 0u8,
        Order::After => 1,
    };
    v.hash(hasher);
}