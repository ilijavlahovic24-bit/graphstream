use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use blake3;
use lru::LruCache;
use tql_parser::ast::WhereClause;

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
}

impl QueryCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: Mutex::new(LruCache::new(NonZeroUsize::new(capacity).unwrap())),
            compiler: JitCompiler::new(),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    pub fn get_or_compile(&self, w: &WhereClause) -> Result<Arc<CompiledKernel>, JitError> {
        let key = hash_where(w);
        if let Some(k) = self.inner.lock().unwrap().get(&key) {
            self.hits.fetch_add(1, Ordering::Relaxed);
            return Ok(k.clone());
        }
        self.misses.fetch_add(1, Ordering::Relaxed);

        let program = lower_where(w)?;
        typecheck(&program)?;
        let kernel = Arc::new(self.compiler.compile(&program)?);
        self.inner.lock().unwrap().put(key, kernel.clone());
        Ok(kernel)
    }

    pub fn stats(&self) -> (u64, u64) {
        (self.hits.load(Ordering::Relaxed), self.misses.load(Ordering::Relaxed))
    }
}

fn hash_where(w: &WhereClause) -> [u8; 32] {
    *blake3::hash(format!("{:?}", w).as_bytes()).as_bytes()
}