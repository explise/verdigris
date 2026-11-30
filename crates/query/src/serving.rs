//! Physical SQL execution boundary used by the serving shell. Both wire formats
//! receive the same pinned files, per-request limits and optional shared cache.
use crate::engine::{self, ArrowOutput, QueryCache, QueryLimits};
use crate::index::IndexedFile;
use crate::profile::QueryProfile;
use crate::{ScanExecutor, ScanFamily};
use async_trait::async_trait;
use object_store::ObjectStore;
use serde_json::Value;
use std::sync::Arc;

pub struct SqlRequest<'a> {
    pub store: Arc<dyn ObjectStore>,
    pub table: &'a str,
    pub files: &'a [IndexedFile],
    pub sql: &'a str,
    pub limits: &'a QueryLimits,
    pub cache: Option<&'a QueryCache>,
    pub profile: Option<&'a mut QueryProfile>,
}

pub struct JsonScan;
impl ScanFamily for JsonScan {
    type Request<'a> = SqlRequest<'a>;
    type Output = Vec<Value>;
}

pub struct ArrowScan;
impl ScanFamily for ArrowScan {
    type Request<'a> = SqlRequest<'a>;
    type Output = ArrowOutput;
}

pub trait ServingExecutor: ScanExecutor<JsonScan> + ScanExecutor<ArrowScan> {}
impl<T: ScanExecutor<JsonScan> + ScanExecutor<ArrowScan>> ServingExecutor for T {}

impl dyn ServingExecutor + '_ {
    pub async fn json(&self, request: SqlRequest<'_>) -> anyhow::Result<Vec<Value>> {
        ScanExecutor::<JsonScan>::scan(self, request).await
    }
    pub async fn arrow(&self, request: SqlRequest<'_>) -> anyhow::Result<ArrowOutput> {
        ScanExecutor::<ArrowScan>::scan(self, request).await
    }
}

pub struct DataFusionExecutor;

#[async_trait]
impl ScanExecutor<JsonScan> for DataFusionExecutor {
    async fn scan(&self, r: SqlRequest<'_>) -> anyhow::Result<Vec<Value>> {
        engine::query_table_json_profiled(
            r.store, r.table, r.files, r.sql, r.limits, r.cache, r.profile,
        )
        .await
    }
}

#[async_trait]
impl ScanExecutor<ArrowScan> for DataFusionExecutor {
    async fn scan(&self, r: SqlRequest<'_>) -> anyhow::Result<ArrowOutput> {
        engine::query_table_arrow_with_rows_profiled(
            r.store, r.table, r.files, r.sql, r.limits, r.cache, r.profile,
        )
        .await
    }
}
