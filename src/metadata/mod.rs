mod memory;
#[cfg(feature = "postgres")]
mod postgres;
#[cfg(feature = "sqlite")]
mod sqlite;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio_util::sync::CancellationToken;

use crate::config::Config;
use crate::metrics::Metrics;
use crate::model::{ActionResult, Digest, TaskActionManifest};
use crate::storage::PutOutcome;

pub use memory::MemoryMetadata;
#[cfg(feature = "postgres")]
pub use postgres::PostgresMetadata;
#[cfg(feature = "sqlite")]
pub use sqlite::{SqliteMetadata, SqliteOptions};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitOutcome {
    Created,
    AlreadyExists,
    Conflict,
}

pub struct ManifestRecord {
    pub etag: String,
    pub manifest: TaskActionManifest,
}

/// What a metadata sweep removed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SweepOutcome {
    pub blobs: u64,
    pub action_results: u64,
    pub manifests: u64,
}

/// Connections of a metadata pool, read when metrics are scraped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolStats {
    pub max: u32,
    pub open: u32,
    pub idle: usize,
}

/// File sizes of an embedded metadata store, read when metrics are scraped.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StorageStats {
    pub database_bytes: u64,
    pub wal_bytes: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ManifestCommitOutcome {
    Created,
    Updated,
    PreconditionFailed,
}

/// Returned when a write operation is attempted against a read-only metadata
/// store (for example during a zero-downtime upgrade cutover).
#[derive(Debug, thiserror::Error)]
#[error("metadata store is in read-only mode")]
pub struct MetadataReadOnlyError;

#[async_trait]
pub trait MetadataStore: Send + Sync {
    async fn visible_blobs(
        &self,
        namespace: &str,
        digests: &[Digest],
    ) -> jdx_err::Result<Vec<Digest>>;
    async fn blob_visible(&self, namespace: &str, digest: &Digest) -> jdx_err::Result<bool> {
        Ok(!self
            .visible_blobs(namespace, std::slice::from_ref(digest))
            .await?
            .is_empty())
    }
    /// Record that a namespace holds this blob.
    ///
    /// `stored` is what the upload did to the object, and it decides whether
    /// the recorded age restarts. A `Created` object's age in storage starts
    /// now; an `AlreadyExists` one keeps the age it already had, because the
    /// put was refused and the object was not rewritten. Moving metadata
    /// forward for an object that did not move is what leaves a row outliving
    /// the object a lifecycle rule expires.
    async fn register_blob(
        &self,
        namespace: &str,
        digest: &Digest,
        stored: PutOutcome,
    ) -> jdx_err::Result<()>;
    /// Forget that a namespace holds a blob storage no longer has.
    ///
    /// A lifecycle rule or an operator can delete an object while its row
    /// still says it is there, and a client told a blob exists never uploads
    /// it again. Dropping the row makes the next missing-blob query report it,
    /// whatever the retention and sweep ages are.
    async fn forget_blob(&self, namespace: &str, digest: &Digest) -> jdx_err::Result<()>;
    /// Record that these blobs were served to a client.
    ///
    /// `namespace_blobs.last_accessed_at` otherwise only ever holds the time a
    /// blob was uploaded, which would make a future garbage collector evict the
    /// blobs a build depends on most. Recording an access is best-effort and
    /// must never fail a read; stores without durable metadata do nothing.
    async fn touch_blobs(&self, _namespace: &str, _digests: &[Digest]) -> jdx_err::Result<()> {
        Ok(())
    }
    async fn get(&self, namespace: &str, action: &Digest) -> jdx_err::Result<Option<ActionResult>>;
    /// Look up several action results at once, returning only the ones held.
    ///
    /// A client asking about a whole build's actions would otherwise cost one
    /// query per action. The default implementation is the loop that describes,
    /// which a store with no way to ask for many rows at once cannot improve on.
    async fn get_batch(
        &self,
        namespace: &str,
        actions: &[Digest],
    ) -> jdx_err::Result<Vec<ActionResult>> {
        let mut results = Vec::new();
        for action in actions {
            if let Some(result) = self.get(namespace, action).await? {
                results.push(result);
            }
        }
        Ok(results)
    }
    /// Which of these actions have a result in this namespace.
    ///
    /// The same question as [`Self::get_batch`] without reading the results,
    /// for a manifest that can name thousands of actions.
    async fn held_actions(
        &self,
        namespace: &str,
        actions: &[Digest],
    ) -> jdx_err::Result<Vec<Digest>> {
        let mut held = Vec::new();
        for action in actions {
            if self.get(namespace, action).await?.is_some() {
                held.push(action.clone());
            }
        }
        Ok(held)
    }
    async fn commit(
        &self,
        namespace: &str,
        action: &Digest,
        result: &ActionResult,
    ) -> jdx_err::Result<CommitOutcome>;
    async fn get_manifest(
        &self,
        namespace: &str,
        key: &Digest,
    ) -> jdx_err::Result<Option<ManifestRecord>>;
    async fn commit_manifest(
        &self,
        namespace: &str,
        key: &Digest,
        expected_etag: Option<&str>,
        etag: &str,
        manifest: &TaskActionManifest,
    ) -> jdx_err::Result<ManifestCommitOutcome>;
    /// Drop metadata for objects storage has already expired.
    ///
    /// Stores without durable metadata have nothing to sweep.
    async fn sweep(&self, _older_than_days: u32) -> jdx_err::Result<SweepOutcome> {
        Ok(SweepOutcome::default())
    }
    /// Drop expired metadata in bounded transactions while serving live traffic.
    async fn sweep_online(
        &self,
        older_than_days: u32,
        _batch_size: usize,
        _cancel: CancellationToken,
    ) -> jdx_err::Result<SweepOutcome> {
        self.sweep(older_than_days).await
    }
    /// Stores without a connection pool have nothing to report.
    fn pool_stats(&self) -> Option<PoolStats> {
        None
    }
    /// File-backed embedded stores report main DB and WAL sizes on scrape.
    fn storage_stats(&self) -> Option<StorageStats> {
        None
    }
    /// Whether this metadata store is currently in read-only mode.
    fn is_read_only(&self) -> bool {
        false
    }
    /// Transition this metadata store into read-only mode, draining in-flight
    /// writes, checkpointing any WAL, and releasing exclusive writer locks
    /// while continuing to serve reads. Idempotent.
    async fn enter_read_only(&self) -> jdx_err::Result<()> {
        Ok(())
    }
    /// Gracefully drain pending writes and close connections before process exit.
    async fn shutdown(&self) -> jdx_err::Result<()> {
        Ok(())
    }
}

/// Construct a metadata store from a database URL using default backend options.
#[allow(dead_code)]
pub async fn from_url(
    url: &str,
    max_connections: u32,
    acquire_timeout: Duration,
    max_lifetime: Option<Duration>,
) -> jdx_err::Result<Arc<dyn MetadataStore>> {
    from_url_with_metrics(
        url,
        max_connections,
        acquire_timeout,
        max_lifetime,
        #[cfg(feature = "sqlite")]
        SqliteOptions::default(),
        Arc::new(Metrics::new()),
    )
    .await
}

/// Construct a metadata store from CLI/environment configuration and a shared metrics registry.
pub async fn from_config(
    config: &Config,
    metrics: Arc<Metrics>,
) -> jdx_err::Result<Arc<dyn MetadataStore>> {
    from_url_with_metrics(
        &config.database_url,
        config.database_max_connections,
        Duration::from_secs(config.database_acquire_timeout),
        (config.database_max_lifetime > 0)
            .then(|| Duration::from_secs(config.database_max_lifetime)),
        #[cfg(feature = "sqlite")]
        SqliteOptions {
            writer_queue_capacity: config.sqlite_writer_queue_capacity as usize,
            busy_timeout: Duration::from_secs(config.sqlite_busy_timeout),
            queue_wait_timeout: Duration::from_secs(config.sqlite_queue_wait_timeout),
            synchronous: config.sqlite_synchronous,
            read_only: config.read_only,
        },
        metrics,
    )
    .await
}

async fn from_url_with_metrics(
    url: &str,
    max_connections: u32,
    acquire_timeout: Duration,
    max_lifetime: Option<Duration>,
    #[cfg(feature = "sqlite")] sqlite_options: SqliteOptions,
    metrics: Arc<Metrics>,
) -> jdx_err::Result<Arc<dyn MetadataStore>> {
    let _ = (max_connections, acquire_timeout, max_lifetime, &metrics);
    if url == "memory://" {
        return Ok(Arc::new(MemoryMetadata::default()));
    }
    if url.starts_with("sqlite:") {
        #[cfg(feature = "sqlite")]
        {
            return Ok(Arc::new(
                SqliteMetadata::connect(url, max_connections, sqlite_options, metrics).await?,
            ));
        }
        #[cfg(not(feature = "sqlite"))]
        {
            return Err(jdx_err::err!(
                "sqlite metadata backend is not enabled in this build (rebuild with --features sqlite)"
            ));
        }
    }
    if url.starts_with("postgres://") || url.starts_with("postgresql://") {
        #[cfg(feature = "postgres")]
        {
            return Ok(Arc::new(
                PostgresMetadata::connect(url, max_connections, acquire_timeout, max_lifetime)
                    .await?,
            ));
        }
        #[cfg(not(feature = "postgres"))]
        {
            return Err(jdx_err::err!(
                "postgres metadata backend is not enabled in this build (rebuild with --features postgres)"
            ));
        }
    }
    Err(jdx_err::err!(
        "unsupported database URL scheme; expected memory://, sqlite://..., or postgres://..."
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn rejects_unknown_database_url_without_falling_back_to_memory() {
        let err = from_url("mysql://localhost/cache", 4, Duration::from_secs(5), None)
            .await
            .err()
            .expect("unsupported URL must fail");
        assert!(err.to_string().contains("unsupported database URL scheme"));
    }

    #[tokio::test]
    async fn accepts_memory_database_url() {
        let store = from_url("memory://", 4, Duration::from_secs(5), None)
            .await
            .expect("memory:// should succeed");
        assert!(store.pool_stats().is_none());
    }
}
