use prometheus_client::{
    encoding::{EncodeLabelSet, text::encode},
    metrics::{counter::Counter, family::Family, gauge::Gauge, histogram::Histogram, info::Info},
    registry::Registry,
};
use std::{sync::Arc, time::Duration, time::Instant};

use crate::metadata::{PoolStats, StorageStats, SweepOutcome};

type HistogramFamily = Family<OutcomeLabels, Histogram, fn() -> Histogram>;

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct BuildLabels {
    version: &'static str,
    revision: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct KindLabels {
    kind: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct StateLabels {
    state: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct OutcomeLabels {
    outcome: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct TableLabels {
    table: &'static str,
}

pub struct Metrics {
    registry: Registry,
    blob_hits: Counter,
    blob_misses: Counter,
    blob_uploads: Counter,
    blob_pack_uploads: Counter,
    action_hits: Counter,
    action_batches: Counter,
    action_batch_misses: Counter,
    manifest_predictions_evicted: Counter,
    action_misses: Counter,
    action_commits: Counter,
    pack_requests: Family<OutcomeLabels, Counter>,
    pack_in_flight: Gauge,
    pack_blobs: Family<KindLabels, Counter>,
    pack_bytes: Family<KindLabels, Counter>,
    pack_duration: HistogramFamily,
    pack_time_to_first_byte: Histogram,
    pack_metadata_query_duration: HistogramFamily,
    pack_storage_gets: Family<OutcomeLabels, Counter>,
    pack_storage_get_duration: HistogramFamily,
    storage_put_duration: HistogramFamily,
    storage_get_duration: HistogramFamily,
    database_pool_connections: Family<StateLabels, Gauge>,
    database_pool_max_connections: Gauge,
    sqlite_writer_queue_depth: Gauge,
    sqlite_writer_queue_wait: Histogram,
    sqlite_writer_transaction_duration: Histogram,
    sqlite_writer_total_duration: Histogram,
    sqlite_writer_transactions: Family<OutcomeLabels, Counter>,
    sqlite_writer_failed_transactions: Counter,
    sqlite_database_size_bytes: Gauge,
    sqlite_wal_size_bytes: Gauge,
    maintenance_runs: Family<OutcomeLabels, Counter>,
    maintenance_duration: HistogramFamily,
    maintenance_deleted_records: Family<TableLabels, Counter>,
    read_only: Gauge,
    read_only_rejected_writes: Counter,
}

impl Metrics {
    pub fn new() -> Self {
        let mut registry = Registry::with_prefix("mbx_cache");
        registry.register(
            "build",
            "Build information for the running mbx-cache process",
            Info::new(BuildLabels {
                version: env!("CARGO_PKG_VERSION"),
                revision: option_env!("MBX_CACHE_BUILD_REVISION").unwrap_or("unknown"),
            }),
        );

        let blob_hits = Counter::default();
        registry.register(
            "blob_hits",
            "Blob reads served by single or packed transfers",
            blob_hits.clone(),
        );
        let blob_misses = Counter::default();
        registry.register(
            "blob_misses",
            "Blob lookups that missed in metadata or object storage",
            blob_misses.clone(),
        );
        let blob_uploads = Counter::default();
        registry.register(
            "blob_uploads",
            "Blob uploads accepted by the service",
            blob_uploads.clone(),
        );
        let blob_pack_uploads = Counter::default();
        registry.register(
            "blob_pack_uploads",
            "Framed multi-blob uploads accepted by the service",
            blob_pack_uploads.clone(),
        );
        let action_batches = Counter::default();
        registry.register(
            "action_batches",
            "Batched action-result lookups answered by the service",
            action_batches.clone(),
        );
        let action_batch_misses = Counter::default();
        registry.register(
            "action_batch_misses",
            "Action-result lookups in a batch that did not find a result, also counted in action_misses",
            action_batch_misses.clone(),
        );
        let manifest_predictions_evicted = Counter::default();
        registry.register(
            "manifest_predictions_evicted",
            "Predictions left out of a served action manifest because their result is gone",
            manifest_predictions_evicted.clone(),
        );
        let action_hits = Counter::default();
        registry.register(
            "action_hits",
            "Action-result lookups that found a result",
            action_hits.clone(),
        );
        let action_misses = Counter::default();
        registry.register(
            "action_misses",
            "Action-result lookups that did not find a result",
            action_misses.clone(),
        );
        let action_commits = Counter::default();
        registry.register(
            "action_commits",
            "Action-result commit attempts",
            action_commits.clone(),
        );

        let pack_requests = Family::default();
        registry.register(
            "pack_requests",
            "Accepted blob-pack response streams by terminal outcome",
            pack_requests.clone(),
        );
        let pack_in_flight = Gauge::default();
        registry.register(
            "pack_in_flight",
            "Blob-pack response streams currently in flight",
            pack_in_flight.clone(),
        );
        let pack_blobs = Family::default();
        registry.register(
            "pack_blobs",
            "Blobs requested, served, or missing in served packs, or accepted in uploaded packs",
            pack_blobs.clone(),
        );
        let pack_bytes = Family::default();
        registry.register(
            "pack_bytes",
            "Declared blob bytes requested or payload bytes served in blob packs",
            pack_bytes.clone(),
        );
        let pack_duration = histogram_family();
        registry.register(
            "pack_duration_seconds",
            "Blob-pack request duration through response-body completion",
            pack_duration.clone(),
        );
        let pack_time_to_first_byte = duration_histogram();
        registry.register(
            "pack_time_to_first_byte_seconds",
            "Time from entering the blob-pack handler until its first response byte",
            pack_time_to_first_byte.clone(),
        );
        let pack_metadata_query_duration = histogram_family();
        registry.register(
            "pack_metadata_query_duration_seconds",
            "Namespace visibility query duration for blob packs",
            pack_metadata_query_duration.clone(),
        );
        let pack_storage_gets = Family::default();
        registry.register(
            "pack_storage_gets",
            "Blob-store GET attempts made for blob packs",
            pack_storage_gets.clone(),
        );
        let pack_storage_get_duration = histogram_family();
        registry.register(
            "pack_storage_get_duration_seconds",
            "Time to receive blob-store GET response headers for blob packs",
            pack_storage_get_duration.clone(),
        );
        let storage_put_duration = histogram_family();
        registry.register(
            "storage_put_duration_seconds",
            "Artifact upload duration to the configured object store",
            storage_put_duration.clone(),
        );
        let storage_get_duration = histogram_family();
        registry.register(
            "storage_get_duration_seconds",
            "Artifact download duration from the configured object store",
            storage_get_duration.clone(),
        );
        let database_pool_connections = Family::default();
        registry.register(
            "database_pool_connections",
            "Open metadata database connections, idle or in use by a request",
            database_pool_connections.clone(),
        );
        let database_pool_max_connections = Gauge::default();
        registry.register(
            "database_pool_max_connections",
            "Metadata database connections the pool may open; requests wait once all are in use",
            database_pool_max_connections.clone(),
        );

        let sqlite_writer_queue_depth = Gauge::default();
        registry.register(
            "sqlite_writer_queue_depth",
            "Admitted and in-flight writes in the SQLite sole-writer queue",
            sqlite_writer_queue_depth.clone(),
        );
        let sqlite_writer_queue_wait = sqlite_duration_histogram();
        registry.register(
            "sqlite_writer_queue_wait_seconds",
            "Time a SQLite write waited in the sole-writer queue before transaction execution",
            sqlite_writer_queue_wait.clone(),
        );
        let sqlite_writer_transaction_duration = sqlite_duration_histogram();
        registry.register(
            "sqlite_writer_transaction_duration_seconds",
            "SQLite sole-writer transaction execution and commit duration",
            sqlite_writer_transaction_duration.clone(),
        );
        let sqlite_writer_total_duration = sqlite_duration_histogram();
        registry.register(
            "sqlite_writer_total_duration_seconds",
            "End-to-end SQLite sole-writer write duration from admission through completion",
            sqlite_writer_total_duration.clone(),
        );
        let sqlite_writer_transactions = Family::default();
        registry.register(
            "sqlite_writer_transactions",
            "SQLite sole-writer write attempts by terminal outcome",
            sqlite_writer_transactions.clone(),
        );
        let sqlite_writer_failed_transactions = Counter::default();
        registry.register(
            "sqlite_writer_failed_transactions",
            "SQLite sole-writer transactions that rolled back, failed, were rejected, or lost their reply",
            sqlite_writer_failed_transactions.clone(),
        );
        let sqlite_database_size_bytes = Gauge::default();
        registry.register(
            "sqlite_database_size_bytes",
            "SQLite main database file size in bytes",
            sqlite_database_size_bytes.clone(),
        );
        let sqlite_wal_size_bytes = Gauge::default();
        registry.register(
            "sqlite_wal_size_bytes",
            "SQLite write-ahead log (WAL) file size in bytes",
            sqlite_wal_size_bytes.clone(),
        );
        let maintenance_runs = Family::default();
        registry.register(
            "maintenance_runs",
            "Scheduled online metadata cleanup runs by outcome",
            maintenance_runs.clone(),
        );
        let maintenance_duration = histogram_family();
        registry.register(
            "maintenance_duration_seconds",
            "Duration of scheduled online metadata cleanup runs",
            maintenance_duration.clone(),
        );
        let maintenance_deleted_records = Family::default();
        registry.register(
            "maintenance_deleted_records",
            "Metadata records deleted by scheduled online cleanup",
            maintenance_deleted_records.clone(),
        );
        let read_only = Gauge::default();
        registry.register(
            "read_only",
            "Whether the cache server is currently in read-only mode (1 = read-only, 0 = read-write)",
            read_only.clone(),
        );
        let read_only_rejected_writes = Counter::default();
        registry.register(
            "read_only_rejected_writes",
            "Write requests rejected with HTTP 503 because the server is in read-only mode",
            read_only_rejected_writes.clone(),
        );

        Self {
            registry,
            blob_hits,
            blob_misses,
            blob_uploads,
            blob_pack_uploads,
            action_batches,
            action_batch_misses,
            manifest_predictions_evicted,
            action_hits,
            action_misses,
            action_commits,
            pack_requests,
            pack_in_flight,
            pack_blobs,
            pack_bytes,
            pack_duration,
            pack_time_to_first_byte,
            pack_metadata_query_duration,
            pack_storage_gets,
            pack_storage_get_duration,
            storage_put_duration,
            storage_get_duration,
            database_pool_connections,
            database_pool_max_connections,
            sqlite_writer_queue_depth,
            sqlite_writer_queue_wait,
            sqlite_writer_transaction_duration,
            sqlite_writer_total_duration,
            sqlite_writer_transactions,
            sqlite_writer_failed_transactions,
            sqlite_database_size_bytes,
            sqlite_wal_size_bytes,
            maintenance_runs,
            maintenance_duration,
            maintenance_deleted_records,
            read_only,
            read_only_rejected_writes,
        }
    }

    pub fn encode(&self) -> Result<String, std::fmt::Error> {
        let mut buffer = String::new();
        encode(&mut buffer, &self.registry)?;
        Ok(buffer)
    }

    pub fn set_read_only(&self, read_only: bool) {
        self.read_only.set(i64::from(read_only));
    }

    pub fn inc_read_only_rejected_write(&self) {
        self.read_only_rejected_writes.inc();
    }

    pub fn set_database_pool(&self, stats: PoolStats) {
        let idle = i64::try_from(stats.idle).unwrap_or(i64::MAX);
        self.database_pool_connections
            .get_or_create(&StateLabels { state: "idle" })
            .set(idle);
        self.database_pool_connections
            .get_or_create(&StateLabels { state: "in_use" })
            // The two counts are read apart, so a connection closing between
            // them could otherwise go negative.
            .set(i64::from(stats.open).saturating_sub(idle).max(0));
        self.database_pool_max_connections.set(i64::from(stats.max));
    }

    pub fn set_sqlite_storage(&self, stats: StorageStats) {
        self.sqlite_database_size_bytes
            .set(i64::try_from(stats.database_bytes).unwrap_or(i64::MAX));
        self.sqlite_wal_size_bytes
            .set(i64::try_from(stats.wal_bytes).unwrap_or(i64::MAX));
    }

    #[cfg(feature = "sqlite")]
    pub fn inc_sqlite_writer_queue_depth(&self) {
        self.sqlite_writer_queue_depth.inc();
    }

    #[cfg(feature = "sqlite")]
    pub fn dec_sqlite_writer_queue_depth(&self) {
        self.sqlite_writer_queue_depth.dec();
    }

    #[cfg(feature = "sqlite")]
    pub fn sqlite_writer_queue_depth(&self) -> i64 {
        self.sqlite_writer_queue_depth.get()
    }

    #[cfg(feature = "sqlite")]
    pub fn observe_sqlite_writer_queue_wait(&self, duration: Duration) {
        self.sqlite_writer_queue_wait
            .observe(duration.as_secs_f64());
    }

    #[cfg(feature = "sqlite")]
    pub fn observe_sqlite_writer_transaction_duration(&self, duration: Duration) {
        self.sqlite_writer_transaction_duration
            .observe(duration.as_secs_f64());
    }

    #[cfg(feature = "sqlite")]
    pub fn observe_sqlite_writer_total_duration(&self, duration: Duration) {
        self.sqlite_writer_total_duration
            .observe(duration.as_secs_f64());
    }

    #[cfg(feature = "sqlite")]
    pub fn record_sqlite_writer_outcome(&self, outcome: &'static str, failed: bool) {
        self.sqlite_writer_transactions
            .get_or_create(&OutcomeLabels { outcome })
            .inc();
        if failed {
            self.sqlite_writer_failed_transactions.inc();
        }
    }

    pub fn record_maintenance_run(
        &self,
        outcome: &'static str,
        duration: Duration,
        swept: Option<SweepOutcome>,
    ) {
        let labels = OutcomeLabels { outcome };
        self.maintenance_runs.get_or_create(&labels).inc();
        self.maintenance_duration
            .get_or_create(&labels)
            .observe(duration.as_secs_f64());
        if let Some(swept) = swept {
            self.maintenance_deleted_records
                .get_or_create(&TableLabels {
                    table: "namespace_blobs",
                })
                .inc_by(swept.blobs);
            self.maintenance_deleted_records
                .get_or_create(&TableLabels {
                    table: "action_results",
                })
                .inc_by(swept.action_results);
            self.maintenance_deleted_records
                .get_or_create(&TableLabels {
                    table: "action_manifests",
                })
                .inc_by(swept.manifests);
        }
    }

    pub fn inc_blob_hit(&self) {
        self.blob_hits.inc();
    }

    pub fn inc_blob_miss(&self) {
        self.blob_misses.inc();
    }

    pub fn inc_blob_misses(&self, misses: u64) {
        self.blob_misses.inc_by(misses);
    }

    pub fn inc_blob_upload(&self) {
        self.blob_uploads.inc();
    }

    pub fn observe_storage_put(&self, outcome: &'static str, duration: Duration) {
        self.storage_put_duration
            .get_or_create(&OutcomeLabels { outcome })
            .observe(duration.as_secs_f64());
    }

    pub fn observe_storage_get(&self, outcome: &'static str, duration: Duration) {
        self.storage_get_duration
            .get_or_create(&OutcomeLabels { outcome })
            .observe(duration.as_secs_f64());
    }

    /// Record one batched lookup, and the results it did and did not find.
    ///
    /// The hit and miss counters stay comparable with the single-lookup
    /// endpoint's, so a batching client does not make them read as a collapse
    /// in traffic.
    pub fn inc_action_batch(&self, hits: u64, misses: u64) {
        self.action_batches.inc();
        self.action_hits.inc_by(hits);
        self.action_misses.inc_by(misses);
        self.action_batch_misses.inc_by(misses);
    }

    /// Record predictions a served manifest left out.
    pub fn inc_evicted_predictions(&self, predictions: u64) {
        self.manifest_predictions_evicted.inc_by(predictions);
    }

    /// Record one accepted pack upload and how many blobs it carried.
    pub fn inc_blob_pack_upload(&self, blobs: u64) {
        self.blob_pack_uploads.inc();
        self.pack_blobs
            .get_or_create(&KindLabels { kind: "uploaded" })
            .inc_by(blobs);
    }

    pub fn inc_action_hit(&self) {
        self.action_hits.inc();
    }

    pub fn inc_action_miss(&self) {
        self.action_misses.inc();
    }

    pub fn inc_action_commit(&self) {
        self.action_commits.inc();
    }

    pub fn observe_pack_metadata_query(&self, outcome: &'static str, duration: Duration) {
        self.pack_metadata_query_duration
            .get_or_create(&OutcomeLabels { outcome })
            .observe(duration.as_secs_f64());
    }

    pub fn observe_pack_storage_get(&self, outcome: &'static str, duration: Duration) {
        let labels = OutcomeLabels { outcome };
        self.pack_storage_gets.get_or_create(&labels).inc();
        self.pack_storage_get_duration
            .get_or_create(&labels)
            .observe(duration.as_secs_f64());
    }

    pub fn start_pack(
        self: &Arc<Self>,
        started: Instant,
        requested_blobs: u64,
        requested_bytes: u64,
        missing_blobs: u64,
    ) -> PackGuard {
        self.pack_in_flight.inc();
        self.pack_blobs
            .get_or_create(&KindLabels { kind: "requested" })
            .inc_by(requested_blobs);
        self.pack_blobs
            .get_or_create(&KindLabels { kind: "missing" })
            .inc_by(missing_blobs);
        self.pack_bytes
            .get_or_create(&KindLabels { kind: "requested" })
            .inc_by(requested_bytes);
        PackGuard {
            metrics: self.clone(),
            started,
            finished: false,
            first_byte_recorded: false,
        }
    }
}

pub struct PackGuard {
    metrics: Arc<Metrics>,
    started: Instant,
    finished: bool,
    first_byte_recorded: bool,
}

impl PackGuard {
    pub fn record_first_byte(&mut self) {
        if !self.first_byte_recorded {
            self.metrics
                .pack_time_to_first_byte
                .observe(self.started.elapsed().as_secs_f64());
            self.first_byte_recorded = true;
        }
    }

    pub fn add_served_bytes(&self, bytes: u64) {
        self.metrics
            .pack_bytes
            .get_or_create(&KindLabels { kind: "served" })
            .inc_by(bytes);
    }

    pub fn blob_served(&self) {
        self.metrics
            .pack_blobs
            .get_or_create(&KindLabels { kind: "served" })
            .inc();
    }

    pub fn complete(&mut self) {
        self.finish("completed");
    }

    pub fn error(&mut self) {
        self.finish("error");
    }

    fn finish(&mut self, outcome: &'static str) {
        if self.finished {
            return;
        }
        self.finished = true;
        let labels = OutcomeLabels { outcome };
        self.metrics.pack_requests.get_or_create(&labels).inc();
        self.metrics
            .pack_duration
            .get_or_create(&labels)
            .observe(self.started.elapsed().as_secs_f64());
        self.metrics.pack_in_flight.dec();
    }
}

impl Drop for PackGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.finish("cancelled");
        }
    }
}

fn duration_histogram() -> Histogram {
    Histogram::new([
        0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
        120.0, 300.0,
    ])
}

fn sqlite_duration_histogram() -> Histogram {
    Histogram::new([
        0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5,
        1.0, 2.5, 5.0, 10.0,
    ])
}

fn histogram_family() -> HistogramFamily {
    Family::new_with_constructor(duration_histogram as fn() -> Histogram)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exposes_database_pool_connections() {
        let metrics = Metrics::new();
        metrics.set_database_pool(PoolStats {
            max: 32,
            open: 10,
            idle: 3,
        });

        let body = metrics.encode().unwrap();

        assert!(body.contains("mbx_cache_database_pool_connections{state=\"idle\"} 3"));
        assert!(body.contains("mbx_cache_database_pool_connections{state=\"in_use\"} 7"));
        assert!(body.contains("mbx_cache_database_pool_max_connections 32"));
    }

    #[test]
    fn exposes_sqlite_and_maintenance_metrics() {
        let metrics = Metrics::new();
        metrics.set_sqlite_storage(StorageStats {
            database_bytes: 4096,
            wal_bytes: 8192,
        });
        metrics.record_maintenance_run(
            "completed",
            Duration::from_millis(25),
            Some(SweepOutcome {
                blobs: 4,
                action_results: 2,
                manifests: 1,
            }),
        );

        let body = metrics.encode().unwrap();

        assert!(body.contains("mbx_cache_sqlite_database_size_bytes 4096"));
        assert!(body.contains("mbx_cache_sqlite_wal_size_bytes 8192"));
        assert!(body.contains("mbx_cache_maintenance_runs_total{outcome=\"completed\"} 1"));
        assert!(
            body.contains(
                "mbx_cache_maintenance_deleted_records_total{table=\"namespace_blobs\"} 4"
            )
        );
        assert!(
            body.contains(
                "mbx_cache_maintenance_deleted_records_total{table=\"action_results\"} 2"
            )
        );
        assert!(
            body.contains(
                "mbx_cache_maintenance_deleted_records_total{table=\"action_manifests\"} 1"
            )
        );
    }
}
