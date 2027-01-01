use clap::{Parser, ValueEnum};
use std::net::SocketAddr;
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum StorageKind {
    Azure,
    Filesystem,
    Gcs,
    S3,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
pub enum SqliteSynchronousMode {
    /// WAL crash-safe without per-commit fsync; recommended for reconstructible
    /// build-cache metadata to sustain high concurrent CI write throughput.
    #[default]
    Normal,
    /// Strict per-commit fsync durability (significantly lower write throughput
    /// on EBS/ext4 under concurrent CI load).
    Full,
}

#[derive(Debug, Parser)]
#[command(version, about)]
pub struct Config {
    #[arg(long, env = "MBX_CACHE_LISTEN", default_value = "0.0.0.0:8080")]
    pub listen: SocketAddr,

    /// Path to a PEM certificate chain file. With `--tls-key`, serve HTTPS
    /// instead of HTTP.
    #[arg(long, env = "MBX_CACHE_TLS_CERT", requires = "tls_key")]
    pub tls_cert: Option<PathBuf>,

    /// Path to the PEM private key file for `--tls-cert`.
    #[arg(long, env = "MBX_CACHE_TLS_KEY", requires = "tls_cert")]
    pub tls_key: Option<PathBuf>,

    #[arg(
        long,
        env = "MBX_CACHE_STORAGE",
        value_enum,
        default_value = "filesystem"
    )]
    pub storage: StorageKind,

    #[arg(long, env = "MBX_CACHE_DATA_DIR", default_value = "/var/lib/mbx-cache")]
    pub data_dir: PathBuf,

    #[arg(long, env = "MBX_CACHE_DATABASE_URL", default_value = "memory://")]
    pub database_url: String,

    /// Maximum concurrent database read connections used for metadata requests.
    #[arg(
        long,
        env = "MBX_CACHE_DATABASE_MAX_CONNECTIONS",
        default_value_t = 32,
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    pub database_max_connections: u32,

    /// Seconds a metadata request waits for a free PostgreSQL connection
    /// before it fails. It also bounds the first connection at startup.
    #[arg(
        long,
        env = "MBX_CACHE_DATABASE_ACQUIRE_TIMEOUT",
        default_value_t = 30,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub database_acquire_timeout: u64,

    /// Seconds after which a PostgreSQL connection is closed and replaced.
    /// 0 keeps connections open until the process exits.
    #[arg(long, env = "MBX_CACHE_DATABASE_MAX_LIFETIME", default_value_t = 1800)]
    pub database_max_lifetime: u64,

    /// Maximum pending write operations queued for the SQLite sole-writer.
    #[arg(
        long,
        env = "MBX_CACHE_SQLITE_WRITER_QUEUE_CAPACITY",
        default_value_t = 256,
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    pub sqlite_writer_queue_capacity: u32,

    /// SQLite busy timeout in seconds for waiting on database locks.
    #[arg(
        long,
        env = "MBX_CACHE_SQLITE_BUSY_TIMEOUT",
        default_value_t = 5,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub sqlite_busy_timeout: u64,

    /// Maximum seconds a write waits in the SQLite sole-writer queue before
    /// returning an unavailable/unknown-outcome error to the caller.
    #[arg(
        long,
        env = "MBX_CACHE_SQLITE_QUEUE_WAIT_TIMEOUT",
        default_value_t = 15,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub sqlite_queue_wait_timeout: u64,

    /// SQLite WAL synchronous durability level (`normal` or `full`).
    #[arg(
        long,
        env = "MBX_CACHE_SQLITE_SYNCHRONOUS",
        value_enum,
        default_value = "normal"
    )]
    pub sqlite_synchronous: SqliteSynchronousMode,

    /// Perform an HTTP GET health check against the given URL and exit 0 on
    /// HTTP 2xx (useful for distroless container health checks).
    #[arg(long)]
    pub healthcheck_url: Option<String>,

    /// Perform an HTTP POST against a running server's loopback admin endpoint
    /// (for example `http://127.0.0.1:8081/read-only`) to drain writes,
    /// checkpoint SQLite WAL, and release the writer lock while keeping cache
    /// reads online. Exits 0 on HTTP 2xx (useful for distroless Kubernetes
    /// `preStop` hooks and zero-downtime upgrade scripts).
    #[arg(long, env = "MBX_CACHE_TRIGGER_READ_ONLY_URL")]
    pub trigger_read_only_url: Option<String>,

    /// Start in read-only mode: continue serving cache reads, reject write
    /// endpoints with HTTP 503 + Retry-After before touching object storage,
    /// disable online maintenance and access-time writes, and open SQLite
    /// strictly read-only without acquiring the exclusive `.lock` sidecar.
    #[arg(long, env = "MBX_CACHE_READ_ONLY", default_value_t = false)]
    pub read_only: bool,

    /// Optional loopback-only HTTP admin listener (for example
    /// `127.0.0.1:8081`) exposing `GET /status` and `POST /read-only` (alias
    /// `POST /drain`) for zero-downtime upgrades. Non-loopback bind addresses
    /// are rejected at startup.
    #[arg(long, env = "MBX_CACHE_ADMIN_LISTEN")]
    pub admin_listen: Option<SocketAddr>,

    /// Sweep metadata older than this many days, then exit without serving.
    ///
    /// Object storage expires blobs through a lifecycle rule, which leaves
    /// their rows behind. Keep this longer than the lifecycle age so storage
    /// deletes first and metadata follows; the reverse drops rows for objects
    /// that still exist and costs needless recompiles.
    #[arg(long, env = "MBX_CACHE_SWEEP_METADATA_OLDER_THAN_DAYS")]
    pub sweep_metadata_older_than_days: Option<u32>,

    /// Run scheduled online metadata cleanup every N seconds while serving.
    /// 0 disables scheduled online cleanup.
    #[arg(
        long,
        env = "MBX_CACHE_MAINTENANCE_INTERVAL_SECONDS",
        default_value_t = 0
    )]
    pub maintenance_interval_seconds: u64,

    /// Retention window in days used by scheduled online metadata cleanup.
    #[arg(
        long,
        env = "MBX_CACHE_MAINTENANCE_RETENTION_DAYS",
        default_value_t = 35,
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    pub maintenance_retention_days: u32,

    /// Maximum rows deleted per transaction during scheduled online cleanup.
    #[arg(
        long,
        env = "MBX_CACHE_MAINTENANCE_BATCH_SIZE",
        default_value_t = 1000,
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    pub maintenance_batch_size: u32,

    #[arg(long, env = "MBX_CACHE_AZURE_ACCOUNT")]
    pub azure_account: Option<String>,

    #[arg(long, env = "MBX_CACHE_AZURE_CONTAINER")]
    pub azure_container: Option<String>,

    #[arg(long, env = "MBX_CACHE_AZURE_PREFIX", default_value = "v1")]
    pub azure_prefix: String,

    /// Azure credential type. `auto` discovers credentials; production VMs use
    /// `managed_identity` so no storage key is present in the service environment.
    #[arg(long, env = "MBX_CACHE_AZURE_CREDENTIAL_TYPE", default_value = "auto")]
    pub azure_credential_type: String,

    /// Override the Azure Blob endpoint, primarily for compatible emulators.
    #[arg(long, env = "MBX_CACHE_AZURE_ENDPOINT")]
    pub azure_endpoint: Option<String>,

    #[arg(long, env = "MBX_CACHE_AZURE_ALLOW_HTTP", default_value_t = false)]
    pub azure_allow_http: bool,

    #[arg(long, env = "MBX_CACHE_GCS_BUCKET")]
    pub gcs_bucket: Option<String>,

    #[arg(long, env = "MBX_CACHE_GCS_PREFIX", default_value = "v1")]
    pub gcs_prefix: String,

    #[arg(long, env = "MBX_CACHE_S3_BUCKET")]
    pub s3_bucket: Option<String>,

    #[arg(long, env = "MBX_CACHE_S3_PREFIX", default_value = "v1")]
    pub s3_prefix: String,

    #[arg(long, env = "MBX_CACHE_S3_ENDPOINT")]
    pub s3_endpoint: Option<String>,

    #[arg(long, env = "MBX_CACHE_S3_REGION", default_value = "us-east-1")]
    pub s3_region: String,

    #[arg(long, env = "MBX_CACHE_S3_PATH_STYLE", default_value_t = false)]
    pub s3_path_style: bool,

    /// JSON array of token grants. See README.md for the schema.
    #[arg(long, env = "MBX_CACHE_TOKENS_JSON", hide_env_values = true)]
    pub tokens_json: Option<String>,

    /// JSON array of trusted OIDC providers and authorization rules. See README.md.
    #[arg(long, env = "MBX_CACHE_OIDC_PROVIDERS_JSON", hide_env_values = true)]
    pub oidc_providers_json: Option<String>,

    #[arg(long, env = "MBX_CACHE_ALLOW_ANONYMOUS", default_value_t = false)]
    pub allow_anonymous: bool,

    /// JSON array of namespace patterns that may be read without authentication.
    #[arg(
        long,
        env = "MBX_CACHE_ANONYMOUS_READ_NAMESPACES_JSON",
        hide_env_values = true
    )]
    pub anonymous_read_namespaces_json: Option<String>,

    #[arg(long, env = "MBX_CACHE_MAX_BLOB_BYTES", default_value_t = 5 * 1024 * 1024 * 1024_u64)]
    pub max_blob_bytes: u64,

    /// Blobs of one uploaded pack stored at the same time. Each store is a
    /// round trip to object storage, so storing them in turn leaves a large
    /// pack waiting on latency rather than bandwidth.
    #[arg(
        long,
        env = "MBX_CACHE_PACK_STORE_CONCURRENCY",
        default_value_t = 8,
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    pub pack_store_concurrency: u32,

    /// Bytes all uploads may hold spooled in the temp directory at once; 0
    /// leaves it unbounded. An upload past it gets 503 and Retry-After.
    #[arg(long, env = "MBX_CACHE_MAX_SPOOL_BYTES", default_value_t = 0)]
    pub max_spool_bytes: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_an_empty_database_pool() {
        assert!(Config::try_parse_from(["mbx-cache", "--database-max-connections", "0"]).is_err());
    }

    #[test]
    fn rejects_a_zero_database_acquire_timeout() {
        assert!(Config::try_parse_from(["mbx-cache", "--database-acquire-timeout", "0"]).is_err());
    }

    #[test]
    fn rejects_a_tls_cert_without_a_key() {
        assert!(Config::try_parse_from(["mbx-cache", "--tls-cert", "cert.pem"]).is_err());
        assert!(Config::try_parse_from(["mbx-cache", "--tls-key", "key.pem"]).is_err());
    }

    #[test]
    fn rejects_a_zero_pack_store_concurrency() {
        assert!(Config::try_parse_from(["mbx-cache", "--pack-store-concurrency", "0"]).is_err());
    }

    #[test]
    fn rejects_invalid_sqlite_and_maintenance_bounds() {
        assert!(
            Config::try_parse_from(["mbx-cache", "--sqlite-writer-queue-capacity", "0"]).is_err()
        );
        assert!(Config::try_parse_from(["mbx-cache", "--sqlite-busy-timeout", "0"]).is_err());
        assert!(Config::try_parse_from(["mbx-cache", "--sqlite-queue-wait-timeout", "0"]).is_err());
        assert!(
            Config::try_parse_from(["mbx-cache", "--maintenance-retention-days", "0"]).is_err()
        );
        assert!(Config::try_parse_from(["mbx-cache", "--maintenance-batch-size", "0"]).is_err());
    }

    #[test]
    fn parses_read_only_and_admin_cutover_flags() {
        let config = Config::try_parse_from([
            "mbx-cache",
            "--read-only",
            "--admin-listen",
            "127.0.0.1:8081",
            "--trigger-read-only-url",
            "http://127.0.0.1:8081/read-only",
        ])
        .unwrap();
        assert!(config.read_only);
        assert_eq!(
            config.admin_listen,
            Some("127.0.0.1:8081".parse::<SocketAddr>().unwrap())
        );
        assert_eq!(
            config.trigger_read_only_url.as_deref(),
            Some("http://127.0.0.1:8081/read-only")
        );
    }
}
