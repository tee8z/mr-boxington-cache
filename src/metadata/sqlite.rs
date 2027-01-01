use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::fs::{File, OpenOptions as FsOpenOptions, TryLockError};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, RwLock as StdRwLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use jdx_err::Context;
use sole_writer::{
    CheckpointMode, Database, ManagedDatabase, OpenOptions, SqliteStore, WriteError, WriteOutcome,
    WriterObserver,
};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{AssertSqlSafe, Row, SqliteConnection, SqlitePool};
use time::OffsetDateTime;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use super::{
    CommitOutcome, ManifestCommitOutcome, ManifestRecord, MetadataReadOnlyError, MetadataStore,
    PoolStats, StorageStats, SweepOutcome,
};
use crate::config::SqliteSynchronousMode;
use crate::metrics::Metrics;
use crate::model::{ActionResult, Digest, TaskActionManifest};
use crate::storage::PutOutcome;

static SQLITE_MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations-sqlite");

/// How stale a blob's recorded access has to be before a read refreshes it (1 hour).
const ACCESS_REFRESH_INTERVAL_MS: i64 = 60 * 60 * 1_000;
const MILLIS_PER_DAY: i64 = 86_400_000;

/// Maximum digests queried per SQLite statement (250 * 3 + 1 = 751 parameters,
/// safely below SQLite's default parameter limits).
const QUERY_CHUNK_SIZE: usize = 250;

/// Cooperative pacing during online maintenance when active writes are queued.
const MAINTENANCE_YIELD_DELAY: Duration = Duration::from_millis(25);
const MAINTENANCE_MAX_YIELDS: usize = 4;
const MAINTENANCE_UNAVAILABLE_RETRIES: usize = 4;

#[derive(Clone, Copy, Debug)]
pub struct SqliteOptions {
    pub writer_queue_capacity: usize,
    pub busy_timeout: Duration,
    pub queue_wait_timeout: Duration,
    pub synchronous: SqliteSynchronousMode,
    pub read_only: bool,
}

impl Default for SqliteOptions {
    fn default() -> Self {
        Self {
            writer_queue_capacity: 256,
            busy_timeout: Duration::from_secs(5),
            queue_wait_timeout: Duration::from_secs(15),
            synchronous: SqliteSynchronousMode::Normal,
            read_only: false,
        }
    }
}

struct MbxSqliteStore {
    synchronous: SqliteSynchronousMode,
}

impl SqliteStore for MbxSqliteStore {
    type App = Database;

    async fn migrate(&self, conn: &mut SqliteConnection) -> anyhow::Result<()> {
        sqlx::query("PRAGMA foreign_keys = ON")
            .execute(&mut *conn)
            .await?;
        let sync_pragma = match self.synchronous {
            SqliteSynchronousMode::Normal => "PRAGMA synchronous = NORMAL",
            SqliteSynchronousMode::Full => "PRAGMA synchronous = FULL",
        };
        sqlx::query(sync_pragma).execute(&mut *conn).await?;
        SQLITE_MIGRATOR.run(&mut *conn).await?;
        Ok(())
    }

    fn attach(self, db: Database) -> Self::App {
        db
    }
}

struct MetricsWriterObserver {
    metrics: Arc<Metrics>,
}

impl WriterObserver for MetricsWriterObserver {
    fn on_admitted(&self) {
        self.metrics.inc_sqlite_writer_queue_depth();
    }

    fn on_active_done(&self) {
        self.metrics.dec_sqlite_writer_queue_depth();
    }

    fn on_outcome(&self, outcome: WriteOutcome) {
        let failed = !matches!(outcome, WriteOutcome::Committed);
        self.metrics
            .record_sqlite_writer_outcome(outcome.as_str(), failed);
    }

    fn on_duration(&self, elapsed: Duration) {
        self.metrics.observe_sqlite_writer_total_duration(elapsed);
    }
}

enum SqliteMode {
    ReadWrite {
        db: Database,
        managed: ManagedDatabase<Database>,
        /// Held until after `managed.shutdown()` completes so no second server or
        /// offline sweep process can open the database concurrently.
        _process_lock: File,
    },
    ReadOnly {
        readers: SqlitePool,
    },
    Closed,
}

pub struct SqliteMetadata {
    /// Active read-only pool used by all read queries. Starts as
    /// `managed.handle().readers()` in read-write mode and is swapped to a
    /// standalone read-only pool before shutting down `ManagedDatabase` during
    /// `enter_read_only()` so reads continue without interruption.
    readers: StdRwLock<SqlitePool>,
    /// Active sole-writer handle (`Some` only while in read-write mode).
    writer: StdRwLock<Option<Database>>,
    read_only: AtomicBool,
    path: PathBuf,
    reader_max_connections: u32,
    busy_timeout: Duration,
    metrics: Arc<Metrics>,
    lifecycle: Mutex<SqliteMode>,
}

async fn open_read_only_pool(
    path: &Path,
    reader_max_connections: u32,
    busy_timeout: Duration,
) -> jdx_err::Result<SqlitePool> {
    jdx_err::ensure!(
        path.exists(),
        "SQLite database {} does not exist (cannot open in read-only mode)",
        path.display()
    );
    let connect_options = SqliteConnectOptions::new()
        .filename(path)
        .read_only(true)
        .create_if_missing(false)
        .busy_timeout(busy_timeout);
    let pool = SqlitePoolOptions::new()
        .max_connections(reader_max_connections)
        .after_connect(|conn, _meta| {
            Box::pin(async move {
                sqlx::query("PRAGMA query_only = ON")
                    .execute(&mut *conn)
                    .await?;
                sqlx::query("PRAGMA foreign_keys = ON")
                    .execute(&mut *conn)
                    .await?;
                Ok(())
            })
        })
        .connect_with(connect_options)
        .await
        .with_context(|| format!("open SQLite database {} in read-only mode", path.display()))?;
    // Verify the database file is readable and healthy before advertising ready.
    sqlx::query("SELECT 1")
        .execute(&pool)
        .await
        .with_context(|| format!("verify read-only SQLite database {}", path.display()))?;
    Ok(pool)
}

#[derive(Debug, thiserror::Error)]
enum SqliteWriteError {
    #[error(transparent)]
    Write(#[from] WriteError),
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),
    #[error("{0}")]
    Message(String),
}

impl SqliteWriteError {
    fn into_jdx_err(self) -> jdx_err::Error {
        match self {
            Self::Write(err) => jdx_err::Error::from(err),
            Self::Sqlx(err) => jdx_err::Error::from(err),
            Self::Message(msg) => jdx_err::err!("{msg}"),
        }
    }
}

impl SqliteMetadata {
    pub async fn connect(
        url: &str,
        reader_max_connections: u32,
        options: SqliteOptions,
        metrics: Arc<Metrics>,
    ) -> jdx_err::Result<Self> {
        jdx_err::ensure!(
            reader_max_connections > 0,
            "database max connections must be at least 1"
        );
        jdx_err::ensure!(
            options.writer_queue_capacity > 0,
            "sqlite writer queue capacity must be at least 1"
        );

        let path = parse_sqlite_url(url)?;
        if options.read_only {
            let readers =
                open_read_only_pool(&path, reader_max_connections, options.busy_timeout).await?;
            return Ok(Self {
                readers: StdRwLock::new(readers.clone()),
                writer: StdRwLock::new(None),
                read_only: AtomicBool::new(true),
                path,
                reader_max_connections,
                busy_timeout: options.busy_timeout,
                metrics,
                lifecycle: Mutex::new(SqliteMode::ReadOnly { readers }),
            });
        }

        let process_lock = acquire_process_lock(&path)?;

        let open_options = OpenOptions::new(&path, options.writer_queue_capacity)
            .reader_max_connections(reader_max_connections)
            .lock_wait(options.busy_timeout)
            .queue_wait(options.queue_wait_timeout)
            .observer(Arc::new(MetricsWriterObserver {
                metrics: metrics.clone(),
            }));

        let managed = ManagedDatabase::new(
            open_options,
            MbxSqliteStore {
                synchronous: options.synchronous,
            },
        )
        .await
        .map_err(|err| jdx_err::err!("open SQLite database {}: {err:#}", path.display()))?;
        let db = managed.handle();
        let readers = db.readers().clone();

        Ok(Self {
            readers: StdRwLock::new(readers),
            writer: StdRwLock::new(Some(db.clone())),
            read_only: AtomicBool::new(false),
            path,
            reader_max_connections,
            busy_timeout: options.busy_timeout,
            metrics,
            lifecycle: Mutex::new(SqliteMode::ReadWrite {
                db,
                managed,
                _process_lock: process_lock,
            }),
        })
    }

    fn readers(&self) -> SqlitePool {
        self.readers
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone()
    }

    fn writer(&self) -> jdx_err::Result<Database> {
        if self.read_only.load(Ordering::Acquire) {
            return Err(jdx_err::Error::from(MetadataReadOnlyError));
        }
        self.writer
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone()
            .ok_or_else(|| jdx_err::Error::from(MetadataReadOnlyError))
    }

    async fn write<T, F>(&self, apply: F) -> jdx_err::Result<T>
    where
        T: Send + 'static,
        F: for<'c> FnOnce(
                &'c mut SqliteConnection,
                OffsetDateTime,
            )
                -> futures_util::future::BoxFuture<'c, Result<T, SqliteWriteError>>
            + Send
            + 'static,
    {
        let db = self.writer()?;
        let submitted = Instant::now();
        let tx_started = Arc::new(OnceLock::<Instant>::new());
        let tx_started_inner = tx_started.clone();
        let metrics = self.metrics.clone();

        let result = db
            .write::<T, SqliteWriteError, _>(move |conn, now| {
                Box::pin(async move {
                    let entered = Instant::now();
                    metrics.observe_sqlite_writer_queue_wait(
                        entered.saturating_duration_since(submitted),
                    );
                    let _ = tx_started_inner.set(entered);
                    apply(conn, now).await
                })
            })
            .await;

        if let Some(entered) = tx_started.get() {
            self.metrics
                .observe_sqlite_writer_transaction_duration(entered.elapsed());
        }

        result.map_err(SqliteWriteError::into_jdx_err)
    }

    /// Execute a bounded maintenance write, yielding and retrying with bounded
    /// backoff if the writer queue is temporarily saturated by CI traffic.
    async fn write_maintenance_batch<F>(
        &self,
        cancel: &CancellationToken,
        mut make_op: F,
    ) -> jdx_err::Result<Option<u64>>
    where
        F: FnMut() -> Box<
            dyn FnOnce(
                    &mut SqliteConnection,
                    OffsetDateTime,
                )
                    -> futures_util::future::BoxFuture<'_, Result<u64, SqliteWriteError>>
                + Send
                + 'static,
        >,
    {
        // Yield politely if CI workers already have writes in the queue.
        for _ in 0..MAINTENANCE_MAX_YIELDS {
            if cancel.is_cancelled() || self.read_only.load(Ordering::Acquire) {
                return Ok(None);
            }
            if self.metrics.sqlite_writer_queue_depth() <= 0 {
                break;
            }
            tokio::select! {
                () = cancel.cancelled() => return Ok(None),
                () = tokio::time::sleep(MAINTENANCE_YIELD_DELAY) => {}
            }
        }

        let mut backoff = Duration::from_millis(50);
        for attempt in 0..=MAINTENANCE_UNAVAILABLE_RETRIES {
            let Ok(db) = self.writer() else {
                return Ok(None);
            };
            if cancel.is_cancelled() || db.mutations().is_closed() {
                return Ok(None);
            }
            let op = make_op();
            match self.write(move |conn, now| op(conn, now)).await {
                Ok(deleted) => return Ok(Some(deleted)),
                Err(err)
                    if matches!(
                        err.downcast_ref::<WriteError>(),
                        Some(WriteError::Unavailable)
                    ) && !db.mutations().is_closed()
                        && !self.read_only.load(Ordering::Acquire)
                        && attempt < MAINTENANCE_UNAVAILABLE_RETRIES =>
                {
                    tokio::select! {
                        () = cancel.cancelled() => return Ok(None),
                        () = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(Duration::from_millis(500));
                }
                Err(err) if err.downcast_ref::<MetadataReadOnlyError>().is_some() => {
                    return Ok(None);
                }
                Err(err) => return Err(err),
            }
        }
        Ok(None)
    }

    #[cfg(test)]
    pub(crate) fn database(&self) -> Database {
        self.writer().expect("database called in read-only mode")
    }

    #[cfg(test)]
    pub(crate) async fn abort_for_test(&self) {
        self.read_only.store(true, Ordering::Release);
        *self
            .writer
            .write()
            .unwrap_or_else(|poison| poison.into_inner()) = None;
        let mode = std::mem::replace(&mut *self.lifecycle.lock().await, SqliteMode::Closed);
        match mode {
            SqliteMode::ReadWrite {
                managed,
                _process_lock,
                ..
            } => {
                // Drop ManagedDatabase without calling shutdown(), which aborts the
                // sole writer task cleanly like an abrupt process crash, then drop
                // the process lock so a test can immediately reopen the database.
                drop(managed);
                drop(_process_lock);
            }
            SqliteMode::ReadOnly { readers } => {
                readers.close().await;
            }
            SqliteMode::Closed => {}
        }
    }
}

/// Parse and strictly validate a SQLite database URL.
///
/// Supported forms:
/// - `sqlite:///absolute/path/metadata.sqlite3`
/// - `sqlite:/absolute/path/metadata.sqlite3`
/// - `sqlite:relative/path/metadata.sqlite3`
///
/// Explicitly rejects empty paths, non-empty authorities (`sqlite://host/path`),
/// `:memory:` / query parameters, NUL bytes, and directory paths. Never falls
/// back to in-memory storage.
pub(crate) fn parse_sqlite_url(url: &str) -> jdx_err::Result<PathBuf> {
    let rest = url
        .strip_prefix("sqlite:")
        .ok_or_else(|| jdx_err::err!("SQLite URL must start with sqlite:"))?;

    jdx_err::ensure!(
        !rest.contains('\0'),
        "SQLite database URL must not contain NUL bytes"
    );
    jdx_err::ensure!(
        !rest.contains('?'),
        "SQLite database URL must not contain query parameters; pass a local file path such as sqlite:///var/lib/mbx-cache/metadata.sqlite3"
    );

    let raw_path = if let Some(after_slashes) = rest.strip_prefix("//") {
        // `sqlite:///abs/path` has an empty authority before the leading `/`.
        jdx_err::ensure!(
            after_slashes.starts_with('/'),
            "SQLite database URL must not specify a remote host (use sqlite:///abs/path or sqlite:./relative/path)"
        );
        after_slashes
    } else {
        rest
    };

    let trimmed = raw_path.trim();
    jdx_err::ensure!(
        !trimmed.is_empty() && trimmed != "/",
        "SQLite database URL must include a file path"
    );
    jdx_err::ensure!(
        !trimmed.eq_ignore_ascii_case(":memory:") && !trimmed.eq_ignore_ascii_case("/:memory:"),
        "SQLite :memory: URLs are not permitted; use memory:// explicitly for ephemeral development storage"
    );

    let path = PathBuf::from(trimmed);
    if path.exists() && path.is_dir() {
        return Err(jdx_err::err!(
            "SQLite database path {} is a directory, expected a file path",
            path.display()
        ));
    }
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
        && parent.exists()
        && !parent.is_dir()
    {
        return Err(jdx_err::err!(
            "SQLite database parent path {} is not a directory",
            parent.display()
        ));
    }

    Ok(path)
}

fn sidecar_path(db_path: &Path, suffix: &str) -> PathBuf {
    let mut os: OsString = db_path.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

fn acquire_process_lock(db_path: &Path) -> jdx_err::Result<File> {
    if let Some(parent) = db_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).with_context(|| {
            format!(
                "create parent directory {} for SQLite database {}",
                parent.display(),
                db_path.display()
            )
        })?;
    }

    let lock_path = sidecar_path(db_path, ".lock");
    let mut file = FsOpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&lock_path)
        .with_context(|| format!("open SQLite lock file {}", lock_path.display()))?;

    match file.try_lock() {
        Ok(()) => {
            let _ = file.set_len(0);
            let _ = writeln!(file, "{}", std::process::id());
            let _ = file.flush();
            Ok(file)
        }
        Err(TryLockError::WouldBlock) => Err(jdx_err::err!(
            "SQLite database {} is already locked by another mbx-cache process ({}); only one server or sweep process may open a database at a time",
            db_path.display(),
            lock_path.display()
        )),
        Err(TryLockError::Error(err)) => Err(jdx_err::Error::from(err)
            .context(format!("acquire SQLite lock file {}", lock_path.display()))),
    }
}

fn now_millis(now: OffsetDateTime) -> i64 {
    i64::try_from(now.unix_timestamp_nanos() / 1_000_000).unwrap_or(i64::MAX)
}

fn cutoff_millis(now: OffsetDateTime, older_than_days: u32) -> i64 {
    now_millis(now).saturating_sub(i64::from(older_than_days).saturating_mul(MILLIS_PER_DAY))
}

fn representable_digests(digests: &[Digest]) -> Vec<(&Digest, i64)> {
    digests
        .iter()
        .filter_map(|digest| i64::try_from(digest.size).ok().map(|size| (digest, size)))
        .collect()
}

fn deduplicate_chunk<'a>(chunk: &'a [(&'a Digest, i64)]) -> Vec<(&'a Digest, i64)> {
    let mut seen = HashSet::with_capacity(chunk.len());
    let mut unique = Vec::with_capacity(chunk.len());
    for &(digest, size) in chunk {
        if seen.insert((digest.algorithm.as_str(), digest.hash.as_str(), size)) {
            unique.push((digest, size));
        }
    }
    unique
}

fn values_placeholders(count: usize) -> String {
    debug_assert!(count > 0);
    let mut sql = String::with_capacity(count * 11);
    for idx in 0..count {
        if idx > 0 {
            sql.push_str(", ");
        }
        sql.push_str("(?, ?, ?)");
    }
    sql
}

const DELETE_DANGLING_ACTION_RESULTS_SQL: &str = "\
DELETE FROM action_results \
WHERE ( \
    json_type(action_results.result, '$.metadata') = 'object' \
    AND NOT EXISTS ( \
        SELECT 1 FROM namespace_blobs AS blobs \
        WHERE blobs.namespace = action_results.namespace \
          AND blobs.algorithm = json_extract(action_results.result, '$.metadata.algorithm') \
          AND blobs.hash = json_extract(action_results.result, '$.metadata.hash') \
          AND blobs.size = CAST(json_extract(action_results.result, '$.metadata.size') AS INTEGER) \
    ) \
) OR ( \
    json_type(action_results.result, '$.output_root') = 'object' \
    AND NOT EXISTS ( \
        SELECT 1 FROM namespace_blobs AS blobs \
        WHERE blobs.namespace = action_results.namespace \
          AND blobs.algorithm = json_extract(action_results.result, '$.output_root.algorithm') \
          AND blobs.hash = json_extract(action_results.result, '$.output_root.hash') \
          AND blobs.size = CAST(json_extract(action_results.result, '$.output_root.size') AS INTEGER) \
    ) \
)";

const DELETE_DANGLING_ACTION_RESULTS_BATCH_SQL: &str = "\
DELETE FROM action_results \
WHERE rowid IN ( \
    SELECT rowid FROM action_results \
    WHERE ( \
        json_type(action_results.result, '$.metadata') = 'object' \
        AND NOT EXISTS ( \
            SELECT 1 FROM namespace_blobs AS blobs \
            WHERE blobs.namespace = action_results.namespace \
              AND blobs.algorithm = json_extract(action_results.result, '$.metadata.algorithm') \
              AND blobs.hash = json_extract(action_results.result, '$.metadata.hash') \
              AND blobs.size = CAST(json_extract(action_results.result, '$.metadata.size') AS INTEGER) \
        ) \
    ) OR ( \
        json_type(action_results.result, '$.output_root') = 'object' \
        AND NOT EXISTS ( \
            SELECT 1 FROM namespace_blobs AS blobs \
            WHERE blobs.namespace = action_results.namespace \
              AND blobs.algorithm = json_extract(action_results.result, '$.output_root.algorithm') \
              AND blobs.hash = json_extract(action_results.result, '$.output_root.hash') \
              AND blobs.size = CAST(json_extract(action_results.result, '$.output_root.size') AS INTEGER) \
        ) \
    ) \
    LIMIT ?1 \
)";

#[async_trait]
impl MetadataStore for SqliteMetadata {
    async fn visible_blobs(
        &self,
        namespace: &str,
        digests: &[Digest],
    ) -> jdx_err::Result<Vec<Digest>> {
        let digests = representable_digests(digests);
        if digests.is_empty() {
            return Ok(Vec::new());
        }

        let mut visible = Vec::new();
        for chunk in digests.chunks(QUERY_CHUNK_SIZE) {
            let unique = deduplicate_chunk(chunk);
            let placeholders = values_placeholders(unique.len());
            let sql = format!(
                "WITH requested(algorithm, hash, size) AS (VALUES {placeholders}) \
                 SELECT blobs.algorithm, blobs.hash, blobs.size \
                 FROM requested \
                 JOIN namespace_blobs AS blobs \
                   ON blobs.namespace = ? \
                  AND blobs.algorithm = requested.algorithm \
                  AND blobs.hash = requested.hash \
                  AND blobs.size = requested.size"
            );
            let mut query = sqlx::query(AssertSqlSafe(sql));
            for (digest, size) in &unique {
                query = query
                    .bind(digest.algorithm.as_str())
                    .bind(digest.hash.as_str())
                    .bind(*size);
            }
            query = query.bind(namespace);
            let readers = self.readers();
            let rows = query.fetch_all(&readers).await?;
            let found: HashSet<(String, String, i64)> = rows
                .into_iter()
                .map(|row| {
                    Ok::<_, sqlx::Error>((
                        row.try_get("algorithm")?,
                        row.try_get("hash")?,
                        row.try_get("size")?,
                    ))
                })
                .collect::<Result<_, _>>()?;
            for (digest, size) in chunk {
                if found.contains(&(digest.algorithm.clone(), digest.hash.clone(), *size)) {
                    visible.push((*digest).clone());
                }
            }
        }
        Ok(visible)
    }

    async fn blob_visible(&self, namespace: &str, digest: &Digest) -> jdx_err::Result<bool> {
        let Ok(size) = i64::try_from(digest.size) else {
            return Ok(false);
        };
        let readers = self.readers();
        let exists = sqlx::query_scalar::<_, i64>(
            "SELECT 1 FROM namespace_blobs \
             WHERE namespace = ?1 AND algorithm = ?2 AND hash = ?3 AND size = ?4 \
             LIMIT 1",
        )
        .bind(namespace)
        .bind(&digest.algorithm)
        .bind(&digest.hash)
        .bind(size)
        .fetch_optional(&readers)
        .await?;
        Ok(exists.is_some())
    }

    async fn register_blob(
        &self,
        namespace: &str,
        digest: &Digest,
        stored: PutOutcome,
    ) -> jdx_err::Result<()> {
        let size = i64::try_from(digest.size)
            .map_err(|_| jdx_err::err!("blob size {} exceeds SQLite integer range", digest.size))?;
        let namespace = namespace.to_owned();
        let algorithm = digest.algorithm.clone();
        let hash = digest.hash.clone();
        let reset_created_at = i64::from(matches!(stored, PutOutcome::Created));

        self.write(move |conn, now| {
            Box::pin(async move {
                let ts = now_millis(now);
                sqlx::query(
                    "INSERT INTO namespace_blobs (namespace, algorithm, hash, size, created_at, last_accessed_at) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?5) \
                     ON CONFLICT (namespace, algorithm, hash, size) DO UPDATE \
                     SET created_at = CASE WHEN ?6 != 0 THEN excluded.created_at ELSE namespace_blobs.created_at END, \
                         last_accessed_at = excluded.last_accessed_at",
                )
                .bind(namespace)
                .bind(algorithm)
                .bind(hash)
                .bind(size)
                .bind(ts)
                .bind(reset_created_at)
                .execute(&mut *conn)
                .await?;
                Ok(())
            })
        })
        .await
    }

    async fn forget_blob(&self, namespace: &str, digest: &Digest) -> jdx_err::Result<()> {
        let Ok(size) = i64::try_from(digest.size) else {
            return Ok(());
        };
        let namespace = namespace.to_owned();
        let algorithm = digest.algorithm.clone();
        let hash = digest.hash.clone();

        self.write(move |conn, _now| {
            Box::pin(async move {
                sqlx::query(
                    "DELETE FROM namespace_blobs \
                     WHERE namespace = ?1 AND algorithm = ?2 AND hash = ?3 AND size = ?4",
                )
                .bind(namespace)
                .bind(algorithm)
                .bind(hash)
                .bind(size)
                .execute(&mut *conn)
                .await?;
                Ok(())
            })
        })
        .await
    }

    async fn touch_blobs(&self, namespace: &str, digests: &[Digest]) -> jdx_err::Result<()> {
        if self.read_only.load(Ordering::Acquire) {
            return Ok(());
        }
        let Ok(db) = self.writer() else {
            return Ok(());
        };
        let digests = representable_digests(digests);
        if digests.is_empty() {
            return Ok(());
        }

        // Pre-filter on the read-only pool so warm cache reads inside the 1-hour
        // refresh window never enter the sole-writer queue at all.
        let read_cutoff =
            now_millis(db.mutations().now()).saturating_sub(ACCESS_REFRESH_INTERVAL_MS);
        let readers = self.readers();
        let mut stale: Vec<(String, String, i64)> = Vec::new();
        let mut seen_stale = HashSet::new();

        for chunk in digests.chunks(QUERY_CHUNK_SIZE) {
            let unique = deduplicate_chunk(chunk);
            let placeholders = values_placeholders(unique.len());
            let sql = format!(
                "WITH requested(algorithm, hash, size) AS (VALUES {placeholders}) \
                 SELECT blobs.algorithm, blobs.hash, blobs.size \
                 FROM requested \
                 JOIN namespace_blobs AS blobs \
                   ON blobs.namespace = ? \
                  AND blobs.algorithm = requested.algorithm \
                  AND blobs.hash = requested.hash \
                  AND blobs.size = requested.size \
                 WHERE blobs.last_accessed_at < ?"
            );
            let mut query = sqlx::query(AssertSqlSafe(sql));
            for (digest, size) in &unique {
                query = query
                    .bind(digest.algorithm.as_str())
                    .bind(digest.hash.as_str())
                    .bind(*size);
            }
            query = query.bind(namespace).bind(read_cutoff);
            let rows = query.fetch_all(&readers).await?;
            for row in rows {
                let key = (
                    row.try_get::<String, _>("algorithm")?,
                    row.try_get::<String, _>("hash")?,
                    row.try_get::<i64, _>("size")?,
                );
                if seen_stale.insert(key.clone()) {
                    stale.push(key);
                }
            }
        }

        if stale.is_empty() {
            return Ok(());
        }

        for chunk in stale.chunks(QUERY_CHUNK_SIZE) {
            let namespace = namespace.to_owned();
            let batch = chunk.to_vec();
            self.write(move |conn, now| {
                Box::pin(async move {
                    let ts = now_millis(now);
                    let cutoff = ts.saturating_sub(ACCESS_REFRESH_INTERVAL_MS);
                    for (algorithm, hash, size) in batch {
                        sqlx::query(
                            "UPDATE namespace_blobs \
                             SET last_accessed_at = ?1 \
                             WHERE namespace = ?2 AND algorithm = ?3 AND hash = ?4 AND size = ?5 \
                               AND last_accessed_at < ?6",
                        )
                        .bind(ts)
                        .bind(&namespace)
                        .bind(&algorithm)
                        .bind(&hash)
                        .bind(size)
                        .bind(cutoff)
                        .execute(&mut *conn)
                        .await?;
                    }
                    Ok(())
                })
            })
            .await?;
        }
        Ok(())
    }

    async fn get(&self, namespace: &str, action: &Digest) -> jdx_err::Result<Option<ActionResult>> {
        let Ok(size) = i64::try_from(action.size) else {
            return Ok(None);
        };
        let readers = self.readers();
        let row = sqlx::query(
            "SELECT result FROM action_results \
             WHERE namespace = ?1 AND algorithm = ?2 AND hash = ?3 AND size = ?4",
        )
        .bind(namespace)
        .bind(&action.algorithm)
        .bind(&action.hash)
        .bind(size)
        .fetch_optional(&readers)
        .await?;
        row.map(|row| {
            let raw: String = row.try_get("result")?;
            serde_json::from_str(&raw).map_err(jdx_err::Error::from)
        })
        .transpose()
    }

    async fn get_batch(
        &self,
        namespace: &str,
        actions: &[Digest],
    ) -> jdx_err::Result<Vec<ActionResult>> {
        let actions = representable_digests(actions);
        if actions.is_empty() {
            return Ok(Vec::new());
        }

        let mut results = Vec::new();
        for chunk in actions.chunks(QUERY_CHUNK_SIZE) {
            let unique = deduplicate_chunk(chunk);
            let placeholders = values_placeholders(unique.len());
            let sql = format!(
                "WITH requested(algorithm, hash, size) AS (VALUES {placeholders}) \
                 SELECT results.algorithm, results.hash, results.size, results.result \
                 FROM requested \
                 JOIN action_results AS results \
                   ON results.namespace = ? \
                  AND results.algorithm = requested.algorithm \
                  AND results.hash = requested.hash \
                  AND results.size = requested.size"
            );
            let mut query = sqlx::query(AssertSqlSafe(sql));
            for (digest, size) in &unique {
                query = query
                    .bind(digest.algorithm.as_str())
                    .bind(digest.hash.as_str())
                    .bind(*size);
            }
            query = query.bind(namespace);
            let readers = self.readers();
            let rows = query.fetch_all(&readers).await?;
            let mut found = HashMap::with_capacity(rows.len());
            for row in rows {
                let algorithm: String = row.try_get("algorithm")?;
                let hash: String = row.try_get("hash")?;
                let size: i64 = row.try_get("size")?;
                let raw: String = row.try_get("result")?;
                let parsed: ActionResult = serde_json::from_str(&raw)?;
                found.insert((algorithm, hash, size), parsed);
            }
            for (digest, size) in chunk {
                if let Some(result) =
                    found.get(&(digest.algorithm.clone(), digest.hash.clone(), *size))
                {
                    results.push(result.clone());
                }
            }
        }
        Ok(results)
    }

    async fn held_actions(
        &self,
        namespace: &str,
        actions: &[Digest],
    ) -> jdx_err::Result<Vec<Digest>> {
        let actions = representable_digests(actions);
        if actions.is_empty() {
            return Ok(Vec::new());
        }

        let mut held = Vec::new();
        for chunk in actions.chunks(QUERY_CHUNK_SIZE) {
            let unique = deduplicate_chunk(chunk);
            let placeholders = values_placeholders(unique.len());
            let sql = format!(
                "WITH requested(algorithm, hash, size) AS (VALUES {placeholders}) \
                 SELECT results.algorithm, results.hash, results.size \
                 FROM requested \
                 JOIN action_results AS results \
                   ON results.namespace = ? \
                  AND results.algorithm = requested.algorithm \
                  AND results.hash = requested.hash \
                  AND results.size = requested.size"
            );
            let mut query = sqlx::query(AssertSqlSafe(sql));
            for (digest, size) in &unique {
                query = query
                    .bind(digest.algorithm.as_str())
                    .bind(digest.hash.as_str())
                    .bind(*size);
            }
            query = query.bind(namespace);
            let readers = self.readers();
            let rows = query.fetch_all(&readers).await?;
            let found: HashSet<(String, String, i64)> = rows
                .into_iter()
                .map(|row| {
                    Ok::<_, sqlx::Error>((
                        row.try_get("algorithm")?,
                        row.try_get("hash")?,
                        row.try_get("size")?,
                    ))
                })
                .collect::<Result<_, _>>()?;
            for (digest, size) in chunk {
                if found.contains(&(digest.algorithm.clone(), digest.hash.clone(), *size)) {
                    held.push((*digest).clone());
                }
            }
        }
        Ok(held)
    }

    async fn commit(
        &self,
        namespace: &str,
        action: &Digest,
        result: &ActionResult,
    ) -> jdx_err::Result<CommitOutcome> {
        let size = i64::try_from(action.size).map_err(|_| {
            jdx_err::err!("action size {} exceeds SQLite integer range", action.size)
        })?;
        // Pre-serialize outside the sole-writer transaction to keep critical
        // section work minimal.
        let encoded_value = serde_json::to_value(result)?;
        let encoded_json = serde_json::to_string(&encoded_value)?;

        let namespace = namespace.to_owned();
        let algorithm = action.algorithm.clone();
        let hash = action.hash.clone();

        self.write(move |conn, now| {
            Box::pin(async move {
                let ts = now_millis(now);
                let inserted = sqlx::query(
                    "INSERT OR IGNORE INTO action_results \
                     (namespace, algorithm, hash, size, result, created_at) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                )
                .bind(&namespace)
                .bind(&algorithm)
                .bind(&hash)
                .bind(size)
                .bind(&encoded_json)
                .bind(ts)
                .execute(&mut *conn)
                .await?
                .rows_affected();
                if inserted == 1 {
                    return Ok(CommitOutcome::Created);
                }

                let existing_raw: Option<String> = sqlx::query_scalar(
                    "SELECT result FROM action_results \
                     WHERE namespace = ?1 AND algorithm = ?2 AND hash = ?3 AND size = ?4",
                )
                .bind(&namespace)
                .bind(&algorithm)
                .bind(&hash)
                .bind(size)
                .fetch_optional(&mut *conn)
                .await?;
                let existing_raw = existing_raw.ok_or_else(|| {
                    SqliteWriteError::Message("action result disappeared after conflict".into())
                })?;
                let existing: ActionResult = serde_json::from_str(&existing_raw).map_err(|e| {
                    SqliteWriteError::Message(format!("invalid stored action result JSON: {e}"))
                })?;
                let existing_value = serde_json::to_value(existing).map_err(|e| {
                    SqliteWriteError::Message(format!("serialize stored action result: {e}"))
                })?;
                if existing_value == encoded_value {
                    Ok(CommitOutcome::AlreadyExists)
                } else {
                    Ok(CommitOutcome::Conflict)
                }
            })
        })
        .await
    }

    async fn get_manifest(
        &self,
        namespace: &str,
        key: &Digest,
    ) -> jdx_err::Result<Option<ManifestRecord>> {
        let Ok(size) = i64::try_from(key.size) else {
            return Ok(None);
        };
        let readers = self.readers();
        let row = sqlx::query(
            "SELECT etag, manifest FROM action_manifests \
             WHERE namespace = ?1 AND algorithm = ?2 AND hash = ?3 AND size = ?4",
        )
        .bind(namespace)
        .bind(&key.algorithm)
        .bind(&key.hash)
        .bind(size)
        .fetch_optional(&readers)
        .await?;
        row.map(|row| {
            let etag: String = row.try_get("etag")?;
            let raw: String = row.try_get("manifest")?;
            Ok(ManifestRecord {
                etag,
                manifest: serde_json::from_str(&raw)?,
            })
        })
        .transpose()
    }

    async fn commit_manifest(
        &self,
        namespace: &str,
        key: &Digest,
        expected_etag: Option<&str>,
        etag: &str,
        manifest: &TaskActionManifest,
    ) -> jdx_err::Result<ManifestCommitOutcome> {
        let size = i64::try_from(key.size).map_err(|_| {
            jdx_err::err!(
                "manifest key size {} exceeds SQLite integer range",
                key.size
            )
        })?;
        let encoded = serde_json::to_string(manifest)?;
        let namespace = namespace.to_owned();
        let algorithm = key.algorithm.clone();
        let hash = key.hash.clone();
        let expected_etag = expected_etag.map(ToOwned::to_owned);
        let etag = etag.to_owned();

        self.write(move |conn, now| {
            Box::pin(async move {
                let ts = now_millis(now);
                let rows = if let Some(expected) = &expected_etag {
                    sqlx::query(
                        "UPDATE action_manifests \
                         SET etag = ?5, manifest = ?6, updated_at = ?7 \
                         WHERE namespace = ?1 AND algorithm = ?2 AND hash = ?3 AND size = ?4 AND etag = ?8",
                    )
                    .bind(&namespace)
                    .bind(&algorithm)
                    .bind(&hash)
                    .bind(size)
                    .bind(&etag)
                    .bind(&encoded)
                    .bind(ts)
                    .bind(expected)
                    .execute(&mut *conn)
                    .await?
                    .rows_affected()
                } else {
                    sqlx::query(
                        "INSERT OR IGNORE INTO action_manifests \
                         (namespace, algorithm, hash, size, etag, manifest, created_at, updated_at) \
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7)",
                    )
                    .bind(&namespace)
                    .bind(&algorithm)
                    .bind(&hash)
                    .bind(size)
                    .bind(&etag)
                    .bind(&encoded)
                    .bind(ts)
                    .execute(&mut *conn)
                    .await?
                    .rows_affected()
                };
                Ok(if rows == 0 {
                    ManifestCommitOutcome::PreconditionFailed
                } else if expected_etag.is_some() {
                    ManifestCommitOutcome::Updated
                } else {
                    ManifestCommitOutcome::Created
                })
            })
        })
        .await
    }

    async fn sweep(&self, older_than_days: u32) -> jdx_err::Result<SweepOutcome> {
        let outcome = self
            .write(move |conn, now| {
                Box::pin(async move {
                    let cutoff = cutoff_millis(now, older_than_days);
                    let blobs = sqlx::query("DELETE FROM namespace_blobs WHERE created_at < ?1")
                        .bind(cutoff)
                        .execute(&mut *conn)
                        .await?
                        .rows_affected();

                    let action_results = sqlx::query(DELETE_DANGLING_ACTION_RESULTS_SQL)
                        .execute(&mut *conn)
                        .await?
                        .rows_affected();

                    let manifests =
                        sqlx::query("DELETE FROM action_manifests WHERE updated_at < ?1")
                            .bind(cutoff)
                            .execute(&mut *conn)
                            .await?
                            .rows_affected();

                    Ok(SweepOutcome {
                        blobs,
                        action_results,
                        manifests,
                    })
                })
            })
            .await?;

        if (outcome.blobs > 0 || outcome.action_results > 0 || outcome.manifests > 0)
            && let Ok(db) = self.writer()
        {
            let _ = db.checkpoint(CheckpointMode::Truncate).await;
        }
        Ok(outcome)
    }

    async fn sweep_online(
        &self,
        older_than_days: u32,
        batch_size: usize,
        cancel: CancellationToken,
    ) -> jdx_err::Result<SweepOutcome> {
        let db = self.writer()?;
        let batch_limit = i64::try_from(batch_size.max(1)).unwrap_or(i64::MAX);
        let cutoff = cutoff_millis(db.mutations().now(), older_than_days);
        let mut total = SweepOutcome::default();

        // Phase 1: expired namespace_blobs in bounded batches.
        loop {
            let Some(deleted) = self
                .write_maintenance_batch(&cancel, || {
                    Box::new(move |conn, _now| {
                        Box::pin(async move {
                            let rows = sqlx::query(
                                "DELETE FROM namespace_blobs \
                                 WHERE rowid IN ( \
                                     SELECT rowid FROM namespace_blobs \
                                     WHERE created_at < ?1 \
                                     ORDER BY created_at ASC \
                                     LIMIT ?2 \
                                 )",
                            )
                            .bind(cutoff)
                            .bind(batch_limit)
                            .execute(&mut *conn)
                            .await?
                            .rows_affected();
                            Ok(rows)
                        })
                    })
                })
                .await?
            else {
                return Ok(total);
            };
            total.blobs += deleted;
            if deleted < batch_limit as u64 {
                break;
            }
            tokio::task::yield_now().await;
        }

        // Phase 2: dangling action_results whose top-level metadata or output_root
        // blob is gone, in bounded batches.
        loop {
            let Some(deleted) = self
                .write_maintenance_batch(&cancel, || {
                    Box::new(move |conn, _now| {
                        Box::pin(async move {
                            let rows = sqlx::query(DELETE_DANGLING_ACTION_RESULTS_BATCH_SQL)
                                .bind(batch_limit)
                                .execute(&mut *conn)
                                .await?
                                .rows_affected();
                            Ok(rows)
                        })
                    })
                })
                .await?
            else {
                return Ok(total);
            };
            total.action_results += deleted;
            if deleted < batch_limit as u64 {
                break;
            }
            tokio::task::yield_now().await;
        }

        // Phase 3: expired action_manifests in bounded batches.
        loop {
            let Some(deleted) = self
                .write_maintenance_batch(&cancel, || {
                    Box::new(move |conn, _now| {
                        Box::pin(async move {
                            let rows = sqlx::query(
                                "DELETE FROM action_manifests \
                                 WHERE rowid IN ( \
                                     SELECT rowid FROM action_manifests \
                                     WHERE updated_at < ?1 \
                                     ORDER BY updated_at ASC \
                                     LIMIT ?2 \
                                 )",
                            )
                            .bind(cutoff)
                            .bind(batch_limit)
                            .execute(&mut *conn)
                            .await?
                            .rows_affected();
                            Ok(rows)
                        })
                    })
                })
                .await?
            else {
                return Ok(total);
            };
            total.manifests += deleted;
            if deleted < batch_limit as u64 {
                break;
            }
            tokio::task::yield_now().await;
        }

        if (total.blobs > 0 || total.action_results > 0 || total.manifests > 0)
            && !cancel.is_cancelled()
            && let Ok(db) = self.writer()
        {
            let _ = db.checkpoint(CheckpointMode::Passive).await;
        }

        Ok(total)
    }

    fn pool_stats(&self) -> Option<PoolStats> {
        let readers = self.readers();
        Some(PoolStats {
            max: readers.options().get_max_connections(),
            open: readers.size(),
            idle: readers.num_idle(),
        })
    }

    fn storage_stats(&self) -> Option<StorageStats> {
        let database_bytes = std::fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0);
        let wal_path = sidecar_path(&self.path, "-wal");
        let wal_bytes = std::fs::metadata(&wal_path).map(|m| m.len()).unwrap_or(0);
        Some(StorageStats {
            database_bytes,
            wal_bytes,
        })
    }

    fn is_read_only(&self) -> bool {
        self.read_only.load(Ordering::Acquire)
    }

    async fn enter_read_only(&self) -> jdx_err::Result<()> {
        let mut guard = self.lifecycle.lock().await;
        match &*guard {
            SqliteMode::ReadOnly { .. } | SqliteMode::Closed => {
                self.read_only.store(true, Ordering::Release);
                return Ok(());
            }
            SqliteMode::ReadWrite { .. } => {}
        }

        // Open a standalone strictly read-only pool before shutting down
        // ManagedDatabase so concurrent cache readers never experience a gap.
        let standalone_readers =
            open_read_only_pool(&self.path, self.reader_max_connections, self.busy_timeout).await?;

        self.read_only.store(true, Ordering::Release);
        *self
            .writer
            .write()
            .unwrap_or_else(|poison| poison.into_inner()) = None;
        *self
            .readers
            .write()
            .unwrap_or_else(|poison| poison.into_inner()) = standalone_readers.clone();

        let previous = std::mem::replace(
            &mut *guard,
            SqliteMode::ReadOnly {
                readers: standalone_readers,
            },
        );
        if let SqliteMode::ReadWrite {
            db,
            managed,
            _process_lock,
        } = previous
        {
            // Checkpoint WAL on the sole writer FIFO queue after all previously
            // admitted writes have finished, then drain and close the writer
            // before dropping the exclusive `.lock` sidecar so a new RW pod or
            // slot can take over immediately.
            if let Err(err) = db.checkpoint(CheckpointMode::Truncate).await {
                tracing::warn!(
                    %err,
                    path = %self.path.display(),
                    "SQLite WAL truncate checkpoint during read-only transition returned error"
                );
            }
            let shutdown_result = managed.shutdown().await.map_err(|err| {
                jdx_err::err!("drain SQLite sole-writer for read-only mode: {err:#}")
            });
            drop(_process_lock);
            shutdown_result?;
        }
        Ok(())
    }

    async fn shutdown(&self) -> jdx_err::Result<()> {
        self.read_only.store(true, Ordering::Release);
        *self
            .writer
            .write()
            .unwrap_or_else(|poison| poison.into_inner()) = None;
        let previous = std::mem::replace(&mut *self.lifecycle.lock().await, SqliteMode::Closed);
        match previous {
            SqliteMode::ReadWrite {
                managed,
                _process_lock,
                ..
            } => {
                let result = managed
                    .shutdown()
                    .await
                    .map_err(|err| jdx_err::err!("shutdown SQLite sole-writer: {err:#}"));
                // Explicitly drop the process lock only after the sole-writer and
                // read pools have finished draining and closed all handles.
                drop(_process_lock);
                result?;
            }
            SqliteMode::ReadOnly { readers } => {
                readers.close().await;
            }
            SqliteMode::Closed => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use std::time::Duration;

    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    use super::*;
    use crate::auth::Authorizer;
    use crate::model::Algorithm;
    use crate::server::{AdminStatus, AppState, admin_router, router};
    use crate::storage::FilesystemStore;

    fn sqlite_url(path: &Path) -> String {
        format!("sqlite://{}", path.display())
    }

    async fn open_test_store(
        dir: &Path,
        name: &str,
        options: SqliteOptions,
    ) -> (SqliteMetadata, Arc<Metrics>, PathBuf) {
        let db_path = dir.join(name);
        let metrics = Arc::new(Metrics::new());
        let store = SqliteMetadata::connect(&sqlite_url(&db_path), 4, options, metrics.clone())
            .await
            .expect("open SQLite metadata store");
        (store, metrics, db_path)
    }

    fn test_digest(fill: &str, size: u64) -> Digest {
        Digest {
            algorithm: Algorithm::Blake3.into(),
            hash: fill.repeat(64),
            size,
        }
    }

    fn unique_digest(index: usize, size: u64) -> Digest {
        Digest {
            algorithm: Algorithm::Blake3.into(),
            hash: blake3::hash(format!("digest-{index}").as_bytes())
                .to_hex()
                .to_string(),
            size,
        }
    }

    fn action_result(
        action: &Digest,
        metadata: Option<&Digest>,
        output_root: Option<&Digest>,
    ) -> ActionResult {
        ActionResult {
            action: action.clone(),
            metadata: metadata.cloned(),
            output_root: output_root.cloned(),
            version: 1,
        }
    }

    async fn backdate_all(store: &SqliteMetadata, namespace: &str, days: i64) {
        let ns = namespace.to_owned();
        let shift_ms = days * MILLIS_PER_DAY;
        store
            .write(move |conn, _now| {
                Box::pin(async move {
                    for sql in [
                        "UPDATE namespace_blobs SET created_at = created_at - ?2 WHERE namespace = ?1",
                        "UPDATE action_results SET created_at = created_at - ?2 WHERE namespace = ?1",
                        "UPDATE action_manifests SET updated_at = updated_at - ?2 WHERE namespace = ?1",
                    ] {
                        sqlx::query(sql)
                            .bind(&ns)
                            .bind(shift_ms)
                            .execute(&mut *conn)
                            .await?;
                    }
                    Ok(())
                })
            })
            .await
            .expect("backdate rows");
    }

    async fn last_accessed(store: &SqliteMetadata, namespace: &str, digest: &Digest) -> i64 {
        sqlx::query_scalar::<_, i64>(
            "SELECT last_accessed_at FROM namespace_blobs \
             WHERE namespace = ?1 AND algorithm = ?2 AND hash = ?3 AND size = ?4",
        )
        .bind(namespace)
        .bind(&digest.algorithm)
        .bind(&digest.hash)
        .bind(digest.size as i64)
        .fetch_one(store.database().readers())
        .await
        .expect("blob row should exist")
    }

    #[test]
    fn embedded_sqlite_migration_versions_are_unique() {
        let mut versions = BTreeSet::new();
        for migration in SQLITE_MIGRATOR.iter() {
            assert!(
                versions.insert(migration.version),
                "SQLite migration version {} is duplicated",
                migration.version
            );
        }
        assert!(!versions.is_empty());
    }

    #[test]
    fn validates_sqlite_urls_strictly() {
        assert_eq!(
            parse_sqlite_url("sqlite:///var/lib/mbx-cache/metadata.sqlite3").unwrap(),
            PathBuf::from("/var/lib/mbx-cache/metadata.sqlite3")
        );
        assert_eq!(
            parse_sqlite_url("sqlite:/tmp/cache.sqlite3").unwrap(),
            PathBuf::from("/tmp/cache.sqlite3")
        );
        assert_eq!(
            parse_sqlite_url("sqlite:./local/cache.sqlite3").unwrap(),
            PathBuf::from("./local/cache.sqlite3")
        );

        for invalid in [
            "sqlite:",
            "sqlite://",
            "sqlite:///",
            "sqlite::memory:",
            "sqlite://:memory:",
            "sqlite://remote-host/var/lib/cache.sqlite3",
            "sqlite:///tmp/cache.sqlite3?mode=memory",
            "sqlite:///tmp/bad\0.sqlite3",
        ] {
            assert!(
                parse_sqlite_url(invalid).is_err(),
                "expected URL {invalid:?} to be rejected"
            );
        }

        let dir = tempfile::tempdir().unwrap();
        assert!(parse_sqlite_url(&sqlite_url(dir.path())).is_err());

        let file_as_parent = dir.path().join("regular-file");
        std::fs::write(&file_as_parent, b"x").unwrap();
        assert!(
            parse_sqlite_url(&sqlite_url(&file_as_parent.join("db.sqlite3"))).is_err(),
            "file used as parent directory must be rejected"
        );
    }

    #[tokio::test]
    async fn initializes_wal_pragmas_and_idempotent_migrations() {
        let dir = tempfile::tempdir().unwrap();
        let nested = dir.path().join("nested").join("subdir");
        let (store, _metrics, db_path) =
            open_test_store(&nested, "metadata.sqlite3", SqliteOptions::default()).await;

        let journal_mode: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(store.database().readers())
            .await
            .unwrap();
        assert_eq!(journal_mode.to_ascii_lowercase(), "wal");

        let query_only: i64 = sqlx::query_scalar("PRAGMA query_only")
            .fetch_one(store.database().readers())
            .await
            .unwrap();
        assert_eq!(query_only, 1, "read pool must enforce query_only = ON");

        let (synchronous, foreign_keys): (i64, i64) = store
            .write(|conn, _now| {
                Box::pin(async move {
                    let sync: i64 = sqlx::query_scalar("PRAGMA synchronous")
                        .fetch_one(&mut *conn)
                        .await?;
                    let fk: i64 = sqlx::query_scalar("PRAGMA foreign_keys")
                        .fetch_one(&mut *conn)
                        .await?;
                    Ok((sync, fk))
                })
            })
            .await
            .unwrap();
        assert_eq!(synchronous, 1, "writer defaults to synchronous = NORMAL");
        assert_eq!(foreign_keys, 1, "writer must enable foreign_keys = ON");

        // Verify query plan uses PK index for batch lookup instead of full scan.
        let plan: Vec<String> = sqlx::query(
            "EXPLAIN QUERY PLAN \
             WITH requested(algorithm, hash, size) AS (VALUES ('blake3', 'abc', 1)) \
             SELECT blobs.algorithm, blobs.hash, blobs.size \
             FROM requested \
             JOIN namespace_blobs AS blobs \
               ON blobs.namespace = 'ns' \
              AND blobs.algorithm = requested.algorithm \
              AND blobs.hash = requested.hash \
              AND blobs.size = requested.size",
        )
        .fetch_all(store.database().readers())
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.try_get::<String, _>("detail").unwrap())
        .collect();
        assert!(
            plan.iter().any(|line| line.contains("SEARCH blobs USING")),
            "expected PK index search in query plan, got: {plan:?}"
        );

        store.shutdown().await.unwrap();

        // Reopen on the same database: repeated migrations must succeed cleanly.
        let reopened = SqliteMetadata::connect(
            &sqlite_url(&db_path),
            4,
            SqliteOptions::default(),
            Arc::new(Metrics::new()),
        )
        .await
        .expect("reopen and re-run migrations");
        reopened.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn process_lock_prevents_concurrent_open_and_releases_on_shutdown() {
        let dir = tempfile::tempdir().unwrap();
        let (store, _metrics, db_path) =
            open_test_store(dir.path(), "locked.sqlite3", SqliteOptions::default()).await;

        let err = SqliteMetadata::connect(
            &sqlite_url(&db_path),
            4,
            SqliteOptions::default(),
            Arc::new(Metrics::new()),
        )
        .await
        .err()
        .expect("second open while locked must fail");
        assert!(
            err.to_string().contains("already locked"),
            "unexpected error: {err}"
        );

        store.shutdown().await.unwrap();

        let reopened = SqliteMetadata::connect(
            &sqlite_url(&db_path),
            4,
            SqliteOptions::default(),
            Arc::new(Metrics::new()),
        )
        .await
        .expect("open should succeed after shutdown releases lock");
        reopened.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn blobs_actions_manifests_and_namespace_isolation() {
        let dir = tempfile::tempdir().unwrap();
        let (store, _metrics, _) =
            open_test_store(dir.path(), "contract.sqlite3", SqliteOptions::default()).await;

        let ns_a = "ns/alpha";
        let ns_b = "ns/beta";
        let present = test_digest("a", 10);
        let absent = test_digest("b", 20);
        let oversized = Digest {
            algorithm: Algorithm::Blake3.into(),
            hash: "c".repeat(64),
            size: i64::MAX as u64 + 1,
        };

        store
            .register_blob(ns_a, &present, PutOutcome::Created)
            .await
            .unwrap();
        assert!(store.blob_visible(ns_a, &present).await.unwrap());
        assert!(!store.blob_visible(ns_a, &absent).await.unwrap());
        assert!(!store.blob_visible(ns_a, &oversized).await.unwrap());
        assert!(!store.blob_visible(ns_b, &present).await.unwrap());
        assert_eq!(
            store
                .visible_blobs(
                    ns_a,
                    &[
                        present.clone(),
                        absent.clone(),
                        present.clone(),
                        oversized.clone()
                    ],
                )
                .await
                .unwrap(),
            vec![present.clone(), present.clone()],
            "visible_blobs must preserve order and duplicates"
        );

        // Forget removes only from target namespace.
        store
            .register_blob(ns_b, &present, PutOutcome::Created)
            .await
            .unwrap();
        store.forget_blob(ns_a, &present).await.unwrap();
        assert!(!store.blob_visible(ns_a, &present).await.unwrap());
        assert!(store.blob_visible(ns_b, &present).await.unwrap());

        // Action commits: Created -> AlreadyExists -> Conflict, namespace isolated.
        let action = test_digest("e", 50);
        let result = action_result(&action, None, None);
        assert_eq!(
            store.commit(ns_a, &action, &result).await.unwrap(),
            CommitOutcome::Created
        );
        assert_eq!(
            store.commit(ns_a, &action, &result).await.unwrap(),
            CommitOutcome::AlreadyExists
        );
        // Rewrite stored JSON with different whitespace/key ordering and ensure
        // decoded semantic equality still reports AlreadyExists.
        let alt_json = format!(
            "{{\"version\":1, \"output_root\": null, \"metadata\": null, \"action\": {}}}",
            serde_json::to_string(&action).unwrap()
        );
        store
            .write(move |conn, _now| {
                Box::pin(async move {
                    sqlx::query(
                        "UPDATE action_results SET result = ?1 WHERE namespace = 'ns/alpha'",
                    )
                    .bind(alt_json)
                    .execute(&mut *conn)
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        assert_eq!(
            store.commit(ns_a, &action, &result).await.unwrap(),
            CommitOutcome::AlreadyExists
        );
        assert_eq!(
            store
                .commit(
                    ns_a,
                    &action,
                    &action_result(&action, Some(&test_digest("f", 60)), None),
                )
                .await
                .unwrap(),
            CommitOutcome::Conflict
        );
        assert!(store.get(ns_b, &action).await.unwrap().is_none());

        // Batch lookup ordering, duplicates, and chunking (> QUERY_CHUNK_SIZE).
        let mut many_blobs = Vec::new();
        let mut many_actions = Vec::new();
        for i in 0..320 {
            let d = unique_digest(i, (i + 1) as u64);
            if i % 2 == 0 {
                store
                    .register_blob(ns_a, &d, PutOutcome::Created)
                    .await
                    .unwrap();
                store
                    .commit(ns_a, &d, &action_result(&d, None, None))
                    .await
                    .unwrap();
            }
            many_blobs.push(d.clone());
            many_actions.push(d);
        }
        // Add duplicate at the end to confirm duplicate handling across chunks.
        many_actions.push(many_actions[0].clone());
        let visible_many = store.visible_blobs(ns_a, &many_blobs).await.unwrap();
        assert_eq!(visible_many.len(), 160);
        assert_eq!(visible_many[0], many_blobs[0]);
        assert_eq!(visible_many[159], many_blobs[318]);

        let batch = store.get_batch(ns_a, &many_actions).await.unwrap();
        assert_eq!(batch.len(), 161);
        assert_eq!(batch[0].action, many_actions[0]);
        assert_eq!(batch[160].action, many_actions[0]);

        let held = store.held_actions(ns_a, &many_actions).await.unwrap();
        assert_eq!(held.len(), 161);
        assert_eq!(held[0], many_actions[0]);
        assert_eq!(held[160], many_actions[0]);
        assert!(
            store
                .held_actions(ns_b, &many_actions)
                .await
                .unwrap()
                .is_empty()
        );

        // Manifest ETag CAS and namespace isolation.
        let key = test_digest("1", 70);
        let manifest = TaskActionManifest {
            predictions: Vec::new(),
            task: "2".repeat(64),
            version: 1,
        };
        assert_eq!(
            store
                .commit_manifest(ns_a, &key, None, "etag-1", &manifest)
                .await
                .unwrap(),
            ManifestCommitOutcome::Created
        );
        assert_eq!(
            store
                .commit_manifest(ns_a, &key, None, "etag-dup", &manifest)
                .await
                .unwrap(),
            ManifestCommitOutcome::PreconditionFailed
        );
        assert_eq!(
            store
                .commit_manifest(ns_a, &key, Some("etag-1"), "etag-2", &manifest)
                .await
                .unwrap(),
            ManifestCommitOutcome::Updated
        );
        assert_eq!(
            store
                .commit_manifest(ns_a, &key, Some("etag-1"), "etag-3", &manifest)
                .await
                .unwrap(),
            ManifestCommitOutcome::PreconditionFailed
        );
        assert_eq!(
            store.get_manifest(ns_a, &key).await.unwrap().unwrap().etag,
            "etag-2"
        );
        assert!(store.get_manifest(ns_b, &key).await.unwrap().is_none());

        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn touch_blobs_skips_writer_for_fresh_blobs_and_refreshes_stale_ones() {
        let dir = tempfile::tempdir().unwrap();
        let (store, metrics, _) =
            open_test_store(dir.path(), "touch.sqlite3", SqliteOptions::default()).await;
        let ns = "ns/touch";
        let blob = test_digest("d", 40);

        store
            .register_blob(ns, &blob, PutOutcome::Created)
            .await
            .unwrap();
        let before = last_accessed(&store, ns, &blob).await;
        let encoded_before = metrics.encode().unwrap();
        assert!(
            encoded_before
                .contains("mbx_cache_sqlite_writer_transactions_total{outcome=\"committed\"} 1")
        );

        // Fresh blob inside 1-hour refresh window must NOT enqueue a write.
        store
            .touch_blobs(ns, std::slice::from_ref(&blob))
            .await
            .unwrap();
        assert_eq!(before, last_accessed(&store, ns, &blob).await);
        let encoded_after_fresh = metrics.encode().unwrap();
        assert!(
            encoded_after_fresh
                .contains("mbx_cache_sqlite_writer_transactions_total{outcome=\"committed\"} 1"),
            "fresh touch_blobs must not issue a write transaction"
        );

        // Age last_accessed_at by 3 hours and verify touch_blobs refreshes it.
        let stale_ts = before - 3 * ACCESS_REFRESH_INTERVAL_MS;
        store
            .write(move |conn, _now| {
                Box::pin(async move {
                    sqlx::query(
                        "UPDATE namespace_blobs SET last_accessed_at = ?1 WHERE namespace = 'ns/touch'",
                    )
                    .bind(stale_ts)
                    .execute(&mut *conn)
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();

        store
            .touch_blobs(ns, std::slice::from_ref(&blob))
            .await
            .unwrap();
        let refreshed = last_accessed(&store, ns, &blob).await;
        assert!(
            refreshed > stale_ts,
            "stale access timestamp should advance"
        );

        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn offline_and_online_sweeps_preserve_valid_rows_and_clean_expired_and_dangling() {
        let dir = tempfile::tempdir().unwrap();
        let (store, _metrics, _) =
            open_test_store(dir.path(), "sweep.sqlite3", SqliteOptions::default()).await;

        let ns_expired = "ns/expired";
        let ns_live = "ns/live";
        let b_action = test_digest("3", 20);
        let b_meta = test_digest("4", 30);
        let b_root = test_digest("5", 40);
        let b_reup = test_digest("6", 50);
        let b_refused = test_digest("7", 60);

        // Seed expired namespace.
        for b in [&b_action, &b_meta, &b_root, &b_reup, &b_refused] {
            store
                .register_blob(ns_expired, b, PutOutcome::Created)
                .await
                .unwrap();
        }
        store
            .commit(
                ns_expired,
                &b_action,
                &action_result(&b_action, Some(&b_meta), Some(&b_root)),
            )
            .await
            .unwrap();
        let manifest_key = test_digest("8", 70);
        let manifest = TaskActionManifest {
            predictions: Vec::new(),
            task: "9".repeat(64),
            version: 1,
        };
        store
            .commit_manifest(ns_expired, &manifest_key, None, "etag-1", &manifest)
            .await
            .unwrap();

        // Seed live namespace with aged action_result whose blobs are still fresh.
        store
            .register_blob(ns_live, &b_action, PutOutcome::Created)
            .await
            .unwrap();
        store
            .register_blob(ns_live, &b_meta, PutOutcome::Created)
            .await
            .unwrap();
        store
            .commit(
                ns_live,
                &b_action,
                &action_result(&b_action, Some(&b_meta), None),
            )
            .await
            .unwrap();

        backdate_all(&store, ns_expired, 40).await;
        // Age only action_results in ns_live; its blobs stay current.
        store
            .write(|conn, _now| {
                Box::pin(async move {
                    sqlx::query(
                        "UPDATE action_results SET created_at = created_at - ?1 WHERE namespace = 'ns/live'",
                    )
                    .bind(40 * MILLIS_PER_DAY)
                    .execute(&mut *conn)
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();

        // Re-upload `b_reup` as Created (restarts age), `b_refused` as AlreadyExists (keeps old age).
        store
            .register_blob(ns_expired, &b_reup, PutOutcome::Created)
            .await
            .unwrap();
        store
            .register_blob(ns_expired, &b_refused, PutOutcome::AlreadyExists)
            .await
            .unwrap();

        // Use online bounded sweep with batch size 2 across multiple transactions.
        let swept = store
            .sweep_online(30, 2, CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(swept.blobs, 4, "4 expired blobs removed, re-uploaded kept");
        assert_eq!(swept.action_results, 1, "dangling result removed");
        assert_eq!(swept.manifests, 1, "expired manifest removed");

        assert!(store.blob_visible(ns_expired, &b_reup).await.unwrap());
        assert!(!store.blob_visible(ns_expired, &b_refused).await.unwrap());
        assert!(store.get(ns_expired, &b_action).await.unwrap().is_none());
        assert!(
            store
                .get_manifest(ns_expired, &manifest_key)
                .await
                .unwrap()
                .is_none()
        );
        // Live namespace untouched.
        assert!(store.blob_visible(ns_live, &b_action).await.unwrap());
        assert!(store.get(ns_live, &b_action).await.unwrap().is_some());

        // Offline atomic sweep removes nothing more when everything remaining is fresh.
        let second = store.sweep(30).await.unwrap();
        assert_eq!(second, SweepOutcome::default());

        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn concurrent_writes_readers_saturation_and_rollback() {
        let dir = tempfile::tempdir().unwrap();
        let (store, metrics, _) = open_test_store(
            dir.path(),
            "concurrency.sqlite3",
            SqliteOptions {
                writer_queue_capacity: 64,
                busy_timeout: Duration::from_secs(5),
                queue_wait_timeout: Duration::from_secs(15),
                synchronous: SqliteSynchronousMode::Normal,
                read_only: false,
            },
        )
        .await;
        let store = Arc::new(store);
        let ns = "ns/concurrent";

        // 1. Concurrent identical commits: 1 Created, 15 AlreadyExists.
        let shared_action = test_digest("1", 100);
        let shared_res = action_result(&shared_action, None, None);
        let mut handles = Vec::new();
        for _ in 0..16 {
            let store = store.clone();
            let action = shared_action.clone();
            let res = shared_res.clone();
            handles.push(tokio::spawn(async move {
                store.commit(ns, &action, &res).await.unwrap()
            }));
        }
        let mut created = 0;
        let mut existing = 0;
        for h in handles {
            match h.await.unwrap() {
                CommitOutcome::Created => created += 1,
                CommitOutcome::AlreadyExists => existing += 1,
                CommitOutcome::Conflict => panic!("unexpected conflict on identical commits"),
            }
        }
        assert_eq!(created, 1);
        assert_eq!(existing, 15);

        // 2. Concurrent distinct writes: zero lost updates.
        let mut distinct = Vec::new();
        for i in 0..32 {
            let store = store.clone();
            distinct.push(tokio::spawn(async move {
                let d = unique_digest(i, 64);
                store
                    .register_blob(ns, &d, PutOutcome::Created)
                    .await
                    .unwrap();
                let outcome = store
                    .commit(ns, &d, &action_result(&d, Some(&d), None))
                    .await
                    .unwrap();
                assert_eq!(outcome, CommitOutcome::Created);
                d
            }));
        }
        let mut committed = Vec::new();
        for h in distinct {
            committed.push(h.await.unwrap());
        }
        assert_eq!(store.visible_blobs(ns, &committed).await.unwrap().len(), 32);
        assert_eq!(store.get_batch(ns, &committed).await.unwrap().len(), 32);

        // 3. Concurrent manifest CAS: 1 Updated, 15 PreconditionFailed.
        let mkey = test_digest("2", 128);
        let manifest = TaskActionManifest {
            predictions: Vec::new(),
            task: "3".repeat(64),
            version: 1,
        };
        assert_eq!(
            store
                .commit_manifest(ns, &mkey, None, "etag-0", &manifest)
                .await
                .unwrap(),
            ManifestCommitOutcome::Created
        );
        let mut cas = Vec::new();
        for i in 1..=16 {
            let store = store.clone();
            let key = mkey.clone();
            let m = manifest.clone();
            cas.push(tokio::spawn(async move {
                store
                    .commit_manifest(ns, &key, Some("etag-0"), &format!("etag-{i}"), &m)
                    .await
                    .unwrap()
            }));
        }
        let mut updated = 0;
        let mut failed = 0;
        for h in cas {
            match h.await.unwrap() {
                ManifestCommitOutcome::Updated => updated += 1,
                ManifestCommitOutcome::PreconditionFailed => failed += 1,
                ManifestCommitOutcome::Created => panic!("manifest already existed"),
            }
        }
        assert_eq!(updated, 1);
        assert_eq!(failed, 15);

        // 4. Concurrent readers succeed while sole writer is held mid-turn.
        let (reached, release) = store.database().mutations().hold();
        reached.await.unwrap();
        let read_result =
            tokio::time::timeout(Duration::from_secs(2), store.get(ns, &shared_action))
                .await
                .expect("reader must not block on held writer")
                .unwrap();
        assert!(read_result.is_some());

        // 5. Writer queue saturation returns WriteError::Unavailable explicitly.
        let full = store.database().mutations().fill_queue().await;
        let sat_err = store
            .register_blob(ns, &test_digest("9", 99), PutOutcome::Created)
            .await
            .expect_err("saturated queue must reject new writes");
        assert!(
            matches!(
                sat_err.downcast_ref::<WriteError>(),
                Some(WriteError::Unavailable)
            ),
            "expected WriteError::Unavailable, got: {sat_err:?}"
        );
        drop(full);
        drop(release);

        // 6. Failed transaction rolls back cleanly and writer stays healthy.
        store.database().mutations().fail_commit_after(0).await;
        let rolled_back_blob = test_digest("f", 77);
        let fail_err = store
            .register_blob(ns, &rolled_back_blob, PutOutcome::Created)
            .await
            .expect_err("injected commit failure must propagate error");
        let _ = fail_err;
        assert!(
            !store.blob_visible(ns, &rolled_back_blob).await.unwrap(),
            "rolled back write must not be visible"
        );
        // Subsequent write succeeds cleanly.
        store
            .register_blob(ns, &rolled_back_blob, PutOutcome::Created)
            .await
            .unwrap();
        assert!(store.blob_visible(ns, &rolled_back_blob).await.unwrap());

        let metrics_text = metrics.encode().unwrap();
        assert!(
            metrics_text
                .contains("mbx_cache_sqlite_writer_transactions_total{outcome=\"rejected\"}")
        );
        assert!(metrics_text.contains("mbx_cache_sqlite_writer_failed_transactions_total"));

        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn maintenance_does_not_starve_active_ci_writers() {
        let dir = tempfile::tempdir().unwrap();
        let (store, _metrics, _) =
            open_test_store(dir.path(), "maint-pace.sqlite3", SqliteOptions::default()).await;
        let store = Arc::new(store);

        // Insert 200 expired blobs in one bulk write so setup is fast.
        store
            .write(|conn, now| {
                Box::pin(async move {
                    let old_ts = cutoff_millis(now, 45);
                    for i in 0..200_usize {
                        let hash = blake3::hash(format!("old-{i}").as_bytes())
                            .to_hex()
                            .to_string();
                        sqlx::query(
                            "INSERT INTO namespace_blobs \
                             (namespace, algorithm, hash, size, created_at, last_accessed_at) \
                             VALUES ('ns/old', 'blake3', ?1, ?2, ?3, ?3)",
                        )
                        .bind(hash)
                        .bind(i as i64)
                        .bind(old_ts)
                        .execute(&mut *conn)
                        .await?;
                    }
                    Ok(())
                })
            })
            .await
            .unwrap();

        let maint_store = store.clone();
        let maint = tokio::spawn(async move {
            maint_store
                .sweep_online(30, 10, CancellationToken::new())
                .await
                .unwrap()
        });

        let mut ci_tasks = Vec::new();
        for i in 0..24 {
            let s = store.clone();
            ci_tasks.push(tokio::spawn(async move {
                let d = unique_digest(10_000 + i, 128);
                s.register_blob("ns/active", &d, PutOutcome::Created)
                    .await
                    .unwrap();
                d
            }));
        }

        let mut active_digests = Vec::new();
        for t in ci_tasks {
            active_digests.push(t.await.unwrap());
        }
        let swept = maint.await.unwrap();
        assert_eq!(swept.blobs, 200);
        assert_eq!(
            store
                .visible_blobs("ns/active", &active_digests)
                .await
                .unwrap()
                .len(),
            24
        );

        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn graceful_shutdown_drains_queued_writes_and_abrupt_abort_recovers() {
        let dir = tempfile::tempdir().unwrap();
        let (store, _metrics, db_path) =
            open_test_store(dir.path(), "recovery.sqlite3", SqliteOptions::default()).await;
        let store = Arc::new(store);
        let ns = "ns/persist";

        // Hold writer, queue 5 writes, start graceful shutdown, release hold:
        // every admitted write must drain and survive reopen.
        let (reached, release) = store.database().mutations().hold();
        reached.await.unwrap();

        let mut queued = Vec::new();
        for i in 0..5 {
            let s = store.clone();
            queued.push(tokio::spawn(async move {
                let d = unique_digest(500 + i, 32);
                s.register_blob(ns, &d, PutOutcome::Created).await.unwrap();
                d
            }));
        }
        // Let the 5 tasks admit into the queue before initiating shutdown.
        tokio::time::sleep(Duration::from_millis(50)).await;

        let shutdown_store = store.clone();
        let shutdown_handle = tokio::spawn(async move { shutdown_store.shutdown().await.unwrap() });
        tokio::time::sleep(Duration::from_millis(20)).await;
        drop(release);

        let mut drained = Vec::new();
        for h in queued {
            drained.push(h.await.unwrap());
        }
        shutdown_handle.await.unwrap();

        // Reopen and verify all 5 drained writes survived graceful restart.
        let reopened = SqliteMetadata::connect(
            &sqlite_url(&db_path),
            4,
            SqliteOptions::default(),
            Arc::new(Metrics::new()),
        )
        .await
        .unwrap();
        assert_eq!(reopened.visible_blobs(ns, &drained).await.unwrap().len(), 5);

        // Simulate an interrupted write during abrupt termination:
        // start a held uncommitted write, then abort the writer without shutdown().
        let committed_extra = unique_digest(900, 16);
        reopened
            .register_blob(ns, &committed_extra, PutOutcome::Created)
            .await
            .unwrap();
        let (tx_started_tx, tx_started_rx) = tokio::sync::oneshot::channel();
        let (_tx_release_tx, tx_release_rx) = tokio::sync::oneshot::channel::<()>();
        let uncommitted_hash = "d".repeat(64);
        let db_clone = reopened.database().clone();
        let uncommitted_task = tokio::spawn(async move {
            let _ = db_clone
                .write::<(), WriteError, _>(move |conn, _now| {
                    Box::pin(async move {
                        sqlx::query(
                            "INSERT INTO namespace_blobs \
                             (namespace, algorithm, hash, size, created_at, last_accessed_at) \
                             VALUES ('ns/persist', 'blake3', ?1, 16, 1, 1)",
                        )
                        .bind(uncommitted_hash)
                        .execute(&mut *conn)
                        .await?;
                        let _ = tx_started_tx.send(());
                        let _ = tx_release_rx.await;
                        Ok(())
                    })
                })
                .await;
        });
        tx_started_rx.await.unwrap();
        reopened.abort_for_test().await;
        let _ = uncommitted_task.await;

        // Reopen after abrupt termination: WAL recovers committed rows and drops uncommitted tx.
        let recovered = SqliteMetadata::connect(
            &sqlite_url(&db_path),
            4,
            SqliteOptions::default(),
            Arc::new(Metrics::new()),
        )
        .await
        .unwrap();
        assert_eq!(
            recovered.visible_blobs(ns, &drained).await.unwrap().len(),
            5
        );
        assert!(recovered.blob_visible(ns, &committed_extra).await.unwrap());
        assert!(
            !recovered
                .blob_visible(ns, &test_digest("d", 16))
                .await
                .unwrap(),
            "interrupted uncommitted transaction must not survive crash recovery"
        );
        recovered.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn http_layer_handles_missing_object_cleanup_and_exposes_sqlite_metrics() {
        let dir = tempfile::tempdir().unwrap();
        let blob_dir = dir.path().join("blobs");
        let metrics = Arc::new(Metrics::new());
        let db_path = dir.path().join("http.sqlite3");
        let metadata = Arc::new(
            SqliteMetadata::connect(
                &sqlite_url(&db_path),
                4,
                SqliteOptions::default(),
                metrics.clone(),
            )
            .await
            .unwrap(),
        );
        let blobs = Arc::new(FilesystemStore::new(&blob_dir).await.unwrap());
        let auth = Authorizer::new(None, None, true, None).await.unwrap();
        let app = router(AppState::with_metrics(
            blobs,
            metadata.clone(),
            auth,
            1024 * 1024,
            8,
            0,
            metrics,
        ));

        let payload = b"hello sqlite cache";
        let hash = blake3::hash(payload).to_hex().to_string();
        let size = payload.len() as u64;
        let uri = format!("/v1/blobs/blake3/{hash}/{size}");

        // Upload blob.
        let put_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(&uri)
                    .header("mbx-cache-protocol", "1")
                    .header("mbx-cache-namespace", "test/http")
                    .header("if-none-match", "*")
                    .body(Body::from(payload.as_slice()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(put_resp.status(), StatusCode::CREATED);

        // Fetch blob (hit).
        let get_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(&uri)
                    .header("mbx-cache-protocol", "1")
                    .header("mbx-cache-namespace", "test/http")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(get_resp.status(), StatusCode::OK);
        let body = get_resp.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(body.as_ref(), payload);

        // Delete object out-of-band (simulating S3 lifecycle expiry) and verify
        // server returns 404 and forgets the dangling metadata row.
        let stored_file = blob_dir
            .join("blobs")
            .join("blake3")
            .join(&hash[..2])
            .join(&hash)
            .join(size.to_string());
        std::fs::remove_file(&stored_file).unwrap();

        let missing_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(&uri)
                    .header("mbx-cache-protocol", "1")
                    .header("mbx-cache-namespace", "test/http")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(missing_resp.status(), StatusCode::NOT_FOUND);
        assert!(
            !metadata
                .blob_visible(
                    "test/http",
                    &Digest {
                        algorithm: "blake3".into(),
                        hash,
                        size,
                    },
                )
                .await
                .unwrap(),
            "missing object read must forget stale metadata row"
        );

        // Scrape /metrics and assert all required SQLite + cache + storage metrics exist.
        let metrics_resp = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(metrics_resp.status(), StatusCode::OK);
        let body = String::from_utf8(
            metrics_resp
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .unwrap();
        for metric in [
            "mbx_cache_sqlite_writer_queue_depth",
            "mbx_cache_sqlite_writer_queue_wait_seconds",
            "mbx_cache_sqlite_writer_transaction_duration_seconds",
            "mbx_cache_sqlite_writer_transactions_total",
            "mbx_cache_sqlite_writer_failed_transactions_total",
            "mbx_cache_sqlite_database_size_bytes",
            "mbx_cache_sqlite_wal_size_bytes",
            "mbx_cache_blob_hits_total 1",
            "mbx_cache_blob_misses_total 1",
            "mbx_cache_storage_put_duration_seconds",
            "mbx_cache_storage_get_duration_seconds",
        ] {
            assert!(
                body.contains(metric),
                "expected metric {metric:?} in /metrics output:\n{body}"
            );
        }

        metadata.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn read_only_startup_serves_reads_coexists_with_writer_and_rejects_writes() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("ro-startup.sqlite3");
        let url = sqlite_url(&db_path);

        // Opening a non-existent DB in read-only mode fails explicitly.
        let missing_err = SqliteMetadata::connect(
            &url,
            4,
            SqliteOptions {
                read_only: true,
                ..SqliteOptions::default()
            },
            Arc::new(Metrics::new()),
        )
        .await
        .err()
        .expect("read-only open of missing database must fail");
        assert!(
            missing_err.to_string().contains("does not exist"),
            "unexpected error: {missing_err}"
        );

        // Initialize and populate DB with a RW writer.
        let (writer, _, _) =
            open_test_store(dir.path(), "ro-startup.sqlite3", SqliteOptions::default()).await;
        let ns = "test/ro";
        let blob1 = unique_digest(1, 32);
        let action1 = unique_digest(10, 64);
        let result1 = action_result(&action1, Some(&blob1), None);
        writer
            .register_blob(ns, &blob1, PutOutcome::Created)
            .await
            .unwrap();
        assert_eq!(
            writer.commit(ns, &action1, &result1).await.unwrap(),
            CommitOutcome::Created
        );

        // A read-only instance opens the same DB concurrently without `.lock` contention.
        let reader = SqliteMetadata::connect(
            &url,
            4,
            SqliteOptions {
                read_only: true,
                ..SqliteOptions::default()
            },
            Arc::new(Metrics::new()),
        )
        .await
        .expect("read-only instance must coexist with active writer");
        assert!(reader.is_read_only());
        assert!(reader.blob_visible(ns, &blob1).await.unwrap());
        assert_eq!(
            reader
                .visible_blobs(ns, std::slice::from_ref(&blob1))
                .await
                .unwrap(),
            vec![blob1.clone()]
        );
        assert_eq!(
            reader.get(ns, &action1).await.unwrap(),
            Some(result1.clone())
        );
        assert_eq!(
            reader
                .get_batch(ns, std::slice::from_ref(&action1))
                .await
                .unwrap(),
            vec![result1]
        );
        assert_eq!(
            reader
                .held_actions(ns, std::slice::from_ref(&action1))
                .await
                .unwrap(),
            vec![action1.clone()]
        );
        assert!(reader.pool_stats().is_some());
        assert!(reader.storage_stats().is_some());

        // All write operations are rejected cleanly with MetadataReadOnlyError;
        // touch_blobs is a quiet no-op.
        let blob2 = unique_digest(2, 16);
        assert!(
            reader
                .register_blob(ns, &blob2, PutOutcome::Created)
                .await
                .unwrap_err()
                .downcast_ref::<MetadataReadOnlyError>()
                .is_some()
        );
        assert!(
            reader
                .forget_blob(ns, &blob1)
                .await
                .unwrap_err()
                .downcast_ref::<MetadataReadOnlyError>()
                .is_some()
        );
        assert!(
            reader
                .commit(
                    ns,
                    &unique_digest(11, 64),
                    &action_result(&unique_digest(11, 64), None, None),
                )
                .await
                .unwrap_err()
                .downcast_ref::<MetadataReadOnlyError>()
                .is_some()
        );
        assert!(
            reader
                .sweep(30)
                .await
                .unwrap_err()
                .downcast_ref::<MetadataReadOnlyError>()
                .is_some()
        );
        assert!(
            reader
                .sweep_online(30, 100, CancellationToken::new())
                .await
                .unwrap_err()
                .downcast_ref::<MetadataReadOnlyError>()
                .is_some()
        );
        reader.touch_blobs(ns, &[blob1]).await.unwrap();

        // New commits on the RW instance become visible to the read-only instance via WAL.
        writer
            .register_blob(ns, &blob2, PutOutcome::Created)
            .await
            .unwrap();
        assert!(reader.blob_visible(ns, &blob2).await.unwrap());

        reader.shutdown().await.unwrap();
        writer.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn enter_read_only_drains_writes_releases_lock_and_allows_live_writer_handoff() {
        let dir = tempfile::tempdir().unwrap();
        let (store_a, _, _) =
            open_test_store(dir.path(), "handoff.sqlite3", SqliteOptions::default()).await;
        let store_a = Arc::new(store_a);
        let ns = "test/handoff";

        // Hold the sole writer while queueing 4 writes, then initiate enter_read_only():
        // all admitted writes must drain cleanly before the lock is released.
        let (tx_started_tx, tx_started_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let hold_db = store_a.database();
        let holder = tokio::spawn(async move {
            let _ = hold_db
                .write::<(), SqliteWriteError, _>(move |_conn, _now| {
                    Box::pin(async move {
                        let _ = tx_started_tx.send(());
                        let _ = release_rx.await;
                        Ok(())
                    })
                })
                .await;
        });
        tx_started_rx.await.unwrap();

        let mut queued = Vec::new();
        for i in 0..4_usize {
            let s = store_a.clone();
            let d = unique_digest(i, 64);
            queued.push(tokio::spawn(async move {
                s.register_blob(ns, &d, PutOutcome::Created).await.unwrap();
                d
            }));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;

        let handoff_store = store_a.clone();
        let handoff_task = tokio::spawn(async move { handoff_store.enter_read_only().await });
        tokio::time::sleep(Duration::from_millis(30)).await;
        let _ = release_tx.send(());
        holder.await.unwrap();

        let mut drained = Vec::new();
        for task in queued {
            drained.push(task.await.unwrap());
        }
        handoff_task.await.unwrap().unwrap();
        assert!(store_a.is_read_only());

        // Idempotent second call succeeds immediately.
        store_a.enter_read_only().await.unwrap();

        // Subsequent writes to store_a are rejected with MetadataReadOnlyError.
        let rejected = store_a
            .register_blob(ns, &unique_digest(99, 16), PutOutcome::Created)
            .await
            .unwrap_err();
        assert!(rejected.downcast_ref::<MetadataReadOnlyError>().is_some());

        // All drained writes remain readable from store_a.
        assert_eq!(store_a.visible_blobs(ns, &drained).await.unwrap().len(), 4);

        // Because store_a released `.lock`, a new RW store_b can immediately
        // take ownership of the exact same SQLite file while store_a stays live!
        let (store_b, _, _) =
            open_test_store(dir.path(), "handoff.sqlite3", SqliteOptions::default()).await;
        assert!(!store_b.is_read_only());
        assert_eq!(store_b.visible_blobs(ns, &drained).await.unwrap().len(), 4);

        let after_cutover = unique_digest(100, 48);
        store_b
            .register_blob(ns, &after_cutover, PutOutcome::Created)
            .await
            .unwrap();
        // Both store_a (serving read-only) and store_b (new writer) see the new row.
        assert!(store_a.blob_visible(ns, &after_cutover).await.unwrap());
        assert!(store_b.blob_visible(ns, &after_cutover).await.unwrap());

        store_a.shutdown().await.unwrap();
        store_b.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn http_admin_read_only_cutover_rejects_writes_before_storage_and_hands_off_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("http-cutover.sqlite3");
        let blob_dir = dir.path().join("blobs");
        let metrics_a = Arc::new(Metrics::new());
        let metadata_a = Arc::new(
            SqliteMetadata::connect(
                &sqlite_url(&db_path),
                8,
                SqliteOptions::default(),
                metrics_a.clone(),
            )
            .await
            .unwrap(),
        );
        let blobs_a: Arc<dyn crate::storage::BlobStore> =
            Arc::new(FilesystemStore::new(&blob_dir).await.unwrap());
        let state_a = AppState::with_metrics(
            blobs_a.clone(),
            metadata_a.clone(),
            Authorizer::new(None, None, true, None).await.unwrap(),
            1024 * 1024,
            4,
            0,
            metrics_a.clone(),
        );
        let app_a = router(state_a.clone());
        let admin_a = admin_router(state_a.clone());

        // Initial admin status reports read-write.
        let status_resp = admin_a
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(status_resp.status(), StatusCode::OK);
        let initial_status: AdminStatus =
            serde_json::from_slice(&status_resp.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(
            initial_status,
            AdminStatus {
                mode: "read-write".into(),
                read_only: false,
                writer_released: false,
            }
        );

        // Seed one blob while RW.
        let seed_payload = b"warm-hit-before-cutover";
        let seed_hash = blake3::hash(seed_payload).to_hex().to_string();
        let seed_size = seed_payload.len() as u64;
        let seed_uri = format!("/v1/blobs/blake3/{seed_hash}/{seed_size}");
        let put_seed = app_a
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(&seed_uri)
                    .header("mbx-cache-protocol", "1")
                    .header("mbx-cache-namespace", "test/cutover")
                    .header("if-none-match", "*")
                    .body(Body::from(seed_payload.as_slice()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(put_seed.status(), StatusCode::CREATED);

        // Trigger read-only mode via POST /read-only (and verify POST /drain is idempotent).
        for path in ["/read-only", "/drain"] {
            let resp = admin_a
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(path)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let status: AdminStatus =
                serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes())
                    .unwrap();
            assert_eq!(
                status,
                AdminStatus {
                    mode: "read-only".into(),
                    read_only: true,
                    writer_released: true,
                }
            );
        }

        // Warm blob GET still succeeds with 200 OK.
        let get_seed = app_a
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(&seed_uri)
                    .header("mbx-cache-protocol", "1")
                    .header("mbx-cache-namespace", "test/cutover")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(get_seed.status(), StatusCode::OK);
        assert_eq!(
            get_seed
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .as_ref(),
            seed_payload
        );

        // All 4 write routes reject with 503 + Retry-After before touching object storage.
        let new_payload = b"must-not-orphan-in-storage";
        let new_hash = blake3::hash(new_payload).to_hex().to_string();
        let new_size = new_payload.len() as u64;
        let new_digest = Digest {
            algorithm: "blake3".into(),
            hash: new_hash.clone(),
            size: new_size,
        };
        let put_rejected = app_a
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/v1/blobs/blake3/{new_hash}/{new_size}"))
                    .header("mbx-cache-protocol", "1")
                    .header("mbx-cache-namespace", "test/cutover")
                    .header("if-none-match", "*")
                    .body(Body::from(new_payload.as_slice()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(put_rejected.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(put_rejected.headers().get("retry-after").unwrap(), "1");
        assert!(
            !blobs_a.contains(&new_digest).await.unwrap(),
            "read-only PUT must fail before writing orphaned blobs to storage"
        );

        let pack_rejected = app_a
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/blobs:pack-upload")
                    .header("mbx-cache-protocol", "1")
                    .header("mbx-cache-namespace", "test/cutover")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(pack_rejected.status(), StatusCode::SERVICE_UNAVAILABLE);

        let action_digest = unique_digest(50, 64);
        let action_json = serde_json::to_vec(&action_result(&action_digest, None, None)).unwrap();
        let action_rejected = app_a
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!(
                        "/v1/action-results/blake3/{}/{}",
                        action_digest.hash, action_digest.size
                    ))
                    .header("mbx-cache-protocol", "1")
                    .header("mbx-cache-namespace", "test/cutover")
                    .header("content-type", "application/json")
                    .header("if-none-match", "*")
                    .body(Body::from(action_json))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(action_rejected.status(), StatusCode::SERVICE_UNAVAILABLE);

        let manifest_digest = unique_digest(51, 64);
        let manifest_rejected = app_a
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!(
                        "/v1/action-manifests/blake3/{}/{}",
                        manifest_digest.hash, manifest_digest.size
                    ))
                    .header("mbx-cache-protocol", "1")
                    .header("mbx-cache-namespace", "test/cutover")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(manifest_rejected.status(), StatusCode::SERVICE_UNAVAILABLE);

        // Metrics reflect read-only state and all 4 rejected writes.
        let metrics_resp = app_a
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/metrics")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let metrics_text = String::from_utf8(
            metrics_resp
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .unwrap();
        assert!(
            metrics_text.contains("mbx_cache_read_only 1"),
            "missing mbx_cache_read_only 1:\n{metrics_text}"
        );
        assert!(
            metrics_text.contains("mbx_cache_read_only_rejected_writes_total 4"),
            "missing mbx_cache_read_only_rejected_writes_total 4:\n{metrics_text}"
        );

        // Server B starts RW on the exact same SQLite file & blob dir while Server A
        // stays alive serving reads.
        let metrics_b = Arc::new(Metrics::new());
        let metadata_b = Arc::new(
            SqliteMetadata::connect(
                &sqlite_url(&db_path),
                8,
                SqliteOptions::default(),
                metrics_b.clone(),
            )
            .await
            .unwrap(),
        );
        let blobs_b: Arc<dyn crate::storage::BlobStore> =
            Arc::new(FilesystemStore::new(&blob_dir).await.unwrap());
        let state_b = AppState::with_metrics(
            blobs_b,
            metadata_b.clone(),
            Authorizer::new(None, None, true, None).await.unwrap(),
            1024 * 1024,
            4,
            0,
            metrics_b,
        );
        let app_b = router(state_b);

        // Upload new blob to Server B (RW) and immediately read it back via BOTH Server B and Server A (RO).
        let put_b = app_b
            .clone()
            .oneshot(
                Request::builder()
                    .method("PUT")
                    .uri(format!("/v1/blobs/blake3/{new_hash}/{new_size}"))
                    .header("mbx-cache-protocol", "1")
                    .header("mbx-cache-namespace", "test/cutover")
                    .header("if-none-match", "*")
                    .body(Body::from(new_payload.as_slice()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(put_b.status(), StatusCode::CREATED);

        for app in [app_a, app_b] {
            let get_new = app
                .oneshot(
                    Request::builder()
                        .method("GET")
                        .uri(format!("/v1/blobs/blake3/{new_hash}/{new_size}"))
                        .header("mbx-cache-protocol", "1")
                        .header("mbx-cache-namespace", "test/cutover")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(get_new.status(), StatusCode::OK);
            assert_eq!(
                get_new
                    .into_body()
                    .collect()
                    .await
                    .unwrap()
                    .to_bytes()
                    .as_ref(),
                new_payload
            );
        }

        metadata_a.shutdown().await.unwrap();
        metadata_b.shutdown().await.unwrap();
    }
}
