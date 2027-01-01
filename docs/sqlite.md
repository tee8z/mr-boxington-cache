# SQLite + `sole-writer` Metadata Backend

`mbx-cache` supports a self-contained SQLite metadata backend backed by
[`sole-writer`](https://github.com/tee8z/sole-writer) for single-instance
deployments that do not want to operate PostgreSQL. One process owns a local
SQLite WAL database (one dedicated writer connection behind a bounded FIFO
queue plus a concurrent read-only connection pool), while S3-compatible object
storage holds all content-addressed blobs and compiled artifacts.

> [!NOTE]
> Upstream base pinned at `jdx/mr-boxington-cache` commit
> `4eeda7fb069579de37447d6cfdb74ab5714059d4`. All PostgreSQL migrations
> (`migrations/`), PostgreSQL runtime behavior, in-memory storage, S3/Azure/GCS
> storage drivers, and the MBX v1 HTTP protocol are preserved unchanged.

## Architecture

```text
         CI Build Workers (mbx)
       /           |            \
      /            |             \
       MBX Cache HTTP Server (single replica)
                   |
       +-----------+-----------+
       |                       |
  MetadataStore           BlobStore (S3)
       |                       |
  sole-writer            Compiled artifacts
  (1 writer + N readers)  & content-addressed blobs
       |
  SQLite WAL
  (/var/lib/mbx-cache/metadata.sqlite3)
       |
  Persistent Block Volume (local NVMe/SSD or AWS EBS gp3)
```

Key design properties:

- **Single writer, concurrent readers**: All mutations serialize in strict FIFO
  order through `sole-writer`'s bounded queue on one dedicated writable
  connection (`BEGIN IMMEDIATE`). All reads (`visible_blobs`, `blob_visible`,
  `get`, `get_batch`, `held_actions`, `get_manifest`) run concurrently on a
  read-only pool (`read_only(true)` + `PRAGMA query_only = ON`).
- **No network or S3 I/O inside transactions**: Object uploads/downloads and
  JSON serialization happen strictly outside SQLite transactions.
- **Access-time write throttling**: `touch_blobs` pre-filters digests against
  the read-only pool using the 1-hour refresh window and skips the writer queue
  entirely when no rows are stale.
- **Process exclusivity**: Opening a SQLite database acquires a non-blocking
  advisory exclusive OS lock on `<db_path>.lock`. A second server instance or an
  offline `--sweep-metadata-older-than-days` invocation against an active
  database fails fast rather than risking overlapping writers.
- **Graceful drain**: On `SIGTERM`/`SIGINT`, the server stops accepting new HTTP
  requests, cancels scheduled online maintenance, flushes pending blob access
  timestamps, drains every admitted write in the `sole-writer` queue, closes
  readers and the writer connection, and only then releases `<db_path>.lock`.
- **No extra command journal**: Build-cache metadata is reconstructible from
  future builds, so the optional `sole-writer` durable command journal is not
  enabled.

## Cargo features

SQLite support is gated behind the `sqlite` Cargo feature, and PostgreSQL behind
`postgres` (default builds enable both):

```sh
# SQLite-only binary (zero PostgreSQL driver dependencies)
cargo build --locked --release --no-default-features --features sqlite

# Both PostgreSQL and SQLite (default)
cargo build --locked --release

# PostgreSQL-only binary
cargo build --locked --release --no-default-features --features postgres
```

## Configuration

### Typical S3 + SQLite configuration

```env
MBX_CACHE_LISTEN=0.0.0.0:8080
MBX_CACHE_DATABASE_URL=sqlite:///var/lib/mbx-cache/metadata.sqlite3
MBX_CACHE_DATABASE_MAX_CONNECTIONS=32
MBX_CACHE_SQLITE_WRITER_QUEUE_CAPACITY=256
MBX_CACHE_SQLITE_BUSY_TIMEOUT=5
MBX_CACHE_SQLITE_QUEUE_WAIT_TIMEOUT=15
MBX_CACHE_SQLITE_SYNCHRONOUS=normal
MBX_CACHE_MAINTENANCE_INTERVAL_SECONDS=3600
MBX_CACHE_MAINTENANCE_RETENTION_DAYS=35
MBX_CACHE_MAINTENANCE_BATCH_SIZE=1000
MBX_CACHE_STORAGE=s3
MBX_CACHE_S3_BUCKET=mbx-lab-cache
MBX_CACHE_S3_PREFIX=mbx-lab/v1/
```

### SQLite and maintenance options

| Environment variable | CLI flag | Default | Purpose |
|---|---|---:|---|
| `MBX_CACHE_DATABASE_URL` | `--database-url` | `memory://` | Use `sqlite:///abs/path.sqlite3` or `sqlite:./rel/path.sqlite3`. Invalid paths, remote hosts, query strings, and `:memory:` are rejected explicitly and never fall back to memory. |
| `MBX_CACHE_DATABASE_MAX_CONNECTIONS` | `--database-max-connections` | `32` | Maximum concurrent read-only SQLite connections. |
| `MBX_CACHE_SQLITE_WRITER_QUEUE_CAPACITY` | `--sqlite-writer-queue-capacity` | `256` | Bounded FIFO queue depth for `sole-writer`. When full, new write requests fail immediately with HTTP `503 Service Unavailable` and `Retry-After: 1`. |
| `MBX_CACHE_SQLITE_BUSY_TIMEOUT` | `--sqlite-busy-timeout` | `5` | SQLite `busy_timeout` in seconds. |
| `MBX_CACHE_SQLITE_QUEUE_WAIT_TIMEOUT` | `--sqlite-queue-wait-timeout` | `15` | Seconds a caller waits in the writer queue before receiving HTTP `503`. |
| `MBX_CACHE_SQLITE_SYNCHRONOUS` | `--sqlite-synchronous` | `normal` | WAL durability mode: `normal` (crash-safe, no per-commit `fsync`, recommended for cache metadata) or `full` (per-commit `fsync`, much lower write throughput). |
| `MBX_CACHE_MAINTENANCE_INTERVAL_SECONDS` | `--maintenance-interval-seconds` | `0` | Scheduled online cleanup interval in seconds (`0` disables scheduled cleanup). |
| `MBX_CACHE_MAINTENANCE_RETENTION_DAYS` | `--maintenance-retention-days` | `35` | Age threshold in days for scheduled online cleanup. |
| `MBX_CACHE_MAINTENANCE_BATCH_SIZE` | `--maintenance-batch-size` | `1000` | Maximum rows deleted per bounded transaction during online cleanup. |
| `MBX_CACHE_SWEEP_METADATA_OLDER_THAN_DAYS` | `--sweep-metadata-older-than-days` | unset | Run a one-shot offline metadata sweep and exit without serving. Cannot be combined with `--read-only`. |
| `MBX_CACHE_READ_ONLY` | `--read-only` | `false` | Start directly in read-only mode: serve cache reads, reject writes with HTTP `503` + `Retry-After` before touching S3, disable maintenance/access-time writes, and open SQLite strictly read-only without acquiring `.lock`. |
| `MBX_CACHE_ADMIN_LISTEN` | `--admin-listen` | unset | Optional loopback-only HTTP control listener (for example `127.0.0.1:8081`) serving `GET /status` and `POST /read-only` (alias `POST /drain`) for zero-downtime upgrades. Non-loopback addresses are rejected at startup. |
| `MBX_CACHE_TRIGGER_READ_ONLY_URL` | `--trigger-read-only-url` | unset | One-shot HTTP `POST` helper returning exit code `0` on `2xx` (for distroless Kubernetes `preStop` hooks and upgrade scripts). |
| — | `--healthcheck-url` | unset | HTTP GET health probe returning exit code `0` on `2xx` (for distroless containers). |

## Observability

In addition to upstream OpenMetrics counters and histograms at `GET /metrics`,
the SQLite backend and instrumentation expose:

- `mbx_cache_sqlite_writer_queue_depth` — Current admitted/in-flight writes in the sole-writer queue.
- `mbx_cache_sqlite_writer_queue_wait_seconds` — Histogram of time writes spent queued before entering their transaction.
- `mbx_cache_sqlite_writer_transaction_duration_seconds` — Histogram of SQLite transaction execution and commit duration.
- `mbx_cache_sqlite_writer_total_duration_seconds` — End-to-end write duration from admission through completion.
- `mbx_cache_sqlite_writer_transactions_total{outcome="committed|rolled_back|failed|rejected|reply_lost"}` — Writer outcome counts.
- `mbx_cache_sqlite_writer_failed_transactions_total` — Total non-committed writer outcomes.
- `mbx_cache_sqlite_database_size_bytes` / `mbx_cache_sqlite_wal_size_bytes` — On-disk main DB and `-wal` sizes sampled on scrape.
- `mbx_cache_blob_misses_total` — Single and packed blob misses.
- `mbx_cache_storage_put_duration_seconds{outcome="created|existing|error"}` — Artifact upload duration to object storage.
- `mbx_cache_storage_get_duration_seconds{outcome="hit|missing|error"}` — End-to-end artifact download duration from object storage.
- `mbx_cache_maintenance_runs_total{outcome="completed|cancelled|error"}`, `mbx_cache_maintenance_duration_seconds`, and `mbx_cache_maintenance_deleted_records_total{table="namespace_blobs|action_results|action_manifests"}` — Scheduled online cleanup telemetry.
- `mbx_cache_read_only` — `1` when serving read-only (startup `--read-only` or after runtime cutover), `0` when read-write.
- `mbx_cache_read_only_rejected_writes_total` — Write requests rejected with HTTP `503` before touching object storage while in read-only mode.

## Maintenance and S3 lifecycle coordination

### Coordinating metadata expiration with S3 lifecycle policies

Configure your S3 bucket lifecycle policy to expire cache objects after **N
days** (for example, 30 days) and abort incomplete multipart uploads after 1–3
days. Set `mbx-cache` metadata retention to **N + 5 days** (for example, 35
days):

1. Objects expire in S3 first; metadata follows a few days later.
2. Never set metadata retention shorter than the S3 lifecycle age — doing so
   drops metadata for still-present S3 objects and turns cache hits into
   unnecessary recompiles.
3. If an object expires in S3 before metadata cleanup runs, any read that gets
   `404 Not Found` from S3 calls `forget_blob()` automatically and treats the
   lookup as a cache miss, so the next build re-uploads it safely.

### Online vs. offline cleanup

- **Scheduled online cleanup** (`MBX_CACHE_MAINTENANCE_INTERVAL_SECONDS=3600`):
  Runs inside the live server through the sole-writer queue in bounded batches
  (`MBX_CACHE_MAINTENANCE_BATCH_SIZE=1000`). Between batches, it checks active
  writer queue depth and yields when CI traffic is queued, backs off if the
  queue is momentarily saturated, deletes expired `namespace_blobs`, dangling
  `action_results`, and expired `action_manifests`, and triggers a non-blocking
  `PRAGMA wal_checkpoint(PASSIVE)` when rows were deleted.
- **Offline sweep** (`mbx-cache --sweep-metadata-older-than-days 35`):
  Runs all three deletes atomically in one transaction followed by
  `PRAGMA wal_checkpoint(TRUNCATE)` and exits. Because it acquires
  `<db_path>.lock`, stop the serving instance before running an offline sweep.

## Storage requirements

SQLite WAL mode relies on POSIX shared memory (`-shm`) and advisory file locks
that require a single host kernel coherently mapping the database files.

- **Supported**: Local SSD/NVMe or a single-attached cloud block volume such as
  **AWS EBS (`gp3`, `ReadWriteOnce`)**.
- **Unsupported**: **Never** place the SQLite database directory on shared
  network filesystems such as **NFS, AWS EFS, SMB/CIFS, or Lustre**. WAL mode
  on network filesystems causes locking failures or silent database corruption
  (see [SQLite WAL documentation](https://sqlite.org/wal.html)).
- **Kubernetes single-replica safety**: When deploying with `charts/mbx-cache`
  and `sqlite:`, set `replicaCount: 1` and `persistence.enabled: true`. The
  chart enforces `strategy.type: Recreate` and fails rendering if
  `replicaCount > 1` so two pods never overlap against the same EBS volume.

## Recommended production backup: Litestream WAL replication

For production deployments (single-node host or AWS Kubernetes + EBS), we
recommend pairing `mbx-cache` with [**Litestream**](https://litestream.io/)
**0.5.17 or newer** (for example `0.5.21`) to continuously replicate SQLite WAL
frames as LTX segments to S3 under a dedicated replica prefix (such as
`s3://<bucket>/litestream/metadata`), separate from `MBX_CACHE_S3_PREFIX` and
excluded from short artifact lifecycle expiry.

> [!NOTE]
> Litestream 0.5.16 and newer write LZ4-compressed page blocks that Litestream
> 0.5.15 and older cannot read. Pin 0.5.17+ consistently across both replicate
> and restore containers/units.

### Why `sole-writer` pairs cleanly with Litestream

- Every `sole-writer` mutation uses `BEGIN IMMEDIATE` with
  `MBX_CACHE_SQLITE_BUSY_TIMEOUT` (default `5s`), so brief Litestream checkpoint
  locks wait cleanly instead of failing with `SQLITE_BUSY_SNAPSHOT`.
- On `SIGTERM`, `mbx-cache` stops accepting requests, cancels online
  maintenance, flushes pending accesses, drains admitted writes, and closes its
  read-only pool before closing the writable connection — giving Litestream a
  clean final WAL sync window after the main process exits.
- Litestream only reads the WAL and coordinates checkpoints while `mbx-cache`
  remains the sole writer holding `metadata.sqlite3.lock`.

### Kubernetes deployment pattern (native sidecar)

```mermaid
flowchart LR
    subgraph Pod["mbx-cache pod (Recreate, replicas: 1)"]
        Restore["init: litestream restore"] --> Sidecar["native sidecar: litestream replicate"]
        Restore --> Server["mbx-cache (sole-writer)"]
    end
    Volume[("ReadWriteOnce EBS volume · /var/lib/mbx-cache")] --- Pod
    Sidecar -->|"replica prefix: litestream/metadata/*"| Store[("S3 Bucket")]
    Server -->|"artifact prefix: v1/*"| Store
```

1. **Enforce one writer**: Set `replicas: 1`, `strategy.type: Recreate`, a
   `ReadWriteOnce` block volume (`gp3`), and `terminationGracePeriodSeconds: 90`
   so `mbx-cache` finishes draining and Litestream completes its final
   `shutdown-sync-timeout: 30s` before Kubernetes terminates the pod.
2. **Restore before replication starts** (regular init container, listed first):
   Run `litestream restore -if-db-not-exists -if-replica-exists -integrity-check quick /var/lib/mbx-cache/metadata.sqlite3`
   before the sidecar starts. Otherwise Litestream could replicate a freshly
   initialized empty database over the existing replica.
3. **Run Litestream as a Kubernetes native sidecar** (init container with
   `restartPolicy: Always`): Kubernetes starts it after the `restore` init
   container and stops it **only after** the main `mbx-cache` container exits,
   guaranteeing the final WAL writes are shipped to S3.
4. **Match non-root UID/GID**: Run the restore init container, Litestream
   sidecar, and `mbx-cache` under the same UID/GID (`65532:65532`) so all three
   share `/var/lib/mbx-cache` cleanly.

Example Litestream 0.5.x configuration (`litestream.yml`):

```yaml
socket:
  enabled: true
  path: /run/litestream/control.sock
  permissions: 0600
shutdown-sync-timeout: 30s
shutdown-sync-interval: 1s
levels:
  - interval: 1h
  - interval: 6h
  - interval: 24h
l0-retention-check-interval: 6h
dbs:
  - path: /var/lib/mbx-cache/metadata.sqlite3
    monitor-interval: 1m
    replica:
      type: s3
      bucket: mbx-lab-cache
      region: us-east-1
      path: litestream/metadata
      sync-interval: 1m
```

### Systemd / raw NixOS VM deployment pattern

On a single-host Linux or NixOS VM, run `mbx-cache` and Litestream as paired
systemd units sharing a dedicated `mbx-cache` group over `/var/lib/mbx-cache`:

- Order `mbx-cache-litestream.service` with `Before=mbx-cache.service` and
  `PartOf=mbx-cache.service`, `TimeoutStopSec=90s`, and `KillMode=mixed` so
  `mbx-cache` drains and exits first, then Litestream flushes the final WAL
  frames before stopping.
- Run `ExecStartPre=litestream restore -if-db-not-exists -if-replica-exists -integrity-check quick /var/lib/mbx-cache/metadata.sqlite3`
  so a freshly provisioned VM recovers warm metadata automatically before
  `mbx-cache` starts.
- Expose the control socket (`/run/litestream/control.sock`) with `0660`
  permissions if a local Prometheus exporter checks replication lag via
  `litestream ltx` and a non-blocking control-socket flush. Keep replication
  monitoring advisory so a transient S3 replica error never marks `mbx-cache`
  unready.

Example NixOS module sketch (put credentials in an `EnvironmentFile` managed by
`agenix`/`sops-nix`, never in the Nix store):

```nix
{ pkgs, ... }:
{
  users.groups.mbx-cache = { };
  users.users.mbx-cache = {
    isSystemUser = true;
    group = "mbx-cache";
    home = "/var/lib/mbx-cache";
  };

  systemd.tmpfiles.rules = [
    "d /var/lib/mbx-cache 0770 mbx-cache mbx-cache -"
    "d /run/litestream 0750 mbx-cache mbx-cache -"
  ];

  systemd.services.mbx-cache-litestream = {
    description = "Litestream replication for mbx-cache SQLite metadata";
    after = [ "network-online.target" ];
    wants = [ "network-online.target" ];
    before = [ "mbx-cache.service" ];
    partOf = [ "mbx-cache.service" ];
    wantedBy = [ "multi-user.target" ];
    serviceConfig = {
      Type = "simple";
      User = "mbx-cache";
      Group = "mbx-cache";
      UMask = "0007";
      EnvironmentFile = "/run/secrets/mbx-cache-litestream.env";
      ExecStartPre = "${pkgs.litestream}/bin/litestream restore -config /etc/mbx-cache/litestream.yml -if-db-not-exists -if-replica-exists -integrity-check quick /var/lib/mbx-cache/metadata.sqlite3";
      ExecStart = "${pkgs.litestream}/bin/litestream replicate -config /etc/mbx-cache/litestream.yml";
      Restart = "on-failure";
      RestartSec = "5s";
      KillMode = "mixed";
      TimeoutStopSec = "90s";
      NoNewPrivileges = true;
      ProtectSystem = "strict";
      ReadWritePaths = [ "/var/lib/mbx-cache" "/run/litestream" ];
    };
  };

  systemd.services.mbx-cache = {
    description = "mbx-cache remote build cache (SQLite sole-writer + S3)";
    after = [ "network-online.target" "mbx-cache-litestream.service" ];
    requires = [ "mbx-cache-litestream.service" ];
    wantedBy = [ "multi-user.target" ];
    serviceConfig = {
      Type = "simple";
      User = "mbx-cache";
      Group = "mbx-cache";
      EnvironmentFile = "/run/secrets/mbx-cache.env";
      ExecStart = "/usr/local/bin/mbx-cache";
      Restart = "on-failure";
      RestartSec = "5s";
      TimeoutStopSec = "45s";
      NoNewPrivileges = true;
      ProtectSystem = "strict";
      ReadWritePaths = [ "/var/lib/mbx-cache" "/tmp" ];
    };
  };
}
```

### Least-privilege S3 policy for the Litestream replica

Scope the Litestream writer identity to the replica prefix only (separate from
the artifact prefix):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetBucketLocation"],
      "Resource": "arn:aws:s3:::example-bucket"
    },
    {
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": "arn:aws:s3:::example-bucket",
      "Condition": { "StringLike": { "s3:prefix": "litestream/metadata/*" } }
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:AbortMultipartUpload"
      ],
      "Resource": "arn:aws:s3:::example-bucket/litestream/metadata/*"
    }
  ]
}
```

Note: Litestream protects cache warmth across EBS volume loss or node
replacement, while S3 remains the source of truth for content-addressed
artifacts. Even if a Litestream replica is absent or slightly behind,
`mbx-cache` handles missing metadata or missing S3 objects safely.

## Zero-downtime upgrades (read-only cutover)

`mbx` clients treat transient HTTP `503` responses on cache writes as non-fatal
warnings while continuing to download cached artifacts at full speed. Putting
the old `mbx-cache` instance into **read-only mode** before switching traffic
eliminates the warm-hit gap during upgrades without failing active CI builds.

### What happens when `mbx-cache` enters read-only mode

Triggering read-only mode (via `POST /read-only` or `POST /drain` on
`--admin-listen`, or via `kill -USR1 <pid>` on Unix) is **idempotent** and
performs these steps in order:

1. **Immediate write gate (`503 Retry-After: 1`):** All write endpoints
   (`PUT /v1/blobs/*`, `POST /v1/blobs:pack-upload`, `PUT /v1/action-results/*`,
   `PUT /v1/action-manifests/*`) reject requests immediately after auth and
   **before** spooling or uploading to S3 (preventing orphaned S3 blobs), and
   increment `mbx_cache_read_only_rejected_writes_total`.
2. **Stop background writes:** Online maintenance is cancelled and awaited,
   `PendingAccess` `touch_blobs` flushes are cleared/paused, and `GET` misses on
   missing S3 objects skip `forget_blob`.
3. **Zero-gap reader swap:** A standalone strictly read-only SQLite pool
   (`read_only(true)` + `PRAGMA query_only = ON`) is opened and swapped in for
   all read queries so warm cache reads continue uninterrupted.
4. **Drain, checkpoint, and release `.lock`:** Every already-admitted write in
   `sole-writer` drains in FIFO order, a `PRAGMA wal_checkpoint(TRUNCATE)`
   flushes WAL frames into the main `.sqlite3` file, `ManagedDatabase::shutdown()`
   closes the sole writable connection, and the `<db_path>.lock` sidecar is
   released.
5. **Status & metrics:** `GET /status` on `--admin-listen` returns
   `{"mode":"read-only","read_only":true,"writer_released":true}` and
   `/metrics` reports `mbx_cache_read_only 1`.

The loopback admin listener (`--admin-listen 127.0.0.1:8081`) rejects any
non-loopback bind address at startup so the control plane is never exposed to
CI workers.

### Pattern 1: Kubernetes + Litestream blue/green cutover (cross-node EBS)

An AWS EBS `ReadWriteOnce` volume cannot attach to two nodes simultaneously, so
cross-node zero-downtime upgrades in Kubernetes pair read-only cutover with
Litestream S3 replication:

1. Enable the loopback admin listener on both blue and green pods (or set
   `config.adminListen: "127.0.0.1:8081"` and `config.preStopReadOnly: true` in
   the Helm chart):

   ```yaml
   env:
     - name: MBX_CACHE_ADMIN_LISTEN
       value: "127.0.0.1:8081"
   lifecycle:
     preStop:
       exec:
         # Works in the distroless image with no curl or shell required.
         command:
           - /usr/local/bin/mbx-cache
           - --trigger-read-only-url
           - http://127.0.0.1:8081/read-only
   ```

2. **Freeze the active (blue) pod into read-only mode** while it keeps serving
   all warm hits:

   ```sh
   kubectl exec deploy/mbx-cache-blue -c mbx-cache -- \
     /usr/local/bin/mbx-cache --trigger-read-only-url http://127.0.0.1:8081/read-only
   ```

   Wait for the command to print
   `{"mode":"read-only","read_only":true,"writer_released":true}`.
3. **Flush the final Litestream WAL segment** from the blue pod (wait one
   `sync-interval`, or invoke Litestream's control socket / `litestream sync` if
   enabled). Because the blue pod is read-only with a truncated WAL, S3 now
   holds 100% of committed metadata.
4. **Scale up the new (green) pod** with its own fresh EBS volume. Its
   `litestream-restore` init container restores the latest SQLite snapshot from
   S3 (~1–2 seconds for a typical metadata DB) and `mbx-cache` comes up
   read-write and passes `/v1/status`.
5. **Flip the Kubernetes `Service` selector** from `slot: blue` to `slot: green`.
   New writes and reads immediately hit green.
6. **Scale down blue** (`terminationGracePeriodSeconds: 60`). Active blob
   downloads drain cleanly before the old pod exits.

### Pattern 2: Single-host NixOS / systemd slot cutover (in-place writer handoff)

When two service slots (`mbx-cache-blue` and `mbx-cache-green`) run on the same
NixOS host behind Caddy or nginx and share `/var/lib/mbx-cache/metadata.sqlite3`:

1. Configure both slots with `--admin-listen` on distinct loopback ports (for
   example `127.0.0.1:8081` for blue and `127.0.0.1:8082` for green) and add
   `ExecReload` using `--trigger-read-only-url` (or `kill -USR1 $MAINPID`):

   ```nix
   serviceConfig = {
     ExecStart = "... --listen 127.0.0.1:8080 --admin-listen 127.0.0.1:8081 ...";
     ExecReload = "${mbxCache}/bin/mbx-cache --trigger-read-only-url http://127.0.0.1:8081/read-only";
   };
   ```

2. **Put the active slot (blue) into read-only mode:**

   ```sh
   mbx-cache --trigger-read-only-url http://127.0.0.1:8081/read-only
   # {"mode":"read-only","read_only":true,"writer_released":true}
   ```

   Blue drains all queued writes, checkpoints the WAL, and releases
   `/var/lib/mbx-cache/metadata.sqlite3.lock` while continuing to serve 100% of
   warm cache reads over its read-only SQLite pool.
3. **Start the new slot (green)** in read-write mode on the same SQLite path:

   ```sh
   systemctl start mbx-cache-green.service
   mbx-cache --healthcheck-url http://127.0.0.1:8090/v1/status
   ```

   Green acquires `.lock`, opens the sole writer, applies any new migrations,
   and passes `/v1/status`. Any commits green writes to WAL are immediately
   visible to blue's read-only connections as well.
4. **Flip Caddy / nginx** upstream from blue (`127.0.0.1:8080`) to green
   (`127.0.0.1:8090`) and reload the proxy.
5. **Stop blue** (`systemctl stop mbx-cache-blue.service`). Active downloads
   drain cleanly on `SIGTERM` before blue closes its read-only pool and exits.

### Startup `--read-only` mode

Starting `mbx-cache --read-only` (or `MBX_CACHE_READ_ONLY=true`) opens an
existing SQLite file strictly read-only (`SQLITE_OPEN_READ_ONLY` +
`PRAGMA query_only = ON`) without acquiring `.lock` or running migrations. This
is useful for:

- Inspecting or serving warm hits from a restored SQLite snapshot without risk
  of mutating it.
- Running a read-only shadow instance on the same host alongside the sole
  read-write instance during cutover verification.

## Container packaging and local development

Build a reproducible SQLite-only container image (no PostgreSQL driver):

```sh
docker build --build-arg CARGO_FEATURES=sqlite -t mbx-cache:sqlite .
```

The container runs as distroless `nonroot:nonroot` (UID/GID `65532`) with
`/var/lib/mbx-cache` pre-created and owned by `65532:65532` so it can create
and update `metadata.sqlite3`, `metadata.sqlite3-wal`, `metadata.sqlite3-shm`,
and `metadata.sqlite3.lock`.

Run the local SQLite + S3-compatible (RustFS) development stack:

```sh
cp .env.sqlite.example .env.sqlite
# Replace placeholder credentials and tokens in .env.sqlite (gitignored)
docker compose -f docker-compose.sqlite.yml --env-file .env.sqlite up --build
```

## Recovery runbook

The build cache is completely disposable and reconstructible: losing metadata or
objects never affects source code or release artifacts, only cache warmth.

### 1. Unexpected process termination (`SIGKILL` / OOM / host crash)

1. Restart the `mbx-cache` process/container against the same persistent volume.
2. The OS kernel automatically releases `<db_path>.lock` on process death.
3. On startup, SQLite automatically replays committed WAL frames and discards
   any uncommitted transactions before serving traffic.
4. No manual intervention is required.

### 2. Container restart or replacement

1. Ensure the previous container is stopped (or use `Recreate` deployment
   strategy in Kubernetes) so `<db_path>.lock` is released.
2. Start the replacement container mounting the same persistent volume at
   `/var/lib/mbx-cache`.
3. Verify readiness at `GET /v1/status` and check
   `mbx_cache_sqlite_database_size_bytes` on `GET /metrics`.

### 3. Persistent volume replacement

1. Attach and mount the new block volume owned by UID/GID `65532:65532`.
2. Restore metadata using Litestream (recommended, automatic when configured as
   an init container with
   `litestream restore -if-db-not-exists -if-replica-exists /var/lib/mbx-cache/metadata.sqlite3`),
   restore a manual SQLite backup (procedure 7 below), or start `mbx-cache`
   with an empty volume (procedure 6 below).
3. Existing objects in S3 are content-addressed and immutable; workers will
   re-register metadata as they rebuild, and S3 `If-None-Match: *` skips
   redundant writes for identical blobs already present in S3.

### 4. Missing S3 objects

No operator action is needed. If S3 objects are deleted out-of-band or expire
early:

- `GET /v1/blobs/...` and `POST /v1/blobs:pack` detect `404 Not Found` from S3,
  call `forget_blob()` to remove the stale row from SQLite, and return a miss so
  the client rebuilds and re-uploads the object.
- The next scheduled online maintenance run (or offline sweep) removes any
  `action_results` left dangling by missing blobs.

### 5. Database corruption

If SQLite reports `SQLITE_CORRUPT` (`database disk image is malformed`):

1. Stop `mbx-cache`.
2. Move the corrupt files aside for inspection if needed:
   `mv /var/lib/mbx-cache/metadata.sqlite3* /var/lib/mbx-cache/corrupt-$(date +%s)/`
3. Either restore the most recent verified backup (procedure 7) or reinitialize
   an empty cache (procedure 6).

### 6. Reinitializing an empty cache

1. Stop `mbx-cache`.
2. Remove `metadata.sqlite3`, `metadata.sqlite3-wal`, `metadata.sqlite3-shm`,
   and `metadata.sqlite3.lock` from `/var/lib/mbx-cache`.
3. Start `mbx-cache`. It automatically creates the database, enables WAL mode,
   and runs `migrations-sqlite/0001_initial.sql`.

### 7. Consistent SQLite backup and restore

Never copy `metadata.sqlite3` with plain `cp` while `mbx-cache` is running —
doing so without the `-wal` file or while writes are active produces a corrupt
snapshot.

- **Continuous replication (recommended — Litestream 0.5.17+)**:
  Configure Litestream to continuously stream WAL segments to S3 (see
  [Recommended production backup: Litestream WAL replication](#recommended-production-backup-litestream-wal-replication)).
  Litestream 0.5.17+ refuses to overwrite an existing database or SQLite
  sidecar (`-wal`/`-shm`) unless `-force` is passed or the files are removed
  first. To restore onto a volume with `mbx-cache` and Litestream stopped:
  ```sh
  rm -f /var/lib/mbx-cache/metadata.sqlite3*
  litestream restore -config /etc/litestream.yml -integrity-check quick -o /var/lib/mbx-cache/metadata.sqlite3 /var/lib/mbx-cache/metadata.sqlite3
  chown 65532:65532 /var/lib/mbx-cache/metadata.sqlite3
  sqlite3 /var/lib/mbx-cache/metadata.sqlite3 "PRAGMA integrity_check;"
  ```
- **Manual consistent online backup** (safe while serving):
  ```sh
  sqlite3 /var/lib/mbx-cache/metadata.sqlite3 "VACUUM INTO '/backups/metadata-$(date +%Y%m%dT%H%M%SZ).sqlite3';"
  ```
  (Or `sqlite3 /var/lib/mbx-cache/metadata.sqlite3 ".backup '/backups/metadata.sqlite3'"`.)
- **Consistent offline backup** (when stopped):
  Run `mbx-cache --sweep-metadata-older-than-days 35` (which runs a `TRUNCATE`
  checkpoint), then copy `metadata.sqlite3`.
- **Restore**:
  1. Stop `mbx-cache`.
  2. Remove existing `metadata.sqlite3`, `metadata.sqlite3-wal`,
     `metadata.sqlite3-shm`, and `metadata.sqlite3.lock`.
  3. Copy the verified backup file to `/var/lib/mbx-cache/metadata.sqlite3` and
     ensure ownership is `65532:65532`.
  4. Verify integrity: `sqlite3 /var/lib/mbx-cache/metadata.sqlite3 "PRAGMA integrity_check;"`
  5. Start `mbx-cache`.

## Known limitations

1. **Single active writer replica**: SQLite + `sole-writer` is designed for one
   server instance attached to one block volume. Horizontal multi-replica
   scaling requires the PostgreSQL backend.
2. **No shared network filesystems**: WAL mode cannot run on NFS or AWS EFS.
3. **Serialized write throughput under `synchronous=full`**: Default
   `MBX_CACHE_SQLITE_SYNCHRONOUS=normal` is crash-safe and sustains thousands of
   commits/sec, but at most the last few seconds of cache metadata could roll
   back on abrupt host power loss (never on process crash/restart). Setting
   `synchronous=full` forces per-commit `fsync` and severely limits concurrent
   CI write bursts on EBS/ext4 (see [benchmarks.md](benchmarks.md)).
4. **Queue saturation backpressure**: When concurrent writes exceed
   `MBX_CACHE_SQLITE_WRITER_QUEUE_CAPACITY`, excess writes immediately receive
   HTTP `503 Service Unavailable` with `Retry-After: 1` rather than growing
   memory unboundedly.
5. **Cross-namespace object age**: Matching upstream PostgreSQL semantics, a
   second namespace registering a blob already uploaded earlier by a different
   namespace records `created_at = now()`, so its row can outlive the object's
   S3 lifecycle until either a read triggers `forget_blob` or the next sweep
   removes it.

## Upstream rebase instructions

Fork changes are intentionally isolated (`src/metadata/sqlite.rs`,
`migrations-sqlite/`, `docker-compose.sqlite.yml`, `docs/`) with minimal,
targeted edits to upstream files (`Cargo.toml`, `src/config.rs`,
`src/metadata/mod.rs`, `src/metrics.rs`, `src/server.rs`, `src/main.rs`,
`Dockerfile`, `charts/mbx-cache`).

```sh
# 1. Fetch upstream
git fetch upstream

# 2. Update local main to upstream/main (or a target upstream release SHA)
git checkout main
git merge --ff-only upstream/main

# 3. Rebase the SQLite branch onto updated main
git checkout sqlite-sole-writer
git rebase main

# 4. Verify all feature matrices, lints, licenses, and tests
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo clippy --all-targets --no-default-features --features sqlite -- -D warnings
cargo test --locked --all-features
cargo test --locked --no-default-features --features sqlite
cargo deny check bans licenses sources
```

If upstream adds a new method to `MetadataStore` or adds a PostgreSQL migration
in `migrations/`:

1. Leave `migrations/` strictly identical to upstream.
2. Add a corresponding numbered SQLite migration under `migrations-sqlite/`
   (for example, `0002_<change>.sql`) and implement the new trait method in
   `src/metadata/sqlite.rs`.
3. Update the pinned upstream SHA noted at the top of `docs/sqlite.md`.
