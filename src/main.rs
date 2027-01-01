mod auth;
mod config;
mod metadata;
mod metrics;
mod model;
mod pack;
mod server;
mod storage;

use axum_server::tls_rustls::RustlsConfig;
use clap::Parser;
use config::Config;
use jdx_err::{Context, PanicHook, Renderer, Result};
use metadata::MetadataStore;
use metrics::Metrics;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> std::process::ExitCode {
    PanicHook::new()
        .app(env!("CARGO_PKG_NAME"), env!("CARGO_PKG_VERSION"))
        .install();
    match run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(err) => {
            Renderer::new().eprint(&err);
            std::process::ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<()> {
    let config = Config::parse();
    if let Some(url) = &config.healthcheck_url {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()?;
        let response = client.get(url).send().await?;
        jdx_err::ensure!(
            response.status().is_success(),
            "healthcheck {url} returned HTTP {}",
            response.status()
        );
        return Ok(());
    }
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "mbx_cache=info,tower_http=info".into()),
        )
        .json()
        .init();

    let metrics = Arc::new(Metrics::new());
    let metadata = metadata::from_config(&config, metrics.clone()).await?;
    // A sweep is an operator action, not part of serving: do it and exit rather
    // than deleting from under a live server.
    if let Some(days) = config.sweep_metadata_older_than_days {
        let swept = metadata.sweep(days).await;
        let shutdown = metadata.shutdown().await;
        let swept = swept?;
        shutdown?;
        info!(
            older_than_days = days,
            blobs = swept.blobs,
            action_results = swept.action_results,
            manifests = swept.manifests,
            "swept metadata"
        );
        return Ok(());
    }

    jdx_err::ensure!(
        config.max_spool_bytes == 0 || config.max_spool_bytes >= config.max_blob_bytes,
        "--max-spool-bytes must be 0 or at least --max-blob-bytes, or the largest uploads can never be spooled"
    );
    let blobs = storage::from_config(&config).await?;
    let state = server::AppState::with_metrics(
        blobs,
        metadata.clone(),
        auth::Authorizer::new(
            config.tokens_json.as_deref(),
            config.oidc_providers_json.as_deref(),
            config.allow_anonymous,
            config.anonymous_read_namespaces_json.as_deref(),
        )
        .await?,
        config.max_blob_bytes,
        config.pack_store_concurrency as usize,
        config.max_spool_bytes,
        metrics.clone(),
    );

    let maintenance_cancel = CancellationToken::new();
    let maintenance_task = (config.maintenance_interval_seconds > 0).then(|| {
        tokio::spawn(run_maintenance_loop(
            metadata.clone(),
            metrics.clone(),
            Duration::from_secs(config.maintenance_interval_seconds),
            config.maintenance_retention_days,
            config.maintenance_batch_size as usize,
            maintenance_cancel.clone(),
        ))
    });

    let app = server::router(state.clone());
    let serve_result = if let (Some(cert), Some(key)) = (&config.tls_cert, &config.tls_key) {
        let tls = tls_config(cert, key).with_context(|| {
            format!("load TLS cert {} and key {}", cert.display(), key.display())
        })?;
        let handle = axum_server::Handle::new();
        tokio::spawn({
            let handle = handle.clone();
            async move {
                shutdown_signal().await;
                handle.graceful_shutdown(None);
            }
        });
        info!(address = %config.listen, "mbx-cache listening with TLS");
        axum_server::bind_rustls(config.listen, tls)
            .handle(handle)
            .serve(app.into_make_service())
            .await
            .map_err(jdx_err::Error::from)
    } else {
        let listener = TcpListener::bind(config.listen).await?;
        info!(address = %config.listen, "mbx-cache listening");
        axum::serve(listener, app)
            .with_graceful_shutdown(shutdown_signal())
            .await
            .map_err(jdx_err::Error::from)
    };

    // Stop scheduled maintenance before flushing pending accesses and draining
    // the sole-writer queue so no new maintenance writes race shutdown.
    maintenance_cancel.cancel();
    if let Some(task) = maintenance_task {
        let _ = task.await;
    }
    state.flush_access().await;
    let shutdown_result = metadata.shutdown().await;
    serve_result?;
    shutdown_result?;
    Ok(())
}

async fn run_maintenance_loop(
    metadata: Arc<dyn MetadataStore>,
    metrics: Arc<Metrics>,
    interval: Duration,
    retention_days: u32,
    batch_size: usize,
    cancel: CancellationToken,
) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // Skip the immediate first tick so startup does not contend with initial traffic.
    ticker.tick().await;
    loop {
        tokio::select! {
            () = cancel.cancelled() => return,
            _ = ticker.tick() => {}
        }
        let started = Instant::now();
        match metadata
            .sweep_online(retention_days, batch_size, cancel.clone())
            .await
        {
            Ok(swept) => {
                let outcome = if cancel.is_cancelled() {
                    "cancelled"
                } else {
                    "completed"
                };
                metrics.record_maintenance_run(outcome, started.elapsed(), Some(swept));
                info!(
                    outcome,
                    retention_days,
                    batch_size,
                    blobs = swept.blobs,
                    action_results = swept.action_results,
                    manifests = swept.manifests,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "completed scheduled metadata maintenance"
                );
            }
            Err(error) => {
                metrics.record_maintenance_run("error", started.elapsed(), None);
                warn!(%error, retention_days, "scheduled metadata maintenance failed");
            }
        }
    }
}

fn tls_config(cert: &Path, key: &Path) -> Result<RustlsConfig> {
    // rustls has both ring and aws-lc-rs enabled through other crates, so it
    // cannot pick a process default; name the provider for this server only.
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(
            CertificateDer::pem_file_iter(cert)?.collect::<Result<_, _>>()?,
            PrivateKeyDer::from_pem_file(key)?,
        )?;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(RustlsConfig::from_config(Arc::new(config)))
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("install Ctrl+C handler");
    };
    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM handler")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! { _ = ctrl_c => {}, _ = terminate => {} }
}
