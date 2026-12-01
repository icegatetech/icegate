//! Run command implementation.
//!
//! Serves the console until a shutdown signal (SIGINT or SIGTERM) arrives, then drains the open
//! connections and closes the IO handle.

use std::path::PathBuf;
use std::pin::pin;
use std::sync::Arc;

use icegate_common::{CancellationToken, CatalogBuilder, IoHandle, init_tracing, start_listener_runtime};
use icegate_queue::ParquetQueueReader;

use crate::catalog::CatalogReader;
use crate::config::ConsoleConfig;
use crate::error::ConsoleError;
use crate::jobs::web::JobsSection;
use crate::pipeline::PipelineReader;
use crate::queue::WalReader;
use crate::server::{AppState, REQUEST_TIMEOUT, build_router, serve};

/// Execute the run command.
///
/// # Errors
///
/// Returns [`ConsoleError`] if the configuration is invalid, tracing or the listener runtime
/// cannot start, the catalog or WAL store cannot be built, the server fails, or a shutdown
/// signal handler cannot be installed.
pub async fn execute(config_path: PathBuf) -> Result<(), ConsoleError> {
    let config = ConsoleConfig::from_file(&config_path)?;
    // Held to the end of the function: dropping the guard flushes pending spans.
    let _tracing_guard = init_tracing(&config.tracing)?;

    let cancel_token = CancellationToken::new();
    let runtime = start_listener_runtime(config.tls.as_ref(), &cancel_token)?;
    let io = IoHandle::from_config(config.catalog.cache.as_ref(), Some(&config.storage.backend)).await?;

    // Not `?`: the handle must be closed on the failure path too, because the catalog's cache
    // may hold buffered writes `IoHandle::close` flushes.
    let outcome = run_until_shutdown(&config, &io, runtime, &cancel_token).await;
    io.close().await;
    outcome
}

/// Build the readers and serve until a shutdown signal arrives.
///
/// Whatever stops the server, the token ends up cancelled, so the listener runtime's background
/// tasks stop with it.
async fn run_until_shutdown(
    config: &ConsoleConfig,
    io: &IoHandle,
    runtime: icegate_common::ListenerRuntime,
    cancel_token: &CancellationToken,
) -> Result<(), ConsoleError> {
    // The catalog and WAL readers are built here, before the listener binds, so a catalog or WAL
    // location that cannot be opened stops the process at startup instead of on the first page
    // load. A job-state store that cannot be reached does not: see `JobsReader::connect`.
    let catalog = CatalogBuilder::from_config(&config.catalog, io, cancel_token.clone()).await?;
    let (wal_store, wal_prefix) = io
        .object_store_operator_registry()
        .resolve_object_store(&config.queue.common.base_path)?;
    // The prefix is the one the registry returns for this store, not the configured URL: the
    // store is already rooted at the bucket, so the reader must list below the prefix only.
    let queue_reader = ParquetQueueReader::new(
        wal_prefix,
        Arc::clone(&wal_store),
        config.queue.common.max_row_group_size,
    )?;
    let wal = WalReader::new(Arc::new(queue_reader), wal_store);
    let pipeline = PipelineReader::new(Arc::clone(&catalog), wal.clone());
    let jobs = match &config.jobs {
        Some(jobs_config) => Some(JobsSection::connect(jobs_config).await?),
        None => None,
    };

    let state = AppState {
        shutdown: cancel_token.clone(),
        wal,
        pipeline,
        catalog: CatalogReader::new(catalog),
        jobs,
        request_timeout: REQUEST_TIMEOUT,
    };
    let router = build_router(state, &config.static_dir);

    // `pin!` because the future is polled by `select!` and, when a signal wins, awaited again
    // below so the drain completes.
    let mut server = pin!(serve(&config.http, router, runtime));
    let signal = tokio::select! {
        outcome = &mut server => {
            cancel_token.cancel();
            return outcome;
        }
        signal = wait_for_shutdown_signal() => signal,
    };

    cancel_token.cancel();
    let drained = server.await;
    // A broken signal handler is reported, but only after the drain: connections close first.
    signal.and(drained)
}

/// Wait for SIGINT or SIGTERM; only SIGINT on non-unix platforms.
///
/// # Errors
///
/// [`ConsoleError::Io`] when a signal handler cannot be installed.
async fn wait_for_shutdown_signal() -> Result<(), ConsoleError> {
    #[cfg(unix)]
    {
        let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            interrupted = tokio::signal::ctrl_c() => interrupted?,
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}
