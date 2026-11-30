//! Interval-based loop for periodic maintenance workers.
//!
//! [`run_interval_loop`] fires a task on a fixed schedule without any
//! job-queue polling or backoff. It is used by the reconcile worker, which
//! performs a full dataset scan rather than claiming individual jobs.

use std::future::Future;
use std::time::Duration;

use anyhow::Result;
use tokio::signal;
use tracing::{error, info};

/// Run an interval-based worker loop that fires a task on a fixed schedule.
///
/// Unlike [`super::fixed::run_poll_loop`], this does not track empty polls or
/// apply backoff. It is intended for periodic maintenance tasks (e.g. the
/// reconcile worker) that scan the full dataset rather than claiming individual
/// jobs.
///
/// The loop exits cleanly on `SIGTERM` or `SIGINT`.
pub async fn run_interval_loop<F, Fut>(interval: Duration, task: F) -> Result<()>
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let mut sigterm = signal::unix::signal(signal::unix::SignalKind::terminate())?;
    let mut sigint = signal::unix::signal(signal::unix::SignalKind::interrupt())?;

    loop {
        tokio::select! {
            _ = sigterm.recv() => {
                info!("Received SIGTERM, shutting down...");
                break;
            }
            _ = sigint.recv() => {
                info!("Received SIGINT, shutting down...");
                break;
            }
            _ = tokio::time::sleep(interval) => {
                if let Err(e) = task().await {
                    error!(error = %e, "Reconciliation run failed");
                }
            }
        }
    }

    info!("Reconciliation worker stopped");
    Ok(())
}
