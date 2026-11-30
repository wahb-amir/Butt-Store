use anyhow::Result;
use backend::{
    config::Config,
    workers::{
        context::WorkerContext,
        init_tracing,
        lifecycle::AdaptivePollConfig,
        process::{ProcessWorkerConfig, run},
    },
};
use clap::Parser;
use std::time::Duration;

#[derive(Parser, Debug)]
#[command(name = "process_worker", about = "Distribution preparation worker")]
struct Args {
    /// Minimum poll interval in milliseconds (reset after each successful claim).
    #[arg(long, default_value = "100")]
    min_interval_ms: u64,

    /// Maximum poll interval in milliseconds (cap during idle backoff).
    #[arg(long, default_value = "5000")]
    max_interval_ms: u64,

    /// Exponential backoff multiplier applied on each empty poll.
    #[arg(long, default_value = "2.0")]
    multiplier: f64,

    /// Jitter factor (0.0–1.0): fraction of the interval used as the ±half-width.
    #[arg(long, default_value = "0.20")]
    jitter_factor: f64,

    /// Delay in milliseconds before retrying after a database error.
    #[arg(long, default_value = "2000")]
    db_error_delay_ms: u64,

    /// Worker identifier (for logging)
    #[arg(long, default_value = "process-worker-1")]
    worker_id: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    let args = Args::parse();
    init_tracing("process_worker");

    let config = Config::from_env();
    // This worker only reads from the database; Azure is not required.
    let ctx = WorkerContext::new_db_only(&config).await?;

    tracing::info!(
        "Starting distribution preparation worker: {}",
        args.worker_id
    );

    run(
        ctx,
        ProcessWorkerConfig {
            poll: AdaptivePollConfig {
                min_interval: Duration::from_millis(args.min_interval_ms),
                max_interval: Duration::from_millis(args.max_interval_ms),
                multiplier: args.multiplier,
                jitter_factor: args.jitter_factor,
                db_error_delay: Duration::from_millis(args.db_error_delay_ms),
            },
            worker_id: args.worker_id,
        },
    )
    .await
}
