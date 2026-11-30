//! Adaptive polling loop with exponential backoff and jitter.
//!
//! # Overview
//!
//! [`run_adaptive_poll_loop`] is the primary worker loop for all job-claiming
//! workers. It drives an [`AdaptivePoller`] whose interval starts at
//! [`AdaptivePollConfig::min_interval`] and grows exponentially during idle
//! periods, capped at [`AdaptivePollConfig::max_interval`].
//!
//! Each poll returns a [`PollResult`] that tells the loop how to react:
//!
//! | Result        | Loop action                                              |
//! |---------------|----------------------------------------------------------|
//! | `JobFound`    | Reset interval → min; immediately re-poll (no sleep).   |
//! | `Empty`       | Advance backoff; sleep `next_delay()`.                  |
//! | `AtCapacity`  | Sleep `min_interval`; backoff counter unchanged.        |
//! | `DbError(e)`  | Log error; sleep `db_error_delay`; counter unchanged.   |
//!
//! Jitter (±[`AdaptivePollConfig::jitter_factor`] × interval) is applied on
//! every computed delay to prevent multiple workers from synchronising polls.
//!
//! # Worker independence
//!
//! Each worker instance owns its own [`AdaptivePoller`], so their backoff
//! counters are fully independent.

use std::future::Future;
use std::time::Duration;

use anyhow::Result;
use rand::Rng as _;
use tokio::signal;
use tracing::{debug, info, warn};

// ---------------------------------------------------------------------------
// PollResult
// ---------------------------------------------------------------------------

/// The outcome of a single poll attempt, returned by the `tick` closure passed
/// to [`run_adaptive_poll_loop`].
///
/// The loop uses this to decide how long to wait before the next poll:
/// - [`JobFound`]   → reset interval to minimum; re-poll immediately.
/// - [`Empty`]      → advance exponential backoff; sleep before next poll.
/// - [`AtCapacity`] → all execution slots are full; sleep `min_interval`, do
///                    not advance the backoff counter.
/// - [`DbError`]    → log the error; sleep a bounded `db_error_delay`; do not
///                    advance the backoff counter.
///
/// [`JobFound`]:   PollResult::JobFound
/// [`Empty`]:      PollResult::Empty
/// [`AtCapacity`]: PollResult::AtCapacity
/// [`DbError`]:    PollResult::DbError
pub enum PollResult {
    /// A job was claimed and dispatched for execution.
    JobFound,
    /// The queue was empty; no job available.
    Empty,
    /// All worker concurrency slots are occupied; skip this poll cycle.
    AtCapacity,
    /// A database (or other infrastructure) error occurred.
    DbError(anyhow::Error),
}

// ---------------------------------------------------------------------------
// AdaptivePollConfig
// ---------------------------------------------------------------------------

/// Tuning parameters for [`AdaptivePoller`] and [`run_adaptive_poll_loop`].
///
/// # Defaults (via [`AdaptivePollConfig::default`])
/// | Parameter        | Value  |
/// |------------------|--------|
/// | `min_interval`   | 100 ms |
/// | `max_interval`   | 5 s    |
/// | `multiplier`     | 2.0    |
/// | `jitter_factor`  | 0.20   |
/// | `db_error_delay` | 2 s    |
#[derive(Debug, Clone)]
pub struct AdaptivePollConfig {
    /// Shortest sleep between polls; also the interval used immediately after
    /// a successful job claim.
    pub min_interval: Duration,
    /// Longest sleep between polls during an idle period.
    pub max_interval: Duration,
    /// Multiplicative factor applied to the current interval on each empty poll.
    /// Must be > 1.0 for backoff to grow.
    pub multiplier: f64,
    /// Fraction of the computed interval used as the jitter half-width.
    /// E.g. `0.20` means the actual delay is within ±20 % of the computed value.
    /// Must be in `[0.0, 1.0)`.
    pub jitter_factor: f64,
    /// Fixed delay applied after a [`PollResult::DbError`] before retrying.
    /// Does **not** affect the adaptive backoff counter.
    pub db_error_delay: Duration,
}

impl Default for AdaptivePollConfig {
    fn default() -> Self {
        Self {
            min_interval: Duration::from_millis(100),
            max_interval: Duration::from_secs(5),
            multiplier: 2.0,
            jitter_factor: 0.20,
            db_error_delay: Duration::from_secs(2),
        }
    }
}

// ---------------------------------------------------------------------------
// AdaptivePoller
// ---------------------------------------------------------------------------

/// Per-worker polling state.
///
/// Each worker instance owns its own `AdaptivePoller` so their backoff counters
/// are fully independent. The poller is intentionally not `Clone` to prevent
/// accidental sharing across workers.
///
/// # Usage
///
/// ```ignore
/// let mut poller = AdaptivePoller::new(config);
///
/// loop {
///     tokio::time::sleep(poller.next_delay()).await;
///     match try_claim_job().await {
///         Some(_) => poller.record_found(),
///         None    => poller.record_empty(),
///     }
/// }
/// ```
pub struct AdaptivePoller {
    config: AdaptivePollConfig,
    /// Current base interval before jitter is applied.
    current_interval: Duration,
}

impl AdaptivePoller {
    /// Create a new poller starting at `config.min_interval`.
    pub fn new(config: AdaptivePollConfig) -> Self {
        let start = config.min_interval;
        Self {
            config,
            current_interval: start,
        }
    }

    /// Compute the next sleep duration, applying multiplicative jitter.
    ///
    /// A uniform random offset in `[-half, +half]` (where
    /// `half = current_interval × jitter_factor`) is added to the base
    /// duration, then the result is clamped to `[min_interval, max_interval]`.
    pub fn next_delay(&self) -> Duration {
        let base_ms = self.current_interval.as_secs_f64() * 1000.0;
        let half = base_ms * self.config.jitter_factor;
        // Thread-local RNG — no mutex overhead, no determinism requirement here.
        let jitter_ms = rand::thread_rng().gen_range(-half..=half);
        let ms = (base_ms + jitter_ms).max(0.0) as u64;
        Duration::from_millis(ms).clamp(self.config.min_interval, self.config.max_interval)
    }

    /// Record a successful job claim: reset the interval to the minimum.
    pub fn record_found(&mut self) {
        self.current_interval = self.config.min_interval;
    }

    /// Record an empty poll: multiply the interval by `multiplier`, cap at `max_interval`.
    pub fn record_empty(&mut self) {
        let next_ms = self.current_interval.as_secs_f64() * 1000.0 * self.config.multiplier;
        let next = Duration::from_millis(next_ms as u64);
        self.current_interval = next.min(self.config.max_interval);
    }

    /// Current base interval (before jitter), exposed for testing and logging.
    #[inline]
    pub fn current_interval(&self) -> Duration {
        self.current_interval
    }

    /// Reference to the configuration, exposed for testing.
    #[inline]
    pub fn config(&self) -> &AdaptivePollConfig {
        &self.config
    }
}

// ---------------------------------------------------------------------------
// run_adaptive_poll_loop
// ---------------------------------------------------------------------------

/// Run an adaptive polling worker loop with graceful shutdown.
///
/// # Polling behaviour
///
/// `tick` is invoked on every loop iteration and returns a [`PollResult`]:
///
/// | Result        | Loop action                                              |
/// |---------------|----------------------------------------------------------|
/// | `JobFound`    | Reset interval → min; immediately re-poll (no sleep).   |
/// | `Empty`       | Advance backoff; sleep `next_delay()`.                  |
/// | `AtCapacity`  | Sleep `min_interval`; backoff counter unchanged.        |
/// | `DbError(e)`  | Log error; sleep `db_error_delay`; counter unchanged.   |
///
/// # Shutdown
///
/// The loop exits cleanly on `SIGTERM` or `SIGINT`. Signals are checked with
/// `biased` priority in the select to ensure shutdown is never delayed by a
/// pending sleep future.
pub async fn run_adaptive_poll_loop<F, Fut>(config: AdaptivePollConfig, tick: F) -> Result<()>
where
    F: Fn() -> Fut,
    Fut: Future<Output = PollResult>,
{
    let mut poller = AdaptivePoller::new(config.clone());
    let mut sigterm = signal::unix::signal(signal::unix::SignalKind::terminate())?;
    let mut sigint = signal::unix::signal(signal::unix::SignalKind::interrupt())?;
    let mut sleep_duration = Duration::ZERO; // poll immediately on first tick

    loop {
        // --------------- shutdown or sleep ---------------
        tokio::select! {
            biased; // check signals before sleep to honour shutdown immediately

            _ = sigterm.recv() => {
                info!("Received SIGTERM, shutting down...");
                break;
            }
            _ = sigint.recv() => {
                info!("Received SIGINT, shutting down...");
                break;
            }
            _ = tokio::time::sleep(sleep_duration) => {}
        }

        // --------------- poll ---------------
        let result = tick().await;

        match result {
            PollResult::JobFound => {
                debug!(
                    poll_interval_ms = poller.current_interval().as_millis(),
                    result = "job_found",
                    "Poll: job claimed, resetting interval"
                );
                poller.record_found();
                // Re-poll immediately — do not sleep.
                sleep_duration = Duration::ZERO;
            }

            PollResult::Empty => {
                poller.record_empty();
                let delay = poller.next_delay();
                debug!(
                    poll_interval_ms = poller.current_interval().as_millis(),
                    delay_ms = delay.as_millis(),
                    result = "empty",
                    "Poll: queue empty, backing off"
                );
                sleep_duration = delay;
            }

            PollResult::AtCapacity => {
                let delay = config.min_interval;
                debug!(
                    delay_ms = delay.as_millis(),
                    result = "at_capacity",
                    "Poll: at capacity, waiting for slot"
                );
                // Do not advance the backoff counter.
                sleep_duration = delay;
            }

            PollResult::DbError(e) => {
                warn!(
                    error = %e,
                    delay_ms = config.db_error_delay.as_millis(),
                    result = "db_error",
                    "Poll: database error, retrying after delay"
                );
                // Do not advance the backoff counter.
                sleep_duration = config.db_error_delay;
            }
        }
    }

    info!("Worker stopped");
    Ok(())
}
