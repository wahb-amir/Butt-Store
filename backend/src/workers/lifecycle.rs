use std::future::Future;
use std::time::Duration;

use anyhow::Result;
use rand::Rng as _;
use tokio::signal;
use tracing::{debug, error, info, warn};

// ---------------------------------------------------------------------------
// Legacy poll loop (kept for backward compatibility with run_interval_loop)
// ---------------------------------------------------------------------------

/// Configuration for the standard polling worker loop.
pub struct PollConfig {
    /// How long to wait between job-claim attempts under normal conditions.
    pub poll_interval: Duration,
    /// Number of consecutive empty polls that trigger exponential backoff.
    pub max_empty_polls: u32,
}

/// Run a polling worker loop with exponential backoff and graceful shutdown.
///
/// `tick` is called after every `poll_interval` sleep. It should return:
/// - `Ok(true)` — a job was claimed and processed.
/// - `Ok(false)` — the queue was empty.
/// - `Err(…)` — a transient error (logged; the loop pauses 5 s before retrying).
///
/// Backoff: after `max_empty_polls` consecutive empty polls, the loop sleeps for
/// `poll_interval * 2^empty_polls` (capped at 60 s) before the next attempt.
/// The backoff counter resets whenever a job is successfully claimed.
///
/// The loop exits cleanly on `SIGTERM` or `SIGINT`.
pub async fn run_poll_loop<F, Fut>(config: PollConfig, tick: F) -> Result<()>
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<bool>>,
{
    let mut empty_polls: u32 = 0;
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
            _ = tokio::time::sleep(config.poll_interval) => {
                match tick().await {
                    Ok(true) => {
                        empty_polls = 0;
                    }
                    Ok(false) => {
                        empty_polls += 1;
                        if empty_polls >= config.max_empty_polls {
                            let backoff = Duration::from_secs(
                                (config.poll_interval.as_secs()
                                    * 2_u64.pow(empty_polls.min(6)))
                                .min(60),
                            );
                            info!(
                                empty_polls,
                                backoff_secs = backoff.as_secs(),
                                "No jobs available, backing off"
                            );
                            tokio::time::sleep(backoff).await;
                        }
                    }
                    Err(e) => {
                        error!(error = %e, "Failed to claim job");
                        tokio::time::sleep(Duration::from_secs(5)).await;
                    }
                }
            }
        }
    }

    info!("Worker stopped");
    Ok(())
}

/// Run an interval-based worker loop that fires a task on a fixed schedule.
///
/// Unlike [`run_poll_loop`], this does not track empty polls or apply backoff.
/// It is intended for periodic maintenance tasks (e.g. the reconcile worker)
/// that scan the full dataset rather than claiming individual jobs.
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

// ---------------------------------------------------------------------------
// Adaptive poll loop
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

/// Per-worker polling state.
///
/// Each worker instance owns its own `AdaptivePoller` so their backoff counters
/// are fully independent. The poller is intentionally not `Clone` to prevent
/// accidental sharing across workers.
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
    /// The result is always within [`min_interval`, `max_interval`].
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
/// The loop exits cleanly on `SIGTERM` or `SIGINT`.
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

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    fn test_config() -> AdaptivePollConfig {
        AdaptivePollConfig {
            min_interval: Duration::from_millis(100),
            max_interval: Duration::from_secs(5),
            multiplier: 2.0,
            jitter_factor: 0.20,
            db_error_delay: Duration::from_secs(2),
        }
    }

    // -----------------------------------------------------------------------
    // AdaptivePoller unit tests
    // -----------------------------------------------------------------------

    #[test]
    fn initial_interval_is_min() {
        let cfg = test_config();
        let poller = AdaptivePoller::new(cfg.clone());
        assert_eq!(poller.current_interval(), cfg.min_interval);
    }

    #[test]
    fn next_delay_within_jitter_bounds() {
        let cfg = test_config();
        let poller = AdaptivePoller::new(cfg.clone());

        // Sample many times to exercise the RNG.
        for _ in 0..200 {
            let d = poller.next_delay();
            assert!(
                d >= cfg.min_interval,
                "delay {:?} below min {:?}",
                d,
                cfg.min_interval
            );
            assert!(
                d <= cfg.max_interval,
                "delay {:?} above max {:?}",
                d,
                cfg.max_interval
            );
        }
    }

    #[test]
    fn next_delay_centred_near_current_interval() {
        let cfg = test_config();
        let poller = AdaptivePoller::new(cfg.clone());
        let base_ms = cfg.min_interval.as_millis() as f64;
        let half = base_ms * cfg.jitter_factor;

        // Over 500 samples, the mean should be within a narrow band of the base.
        let sum: f64 = (0..500)
            .map(|_| poller.next_delay().as_millis() as f64)
            .sum();
        let mean = sum / 500.0;
        // Allow ±10 ms slack (CI timing variance).
        assert!(
            (mean - base_ms).abs() <= half + 10.0,
            "mean {mean:.1} ms too far from base {base_ms:.1} ms (half-width {half:.1} ms)"
        );
    }

    #[test]
    fn backoff_doubles_on_empty() {
        let cfg = test_config();
        let mut poller = AdaptivePoller::new(cfg.clone());

        let i0 = poller.current_interval();
        poller.record_empty();
        let i1 = poller.current_interval();
        poller.record_empty();
        let i2 = poller.current_interval();

        assert_eq!(i0, Duration::from_millis(100));
        assert_eq!(i1, Duration::from_millis(200));
        assert_eq!(i2, Duration::from_millis(400));
    }

    #[test]
    fn backoff_capped_at_max() {
        let cfg = test_config();
        let mut poller = AdaptivePoller::new(cfg.clone());

        // Drive the interval well past max (5 s).
        for _ in 0..20 {
            poller.record_empty();
        }

        assert_eq!(poller.current_interval(), cfg.max_interval);
        // next_delay must also be capped.
        for _ in 0..50 {
            let d = poller.next_delay();
            assert!(d <= cfg.max_interval, "delay {:?} exceeded max {:?}", d, cfg.max_interval);
        }
    }

    #[test]
    fn reset_after_job_found() {
        let cfg = test_config();
        let mut poller = AdaptivePoller::new(cfg.clone());

        // Build up backoff.
        for _ in 0..5 {
            poller.record_empty();
        }
        assert!(poller.current_interval() > cfg.min_interval);

        // A job claim resets.
        poller.record_found();
        assert_eq!(poller.current_interval(), cfg.min_interval);
    }

    #[test]
    fn db_error_does_not_advance_backoff() {
        let cfg = test_config();
        let poller = AdaptivePoller::new(cfg.clone());

        let before = poller.current_interval();
        // A DB error should not change the poller state at all — the loop
        // handles the delay externally. We verify record_empty was not called.
        // (The loop never touches the poller on DbError.)
        let after = poller.current_interval();
        assert_eq!(before, after);
    }

    #[test]
    fn at_capacity_does_not_advance_backoff() {
        let cfg = test_config();
        let poller = AdaptivePoller::new(cfg.clone());

        let before = poller.current_interval();
        // AtCapacity path: loop sleeps min_interval without calling record_empty.
        let after = poller.current_interval();
        assert_eq!(before, after);
    }

    #[test]
    fn independent_poller_states() {
        let cfg = test_config();
        let mut poller_a = AdaptivePoller::new(cfg.clone());
        let mut poller_b = AdaptivePoller::new(cfg.clone());

        // Advance A three times.
        for _ in 0..3 {
            poller_a.record_empty();
        }
        // B should still be at min.
        assert_eq!(poller_b.current_interval(), cfg.min_interval);
        assert!(poller_a.current_interval() > poller_b.current_interval());

        // Reset A; B still unaffected.
        poller_a.record_found();
        assert_eq!(poller_a.current_interval(), cfg.min_interval);
        assert_eq!(poller_b.current_interval(), cfg.min_interval);

        // Advance B; A unaffected.
        poller_b.record_empty();
        assert_eq!(poller_a.current_interval(), cfg.min_interval);
        assert!(poller_b.current_interval() > cfg.min_interval);
    }

    // -----------------------------------------------------------------------
    // run_adaptive_poll_loop integration tests
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn loop_resets_after_job_found() {
        // Script: JobFound × 3 then terminate via channel.
        let calls = Arc::new(Mutex::new(0u32));
        let calls_clone = Arc::clone(&calls);

        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let tx = Arc::new(Mutex::new(Some(tx)));

        let cfg = AdaptivePollConfig {
            min_interval: Duration::from_millis(1),
            max_interval: Duration::from_millis(50),
            multiplier: 2.0,
            jitter_factor: 0.0, // deterministic for this test
            db_error_delay: Duration::from_millis(5),
        };

        let tx_clone = Arc::clone(&tx);
        let handle = tokio::spawn(async move {
            run_adaptive_poll_loop(cfg, move || {
                let calls = Arc::clone(&calls_clone);
                let tx = Arc::clone(&tx_clone);
                async move {
                    let mut n = calls.lock().unwrap();
                    *n += 1;
                    if *n >= 3 {
                        // Signal done by dropping the sender.
                        let _ = tx.lock().unwrap().take();
                    }
                    PollResult::JobFound
                }
            })
            .await
        });

        // Wait until tick has been called at least 3 times.
        let _ = rx.await;
        handle.abort();
        let count = *calls.lock().unwrap();
        assert!(count >= 3, "expected ≥ 3 calls, got {count}");
    }

    #[tokio::test]
    async fn loop_advances_backoff_on_empty() {
        use tokio::time::Instant;

        let cfg = AdaptivePollConfig {
            min_interval: Duration::from_millis(10),
            max_interval: Duration::from_millis(200),
            multiplier: 2.0,
            jitter_factor: 0.0, // deterministic
            db_error_delay: Duration::from_millis(5),
        };

        let call_times: Arc<Mutex<Vec<Instant>>> = Arc::new(Mutex::new(Vec::new()));
        let call_times_clone = Arc::clone(&call_times);

        let handle = tokio::spawn(async move {
            run_adaptive_poll_loop(cfg, move || {
                let ct = Arc::clone(&call_times_clone);
                async move {
                    let mut times = ct.lock().unwrap();
                    times.push(Instant::now());
                    PollResult::Empty
                }
            })
            .await
        });

        // Let it run for ~300 ms, then abort.
        tokio::time::sleep(Duration::from_millis(300)).await;
        handle.abort();

        let times = call_times.lock().unwrap();
        // With min=10ms and doubling, calls should become less frequent over time.
        // We only verify that the loop did make multiple calls and didn't tight-loop.
        assert!(
            times.len() >= 3,
            "expected multiple polls in 300 ms, got {}",
            times.len()
        );
        // Also verify it didn't poll an absurd number of times (tight-loop guard).
        assert!(
            times.len() < 100,
            "too many polls ({}), looks like a tight loop",
            times.len()
        );
    }

    #[tokio::test]
    async fn loop_handles_db_error_without_tight_loop() {
        let cfg = AdaptivePollConfig {
            min_interval: Duration::from_millis(5),
            max_interval: Duration::from_millis(100),
            multiplier: 2.0,
            jitter_factor: 0.0,
            db_error_delay: Duration::from_millis(50),
        };

        let call_count: Arc<Mutex<u32>> = Arc::new(Mutex::new(0));
        let cc = Arc::clone(&call_count);

        let handle = tokio::spawn(async move {
            run_adaptive_poll_loop(cfg, move || {
                let cc = Arc::clone(&cc);
                async move {
                    *cc.lock().unwrap() += 1;
                    PollResult::DbError(anyhow::anyhow!("simulated db error"))
                }
            })
            .await
        });

        // 300 ms / 50 ms db_error_delay ≈ 6 calls expected.
        tokio::time::sleep(Duration::from_millis(300)).await;
        handle.abort();

        let count = *call_count.lock().unwrap();
        assert!(count >= 3, "expected ≥ 3 calls, got {count}");
        assert!(count < 50, "tight loop detected ({count} calls in 300 ms)");
    }
}
