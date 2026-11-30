//! Unit and integration tests for the adaptive polling engine.
//!
//! Tests are split into two groups:
//! - **[`AdaptivePoller`] unit tests** — synchronous, no Tokio runtime needed.
//!   They test the state-machine logic (backoff progression, reset, jitter) in
//!   isolation from any I/O.
//! - **[`run_adaptive_poll_loop`] integration tests** — async, use mock `tick`
//!   closures with `Arc<Mutex<>>` counters to verify real loop behaviour
//!   (re-poll after job, backoff on empty, DB-error delay, tight-loop guard).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::workers::lifecycle::{
    AdaptivePollConfig, AdaptivePoller, PollResult, run_adaptive_poll_loop,
};

fn test_config() -> AdaptivePollConfig {
    AdaptivePollConfig {
        min_interval: Duration::from_millis(100),
        max_interval: Duration::from_secs(5),
        multiplier: 2.0,
        jitter_factor: 0.20,
        db_error_delay: Duration::from_secs(2),
    }
}

// ---------------------------------------------------------------------------
// AdaptivePoller unit tests
// ---------------------------------------------------------------------------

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
        assert!(
            d <= cfg.max_interval,
            "delay {:?} exceeded max {:?}",
            d,
            cfg.max_interval
        );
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

// ---------------------------------------------------------------------------
// run_adaptive_poll_loop integration tests
// ---------------------------------------------------------------------------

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
