//! Worker lifecycle utilities.
//!
//! This module is organised into three focused submodules:
//!
//! | Submodule   | Contents                                                    |
//! |-------------|-------------------------------------------------------------|
//! | [`adaptive`] | [`AdaptivePollConfig`], [`AdaptivePoller`], [`PollResult`], [`run_adaptive_poll_loop`] |
//! | [`fixed`]    | [`PollConfig`], [`run_poll_loop`] (legacy fixed-interval loop) |
//! | [`interval`] | [`run_interval_loop`] (reconcile worker periodic loop)      |
//!
//! All public items are re-exported from this module so callers can import
//! directly from `workers::lifecycle` without knowing the internal layout.

pub mod adaptive;
pub mod fixed;
pub mod interval;
pub mod heartbeat;

#[cfg(test)]
mod tests;

// Re-export everything that callers currently reference.
pub use adaptive::{AdaptivePollConfig, AdaptivePoller, PollResult, run_adaptive_poll_loop};
pub use fixed::{PollConfig, run_poll_loop};
pub use interval::run_interval_loop;
pub use heartbeat::JobLease;
