//! Wall-clock time: the injectable timing primitive shared by the
//! `Ingestion Queue` (record TTLs), the rate limiter (token refills) and
//! their deterministic tests.

use std::time::{SystemTime, UNIX_EPOCH};

/// A source of wall-clock time, injectable for deterministic TTL tests.
pub trait Clock: Send + Sync {
    /// Current time as milliseconds since the Unix epoch.
    fn now_unix_ms(&self) -> u64;
}

/// The system wall clock.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_unix_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_millis() as u64)
            .unwrap_or(0)
    }
}
