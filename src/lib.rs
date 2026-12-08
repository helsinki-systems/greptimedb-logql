//! Loki's query API (LogQL) on top of GreptimeDB.

pub mod api;
pub mod config;
pub mod engine;
pub mod greptime;
pub mod logql;
pub mod telemetry;
pub mod units;

/// Runs CPU-heavy `f` on tokio's blocking pool, so it doesn't stall other requests. A panic in
/// `f` resumes in the caller.
pub(crate) async fn blocking<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    match tokio::task::spawn_blocking(f).await {
        Ok(value) => value,
        Err(e) => std::panic::resume_unwind(e.into_panic()),
    }
}
