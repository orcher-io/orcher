//! ORCHER Monitoring
//!
//! The engine's logging setup, its Prometheus exporter, and the metrics it
//! records.

pub use metrics as metrics_crate;

pub mod error;
pub mod exporters;
pub mod logging;
pub mod metrics;

/// Returns the version of the monitoring crate
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}
