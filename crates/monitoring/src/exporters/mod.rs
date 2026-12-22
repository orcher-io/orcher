//! The Prometheus exporter.

pub mod prometheus;

pub use prometheus::{PrometheusConfig, PrometheusExporter};

pub use prometheus::setup_prometheus_exporter;

use crate::error::MonitoringError;

pub type ExporterResult<T> = Result<T, MonitoringError>;

pub trait ExporterConfig {
    fn validate(&self) -> ExporterResult<()>;
    fn description(&self) -> String;
}

pub trait Exporter {
    fn start(&mut self) -> ExporterResult<()>;
    fn stop(&mut self) -> ExporterResult<()>;
    fn is_running(&self) -> bool;
    fn health_status(&self) -> ExporterResult<String>;
}
