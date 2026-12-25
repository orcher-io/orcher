//! # Storage Backends Module
//!
//! The PostgreSQL backend.

/// PostgreSQL backend implementation
#[cfg(feature = "postgres")]
pub mod postgres;

#[cfg(feature = "postgres")]
pub use postgres::{PostgresBackend, PostgresConfig};
