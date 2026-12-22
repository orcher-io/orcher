//! # Test Container Management
//!
//! This module provides test container management for integration testing,
//! using testcontainers to spin up PostgreSQL instances for tests.

#[cfg(test)]
pub mod postgres;

// Re-export for convenience
#[cfg(test)]
pub use postgres::*;
