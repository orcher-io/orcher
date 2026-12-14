//! Graceful shutdown coordination

use tokio::sync::broadcast;
use tracing::info;

/// Coordinator for graceful shutdown across all service components
pub struct ShutdownCoordinator {
    tx: broadcast::Sender<()>,
}

impl ShutdownCoordinator {
    /// Create a new shutdown coordinator
    pub fn new() -> Self {
        let (tx, _) = broadcast::channel(16);
        Self { tx }
    }

    /// Subscribe to shutdown notifications
    pub fn subscribe(&self) -> broadcast::Receiver<()> {
        self.tx.subscribe()
    }

    /// Trigger graceful shutdown for all subscribers
    pub fn trigger(&self) {
        info!("Triggering graceful shutdown");
        let _ = self.tx.send(());
    }
}

impl Default for ShutdownCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

/// The signals that ask the engine to stop (SIGTERM, SIGINT, or Ctrl+C).
///
/// Listening starts when this is made, not when it is first awaited: a signal
/// that arrives in between is kept for `recv`. Until it is made, a SIGTERM
/// kills the process outright.
pub struct StopSignals {
    #[cfg(unix)]
    sigterm: tokio::signal::unix::Signal,
    #[cfg(unix)]
    sigint: tokio::signal::unix::Signal,
}

impl StopSignals {
    /// Start listening for the stop signals
    pub fn listen() -> std::io::Result<Self> {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};

            Ok(Self {
                sigterm: signal(SignalKind::terminate())?,
                sigint: signal(SignalKind::interrupt())?,
            })
        }

        #[cfg(not(unix))]
        {
            Ok(Self {})
        }
    }

    /// Wait until one of the signals arrives, or return at once if one already has
    pub async fn recv(mut self) {
        #[cfg(unix)]
        {
            tokio::select! {
                _ = self.sigterm.recv() => info!("Received SIGTERM"),
                _ = self.sigint.recv() => info!("Received SIGINT"),
            }
        }

        #[cfg(not(unix))]
        {
            tokio::signal::ctrl_c()
                .await
                .expect("Failed to listen for Ctrl+C");
            info!("Received Ctrl+C");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_shutdown_coordinator_creation() {
        let coordinator = ShutdownCoordinator::new();
        let _rx = coordinator.subscribe();
        // Should not panic
    }

    #[tokio::test]
    async fn test_shutdown_trigger() {
        let coordinator = ShutdownCoordinator::new();
        let mut rx = coordinator.subscribe();

        coordinator.trigger();

        // Should receive shutdown signal
        let result = rx.recv().await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_multiple_subscribers() {
        let coordinator = ShutdownCoordinator::new();
        let mut rx1 = coordinator.subscribe();
        let mut rx2 = coordinator.subscribe();

        coordinator.trigger();

        // Both subscribers should receive the signal
        assert!(rx1.recv().await.is_ok());
        assert!(rx2.recv().await.is_ok());
    }

    /// A SIGTERM sent after `listen` and before anything awaits it is kept,
    /// not left to kill the process.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_stop_signal_sent_before_anyone_waits_is_kept() {
        let signals = StopSignals::listen().expect("listen for stop signals");

        let sent = std::process::Command::new("kill")
            .args(["-TERM", &std::process::id().to_string()])
            .status()
            .expect("run kill");
        assert!(sent.success());

        tokio::time::timeout(std::time::Duration::from_secs(5), signals.recv())
            .await
            .expect("the SIGTERM was not kept for recv");
    }

    #[test]
    fn test_default_impl() {
        let coordinator = ShutdownCoordinator::default();
        let _rx = coordinator.subscribe();
        // Should not panic
    }
}
