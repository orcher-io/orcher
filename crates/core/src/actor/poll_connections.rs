//! Which connections each worker's actor polls come over, to tell soon after
//! a worker process dies that the operations it took will get no answer.
//!
//! An exclusive actor operation holds its key until it is answered. A worker
//! killed while it runs one never answers it, and the key used to wait until
//! the worker's service had missed its heartbeats, about a minute. A killed
//! process also drops its connections, and the engine sees them close (the
//! same signal that releases a dead worker's workflow claims, see
//! `crate::worker::liveness`).
//!
//! So every actor poll notes the connection it came over, under the worker
//! that made it: its organization, service id and registration. Once every
//! connection a worker polled over here has closed, and it has not polled
//! here again within a short grace, it is [`gone`](ActorPollConnections::gone)
//! as far as this engine knows. The engine then records the operations it
//! took for that worker as lost, and the engine waiting for each fails it at
//! once (`ActorRouter::fail_lost`), so its key moves on.
//!
//! A live worker whose connection breaks opens another within moments. One
//! that cannot reach this engine for longer than the grace is taken for gone,
//! as it would be once its heartbeats stopped: the caller of an operation it
//! is still running is told to call again.
//!
//! Noting a poll is a map entry under a short lock; nothing here touches the
//! database.

use dashmap::DashMap;
use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use uuid::Uuid;

/// A worker as its actor polls name it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ActorTaker {
    /// Its organization; the nil UUID for none.
    pub organization_id: Uuid,
    /// The service id it registered under.
    pub service_id: String,
    /// The registration its polls were made under; empty when they name
    /// none.
    pub registration_id: String,
}

/// What this engine has seen of one worker's polls.
struct Sighting {
    /// The connections it polled over that are still open.
    connections: HashSet<SocketAddr>,
    /// When its last open connection closed; `None` while one is open.
    disconnected_at: Option<Instant>,
}

/// The connections workers' actor polls come over; see the module.
#[derive(Default)]
pub struct ActorPollConnections {
    takers: DashMap<ActorTaker, Sighting>,
    connections: DashMap<SocketAddr, HashSet<ActorTaker>>,
    disconnects: Notify,
    /// Off until [`enable`](Self::enable)d: polls are noted only then.
    enabled: AtomicBool,
}

impl ActorPollConnections {
    /// A tracker that has seen nothing.
    pub fn new() -> Self {
        Self::default()
    }

    /// Note a poll by `taker` over the connection from `peer`.
    pub fn seen(&self, peer: SocketAddr, taker: &ActorTaker) {
        if !self.enabled.load(Ordering::Acquire) {
            return;
        }
        let new_connection = {
            let mut sighting = self
                .takers
                .entry(taker.clone())
                .or_insert_with(|| Sighting {
                    connections: HashSet::new(),
                    disconnected_at: None,
                });
            sighting.disconnected_at = None;
            sighting.connections.insert(peer)
        };
        if new_connection {
            self.connections
                .entry(peer)
                .or_default()
                .insert(taker.clone());
        }
    }

    /// The connection from `peer` has closed. Every worker that polled over
    /// it and has no other connection open here is disconnected from now.
    pub fn connection_closed(&self, peer: SocketAddr) {
        let Some((_, takers)) = self.connections.remove(&peer) else {
            return;
        };
        let now = Instant::now();
        let mut any = false;
        for taker in takers {
            if let Some(mut sighting) = self.takers.get_mut(&taker) {
                sighting.connections.remove(&peer);
                if sighting.connections.is_empty() {
                    sighting.disconnected_at = Some(now);
                    any = true;
                }
            }
        }
        if any {
            self.disconnects.notify_one();
        }
    }

    /// Resolves once a worker's last connection here has closed since the
    /// last call (or one closes now).
    pub async fn disconnects(&self) {
        self.disconnects.notified().await;
    }

    /// The workers disconnected at least `grace` ago and not seen since,
    /// each with how long ago it was disconnected. Each is listed again at
    /// every call until it has been disconnected for `listed_for`, then
    /// forgotten here: by then its heartbeats tell whether it is alive.
    pub fn gone(&self, grace: Duration, listed_for: Duration) -> Vec<(ActorTaker, Duration)> {
        let gone: Vec<(ActorTaker, Duration)> = self
            .takers
            .iter()
            .filter_map(|entry| {
                let since = entry.value().disconnected_at?.elapsed();
                (since >= grace && entry.value().connections.is_empty())
                    .then(|| (entry.key().clone(), since))
            })
            .collect();
        for (taker, since) in &gone {
            if *since < listed_for {
                continue;
            }
            // Seen again since it was listed: kept.
            self.takers.remove_if(taker, |_, sighting| {
                sighting.connections.is_empty() && sighting.disconnected_at.is_some()
            });
        }
        gone
    }

    /// Start noting polls: only once something asks which workers are
    /// gone, so that nothing is kept that would never be forgotten.
    pub fn enable(&self) {
        self.enabled.store(true, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn taker(service: &str) -> ActorTaker {
        ActorTaker {
            organization_id: Uuid::nil(),
            service_id: service.to_string(),
            registration_id: "r1".to_string(),
        }
    }

    fn peer(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    fn tracker() -> ActorPollConnections {
        let polls = ActorPollConnections::new();
        polls.enable();
        polls
    }

    #[test]
    fn nothing_is_noted_until_enabled() {
        let polls = ActorPollConnections::new();
        polls.seen(peer(1), &taker("a"));
        polls.connection_closed(peer(1));
        assert!(polls.gone(Duration::ZERO, Duration::ZERO).is_empty());
        assert!(polls.takers.is_empty() && polls.connections.is_empty());
    }

    #[test]
    fn a_gone_worker_is_listed_until_it_has_been_gone_long_enough() {
        let polls = tracker();
        let a = taker("a");
        polls.seen(peer(1), &a);
        polls.connection_closed(peer(1));
        let long = Duration::from_secs(60);
        assert_eq!(polls.gone(Duration::ZERO, long).len(), 1);
        assert_eq!(polls.gone(Duration::ZERO, long).len(), 1, "listed again");
        assert_eq!(polls.gone(Duration::ZERO, Duration::ZERO).len(), 1);
        assert!(
            polls.gone(Duration::ZERO, long).is_empty(),
            "forgotten once listed for long enough"
        );
    }

    #[test]
    fn a_worker_is_gone_once_its_last_connection_closed_a_grace_ago() {
        let polls = tracker();
        let a = taker("a");
        polls.seen(peer(1), &a);
        polls.seen(peer(2), &a);
        polls.connection_closed(peer(1));
        assert!(
            polls.gone(Duration::ZERO, Duration::ZERO).is_empty(),
            "one connection is open"
        );
        polls.connection_closed(peer(2));
        assert!(
            polls
                .gone(Duration::from_secs(60), Duration::ZERO)
                .is_empty(),
            "not before the grace"
        );
        let gone = polls.gone(Duration::ZERO, Duration::ZERO);
        assert_eq!(gone.len(), 1);
        assert_eq!(gone[0].0, a);
        assert!(
            polls.gone(Duration::ZERO, Duration::ZERO).is_empty(),
            "listed once"
        );
    }

    #[test]
    fn a_worker_that_polls_again_is_not_gone() {
        let polls = tracker();
        let a = taker("a");
        polls.seen(peer(1), &a);
        polls.connection_closed(peer(1));
        polls.seen(peer(3), &a);
        assert!(polls.gone(Duration::ZERO, Duration::ZERO).is_empty());
    }

    #[test]
    fn only_the_workers_of_a_closed_connection_are_disconnected() {
        let polls = tracker();
        let (a, b) = (taker("a"), taker("b"));
        polls.seen(peer(1), &a);
        polls.seen(peer(2), &b);
        polls.connection_closed(peer(1));
        let gone: Vec<ActorTaker> = polls
            .gone(Duration::ZERO, Duration::ZERO)
            .into_iter()
            .map(|(t, _)| t)
            .collect();
        assert_eq!(gone, vec![a]);
    }
}
