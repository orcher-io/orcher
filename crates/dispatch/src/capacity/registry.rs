//! Capacity registry for tracking worker capacity across task queues

use super::TaskPermits;
use dashmap::DashMap;
use orcher_common::types::dispatch::{GlobalCapacityStats, QueueCapacityStats, TaskPermitStats};
use std::sync::Arc;
use std::time::Duration;
use tracing::{info, warn};
use uuid::Uuid;

/// A task queue as one organization polls it: (organization, task_queue,
/// namespace). Namespace names are unique only within an organization, so
/// two organizations can use the same queue, namespace and worker identity
/// names; without the organization in the key one's pollers would take, and
/// use up, the other's permits.
type QueueKey = (Option<Uuid>, String, String);

fn queue_key(organization_id: Option<Uuid>, task_queue: &str, namespace: &str) -> QueueKey {
    (
        organization_id,
        task_queue.to_string(),
        namespace.to_string(),
    )
}

/// Tracks worker permits across all task queues, per organization.
pub struct CapacityRegistry {
    /// (organization, task_queue, namespace) -> worker_identity -> permits
    workers: DashMap<QueueKey, DashMap<String, Arc<TaskPermits>>>,
    default_capacity: usize,
    idle_timeout: Duration,
}

impl CapacityRegistry {
    pub fn new() -> Self {
        Self::with_config(100, Duration::from_secs(300))
    }

    pub fn with_config(default_capacity: usize, idle_timeout: Duration) -> Self {
        info!(
            default_capacity = default_capacity,
            idle_timeout_secs = idle_timeout.as_secs(),
            "Creating CapacityRegistry"
        );

        Self {
            workers: DashMap::new(),
            default_capacity,
            idle_timeout,
        }
    }

    /// Returns existing permits if the worker is already registered.
    pub fn register(
        &self,
        organization_id: Option<Uuid>,
        task_queue: &str,
        namespace: &str,
        identity: &str,
        max_permits: usize,
    ) -> Arc<TaskPermits> {
        let key = queue_key(organization_id, task_queue, namespace);
        let effective_permits = if max_permits == 0 {
            self.default_capacity
        } else {
            max_permits
        };

        let queue_workers = self.workers.entry(key.clone()).or_default();

        if let Some(existing) = queue_workers.get(identity) {
            return Arc::clone(existing.value());
        }

        let permits = Arc::new(TaskPermits::new(
            identity.to_string(),
            task_queue.to_string(),
            namespace.to_string(),
            effective_permits,
        ));

        queue_workers.insert(identity.to_string(), Arc::clone(&permits));

        info!(
            identity = %identity,
            task_queue = %task_queue,
            namespace = %namespace,
            max_permits = effective_permits,
            "Worker registered in capacity registry"
        );

        permits
    }

    pub fn get(
        &self,
        organization_id: Option<Uuid>,
        task_queue: &str,
        namespace: &str,
        identity: &str,
    ) -> Option<Arc<TaskPermits>> {
        let key = queue_key(organization_id, task_queue, namespace);
        self.workers
            .get(&key)
            .and_then(|queue_workers| queue_workers.get(identity).map(|p| Arc::clone(p.value())))
    }

    /// Return permits held longer than `ttl` across every worker on this
    /// replica; see [`TaskPermits::release_expired`].
    pub fn release_expired(&self, ttl: Duration) -> usize {
        let mut returned = 0;
        for queue in self.workers.iter() {
            for permits in queue.value().iter() {
                returned += permits.value().release_expired(ttl);
            }
        }
        returned
    }

    pub fn get_or_register(
        &self,
        organization_id: Option<Uuid>,
        task_queue: &str,
        namespace: &str,
        identity: &str,
        max_permits: usize,
    ) -> Arc<TaskPermits> {
        self.get(organization_id, task_queue, namespace, identity)
            .unwrap_or_else(|| {
                self.register(
                    organization_id,
                    task_queue,
                    namespace,
                    identity,
                    max_permits,
                )
            })
    }

    pub fn unregister(
        &self,
        organization_id: Option<Uuid>,
        task_queue: &str,
        namespace: &str,
        identity: &str,
    ) -> bool {
        let key = queue_key(organization_id, task_queue, namespace);
        if let Some(queue_workers) = self.workers.get(&key) {
            let removed = queue_workers.remove(identity).is_some();
            if removed {
                info!(
                    identity = %identity,
                    task_queue = %task_queue,
                    namespace = %namespace,
                    "Worker unregistered from capacity registry"
                );
            }
            return removed;
        }
        false
    }

    pub fn total_available(
        &self,
        organization_id: Option<Uuid>,
        task_queue: &str,
        namespace: &str,
    ) -> usize {
        let key = queue_key(organization_id, task_queue, namespace);
        self.workers
            .get(&key)
            .map(|queue_workers| queue_workers.iter().map(|w| w.value().available()).sum())
            .unwrap_or(0)
    }

    pub fn total_capacity(
        &self,
        organization_id: Option<Uuid>,
        task_queue: &str,
        namespace: &str,
    ) -> usize {
        let key = queue_key(organization_id, task_queue, namespace);
        self.workers
            .get(&key)
            .map(|queue_workers| queue_workers.iter().map(|w| w.value().capacity()).sum())
            .unwrap_or(0)
    }

    pub fn total_used(
        &self,
        organization_id: Option<Uuid>,
        task_queue: &str,
        namespace: &str,
    ) -> usize {
        let key = queue_key(organization_id, task_queue, namespace);
        self.workers
            .get(&key)
            .map(|queue_workers| queue_workers.iter().map(|w| w.value().used()).sum())
            .unwrap_or(0)
    }

    pub fn worker_count(
        &self,
        organization_id: Option<Uuid>,
        task_queue: &str,
        namespace: &str,
    ) -> usize {
        let key = queue_key(organization_id, task_queue, namespace);
        self.workers
            .get(&key)
            .map(|queue_workers| queue_workers.len())
            .unwrap_or(0)
    }

    pub fn available_worker_count(
        &self,
        organization_id: Option<Uuid>,
        task_queue: &str,
        namespace: &str,
    ) -> usize {
        let key = queue_key(organization_id, task_queue, namespace);
        self.workers
            .get(&key)
            .map(|queue_workers| {
                queue_workers
                    .iter()
                    .filter(|w| w.value().available() > 0)
                    .count()
            })
            .unwrap_or(0)
    }

    pub fn most_available_worker(
        &self,
        organization_id: Option<Uuid>,
        task_queue: &str,
        namespace: &str,
    ) -> Option<Arc<TaskPermits>> {
        let key = queue_key(organization_id, task_queue, namespace);
        self.workers.get(&key).and_then(|queue_workers| {
            queue_workers
                .iter()
                .filter(|w| w.value().available() > 0)
                .max_by_key(|w| w.value().available())
                .map(|w| Arc::clone(w.value()))
        })
    }

    /// Return the permit this replica holds for activation `activation` of
    /// `execution_id`, under whichever worker identity holds it. The activation
    /// number is unique to one hand-out, so this cannot return a permit that
    /// belongs to another; `false` when none is held here.
    pub fn release_activation(
        &self,
        organization_id: Option<Uuid>,
        task_queue: &str,
        namespace: &str,
        execution_id: &str,
        activation: i64,
    ) -> bool {
        self.workers(organization_id, task_queue, namespace)
            .iter()
            .any(|permits| permits.release_for_activation(execution_id, activation))
    }

    /// [`release_activation`](Self::release_activation) under any queue:
    /// for an activation completed on another engine, which says only which
    /// run and activation it was. `false` when this replica holds none.
    pub fn release_activation_anywhere(&self, execution_id: &str, activation: i64) -> bool {
        self.workers.iter().any(|queue| {
            queue.value().iter().any(|permits| {
                permits
                    .value()
                    .release_for_activation(execution_id, activation)
            })
        })
    }

    /// [`release_activation`](Self::release_activation) for the worker
    /// `identity` on any queue of `namespace` in `organization_id`: for a
    /// completion whose run cannot be read, so its queue is not known.
    pub fn release_activation_of_worker(
        &self,
        organization_id: Option<Uuid>,
        namespace: &str,
        identity: &str,
        execution_id: &str,
        activation: i64,
    ) -> bool {
        self.workers.iter().any(|queue| {
            let (org, _, ns) = queue.key();
            *org == organization_id
                && ns == namespace
                && queue
                    .value()
                    .get(identity)
                    .is_some_and(|permits| permits.release_for_activation(execution_id, activation))
        })
    }

    pub fn workers(
        &self,
        organization_id: Option<Uuid>,
        task_queue: &str,
        namespace: &str,
    ) -> Vec<Arc<TaskPermits>> {
        let key = queue_key(organization_id, task_queue, namespace);
        self.workers
            .get(&key)
            .map(|queue_workers| {
                queue_workers
                    .iter()
                    .map(|w| Arc::clone(w.value()))
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn queue_stats(
        &self,
        organization_id: Option<Uuid>,
        task_queue: &str,
        namespace: &str,
    ) -> QueueCapacityStats {
        let workers = self.workers(organization_id, task_queue, namespace);
        let worker_stats: Vec<TaskPermitStats> = workers.iter().map(|w| w.stats()).collect();

        let total_capacity: usize = worker_stats.iter().map(|s| s.max_permits).sum();
        let total_used: usize = worker_stats.iter().map(|s| s.used_permits).sum();
        let total_available: usize = worker_stats.iter().map(|s| s.available_permits).sum();

        QueueCapacityStats {
            task_queue: task_queue.to_string(),
            namespace: namespace.to_string(),
            worker_count: workers.len(),
            total_capacity,
            total_used,
            total_available,
            utilization: if total_capacity > 0 {
                total_used as f64 / total_capacity as f64
            } else {
                0.0
            },
            workers: worker_stats,
        }
    }

    /// Removes workers that have been idle longer than `idle_timeout`.
    pub fn cleanup(&self) -> usize {
        let mut removed = 0;

        self.workers.retain(|key, queue_workers| {
            let before = queue_workers.len();

            queue_workers.retain(|_identity, permits| {
                let last_activity = permits
                    .time_since_last_acquire()
                    .or_else(|| permits.time_since_last_release())
                    .unwrap_or(permits.uptime());

                let keep = last_activity < self.idle_timeout || permits.is_active();

                if !keep {
                    warn!(
                        identity = %permits.identity(),
                        organization_id = ?key.0,
                        task_queue = %key.1,
                        namespace = %key.2,
                        idle_secs = last_activity.as_secs(),
                        "Removing idle worker from capacity registry"
                    );
                }

                keep
            });

            removed += before - queue_workers.len();
            !queue_workers.is_empty()
        });

        if removed > 0 {
            info!(removed = removed, "Cleaned up idle workers from registry");
        }

        removed
    }

    pub fn global_stats(&self) -> GlobalCapacityStats {
        let mut queue_count = 0;
        let mut total_workers = 0;
        let mut total_capacity = 0;
        let mut total_used = 0;

        for queue in self.workers.iter() {
            queue_count += 1;
            for worker in queue.value().iter() {
                total_workers += 1;
                total_capacity += worker.value().capacity();
                total_used += worker.value().used();
            }
        }

        GlobalCapacityStats {
            queue_count,
            worker_count: total_workers,
            total_capacity,
            total_used,
            total_available: total_capacity.saturating_sub(total_used),
            utilization: if total_capacity > 0 {
                total_used as f64 / total_capacity as f64
            } else {
                0.0
            },
        }
    }
}

impl Default for CapacityRegistry {
    fn default() -> Self {
        Self::new()
    }
}

pub fn create_capacity_registry() -> Arc<CapacityRegistry> {
    Arc::new(CapacityRegistry::new())
}

pub fn create_capacity_registry_with_config(
    default_capacity: usize,
    idle_timeout: Duration,
) -> Arc<CapacityRegistry> {
    Arc::new(CapacityRegistry::with_config(
        default_capacity,
        idle_timeout,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A worker's permit for an activation is found on whichever of its
    /// queues holds it, but only for that worker, organization and
    /// namespace, and only once.
    #[test]
    fn a_workers_permit_is_returned_without_knowing_its_queue() {
        let registry = CapacityRegistry::new();
        let org = Some(Uuid::new_v4());
        let ours = registry.register(org, "queue-b", "ns", "worker-1", 2);
        let other = registry.register(org, "queue-b", "ns", "worker-2", 2);
        ours.try_acquire_guard().unwrap().keep_activation("exec", 3);
        other
            .try_acquire_guard()
            .unwrap()
            .keep_activation("exec", 3);
        registry.register(org, "queue-a", "ns", "worker-1", 2);

        assert!(!registry.release_activation_of_worker(org, "ns", "worker-1", "exec", 2));
        assert!(!registry.release_activation_of_worker(None, "ns", "worker-1", "exec", 3));
        assert!(!registry.release_activation_of_worker(org, "other", "worker-1", "exec", 3));
        assert!(registry.release_activation_of_worker(org, "ns", "worker-1", "exec", 3));
        assert!(!registry.release_activation_of_worker(org, "ns", "worker-1", "exec", 3));
        assert_eq!((ours.used(), other.used()), (0, 1), "only its own worker's");
    }

    #[test]
    fn test_capacity_registry_register() {
        let registry = CapacityRegistry::new();

        let permits = registry.register(None, "queue", "ns", "worker-1", 100);
        assert_eq!(permits.capacity(), 100);
        assert_eq!(permits.identity(), "worker-1");

        let permits2 = registry.register(None, "queue", "ns", "worker-1", 50);
        assert_eq!(permits2.capacity(), 100);

        let permits3 = registry.register(None, "queue", "ns", "worker-2", 50);
        assert_eq!(permits3.capacity(), 50);

        assert_eq!(registry.worker_count(None, "queue", "ns"), 2);
    }

    #[test]
    fn test_capacity_registry_totals() {
        let registry = CapacityRegistry::new();

        registry.register(None, "queue", "ns", "worker-1", 100);
        registry.register(None, "queue", "ns", "worker-2", 100);

        assert_eq!(registry.total_capacity(None, "queue", "ns"), 200);
        assert_eq!(registry.total_available(None, "queue", "ns"), 200);
        assert_eq!(registry.total_used(None, "queue", "ns"), 0);

        let permits = registry.get(None, "queue", "ns", "worker-1").unwrap();
        permits.try_acquire_many(30);

        assert_eq!(registry.total_capacity(None, "queue", "ns"), 200);
        assert_eq!(registry.total_available(None, "queue", "ns"), 170);
        assert_eq!(registry.total_used(None, "queue", "ns"), 30);
    }

    #[test]
    fn test_capacity_registry_most_available() {
        let registry = CapacityRegistry::new();

        let w1 = registry.register(None, "queue", "ns", "worker-1", 100);
        let _w2 = registry.register(None, "queue", "ns", "worker-2", 100);

        let most = registry.most_available_worker(None, "queue", "ns");
        assert!(most.is_some());

        w1.try_acquire_many(80);

        let most = registry.most_available_worker(None, "queue", "ns").unwrap();
        assert_eq!(most.identity(), "worker-2");
    }

    #[test]
    fn test_capacity_registry_unregister() {
        let registry = CapacityRegistry::new();

        registry.register(None, "queue", "ns", "worker-1", 100);
        assert_eq!(registry.worker_count(None, "queue", "ns"), 1);

        registry.unregister(None, "queue", "ns", "worker-1");
        assert_eq!(registry.worker_count(None, "queue", "ns"), 0);
    }

    #[test]
    fn test_queue_stats() {
        let registry = CapacityRegistry::new();

        let w1 = registry.register(None, "queue", "ns", "worker-1", 100);
        let _w2 = registry.register(None, "queue", "ns", "worker-2", 50);

        w1.try_acquire_many(30);

        let stats = registry.queue_stats(None, "queue", "ns");
        assert_eq!(stats.worker_count, 2);
        assert_eq!(stats.total_capacity, 150);
        assert_eq!(stats.total_used, 30);
        assert_eq!(stats.total_available, 120);
        assert!((stats.utilization - 0.2).abs() < 0.001);
    }

    /// An activation completed on another engine names only its run and
    /// activation; whichever queue and worker hold its permit return it, and
    /// only that activation's.
    #[test]
    fn an_activation_completed_elsewhere_returns_its_permit_from_any_queue() {
        let registry = CapacityRegistry::new();
        let permits = registry.get_or_register(Some(Uuid::new_v4()), "queue", "ns", "worker-1", 2);
        permits
            .try_acquire_guard()
            .expect("a permit")
            .keep_activation("run", 2);
        assert_eq!(permits.available(), 1);

        assert!(
            !registry.release_activation_anywhere("run", 1),
            "not that activation"
        );
        assert!(!registry.release_activation_anywhere("other-run", 2));
        assert!(registry.release_activation_anywhere("run", 2));
        assert_eq!(permits.available(), 2);
        assert!(
            !registry.release_activation_anywhere("run", 2),
            "returned once"
        );
    }

    /// Namespace names are unique only within an organization, so two
    /// organizations can poll the same queue and namespace names as the same
    /// worker identity. Each gets its own permits: one using all of its own
    /// up leaves the other's untouched, and an activation is returned only
    /// to the organization that holds it.
    #[test]
    fn organizations_with_the_same_names_keep_their_own_permits() {
        let registry = CapacityRegistry::new();
        let (a, b) = (Some(Uuid::new_v4()), Some(Uuid::new_v4()));

        let b_permits = registry.get_or_register(b, "queue", "ns", "worker-1", 2);
        for run in ["run-b1", "run-b2"] {
            b_permits
                .try_acquire_guard()
                .expect("b has a permit")
                .keep_activation(run, 1);
        }
        assert!(b_permits.is_saturated());

        let a_permits = registry.get_or_register(a, "queue", "ns", "worker-1", 2);
        assert!(!Arc::ptr_eq(&a_permits, &b_permits));
        assert_eq!(a_permits.available(), 2, "a's permits are its own");
        assert!(registry.get(None, "queue", "ns", "worker-1").is_none());

        assert!(!registry.release_activation(a, "queue", "ns", "run-b1", 1));
        assert!(b_permits.is_saturated(), "a cannot return b's permit");
        assert!(registry.release_activation(b, "queue", "ns", "run-b1", 1));
        assert_eq!(b_permits.available(), 1);

        assert_eq!(registry.worker_count(a, "queue", "ns"), 1);
        assert_eq!(registry.total_used(a, "queue", "ns"), 0);
        assert_eq!(registry.total_used(b, "queue", "ns"), 1);
        assert_eq!(registry.global_stats().queue_count, 2);
    }

    #[test]
    fn test_global_stats() {
        let registry = CapacityRegistry::new();

        registry.register(None, "queue1", "ns", "worker-1", 100);
        registry.register(None, "queue2", "ns", "worker-2", 50);

        let stats = registry.global_stats();
        assert_eq!(stats.queue_count, 2);
        assert_eq!(stats.worker_count, 2);
        assert_eq!(stats.total_capacity, 150);
    }
}
