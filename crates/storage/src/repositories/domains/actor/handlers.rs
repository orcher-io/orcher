//! The actor handlers each worker registered, kept where every engine can see
//! them (V093).
//!
//! A worker's register, heartbeat and poll may each reach a different engine,
//! and an invoke for its operations yet another, so with clustering on each of
//! them reads and writes these rows rather than one engine's memory.
//!
//! A worker is named by its service id within its organization; the nil UUID
//! stands for a worker that names no organization. It registers in one
//! namespace (V118), and serves only that namespace: registering the same
//! service id in another namespace moves it there.

use orcher_common::{error::OrcherError, OrcherResult};
use sqlx::PgPool;
use uuid::Uuid;

/// An operation a worker handles, as it declared it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandlerRow {
    /// Actor type name.
    pub actor_name: String,
    /// Operation name.
    pub operation: String,
    /// The mode it was declared with, as the proto enum's value.
    pub mode: i32,
}

/// One worker's declaration of an operation, and whether that worker is
/// currently healthy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Declaration {
    /// The mode it was declared with, as the proto enum's value.
    pub mode: i32,
    /// The worker heartbeated within the heartbeat timeout and reported
    /// itself healthy.
    pub healthy: bool,
}

/// What other live services declare for some actor names: see
/// [`ActorHandlerRepository::served_by_others`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ServedByOthers {
    /// Each mode an operation is given that differs from the one the
    /// registration checked gives it: a conflict.
    pub modes: Vec<ModeServed>,
    /// Each set of operations services serve an actor with.
    pub groups: Vec<OperationsServed>,
}

/// A mode other live services give an operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModeServed {
    /// Actor type name.
    pub actor_name: String,
    /// Operation name.
    pub operation: String,
    /// The mode, as the proto enum's value.
    pub mode: i32,
    /// The first of the services that give it, by id.
    pub service_id: String,
    /// Whether those services name no organization: the operator's.
    pub operator: bool,
}

/// Services that serve an actor with the same set of operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperationsServed {
    /// Actor type name.
    pub actor_name: String,
    /// The operations, sorted.
    pub operations: Vec<String>,
    /// The first of the services, by id.
    pub service_id: String,
    /// How many services.
    pub services: i64,
    /// Whether those services name no organization: the operator's.
    pub operator: bool,
}

/// Reads and writes actor handler registrations.
#[derive(Debug, Clone)]
pub struct ActorHandlerRepository {
    pool: PgPool,
}

impl ActorHandlerRepository {
    /// A repository on `pool`, which must be the primary database: every
    /// engine reads and writes the same rows.
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Record that the worker `service_id` of `organization_id` handles
    /// `handlers` in `namespace`, replacing whatever it registered before, in
    /// any namespace, and count it as heard from now.
    ///
    /// An operation listed twice keeps the first mode it was listed with.
    pub async fn register(
        &self,
        organization_id: Uuid,
        namespace: &str,
        service_id: &str,
        registration_id: &str,
        status: i32,
        handlers: &[HandlerRow],
    ) -> OrcherResult<()> {
        let failed = |e: sqlx::Error| {
            OrcherError::internal(format!("Failed to register actor handlers: {e}"))
        };
        let mut handlers: Vec<&HandlerRow> = handlers.iter().collect();
        // Keep the first of each operation, then insert in key order.
        let mut seen = std::collections::HashSet::new();
        handlers.retain(|h| seen.insert((h.actor_name.as_str(), h.operation.as_str())));
        handlers.sort_by(|a, b| (&a.actor_name, &a.operation).cmp(&(&b.actor_name, &b.operation)));
        let actors: Vec<&str> = handlers.iter().map(|h| h.actor_name.as_str()).collect();
        let operations: Vec<&str> = handlers.iter().map(|h| h.operation.as_str()).collect();
        let modes: Vec<i32> = handlers.iter().map(|h| h.mode).collect();

        let mut tx = self.pool.begin().await.map_err(failed)?;
        sqlx::query(
            r#"
            INSERT INTO actor_services
                (organization_id, service_id, registration_id, status, registered_at, last_heartbeat,
                 namespace)
            VALUES ($1, $2, $3, $4, NOW(), NOW(), $5)
            ON CONFLICT (organization_id, service_id) DO UPDATE
            SET registration_id = EXCLUDED.registration_id,
                namespace = EXCLUDED.namespace,
                status = EXCLUDED.status,
                registered_at = NOW(),
                last_heartbeat = NOW()
            "#,
        )
        .bind(organization_id)
        .bind(service_id)
        .bind(registration_id)
        .bind(status)
        .bind(namespace)
        .execute(&mut *tx)
        .await
        .map_err(failed)?;
        sqlx::query(
            "DELETE FROM actor_service_handlers WHERE organization_id = $1 AND service_id = $2",
        )
        .bind(organization_id)
        .bind(service_id)
        .execute(&mut *tx)
        .await
        .map_err(failed)?;
        sqlx::query(
            r#"
            INSERT INTO actor_service_handlers
                (organization_id, service_id, actor_name, operation, mode, namespace)
            SELECT $1, $2, a, o, m, $6
            FROM unnest($3::text[], $4::text[], $5::int[]) AS h(a, o, m)
            "#,
        )
        .bind(organization_id)
        .bind(service_id)
        .bind(&actors)
        .bind(&operations)
        .bind(&modes)
        .bind(namespace)
        .execute(&mut *tx)
        .await
        .map_err(failed)?;
        tx.commit().await.map_err(failed)?;
        Ok(())
    }

    /// Count the worker as heard from now, with `status`. False when it is
    /// not registered, or was forgotten. A worker whose registration ended
    /// while it finishes what it holds is counted as heard from too, and
    /// answered true, so it does not register again while it stops.
    pub async fn heartbeat(
        &self,
        organization_id: Uuid,
        namespace: &str,
        service_id: &str,
        status: i32,
    ) -> OrcherResult<bool> {
        let updated = sqlx::query(
            r#"
            UPDATE actor_services
            SET last_heartbeat = NOW(), status = $3
            WHERE organization_id = $1 AND service_id = $2 AND namespace = $4
            "#,
        )
        .bind(organization_id)
        .bind(service_id)
        .bind(status)
        .bind(namespace)
        .execute(&self.pool)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to record an actor heartbeat: {e}")))?;
        if updated.rows_affected() > 0 {
            return Ok(true);
        }
        let draining = sqlx::query(
            r#"
            UPDATE actor_draining_registrations
            SET last_heartbeat = NOW()
            WHERE organization_id = $1 AND service_id = $2 AND namespace = $3
            "#,
        )
        .bind(organization_id)
        .bind(service_id)
        .bind(namespace)
        .execute(&self.pool)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to record a draining actor heartbeat: {e}"))
        })?;
        Ok(draining.rows_affected() > 0)
    }

    /// The worker's current registration, if it was heard from within
    /// `gone_after_secs`.
    pub async fn registration_of(
        &self,
        organization_id: Uuid,
        namespace: &str,
        service_id: &str,
        gone_after_secs: f64,
    ) -> OrcherResult<Option<String>> {
        sqlx::query_scalar(
            r#"
            SELECT registration_id
            FROM actor_services
            WHERE organization_id = $1
              AND service_id = $2
              AND namespace = $4
              AND last_heartbeat >= NOW() - make_interval(secs => $3)
            "#,
        )
        .bind(organization_id)
        .bind(service_id)
        .bind(gone_after_secs)
        .bind(namespace)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to read a worker's actor registration: {e}"))
        })
    }

    /// End the worker's registration `registration_id`, with the operations
    /// it handles. False when that is not its current registration: it had
    /// already ended, or the worker registered again since.
    ///
    /// With `draining`, the worker is still there, finishing the operations
    /// it was handed: the ended registration is kept, heartbeated, in
    /// `actor_draining_registrations` (V129), so those operations are not
    /// taken for lost while it does. Without, nothing it holds will be
    /// answered.
    pub async fn deregister(
        &self,
        organization_id: Uuid,
        namespace: &str,
        service_id: &str,
        registration_id: &str,
        draining: bool,
    ) -> OrcherResult<bool> {
        let ended = sqlx::query_as::<_, (i64,)>(
            r#"
            WITH ended AS (
                DELETE FROM actor_services
                WHERE organization_id = $1 AND service_id = $2 AND registration_id = $3
                  AND namespace = $4
                RETURNING organization_id, namespace, service_id, registration_id
            ), kept AS (
                INSERT INTO actor_draining_registrations
                    (organization_id, namespace, service_id, registration_id, last_heartbeat)
                SELECT organization_id, namespace, service_id, registration_id, NOW()
                FROM ended
                WHERE $5
                ON CONFLICT (organization_id, service_id, registration_id) DO UPDATE
                SET last_heartbeat = NOW()
            )
            SELECT COUNT(*) FROM ended
            "#,
        )
        .bind(organization_id)
        .bind(service_id)
        .bind(registration_id)
        .bind(namespace)
        .bind(draining)
        .fetch_one(&self.pool)
        .await
        .map(|(count,): (i64,)| count)
        .map_err(|e| {
            OrcherError::internal(format!("Failed to end a worker's actor registration: {e}"))
        })?;
        Ok(ended > 0)
    }

    /// The operations the worker handles, if it was heard from within
    /// `gone_after_secs`; none otherwise.
    pub async fn handlers_of(
        &self,
        organization_id: Uuid,
        namespace: &str,
        service_id: &str,
        gone_after_secs: f64,
    ) -> OrcherResult<Vec<HandlerRow>> {
        let rows: Vec<(String, String, i32)> = sqlx::query_as(
            r#"
            SELECT h.actor_name, h.operation, h.mode
            FROM actor_service_handlers h
            JOIN actor_services s USING (organization_id, namespace, service_id)
            WHERE s.organization_id = $1
              AND s.service_id = $2
              AND s.namespace = $4
              AND s.last_heartbeat >= NOW() - make_interval(secs => $3)
            "#,
        )
        .bind(organization_id)
        .bind(service_id)
        .bind(gone_after_secs)
        .bind(namespace)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to read a worker's actor handlers: {e}"))
        })?;
        Ok(rows
            .into_iter()
            .map(|(actor_name, operation, mode)| HandlerRow {
                actor_name,
                operation,
                mode,
            })
            .collect())
    }

    /// What live services other than `service_id`, of one of `organizations`,
    /// declare in `namespace` for the actors of `handlers`, the registration
    /// checked, as `(actor_name, operation, mode)`: the first operation they
    /// give another mode, if any, and each set of operations services serve
    /// an actor with. Grouped, so however many services there are, the sets
    /// are bounded by `at_most` rows; past it only sets are left out, never
    /// a conflict. A service heard from within `gone_after_secs` is live.
    #[allow(clippy::too_many_arguments)]
    pub async fn served_by_others(
        &self,
        organizations: &[Uuid],
        namespace: &str,
        service_id: &str,
        handlers: &[(String, String, i32)],
        gone_after_secs: f64,
        at_most: i64,
    ) -> OrcherResult<ServedByOthers> {
        let mut actor_names: Vec<String> = handlers.iter().map(|h| h.0.clone()).collect();
        actor_names.sort();
        actor_names.dedup();
        let operations: Vec<String> = handlers.iter().map(|h| h.1.clone()).collect();
        let my_modes: Vec<i32> = handlers.iter().map(|h| h.2).collect();
        let modes: Vec<(String, String, i32, String, bool)> = sqlx::query_as(
            r#"
            SELECT h.actor_name, h.operation, h.mode, s.service_id,
                   s.organization_id = '00000000-0000-0000-0000-000000000000'::uuid
            FROM UNNEST($4::text[], $6::text[], $7::int4[]) AS mine(actor_name, operation, mode)
            JOIN actor_service_handlers h
              ON h.actor_name = mine.actor_name
             AND h.operation = mine.operation
             -- Anything but shared (2) runs as exclusive, unset (0) too.
             AND (h.mode = 2) <> (mine.mode = 2)
            JOIN actor_services s USING (organization_id, namespace, service_id)
            WHERE h.organization_id = ANY($1)
              AND h.namespace = $2
              AND h.service_id <> $3
              AND s.last_heartbeat >= NOW() - make_interval(secs => $5)
            ORDER BY h.actor_name, h.operation, s.service_id
            LIMIT 1
            "#,
        )
        .bind(organizations)
        .bind(namespace)
        .bind(service_id)
        .bind(handlers.iter().map(|h| h.0.clone()).collect::<Vec<_>>())
        .bind(gone_after_secs)
        .bind(&operations)
        .bind(&my_modes)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to read who else handles these actors: {e}"))
        })?;
        let groups: Vec<(String, Vec<String>, String, i64, bool)> = sqlx::query_as(
            r#"
            WITH served AS (
                SELECT h.actor_name, s.service_id,
                       s.organization_id = '00000000-0000-0000-0000-000000000000'::uuid AS operator,
                       array_agg(h.operation ORDER BY h.operation) AS operations
                FROM actor_service_handlers h
                JOIN actor_services s USING (organization_id, namespace, service_id)
                WHERE h.organization_id = ANY($1)
                  AND h.namespace = $2
                  AND h.actor_name = ANY($4)
                  AND h.service_id <> $3
                  AND s.last_heartbeat >= NOW() - make_interval(secs => $5)
                GROUP BY h.actor_name, s.organization_id, s.service_id
            )
            SELECT actor_name, operations, min(service_id), count(*), operator
            FROM served
            GROUP BY actor_name, operations, operator
            ORDER BY actor_name, min(service_id)
            LIMIT $6
            "#,
        )
        .bind(organizations)
        .bind(namespace)
        .bind(service_id)
        .bind(&actor_names)
        .bind(gone_after_secs)
        .bind(at_most)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to read who else serves these actors: {e}"))
        })?;
        Ok(ServedByOthers {
            modes: modes
                .into_iter()
                .map(
                    |(actor_name, operation, mode, service_id, operator)| ModeServed {
                        actor_name,
                        operation,
                        mode,
                        service_id,
                        operator,
                    },
                )
                .collect(),
            groups: groups
                .into_iter()
                .map(
                    |(actor_name, operations, service_id, services, operator)| OperationsServed {
                        actor_name,
                        operations,
                        service_id,
                        services,
                        operator,
                    },
                )
                .collect(),
        })
    }

    /// Every declaration of `actor_name`.`operation` by a worker in
    /// `namespace` of one of `organizations` heard from within `gone_after_secs`, with whether that
    /// worker heartbeated within `healthy_within_secs` reporting
    /// `healthy_status`.
    #[allow(clippy::too_many_arguments)]
    pub async fn declarations(
        &self,
        organizations: &[Uuid],
        namespace: &str,
        actor_name: &str,
        operation: &str,
        healthy_within_secs: f64,
        gone_after_secs: f64,
        healthy_status: i32,
    ) -> OrcherResult<Vec<Declaration>> {
        let rows: Vec<(i32, bool)> = sqlx::query_as(
            r#"
            SELECT h.mode,
                   s.last_heartbeat >= NOW() - make_interval(secs => $4) AND s.status = $6
            FROM actor_service_handlers h
            JOIN actor_services s USING (organization_id, namespace, service_id)
            WHERE h.actor_name = $2
              AND h.operation = $3
              AND h.organization_id = ANY($1)
              AND h.namespace = $7
              AND s.last_heartbeat >= NOW() - make_interval(secs => $5)
            "#,
        )
        .bind(organizations)
        .bind(actor_name)
        .bind(operation)
        .bind(healthy_within_secs)
        .bind(gone_after_secs)
        .bind(healthy_status)
        .bind(namespace)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| {
            OrcherError::internal(format!(
                "Failed to read who handles an actor operation: {e}"
            ))
        })?;
        Ok(rows
            .into_iter()
            .map(|(mode, healthy)| Declaration { mode, healthy })
            .collect())
    }

    /// Forget the workers not heard from for more than `secs`, with their
    /// handlers.
    pub async fn forget_older_than(&self, secs: f64) -> OrcherResult<u64> {
        sqlx::query(
            "DELETE FROM actor_draining_registrations \
             WHERE last_heartbeat < NOW() - make_interval(secs => $1)",
        )
        .bind(secs)
        .execute(&self.pool)
        .await
        .map_err(|e| {
            OrcherError::internal(format!("Failed to forget draining actor workers: {e}"))
        })?;
        let forgotten = sqlx::query(
            "DELETE FROM actor_services WHERE last_heartbeat < NOW() - make_interval(secs => $1)",
        )
        .bind(secs)
        .execute(&self.pool)
        .await
        .map_err(|e| OrcherError::internal(format!("Failed to forget gone actor workers: {e}")))?;
        Ok(forgotten.rows_affected())
    }
}
