//! Which databases a workflow id's runs can be on.
//!
//! Every run of a workflow id is written to the database the id routes to
//! ([`workflow_id_anchor`]), so the id's hold, a unique index, sees all of its
//! open runs. Which database that is depends on the list of databases: a
//! database added to the list moves some ids to it, and their earlier runs
//! stay where they were written. A start under a workflow id therefore read
//! every database for the id's runs, and with one database down every such
//! start, child workflows' too, waited for it.
//!
//! Each database has an identity of its own (`database_identity`), and the
//! primary keeps every list of databases engines have run with
//! (`database_layouts`). [`DatabaseLayouts::homes`] names the databases an id
//! routes to under any of those lists: its runs can be on those and nowhere
//! else, so a start reads only those.
//!
//! Runs written before the lists were kept can be anywhere. The first list is
//! recorded as not `complete` when the databases already hold runs, and until
//! [`DatabaseLayouts::check_places`] finds every run of a workflow id on one of
//! its id's databases, [`DatabaseLayouts::homes`] answers `None` and starts
//! read every database, as before.
//!
//! An engine reads the lists again every [`REFRESH_EVERY`]. One that records a
//! new list waits [`NEW_LIST_SETTLES`] before it starts runs, so that every
//! engine already running knows the new list before a run is written under
//! it. The list must not change while engines older than this one run: they
//! do not record theirs.

use std::sync::{Arc, RwLock};
use std::time::Duration;

use orcher_common::error::OrcherError;
use sqlx::PgPool;
use tracing::{info, warn};
use uuid::Uuid;

use super::pool_routing::ShardPoolResolver;
use crate::OrcherResult;

/// How often an engine reads the lists of databases again.
pub const REFRESH_EVERY: Duration = Duration::from_secs(5);

/// How long an engine that recorded a new list waits before it starts runs:
/// longer than every running engine takes to read the lists again.
pub const NEW_LIST_SETTLES: Duration = Duration::from_secs(12);

/// How often, at most, runs' places are checked while they are not known.
pub const CHECK_EVERY: Duration = Duration::from_secs(6 * 60 * 60);

/// Runs read at a time while checking their places.
const CHECK_BATCH: i64 = 5_000;

/// Held while a list is recorded, so two engines starting at once agree.
const RECORD_LOCK: i64 = 0x6f72_6368_6c61_796f; // "orchlayo"

/// The routing id every run of `workflow_id` lands beside: the run is written
/// to the database this id routes to.
pub fn workflow_id_anchor(
    organization_id: Option<Uuid>,
    namespace: &str,
    workflow_id: &str,
) -> Uuid {
    Uuid::new_v5(
        &Uuid::NAMESPACE_OID,
        format!(
            "orcher:workflow-id:{}:{}:{}",
            organization_id.map(|o| o.to_string()).unwrap_or_default(),
            namespace,
            workflow_id
        )
        .as_bytes(),
    )
}

/// One list of databases engines have run with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layout {
    /// Each database's identity, in the order engines were given them.
    pub databases: Vec<Uuid>,
    /// The number of virtual shards.
    pub vshards: u32,
}

#[derive(Debug, Clone, Default)]
struct Known {
    layouts: Vec<Layout>,
    /// Whether every run's place is known: every list is complete.
    complete: bool,
}

/// The lists of databases engines have run with, as last read.
#[derive(Debug)]
pub struct DatabaseLayouts {
    /// This engine's list: its databases' identities in
    /// [`ShardPoolResolver::all_pools`] order.
    this: Layout,
    known: RwLock<Known>,
}

/// The databases a run routed beside an anchor can be on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Homes {
    /// Not known: read every database.
    Every,
    /// These, by position among this engine's databases.
    These(Vec<usize>),
    /// One this engine does not have, in a list recorded after its own: a
    /// database was added and this engine has not been restarted with it.
    /// A start cannot tell whether the id is free.
    Behind,
}

/// What [`DatabaseLayouts::record`] found.
#[derive(Debug)]
pub struct Recorded {
    /// The lists, as read after recording.
    pub layouts: DatabaseLayouts,
    /// This engine's list was not recorded before.
    pub new: bool,
}

impl DatabaseLayouts {
    /// Lists known without reading them, for tests: this engine's is the
    /// last.
    pub fn known(layouts: Vec<Layout>, complete: bool) -> Self {
        Self {
            this: layouts.last().cloned().expect("this engine's list"),
            known: RwLock::new(Known { layouts, complete }),
        }
    }

    /// A database's identity.
    pub async fn identity(pool: &PgPool) -> OrcherResult<Uuid> {
        sqlx::query_scalar("SELECT id FROM database_identity")
            .fetch_one(pool)
            .await
            .map_err(|e| {
                OrcherError::internal(format!("Failed to read the database's identity: {e}"))
            })
    }

    /// Record the list of databases `resolver` routes over on `primary`, and
    /// read every list recorded. `None` when the lists cannot be used: the
    /// router cannot place a run among another list, or two databases have one
    /// identity (one was made as a copy of the other), so starts read every
    /// database.
    pub async fn record(
        primary: &PgPool,
        resolver: &dyn ShardPoolResolver,
    ) -> OrcherResult<Option<Recorded>> {
        let Some(vshards) = resolver.vshards() else {
            return Ok(None);
        };
        let pools = resolver.all_pools();
        let mut current: Vec<Uuid> = Vec::with_capacity(pools.len());
        for pool in &pools {
            current.push(Self::identity(pool).await?);
        }
        let mut distinct = current.clone();
        distinct.sort_unstable();
        distinct.dedup();
        if distinct.len() != current.len() {
            warn!(
                "two databases have the same identity, so one was made as a copy of the other; \
                 starts under a workflow id read every database. Give the copy an identity of \
                 its own: UPDATE database_identity SET id = gen_random_uuid()"
            );
            return Ok(None);
        }
        let this = Layout {
            databases: current.clone(),
            vshards,
        };

        let failed = |e: sqlx::Error| {
            OrcherError::internal(format!("Failed to record the list of databases: {e}"))
        };
        let mut tx = primary.begin().await.map_err(failed)?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(RECORD_LOCK)
            .execute(&mut *tx)
            .await
            .map_err(failed)?;
        let mut known = read(&mut *tx).await.map_err(failed)?;
        let new = !known.layouts.contains(&this);
        if new {
            // The first list over runs already written does not know where
            // they are; one after it does: every engine running since
            // recorded its list.
            let complete = if known.layouts.is_empty() {
                this.databases.len() == 1 || nothing_written(&pools).await?
            } else {
                true
            };
            sqlx::query(
                "INSERT INTO database_layouts (databases, vshards, complete) VALUES ($1, $2, $3) \
                 ON CONFLICT DO NOTHING",
            )
            .bind(&this.databases)
            .bind(this.vshards as i32)
            .bind(complete)
            .execute(&mut *tx)
            .await
            .map_err(failed)?;
            known.complete = known.complete && complete;
            known.layouts.push(this);
            info!(
                databases = known.layouts.last().map_or(0, |l| l.databases.len()),
                "recorded a new list of databases"
            );
        }
        tx.commit().await.map_err(failed)?;
        Ok(Some(Recorded {
            layouts: Self {
                this: Layout {
                    databases: current,
                    vshards,
                },
                known: RwLock::new(known),
            },
            new,
        }))
    }

    /// Read the lists again.
    pub async fn refresh(&self, primary: &PgPool) -> OrcherResult<()> {
        let mut connection = primary.acquire().await.map_err(|e| {
            OrcherError::internal(format!("Failed to read the lists of databases: {e}"))
        })?;
        let known = read(&mut *connection).await.map_err(|e| {
            OrcherError::internal(format!("Failed to read the lists of databases: {e}"))
        })?;
        *self.known.write().unwrap_or_else(|e| e.into_inner()) = known;
        Ok(())
    }

    /// Whether every run's place is known.
    pub fn complete(&self) -> bool {
        self.known
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .complete
    }

    /// The databases a run routed beside `anchor` can be on: the one
    /// `anchor` routes to under each list engines have run with.
    pub fn homes(&self, resolver: &dyn ShardPoolResolver, anchor: Uuid) -> Homes {
        let known = self.known.read().unwrap_or_else(|e| e.into_inner());
        if !known.complete {
            return Homes::Every;
        }
        self.homes_in(&known, resolver, anchor)
    }

    fn homes_in(&self, known: &Known, resolver: &dyn ShardPoolResolver, anchor: Uuid) -> Homes {
        let Some(this) = known.layouts.iter().position(|l| *l == self.this) else {
            return Homes::Every;
        };
        let mut homes: Vec<usize> = Vec::new();
        for (at, layout) in known.layouts.iter().enumerate() {
            let Some(database) = resolver
                .position_among(anchor, layout.databases.len(), layout.vshards)
                .and_then(|position| layout.databases.get(position))
            else {
                return Homes::Every;
            };
            match self.this.databases.iter().position(|d| d == database) {
                Some(here) => {
                    if !homes.contains(&here) {
                        homes.push(here);
                    }
                }
                // Added since this engine's list was recorded.
                None if at > this => return Homes::Behind,
                // Taken out of the list before: no read reaches it.
                None => {}
            }
        }
        if homes.is_empty() {
            Homes::Every
        } else {
            Homes::These(homes)
        }
    }

    /// While runs' places are not known, check them: one engine at a time,
    /// at most every [`CHECK_EVERY`]. Each run of a workflow id is read from
    /// every database, and when every one is on a database its id routes to,
    /// the lists are marked complete. `Some(misplaced)` when this engine
    /// checked; `None` when there was nothing to check or another engine
    /// checked lately.
    pub async fn check_places(
        &self,
        primary: &PgPool,
        resolver: &dyn ShardPoolResolver,
    ) -> OrcherResult<Option<u64>> {
        let known = self.known.read().unwrap_or_else(|e| e.into_inner()).clone();
        if known.complete {
            return Ok(None);
        }
        let failed =
            |e: sqlx::Error| OrcherError::internal(format!("Failed to check runs' places: {e}"));
        let claimed = sqlx::query(
            "INSERT INTO database_layout_checks (checked_at) VALUES (NOW()) \
             ON CONFLICT (only_row) DO UPDATE SET checked_at = NOW() \
             WHERE database_layout_checks.checked_at < NOW() - make_interval(secs => $1)",
        )
        .bind(CHECK_EVERY.as_secs_f64())
        .execute(primary)
        .await
        .map_err(failed)?
        .rows_affected()
            == 1;
        if !claimed {
            return Ok(None);
        }
        match self.misplaced(&known, resolver).await {
            Ok(0) => {
                sqlx::query("UPDATE database_layouts SET complete = TRUE WHERE NOT complete")
                    .execute(primary)
                    .await
                    .map_err(failed)?;
                self.refresh(primary).await?;
                info!("every run is on its workflow id's database: starts read only those");
                Ok(Some(0))
            }
            Ok(misplaced) => {
                warn!(
                    misplaced,
                    "runs of a workflow id are on a database other than their id's, written \
                     before the lists of databases were kept: starts read every database until \
                     they are deleted with their retention, checked again in 6 hours"
                );
                Ok(Some(misplaced))
            }
            Err(e) => {
                // Check again on the next pass, rather than in six hours.
                let _ = sqlx::query("DELETE FROM database_layout_checks")
                    .execute(primary)
                    .await;
                Err(e)
            }
        }
    }

    /// The runs a start reads that are not on a database their workflow id
    /// routes to.
    async fn misplaced(
        &self,
        known: &Known,
        resolver: &dyn ShardPoolResolver,
    ) -> OrcherResult<u64> {
        let failed =
            |e: sqlx::Error| OrcherError::internal(format!("Failed to check runs' places: {e}"));
        let mut misplaced = 0u64;
        for (here, pool) in resolver.all_pools().into_iter().enumerate() {
            let mut after = Uuid::nil();
            loop {
                let rows: Vec<(Uuid, Option<Uuid>, String, String)> = sqlx::query_as(
                    "SELECT id, organization_id, namespace, workflow_id FROM workflow_executions \
                     WHERE id > $1 AND workflow_id IS NOT NULL \
                       AND (holds_workflow_id OR parent_execution_id IS NULL) \
                     ORDER BY id LIMIT $2",
                )
                .bind(after)
                .bind(CHECK_BATCH)
                .fetch_all(pool)
                .await
                .map_err(failed)?;
                let Some(last) = rows.last() else { break };
                after = last.0;
                for (_, organization_id, namespace, workflow_id) in &rows {
                    let anchor = workflow_id_anchor(*organization_id, namespace, workflow_id);
                    match self.homes_in(known, resolver, anchor) {
                        Homes::These(homes) if homes.contains(&here) => {}
                        _ => misplaced += 1,
                    }
                }
                if (rows.len() as i64) < CHECK_BATCH {
                    break;
                }
                // Leave the database to its work between batches.
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        Ok(misplaced)
    }

    /// Read the lists again every [`REFRESH_EVERY`], and check runs' places
    /// while they are not known, until the process ends.
    pub fn keep(self: Arc<Self>, primary: PgPool, resolver: Arc<dyn ShardPoolResolver>) {
        tokio::spawn(async move {
            let mut every = tokio::time::interval(REFRESH_EVERY);
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            every.tick().await;
            loop {
                every.tick().await;
                if let Err(e) = self.refresh(&primary).await {
                    warn!(error = %e, "could not read the lists of databases; keeping the last read");
                }
                if !self.complete() {
                    if let Err(e) = self.check_places(&primary, resolver.as_ref()).await {
                        warn!(error = %e, "could not check runs' places; trying again");
                    }
                }
            }
        });
    }
}

/// Every list recorded.
async fn read(connection: &mut sqlx::PgConnection) -> Result<Known, sqlx::Error> {
    let rows: Vec<(Vec<Uuid>, i32, bool)> = sqlx::query_as(
        "SELECT databases, vshards, complete FROM database_layouts ORDER BY recorded_at",
    )
    .fetch_all(connection)
    .await?;
    let complete = rows.iter().all(|(_, _, complete)| *complete);
    Ok(Known {
        layouts: rows
            .into_iter()
            .map(|(databases, vshards, _)| Layout {
                databases,
                vshards: vshards as u32,
            })
            .collect(),
        complete,
    })
}

/// Whether no database holds a run yet.
async fn nothing_written(pools: &[&PgPool]) -> OrcherResult<bool> {
    for pool in pools {
        let any: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM workflow_executions)")
            .fetch_one(*pool)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to look for runs: {e}")))?;
        if any {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A router over `n` databases that places a run by its id's first byte.
    #[derive(Debug)]
    struct ByFirstByte(Vec<PgPool>);

    impl ShardPoolResolver for ByFirstByte {
        fn pool_for_workflow(&self, _: Option<Uuid>, id: Uuid) -> &PgPool {
            &self.0[self.position_among(id, self.0.len(), 256).unwrap()]
        }
        fn all_pools(&self) -> Vec<&PgPool> {
            self.0.iter().collect()
        }
        fn shard_of(&self, id: Uuid) -> i32 {
            id.as_bytes()[0] as i32
        }
        fn pools_for_shard(&self, shard: i32) -> Vec<&PgPool> {
            vec![&self.0[shard as usize * self.0.len() / 256]]
        }
        fn position_among(&self, id: Uuid, databases: usize, vshards: u32) -> Option<usize> {
            Some(id.as_bytes()[0] as usize * databases / vshards as usize)
        }
        fn vshards(&self) -> Option<u32> {
            Some(256)
        }
    }

    fn lazy(n: usize) -> ByFirstByte {
        ByFirstByte(
            (0..n)
                .map(|_| PgPool::connect_lazy("postgres://localhost/none").unwrap())
                .collect(),
        )
    }

    fn id(first: u8) -> Uuid {
        let mut bytes = [0u8; 16];
        bytes[0] = first;
        Uuid::from_bytes(bytes)
    }

    #[tokio::test]
    async fn an_id_is_read_where_it_routed_under_every_list() {
        let (a, b, c) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        let two = Layout {
            databases: vec![a, b],
            vshards: 256,
        };
        let three = Layout {
            databases: vec![a, b, c],
            vshards: 256,
        };
        let router = lazy(3);
        let layouts = DatabaseLayouts::known(vec![two.clone(), three.clone()], true);
        // 100 of 256: database 0 of two, database 1 of three.
        assert_eq!(layouts.homes(&router, id(100)), Homes::These(vec![0, 1]));
        // 200: database 1 of two, database 2 of three.
        assert_eq!(layouts.homes(&router, id(200)), Homes::These(vec![1, 2]));
        // 10: database 0 under both.
        assert_eq!(layouts.homes(&router, id(10)), Homes::These(vec![0]));

        // An engine still on the list of two, once the list of three is
        // recorded, cannot read the database added for 200.
        let behind = DatabaseLayouts {
            this: two.clone(),
            known: RwLock::new(Known {
                layouts: vec![two, three],
                complete: true,
            }),
        };
        assert_eq!(behind.homes(&lazy(2), id(200)), Homes::Behind);
        assert_eq!(behind.homes(&lazy(2), id(100)), Homes::These(vec![0, 1]));
    }

    #[tokio::test]
    async fn nothing_is_left_out_while_places_are_not_known() {
        let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
        let layouts = DatabaseLayouts::known(
            vec![Layout {
                databases: vec![a, b],
                vshards: 256,
            }],
            false,
        );
        assert_eq!(
            layouts.homes(&lazy(2), id(1)),
            Homes::Every,
            "read every database"
        );
    }

    #[tokio::test]
    async fn a_router_that_cannot_place_reads_every_database() {
        #[derive(Debug)]
        struct Opaque(PgPool);
        impl ShardPoolResolver for Opaque {
            fn pool_for_workflow(&self, _: Option<Uuid>, _: Uuid) -> &PgPool {
                &self.0
            }
            fn all_pools(&self) -> Vec<&PgPool> {
                vec![&self.0]
            }
            fn shard_of(&self, _: Uuid) -> i32 {
                0
            }
            fn pools_for_shard(&self, _: i32) -> Vec<&PgPool> {
                vec![&self.0]
            }
        }
        let a = Uuid::new_v4();
        let layouts = DatabaseLayouts::known(
            vec![Layout {
                databases: vec![a],
                vshards: 256,
            }],
            true,
        );
        let opaque = Opaque(PgPool::connect_lazy("postgres://localhost/none").unwrap());
        assert_eq!(layouts.homes(&opaque, id(1)), Homes::Every);
    }

    #[tokio::test]
    async fn a_database_taken_out_of_the_list_is_not_named() {
        let (a, b, gone) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        let layouts = DatabaseLayouts::known(
            vec![
                Layout {
                    databases: vec![a, gone],
                    vshards: 256,
                },
                Layout {
                    databases: vec![a, b],
                    vshards: 256,
                },
            ],
            true,
        );
        assert_eq!(layouts.homes(&lazy(2), id(200)), Homes::These(vec![1]));
    }

    #[test]
    fn the_anchor_is_the_one_runs_have_always_been_placed_by() {
        // The same derivation as before it moved here: changing it would move
        // every workflow id to another database.
        assert_eq!(
            workflow_id_anchor(None, "default", "order-1"),
            Uuid::new_v5(&Uuid::NAMESPACE_OID, b"orcher:workflow-id::default:order-1")
        );
    }
}
