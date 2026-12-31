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
//! # A run keeps its database
//!
//! A run's database was worked out from its id and the number of databases,
//! so adding a database moved runs already written, and while engines were
//! restarted one at a time, engines with the old list and the new one sent a
//! run's rows to different databases. Each list now has a number, its
//! *epoch*, and the id of a new run carries the epoch of the list in use when
//! it was made ([`stamp`]): every engine finds the run's database from its id
//! alone, under that list, whatever lists come after. An id that carries no
//! epoch, such as every run written before, belongs to the first list.
//!
//! New runs use a list only once every running engine has it. Each engine
//! says which list it runs with every [`REFRESH_EVERY`], and the list in use
//! moves on to the newest when no engine seen in the last [`ENGINE_GONE`]
//! runs an older one. An engine started with a list older than the one in
//! use refuses to start. The list must not change while engines older than
//! this one run: they do not say which list they have.

use std::sync::atomic::{AtomicUsize, Ordering};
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

/// How long after an engine last said which list it runs with it is taken
/// to have stopped.
pub const ENGINE_GONE: Duration = Duration::from_secs(30);

/// The highest epoch a run id can carry.
pub const MAX_EPOCH: u32 = 0x0fff;

/// How long after the list in use changed engines may still disagree on it:
/// each reads it again within [`REFRESH_EVERY`], so twice that, with room.
pub const SWITCH_SETTLES: Duration = Duration::from_secs(30);

/// `id` carrying `epoch`: the same id, its version made 8 and its 12 bits
/// after the version the epoch. An id made from the time, as new run ids
/// are, keeps its time first, so it stays in order in an index.
pub fn stamp(id: Uuid, epoch: u32) -> Uuid {
    let mut bytes = *id.as_bytes();
    let epoch = epoch.min(MAX_EPOCH);
    bytes[6] = 0x80 | ((epoch >> 8) as u8 & 0x0f);
    bytes[7] = epoch as u8;
    // The RFC 4122 variant, as a version-7 id already has.
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

/// The epoch `id` carries: the one [`stamp`] put in it, or 0, the first
/// list, for an id that carries none.
pub fn epoch_of(id: Uuid) -> u32 {
    let bytes = id.as_bytes();
    if id.get_version_num() == 8 {
        (u32::from(bytes[6] & 0x0f) << 8) | u32::from(bytes[7])
    } else {
        0
    }
}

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
    /// By epoch.
    layouts: Vec<Layout>,
    /// Whether every run's place is known: every list is complete.
    complete: bool,
    /// The epoch new runs are made under.
    active: u32,
    /// When it became the one in use, by this engine's clock.
    active_since: Option<std::time::Instant>,
}

/// The lists of databases engines have run with, as last read.
#[derive(Debug)]
pub struct DatabaseLayouts {
    /// This engine's list: its databases' identities in
    /// [`ShardPoolResolver::all_pools`] order.
    this: Layout,
    /// This engine's list's epoch.
    this_epoch: u32,
    /// The name this engine says which list it runs with under.
    engine: String,
    /// Set as the engine stops: it no longer says which list it runs with.
    left: std::sync::atomic::AtomicBool,
    known: RwLock<Known>,
    /// Where the number of databases in the list in use is kept for others,
    /// as each read of the lists finds it ([`Self::follow_databases_in_use`]).
    databases_in_use: std::sync::OnceLock<Arc<AtomicUsize>>,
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
        let active = layouts.len().saturating_sub(1) as u32;
        Self {
            this: layouts.last().cloned().expect("this engine's list"),
            this_epoch: active,
            engine: Uuid::new_v4().to_string(),
            left: Default::default(),
            databases_in_use: Default::default(),
            known: RwLock::new(Known {
                layouts,
                complete,
                active,
                active_since: None,
            }),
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
        // A database that did not answer when the engine started cannot say
        // its identity: it is taken from the list recorded for these
        // databases before, below, and checked once it answers.
        let mut read_ids: Vec<Option<Uuid>> = Vec::with_capacity(pools.len());
        for pool in &pools {
            if super::database_health::answers(pool) {
                read_ids.push(Some(Self::identity(pool).await?));
            } else {
                read_ids.push(None);
            }
        }
        let mut distinct: Vec<Uuid> = read_ids.iter().flatten().copied().collect();
        let answered = distinct.len();
        distinct.sort_unstable();
        distinct.dedup();
        if distinct.len() != answered {
            warn!(
                "two databases have the same identity, so one was made as a copy of the other; \
                 starts under a workflow id read every database. Give the copy an identity of \
                 its own: UPDATE database_identity SET id = gen_random_uuid()"
            );
            return Ok(None);
        }
        let failed = |e: sqlx::Error| {
            OrcherError::internal(format!("Failed to record the list of databases: {e}"))
        };
        let mut tx = primary.begin().await.map_err(failed)?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(RECORD_LOCK)
            .execute(&mut *tx)
            .await
            .map_err(failed)?;
        let mut known = read(&mut tx).await.map_err(failed)?;
        let this = Layout {
            databases: identities_of(&read_ids, vshards, &known.layouts)?,
            vshards,
        };
        let new = !known.layouts.contains(&this);
        if new {
            if let Some(newest) = known.layouts.last() {
                if let Some(wrong) = not_grown_from(newest, &this) {
                    return Err(OrcherError::internal(format!(
                        "refusing to start: {wrong}. ORCHER_SHARD_DATABASE_URLS may only add \
                         databases after the ones engines last ran with, in the same order; \
                         runs are on those databases and would not be found"
                    )));
                }
            }
            // The first list over runs already written does not know where
            // they are; one after it does: every engine running since
            // recorded its list.
            let complete = if known.layouts.is_empty() {
                if this.databases.len() > 1 && !nothing_written(&pools).await? {
                    // Runs written before lists were recorded were placed by
                    // the list engines ran with then. If it was another,
                    // this list would look for them elsewhere.
                    if let Some(at) = misplaced_sample(&pools, resolver, vshards).await? {
                        return Err(OrcherError::internal(format!(
                            "runs on database {at} of ORCHER_SHARD_DATABASE_URLS were written \
                             under another list of databases than this one. Start this version \
                             with the list they were written under first, and change the list \
                             after: runs keep their database from then on"
                        )));
                    }
                }
                this.databases.len() == 1 || nothing_written(&pools).await?
            } else {
                true
            };
            let first = known.layouts.is_empty();
            sqlx::query(
                "INSERT INTO database_layouts (databases, vshards, complete, epoch) \
                 VALUES ($1, $2, $3, $4)",
            )
            .bind(&this.databases)
            .bind(this.vshards as i32)
            .bind(complete)
            .bind(known.layouts.len() as i32)
            .execute(&mut *tx)
            .await
            .map_err(failed)?;
            if first {
                sqlx::query(
                    "INSERT INTO database_layout_active (epoch) VALUES (0) \
                     ON CONFLICT (only_row) DO NOTHING",
                )
                .execute(&mut *tx)
                .await
                .map_err(failed)?;
            }
            known.complete = known.complete && complete;
            known.layouts.push(this.clone());
            info!(
                databases = known.layouts.last().map_or(0, |l| l.databases.len()),
                "recorded a new list of databases"
            );
        }
        let this_epoch = known
            .layouts
            .iter()
            .position(|l| *l == this)
            .unwrap_or_default() as u32;
        if this_epoch < known.active {
            return Err(OrcherError::internal(format!(
                "this engine's list of databases ({} databases) is older than the one new runs \
                 are made under ({} databases): start it with the current list in \
                 ORCHER_SHARD_DATABASE_URLS",
                this.databases.len(),
                known
                    .layouts
                    .get(known.active as usize)
                    .map_or(0, |l| l.databases.len())
            )));
        }
        let engine = Uuid::new_v4().to_string();
        say_list(&mut tx, &engine, this_epoch)
            .await
            .map_err(failed)?;
        tx.commit().await.map_err(failed)?;
        Ok(Some(Recorded {
            layouts: Self {
                this,
                this_epoch,
                engine,
                left: Default::default(),
                databases_in_use: Default::default(),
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
        let known = read(&mut connection).await.map_err(|e| {
            OrcherError::internal(format!("Failed to read the lists of databases: {e}"))
        })?;
        let mut held = self.known.write().unwrap_or_else(|e| e.into_inner());
        if known.active != held.active {
            info!(
                epoch = known.active,
                "new runs are now made under list of databases {}", known.active
            );
        }
        // The epoch in use never goes back, even on a read that lags.
        let active = known.active.max(held.active);
        let active_since = if active == held.active && held.active_since.is_some() {
            held.active_since.min(known.active_since)
        } else {
            known.active_since
        };
        *held = Known {
            active,
            active_since,
            ..known
        };
        drop(held);
        self.publish_databases_in_use();
        Ok(())
    }

    /// Say which list this engine runs with, and, when it runs the newest
    /// and no engine seen lately runs an older one, make it the list new runs
    /// are made under.
    pub async fn say_list(&self, primary: &PgPool) -> OrcherResult<()> {
        let failed = |e: sqlx::Error| {
            OrcherError::internal(format!("Failed to say which list of databases: {e}"))
        };
        if self.left.load(std::sync::atomic::Ordering::Acquire) {
            return Ok(());
        }
        let mut connection = primary.acquire().await.map_err(failed)?;
        say_list(&mut connection, &self.engine, self.this_epoch)
            .await
            .map_err(failed)?;
        let newest = {
            let known = self.known.read().unwrap_or_else(|e| e.into_inner());
            (known.layouts.len() as u32).saturating_sub(1)
        };
        if self.this_epoch == newest {
            let moved = sqlx::query(
                "UPDATE database_layout_active SET epoch = $1, since = NOW() \
                 WHERE epoch < $1 AND NOT EXISTS ( \
                     SELECT 1 FROM engine_database_lists \
                     WHERE epoch < $1 AND seen_at > NOW() - make_interval(secs => $2))",
            )
            .bind(newest as i32)
            .bind(ENGINE_GONE.as_secs_f64())
            .execute(&mut *connection)
            .await
            .map_err(failed)?
            .rows_affected();
            if moved == 1 {
                info!(
                    epoch = newest,
                    "every running engine has the new list of databases: new runs use it"
                );
            }
        }
        Ok(())
    }

    /// Stop saying which list this engine runs with, as it stops, so that a
    /// new list need not wait for it to be taken as gone.
    pub async fn leave(&self, primary: &PgPool) {
        self.left.store(true, std::sync::atomic::Ordering::Release);
        let _ = sqlx::query("DELETE FROM engine_database_lists WHERE engine_id = $1")
            .bind(&self.engine)
            .execute(primary)
            .await;
    }

    /// Whether engines may disagree on the list new runs are made under:
    /// this engine has a list newer than the one in use, or that one came in
    /// use in the last [`SWITCH_SETTLES`]. Two starts under one workflow id
    /// can then be written to two databases, which no unique index spans,
    /// so a start that holds its id takes a lock on the primary for it
    /// meanwhile.
    pub fn switching(&self) -> bool {
        let known = self.known.read().unwrap_or_else(|e| e.into_inner());
        self.this_epoch > known.active
            || known
                .active_since
                .is_some_and(|since| since.elapsed() < SWITCH_SETTLES)
    }

    /// How many databases the list new runs are made under has: the number
    /// every engine agrees on, whichever list each was started with. This
    /// engine's own until the lists are read.
    pub fn databases_in_use(&self) -> usize {
        let known = self.known.read().unwrap_or_else(|e| e.into_inner());
        known
            .layouts
            .get(known.active as usize)
            .map_or(self.this.databases.len(), |layout| layout.databases.len())
    }

    /// Keep [`Self::databases_in_use`] in `count` from now on, as each read
    /// of the lists finds it. Shard ownership aligns to it, so that engines
    /// restarted one at a time with a longer list split the shards the same
    /// way as the engines not restarted yet.
    pub fn follow_databases_in_use(&self, count: Arc<AtomicUsize>) {
        let count = self.databases_in_use.get_or_init(|| count);
        count.store(self.databases_in_use(), Ordering::Relaxed);
    }

    fn publish_databases_in_use(&self) {
        if let Some(count) = self.databases_in_use.get() {
            count.store(self.databases_in_use(), Ordering::Relaxed);
        }
    }

    /// The epoch new runs are made under.
    pub fn active_epoch(&self) -> u32 {
        self.known.read().unwrap_or_else(|e| e.into_inner()).active
    }

    /// The lists runs can be made under while this engine runs
    /// ([`Self::each_list_in_use`]).
    pub fn lists_in_use(&self) -> Vec<Layout> {
        let mut lists = Vec::new();
        self.each_list_in_use(|layout| lists.push(layout.clone()));
        lists
    }

    /// Call `f` with each list runs can be made under while this engine
    /// runs, by epoch: up to the one in use, and this engine's own, which may
    /// come in use any moment. A shard's generation is published to the
    /// databases these put the shard on, so one held from before the switch
    /// is already on the database the shard's new runs go to.
    pub fn each_list_in_use(&self, mut f: impl FnMut(&Layout)) {
        let known = self.known.read().unwrap_or_else(|e| e.into_inner());
        let upto = known.active.max(self.this_epoch) as usize;
        for layout in known.layouts.iter().take(upto + 1) {
            f(layout);
        }
    }

    /// The position among this engine's databases of `database`.
    pub fn position_here(&self, database: &Uuid) -> Option<usize> {
        self.this.databases.iter().position(|d| d == database)
    }

    /// The position among this engine's databases of the one a run routed by
    /// `routing_id` is on: the one its id routes to under the list of the
    /// epoch it carries. `None` when this engine does not have that database,
    /// or does not know that list.
    pub fn database_of(&self, resolver: &dyn ShardPoolResolver, routing_id: Uuid) -> Option<usize> {
        self.database_under(resolver, epoch_of(routing_id), routing_id)
    }

    /// As [`Self::database_of`], under the list of `epoch`.
    pub fn database_under(
        &self,
        resolver: &dyn ShardPoolResolver,
        epoch: u32,
        routing_id: Uuid,
    ) -> Option<usize> {
        let known = self.known.read().unwrap_or_else(|e| e.into_inner());
        let layout = known.layouts.get(epoch as usize)?;
        let position =
            resolver.position_among(routing_id, layout.databases.len(), layout.vshards)?;
        self.position_here(layout.databases.get(position)?)
    }

    /// `candidate` as the id of a new run: carrying the epoch in use, unless
    /// it already carries one runs can have been made under.
    pub fn mint(&self, candidate: Uuid) -> Uuid {
        let active = self.active_epoch();
        if candidate.get_version_num() == 8 && epoch_of(candidate) <= active {
            candidate
        } else {
            stamp(candidate, active)
        }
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
        // No run is made under a list before it is in use, but this
        // engine's own may come in use any moment.
        let upto = known.active.max(self.this_epoch) as usize;
        for (at, layout) in known.layouts.iter().enumerate().take(upto + 1) {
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
                if let Err(e) = self.say_list(&primary).await {
                    warn!(error = %e, "could not say which list of databases this engine runs");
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
    let rows: Vec<(Vec<Uuid>, i32, bool)> =
        sqlx::query_as("SELECT databases, vshards, complete FROM database_layouts ORDER BY epoch")
            .fetch_all(&mut *connection)
            .await?;
    let active: Option<(i32, f64)> = sqlx::query_as(
        "SELECT epoch, EXTRACT(EPOCH FROM NOW() - since)::float8 FROM database_layout_active",
    )
    .fetch_optional(&mut *connection)
    .await?;
    let complete = rows.iter().all(|(_, _, complete)| *complete);
    Ok(Known {
        active: active.map_or(0, |(epoch, _)| epoch.max(0) as u32),
        // The database's clock says how long ago; this engine's clock keeps
        // counting from there, so the two need not agree.
        active_since: active.and_then(|(_, ago)| {
            std::time::Instant::now().checked_sub(Duration::from_secs_f64(ago.clamp(0.0, 1e9)))
        }),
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

/// The identities of the databases in `read`, each read from its database,
/// or `None` for one that does not answer. Those are taken from the newest of
/// `recorded` whose databases are the ones read, in the same places, over
/// `vshards` shards. With none, the list cannot be known, and the engine does
/// not start until each database it has not seen before answers.
fn identities_of(
    read: &[Option<Uuid>],
    vshards: u32,
    recorded: &[Layout],
) -> OrcherResult<Vec<Uuid>> {
    if read.iter().all(Option::is_some) {
        return Ok(read.iter().flatten().copied().collect());
    }
    recorded
        .iter()
        .rev()
        .find(|layout| {
            layout.vshards == vshards
                && layout.databases.len() == read.len()
                && layout
                    .databases
                    .iter()
                    .zip(read)
                    .all(|(known, read)| read.is_none_or(|read| read == *known))
        })
        .map(|layout| layout.databases.clone())
        .ok_or_else(|| {
            let down: Vec<String> = read
                .iter()
                .enumerate()
                .filter(|(_, id)| id.is_none())
                .map(|(at, _)| match at {
                    0 => "the primary database".to_string(),
                    at => format!("shard database {at}"),
                })
                .collect();
            OrcherError::internal(format!(
                "refusing to start: {} does not answer, and engines have not run with this list \
                 of databases before, so which database it is cannot be known. Start once it \
                 answers",
                down.join(", ")
            ))
        })
}

impl DatabaseLayouts {
    /// The identity this engine's list gives the database at `position`.
    pub fn identity_at(&self, position: usize) -> Option<Uuid> {
        self.this.databases.get(position).copied()
    }
}

/// Why `this` is not `newest` with databases added after it, if it is not.
/// Databases are named as engines name them: the primary is "the primary
/// database", the next "shard database 1", and so on.
fn not_grown_from(newest: &Layout, this: &Layout) -> Option<String> {
    let name = |at: usize| match at {
        0 => "the primary database".to_string(),
        at => format!("shard database {at}"),
    };
    if this.vshards != newest.vshards {
        return Some(format!(
            "the number of virtual shards changed from {} to {}",
            newest.vshards, this.vshards
        ));
    }
    let missing: Vec<String> = newest
        .databases
        .iter()
        .enumerate()
        .filter(|(_, d)| !this.databases.contains(d))
        .map(|(at, d)| format!("{} (identity {d})", name(at)))
        .collect();
    if !missing.is_empty() {
        return Some(format!(
            "the list of databases leaves out {} of the {} engines last ran with: {}",
            missing.len(),
            newest.databases.len(),
            missing.join(", ")
        ));
    }
    if this.databases.len() < newest.databases.len()
        || this.databases[..newest.databases.len()] != newest.databases[..]
    {
        let moved = newest
            .databases
            .iter()
            .enumerate()
            .find(|(at, d)| this.databases.get(*at) != Some(*d))
            .map(|(at, _)| at)
            .unwrap_or_default();
        return Some(format!(
            "the databases are in another order than engines last ran with them: {} is not \
             where it was",
            name(moved)
        ));
    }
    None
}

/// Say on `connection` that `engine` runs with the list of `epoch`.
async fn say_list(
    connection: &mut sqlx::PgConnection,
    engine: &str,
    epoch: u32,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO engine_database_lists (engine_id, epoch, seen_at) VALUES ($1, $2, NOW()) \
         ON CONFLICT (engine_id) DO UPDATE SET epoch = EXCLUDED.epoch, seen_at = NOW()",
    )
    .bind(engine)
    .bind(epoch as i32)
    .execute(connection)
    .await?;
    Ok(())
}

/// Of a sample of the runs on each of `pools`, the position of the first
/// database holding one that the current list routes elsewhere.
async fn misplaced_sample(
    pools: &[&PgPool],
    resolver: &dyn ShardPoolResolver,
    vshards: u32,
) -> OrcherResult<Option<usize>> {
    for (at, pool) in pools.iter().enumerate() {
        let ids: Vec<Uuid> = sqlx::query_scalar("SELECT id FROM workflow_executions LIMIT 200")
            .fetch_all(*pool)
            .await
            .map_err(|e| OrcherError::internal(format!("Failed to read runs: {e}")))?;
        let elsewhere = ids.iter().filter(|id| {
            resolver
                .position_among(**id, pools.len(), vshards)
                .is_some_and(|p| p != at)
        });
        if elsewhere.count() > 0 {
            return Ok(Some(at));
        }
    }
    Ok(None)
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

    /// A database that does not answer at start takes its identity from the
    /// newest list recorded over the same databases in the same places, and
    /// only from one: without such a list the engine does not start.
    #[test]
    fn a_database_down_at_start_is_known_by_the_list_recorded_before() {
        let [a, b, c, d] = [(); 4].map(|_| Uuid::new_v4());
        let layout = |databases: Vec<Uuid>| Layout {
            databases,
            vshards: 64,
        };
        let recorded = [
            layout(vec![a, b]),
            layout(vec![a, c]),
            layout(vec![a, b, d]),
        ];
        assert_eq!(
            identities_of(&[Some(a), Some(b)], 64, &recorded).unwrap(),
            vec![a, b],
            "all read: as read, recorded or not"
        );
        assert_eq!(
            identities_of(&[Some(a), None], 64, &recorded).unwrap(),
            vec![a, c],
            "the newest list of two"
        );
        assert_eq!(
            identities_of(&[Some(a), None, Some(d)], 64, &recorded).unwrap(),
            vec![a, b, d]
        );
        for (read, vshards) in [
            (vec![Some(b), None], 64),
            (vec![Some(a), None], 32),
            (vec![Some(a), None, None, None], 64),
        ] {
            let refused = identities_of(&read, vshards, &recorded).unwrap_err();
            assert!(
                refused.to_string().contains("does not answer"),
                "{read:?} over {vshards}: {refused}"
            );
        }
        assert!(
            identities_of(&[Some(a), None], 64, &[]).is_err(),
            "nothing recorded"
        );
    }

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
            this_epoch: 0,
            engine: String::new(),
            left: Default::default(),
            databases_in_use: Default::default(),
            known: RwLock::new(Known {
                layouts: vec![two, three],
                complete: true,
                active: 1,
                active_since: None,
            }),
        };
        assert_eq!(behind.homes(&lazy(2), id(200)), Homes::Behind);
        assert_eq!(behind.homes(&lazy(2), id(100)), Homes::These(vec![0, 1]));
    }

    /// An engine restarted with a longer list aligns shard ownership to the
    /// list in use, which the engines not restarted yet run, until the longer
    /// one comes in use.
    #[test]
    fn ownership_follows_the_list_in_use_not_this_engines() {
        let (a, b) = (Uuid::new_v4(), Uuid::new_v4());
        let one = Layout {
            databases: vec![a],
            vshards: 256,
        };
        let two = Layout {
            databases: vec![a, b],
            vshards: 256,
        };
        let ahead = DatabaseLayouts {
            this: two.clone(),
            this_epoch: 1,
            engine: String::new(),
            left: Default::default(),
            databases_in_use: Default::default(),
            known: RwLock::new(Known {
                layouts: vec![one, two],
                complete: true,
                active: 0,
                active_since: None,
            }),
        };
        let count = Arc::new(AtomicUsize::new(2));
        ahead.follow_databases_in_use(count.clone());
        assert_eq!(count.load(Ordering::Relaxed), 1);

        ahead.known.write().unwrap().active = 1;
        ahead.publish_databases_in_use();
        assert_eq!(count.load(Ordering::Relaxed), 2);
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

    #[test]
    fn an_id_carries_its_epoch_and_keeps_its_time() {
        let id = Uuid::now_v7();
        for epoch in [0, 1, 7, 255, 256, MAX_EPOCH] {
            let stamped = stamp(id, epoch);
            assert_eq!(epoch_of(stamped), epoch);
            assert_eq!(stamped.get_version_num(), 8);
            assert_eq!(stamped.get_variant(), uuid::Variant::RFC4122);
            assert_eq!(stamped.as_bytes()[..6], id.as_bytes()[..6], "time first");
            assert_eq!(stamped.as_bytes()[9..], id.as_bytes()[9..]);
        }
        assert_eq!(epoch_of(id), 0, "an id with no epoch is of the first list");
        assert_eq!(epoch_of(Uuid::new_v4()), 0);
        assert_eq!(epoch_of(Uuid::new_v5(&Uuid::NAMESPACE_OID, b"x")), 0);
    }

    #[tokio::test]
    async fn a_new_id_is_made_under_the_list_in_use() {
        let (a, b, c) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        let lists = vec![
            Layout {
                databases: vec![a, b],
                vshards: 256,
            },
            Layout {
                databases: vec![a, b, c],
                vshards: 256,
            },
        ];
        let layouts = DatabaseLayouts::known(lists, true);
        let router = lazy(3);
        let minted = layouts.mint(id(200));
        assert_eq!(epoch_of(minted), 1);
        assert_eq!(layouts.mint(minted), minted, "minted once");
        // Byte 0 decides the place here, and stamping leaves it.
        assert_eq!(layouts.database_of(&router, minted), Some(2));
        // The same id under the first list stays where it was.
        assert_eq!(layouts.database_of(&router, id(200)), Some(1));
        // An id claiming a list not in use is made again under the one in use.
        assert_eq!(epoch_of(layouts.mint(stamp(id(200), 9))), 1);
    }

    #[test]
    fn a_list_may_only_add_databases_after_the_last() {
        let (a, b, c) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        let list = |databases: Vec<Uuid>| Layout {
            databases,
            vshards: 256,
        };
        let newest = list(vec![a, b]);
        assert_eq!(not_grown_from(&newest, &list(vec![a, b, c])), None);
        let left_out = not_grown_from(&newest, &list(vec![a])).expect("refused");
        assert!(left_out.contains("shard database 1"), "{left_out}");
        let replaced = not_grown_from(&newest, &list(vec![a, c])).expect("refused");
        assert!(replaced.contains("shard database 1"), "{replaced}");
        let reordered = not_grown_from(&newest, &list(vec![b, a])).expect("refused");
        assert!(reordered.contains("order"), "{reordered}");
        let inserted = not_grown_from(&newest, &list(vec![a, c, b])).expect("refused");
        assert!(inserted.contains("order"), "{inserted}");
        let shards = Layout {
            databases: vec![a, b, c],
            vshards: 512,
        };
        assert!(not_grown_from(&newest, &shards).is_some());
    }
}
