//! Which databases answer, so that one that does not is passed over.
//!
//! With shard databases, a claim or a sweep reads several databases in turn.
//! One that stopped answering held every such read up: acquiring a connection
//! to it waits out the pool's acquire timeout, and the read either fails or
//! runs out of time before it reaches the databases after it. With one shard
//! database down, nearly all work stopped, on the databases that answer too.
//!
//! [`watch`] checks each database once a [`CHECK_EVERY`], on a connection of
//! its own, outside the database's pool: a pool busy with work is not taken
//! for a database that is down. A database that fails [`DOWN_AFTER`] checks in
//! a row is down until a check succeeds again. The reads that look for work
//! ([`super::scoped_pools`]) leave a down database out, so its runs wait for
//! it while the others' go on. A read of one run, by its id, still goes to its
//! database and fails there: it is never answered as if the run did not exist.
//!
//! A request that has to reach a down database, such as a completion for one
//! of its runs, fails at once rather than waiting out the pool's acquire
//! timeout: the pool is pointed at a socket that does not exist until the
//! database answers again. Those requests held workers' slots and engines'
//! connections for the whole outage, so work on the other databases waited
//! for them.
//!
//! Databases are told apart by where they are (host, port and name), so every
//! pool to one database, and every clone of a pool, shares its state. A
//! database never checked counts as answering.

use std::collections::HashMap;
use std::sync::{OnceLock, RwLock};
use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgConnection, PgPoolOptions};
use sqlx::{Connection, PgPool};
use tracing::{info, warn};

/// How often each database is checked.
pub const CHECK_EVERY: Duration = Duration::from_secs(1);

/// How long one check may take, connecting included.
pub const CHECK_TIMEOUT: Duration = Duration::from_secs(2);

/// Failed checks in a row that make a database down. More than one, so a
/// single slow answer under load does not take a database out of the reads.
pub const DOWN_AFTER: u32 = 2;

/// The databases found down, by where they are.
fn down() -> &'static RwLock<HashMap<String, ()>> {
    static DOWN: OnceLock<RwLock<HashMap<String, ()>>> = OnceLock::new();
    DOWN.get_or_init(Default::default)
}

/// Where `options` connect: host, port and database.
fn place(options: &PgConnectOptions) -> String {
    format!(
        "{}:{}/{}",
        options.get_host(),
        options.get_port(),
        options.get_database().unwrap_or_default()
    )
}

/// How long a connection taken from a shard database's pool may take to
/// answer the check before it is handed out.
pub const PING_AT_MOST: Duration = Duration::from_secs(5);

/// `options` for a pool to the shard database at `connect`, whose idle
/// connections are not handed out while the checks find it down.
///
/// A pool checks a connection it takes from its idle ones by sending it a
/// ping, and waits for the answer for as long as it takes. A database that
/// stopped answering without closing its connections, such as one whose
/// server is frozen, never answers, so every request that took an idle
/// connection waited, holding up whatever waited on the request, while new
/// connections failed at once. Here a connection of a down database is
/// closed without a word to it, and the ping is given [`PING_AT_MOST`].
pub fn pool_options(options: PgPoolOptions, connect: &PgConnectOptions) -> PgPoolOptions {
    let place = place(connect);
    options
        .test_before_acquire(false)
        .before_acquire(move |connection, meta| {
            let place = place.clone();
            Box::pin(async move {
                if crate::stale_plan::opened_before_stale_plan(meta.age) {
                    return Ok(false);
                }
                if is_down(&place) {
                    return Err(sqlx::Error::Io(std::io::Error::other(
                        "the database does not answer",
                    )));
                }
                match tokio::time::timeout(PING_AT_MOST, connection.ping()).await {
                    Ok(answered) => answered.map(|()| true),
                    Err(_) => Err(sqlx::Error::Io(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "the connection did not answer a ping",
                    ))),
                }
            })
        })
}

fn is_down(place: &str) -> bool {
    down()
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .contains_key(place)
}

/// Whether a database the checks watch does not answer.
pub fn any_down() -> bool {
    !down().read().unwrap_or_else(|e| e.into_inner()).is_empty()
}

/// Count the database at `place` (`host:port/database`) down, for a test
/// elsewhere.
#[doc(hidden)]
pub fn mark_down_for_test(place: &str) {
    set(place, false);
}

/// Count it as answering again.
#[doc(hidden)]
pub fn mark_up_for_test(place: &str) {
    set(place, true);
}

/// Whether `pool`'s database answers, as far as the checks have found.
pub fn answers(pool: &PgPool) -> bool {
    let down = down().read().unwrap_or_else(|e| e.into_inner());
    down.is_empty() || !down.contains_key(&place(&pool.connect_options()))
}

/// Of `pools`, those whose database answers.
pub fn answering(pools: Vec<&PgPool>) -> Vec<&PgPool> {
    if down().read().unwrap_or_else(|e| e.into_inner()).is_empty() {
        return pools;
    }
    pools.into_iter().filter(|pool| answers(pool)).collect()
}

fn set(place: &str, answering: bool) -> bool {
    let mut down = down().write().unwrap_or_else(|e| e.into_inner());
    if answering {
        down.remove(place).is_some()
    } else {
        down.insert(place.to_string(), ()).is_none()
    }
}

/// Check each of `databases`, a label and a pool each, until the process
/// ends, logging each change.
pub fn watch(databases: Vec<(String, PgPool)>) {
    watch_admitting(
        databases
            .into_iter()
            .map(|(label, pool)| (label, pool, None))
            .collect(),
    );
}

/// What a database must pass before it is first counted answering, given a
/// pool to it: for one that did not answer when the engine started, the
/// checks it could not be put through then. A database that fails it stays
/// down, and it is asked again at the next check that the database answers.
pub type Admission =
    Box<dyn Fn(PgPool) -> futures::future::BoxFuture<'static, Result<(), String>> + Send + Sync>;

/// How long an [`Admission`] may take: longer than its slowest part, the
/// wait for a notification to come back.
pub const ADMISSION_AT_MOST: Duration = Duration::from_secs(20);

/// How often a database that answers but fails its [`Admission`] is logged.
pub const REFUSED_REPORT_EVERY: Duration = Duration::from_secs(60);

/// [`watch`], with an [`Admission`] for any database that needs one.
pub fn watch_admitting(databases: Vec<(String, PgPool, Option<Admission>)>) {
    for (label, pool, admission) in databases {
        tokio::spawn(async move {
            let mut watched = Watched::new(label, &pool);
            watched.admission = admission;
            watched.run().await;
        });
    }
    tokio::spawn(report_failures());
}

/// Count `pool`'s database down from the start, as an engine does with one
/// that does not answer when it starts: claims and sweeps pass over it and
/// requests for its runs fail at once, until [`watch_admitting`]'s checks
/// find it answering and its [`Admission`] passes.
pub fn start_down(pool: &PgPool) {
    let options = (*pool.connect_options()).clone();
    let place = place(&options);
    started_down()
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .insert(place.clone(), options.clone());
    set(&place, false);
    pool.set_connect_options(options.socket(NOWHERE));
}

/// Where each database counted down by [`start_down`] really is, by its
/// place: its pool points nowhere meanwhile.
fn started_down() -> &'static RwLock<HashMap<String, PgConnectOptions>> {
    static STARTED_DOWN: OnceLock<RwLock<HashMap<String, PgConnectOptions>>> = OnceLock::new();
    STARTED_DOWN.get_or_init(Default::default)
}

/// How often the requests that failed because a database does not answer
/// are logged, as one counted line.
pub const REPORT_EVERY: Duration = Duration::from_secs(10);

/// Requests failed because a database does not answer, since last logged.
static FAILED_WHILE_DOWN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Whether `message`, a request's error, says it failed because a database
/// does not answer: one is down, and the request failed on a connection, as
/// one to a down database does (its pool points at a socket that does not
/// exist), or waited out the pool.
pub fn failed_because_down(message: &str) -> bool {
    // A down database's pool points at a socket that does not exist.
    any_down() && (message.contains("No such file or directory") || failed_on_a_connection(message))
}

/// Whether a request failed with `message` failed on its connection to a
/// database, or waiting for one, rather than in what it asked: whether or
/// not a database has been found down yet, as in the second before its
/// health check notices.
pub fn failed_on_a_connection(message: &str) -> bool {
    const CONNECTION_FAILED: [&str; 2] = [
        "pool timed out while waiting for an open connection",
        "error communicating with database",
    ];
    CONNECTION_FAILED.iter().any(|text| message.contains(text))
}

/// Count a request failed with `message` if it failed because a database
/// does not answer, and say whether it did. Such a request is logged in a
/// counted line every [`REPORT_EVERY`] instead of one line of its own: a
/// client retries it within moments, so an outage of a few seconds would
/// otherwise write thousands of lines that say the same, and bury the rest.
pub fn count_if_down(message: &str) -> bool {
    let down = failed_because_down(message);
    if down {
        FAILED_WHILE_DOWN.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    down
}

async fn report_failures() {
    static STARTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    if STARTED.swap(true, std::sync::atomic::Ordering::AcqRel) {
        return;
    }
    let mut every = tokio::time::interval(REPORT_EVERY);
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        every.tick().await;
        let failed = FAILED_WHILE_DOWN.swap(0, std::sync::atomic::Ordering::Relaxed);
        if failed > 0 {
            warn!(
                failed,
                down = %down_list(),
                "requests failed because a database does not answer, in the last {} s; each \
                 was answered UNAVAILABLE, which clients retry",
                REPORT_EVERY.as_secs()
            );
        }
    }
}

/// The databases found down, for a log line.
fn down_list() -> String {
    let mut places: Vec<String> = down()
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .keys()
        .cloned()
        .collect();
    places.sort();
    places.join(", ")
}

/// Where a pool connects while its database is down: a socket that does not
/// exist, so a connection fails at once. The host, port and database stay as
/// they were, and so does the database's [`place`].
const NOWHERE: &str = "/nonexistent/orcher-database-does-not-answer";

/// A pool whose every request fails at once: for runs on a database this
/// engine does not have. `options` are any database's; only the socket
/// changes.
pub fn nowhere_pool(options: sqlx::postgres::PgConnectOptions) -> PgPool {
    sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(1))
        .connect_lazy_with(options.socket(NOWHERE))
}

/// One database's checks.
struct Watched {
    label: String,
    place: String,
    pool: PgPool,
    options: PgConnectOptions,
    connection: Option<PgConnection>,
    failed: u32,
    answering: Option<bool>,
    /// Passed before the database is first counted answering, if set.
    admission: Option<Admission>,
    /// When a failed [`Admission`] was last logged.
    refused_logged: Option<tokio::time::Instant>,
}

impl Watched {
    fn new(label: String, pool: &PgPool) -> Self {
        let options = (*pool.connect_options()).clone();
        let place = place(&options);
        // One counted down from the start (`start_down`) points its pool
        // nowhere: the checks connect where it really is.
        let real = started_down()
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&place)
            .cloned();
        let started_down = real.is_some();
        let options = real.unwrap_or(options);
        Self {
            label,
            place,
            pool: pool.clone(),
            options,
            connection: None,
            failed: 0,
            answering: started_down.then_some(false),
            admission: None,
            refused_logged: None,
        }
    }

    /// Whether the database, which answers, may be counted answering: it has
    /// no [`Admission`] left to pass, or passes it now.
    async fn admitted(&mut self) -> bool {
        let Some(admission) = &self.admission else {
            return true;
        };
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .acquire_timeout(CHECK_TIMEOUT)
            .connect_lazy_with(self.options.clone());
        // A database that stops answering in the middle must not hold the
        // checks up: they go on, and it is asked again.
        let passed = tokio::time::timeout(ADMISSION_AT_MOST, admission(pool.clone()))
            .await
            .unwrap_or_else(|_| {
                Err(format!(
                    "the checks took more than {} s",
                    ADMISSION_AT_MOST.as_secs()
                ))
            });
        let _ = tokio::time::timeout(CHECK_TIMEOUT, pool.close()).await;
        match passed {
            Ok(()) => {
                self.admission = None;
                info!(database = %self.label, "database passed the checks it missed at start");
                true
            }
            Err(e) => {
                if self
                    .refused_logged
                    .is_none_or(|at| at.elapsed() >= REFUSED_REPORT_EVERY)
                {
                    self.refused_logged = Some(tokio::time::Instant::now());
                    tracing::error!(
                        database = %self.label,
                        error = %e,
                        "database answers but is not used: it failed the checks it missed at \
                         start, and its runs wait until it passes them"
                    );
                }
                false
            }
        }
    }

    async fn run(mut self) {
        let mut every = tokio::time::interval(CHECK_EVERY);
        every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            every.tick().await;
            let answered = self.check_in_time().await;
            let mut change = self.record(answered);
            if change == Some(true) && !self.admitted().await {
                // Still down: asked again at the next check.
                self.answering = Some(false);
                change = None;
            }
            if let Some(answering) = change {
                let changed = set(&self.place, answering);
                self.pool.set_connect_options(if answering {
                    self.options.clone()
                } else {
                    self.options.clone().socket(NOWHERE)
                });
                if answering && changed {
                    info!(database = %self.label, "database answers again");
                } else if !answering {
                    warn!(
                        database = %self.label,
                        "database does not answer: claims and sweeps pass over it, and requests \
                         for its runs fail at once, answered UNAVAILABLE, until it does (their \
                         errors read \"No such file or directory\": its pool is pointed at a \
                         socket that does not exist meanwhile)"
                    );
                }
            }
        }
    }

    /// One check, within [`CHECK_TIMEOUT`]. One cut off leaves no connection
    /// kept: a connection that stopped answering without closing, as one
    /// does through a failover or a balancer that drops connections without
    /// a word, would have every later check wait on it and fail, though a
    /// new connection answers, until the operating system gave up on it,
    /// minutes later. The database was counted down all that while.
    async fn check_in_time(&mut self) -> bool {
        match tokio::time::timeout(CHECK_TIMEOUT, self.check()).await {
            Ok(answered) => answered,
            Err(_) => {
                self.connection = None;
                false
            }
        }
    }

    /// One check, on the connection kept for the checks.
    async fn check(&mut self) -> bool {
        if self.connection.is_none() {
            match PgConnection::connect_with(&self.options).await {
                Ok(connection) => self.connection = Some(connection),
                Err(_) => return false,
            }
        }
        let Some(connection) = self.connection.as_mut() else {
            return false;
        };
        let answered = sqlx::query("SELECT 1")
            .execute(&mut *connection)
            .await
            .is_ok();
        if !answered {
            // Connect afresh next time.
            self.connection = None;
        }
        answered
    }

    /// Count a check, and say whether the database's state changes: to down
    /// after [`DOWN_AFTER`] failures in a row, to answering on a success.
    fn record(&mut self, answered: bool) -> Option<bool> {
        let now = if answered {
            self.failed = 0;
            true
        } else {
            // A failed check leaves the connection to be made again; one cut
            // in the middle of the check leaves nothing to drop here.
            self.failed += 1;
            if self.failed < DOWN_AFTER && self.answering != Some(false) {
                return None;
            }
            false
        };
        (self.answering != Some(now)).then(|| {
            self.answering = Some(now);
            now
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;

    fn watched() -> Watched {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgresql://u@127.0.0.1:1/health_record")
            .expect("a lazy pool");
        Watched::new("shard database 9".into(), &pool)
    }

    /// One failed check is not enough to take a database out; a second in a
    /// row is, and one success brings it back.
    #[tokio::test]
    async fn a_database_is_down_after_failed_checks_in_a_row() {
        let mut db = watched();
        assert_eq!(
            db.record(true),
            Some(true),
            "the first check says it answers"
        );
        assert_eq!(db.record(false), None, "one failure changes nothing");
        assert_eq!(db.record(true), None, "and is forgotten on a success");
        assert_eq!(db.record(false), None);
        assert_eq!(db.record(false), Some(false), "two in a row: down");
        assert_eq!(db.record(false), None, "still down");
        assert_eq!(db.record(true), Some(true), "back on the first success");
    }

    /// A database counted down at start is checked where it really is, not
    /// where its pool points meanwhile, and is counted answering only once
    /// its admission passes.
    #[tokio::test]
    async fn a_database_down_at_start_is_used_once_it_passes_what_it_missed() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgresql://u@127.0.0.1:3/health_started_down")
            .expect("a lazy pool");
        start_down(&pool);
        assert!(!answers(&pool), "down from the start");
        assert!(pool.acquire().await.is_err(), "its requests fail meanwhile");
        let mut db = Watched::new("shard database 8".into(), &pool);
        assert_eq!(db.options.get_port(), 3, "checked where it really is");
        assert_eq!(db.answering, Some(false));
        let passes = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let asked = passes.clone();
        db.admission = Some(Box::new(move |_pool| {
            let passes = asked.load(std::sync::atomic::Ordering::SeqCst);
            Box::pin(async move {
                if passes {
                    Ok(())
                } else {
                    Err("not yet".to_string())
                }
            })
        }));
        assert!(!db.admitted().await, "answers, but fails what it missed");
        assert!(db.admission.is_some(), "asked again next time");
        passes.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(db.admitted().await);
        assert!(db.admission.is_none(), "passed once, never asked again");
        assert!(db.admitted().await);
        set(&place(&db.options), true);
    }

    /// An admission that never ends, as one does when its database stops
    /// answering in the middle, fails once its time is up, and is asked
    /// again: the checks are not held up by it.
    #[tokio::test(start_paused = true)]
    async fn an_admission_that_never_ends_fails_in_time() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgresql://u@127.0.0.1:4/health_admission_hangs")
            .expect("a lazy pool");
        let mut db = Watched::new("shard database 7".into(), &pool);
        db.admission = Some(Box::new(|_pool| Box::pin(std::future::pending())));
        let started = tokio::time::Instant::now();
        assert!(!db.admitted().await);
        assert!(started.elapsed() >= ADMISSION_AT_MOST);
        assert!(started.elapsed() < ADMISSION_AT_MOST + CHECK_TIMEOUT * 2);
        assert!(db.admission.is_some(), "asked again next time");
    }

    /// A check whose kept connection went silent is cut off, and the next
    /// one connects afresh: the database is not counted down because one
    /// connection to it stopped answering.
    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn a_silent_check_connection_is_dropped_not_waited_on() {
        use std::str::FromStr;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
            "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
        });
        let real = PgConnectOptions::from_str(&url).expect("TEST_DATABASE_URL");
        let target = format!("{}:{}", real.get_host(), real.get_port());
        // A relay to the database whose connections made so far can be
        // silenced, as a dropped path silences them: new ones still work.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let made = Arc::new(AtomicUsize::new(0));
        let silenced_below = Arc::new(AtomicUsize::new(0));
        {
            let (made, silenced_below) = (made.clone(), silenced_below.clone());
            tokio::spawn(async move {
                loop {
                    let Ok((client, _)) = listener.accept().await else {
                        return;
                    };
                    let Ok(server) = tokio::net::TcpStream::connect(&target).await else {
                        continue;
                    };
                    let born = made.fetch_add(1, Ordering::SeqCst);
                    let silenced_below = silenced_below.clone();
                    tokio::spawn(async move {
                        let (mut cr, mut cw) = client.into_split();
                        let (mut sr, mut sw) = server.into_split();
                        let up = async move {
                            let mut buf = vec![0u8; 16384];
                            loop {
                                let Ok(n) = cr.read(&mut buf).await else {
                                    return;
                                };
                                if n == 0 {
                                    return;
                                }
                                if silenced_below.load(Ordering::SeqCst) > born {
                                    continue;
                                }
                                if sw.write_all(&buf[..n]).await.is_err() {
                                    return;
                                }
                            }
                        };
                        let down = async move {
                            let mut buf = vec![0u8; 16384];
                            loop {
                                let Ok(n) = sr.read(&mut buf).await else {
                                    return;
                                };
                                if n == 0 || cw.write_all(&buf[..n]).await.is_err() {
                                    return;
                                }
                            }
                        };
                        tokio::join!(up, down);
                    });
                }
            });
        }
        let pool =
            PgPoolOptions::new().connect_lazy_with(real.clone().host("127.0.0.1").port(port));
        let mut db = Watched::new("shard database 6".into(), &pool);
        assert!(db.check_in_time().await, "answers");
        assert!(db.connection.is_some(), "its connection kept");

        silenced_below.store(made.load(Ordering::SeqCst), Ordering::SeqCst);
        assert!(!db.check_in_time().await, "the kept connection is silent");
        assert!(db.connection.is_none(), "and dropped");
        assert!(db.check_in_time().await, "a new one answers");
        assert_eq!(db.record(true), Some(true));
    }

    /// A pool whose database is down is left out; every pool to another
    /// database, and every clone of the down one, follows its own database.
    #[tokio::test]
    async fn only_the_pools_of_a_down_database_are_left_out() {
        let url = |db: &str| format!("postgresql://u@127.0.0.1:2/{db}");
        let lazy = |db: &str| {
            PgPoolOptions::new()
                .connect_lazy(&url(db))
                .expect("a lazy pool")
        };
        let (gone, kept) = (lazy("health_gone"), lazy("health_kept"));
        let gone_again = lazy("health_gone");
        assert!(answers(&gone), "a database never checked answers");

        let place = place(&gone.connect_options());
        set(&place, false);
        assert!(!answers(&gone));
        assert!(!answers(&gone_again), "another pool to the same database");
        assert!(answers(&kept));
        let left = answering(vec![&gone, &kept, &gone_again]);
        assert_eq!(left.len(), 1);
        assert!(std::ptr::eq(left[0], &kept));

        set(&place, true);
        assert!(answers(&gone));
        assert_eq!(answering(vec![&gone, &kept]).len(), 2);
    }

    /// A pool pointed nowhere fails at once, and is still taken for its
    /// database.
    #[tokio::test]
    async fn a_down_database_fails_its_requests_at_once() {
        let pool = PgPoolOptions::new()
            .acquire_timeout(Duration::from_secs(20))
            .connect_lazy("postgresql://u@127.0.0.1:3/health_nowhere")
            .expect("a lazy pool");
        let before = place(&pool.connect_options());
        let options = (*pool.connect_options()).clone();
        pool.set_connect_options(options.socket(NOWHERE));
        assert_eq!(place(&pool.connect_options()), before);
        let started = std::time::Instant::now();
        assert!(pool.acquire().await.is_err());
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "failed in {:?}",
            started.elapsed()
        );
    }

    /// A pool made with [`pool_options`] hands out none of its idle
    /// connections while its database is down: a request fails at once
    /// rather than wait on a connection that may never answer.
    #[tokio::test]
    #[ignore = "requires PostgreSQL"]
    async fn a_down_database_hands_out_no_idle_connection() {
        let url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| {
            "postgresql://postgres:postgres@localhost:5432/orcher_test".to_string()
        });
        let connect: PgConnectOptions = url.parse().expect("TEST_DATABASE_URL");
        let pool = pool_options(PgPoolOptions::new(), &connect)
            .min_connections(2)
            .acquire_timeout(Duration::from_secs(20))
            .connect_with(connect.clone())
            .await
            .expect("connect");
        sqlx::query("SELECT 1")
            .execute(&pool)
            .await
            .expect("answers");
        assert!(pool.num_idle() > 0, "an idle connection is kept");

        let place = place(&connect);
        set(&place, false);
        pool.set_connect_options(connect.clone().socket(NOWHERE));
        let started = std::time::Instant::now();
        assert!(sqlx::query("SELECT 1").execute(&pool).await.is_err());
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
        assert_eq!(pool.num_idle(), 0, "the idle connections are closed");

        set(&place, true);
        pool.set_connect_options(connect);
        sqlx::query("SELECT 1")
            .execute(&pool)
            .await
            .expect("answers again");
    }

    #[test]
    fn only_a_connection_failure_while_a_database_is_down_is_counted() {
        let message = "Failed to find workflow execution: error communicating with database: \
                       No such file or directory (os error 2)";
        let before = FAILED_WHILE_DOWN.load(std::sync::atomic::Ordering::Relaxed);
        set("127.0.0.1:9/counted_down", false);
        assert!(count_if_down(message));
        assert!(
            !count_if_down("Failed to decode the input"),
            "another failure"
        );
        set("127.0.0.1:9/counted_down", true);
        let counted = FAILED_WHILE_DOWN.load(std::sync::atomic::Ordering::Relaxed) - before;
        assert!(counted >= 1);
        if !any_down() {
            assert!(!count_if_down(message), "no database is down");
        }
    }
}
