//! The engine's environment settings, read one way.
//!
//! A setting whose value could not be read used to be ignored, and its
//! default stayed in force without a word: `ORCHER_PG_MAX_CONNECTIONS=many`
//! started with 80 connections, `ORCHER_CLUSTER_ENABLED=yes` started a
//! single engine. [`check`] reads every setting below once, at start, and
//! refuses to start on one it cannot read, naming it and what it takes.
//! After that the readers ([`flag`], [`number`]) see only values that
//! parse.

use std::str::FromStr;

/// What a setting takes.
#[derive(Debug, Clone, Copy)]
enum Kind {
    /// On or off: `1`, `true`, `on`, `yes` or `0`, `false`, `off`, `no`.
    Flag,
    /// A whole number of at least this, up to `i64::MAX` (some readers
    /// take it signed).
    AtLeast(i64),
    /// A whole number of at least this that fits in 32 bits.
    AtLeast32(u32),
}

/// Every environment setting the engine reads that takes a flag or a
/// number. Text settings (addresses, URLs, ids, paths) take any value.
const SETTINGS: &[(&str, Kind)] = &[
    ("ORCHER_ACTIVATION_IN_FLIGHT_SECS", Kind::AtLeast(1)),
    ("ORCHER_ACTOR_MAX_OPERATIONS", Kind::AtLeast(1)),
    ("ORCHER_ACTOR_MAX_OPERATION_BYTES", Kind::AtLeast(1)),
    ("ORCHER_ACTOR_STREAMS_KEEP_CHUNKS", Kind::AtLeast(1)),
    ("ORCHER_ACTOR_STREAMS_KEEP_FOR_SECS", Kind::AtLeast(1)),
    ("ORCHER_ALLOW_SCHEMA_DRIFT", Kind::Flag),
    ("ORCHER_ASYNC_LOGS", Kind::Flag),
    ("ORCHER_BATCHED_STEP_LOG", Kind::Flag),
    ("ORCHER_CLAIM_QUERY_TIMEOUT_MS", Kind::AtLeast(1)),
    ("ORCHER_CLUSTER_ENABLED", Kind::Flag),
    ("ORCHER_CLUSTER_FORWARDING", Kind::Flag),
    ("ORCHER_CLUSTER_HEARTBEAT_SECS", Kind::AtLeast(1)),
    ("ORCHER_DEFAULT_HEARTBEAT_TIMEOUT_SECS", Kind::AtLeast(0)),
    ("ORCHER_FORWARD_TIMEOUT_MS", Kind::AtLeast(1)),
    ("ORCHER_FULL_LOOK_EVERY_MS", Kind::AtLeast(0)),
    ("ORCHER_GRPC_MAX_MESSAGE_BYTES", Kind::AtLeast(1)),
    ("ORCHER_GRPC_STREAM_WINDOW_BYTES", Kind::AtLeast32(1)),
    ("ORCHER_INBOUND_MEMORY_BYTES", Kind::AtLeast(1)),
    ("ORCHER_JOURNAL_HOLDER_HOLD_MS", Kind::AtLeast(0)),
    ("ORCHER_JOURNAL_MAX_BYTES", Kind::AtLeast(1)),
    ("ORCHER_MATCHING_ENABLED", Kind::Flag),
    ("ORCHER_MAX_ACTIVATION_SECS", Kind::AtLeast(1)),
    ("ORCHER_MAX_WAITING_QUESTIONS", Kind::AtLeast(1)),
    ("ORCHER_PAYLOAD_MAX_BYTES", Kind::AtLeast(1)),
    ("ORCHER_PAYLOAD_STORAGE_MAX_PAYLOAD_BYTES", Kind::AtLeast(1)),
    (
        "ORCHER_PAYLOAD_STORAGE_OFFLOAD_ABOVE_BYTES",
        Kind::AtLeast(1),
    ),
    (
        "ORCHER_PAYLOAD_STORAGE_UNREFERENCED_GRACE_SECS",
        Kind::AtLeast(1),
    ),
    ("ORCHER_PG_MAX_CONNECTIONS", Kind::AtLeast32(1)),
    ("ORCHER_PG_MIN_CONNECTIONS", Kind::AtLeast32(0)),
    ("ORCHER_RENEWING_CLAIM_TIMEOUT_SECS", Kind::AtLeast(1)),
    ("ORCHER_REQUIRE_ACTIVATION_TOKEN", Kind::Flag),
    ("ORCHER_SHARDING_ENABLED", Kind::Flag),
    ("ORCHER_SHARD_COUNT", Kind::AtLeast32(1)),
    ("ORCHER_SHUTDOWN_DRAIN_SECS", Kind::AtLeast(0)),
    ("ORCHER_SOLO_CLAIM_RELEASE", Kind::Flag),
    ("ORCHER_SOLO_HEARTBEAT_SECS", Kind::AtLeast(1)),
    ("ORCHER_TIMEOUT_WATCHER_GRACE_SECS", Kind::AtLeast(0)),
    (
        "ORCHER_TIMEOUT_WATCHER_POLL_INTERVAL_SECS",
        Kind::AtLeast(1),
    ),
    ("ORCHER_UI_ENABLED", Kind::Flag),
    ("ORCHER_USE_SYNC_MATCH", Kind::Flag),
    ("ORCHER_WORKER_DISCONNECT_GRACE_MS", Kind::AtLeast(0)),
    ("ORCHER_WORKER_LIVENESS_ENABLED", Kind::Flag),
    ("ORCHER_WORKER_LIVENESS_MISSED_REFRESHES", Kind::AtLeast(1)),
    ("ORCHER_WORKER_LIVENESS_REFRESH_SECS", Kind::AtLeast(1)),
    ("ORCHER_WORKFLOW_RETRY_POLL_INTERVAL_SECS", Kind::AtLeast(1)),
    ("ORCHER_WORKER_SESSIONS_ENABLED", Kind::Flag),
];

/// `value` as a flag, if it is one.
fn parse_flag(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "on" | "yes" => Some(true),
        "0" | "false" | "off" | "no" => Some(false),
        _ => None,
    }
}

/// What is wrong with `value` for a setting of `kind`, if anything.
fn problem(kind: Kind, value: &str) -> Option<String> {
    match kind {
        Kind::Flag => parse_flag(value)
            .is_none()
            .then(|| "takes 1, true, on or yes, or 0, false, off or no".to_string()),
        Kind::AtLeast(min) => match value.trim().parse::<i64>() {
            Ok(n) if n >= min => None,
            _ if min == 0 => Some("takes a whole number".to_string()),
            _ => Some(format!("takes a whole number of at least {min}")),
        },
        Kind::AtLeast32(min) => match value.trim().parse::<u32>() {
            Ok(n) if n >= min => None,
            _ => Some(format!("takes a whole number from {min} to {}", u32::MAX)),
        },
    }
}

/// The settings in the environment `lookup` reads that cannot be read, each
/// as `NAME="value" what it takes`. A setting set to nothing (as compose
/// files write `ORCHER_X=${ORCHER_X:-}`) counts as unset.
fn problems(lookup: impl Fn(&str) -> Option<String>) -> Vec<String> {
    SETTINGS
        .iter()
        .filter_map(|(name, kind)| {
            let value = lookup(name).filter(|v| !v.trim().is_empty())?;
            problem(*kind, &value).map(|what| format!("{name}={value:?} {what}"))
        })
        .collect()
}

/// Refuse to start on an environment setting that cannot be read.
pub fn check() -> anyhow::Result<()> {
    let problems = problems(|name| std::env::var(name).ok());
    if problems.is_empty() {
        return Ok(());
    }
    anyhow::bail!(
        "cannot read {} environment setting{}: {}",
        problems.len(),
        if problems.len() == 1 { "" } else { "s" },
        problems.join("; ")
    )
}

/// The flag `name` sets, if it is set. Read only after [`check`].
pub fn flag(name: &str) -> Option<bool> {
    debug_assert!(known(name, true), "{name} is not a flag in SETTINGS");
    std::env::var(name).ok().as_deref().and_then(parse_flag)
}

/// The number `name` sets, if it is set. Read only after [`check`].
pub fn number<T: FromStr>(name: &str) -> Option<T> {
    debug_assert!(known(name, false), "{name} is not a number in SETTINGS");
    std::env::var(name).ok()?.trim().parse().ok()
}

fn known(name: &str, is_flag: bool) -> bool {
    SETTINGS
        .iter()
        .any(|(n, kind)| *n == name && matches!(kind, Kind::Flag) == is_flag)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lookup<'a>(vars: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
        move |name| {
            vars.iter()
                .find(|(n, _)| *n == name)
                .map(|(_, v)| v.to_string())
        }
    }

    #[test]
    fn readable_settings_pass() {
        let vars = [
            ("ORCHER_PG_MAX_CONNECTIONS", "40"),
            ("ORCHER_CLUSTER_ENABLED", "Yes"),
            ("ORCHER_WORKER_DISCONNECT_GRACE_MS", "0"),
            ("ORCHER_ASYNC_LOGS", " off "),
            ("ORCHER_SHARD_COUNT", ""),
        ];
        assert!(problems(lookup(&vars)).is_empty());
    }

    #[test]
    fn an_unreadable_setting_is_named_with_what_it_takes() {
        let vars = [
            ("ORCHER_FORWARD_TIMEOUT_MS", "many"),
            ("ORCHER_CLUSTER_ENABLED", "enabled"),
            ("ORCHER_CLUSTER_HEARTBEAT_SECS", "0"),
            ("ORCHER_SHUTDOWN_DRAIN_SECS", "-1"),
            ("ORCHER_SHARD_COUNT", "4294967296"),
        ];
        let found = problems(lookup(&vars));
        assert_eq!(found.len(), 5, "{found:?}");
        assert!(found
            .iter()
            .any(|p| p
                .starts_with("ORCHER_SHARD_COUNT=\"4294967296\" takes a whole number from 1 to")));
        assert!(found
            .iter()
            .any(|p| p == "ORCHER_FORWARD_TIMEOUT_MS=\"many\" takes a whole number of at least 1"));
        assert!(found
            .iter()
            .any(|p| p.starts_with("ORCHER_CLUSTER_ENABLED=\"enabled\" takes 1, true")));
        assert!(found
            .iter()
            .any(|p| p.starts_with("ORCHER_SHUTDOWN_DRAIN_SECS=\"-1\" takes a whole number")));
    }

    #[test]
    fn a_memory_budget_is_a_number_of_bytes() {
        for wrong in ["1Gi", "0", "lots"] {
            let found = problems(lookup(&[("ORCHER_INBOUND_MEMORY_BYTES", wrong)]));
            assert_eq!(found.len(), 1, "{wrong}: {found:?}");
        }
        let right = [("ORCHER_INBOUND_MEMORY_BYTES", "1073741824")];
        assert!(problems(lookup(&right)).is_empty());
    }

    #[test]
    fn flags_read_every_spelling_alike() {
        for on in ["1", "true", "TRUE", "on", "yes"] {
            assert_eq!(parse_flag(on), Some(true), "{on}");
        }
        for off in ["0", "false", "Off", "no"] {
            assert_eq!(parse_flag(off), Some(false), "{off}");
        }
        assert_eq!(parse_flag("maybe"), None);
    }
}
