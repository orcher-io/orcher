//! What a registration of actor handlers is checked against: the other live
//! services serving the same actor names in its namespace.
//!
//! An actor name is one actor across the namespace, whichever service serves
//! it: calls to it go to any of them, and each key has one state. So:
//!
//! - An operation registered with another mode (exclusive or shared) than a
//!   live service gives it is refused. Mixed modes would break exclusive
//!   access to an instance, within one program too.
//! - A service that shares none of its operations of an actor with other
//!   live services serving that actor is accepted with a warning: they are
//!   most likely different programs that happen to use one name. A rolling
//!   deploy that adds or drops an operation still shares the others, and is
//!   not warned about.
//!
//! What is read of the other services is grouped, and what is said of them
//! bounded ([`MAX_WARNINGS`], [`MAX_NAMED_OPERATIONS`]), however many there
//! are. The operator's services, which name no organization, are not named to
//! a caller that names one.

use std::collections::BTreeSet;

use orcher_proto::orcher::v1::{OperationMode, RegistrationWarning};
use orcher_storage::repositories::domains::actor::ServedByOthers;
use uuid::Uuid;

use super::router::for_log;
use super::service_registry::HandlerInfo;

/// The code of [`shared_names`]'s warnings.
pub const ACTOR_NAME_SHARED: &str = "ACTOR_NAME_SHARED";

/// What a refusal for a [`ModeConflict`] is counted under.
pub const MODE_CONFLICT: &str = "MODE_CONFLICT";

/// The metadata on a registration refused for a [`ModeConflict`], on
/// RegisterHandlers and a worker session's hello alike, with
/// [`ACTOR_HANDLERS_REFUSED`] as its value: the same handlers are refused
/// again, so a worker ends its start rather than retry. Other
/// FAILED_PRECONDITION answers carry none.
pub const REFUSED_MARKER: &str = "x-orcher-refused";

/// [`REFUSED_MARKER`]'s value.
pub const ACTOR_HANDLERS_REFUSED: &str = "actor-handlers";

/// The refusal of a registration for `conflict`, marked.
pub fn refusal(conflict: &ModeConflict) -> tonic::Status {
    let mut status = tonic::Status::failed_precondition(conflict.to_string());
    status.metadata_mut().insert(
        REFUSED_MARKER,
        tonic::metadata::MetadataValue::from_static(ACTOR_HANDLERS_REFUSED),
    );
    status
}

/// The most warnings one registration is answered with: one per actor name.
pub const MAX_WARNINGS: usize = 20;

/// The most operations of another service a warning names.
pub const MAX_NAMED_OPERATIONS: usize = 5;

/// The most rows of each kind read of the other services.
pub const MAX_ROWS_READ: i64 = 500;

/// Why a registration is refused: the first of its operations other live
/// services give another mode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModeConflict {
    /// The actor name.
    pub actor_name: String,
    /// The operation.
    pub operation: String,
    /// The mode the refused registration gives it.
    pub mode: OperationMode,
    /// A live service that gives it another, or `None` for one of the
    /// operator's, not named to this caller.
    pub other_service_id: Option<String>,
    /// The mode that service gives it.
    pub other_mode: OperationMode,
}

impl std::fmt::Display for ModeConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the operation {:?} of the actor {:?} is registered as {} here, but {} serves it as \
             {} in this namespace. An actor name is one actor across the namespace: give both \
             the same mode, or use another actor name or namespace",
            for_log(&self.operation),
            for_log(&self.actor_name),
            mode_name(self.mode),
            other(self.other_service_id.as_deref()),
            mode_name(self.other_mode),
        )
    }
}

fn mode_name(mode: OperationMode) -> &'static str {
    match mode {
        OperationMode::Shared => "shared",
        _ => "exclusive",
    }
}

/// How another service is named in what is said of it.
fn other(service_id: Option<&str>) -> String {
    match service_id {
        Some(id) => format!("the live service {:?}", for_log(id)),
        None => "a service of the operator".to_string(),
    }
}

/// Whether a service of `operator` may be named to a caller of
/// `organization_id`: the operator's own are not named to an organization.
fn named(service_id: &str, operator: bool, organization_id: Option<Uuid>) -> Option<String> {
    (!operator || organization_id.is_none()).then(|| service_id.to_string())
}

/// Whether `mode` runs as shared: anything else, unset too, runs exclusive.
fn shared(mode: OperationMode) -> bool {
    mode == OperationMode::Shared
}

fn mode_of(value: i32) -> OperationMode {
    OperationMode::try_from(value).unwrap_or(OperationMode::Exclusive)
}

/// The first operation of `handlers` that `others` give another mode, if any,
/// as said to a caller of `organization_id`.
pub fn mode_conflict(
    handlers: &[HandlerInfo],
    others: &ServedByOthers,
    organization_id: Option<Uuid>,
) -> Option<ModeConflict> {
    handlers.iter().find_map(|mine| {
        others
            .modes
            .iter()
            .find(|other| {
                other.actor_name == mine.actor_name
                    && other.operation == mine.operation
                    && shared(mode_of(other.mode)) != shared(mine.mode)
            })
            .map(|other| ModeConflict {
                actor_name: mine.actor_name.clone(),
                operation: mine.operation.clone(),
                mode: mine.mode,
                other_service_id: named(&other.service_id, other.operator, organization_id),
                other_mode: mode_of(other.mode),
            })
    })
}

/// A warning for each actor of `handlers` that services of `others` serve
/// with none of the same operations, at most one per actor and
/// [`MAX_WARNINGS`] in all, as said to a caller of `organization_id`.
pub fn shared_names(
    handlers: &[HandlerInfo],
    others: &ServedByOthers,
    organization_id: Option<Uuid>,
) -> Vec<RegistrationWarning> {
    let actors: BTreeSet<&str> = handlers.iter().map(|h| h.actor_name.as_str()).collect();
    actors
        .into_iter()
        .filter_map(|actor| {
            let mine: BTreeSet<&str> = handlers
                .iter()
                .filter(|h| h.actor_name == actor)
                .map(|h| h.operation.as_str())
                .collect();
            let apart: Vec<_> = others
                .groups
                .iter()
                .filter(|g| g.actor_name == actor)
                .filter(|g| g.operations.iter().all(|o| !mine.contains(o.as_str())))
                .collect();
            let first = apart.first()?;
            let services: i64 = apart.iter().map(|g| g.services).sum();
            let other_service_id = named(&first.service_id, first.operator, organization_id);
            let mut operations: Vec<String> = first
                .operations
                .iter()
                .take(MAX_NAMED_OPERATIONS)
                .map(|o| format!("{:?}", for_log(o)))
                .collect();
            if first.operations.len() > MAX_NAMED_OPERATIONS {
                operations.push(format!(
                    "and {} more",
                    first.operations.len() - MAX_NAMED_OPERATIONS
                ));
            }
            let which = match (&other_service_id, services) {
                (Some(_), 1) => format!("{} also serves", other(other_service_id.as_deref())),
                (Some(_), n) => format!(
                    "{n} live services, such as {:?}, also serve",
                    for_log(&first.service_id)
                ),
                (None, 1) => format!("{} also serves", other(None)),
                (None, n) => format!("{n} live services also serve"),
            };
            let operations = if other_service_id.is_some() {
                format!(" ({})", operations.join(", "))
            } else {
                String::new()
            };
            Some(RegistrationWarning {
                code: ACTOR_NAME_SHARED.to_string(),
                message: format!(
                    "{which} the actor {:?} in this namespace, with none of the same \
                     operations{operations}. An actor name is one actor across the namespace: \
                     calls go to either and each key has one state. If these are different \
                     programs, give them different actor names or namespaces",
                    for_log(actor)
                ),
                actor_name: actor.to_string(),
                other_service_id: other_service_id.unwrap_or_default(),
            })
        })
        .take(MAX_WARNINGS)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use orcher_storage::repositories::domains::actor::{ModeServed, OperationsServed};

    const ORGANIZATION: Option<Uuid> = Some(Uuid::from_u128(7));

    fn handler(actor: &str, operation: &str, mode: OperationMode) -> HandlerInfo {
        HandlerInfo {
            actor_name: actor.into(),
            operation: operation.into(),
            mode,
            metadata: Default::default(),
        }
    }

    fn mode(service: &str, actor: &str, operation: &str, mode: OperationMode) -> ModeServed {
        ModeServed {
            actor_name: actor.into(),
            operation: operation.into(),
            mode: mode as i32,
            service_id: service.into(),
            operator: false,
        }
    }

    fn group(service: &str, actor: &str, operations: &[&str], services: i64) -> OperationsServed {
        OperationsServed {
            actor_name: actor.into(),
            operations: operations.iter().map(|o| o.to_string()).collect(),
            service_id: service.into(),
            services,
            operator: false,
        }
    }

    #[test]
    fn an_operation_given_another_mode_is_a_conflict() {
        let mine = [handler("account", "deposit", OperationMode::Shared)];
        let others = ServedByOthers {
            modes: vec![mode(
                "ledger",
                "account",
                "deposit",
                OperationMode::Exclusive,
            )],
            groups: vec![group("ledger", "account", &["deposit"], 1)],
        };
        let conflict = mode_conflict(&mine, &others, ORGANIZATION).expect("a conflict");
        assert_eq!(conflict.other_service_id.as_deref(), Some("ledger"));
        let said = conflict.to_string();
        assert!(
            said.contains("shared here") && said.contains("as exclusive"),
            "{said}"
        );
        assert!(said.contains("\"ledger\""), "{said}");
        assert!(shared_names(&mine, &others, ORGANIZATION).is_empty());
    }

    #[test]
    fn the_same_operations_in_the_same_modes_are_fine() {
        let mine = [
            handler("account", "deposit", OperationMode::Exclusive),
            handler("account", "balance", OperationMode::Shared),
        ];
        let others = ServedByOthers {
            modes: vec![
                mode("v1", "account", "balance", OperationMode::Shared),
                mode("v1", "account", "deposit", OperationMode::Exclusive),
            ],
            groups: vec![group("v1", "account", &["balance", "deposit"], 1)],
        };
        assert!(mode_conflict(&mine, &others, ORGANIZATION).is_none());
        assert!(shared_names(&mine, &others, ORGANIZATION).is_empty());
    }

    /// An operation sent with no mode runs exclusive, so it agrees with one
    /// registered exclusive.
    #[test]
    fn an_unset_mode_agrees_with_exclusive() {
        let mine = [handler("account", "deposit", OperationMode::Unspecified)];
        let others = ServedByOthers {
            modes: vec![mode("v1", "account", "deposit", OperationMode::Exclusive)],
            groups: vec![group("v1", "account", &["deposit"], 1)],
        };
        assert!(mode_conflict(&mine, &others, ORGANIZATION).is_none());
        let theirs = ServedByOthers {
            modes: vec![mode("v1", "account", "deposit", OperationMode::Unspecified)],
            groups: Vec::new(),
        };
        let mine = [handler("account", "deposit", OperationMode::Exclusive)];
        assert!(mode_conflict(&mine, &theirs, ORGANIZATION).is_none());
    }

    /// A rolling deploy that adds an operation shares the others.
    #[test]
    fn a_deploy_that_adds_an_operation_is_not_warned_about() {
        let mine = [
            handler("account", "deposit", OperationMode::Exclusive),
            handler("account", "close", OperationMode::Exclusive),
        ];
        let others = ServedByOthers {
            modes: vec![mode("v1", "account", "deposit", OperationMode::Exclusive)],
            groups: vec![group("v1", "account", &["deposit"], 1)],
        };
        assert!(mode_conflict(&mine, &others, ORGANIZATION).is_none());
        assert!(shared_names(&mine, &others, ORGANIZATION).is_empty());
    }

    /// However many services share a name, one warning per actor, naming at
    /// most a few of their operations.
    #[test]
    fn many_services_sharing_a_name_give_one_short_warning() {
        let mine = [
            handler("account", "deposit", OperationMode::Exclusive),
            handler("cart", "add", OperationMode::Exclusive),
        ];
        let operations: Vec<String> = (0..12).map(|i| format!("op{i:02}")).collect();
        let operations: Vec<&str> = operations.iter().map(String::as_str).collect();
        let others = ServedByOthers {
            modes: Vec::new(),
            groups: vec![
                group("java-0001", "account", &operations, 500),
                group("v1", "cart", &["add"], 3),
            ],
        };
        let warnings = shared_names(&mine, &others, ORGANIZATION);
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        let w = &warnings[0];
        assert_eq!(w.code, ACTOR_NAME_SHARED);
        assert_eq!(w.actor_name, "account");
        assert_eq!(w.other_service_id, "java-0001");
        assert!(w.message.contains("500 live services"), "{}", w.message);
        assert!(w.message.contains("and 7 more"), "{}", w.message);
        assert!(!w.message.contains("op05"), "{}", w.message);
        assert!(w.message.len() < 600, "{}", w.message);
    }

    #[test]
    fn at_most_a_bounded_number_of_warnings() {
        let mine: Vec<_> = (0..50)
            .map(|i| handler(&format!("a{i:02}"), "mine", OperationMode::Exclusive))
            .collect();
        let others = ServedByOthers {
            modes: Vec::new(),
            groups: (0..50)
                .map(|i| group("other", &format!("a{i:02}"), &["theirs"], 1))
                .collect(),
        };
        assert_eq!(
            shared_names(&mine, &others, ORGANIZATION).len(),
            MAX_WARNINGS
        );
    }

    /// The operator's services are not named to an organization's caller,
    /// though the refusal and the warning stand; a caller that names no
    /// organization is the operator's own, and is told.
    #[test]
    fn the_operators_services_are_not_named_to_an_organization() {
        let mine = [
            handler("account", "deposit", OperationMode::Shared),
            handler("cart", "add", OperationMode::Exclusive),
        ];
        let mut conflict = mode("platform", "account", "deposit", OperationMode::Exclusive);
        conflict.operator = true;
        let mut apart = group("platform", "cart", &["secret-op"], 1);
        apart.operator = true;
        let others = ServedByOthers {
            modes: vec![conflict],
            groups: vec![apart],
        };
        let refused = mode_conflict(&mine, &others, ORGANIZATION).expect("still refused");
        assert_eq!(refused.other_service_id, None);
        let said = refused.to_string();
        assert!(said.contains("a service of the operator") && !said.contains("platform"));
        let warnings = shared_names(&mine, &others, ORGANIZATION);
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].other_service_id.is_empty());
        assert!(!warnings[0].message.contains("platform"));
        assert!(!warnings[0].message.contains("secret-op"));

        let own = mode_conflict(&mine, &others, None).expect("refused");
        assert_eq!(own.other_service_id.as_deref(), Some("platform"));
    }

    #[test]
    fn long_names_are_cut_where_they_are_said() {
        let long = "x".repeat(10_000);
        let mine = [handler(&long, &long, OperationMode::Shared)];
        let others = ServedByOthers {
            modes: vec![mode(&long, &long, &long, OperationMode::Exclusive)],
            groups: Vec::new(),
        };
        let said = mode_conflict(&mine, &others, None)
            .expect("a conflict")
            .to_string();
        assert!(said.len() < 1_000, "{} bytes", said.len());
    }
}
