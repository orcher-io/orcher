//! What a registration of actor handlers is checked against: the other live
//! services serving the same actor names in its namespace.
//!
//! An actor name is one actor across the namespace, whichever service serves
//! it: calls to it go to any of them, and each key has one state. So:
//!
//! - An operation registered with another mode (exclusive or shared) than a
//!   live service gives it is refused. Mixed modes would break exclusive
//!   access to an instance, within one program too.
//! - A service that shares none of its operations of an actor with another
//!   live service serving that actor is accepted with a warning: the two are
//!   most likely different programs that happen to use one name. A rolling
//!   deploy that adds or drops an operation still shares the others, and is
//!   not warned about.

use std::collections::{BTreeMap, BTreeSet};

use orcher_proto::orcher::v1::{OperationMode, RegistrationWarning};

use super::service_registry::HandlerInfo;

/// The code of [`shared_names`]'s warnings.
pub const ACTOR_NAME_SHARED: &str = "ACTOR_NAME_SHARED";

/// What a refusal for a [`ModeConflict`] is counted under.
pub const MODE_CONFLICT: &str = "MODE_CONFLICT";

/// A handler another live service declares: that service's id, the actor
/// name, the operation and its mode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OtherHandler {
    /// The other service's id.
    pub service_id: String,
    /// The actor name.
    pub actor_name: String,
    /// The operation.
    pub operation: String,
    /// The mode that service gives it.
    pub mode: OperationMode,
}

/// Why a registration is refused: the first of its operations another live
/// service gives another mode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModeConflict {
    /// The actor name.
    pub actor_name: String,
    /// The operation.
    pub operation: String,
    /// The mode the refused registration gives it.
    pub mode: OperationMode,
    /// The live service that gives it another.
    pub other_service_id: String,
    /// The mode that service gives it.
    pub other_mode: OperationMode,
}

impl std::fmt::Display for ModeConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the operation {:?} of the actor {:?} is registered as {} here, but the live \
             service {:?} serves it as {} in this namespace. An actor name is one actor \
             across the namespace: give both the same mode, or use another actor name or \
             namespace",
            self.operation,
            self.actor_name,
            mode_name(self.mode),
            self.other_service_id,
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

/// The first operation of `handlers` that one of `others` gives another
/// mode, if any.
pub fn mode_conflict(handlers: &[HandlerInfo], others: &[OtherHandler]) -> Option<ModeConflict> {
    handlers.iter().find_map(|mine| {
        others
            .iter()
            .find(|other| {
                other.actor_name == mine.actor_name
                    && other.operation == mine.operation
                    && other.mode != mine.mode
            })
            .map(|other| ModeConflict {
                actor_name: mine.actor_name.clone(),
                operation: mine.operation.clone(),
                mode: mine.mode,
                other_service_id: other.service_id.clone(),
                other_mode: other.mode,
            })
    })
}

/// A warning for each actor of `handlers` that another service of `others`
/// serves with none of the same operations, one per actor and service.
pub fn shared_names(handlers: &[HandlerInfo], others: &[OtherHandler]) -> Vec<RegistrationWarning> {
    let mut mine: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for h in handlers {
        mine.entry(&h.actor_name).or_default().insert(&h.operation);
    }
    let mut theirs: BTreeMap<(&str, &str), BTreeSet<&str>> = BTreeMap::new();
    for o in others {
        if mine.contains_key(o.actor_name.as_str()) {
            theirs
                .entry((&o.actor_name, &o.service_id))
                .or_default()
                .insert(&o.operation);
        }
    }
    theirs
        .into_iter()
        .filter(|((actor, _), operations)| mine[actor].is_disjoint(operations))
        .map(|((actor, service), operations)| RegistrationWarning {
            code: ACTOR_NAME_SHARED.to_string(),
            message: format!(
                "the live service {service:?} also serves the actor {actor:?} in this \
                 namespace, with none of the same operations ({}). An actor name is one \
                 actor across the namespace: calls go to either service and each key has \
                 one state. If these are different programs, give them different actor \
                 names or namespaces",
                operations.iter().copied().collect::<Vec<_>>().join(", ")
            ),
            actor_name: actor.to_string(),
            other_service_id: service.to_string(),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn handler(actor: &str, operation: &str, mode: OperationMode) -> HandlerInfo {
        HandlerInfo {
            actor_name: actor.into(),
            operation: operation.into(),
            mode,
            metadata: Default::default(),
        }
    }

    fn other(service: &str, actor: &str, operation: &str, mode: OperationMode) -> OtherHandler {
        OtherHandler {
            service_id: service.into(),
            actor_name: actor.into(),
            operation: operation.into(),
            mode,
        }
    }

    #[test]
    fn an_operation_given_another_mode_is_a_conflict() {
        let mine = [handler("account", "deposit", OperationMode::Shared)];
        let others = [other(
            "ledger",
            "account",
            "deposit",
            OperationMode::Exclusive,
        )];
        let conflict = mode_conflict(&mine, &others).expect("a conflict");
        assert_eq!(conflict.other_service_id, "ledger");
        let said = conflict.to_string();
        assert!(
            said.contains("shared here") && said.contains("as exclusive"),
            "{said}"
        );
        assert!(shared_names(&mine, &others).is_empty());
    }

    #[test]
    fn the_same_operations_in_the_same_modes_are_fine() {
        let mine = [
            handler("account", "deposit", OperationMode::Exclusive),
            handler("account", "balance", OperationMode::Shared),
        ];
        let others = [
            other("v1", "account", "deposit", OperationMode::Exclusive),
            other("v1", "account", "balance", OperationMode::Shared),
        ];
        assert!(mode_conflict(&mine, &others).is_none());
        assert!(shared_names(&mine, &others).is_empty());
    }

    /// A rolling deploy that adds an operation shares the others.
    #[test]
    fn a_deploy_that_adds_an_operation_is_not_warned_about() {
        let mine = [
            handler("account", "deposit", OperationMode::Exclusive),
            handler("account", "close", OperationMode::Exclusive),
        ];
        let others = [other("v1", "account", "deposit", OperationMode::Exclusive)];
        assert!(mode_conflict(&mine, &others).is_none());
        assert!(shared_names(&mine, &others).is_empty());
    }

    #[test]
    fn a_service_with_none_of_the_same_operations_is_warned_about_once() {
        let mine = [
            handler("account", "deposit", OperationMode::Exclusive),
            handler("account", "withdraw", OperationMode::Exclusive),
            handler("cart", "add", OperationMode::Exclusive),
        ];
        let others = [
            other("java", "account", "credit", OperationMode::Exclusive),
            other("java", "account", "debit", OperationMode::Exclusive),
            other("v1", "cart", "add", OperationMode::Exclusive),
        ];
        let warnings = shared_names(&mine, &others);
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert_eq!(warnings[0].code, ACTOR_NAME_SHARED);
        assert_eq!(warnings[0].actor_name, "account");
        assert_eq!(warnings[0].other_service_id, "java");
        assert!(warnings[0].message.contains("credit, debit"));
    }
}
