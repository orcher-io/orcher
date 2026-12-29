//! Live query dispatch infrastructure for querying running workflows.
//!
//! The registry is shared between `WorkflowService` (which receives
//! `QueryWorkflow` requests from clients) and `ExecutionService` (which
//! attaches queries to poll responses and receives results from workers).
//! See [`pending_answers`](super::pending_answers).

use orcher_proto::orcher::v1::{QueryRequest, QueryResult};
use std::sync::Arc;

use super::pending_answers::PendingAnswers;

/// Queries waiting for a worker, by run and query id.
pub type PendingQueryRegistry = Arc<PendingAnswers<QueryRequest, QueryResult>>;

/// Create a new empty pending query registry.
pub fn new_pending_query_registry() -> PendingQueryRegistry {
    Arc::new(PendingAnswers::default())
}

/// What became of a query waiting on this engine that activation `carried`,
/// handed out here, carried; see [`query_carried_elsewhere`].
pub enum QueryCarried {
    /// The activation is out still.
    Out,
    /// Answered by its worker, the answer kept for this engine.
    Answered(QueryResult),
    /// Its activation is over and brought no answer: a query changes
    /// nothing, so it can go out again.
    Again,
}

/// What became of the query `query_id` of the run `execution_id` that
/// activation `carried` carried, as
/// [`update_carried_elsewhere`](super::update_dispatch::update_carried_elsewhere)
/// tells for an update.
pub async fn query_carried_elsewhere(
    runs: &orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository,
    execution_id: &str,
    query_id: &str,
    carried: i64,
) -> orcher_common::error::OrcherResult<QueryCarried> {
    use orcher_storage::repositories::domains::workflow_execution::{
        KeptAnswer, ANSWER_KIND_QUERY,
    };
    let kept = || async {
        Ok::<_, orcher_common::error::OrcherError>(
            match runs
                .take_saved_answer(execution_id, ANSWER_KIND_QUERY, query_id)
                .await?
            {
                Some(KeptAnswer::Answer(encoded)) => {
                    use prost::Message;
                    QueryResult::decode(encoded.as_slice())
                        .ok()
                        .map(QueryCarried::Answered)
                }
                _ => None,
            },
        )
    };
    if let Some(found) = kept().await? {
        return Ok(found);
    }
    match runs.activation_settled(execution_id, carried).await? {
        Some(settled) if settled.over => Ok(kept().await?.unwrap_or(QueryCarried::Again)),
        _ => Ok(QueryCarried::Out),
    }
}

/// As [`settle_update_carried`](super::update_dispatch::settle_update_carried),
/// for a query.
pub async fn settle_query_carried(
    registry: &PendingQueryRegistry,
    runs: &orcher_storage::repositories::domains::workflow_execution::WorkflowExecutionRepository,
    execution_id: &str,
    query_id: &str,
    carried: i64,
) -> super::update_dispatch::Settle {
    use super::update_dispatch::Settle;
    match query_carried_elsewhere(runs, execution_id, query_id, carried).await {
        Ok(QueryCarried::Out) => Settle::Waiting,
        Ok(QueryCarried::Answered(result)) => {
            if let Some(answering) = registry.answer(execution_id, query_id) {
                answering.deliver(result);
            }
            Settle::Settled
        }
        Ok(QueryCarried::Again) => Settle::Again,
        Err(e) => {
            tracing::warn!(query_id = %query_id, error = %e, "Could not tell what became of a query sent out");
            Settle::Waiting
        }
    }
}
