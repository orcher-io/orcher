//! How ListWorkflows and SearchWorkflows page through runs: the order a
//! request asks for, the stored statuses a status filter means, and the page
//! token that carries a listing from one page to the next.

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use orcher_common::types::time::Timestamptz;
use orcher_proto::orcher::v1::{ListWorkflowsSortOrder, WorkflowExecutionStatus};
use orcher_proto::tonic::Status;
use orcher_storage::repositories::domains::workflow_execution::{ListCursor, ListOrder};
use orcher_storage::schema::types::execution::WorkflowExecution;

/// The order `sort_order` asks for. Start time is when the run was started
/// (`submitted_at`), which is what a listing has always been sorted by;
/// unspecified is newest first.
pub(super) fn order_of(sort_order: i32) -> ListOrder {
    match ListWorkflowsSortOrder::try_from(sort_order) {
        Ok(ListWorkflowsSortOrder::StartTimeAsc) => ListOrder::SubmittedAsc,
        Ok(ListWorkflowsSortOrder::CloseTimeAsc) => ListOrder::ClosedAsc,
        Ok(ListWorkflowsSortOrder::CloseTimeDesc) => ListOrder::ClosedDesc,
        _ => ListOrder::SubmittedDesc,
    }
}

/// The stored statuses a run is reported in `status` for: the inverse of
/// the reporting conversion, so a filter keeps exactly the runs a listing
/// would show with that status. Unspecified means none.
pub(super) fn stored_statuses(status: WorkflowExecutionStatus) -> &'static [&'static str] {
    match status {
        WorkflowExecutionStatus::Unspecified => &[],
        WorkflowExecutionStatus::Running => &["running", "claimed", "executing", "queued"],
        WorkflowExecutionStatus::Completed => &["completed", "success"],
        WorkflowExecutionStatus::Failed => &["failed", "error"],
        WorkflowExecutionStatus::Canceled => &["canceled", "cancelled"],
        WorkflowExecutionStatus::Terminated => &["terminated"],
        WorkflowExecutionStatus::RestartedFresh => &["restarted_fresh"],
        WorkflowExecutionStatus::TimedOut => &["timed_out", "timeout"],
        WorkflowExecutionStatus::Reset => &["reset"],
        WorkflowExecutionStatus::Pending => &["pending"],
    }
}

/// The stored statuses any of `filter` means; empty keeps every status.
pub(super) fn stored_statuses_of(filter: &[i32]) -> Vec<String> {
    let mut statuses: Vec<String> = filter
        .iter()
        .filter_map(|status| WorkflowExecutionStatus::try_from(*status).ok())
        .flat_map(|status| stored_statuses(status).iter().map(|s| s.to_string()))
        .collect();
    statuses.sort();
    statuses.dedup();
    statuses
}

/// `time` as a timestamp, refusing one that isn't a time.
pub(super) fn timestamp_of(
    time: &orcher_proto::prost_types::Timestamp,
    field: &str,
) -> Result<Timestamptz, Status> {
    let nanos = u32::try_from(time.nanos)
        .ok()
        .filter(|nanos| *nanos < 1_000_000_000);
    nanos
        .and_then(|nanos| {
            time.seconds
                .checked_mul(1_000_000)?
                .checked_add(i64::from(nanos / 1_000))
        })
        .and_then(Timestamptz::from_microsecond)
        .ok_or_else(|| Status::invalid_argument(format!("{field} is not a valid time")))
}

fn order_code(order: ListOrder) -> u8 {
    match order {
        ListOrder::SubmittedDesc => 0,
        ListOrder::SubmittedAsc => 1,
        ListOrder::ClosedAsc => 2,
        ListOrder::ClosedDesc => 3,
    }
}

/// The token for the page after `last`, the last run of a page listed in
/// `order`: base64 of `{"o":<order>,"us":<key in microseconds, or null>,
/// "e":"<execution id>"}`. Microseconds, as Postgres keeps them, so runs a
/// millisecond apart are neither skipped nor repeated.
pub(super) fn page_token(order: ListOrder, last: &WorkflowExecution) -> Vec<u8> {
    let token = serde_json::json!({
        "o": order_code(order),
        "us": order.key_of(last).map(|key| key.timestamp_micros()),
        "e": last.execution_id,
    });
    STANDARD.encode(token.to_string()).into_bytes()
}

/// Where the page `token` asks for starts, in `order`. A token from a
/// listing in another order is refused: its position means nothing in this
/// one. A token from before the order was carried (`{"ms":..,"e":..}`) was
/// made newest first.
pub(super) fn cursor_of(token: &[u8], order: ListOrder) -> Result<Option<ListCursor>, Status> {
    if token.is_empty() {
        return Ok(None);
    }
    let invalid = || Status::invalid_argument("next_page_token is not a page token");
    let json = STANDARD.decode(token).map_err(|_| invalid())?;
    let token: serde_json::Value = serde_json::from_slice(&json).map_err(|_| invalid())?;
    let execution_id = token
        .get("e")
        .and_then(|e| e.as_str())
        .ok_or_else(invalid)?
        .to_string();

    let (token_order, key) = match token.get("o") {
        Some(code) => {
            let code = code.as_u64().ok_or_else(invalid)?;
            let token_order = [
                ListOrder::SubmittedDesc,
                ListOrder::SubmittedAsc,
                ListOrder::ClosedAsc,
                ListOrder::ClosedDesc,
            ]
            .into_iter()
            .find(|order| u64::from(order_code(*order)) == code)
            .ok_or_else(invalid)?;
            let key = match token.get("us") {
                None | Some(serde_json::Value::Null) => None,
                Some(us) => Some(
                    us.as_i64()
                        .and_then(Timestamptz::from_microsecond)
                        .ok_or_else(invalid)?,
                ),
            };
            (token_order, key)
        }
        None => {
            let ms = token
                .get("ms")
                .and_then(|ms| ms.as_i64())
                .ok_or_else(invalid)?;
            let key = Timestamptz::from_millisecond(ms).ok_or_else(invalid)?;
            (ListOrder::SubmittedDesc, Some(key))
        }
    };
    if token_order != order {
        return Err(Status::invalid_argument(
            "next_page_token is from a listing in another sort_order; \
             ask for the first page again",
        ));
    }
    // Only a close-time order has runs without a key.
    if key.is_none() && matches!(order, ListOrder::SubmittedAsc | ListOrder::SubmittedDesc) {
        return Err(invalid());
    }
    Ok(Some(ListCursor { key, execution_id }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(execution_id: &str, completed_at: Option<Timestamptz>) -> WorkflowExecution {
        let mut run = WorkflowExecution::new(
            "orders".to_string(),
            "1.0".to_string(),
            "default".to_string(),
            serde_json::Value::Null,
        );
        run.execution_id = execution_id.to_string();
        run.submitted_at = Timestamptz::from_microsecond(1_700_000_000_123_456).unwrap();
        run.completed_at = completed_at;
        run
    }

    /// A token carries the listing's order and the last run's key to the
    /// microsecond.
    #[test]
    fn a_token_comes_back_as_its_cursor() {
        let last = run("exec-1", None);
        let token = page_token(ListOrder::SubmittedAsc, &last);
        assert_eq!(
            cursor_of(&token, ListOrder::SubmittedAsc).unwrap(),
            Some(ListCursor {
                key: Some(last.submitted_at),
                execution_id: "exec-1".to_string()
            })
        );
    }

    /// An open run listed by close time has no key, and its token says so.
    #[test]
    fn an_open_run_listed_by_close_time_has_no_key() {
        let token = page_token(ListOrder::ClosedDesc, &run("exec-2", None));
        assert_eq!(
            cursor_of(&token, ListOrder::ClosedDesc).unwrap(),
            Some(ListCursor {
                key: None,
                execution_id: "exec-2".to_string()
            })
        );
    }

    /// A token used with another sort order is refused, not misread.
    #[test]
    fn a_token_of_another_order_is_refused() {
        let token = page_token(ListOrder::SubmittedDesc, &run("exec-3", None));
        let refused = cursor_of(&token, ListOrder::ClosedAsc).unwrap_err();
        assert_eq!(refused.code(), orcher_proto::tonic::Code::InvalidArgument);
    }

    /// A token made before the order was carried still reads, newest first.
    #[test]
    fn an_older_token_reads_newest_first() {
        let token = STANDARD
            .encode(r#"{"ms":1700000000123,"e":"exec-4"}"#)
            .into_bytes();
        let cursor = cursor_of(&token, ListOrder::SubmittedDesc)
            .unwrap()
            .unwrap();
        assert_eq!(cursor.execution_id, "exec-4");
        assert_eq!(cursor.key.unwrap().timestamp_millis(), 1_700_000_000_123);
        assert!(cursor_of(&token, ListOrder::SubmittedAsc).is_err());
    }

    /// No token is the first page; a token that isn't one is refused.
    #[test]
    fn no_token_and_a_garbled_one() {
        assert_eq!(cursor_of(b"", ListOrder::SubmittedDesc).unwrap(), None);
        assert!(cursor_of(b"not base64!", ListOrder::SubmittedDesc).is_err());
    }

    /// Every status in a filter counts, each as every stored status it is
    /// reported for.
    #[test]
    fn every_status_in_a_filter_counts() {
        let filter = [
            WorkflowExecutionStatus::Failed as i32,
            WorkflowExecutionStatus::TimedOut as i32,
            WorkflowExecutionStatus::Unspecified as i32,
        ];
        assert_eq!(
            stored_statuses_of(&filter),
            ["error", "failed", "timed_out", "timeout"]
        );
        assert!(stored_statuses_of(&[]).is_empty());
    }

    /// The sort orders a request can name.
    #[test]
    fn sort_orders() {
        assert_eq!(order_of(0), ListOrder::SubmittedDesc);
        assert_eq!(order_of(1), ListOrder::SubmittedAsc);
        assert_eq!(order_of(2), ListOrder::SubmittedDesc);
        assert_eq!(order_of(3), ListOrder::ClosedAsc);
        assert_eq!(order_of(4), ListOrder::ClosedDesc);
        assert_eq!(order_of(99), ListOrder::SubmittedDesc);
    }
}
