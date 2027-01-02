//! A worker's messages, as Postgres can keep what they say.
//!
//! What a worker reports is kept: in the journal, the run's and the task's
//! rows, the answers waiting for callers. Postgres keeps no NUL character in
//! `text` or `jsonb`, and refuses a whole statement with one anywhere in it,
//! so a report with one could never be applied, and the worker would send it
//! again for good. Text from a worker may well hold one, taken from whatever
//! the workflow was given. So every string in what a worker reports is made
//! storable ([`orcher_common::storable`]) as the engine receives it, before
//! anything reads it.
//!
//! Only what is text to read is changed: messages, stack traces, types,
//! labels, identities. Names and ids (of runs, tasks, timers, queues,
//! updates) are left as they are, since changing one could make it another's;
//! one Postgres cannot keep is refused ([`unstorable`]). Payloads are the
//! workflow's data and are never changed either: one that holds a NUL as JSON
//! fails its run or task once, for good, saying why.
//!
//! Each message is taken apart field by field, with no `..`: a field added
//! to one of them does not compile here until it is considered.

use orcher_common::storable;
use orcher_proto::orcher::v1::{
    command, query_result, update_result, AppendRunStreamRequest,
    CancelChildWorkflowCommandAttributes, CancelTaskExecutionRequest, CancelTimerCommandAttributes,
    CancelWorkflowCommandAttributes, Command, CompleteTaskExecutionRequest,
    CompleteWorkflowCommandAttributes, CompleteWorkflowExecutionRequest, FailTaskExecutionRequest,
    FailWorkflowCommandAttributes, FailWorkflowExecutionRequest, Failure,
    QueryChildWorkflowCommandAttributes, QueryResult, RecordPatchCommandAttributes,
    RecordStepResultCommandAttributes, RequestCancellationCommandAttributes,
    RespondUpdateTaskRequest, RestartFreshCommandAttributes, RetryPolicy, RunStreamAppend,
    ScheduleTaskCommandAttributes, SendEventCommandAttributes, StartChildWorkflowCommandAttributes,
    StartTimerCommandAttributes, TaskUsage, UpdateResult, UpsertLabelsCommandAttributes,
};
use std::collections::HashMap;

fn text(s: &mut String) {
    if let std::borrow::Cow::Owned(kept) = storable::text(s) {
        *s = kept;
    }
}

fn texts(list: &mut [String]) {
    list.iter_mut().for_each(text);
}

fn string_map(map: &mut HashMap<String, String>) {
    if map
        .iter()
        .any(|(k, v)| k.contains('\0') || v.contains('\0'))
    {
        *map = std::mem::take(map)
            .into_iter()
            .map(|(mut k, mut v)| {
                text(&mut k);
                text(&mut v);
                (k, v)
            })
            .collect();
    }
}

/// `failure`, its causes included, as Postgres can keep it.
pub fn failure(failure: &mut Failure) {
    let Failure {
        message,
        source,
        stack_trace,
        cause,
        failure_type,
        details: _,
        non_retryable: _,
    } = failure;
    text(message);
    text(source);
    text(stack_trace);
    text(failure_type);
    if let Some(cause) = cause {
        self::failure(cause);
    }
}

fn retry_policy(policy: &mut RetryPolicy) {
    let RetryPolicy {
        initial_interval: _,
        backoff_coefficient: _,
        maximum_interval: _,
        maximum_attempts: _,
        non_retryable_error_types,
    } = policy;
    texts(non_retryable_error_types);
}

#[allow(deprecated)] // cost_micro_usd: still sent by older workers.
fn usage(usage: &mut TaskUsage) {
    let TaskUsage {
        input_tokens: _,
        output_tokens: _,
        finish_reason,
        cost_micros: _,
        currency,
        cost_micro_usd: _,
    } = usage;
    text(finish_reason);
    text(currency);
}

fn command(command: &mut Command) {
    let Command {
        command_type: _,
        attributes,
    } = command;
    let Some(attributes) = attributes else {
        return;
    };
    use command::Attributes as A;
    match attributes {
        A::ScheduleTask(ScheduleTaskCommandAttributes {
            task_id: _,
            task_type: _,
            task_queue: _,
            input: _,
            schedule_to_start_timeout: _,
            start_to_close_timeout: _,
            heartbeat_timeout: _,
            retry_policy: policy,
            headers: _,
            priority: _,
            // An id and a number.
            rate_limit: _,
        }) => {
            if let Some(policy) = policy {
                retry_policy(policy);
            }
        }
        A::StartTimer(StartTimerCommandAttributes {
            timer_id: _,
            start_to_fire_timeout: _,
        }) => {}
        A::CancelTimer(CancelTimerCommandAttributes { timer_id: _ }) => {}
        A::CompleteWorkflow(_) | A::CancelWorkflow(_) | A::RequestCancelTask(_) => {}
        A::FailWorkflow(FailWorkflowCommandAttributes { failure: f }) => {
            if let Some(f) = f {
                failure(f);
            }
        }
        A::RestartFresh(RestartFreshCommandAttributes {
            workflow_type: _,
            task_queue: _,
            input: _,
            execution_timeout: _,
            run_timeout: _,
            task_timeout: _,
            retry_policy: policy,
            annotations,
            labels,
        }) => {
            if let Some(policy) = policy {
                retry_policy(policy);
            }
            string_map(annotations);
            string_map(labels);
        }
        A::StartChildWorkflow(StartChildWorkflowCommandAttributes {
            workflow_id: _,
            workflow_type: _,
            task_queue: _,
            input: _,
            execution_timeout: _,
            run_timeout: _,
            task_timeout: _,
            orphan_policy: _,
            retry_policy: policy,
            namespace: _,
            annotations,
            labels,
            priority: _,
            fairness_key: _,
            fairness_weight: _,
        }) => {
            if let Some(policy) = policy {
                retry_policy(policy);
            }
            string_map(annotations);
            string_map(labels);
        }
        A::CancelChildWorkflow(CancelChildWorkflowCommandAttributes {
            workflow_id: _,
            run_id: _,
        }) => {}
        A::SendEvent(SendEventCommandAttributes {
            workflow_id: _,
            run_id: _,
            event_name: _,
            payload: _,
            headers: _,
            step_id: _,
        }) => {}
        A::RequestCancellation(RequestCancellationCommandAttributes { reason }) => text(reason),
        A::QueryChildWorkflow(QueryChildWorkflowCommandAttributes {
            workflow_id: _,
            run_id: _,
            query_type: _,
            query_args: _,
        }) => {}
        A::RecordStepResult(RecordStepResultCommandAttributes {
            step_name: _,
            step_type: _,
            result: _,
            failure: f,
            execution_attempt: _,
        }) => {
            if let Some(f) = f {
                failure(f);
            }
        }
        A::UpsertLabels(UpsertLabelsCommandAttributes { labels }) => string_map(labels),
        A::RecordPatch(RecordPatchCommandAttributes { patch_id: _ }) => {}
    }
}

/// `answer`, an update's, as Postgres can keep it.
pub fn update_answer(answer: &mut UpdateResult) {
    let UpdateResult {
        update_id: _,
        result_type: _,
        result,
    } = answer;
    if let Some(update_result::Result::ErrorMessage(message)) = result {
        text(message);
    }
}

fn query_answer(answer: &mut QueryResult) {
    let QueryResult {
        query_id: _,
        result_type: _,
        result,
    } = answer;
    if let Some(query_result::Result::ErrorMessage(message)) = result {
        text(message);
    }
}

/// A workflow activation's completion, as Postgres can keep it.
pub fn workflow_completion(completion: &mut CompleteWorkflowExecutionRequest) {
    let CompleteWorkflowExecutionRequest {
        workflow_id: _,
        execution_id: _,
        namespace: _,
        identity,
        task_token: _,
        commands,
        query_results,
        force_new_execution_step: _,
        binary_checksum: _,
        stream_entry_id: _,
        update_results,
        eager_task_capabilities: _,
        protocol_version: _,
        eager_task_slots: _,
        worker_instance_id: _,
    } = completion;
    text(identity);
    commands.iter_mut().for_each(command);
    query_results.iter_mut().for_each(query_answer);
    update_results.iter_mut().for_each(update_answer);
}

/// Answers to updates, as Postgres can keep them.
pub fn update_answers(answers: &mut RespondUpdateTaskRequest) {
    let RespondUpdateTaskRequest {
        task_token: _,
        namespace: _,
        update_results,
    } = answers;
    update_results.iter_mut().for_each(update_answer);
}

/// A task attempt's failure, as Postgres can keep it.
pub fn task_failure(report: &mut FailTaskExecutionRequest) {
    let FailTaskExecutionRequest {
        task_token: _,
        namespace: _,
        identity,
        failure: f,
        rate_limit_used_cost: _,
        rate_limited_for: _,
        usage: u,
    } = report;
    text(identity);
    if let Some(f) = f {
        failure(f);
    }
    if let Some(u) = u {
        usage(u);
    }
}

/// A task attempt's result, as Postgres can keep what it says of itself.
pub fn task_completion(report: &mut CompleteTaskExecutionRequest) {
    let CompleteTaskExecutionRequest {
        task_token: _,
        namespace: _,
        identity,
        result: _,
        rate_limit_used_cost: _,
        usage: u,
    } = report;
    text(identity);
    if let Some(u) = u {
        usage(u);
    }
}

/// A workflow's failure reported on its own, as Postgres can keep it.
pub fn workflow_failure(report: &mut FailWorkflowExecutionRequest) {
    let FailWorkflowExecutionRequest {
        workflow_id: _,
        execution_id: _,
        namespace: _,
        identity,
        task_token: _,
        failure: f,
        binary_checksum: _,
        protocol_version: _,
    } = report;
    text(identity);
    if let Some(f) = f {
        failure(f);
    }
}

/// A task attempt's cancellation, as Postgres can keep it.
pub fn task_cancellation(report: &mut CancelTaskExecutionRequest) {
    let CancelTaskExecutionRequest {
        task_token: _,
        namespace: _,
        identity,
        details: _,
    } = report;
    text(identity);
}

/// What a run appends to its streams, as Postgres can keep what it names.
pub fn stream_appends(report: &mut AppendRunStreamRequest) {
    let AppendRunStreamRequest {
        namespace: _,
        identity,
        task_token: _,
        appends,
        actor: _,
    } = report;
    text(identity);
    for RunStreamAppend {
        stream: _,
        sequence: _,
        data: _,
    } in appends
    {}
}

/// Why `completion` cannot be kept as the worker sent it, if it cannot: a
/// name or id with a NUL in it, or a payload holding one as JSON. Neither is
/// changed, since a changed id could be another's and a changed payload is
/// not what the workflow made: the run is failed instead, for good, as the
/// same code would make the same again.
pub fn unstorable(completion: &CompleteWorkflowExecutionRequest) -> Option<String> {
    completion
        .commands
        .iter()
        .find_map(unstorable_in)
        .map(|what| {
            let holds = if what.ends_with("headers") {
                "hold"
            } else {
                "holds"
            };
            format!(
                "the workflow's {what} {holds} a NUL character (\\u0000), which cannot be stored; \
                 the run is failed rather than retried, as the same code would send it again"
            )
        })
}

fn has_nul(s: &str) -> bool {
    s.contains('\0')
}

/// Whether a payload the engine keeps only if it is JSON (kept as bytes
/// otherwise) holds a NUL as JSON.
fn payload_has_nul(payload: &[u8]) -> bool {
    storable::json_holds_nul(payload)
}

/// Whether a payload the engine keeps as a value, JSON or else its text
/// ([`result_value`](crate::workflows::journal::result_value)), holds a NUL
/// there: as JSON, or as a raw NUL byte in bytes that are not JSON.
///
/// Read without building the value, as the payload can be megabytes: JSON
/// never holds a raw NUL byte, so bytes with one are not JSON and keep it in
/// their text; JSON holds a NUL only as `\u0000`, which
/// [`json_holds_nul`](storable::json_holds_nul) looks for first.
pub fn value_has_nul(payload: &[u8]) -> bool {
    payload.contains(&0) || storable::json_holds_nul(payload)
}

/// Whether a header name holds a NUL. Header values are kept as bytes.
fn header_names_have_nul(headers: &HashMap<String, Vec<u8>>) -> bool {
    headers.keys().any(|key| has_nul(key))
}

/// Whether a task's headers hold a NUL where they are read: in a name, or in
/// the LLM call it reports, which its step shows.
fn task_headers_have_nul(headers: &HashMap<String, Vec<u8>>) -> bool {
    header_names_have_nul(headers)
        || crate::workflows::journal::agent_view::llm_from_headers(headers)
            .is_some_and(|llm| storable::holds_nul(&llm))
}

/// What in `command` cannot be kept as it is, if anything.
fn unstorable_in(command: &Command) -> Option<&'static str> {
    let Command {
        command_type: _,
        attributes,
    } = command;
    use command::Attributes as A;
    let first = |checks: &[(bool, &'static str)]| {
        checks.iter().find(|(bad, _)| *bad).map(|(_, what)| *what)
    };
    match attributes.as_ref()? {
        A::ScheduleTask(ScheduleTaskCommandAttributes {
            task_id,
            task_type,
            task_queue,
            input,
            schedule_to_start_timeout: _,
            start_to_close_timeout: _,
            heartbeat_timeout: _,
            retry_policy: _,
            headers,
            priority: _,
            rate_limit,
        }) => first(&[
            (has_nul(task_id), "task id"),
            (has_nul(task_type), "task type"),
            (has_nul(task_queue), "task queue"),
            (value_has_nul(input), "task input"),
            (task_headers_have_nul(headers), "task headers"),
            (
                rate_limit.as_ref().is_some_and(|r| has_nul(&r.key)),
                "rate limit key",
            ),
        ]),
        A::StartTimer(StartTimerCommandAttributes {
            timer_id,
            start_to_fire_timeout: _,
        }) => first(&[(has_nul(timer_id), "timer id")]),
        A::CancelTimer(CancelTimerCommandAttributes { timer_id }) => {
            first(&[(has_nul(timer_id), "timer id")])
        }
        A::CompleteWorkflow(CompleteWorkflowCommandAttributes { result }) => {
            first(&[(payload_has_nul(result), "result")])
        }
        A::FailWorkflow(_) => None,
        // Its details are journaled as bytes; the reason read from them is
        // the workflow's text, made storable where it is read.
        A::CancelWorkflow(CancelWorkflowCommandAttributes { details: _ }) => None,
        A::RestartFresh(RestartFreshCommandAttributes {
            workflow_type,
            task_queue,
            input,
            execution_timeout: _,
            run_timeout: _,
            task_timeout: _,
            retry_policy: _,
            annotations: _,
            labels: _,
        }) => first(&[
            (has_nul(workflow_type), "workflow type"),
            (has_nul(task_queue), "task queue"),
            (payload_has_nul(input), "input"),
        ]),
        A::RequestCancelTask(_) => None,
        A::StartChildWorkflow(StartChildWorkflowCommandAttributes {
            workflow_id,
            workflow_type,
            task_queue,
            input,
            execution_timeout: _,
            run_timeout: _,
            task_timeout: _,
            orphan_policy: _,
            retry_policy: _,
            namespace,
            annotations: _,
            labels: _,
            priority: _,
            fairness_key,
            fairness_weight: _,
        }) => first(&[
            (has_nul(workflow_id), "child workflow id"),
            (has_nul(workflow_type), "child workflow type"),
            (has_nul(task_queue), "child task queue"),
            (payload_has_nul(input), "child input"),
            (has_nul(namespace), "child namespace"),
            (has_nul(fairness_key), "child fairness key"),
        ]),
        A::CancelChildWorkflow(CancelChildWorkflowCommandAttributes {
            workflow_id,
            run_id,
        }) => first(&[
            (has_nul(workflow_id), "child workflow id"),
            (has_nul(run_id), "child run id"),
        ]),
        A::SendEvent(SendEventCommandAttributes {
            workflow_id,
            run_id,
            event_name,
            // Kept as bytes; its headers are not kept.
            payload: _,
            headers: _,
            step_id,
        }) => first(&[
            (has_nul(workflow_id), "event's workflow id"),
            (has_nul(run_id), "event's run id"),
            (has_nul(event_name), "event name"),
            (has_nul(step_id), "step id"),
        ]),
        A::RequestCancellation(_) => None,
        A::QueryChildWorkflow(QueryChildWorkflowCommandAttributes {
            workflow_id,
            run_id,
            query_type,
            // Kept as bytes.
            query_args: _,
        }) => first(&[
            (has_nul(workflow_id), "child workflow id"),
            (has_nul(run_id), "child run id"),
            (has_nul(query_type), "query type"),
        ]),
        A::RecordStepResult(RecordStepResultCommandAttributes {
            step_name,
            step_type: _,
            result,
            failure: _,
            execution_attempt: _,
        }) => first(&[
            (has_nul(step_name), "step name"),
            (payload_has_nul(result), "step result"),
        ]),
        A::UpsertLabels(_) => None,
        A::RecordPatch(RecordPatchCommandAttributes { patch_id }) => {
            first(&[(has_nul(patch_id), "patch id")])
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The NUL check reads the bytes without building the value, and finds
    /// exactly what a look in the value finds.
    #[test]
    fn a_nul_is_found_in_a_value_as_in_the_bytes() {
        let by_value =
            |p: &[u8]| storable::holds_nul(&crate::workflows::journal::result_value(p));
        let cases: &[&[u8]] = &[
            b"",
            b"{}",
            br#""plain""#,
            br#"{"x":"a\u0000b"}"#,
            br#"{"x":"a\\u0000b"}"#,
            br#"{"k\u0000":1}"#,
            br#"["\u0000"]"#,
            b"not json",
            br"not json \u0000",
            b"a\0b",
            b"{\"x\":\"a\0b\"}",
            b"\xff\xfe\0",
            b"\xff\xfe",
            br#"{"x":"\u0000"#,
            br#""\ud800\u0000""#,
        ];
        for case in cases {
            assert_eq!(
                value_has_nul(case),
                by_value(case),
                "{:?}",
                String::from_utf8_lossy(case)
            );
        }
    }

    #[test]
    fn every_string_of_a_completion_is_made_storable() {
        let mut completion = CompleteWorkflowExecutionRequest {
            identity: "w\0".into(),
            commands: vec![
                Command {
                    attributes: Some(command::Attributes::FailWorkflow(
                        FailWorkflowCommandAttributes {
                            failure: Some(Failure {
                                message: "m\0".into(),
                                cause: Some(Box::new(Failure {
                                    stack_trace: "s\0".into(),
                                    ..Default::default()
                                })),
                                ..Default::default()
                            }),
                        },
                    )),
                    ..Default::default()
                },
                Command {
                    attributes: Some(command::Attributes::UpsertLabels(
                        UpsertLabelsCommandAttributes {
                            labels: [("k\0".to_string(), "v\0".to_string())].into(),
                        },
                    )),
                    ..Default::default()
                },
            ],
            update_results: vec![UpdateResult {
                result: Some(update_result::Result::ErrorMessage("u\0".into())),
                ..Default::default()
            }],
            ..Default::default()
        };
        workflow_completion(&mut completion);
        let r = '\u{FFFD}';
        assert_eq!(completion.identity, format!("w{r}"));
        let Some(command::Attributes::FailWorkflow(fail)) = &completion.commands[0].attributes
        else {
            panic!()
        };
        let f = fail.failure.as_ref().unwrap();
        assert_eq!(f.message, format!("m{r}"));
        assert_eq!(f.cause.as_ref().unwrap().stack_trace, format!("s{r}"));
        let Some(command::Attributes::UpsertLabels(labels)) = &completion.commands[1].attributes
        else {
            panic!()
        };
        assert_eq!(labels.labels[&format!("k{r}")], format!("v{r}"));
        assert_eq!(
            completion.update_results[0].result,
            Some(update_result::Result::ErrorMessage(format!("u{r}")))
        );
    }
}
