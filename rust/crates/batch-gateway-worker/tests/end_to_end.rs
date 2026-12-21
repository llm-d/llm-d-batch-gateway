//! Batches run end to end: the default Batch service creates them, Rust
//! batch workers process them through the Go llm-d-async worker v1.1.0
//! against a vllm-vcr inference server, and the tests read the output and
//! error files back through the Files service.
//!
//! One test starts every container once and runs every scenario against
//! it concurrently: each scenario has its own batches table and result
//! route, and all share the request queue, the Go workers and the inference
//! server. The Redis transport runs every scenario; the SQL transport runs
//! the happy path, prefix-grouped dispatch and a few others.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use batch_gateway_core::{
    batches::{
        headers::PassThroughHeaders,
        ledger::{BatchLedger as _, BatchRequestId, LineSpan, NewLine, PrefixHash},
        model::{BatchInfo, BatchStatus, RequestCounts},
        service::BatchService as _,
    },
    compat::Compat,
    files::{
        contracts::FilePurpose,
        service::{FileService as _, FileServiceError, NewFileContent},
    },
    trace_context::TraceContext,
};
use batch_gateway_worker::{
    gc::{OrphanSweep, WorkerGc},
    spill::SpillStore,
};
use bytes::Bytes;
use common::{
    Gateway, MODEL, OBJECTIVE, Recorder, Scenario, TENANT, TRACEPARENT, TRACESTATE, Transport,
    chat, chat_for, line, one_line, wait_for,
};
use futures::StreamExt as _;
use object_store::{ObjectStoreExt as _, path::Path};
use sqlx::AssertSqlSafe;

const WAIT: Duration = Duration::from_secs(120);

/// Check every line of a completed batch: output in input order, request
/// bodies forwarded byte for byte, response bodies as the server sent them.
async fn assert_outputs(
    scenario: &Scenario<'_>,
    recorder: &Recorder,
    batch: &BatchInfo,
    bodies: &[(String, String)],
) {
    let output = scenario
        .gateway
        .read_lines(batch.output_file_id.as_ref().unwrap())
        .await;
    assert_eq!(
        output
            .iter()
            .map(|l| l.custom_id.as_str())
            .collect::<Vec<_>>(),
        bodies.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(),
        "{}: one output line per request, in input order",
        scenario.name
    );
    for (out, (custom_id, body)) in output.iter().zip(bodies) {
        assert_eq!(
            out.id,
            BatchRequestId::derive(&batch.id, custom_id).as_str()
        );
        assert!(out.error.is_none());
        let response = out.response.as_ref().unwrap();
        assert_eq!(response.status_code, 200);
        assert!(!response.request_id.is_empty());
        let exchanges = recorder.for_body(body.as_bytes());
        assert!(
            !exchanges.is_empty(),
            "{}: {custom_id} was forwarded byte for byte",
            scenario.name
        );
        let upstream: Vec<String> = exchanges
            .iter()
            .filter_map(|exchange| exchange.response_body.as_deref().map(one_line))
            .collect();
        assert!(
            upstream.contains(&response.body.get().to_owned()),
            "{}: {custom_id} body {} is not one the server sent: {upstream:?}",
            scenario.name,
            response.body.get()
        );
        let completion: serde_json::Value = serde_json::from_str(response.body.get()).unwrap();
        assert_eq!(completion["object"], "chat.completion");
    }
}

/// A chat request body for the served model that starts with the system
/// prompt `system`.
fn system_chat(system: &str, content: &str, max_tokens: u32) -> String {
    format!(
        r#"{{"model": "{MODEL}", "messages": [{{"role": "system", "content": "{system}"}}, {{"role": "user", "content": "{content}"}}], "max_tokens": {max_tokens}, "min_tokens": {max_tokens}, "ignore_eos": true}}"#
    )
}

/// The system prompt of line `i` of a prefix-grouped input: three prompts
/// and none, interleaved.
fn prompt_of(i: usize) -> Option<&'static str> {
    [
        Some("Answer tersely."),
        None,
        Some("Answer formally."),
        Some("Answer in French."),
    ]
    .get(i % 4)
    .copied()
    .flatten()
}

/// Lines with distinct bodies whose system prompts follow [`prompt_of`].
fn prompted_requests(prefix: &str, count: usize, max_tokens: u32) -> Vec<(String, String)> {
    (0..count)
        .map(|i| {
            let content = format!("{prefix} request {i}");
            let body = match prompt_of(i) {
                Some(system) => system_chat(system, &content, max_tokens),
                None => chat(&content, max_tokens),
            };
            (format!("{prefix}-{i}"), body)
        })
        .collect()
}

/// Lines with distinct bodies; `prefix` keeps bodies unique across scenarios.
fn requests(prefix: &str, count: usize, max_tokens: u32) -> Vec<(String, String)> {
    (0..count)
        .map(|i| {
            (
                format!("{prefix}-{i}"),
                chat(&format!("{prefix} request {i}"), max_tokens),
            )
        })
        .collect()
}

/// The processor-compatible metrics of a worker that completed one batch
/// of `bodies` on its first claim: one job, every request timed and its
/// tokens counted from the `usage` the inference server returned.
fn assert_processor_metrics(
    worker: &common::RunningWorker,
    recorder: &Recorder,
    bodies: &[(String, String)],
) {
    let (mut prompt, mut generation) = (0.0, 0.0);
    for (_, body) in bodies {
        let exchanges = recorder.for_body(body.as_bytes());
        assert_eq!(exchanges.len(), 1, "one inference per request");
        let response: serde_json::Value =
            serde_json::from_slice(exchanges[0].response_body.as_deref().unwrap()).unwrap();
        let usage = &response["usage"];
        let tokens = usage["prompt_tokens"].as_f64().unwrap();
        assert!(tokens > 0.0, "{response}");
        prompt += tokens;
        generation += usage["completion_tokens"].as_f64().unwrap();
    }
    let model = [("model", MODEL)];
    for (name, labels, expected) in [
        (
            "jobs_processed_total",
            &[("result", "success"), ("reason", "none")][..],
            1.0,
        ),
        ("jobs_processed_total", &[][..], 1.0),
        ("job_queue_wait_duration_seconds", &[][..], 1.0),
        (
            "job_processing_duration_seconds",
            &[("size_bucket", "100")][..],
            1.0,
        ),
        ("job_processing_duration_seconds", &[][..], 1.0),
        ("batch_job_e2e_latency_seconds", &[][..], 1.0),
        ("batch_cancellation_total", &[][..], 0.0),
        ("total_workers", &[][..], 4.0),
        ("active_workers", &[][..], 0.0),
        ("request_errors_by_model_total", &[][..], 0.0),
        (
            "model_request_execution_duration_seconds",
            &model[..],
            bodies.len() as f64,
        ),
        ("batch_request_prompt_tokens_total", &model[..], prompt),
        (
            "batch_request_generation_tokens_total",
            &model[..],
            generation,
        ),
    ] {
        assert_eq!(worker.value(name, labels), expected, "{name} {labels:?}");
    }
}

fn input(lines: &[(String, String)]) -> String {
    lines
        .iter()
        .map(|(id, body)| line(id, body) + "\n")
        .collect()
}

async fn happy_path(gateway: &Gateway, transport: &Transport, recorder: &Recorder, tag: &str) {
    let scenario = gateway.scenario(&format!("happy_{tag}"), transport).await;
    let worker = scenario.worker().await;
    let bodies = prompted_requests(&format!("happy {tag}"), 6, 8);
    let mut headers = PassThroughHeaders::default();
    headers.insert("X-Batch-Pass", "through-e2e").unwrap();
    headers.insert("X-Not-Allowed", "dropped-e2e").unwrap();
    headers.insert("Transfer-Encoding", "chunked").unwrap();
    headers.insert("Traceparent", "00-forged").unwrap();
    let text = format!("\n{}", input(&bodies)).replace('\n', "\r\n");
    let trace = TraceContext::from_stored(TRACEPARENT, Some(TRACESTATE)).unwrap();
    let created = scenario
        .create_traced(&text, "24h", headers, Some(trace))
        .await;
    let batch = scenario.terminal(&created.id, WAIT).await;
    assert_eq!(batch.status, BatchStatus::Completed, "{batch:?}");
    assert_eq!(
        batch.request_counts,
        RequestCounts {
            total: 6,
            completed: 6,
            failed: 0
        }
    );
    assert!(batch.errors.is_empty());
    assert_eq!(batch.error_file_id, None, "no errors, no error file");
    let at = &batch.timestamps;
    assert!(at.in_progress_at.is_some() && at.finalizing_at >= at.in_progress_at);
    assert!(at.completed_at >= at.finalizing_at);
    assert_outputs(&scenario, recorder, &batch, &bodies).await;

    let output = gateway
        .files
        .retrieve(&gateway.owner, batch.output_file_id.as_ref().unwrap())
        .await
        .unwrap();
    assert_eq!(output.filename, format!("batch_output_{}.jsonl", batch.id));
    assert_eq!(output.purpose.as_str(), "batch_output");
    for (_, body) in &bodies {
        let exchange = &recorder.for_body(body.as_bytes())[0];
        assert_eq!(
            exchange.header("x-batch-pass").as_deref(),
            Some("through-e2e"),
            "pass-through headers reach the server: {}",
            exchange.request_head
        );
        assert_eq!(
            exchange.header("x-not-allowed"),
            None,
            "headers off the allowlist are dropped: {}",
            exchange.request_head
        );
        assert_eq!(
            exchange.header("x-llm-d-inference-objective").as_deref(),
            Some(OBJECTIVE)
        );
        assert_eq!(
            exchange.header("x-llm-d-inference-fairness-id").as_deref(),
            Some(TENANT)
        );
        assert_eq!(
            exchange.header("traceparent").as_deref(),
            Some(TRACEPARENT),
            "the stored trace context reaches the server through an llm-d-async without \
             tracing, replacing any forged value: {}",
            exchange.request_head
        );
        assert_eq!(exchange.header("tracestate").as_deref(), Some(TRACESTATE));
    }
    let (epoch, owner, headers_cleared) = scenario.ownership(&batch.id).await;
    assert_eq!(
        (epoch, owner, headers_cleared),
        (2, None, true),
        "claimed once, then fenced off by the terminal write"
    );
    for state in ["pending", "assigned", "enqueued", "done"] {
        wait_for("the ledger to be deleted", async || {
            scenario.lines_in(&batch.id, state).await == 0
        })
        .await;
    }
    assert_eq!(worker.terminal("completed"), 1);
    assert_processor_metrics(&worker, recorder, &bodies);
    assert_eq!(worker.count("lines_ingested"), 6);
    assert_eq!(worker.count("requests_enqueued"), 6);
    assert_eq!(worker.count("results_recorded"), 6);
    assert_eq!(worker.count("output_files_created"), 1);
    assert_eq!(worker.count("pass_through_headers_dropped"), 3);
    let listener = |name| {
        worker.value(
            "batch_gateway_worker_listener_connected",
            &[("listener", name)],
        )
    };
    assert_eq!(listener("batches"), 1.0);
    let results = match transport {
        Transport::Redis { .. } => 0.0,
        Transport::Sql { .. } => 1.0,
    };
    assert_eq!(listener("results"), results);
    worker.stop().await;
}

/// The ids of the requests queued on `queue`, in submit order: by score on
/// the Redis sorted set, by inserting transaction on the SQL table.
async fn queued_ids(gateway: &Gateway, transport: &Transport, queue: &str) -> Vec<String> {
    match transport {
        Transport::Redis { port } => {
            use redis::AsyncCommands as _;
            let client = redis::Client::open(format!("redis://127.0.0.1:{port}/0")).unwrap();
            let mut conn = client.get_multiplexed_async_connection().await.unwrap();
            let members: Vec<String> = conn.zrange(queue, 0, -1).await.unwrap();
            members
                .iter()
                .map(|member| {
                    let envelope: serde_json::Value = serde_json::from_str(member).unwrap();
                    envelope["data"]["id"].as_str().unwrap().to_owned()
                })
                .collect()
        }
        Transport::Sql { .. } => sqlx::query_scalar(
            "SELECT id FROM async_requests WHERE queue = $1 ORDER BY xmin::text::bigint, ctid",
        )
        .bind(queue)
        .fetch_all(&gateway.pool)
        .await
        .unwrap(),
    }
}

/// Lines reach the queue grouped by system prompt, one line per chunk so
/// each submission is its own transaction: by prompt hash, prompt-less
/// lines last, then input order.
async fn prefix_grouped_dispatch(gateway: &Gateway, transport: &Transport, tag: &str) {
    let mut scenario = gateway.scenario(&format!("prefix_{tag}"), transport).await;
    let queue = scenario.park();
    scenario.config["dispatch"] = serde_json::json!({"chunk_size": 1});
    let bodies = prompted_requests(&format!("prefix {tag}"), 8, 4);
    let worker = scenario.worker().await;
    let batch = scenario
        .create(&input(&bodies), "24h", PassThroughHeaders::default())
        .await;
    let mut order: Vec<(PrefixHash, usize)> = (0..bodies.len())
        .map(|i| (prompt_of(i).map_or(PrefixHash::NONE, PrefixHash::of), i))
        .collect();
    order.sort_unstable();
    let positions: Vec<usize> = order.iter().map(|(_hash, i)| *i).collect();
    assert_ne!(
        positions,
        (0..bodies.len()).collect::<Vec<_>>(),
        "the prompts reorder the input"
    );
    let expected: Vec<String> = positions
        .iter()
        .map(|i| {
            BatchRequestId::derive(&batch.id, &bodies[*i].0)
                .as_str()
                .to_owned()
        })
        .collect();
    let deadline = tokio::time::Instant::now() + WAIT;
    let queued = loop {
        let queued = queued_ids(gateway, transport, &queue).await;
        if queued.len() >= bodies.len() || tokio::time::Instant::now() > deadline {
            break queued;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(queued, expected, "{tag}: submit order");
    worker.stop().await;
}

async fn invalid_input_fails(gateway: &Gateway, transport: &Transport, recorder: &Recorder) {
    let scenario = gateway.scenario("invalid", transport).await;
    let valid = chat("invalid scenario valid line", 4);
    let text = [
        line("ok", &valid),
        "{not json".to_owned(),
        line("ok", &chat("invalid scenario duplicate", 4)),
        line("get", &valid).replace("\"POST\"", "\"GET\""),
        String::new(),
    ]
    .join("\n");
    let created = scenario
        .create(&text, "24h", PassThroughHeaders::default())
        .await;
    let empty = scenario
        .create("\n\n", "24h", PassThroughHeaders::default())
        .await;
    let control_body = chat("invalid scenario control characters", 4);
    let control = scenario
        .create(
            &[
                line("nul\\u0000id", &control_body),
                line(
                    "nul-model",
                    &chat_for("m\\u0000x", "invalid scenario nul model", 4),
                ),
                line("tab\\tid", &control_body),
            ]
            .join("\n"),
            "24h",
            PassThroughHeaders::default(),
        )
        .await;
    let swapped_body = chat("invalid scenario swapped headers", 4);
    let swapped = scenario
        .create(
            &line("swapped", &swapped_body),
            "24h",
            PassThroughHeaders::default(),
        )
        .await;
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE {b} SET pass_through_headers = \
         (SELECT pass_through_headers FROM {b} WHERE id = $2) WHERE id = $1",
        b = scenario.batches.table()
    )))
    .bind(swapped.id.as_str())
    .bind(empty.id.as_str())
    .execute(&gateway.pool)
    .await
    .unwrap();
    let worker = scenario.worker().await;
    let batch = scenario.terminal(&created.id, WAIT).await;
    assert_eq!(batch.status, BatchStatus::Failed);
    assert_eq!(
        batch
            .errors
            .iter()
            .map(|e| (e.code.as_str(), e.line))
            .collect::<Vec<_>>(),
        [
            ("invalid_json_line", Some(2)),
            ("duplicate_custom_id", Some(3)),
            ("invalid_method", Some(4)),
        ],
        "{:?}",
        batch.errors
    );
    assert!(batch.timestamps.failed_at.is_some());
    assert_eq!((batch.output_file_id, batch.error_file_id), (None, None));
    assert_eq!(batch.request_counts, RequestCounts::default());
    assert!(
        recorder.for_body(valid.as_bytes()).is_empty(),
        "nothing of a failed batch is sent"
    );
    let empty = scenario.terminal(&empty.id, WAIT).await;
    assert_eq!(empty.status, BatchStatus::Failed);
    assert_eq!(empty.errors.len(), 1);
    assert_eq!(empty.errors[0].code, "empty_file");
    let swapped = scenario.terminal(&swapped.id, WAIT).await;
    assert_eq!(swapped.status, BatchStatus::Failed);
    assert_eq!(
        swapped
            .errors
            .iter()
            .map(|e| e.code.as_str())
            .collect::<Vec<_>>(),
        ["pass_through_headers_unavailable"],
        "headers sealed for another batch do not open"
    );
    assert!(recorder.for_body(swapped_body.as_bytes()).is_empty());
    let control = scenario.terminal(&control.id, WAIT).await;
    assert_eq!(control.status, BatchStatus::Failed);
    assert_eq!(
        control
            .errors
            .iter()
            .map(|e| (e.code.as_str(), e.line, e.param.as_deref()))
            .collect::<Vec<_>>(),
        [
            ("invalid_custom_id", Some(1), Some("custom_id")),
            ("invalid_model", Some(2), Some("body.model")),
            ("invalid_custom_id", Some(3), Some("custom_id")),
        ],
        "control characters never reach the ledger: {:?}",
        control.errors
    );
    assert!(recorder.for_body(control_body.as_bytes()).is_empty());
    assert_eq!(worker.terminal("failed"), 4);
    worker.stop().await;
}

async fn invalid_input_stops_at_the_first_error_under_compat_go(
    gateway: &Gateway,
    transport: &Transport,
    recorder: &Recorder,
) {
    let valid = chat("invalid go scenario valid line", 4);
    let text = [
        line("ok", &valid),
        "{not json".to_owned(),
        line("ok", &chat("invalid go scenario duplicate", 4)),
        line("get", &valid).replace("\"POST\"", "\"GET\""),
    ]
    .join("\n");
    for (name, recorded, expected) in [
        ("invalid_go", None, vec![("invalid_json_line", Some(2))]),
        (
            "invalid_go_two",
            Some(2),
            vec![
                ("invalid_json_line", Some(2)),
                ("duplicate_custom_id", Some(3)),
            ],
        ),
    ] {
        let mut scenario = gateway.scenario(name, transport).await;
        scenario.compat = Compat::Go;
        if let Some(recorded) = recorded {
            scenario.config["ingest"] = serde_json::json!({"max_recorded_errors": recorded});
        }
        let created = scenario
            .create(&text, "24h", PassThroughHeaders::default())
            .await;
        let worker = scenario.worker().await;
        let batch = scenario.terminal(&created.id, WAIT).await;
        assert_eq!(batch.status, BatchStatus::Failed, "{name}");
        assert_eq!(
            batch
                .errors
                .iter()
                .map(|e| (e.code.as_str(), e.line))
                .collect::<Vec<_>>(),
            expected,
            "{name}: {:?}",
            batch.errors
        );
        worker.stop().await;
    }
    assert!(recorder.for_body(valid.as_bytes()).is_empty());
}

async fn unknown_models_go_to_the_error_file(
    gateway: &Gateway,
    transport: &Transport,
    recorder: &Recorder,
    tag: &str,
) {
    let scenario = gateway.scenario(&format!("models_{tag}"), transport).await;
    let worker = scenario.worker().await;
    let known = requests(&format!("models {tag}"), 2, 4);
    let unknown = chat_for("no-such-model", &format!("models {tag} unknown"), 4);
    let text = [
        line(&known[0].0, &known[0].1),
        line("unknown", &unknown),
        line(&known[1].0, &known[1].1),
    ]
    .join("\n");
    let created = scenario
        .create(&text, "24h", PassThroughHeaders::default())
        .await;
    let batch = scenario.terminal(&created.id, WAIT).await;
    assert_eq!(batch.status, BatchStatus::Completed);
    assert_eq!(
        batch.request_counts,
        RequestCounts {
            total: 3,
            completed: 2,
            failed: 1
        }
    );
    assert_outputs(&scenario, recorder, &batch, &known).await;
    let errors = gateway
        .read_lines(batch.error_file_id.as_ref().unwrap())
        .await;
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].custom_id, "unknown");
    assert_eq!(
        errors[0].id,
        BatchRequestId::derive(&batch.id, "unknown").as_str()
    );
    assert!(errors[0].response.is_none());
    let error = errors[0].error.as_ref().unwrap();
    assert_eq!(error.code, "model_not_found");
    assert!(error.message.contains("no-such-model"), "{}", error.message);
    assert!(recorder.for_body(unknown.as_bytes()).is_empty());
    assert_eq!(worker.count("lines_failed_unrouted"), 1);
    assert_eq!(
        worker.value(
            "request_errors_by_model_total",
            &[("model", "no-such-model")]
        ),
        1.0,
        "the unrouted line is a request error of the model it named"
    );
    assert_eq!(worker.value("request_errors_by_model_total", &[]), 1.0);
    assert_eq!(
        worker.value("model_request_execution_duration_seconds", &[]),
        2.0
    );
    worker.stop().await;
}

async fn cancel_mid_flight(
    gateway: &Gateway,
    transport: &Transport,
    recorder: &Recorder,
    tag: &str,
) {
    let mut scenario = gateway.scenario(&format!("cancel_{tag}"), transport).await;
    scenario.config["lease_ttl_ms"] = 60_000.into();
    scenario.config["lease_renew_interval_ms"] = 20_000.into();
    let worker = scenario.worker().await;
    let bodies = requests(&format!("cancel {tag}"), 3, 3_000);
    let created = scenario
        .create(&input(&bodies), "24h", PassThroughHeaders::default())
        .await;
    tokio::time::timeout(WAIT, async {
        while recorder.for_body(bodies[0].1.as_bytes()).is_empty() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the first request reached the server");
    let requested = std::time::Instant::now();
    let cancelling = scenario
        .service
        .cancel(&gateway.owner, &created.id)
        .await
        .unwrap();
    assert_eq!(cancelling.status, BatchStatus::Cancelling);
    let batch = scenario.terminal(&created.id, WAIT).await;
    assert_eq!(batch.status, BatchStatus::Cancelled, "{batch:?}");
    assert!(
        requested.elapsed() < Duration::from_secs(3),
        "the owner sees the cancellation at its next poll, not its next lease renewal: {:?}",
        requested.elapsed()
    );
    assert!(batch.timestamps.cancelled_at >= batch.timestamps.cancelling_at);
    assert_eq!(
        batch.request_counts,
        RequestCounts {
            total: 3,
            completed: 0,
            failed: 3
        }
    );
    assert_eq!(batch.output_file_id, None);
    let errors = gateway
        .read_lines(batch.error_file_id.as_ref().unwrap())
        .await;
    assert_eq!(
        errors
            .iter()
            .map(|l| (
                l.custom_id.as_str(),
                l.error.as_ref().unwrap().code.as_str()
            ))
            .collect::<Vec<_>>(),
        [
            (bodies[0].0.as_str(), "batch_cancelled"),
            (bodies[1].0.as_str(), "batch_cancelled"),
            (bodies[2].0.as_str(), "batch_cancelled")
        ]
    );
    tokio::time::timeout(WAIT, async {
        while worker.count("results_discarded") < 3 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the transport cancelled every submitted request");
    assert!(
        recorder.for_body(bodies[0].1.as_bytes())[0]
            .response_body
            .is_none(),
        "inference was cut off"
    );
    assert_eq!(worker.terminal("cancelled"), 1);
    assert_eq!(
        worker.value("batch_cancellation_total", &[("phase", "in_progress")]),
        1.0
    );
    assert_eq!(
        worker.value(
            "model_request_execution_duration_seconds",
            &[("model", MODEL)]
        ),
        3.0,
        "requests cut off by the cancel are timed once, when the run ends"
    );
    assert_eq!(
        worker.value(
            "jobs_processed_total",
            &[("result", "success"), ("reason", "none")]
        ),
        1.0
    );
    assert_eq!(
        worker.count("results_recorded"),
        0,
        "no result was recorded after the cancel"
    );
    worker.stop().await;
}

async fn short_windows_expire(gateway: &Gateway, transport: &Transport) {
    let scenario = gateway.scenario("expire", transport).await;
    let bodies = requests("expire", 2, 3_000);
    let running = scenario
        .create(&input(&bodies), "6s", PassThroughHeaders::default())
        .await;
    let unstarted = scenario
        .create(
            &input(&requests("expire unstarted", 1, 4)),
            "24h",
            PassThroughHeaders::default(),
        )
        .await;
    scenario.set(&unstarted.id, "expires_at = created_at").await;
    let worker = scenario.worker().await;

    let batch = scenario.terminal(&running.id, WAIT).await;
    assert_eq!(batch.status, BatchStatus::Expired, "{batch:?}");
    assert!(batch.timestamps.expired_at >= Some(batch.timestamps.expires_at));
    assert!(batch.timestamps.finalizing_at.is_some());
    assert_eq!(
        batch.request_counts,
        RequestCounts {
            total: 2,
            completed: 0,
            failed: 2
        }
    );
    assert_eq!(batch.output_file_id, None);
    let errors = gateway
        .read_lines(batch.error_file_id.as_ref().unwrap())
        .await;
    assert_eq!(errors.len(), 2);
    for error in &errors {
        assert_eq!(error.error.as_ref().unwrap().code, "batch_expired");
    }

    let never = scenario.terminal(&unstarted.id, WAIT).await;
    assert_eq!(never.status, BatchStatus::Expired);
    assert_eq!(never.timestamps.in_progress_at, None);
    assert_eq!((never.output_file_id, never.error_file_id), (None, None));
    assert_eq!(worker.terminal("expired"), 2);
    for reason in ["expired_dequeue", "expired_execution"] {
        assert_eq!(
            worker.value(
                "jobs_processed_total",
                &[("result", "expired"), ("reason", reason)]
            ),
            1.0,
            "{reason}"
        );
    }
    assert_eq!(
        worker.value("job_processing_duration_seconds", &[]),
        1.0,
        "only the batch that started is timed"
    );
    assert_eq!(
        worker.value("model_request_execution_duration_seconds", &[]),
        2.0,
        "the expired batch's requests are cut off when its run ends"
    );
    worker.stop().await;
}

async fn takeover_after_a_crash(
    gateway: &Gateway,
    transport: &Transport,
    recorder: &Recorder,
    tag: &str,
) {
    let scenario = gateway
        .scenario(&format!("takeover_{tag}"), transport)
        .await;
    let first = scenario.worker().await;
    let bodies = requests(&format!("takeover {tag}"), 6, 150);
    let created = scenario
        .create(&input(&bodies), "24h", PassThroughHeaders::default())
        .await;
    tokio::time::timeout(WAIT, async {
        while scenario.lines_in(&created.id, "enqueued").await == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the first worker enqueued requests");
    first.kill().await;
    assert!(
        scenario.lines_in(&created.id, "done").await < 6,
        "the crash happened mid-flight"
    );
    let (epoch, owner, _) = scenario.ownership(&created.id).await;
    assert_eq!(epoch, 1);
    assert!(owner.is_some(), "a crash does not release the batch");

    let second = scenario.worker().await;
    let batch = scenario.terminal(&created.id, WAIT).await;
    assert_eq!(batch.status, BatchStatus::Completed, "{batch:?}");
    assert_eq!(
        batch.request_counts,
        RequestCounts {
            total: 6,
            completed: 6,
            failed: 0
        }
    );
    assert_outputs(&scenario, recorder, &batch, &bodies).await;
    assert_eq!(
        scenario.ownership(&created.id).await.0,
        3,
        "two claims and the terminal write"
    );
    assert_eq!(scenario.takeovers(&created.id).await, 1);
    assert_eq!(second.count("batches_claimed"), 1);
    assert_eq!(second.terminal("completed"), 1);
    assert_eq!(
        second.count("lines_ingested"),
        0,
        "the input was ingested once"
    );
    second.stop().await;
}

/// The fourth takeover fails the batch instead of running it: lines that
/// did not finish go to the error file as `batch_failed`.
async fn exhausted_takeovers_fail(gateway: &Gateway, transport: &Transport) {
    let mut scenario = gateway.scenario("exhausted", transport).await;
    scenario.park();
    let first = scenario.worker().await;
    let bodies = requests("exhausted", 3, 4);
    let created = scenario
        .create(&input(&bodies), "24h", PassThroughHeaders::default())
        .await;
    tokio::time::timeout(WAIT, async {
        while scenario.lines_in(&created.id, "enqueued").await < 3 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the first worker enqueued every request");
    first.kill().await;
    assert_eq!(scenario.takeovers(&created.id).await, 0);
    scenario
        .set(&created.id, "takeovers = 3, lease_expires_at = 0")
        .await;

    let second = scenario.worker().await;
    let batch = scenario.terminal(&created.id, WAIT).await;
    assert_eq!(batch.status, BatchStatus::Failed, "{batch:?}");
    assert_eq!(scenario.takeovers(&created.id).await, 4);
    assert_eq!(
        batch
            .errors
            .iter()
            .map(|e| (e.code.as_str(), e.message.as_str()))
            .collect::<Vec<_>>(),
        [("processing_failed", "recovery attempts exhausted after 3")]
    );
    assert_eq!(
        batch.request_counts,
        RequestCounts {
            total: 3,
            completed: 0,
            failed: 3
        }
    );
    assert_eq!(batch.output_file_id, None);
    let errors = scenario
        .gateway
        .read_lines(batch.error_file_id.as_ref().unwrap())
        .await;
    assert_eq!(
        errors
            .iter()
            .map(|l| (
                l.custom_id.as_str(),
                l.error.as_ref().unwrap().code.as_str()
            ))
            .collect::<Vec<_>>(),
        bodies
            .iter()
            .map(|(id, _)| (id.as_str(), "batch_failed"))
            .collect::<Vec<_>>()
    );
    assert_eq!(second.terminal("failed"), 1);
    second.stop().await;
}

async fn workers_share_a_result_route(
    gateway: &Gateway,
    transport: &Transport,
    recorder: &Recorder,
) {
    let mut scenario = gateway.scenario("shared", transport).await;
    scenario.config["max_concurrent_batches"] = 1.into();
    let workers = [scenario.worker().await, scenario.worker().await];
    let mut batches = Vec::new();
    for b in 0..4 {
        let bodies = requests(&format!("shared {b}"), 3, 32);
        let created = scenario
            .create(&input(&bodies), "24h", PassThroughHeaders::default())
            .await;
        batches.push((created.id, bodies));
    }
    for (id, bodies) in &batches {
        let batch = scenario.terminal(id, WAIT).await;
        assert_eq!(batch.status, BatchStatus::Completed, "{batch:?}");
        assert_outputs(&scenario, recorder, &batch, bodies).await;
    }
    let stats = workers.each_ref().map(|worker| {
        (
            worker.terminal("completed"),
            worker.count("batches_claimed"),
            worker.count("results_recorded"),
        )
    });
    assert_eq!(
        stats.iter().map(|s| s.0).sum::<u64>(),
        4,
        "(completed, claimed, recorded) per worker: {stats:?}"
    );
    assert!(
        stats.iter().all(|s| s.1 >= 1),
        "both workers own batches: {stats:?}"
    );
    assert_eq!(
        stats.iter().map(|s| s.2).sum::<u64>(),
        12,
        "every result is recorded once, by whichever worker received it: {stats:?}"
    );
    for worker in workers {
        worker.stop().await;
    }
}

async fn large_bodies_spill(gateway: &Gateway, transport: &Transport, recorder: &Recorder) {
    let mut scenario = gateway.scenario("spill", transport).await;
    scenario.config["results"]["spill_threshold_bytes"] = 64.into();
    let worker = scenario.worker().await;
    let bodies = requests("spill", 3, 16);
    let created = scenario
        .create(&input(&bodies), "24h", PassThroughHeaders::default())
        .await;
    let batch = scenario.terminal(&created.id, WAIT).await;
    assert_eq!(batch.status, BatchStatus::Completed, "{batch:?}");
    assert_outputs(&scenario, recorder, &batch, &bodies).await;
    assert_eq!(worker.count("bodies_spilled"), 3);
    wait_for(
        "the spilled bodies to be deleted with the ledger",
        async || gateway.store_dir.count_files("spill-spill") == 0,
    )
    .await;
    worker.stop().await;
}

async fn gc_sweeps_what_crashes_leave(gateway: &Gateway, transport: &Transport) {
    let scenario = gateway.scenario("gc", transport).await;
    let worker = scenario.worker().await;
    let done = scenario
        .create(
            &input(&requests("gc", 2, 4)),
            "24h",
            PassThroughHeaders::default(),
        )
        .await;
    let done = scenario.terminal(&done.id, WAIT).await;
    assert_eq!(done.status, BatchStatus::Completed);
    worker.stop().await;

    let stranded = scenario
        .create(
            &input(&requests("gc stranded", 1, 4)),
            "24h",
            PassThroughHeaders::default(),
        )
        .await;
    let request_id = BatchRequestId::derive(&stranded.id, "c");
    scenario
        .catalog
        .insert_lines(
            &stranded.id,
            &[NewLine {
                ordinal: 0,
                custom_id: "c".to_owned(),
                request_id: request_id.clone(),
                model: None,
                prefix_hash: PrefixHash::NONE,
                span: LineSpan {
                    offset: 0,
                    length: 2,
                },
            }],
        )
        .await
        .unwrap();
    scenario
        .set(&stranded.id, "status = 'failed', failed_at = created_at")
        .await;
    gateway
        .spill
        .put(
            &Path::from(format!("spill-gc/{}/{request_id}/body", stranded.id)),
            Bytes::from_static(b"{}").into(),
        )
        .await
        .unwrap();

    let file = |name: String| NewFileContent {
        filename: name,
        purpose: FilePurpose::BatchOutput,
        expires_after: None,
        size: None,
    };
    let orphan = gateway
        .files
        .create_file(
            &gateway.owner,
            file(format!("batch_output_{}.jsonl", done.id)),
            futures::stream::iter([Ok(Bytes::from_static(b"{}\n"))]).boxed(),
        )
        .await
        .unwrap();
    let bystander = gateway
        .files
        .create_file(
            &gateway.owner,
            file("batch_output_elsewhere.jsonl".to_owned()),
            futures::stream::iter([Ok(Bytes::from_static(b"{}\n"))]).boxed(),
        )
        .await
        .unwrap();
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO {}_fin (batch_id, epoch, started_at) VALUES \
         ($1, 7, floor(extract(epoch FROM now()))::bigint - 60), \
         ($1, 8, floor(extract(epoch FROM now()))::bigint)",
        scenario.batches.table()
    )))
    .bind(done.id.as_str())
    .execute(&gateway.pool)
    .await
    .unwrap();

    let gc = WorkerGc::new(
        Box::new(scenario.catalog.clone()),
        Box::new(scenario.catalog.clone()),
        Box::new(gateway.files.clone()),
        SpillStore::new(Arc::clone(&gateway.spill), "spill-gc").unwrap(),
        Duration::from_secs(30),
    );
    assert_eq!(gc.sweep_stranded_ledgers(10).await.unwrap(), 1);
    assert_eq!(gc.sweep_stranded_ledgers(10).await.unwrap(), 0);
    assert_eq!(scenario.lines_in(&stranded.id, "pending").await, 0);
    assert_eq!(gateway.store_dir.count_files("spill-gc"), 0);

    assert_eq!(
        gc.sweep_orphaned_outputs(10).await.unwrap(),
        OrphanSweep {
            attempts: 1,
            deleted: 1
        },
        "only the stale attempt is examined"
    );
    assert!(matches!(
        gateway.files.retrieve(&gateway.owner, &orphan.id).await,
        Err(FileServiceError::NotFound)
    ));
    for kept in [done.output_file_id.as_ref().unwrap(), &bystander.id] {
        gateway.files.retrieve(&gateway.owner, kept).await.unwrap();
    }
    assert_eq!(
        gc.sweep_orphaned_outputs(10).await.unwrap(),
        OrphanSweep::default()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn batches_run_end_to_end_on_both_transports() {
    let started = std::time::Instant::now();
    let (vcr, postgres, redis) = tokio::join!(
        common::start_vcr(),
        common::start_postgres(),
        common::start_redis()
    );
    let ((_vcr, vcr_port), (_postgres, pg_port), (_redis, redis_port)) = (vcr, postgres, redis);
    let recorder = Recorder::default();
    let (recorder_port, proxy) = common::start_recorder(vcr_port, recorder.clone()).await;
    let (_go_redis, _go_sql) = tokio::join!(
        common::start_go_worker(
            "redis-sortedset",
            serde_json::json!({
                "url": format!("redis://{}:{redis_port}/0", common::HOST),
                "result_queue_name": "results-unrouted",
                "poll_interval_ms": 100,
                "batch_size": 10,
            }),
            recorder_port,
        ),
        common::start_go_worker(
            "sql",
            serde_json::json!({
                "url": format!(
                    "postgres://postgres:{}@{}:{pg_port}/postgres?sslmode=disable",
                    common::POSTGRES_PASSWORD,
                    common::HOST
                ),
                "result_queue_name": "results-unrouted",
                "poll_interval_ms": 100,
            }),
            recorder_port,
        ),
    );
    let gateway = Gateway::new(pg_port).await;
    let ready = started.elapsed();
    let redis = Transport::Redis { port: redis_port };
    let sql = Transport::Sql { port: pg_port };
    tokio::join!(
        happy_path(&gateway, &redis, &recorder, "redis"),
        invalid_input_fails(&gateway, &redis, &recorder),
        invalid_input_stops_at_the_first_error_under_compat_go(&gateway, &redis, &recorder),
        unknown_models_go_to_the_error_file(&gateway, &redis, &recorder, "redis"),
        cancel_mid_flight(&gateway, &redis, &recorder, "redis"),
        short_windows_expire(&gateway, &redis),
        takeover_after_a_crash(&gateway, &redis, &recorder, "redis"),
        workers_share_a_result_route(&gateway, &redis, &recorder),
        large_bodies_spill(&gateway, &redis, &recorder),
        gc_sweeps_what_crashes_leave(&gateway, &redis),
        prefix_grouped_dispatch(&gateway, &redis, "redis"),
        exhausted_takeovers_fail(&gateway, &redis),
        prefix_grouped_dispatch(&gateway, &sql, "sql"),
        happy_path(&gateway, &sql, &recorder, "sql"),
        unknown_models_go_to_the_error_file(&gateway, &sql, &recorder, "sql"),
        cancel_mid_flight(&gateway, &sql, &recorder, "sql"),
        takeover_after_a_crash(&gateway, &sql, &recorder, "sql"),
    );
    let ids: BTreeSet<String> = recorder
        .exchanges()
        .iter()
        .map(|exchange| exchange.request_head.lines().next().unwrap().to_owned())
        .collect();
    assert_eq!(
        ids,
        BTreeSet::from(["POST /v1/chat/completions HTTP/1.1".to_owned()]),
        "every request went to the batch endpoint"
    );
    proxy.abort();
    eprintln!(
        "containers ready after {ready:?}, scenarios done after {:?}",
        started.elapsed()
    );
}
