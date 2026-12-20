//! Worker job endpoints. Authorize and validate requests before queueing.
use super::{JobStore, Rejection};
use crate::{
    Error, Input, Node, extract_trace, logger,
    scheduler::{Function, Job, Payload},
    trace_string, validated_payload,
};
use axum::{
    Json,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use std::{
    sync::{
        Arc,
        atomic::{
            AtomicUsize,
            Ordering::{Relaxed, Release},
        },
    },
    time::{Duration, Instant},
};
use tokio::sync::oneshot;
use uuid::Uuid;

struct InflightGuard(Arc<AtomicUsize>);

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Release);
    }
}

pub(crate) async fn invoke_async(
    State(node): State<Arc<Node>>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Json(input): Json<Input>,
) -> Result<Response, Error> {
    submit_job(node, None, name, headers, input).await
}

pub(crate) async fn scoped_async(
    State(node): State<Arc<Node>>,
    Path((owner, name)): Path<(String, String)>,
    headers: HeaderMap,
    Json(input): Json<Input>,
) -> Result<Response, Error> {
    submit_job(node, Some(&owner), name, headers, input).await
}

async fn submit_job(
    node: Arc<Node>,
    owner: Option<&str>,
    name: String,
    headers: HeaderMap,
    input: Input,
) -> Result<Response, Error> {
    let store = node
        .jobs
        .pool(owner)
        .ok_or((StatusCode::FORBIDDEN, "job quota not configured"))?;
    let trace = extract_trace(&headers);
    let function = {
        let guard = node
            .functions
            .read()
            .map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "state poisoned"))?;
        guard
            .get(&name)
            .cloned()
            .ok_or((StatusCode::NOT_FOUND, "unknown function"))?
    };
    if function.queue.is_none() {
        return Err((StatusCode::CONFLICT, "periodic function"));
    }
    let payload = validated_payload(function.abi, input)?;
    // Pin the chosen revision and count outstanding work through its last
    // durable write, even if the caller disconnects during admission.
    node.async_inflight.fetch_add(1, Relaxed);
    let guard = InflightGuard(node.async_inflight.clone());
    let pending = Pending {
        node,
        function: function.clone(),
        name,
        payload,
        trace,
        guard,
    };
    let result = if let Some(journal) = &store.journal {
        let target = store.clone();
        match journal
            .db
            .jobs
            .admit(&journal.slots, move || pending.dispatch(target))
        {
            Ok(reply) => reply
                .await
                .map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "job task failed"))?,
            Err(err) => Err(err),
        }
    } else {
        pending.dispatch(store)
    };
    match result {
        Ok(response) => Ok(response),
        Err(Rejection::Unavailable) => {
            Err((StatusCode::SERVICE_UNAVAILABLE, "job storage unavailable"))
        }
        Err(Rejection::InsufficientBudget) => {
            function.stats.rejected.fetch_add(1, Relaxed);
            Err((
                StatusCode::FORBIDDEN,
                "job result quota too small for this function",
            ))
        }
        Err(Rejection::Busy(reason)) => {
            function.stats.rejected.fetch_add(1, Relaxed);
            Ok((
                StatusCode::SERVICE_UNAVAILABLE,
                [("was-admission", "rejected")],
                reason,
            )
                .into_response())
        }
    }
}

struct Pending {
    node: Arc<Node>,
    function: Arc<Function>,
    name: String,
    payload: Payload,
    trace: Option<crate::TraceContext>,
    guard: InflightGuard,
}

impl Pending {
    fn dispatch(self, store: Arc<JobStore>) -> Result<Response, Rejection> {
        let Self {
            node,
            function,
            name,
            payload,
            trace,
            guard,
        } = self;
        let queue = function.queue.as_ref().expect("validated invocation queue");
        let (reply, result) = oneshot::channel();
        let job = Job {
            release: Instant::now(),
            trace,
            input: payload,
            reply,
        };
        let revision = function.revision;
        let job_id = store.try_submit(&node.name, &name, queue, job, revision)?;
        let node_clone = node.clone();
        let fn_name = name.clone();
        let trace_id = trace_string(trace.map(|ctx| ctx.id));
        let trace_for_log = trace_id.clone();
        tokio::spawn(async move {
            let res = result.await.ok();
            // Pin this revision until the admitted job finishes, even on delete.
            drop(function);
            if let Some(ref out) = res
                && node_clone.logger.is_enabled()
            {
                node_clone.logger.log(logger::LogEntry {
                    node: node_clone.name.clone(),
                    function: fn_name,
                    id: out.sample.id,
                    status: out.sample.status,
                    elapsed_ns: out.sample.elapsed_ns,
                    execution_ns: out.sample.execution_ns,
                    deadline_missed: out.sample.deadline_missed,
                    trace_id: trace_for_log,
                });
            }
            let complete = move || {
                store.complete(job_id, res);
                drop(guard);
            };
            if let Some(db) = &node_clone.deployments.store {
                db.jobs.finish(complete);
            } else {
                complete();
            }
        });
        let mut body = serde_json::json!({
            "job_id": job_id,
            "node": node.name,
            "function": name,
            "status": "queued",
        });
        if let Some(id) = revision {
            body["revision"] = serde_json::json!(id);
        }
        if let Some(tid) = trace_id {
            body["trace_id"] = serde_json::Value::String(tid);
        }
        Ok((StatusCode::ACCEPTED, Json(body)).into_response())
    }
}

#[derive(Deserialize, Default)]
pub(crate) struct JobQuery {
    #[serde(default)]
    pub(crate) wait_ms: u16,
}

pub(crate) async fn get_job(
    State(node): State<Arc<Node>>,
    Path(id): Path<Uuid>,
    Query(query): Query<JobQuery>,
) -> Result<Response, Error> {
    job_response(&node, None, id, None, query).await
}

pub(crate) async fn named_job(
    State(node): State<Arc<Node>>,
    Path((owner, name, id)): Path<(String, String, Uuid)>,
    Query(query): Query<JobQuery>,
) -> Result<Response, Error> {
    job_response(&node, Some(&owner), id, Some(&name), query).await
}

pub(crate) async fn job_response(
    node: &Node,
    owner: Option<&str>,
    id: Uuid,
    name: Option<&str>,
    query: JobQuery,
) -> Result<Response, Error> {
    if query.wait_ms > 1000 {
        return Err((StatusCode::BAD_REQUEST, "wait_ms must be 0..1000"));
    }
    let store = node
        .jobs
        .pool(owner)
        .ok_or((StatusCode::NOT_FOUND, "unknown job"))?;
    if query.wait_ms > 0
        && let Some(mut updates) = store.subscribe(id, name)
    {
        // Timeout returns the current state. Recheck availability, function,
        // eviction and expiry after waking, just like an immediate lookup.
        let _ = tokio::time::timeout(
            Duration::from_millis(query.wait_ms.into()),
            updates.changed(),
        )
        .await;
    }
    if !store.available() {
        return Err((StatusCode::SERVICE_UNAVAILABLE, "job storage unavailable"));
    }
    let rec = store
        .get(id)
        .filter(|rec| name.is_none_or(|name| rec.function == name))
        .ok_or((StatusCode::NOT_FOUND, "unknown job"))?;
    Ok(Json(rec).into_response())
}
