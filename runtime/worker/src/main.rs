mod artifact;
mod component;
use component::Encoding;
mod deployment;
use deployment::{delete_function, deploy_function, deploy_named, list_functions};
mod guest;
mod heartbeat;
mod jobs;
use jobs::http::{get_job, invoke_async, named_job, scoped_async};
mod local;
mod logger;
mod network;
mod scheduler;
mod storage;
mod telemetry;
#[cfg(feature = "wamr")]
pub mod wamr;
#[cfg(feature = "wasi")]
pub mod wasi;

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, StatusCode, header},
    response::IntoResponse,
    routing::{delete, get, post},
};
use guest::Abi;
use scheduler::{Function, Job, Payload, Spec};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashSet},
    fs,
    net::{IpAddr, SocketAddr},
    sync::{
        Arc, OnceLock, RwLock,
        atomic::{AtomicUsize, Ordering::Acquire, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};
use tokio::sync::oneshot;

const MAX_FUNCTIONS: usize = 32;
const MAX_POOL_SLOTS: usize = 128;
const MAX_PIPELINE_STEPS: usize = 16;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    node: String,
    listen: Option<String>,
    tls_cert: Option<String>,
    tls_key: Option<String>,
    tls_client_ca: Option<String>,
    #[serde(default)]
    allow_anonymous: bool,
    auth_token: Option<String>,
    admin_token: Option<String>,
    spiffe_registration: Option<heartbeat::workload::Config>,
    scheduler: Option<String>,
    #[serde(default)]
    schedulers: Vec<String>,
    heartbeat_ms: Option<u64>,
    capacity: Option<usize>,
    functions: Vec<Spec>,
    storage: Option<storage::Config>,
}

struct Node {
    name: String,
    engine: wasmtime::Engine,
    epoch: Instant,
    functions: RwLock<BTreeMap<String, Arc<Function>>>,
    deployments: deployment::Deployments,
    async_inflight: Arc<AtomicUsize>,
    jobs: jobs::Pools,
    logger: Arc<logger::AsyncLogger>,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Input {
    I32 {
        input: i32,
    },
    Bytes {
        payload: String,
    },
    #[serde(skip)]
    Raw(axum::body::Bytes),
}

#[derive(Serialize)]
struct Trace<'a> {
    node: &'a str,
    function: &'a str,
    #[serde(flatten)]
    sample: telemetry::Sample,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_payload: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    trace_id: Option<String>,
}

/// Extracts the 32-hex trace-id from a W3C `traceparent` header (`00-<32hex>-<16hex>-<2hex>`).
fn extract_trace_id(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get("traceparent")?.to_str().ok()?;
    let mut parts = raw.split('-');
    let ver = parts.next()?;
    let trace_id = parts.next()?;
    let span_id = parts.next()?;
    let flags = parts.next()?;
    if parts.next().is_some()
        || ver != "00"
        || trace_id.len() != 32
        || span_id.len() != 16
        || flags.len() != 2
        || !trace_id.bytes().all(|b| b.is_ascii_hexdigit())
        || !span_id.bytes().all(|b| b.is_ascii_hexdigit())
        || !flags.bytes().all(|b| b.is_ascii_hexdigit())
        || trace_id.bytes().all(|b| b == b'0')
        || span_id.bytes().all(|b| b == b'0')
    {
        return None;
    }
    Some(trace_id.to_ascii_lowercase())
}

type Error = (StatusCode, &'static str);

fn trace_bytes(trace_id: &Option<String>) -> Option<[u8; 32]> {
    trace_id.as_ref()?.as_bytes().try_into().ok()
}

fn trace_string(id: Option<[u8; 32]>) -> Option<String> {
    id.map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
}

// The guest output is already owned. Reuse its allocation for UTF-8 responses.
fn output_text(bytes: Vec<u8>) -> String {
    String::from_utf8(bytes)
        .unwrap_or_else(|err| String::from_utf8_lossy(err.as_bytes()).into_owned())
}

fn validated_payload(abi: Abi, input: Input) -> Result<Payload, Error> {
    match (abi, input) {
        (Abi::I32, Input::I32 { input }) => Ok(Payload::I32(input)),
        (Abi::Bytes | Abi::Wit, Input::Bytes { payload }) if payload.len() > guest::MAX_PAYLOAD => {
            Err((StatusCode::PAYLOAD_TOO_LARGE, "payload exceeds 64 KiB"))
        }
        (Abi::Bytes | Abi::Wit, Input::Bytes { payload }) => {
            Ok(Payload::Bytes(payload.into(), Encoding::Json))
        }
        (Abi::Bytes | Abi::Wit, Input::Raw(bytes)) => {
            Ok(Payload::Bytes(bytes, Encoding::MessagePack))
        }
        (Abi::I32, _) => Err((StatusCode::BAD_REQUEST, "expected integer input")),
        (Abi::Bytes | Abi::Wit, _) => Err((StatusCode::BAD_REQUEST, "expected string payload")),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PipelineRequest {
    steps: Vec<String>,
    input: Option<i32>,
    payload: Option<String>,
}

fn invocation_status(status: &str) -> StatusCode {
    match status {
        "ok" => StatusCode::OK,
        "queue_timeout" => StatusCode::GATEWAY_TIMEOUT,
        _ => StatusCode::UNPROCESSABLE_ENTITY,
    }
}

async fn run_pipeline(
    State(node): State<Arc<Node>>,
    headers: HeaderMap,
    Json(req): Json<PipelineRequest>,
) -> Result<axum::response::Response, Error> {
    if req.steps.is_empty() || req.steps.len() > MAX_PIPELINE_STEPS {
        return Err((StatusCode::BAD_REQUEST, "pipeline requires 1 to 16 steps"));
    }
    let mut current = match (req.input, req.payload) {
        (Some(v), None) => Payload::I32(v),
        (None, Some(payload)) => validated_payload(Abi::Bytes, Input::Bytes { payload })?,
        _ => {
            return Err((
                StatusCode::BAD_REQUEST,
                "provide exactly one of input or payload",
            ));
        }
    };
    let trace_id = extract_trace_id(&headers);
    // Resolve and validate all steps up front before enqueuing work.
    let resolved: Vec<(String, Arc<Function>)> = {
        let guard = node
            .functions
            .read()
            .map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "state poisoned"))?;
        let mut out = Vec::with_capacity(req.steps.len());
        let mut expected_abi = match current {
            Payload::I32(_) => Abi::I32,
            Payload::Bytes(..) => Abi::Bytes,
        };
        for name in &req.steps {
            let f = guard
                .get(name)
                .cloned()
                .ok_or((StatusCode::NOT_FOUND, "unknown function in pipeline"))?;
            if f.queue.is_none() {
                return Err((StatusCode::CONFLICT, "periodic function in pipeline"));
            }
            if f.abi != expected_abi {
                return Err((StatusCode::BAD_REQUEST, "pipeline ABI mismatch"));
            }
            expected_abi = f.abi;
            out.push((name.clone(), f));
        }
        out
    };

    let mut results = Vec::with_capacity(resolved.len());
    for (idx, (name, function)) in resolved.into_iter().enumerate() {
        let queue = function
            .queue
            .as_ref()
            .ok_or((StatusCode::CONFLICT, "periodic function"))?;
        let (reply, result) = oneshot::channel();
        if queue
            .try_send(Job {
                release: Instant::now(),
                trace_id: trace_bytes(&trace_id),
                input: current,
                reply,
            })
            .is_err()
        {
            function.stats.rejected.fetch_add(1, Relaxed);
            if idx == 0 {
                return Ok((
                    StatusCode::SERVICE_UNAVAILABLE,
                    [("was-admission", "rejected")],
                    "worker busy or unavailable",
                )
                    .into_response());
            }
            return Err((StatusCode::SERVICE_UNAVAILABLE, "pipeline stage busy"));
        }
        let out = result
            .await
            .map_err(|_| (StatusCode::SERVICE_UNAVAILABLE, "worker stopped"))?;
        if node.logger.is_enabled() {
            node.logger.log(logger::LogEntry {
                node: node.name.clone(),
                function: name.clone(),
                id: out.sample.id,
                status: out.sample.status,
                elapsed_ns: out.sample.elapsed_ns,
                execution_ns: out.sample.execution_ns,
                deadline_missed: out.sample.deadline_missed,
                trace_id: trace_id.clone(),
            });
        }
        // Keep intermediate bytes in process. Serializing every stage can
        // exceed the response budget even for individually valid payloads.
        let mut step_json = serde_json::json!({
            "function": name,
            "id": out.sample.id,
            "status": out.sample.status,
            "elapsed_ns": out.sample.elapsed_ns,
            "execution_ns": out.sample.execution_ns,
        });
        if let Some(v) = out.sample.output {
            step_json["output"] = serde_json::json!(v);
        }
        results.push(step_json);
        if out.sample.status != "ok" {
            let mut body = serde_json::json!({
                "node": node.name,
                "status": out.sample.status,
                "steps": results,
            });
            if let Some(tid) = trace_id {
                body["trace_id"] = serde_json::json!(tid);
            }
            return Ok((invocation_status(out.sample.status), Json(body)).into_response());
        }
        current = match function.abi {
            Abi::I32 => Payload::I32(out.sample.output.unwrap_or(0)),
            Abi::Bytes | Abi::Wit => {
                Payload::Bytes(out.output_bytes.unwrap_or_default().into(), Encoding::Json)
            }
        };
    }

    let mut body = serde_json::json!({
        "node": node.name,
        "status": "ok",
        "steps": results,
    });
    match current {
        Payload::I32(v) => body["output"] = serde_json::json!(v),
        Payload::Bytes(b, _) => {
            body["output_payload"] = serde_json::Value::String(output_text(b.into()))
        }
    }
    if let Some(tid) = trace_id {
        body["trace_id"] = serde_json::json!(tid);
    }
    Ok((StatusCode::OK, Json(body)).into_response())
}

const REMOTE_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const REMOTE_MAX_IN_FLIGHT: usize = 256;

async fn remote_request_timeout(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    match tokio::time::timeout(REMOTE_REQUEST_TIMEOUT, next.run(request)).await {
        Ok(resp) => resp,
        Err(_) => (StatusCode::GATEWAY_TIMEOUT, "request timed out").into_response(),
    }
}

async fn remote_concurrency_limit(
    State(sem): State<Arc<tokio::sync::Semaphore>>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let Ok(_permit) = sem.try_acquire_owned() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [("was-admission", "rejected")],
            "too many concurrent remote requests",
        )
            .into_response();
    };
    next.run(request).await
}

struct AuthConfig {
    data_token: Option<String>,
    admin_token: Option<String>,
}

impl AuthConfig {
    fn validate(&self, tls: bool, allow_anonymous: bool) -> Result<(), &'static str> {
        if self.data_token.is_none() && self.admin_token.is_none() {
            return if allow_anonymous {
                Ok(())
            } else {
                Err("remote listener requires credentials or explicit allow_anonymous")
            };
        }
        if !tls {
            return Err("remote bearer authentication requires TLS");
        }
        if self.data_token == self.admin_token {
            return Err("data and admin credentials must differ");
        }
        for token in self.data_token.iter().chain(self.admin_token.iter()) {
            if token.trim() != token || headers::Authorization::bearer(token).is_err() {
                return Err("invalid bearer credential");
            }
        }
        Ok(())
    }
}

fn is_admin_route(method: &axum::http::Method, path: &str) -> bool {
    (method == axum::http::Method::POST && path == "/functions") || path.starts_with("/functions/")
}

async fn require_bearer_auth(
    State(auth): State<Arc<AuthConfig>>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let method = request.method();
    let path = request.uri().path();
    if method == axum::http::Method::GET && path == "/health" {
        return next.run(request).await;
    }
    use headers::{Authorization, HeaderMapExt, authorization::Bearer};
    use subtle::ConstantTimeEq;

    let management = is_admin_route(method, path);
    if management && auth.admin_token.is_none() {
        return (StatusCode::FORBIDDEN, "remote management disabled").into_response();
    }
    if auth.data_token.is_none() && auth.admin_token.is_none() {
        return next.run(request).await;
    }
    let h = request.headers();
    if h.get_all(header::AUTHORIZATION).iter().count() == 1
        && let Some(bearer) = h.typed_get::<Authorization<Bearer>>()
    {
        let matches =
            |secret: &String| bool::from(secret.as_bytes().ct_eq(bearer.token().as_bytes()));
        let data = !management && auth.data_token.as_ref().is_some_and(matches);
        let admin = auth.admin_token.as_ref().is_some_and(matches);
        if data || admin {
            return next.run(request).await;
        }
    }
    (
        StatusCode::UNAUTHORIZED,
        [(header::WWW_AUTHENTICATE, r#"Bearer realm="was""#)],
        "missing or invalid bearer token",
    )
        .into_response()
}

async fn invoke(
    State(node): State<Arc<Node>>,
    Path(name): Path<String>,
    headers: HeaderMap,
    Json(input): Json<Input>,
) -> Result<axum::response::Response, Error> {
    dispatch(node, name, headers, input, None).await
}

async fn invoke_raw(
    State(node): State<Arc<Node>>,
    Path(name): Path<String>,
    headers: HeaderMap,
    bytes: axum::body::Bytes,
) -> Result<axum::response::Response, Error> {
    dispatch(node, name, headers, Input::Raw(bytes), None).await
}

async fn invoke_build(
    State(node): State<Arc<Node>>,
    Path((name, token)): Path<(String, String)>,
    headers: HeaderMap,
    Json(input): Json<Input>,
) -> Result<axum::response::Response, Error> {
    dispatch(
        node,
        name,
        headers,
        input,
        Some(artifact::Pin::parse(&token)?),
    )
    .await
}

async fn invoke_raw_build(
    State(node): State<Arc<Node>>,
    Path((name, token)): Path<(String, String)>,
    headers: HeaderMap,
    bytes: axum::body::Bytes,
) -> Result<axum::response::Response, Error> {
    dispatch(
        node,
        name,
        headers,
        Input::Raw(bytes),
        Some(artifact::Pin::parse(&token)?),
    )
    .await
}

async fn dispatch(
    node: Arc<Node>,
    name: String,
    headers: HeaderMap,
    input: Input,
    pin: Option<artifact::Pin<'_>>,
) -> Result<axum::response::Response, Error> {
    let raw = matches!(input, Input::Raw(_));
    let trace_id = extract_trace_id(&headers);
    let function = {
        let guard = node
            .functions
            .read()
            .map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "state poisoned"))?;
        guard.get(&name).cloned()
    };
    // The Arc checked here owns the exact queue we submit to. A new
    // generation can replace the registry entry without changing this call.
    let Some(function) = function.filter(|f| pin.is_none_or(|p| p.matches(&f.build))) else {
        // A cached placement can race withdrawal. Only this pre-admission
        // failure is safe to reroute, never a generic 404 from an intermediary.
        return Ok((
            StatusCode::NOT_FOUND,
            [("was-admission", "rejected")],
            "unknown function",
        )
            .into_response());
    };
    let queue = function
        .queue
        .as_ref()
        .ok_or((StatusCode::CONFLICT, "periodic function"))?;
    let payload = validated_payload(function.abi, input)?;
    let (reply, result) = oneshot::channel();
    if queue
        .try_send(Job {
            release: Instant::now(),
            trace_id: trace_bytes(&trace_id),
            input: payload,
            reply,
        })
        .is_err()
    {
        function.stats.rejected.fetch_add(1, Relaxed);
        return Ok((
            StatusCode::SERVICE_UNAVAILABLE,
            [("was-admission", "rejected")],
            "worker busy or unavailable",
        )
            .into_response());
    }
    let out = result
        .await
        .map_err(|_| (StatusCode::SERVICE_UNAVAILABLE, "worker stopped"))?;
    let status = invocation_status(out.sample.status);
    if node.logger.is_enabled() {
        node.logger.log(logger::LogEntry {
            node: node.name.clone(),
            function: name.clone(),
            id: out.sample.id,
            status: out.sample.status,
            elapsed_ns: out.sample.elapsed_ns,
            execution_ns: out.sample.execution_ns,
            deadline_missed: out.sample.deadline_missed,
            trace_id: trace_id.clone(),
        });
    }
    if raw {
        if status != StatusCode::OK {
            return Err((status, out.sample.status));
        }
        let bytes = out
            .output_bytes
            .ok_or((StatusCode::INTERNAL_SERVER_ERROR, "missing byte result"))?;
        return Ok(([(header::CONTENT_TYPE, "application/octet-stream")], bytes).into_response());
    }
    let output_payload = out.output_bytes.map(output_text);
    Ok((
        status,
        Json(Trace {
            node: &node.name,
            function: &name,
            sample: out.sample,
            output_payload,
            trace_id,
        }),
    )
        .into_response())
}

async fn metrics(State(node): State<Arc<Node>>) -> impl IntoResponse {
    let snapshot: Vec<(String, Arc<Function>)> = node
        .functions
        .read()
        .map(|g| g.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
        .unwrap_or_default();
    let mut out = String::new();
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    telemetry::render_process(&mut out, &node.name);
    if let Some(export) = &node.logger.export {
        export.render(&mut out, &node.name);
    }
    if let Some(store) = &node.deployments.store {
        store.jobs.render(&mut out, &node.name);
    }
    for (name, f) in &snapshot {
        let labels = format!(
            r#"node="{}",function="{name}",class="{}""#,
            node.name, f.class
        );
        f.stats.render(&mut out, &labels);
        if let Some(queue) = &f.queue {
            use std::fmt::Write;
            let _ = writeln!(out, "was_queue_depth{{{labels}}} {}", queue.len());
            let _ = writeln!(
                out,
                "was_queue_capacity{{{labels}}} {}",
                queue.capacity().expect("bounded queue")
            );
        }
    }
    let _ = std::fmt::Write::write_fmt(
        &mut out,
        format_args!(
            "was_log_drops_total{{node=\"{}\"}} {}\n",
            node.name,
            node.logger.dropped()
        ),
    );
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        out,
    )
}

async fn traces(State(node): State<Arc<Node>>) -> Result<axum::response::Response, Error> {
    trace_response(&node, None)
}

async fn named_traces(
    State(node): State<Arc<Node>>,
    Path(name): Path<String>,
) -> Result<axum::response::Response, Error> {
    trace_response(&node, Some(name))
}

fn trace_response(node: &Node, name: Option<String>) -> Result<axum::response::Response, Error> {
    let snapshot: Vec<_> = {
        let functions = node
            .functions
            .read()
            .map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "state poisoned"))?;
        match name {
            Some(name) => {
                let function = functions
                    .get(&name)
                    .ok_or((StatusCode::NOT_FOUND, "unknown function"))?;
                vec![(name, function.clone())]
            }
            None => functions
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        }
    };
    let mut events = Vec::new();
    for (name, f) in &snapshot {
        for sample in f.stats.snapshot() {
            events.push(Trace {
                node: &node.name,
                function: name,
                sample,
                output_payload: None,
                trace_id: trace_string(sample.trace_id),
            });
        }
    }
    events.sort_unstable_by_key(|event| event.sample.id);
    Ok(Json(events).into_response())
}

const IF_CACHE_TTL: Duration = Duration::from_secs(5);

struct LocalAddrs {
    refreshed: Option<Instant>,
    addrs: HashSet<IpAddr>,
}

fn is_local_interface(ip: IpAddr) -> bool {
    let ip = ip.to_canonical();
    static CACHE: OnceLock<RwLock<LocalAddrs>> = OnceLock::new();
    let lock = CACHE.get_or_init(|| {
        RwLock::new(LocalAddrs {
            refreshed: None,
            addrs: HashSet::new(),
        })
    });
    if let Ok(guard) = lock.read()
        && guard.refreshed.is_some_and(|t| t.elapsed() < IF_CACHE_TTL)
    {
        return guard.addrs.contains(&ip);
    }
    let Ok(mut guard) = lock.write() else {
        return true;
    };
    if guard.refreshed.is_some_and(|t| t.elapsed() < IF_CACHE_TTL) {
        return guard.addrs.contains(&ip);
    }
    let Ok(ifaces) = if_addrs::get_if_addrs() else {
        guard.refreshed = None;
        return true;
    };
    guard.addrs = ifaces.into_iter().map(|i| i.ip().to_canonical()).collect();
    guard.refreshed = Some(Instant::now());
    guard.addrs.contains(&ip)
}

async fn remote_only(
    axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<SocketAddr>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let source = peer.ip().to_canonical();
    if source.is_loopback() || is_local_interface(source) {
        return (
            StatusCode::FORBIDDEN,
            "use shared memory for local requests",
        )
            .into_response();
    }
    next.run(request).await
}

#[cfg(unix)]
fn install_signal_handlers() {
    extern "C" fn on_signal(_: std::ffi::c_int) {
        was_ipc::request_stop();
    }
    unsafe extern "C" {
        fn signal(sig: std::ffi::c_int, handler: extern "C" fn(std::ffi::c_int)) -> usize;
    }
    const SIGINT: std::ffi::c_int = 2;
    const SIGTERM: std::ffi::c_int = 15;
    unsafe {
        signal(SIGINT, on_signal);
        signal(SIGTERM, on_signal);
    }
}
