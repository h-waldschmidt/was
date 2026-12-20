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

/// Validated W3C context carried through admission without a heap allocation.
#[derive(Clone, Copy)]
pub(crate) struct TraceContext {
    id: [u8; 32],
    parent: std::num::NonZeroU64,
}

fn extract_trace(headers: &HeaderMap) -> Option<TraceContext> {
    let mut values = headers.get_all("traceparent").iter();
    let raw = values.next()?.to_str().ok()?;
    if values.next().is_some() {
        return None;
    }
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
        || !flags.bytes().all(|b| b.is_ascii_hexdigit())
        || trace_id.bytes().all(|b| b == b'0')
        || !span_id.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return None;
    }
    let mut id: [u8; 32] = trace_id.as_bytes().try_into().ok()?;
    id.make_ascii_lowercase();
    let parent = std::num::NonZeroU64::new(u64::from_str_radix(span_id, 16).ok()?)?;
    Some(TraceContext { id, parent })
}

type Error = (StatusCode, &'static str);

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
    let trace = extract_trace(&headers);
    let trace_id = trace_string(trace.map(|ctx| ctx.id));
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
                trace,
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
    let trace = extract_trace(&headers);
    let trace_id = trace_string(trace.map(|ctx| ctx.id));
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
            trace,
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

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    #[cfg(unix)]
    install_signal_handlers();
    network::check_fd_budget();
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let path =
        match args.as_slice() {
            [config] => config,
            [command, src, dst] if command == "backup" || command == "restore" => {
                storage::snapshot(src.as_ref(), dst.as_ref(), command == "restore")?;
                return Ok(());
            }
            _ => return Err(
                "usage: was-node CONFIG.json | backup STATE_DIR OUT_FILE | restore BACKUP NEW_DIR"
                    .into(),
            ),
        };
    let config: Config = serde_json::from_slice(&fs::read(path)?)?;
    if !scheduler::valid_name(&config.node) || config.functions.len() > MAX_FUNCTIONS {
        return Err("invalid node ID or function count (0..=32)".into());
    }
    let tls = network::server_tls(
        config.tls_cert.as_deref(),
        config.tls_key.as_deref(),
        config.tls_client_ca.as_deref(),
    )
    .map_err(|e| format!("worker TLS: {e}"))?;
    if tls.is_some() && config.listen.is_none() {
        return Err("server TLS requires a remote listener".into());
    }
    let auth_token = config.auth_token.filter(|s| !s.is_empty()).or_else(|| {
        std::env::var("WAS_AUTH_TOKEN")
            .ok()
            .filter(|s| !s.is_empty())
    });
    let admin_token = config.admin_token.filter(|s| !s.is_empty()).or_else(|| {
        std::env::var("WAS_ADMIN_TOKEN")
            .ok()
            .filter(|s| !s.is_empty())
    });
    let auth = AuthConfig {
        data_token: auth_token,
        admin_token,
    };
    if config.listen.is_some() {
        auth.validate(tls.is_some(), config.allow_anonymous)?;
    }
    let mut sched_targets = Vec::new();
    let mut seen_scheds = HashSet::new();
    if let Some(s) = config.scheduler.filter(|s| !s.is_empty())
        && seen_scheds.insert(s.clone())
    {
        sched_targets.push(s);
    }
    for s in config.schedulers {
        if s.is_empty() {
            return Err("empty entry in schedulers list".into());
        }
        if seen_scheds.insert(s.clone()) {
            sched_targets.push(s);
        }
    }
    if sched_targets.len() > 8 {
        return Err("at most 8 schedulers may be configured".into());
    }
    if config.functions.iter().any(|s| s.fenced) && sched_targets.len() != 1 {
        return Err("fenced periodic functions require exactly one configured scheduler".into());
    }
    let interval = Duration::from_millis(config.heartbeat_ms.unwrap_or(5000).clamp(500, 60000));
    let mut jobs = match &config.spiffe_registration {
        Some(config) => jobs::Pools::scoped(&config.job_quotas)?,
        None => jobs::Pools::default(),
    };
    let workload = if let Some(registration) = config.spiffe_registration {
        if !sched_targets.is_empty()
            || config.listen.is_some()
            || config.capacity.is_some()
            || auth.data_token.is_some()
            || auth.admin_token.is_some()
            || config.allow_anonymous
            || std::env::var_os("WAS_SCHEDULER_TOKEN").is_some()
        {
            return Err("SPIFFE registration requires a private worker without legacy scheduling, credentials or capacity".into());
        }
        if config
            .heartbeat_ms
            .is_some_and(|ms| !(500..=60000).contains(&ms))
        {
            return Err("SPIFFE heartbeat_ms must be 500..60000".into());
        }
        Some(
            registration
                .prepare(config.node.clone(), interval)
                .await
                .map_err(|e| format!("SPIFFE registration: {e}"))?,
        )
    } else {
        None
    };
    let engine = guest::engine()?;
    let mut startup = deployment::Startup::prepare(
        &engine,
        &config.node,
        workload.as_ref().map(|worker| worker.identity.as_str()),
        config.storage,
        config.functions,
    )?;
    let remote = if let Some(endpoint) = config.listen {
        let mut addresses = tokio::net::lookup_host(&endpoint).await?;
        let addr = addresses.next().ok_or("listen name has no address")?;
        if addresses.next().is_some() {
            return Err("listen name must resolve to one interface".into());
        }
        if addr.ip().is_loopback()
            || addr.ip().is_unspecified()
            || addr.ip().is_multicast()
            || addr.ip().to_canonical() != addr.ip()
        {
            return Err("listen requires an explicit remote-facing interface IP".into());
        }
        Some(tokio::net::TcpListener::bind(addr).await?)
    } else {
        None
    };
    let local = was_ipc::Listener::bind(&config.node)?;
    let name = config.node.clone();
    let epoch = Instant::now();
    let mut functions = BTreeMap::new();
    let mut fenced_periodic = Vec::new();
    let mut periodic_starts = Vec::new();
    let async_logger = Arc::new(logger::AsyncLogger::from_env(&name, epoch)?);
    for deployment::Prepared {
        spec,
        mut pool,
        revision,
    } in startup.prepared.drain(..)
    {
        for guest in &mut pool.executors {
            guest.attach_logger(&async_logger, &name, &spec.name);
        }
        let is_fenced = spec.fenced;
        let fn_name = spec.name.clone();
        let slots = startup
            .deployments
            .reserve(pool.executors.len())
            .map_err(|(_, message)| message)?;
        let (mut func, start) =
            scheduler::launch_pool(spec, pool, epoch, slots, async_logger.export.as_ref())?;
        periodic_starts.extend(start);
        func.revision = revision;
        let func = Arc::new(func);
        if is_fenced {
            fenced_periodic.push((
                fn_name.clone(),
                func.stop.clone(),
                func.lease_until_ns.clone(),
            ));
        }
        functions.insert(fn_name, func);
    }

    let deployments = startup.finish(&mut jobs, &config.node)?;
    for (name, f) in &functions {
        deployments.advertise(name, f.queue.as_ref().map(|_| &f.build));
    }
    let inventory = deployments.inventory();
    let async_inflight = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/metrics", get(metrics))
        .route("/traces", get(traces))
        .route("/functions", get(list_functions).post(deploy_function))
        .route("/functions/{name}", delete(delete_function))
        .route("/functions/{name}/revisions", get(deployment::history))
        .route(
            "/functions/{name}/replace/{revision}",
            post(deployment::replace_module),
        )
        .route(
            "/functions/{name}/rollback/{revision}",
            post(deployment::rollback),
        )
        .route("/invoke/{name}", post(invoke))
        .route("/invoke/{name}/build/{build}", post(invoke_build))
        .route(
            "/raw/{name}/build/{build}",
            post(invoke_raw_build).layer(DefaultBodyLimit::max(guest::MAX_PAYLOAD)),
        )
        .route(
            "/raw/{name}",
            post(invoke_raw).layer(DefaultBodyLimit::max(guest::MAX_PAYLOAD)),
        )
        .route("/pipeline", post(run_pipeline))
        .route("/async/{name}", post(invoke_async))
        .route("/jobs/{id}", get(get_job))
        .layer(DefaultBodyLimit::max(512 << 10));
    let state = Arc::new(Node {
        name: config.node,
        engine,
        epoch,
        functions: RwLock::new(functions),
        deployments,
        async_inflight: async_inflight.clone(),
        jobs,
        logger: async_logger,
    });
    // Scope-aware proxy endpoints are IPC-only. Keep them off the public worker listener.
    let local_app = app
        .clone()
        .route(
            "/functions/{name}",
            post(deploy_named).layer(DefaultBodyLimit::max(512 << 10)),
        )
        .route("/clients/{owner}/async/{name}", post(scoped_async))
        .route("/clients/{owner}/jobs/{name}/{id}", get(named_job))
        .route("/traces/{name}", get(named_traces))
        .with_state(state.clone());
    let app = app.with_state(state);
    // Validate all registrations before spawning any background tasks.
    let mut registrations = Vec::with_capacity(sched_targets.len());
    if !sched_targets.is_empty() {
        // A scheduler credential is distinct from this worker's inbound admin secret.
        let token = std::env::var("WAS_SCHEDULER_TOKEN")
            .ok()
            .filter(|t| !t.is_empty());
        let bound_remote = remote.as_ref().map(|l| l.local_addr()).transpose()?;
        for sched in sched_targets {
            let registration = heartbeat::Registration::new(
                &sched,
                &name,
                bound_remote,
                tls.is_some(),
                config.capacity,
                token.as_deref(),
            )
            .map_err(|e| format!("scheduler registration ({sched}): {e}"))?;
            registrations.push(registration);
        }
    }
    let mut heartbeat_handles = Vec::with_capacity(registrations.len() + fenced_periodic.len());
    let lease_client = registrations.first().map(|r| Arc::new(r.clone_target()));
    for r in registrations {
        heartbeat_handles.push(tokio::spawn(r.run(interval, inventory.clone())));
    }
    if let Some(client) = lease_client {
        for (fn_name, fn_stop, until_ns) in fenced_periodic {
            let c = client.clone();
            let holder = name.clone();
            heartbeat_handles.push(tokio::spawn(async move {
                c.run_periodic_lease(fn_name, holder, 5000, epoch, fn_stop, until_ns)
                    .await;
            }));
        }
    }
    let handle = tokio::runtime::Handle::current();
    let (local_err_tx, local_err_rx) = std::sync::mpsc::sync_channel::<String>(1);
    let ipc_thread = std::thread::Builder::new()
        .name("local-ipc".into())
        .spawn(move || {
            if let Err(e) = local::serve(local, local_app, handle) {
                let msg = format!("local service stopped: {e}");
                eprintln!("{msg}");
                let _ = local_err_tx.try_send(msg);
                was_ipc::request_stop();
            }
        })?;
    for start in periodic_starts {
        start
            .send(())
            .map_err(|_| "periodic worker stopped during startup")?;
    }
    eprintln!("listening on shm://{name}");
    if let Some(worker) = workload {
        heartbeat_handles.push(tokio::spawn(worker.run(inventory)));
    }
    let mut serve_result = Ok(());
    if let Some(listener) = remote {
        eprintln!("remote listener on {}", listener.local_addr()?);
        let remote_sem = Arc::new(tokio::sync::Semaphore::new(REMOTE_MAX_IN_FLIGHT));
        let network = app
            .layer(axum::middleware::from_fn(remote_request_timeout))
            .layer(axum::middleware::from_fn_with_state(
                remote_sem,
                remote_concurrency_limit,
            ))
            .layer(axum::middleware::from_fn_with_state(
                Arc::new(auth),
                require_bearer_auth,
            ))
            .layer(axum::middleware::from_fn(remote_only));
        serve_result = network::serve(listener, network, tls).await;
        was_ipc::request_stop();
    } else {
        network::stopped().await;
    }
    // Allow the two-second drain request to finish after stop detection.
    let hb_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    for hb in &mut heartbeat_handles {
        if tokio::time::timeout_at(hb_deadline, &mut *hb)
            .await
            .is_err()
        {
            hb.abort();
        }
    }
    let _ = ipc_thread.join();
    // Drain in-flight invoke_async completion tasks so JobStore and AsyncLogger flush cleanly.
    let async_deadline = Instant::now() + Duration::from_secs(5);
    while async_inflight.load(Acquire) > 0 && Instant::now() < async_deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    serve_result?;
    if let Ok(local_err) = local_err_rx.try_recv() {
        return Err(local_err.into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::Query;
    use jobs::http::{JobQuery, job_response};
    use uuid::Uuid;

    #[test]
    fn payload_limit_counts_utf8_bytes_before_admission() {
        let input = |extra| Input::Bytes {
            payload: "é".repeat(guest::MAX_PAYLOAD / 2 + extra),
        };
        assert!(validated_payload(Abi::Bytes, input(0)).is_ok());
        assert!(matches!(
            validated_payload(Abi::Bytes, input(1)),
            Err((StatusCode::PAYLOAD_TOO_LARGE, _))
        ));
    }

    #[tokio::test]
    async fn network_rejects_local_peers() {
        use tower::ServiceExt;
        let app = Router::new()
            .route("/health", get(|| async { "ok" }))
            .layer(axum::middleware::from_fn(remote_only));
        for (addr, expected) in [
            ("127.0.0.1:123", 403),
            ("[::1]:123", 403),
            ("[::ffff:127.0.0.1]:123", 403),
            ("192.0.2.15:123", 200),
        ] {
            let req = axum::http::Request::builder()
                .uri("/health")
                .extension(axum::extract::ConnectInfo(
                    addr.parse::<SocketAddr>().unwrap(),
                ))
                .body(axum::body::Body::empty())
                .unwrap();
            assert_eq!(app.clone().oneshot(req).await.unwrap().status(), expected);
        }
        for iface in if_addrs::get_if_addrs().unwrap() {
            let req = axum::http::Request::builder()
                .uri("/health")
                .extension(axum::extract::ConnectInfo(SocketAddr::new(iface.ip(), 123)))
                .body(axum::body::Body::empty())
                .unwrap();
            assert_eq!(app.clone().oneshot(req).await.unwrap().status(), 403);
        }
    }

    #[test]
    fn trace_context_keeps_the_parent_and_rejects_ambiguous_values() {
        let mut headers = HeaderMap::new();
        let raw = "00-4bf92f3577b34da6a3ce929d0e0e4736-000000000000000a-01";
        headers.insert("traceparent", raw.parse().unwrap());
        let trace = extract_trace(&headers).unwrap();
        assert_eq!(trace.parent.get(), 10);
        assert_eq!(&trace.id, b"4bf92f3577b34da6a3ce929d0e0e4736");
        headers.append("traceparent", raw.parse().unwrap());
        assert!(extract_trace(&headers).is_none());
        for invalid in ["0000000000000000", "+00000000000000a", "0123456789abcdeg"] {
            let bad = raw.replace("000000000000000a", invalid);
            headers.insert("traceparent", bad.parse().unwrap());
            assert!(extract_trace(&headers).is_none());
        }
    }

    #[tokio::test]
    async fn full_queue_rejects_without_waiting() {
        let (tx, _rx) = crossbeam_channel::bounded(1);
        let (reply, _) = oneshot::channel();
        tx.try_send(Job {
            input: Payload::I32(0),
            trace: None,
            release: Instant::now(),
            reply,
        })
        .unwrap();
        let stats = Arc::new(telemetry::Stats::new());
        let function = Arc::new(Function {
            build: artifact::Build {
                sha256: "1".repeat(64),
                contract_sha256: "2".repeat(64),
            },
            revision: None,
            schema: None,
            class: "rt".into(),
            abi: Abi::I32,
            stateful: false,
            max_queue_us: None,
            concurrency: 1,
            queue: Some(tx),
            stats: stats.clone(),
            stop: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            lease_until_ns: Arc::new(std::sync::atomic::AtomicU64::new(u64::MAX)),
        });
        let node = Node {
            name: "test".into(),
            engine: guest::engine().unwrap(),
            epoch: Instant::now(),
            functions: RwLock::new(BTreeMap::from([("inc".into(), function)])),
            deployments: deployment::Deployments::default(),
            async_inflight: Arc::new(AtomicUsize::new(0)),
            jobs: jobs::Pools::default(),
            logger: Arc::new(logger::AsyncLogger::disabled()),
        };
        let result = invoke(
            State(Arc::new(node)),
            Path("inc".into()),
            HeaderMap::new(),
            Json(Input::I32 { input: 1 }),
        )
        .await;
        let response = result.unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()["was-admission"], "rejected");
        assert_eq!(stats.rejected.load(Relaxed), 1);
    }

    #[tokio::test]
    async fn invoke_bytes_roundtrip_and_abi_mismatch() {
        let eng = guest::engine().unwrap();
        let wasm = wat::parse_str(
            r#"(module
                (memory (export "memory") 1)
                (func (export "alloc") (param i32) (result i32) i32.const 1024)
                (func (export "run_bytes") (param $ptr i32) (param $len i32) (result i64)
                    (i64.or (i64.shl (i64.extend_i32_u (local.get $ptr)) (i64.const 32))
                            (i64.extend_i32_u (local.get $len)))))"#,
        )
        .unwrap();
        let g = guest::Guest::load(&eng, &wasm, 10_000).unwrap();
        let spec: Spec =
            serde_json::from_str(r#"{"name":"echo","module":"x","class":"best_effort"}"#).unwrap();
        let f = Arc::new(scheduler::launch(spec, g, Instant::now()).unwrap());
        let node = Arc::new(Node {
            name: "test".into(),
            engine: eng,
            epoch: Instant::now(),
            functions: RwLock::new(BTreeMap::from([("echo".into(), f)])),
            deployments: deployment::Deployments::default(),
            async_inflight: Arc::new(AtomicUsize::new(0)),
            jobs: jobs::Pools::default(),
            logger: Arc::new(logger::AsyncLogger::disabled()),
        });

        use tower::ServiceExt;
        let app = Router::new()
            .route(
                "/raw/{name}",
                post(invoke_raw).layer(DefaultBodyLimit::max(guest::MAX_PAYLOAD)),
            )
            .layer(DefaultBodyLimit::max(512 << 10))
            .with_state(node.clone());
        let request = axum::http::Request::post("/raw/echo")
            .body(axum::body::Body::from(vec![0; guest::MAX_PAYLOAD + 1]))
            .unwrap();
        assert_eq!(
            app.oneshot(request).await.unwrap().status(),
            StatusCode::PAYLOAD_TOO_LARGE
        );

        // Mismatched i32 input to byte-payload function -> 400.
        let bad = invoke(
            State(node.clone()),
            Path("echo".into()),
            HeaderMap::new(),
            Json(Input::I32 { input: 1 }),
        )
        .await;
        assert_eq!(bad.unwrap_err().0, StatusCode::BAD_REQUEST);

        // Matching payload with W3C traceparent -> 200 with echoed output_payload and trace_id.
        let mut hdrs = HeaderMap::new();
        hdrs.insert(
            "traceparent",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
                .parse()
                .unwrap(),
        );
        let ok = invoke(
            State(node.clone()),
            Path("echo".into()),
            hdrs,
            Json(Input::Bytes {
                payload: "hello json".into(),
            }),
        )
        .await
        .unwrap();
        assert_eq!(ok.status(), StatusCode::OK);
        let body = axum::body::to_bytes(ok.into_body(), 4096).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["status"], "ok");
        assert_eq!(json["output_payload"], "hello json");
        assert_eq!(json["trace_id"], "4bf92f3577b34da6a3ce929d0e0e4736");
        let history = traces(State(node)).await.into_response();
        let body = axum::body::to_bytes(history.into_body(), 4096)
            .await
            .unwrap();
        let records: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(records[0]["trace_id"], json["trace_id"]);
        assert_eq!(records[0]["id"], json["id"]);
    }

    #[tokio::test]
    async fn async_invoke_returns_202_and_completes_job() {
        let eng = guest::engine().unwrap();
        let wasm = wat::parse_str(
            r#"(module (func (export "run") (param i32) (result i32) local.get 0 i32.const 1 i32.add))"#,
        )
        .unwrap();
        let g = guest::Guest::load(&eng, &wasm, 10_000).unwrap();
        let spec: Spec =
            serde_json::from_str(r#"{"name":"inc","module":"x","class":"best_effort"}"#).unwrap();
        let f = Arc::new(scheduler::launch(spec, g, Instant::now()).unwrap());
        let node = Arc::new(Node {
            name: "test".into(),
            engine: eng,
            epoch: Instant::now(),
            functions: RwLock::new(BTreeMap::from([("inc".into(), f)])),
            deployments: deployment::Deployments::default(),
            async_inflight: Arc::new(AtomicUsize::new(0)),
            jobs: jobs::Pools::default(),
            logger: Arc::new(logger::AsyncLogger::disabled()),
        });

        let mut hdrs = HeaderMap::new();
        hdrs.insert(
            "traceparent",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
                .parse()
                .unwrap(),
        );
        let resp = invoke_async(
            State(node.clone()),
            Path("inc".into()),
            hdrs,
            Json(Input::I32 { input: 41 }),
        )
        .await
        .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let body = axum::body::to_bytes(resp.into_body(), 4096).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["trace_id"], "4bf92f3577b34da6a3ce929d0e0e4736");
        let job_id: Uuid = serde_json::from_value(v["job_id"].clone()).unwrap();
        assert_eq!(job_id.get_version_num(), 4);
        let wrong = job_response(
            &node,
            None,
            job_id,
            Some("other"),
            JobQuery { wait_ms: 1000 },
        )
        .await
        .unwrap_err();
        assert_eq!(wrong.0, StatusCode::NOT_FOUND);
        let removed = node.functions.write().unwrap().remove("inc").unwrap();
        // The completion task cannot run until this current-thread test yields.
        assert!(Arc::strong_count(&removed) > 1);
        drop(removed);

        let jr = get_job(
            State(node.clone()),
            Path(job_id),
            Query(JobQuery { wait_ms: 1000 }),
        )
        .await
        .unwrap();
        let jb = axum::body::to_bytes(jr.into_body(), 4096).await.unwrap();
        let final_json: serde_json::Value = serde_json::from_slice(&jb).unwrap();
        assert_eq!(
            job_response(&node, None, job_id, Some("inc"), JobQuery::default())
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(final_json["status"], "ok");
        assert_eq!(final_json["output"], 42);
        assert_eq!(final_json["job_id"], v["job_id"]);
        assert_eq!(final_json["trace_id"], v["trace_id"]);
        assert!(final_json["invocation_id"].is_u64());
    }

    #[test]
    fn remote_tokens_require_tls_and_distinct_roles() {
        let mut auth = AuthConfig {
            data_token: None,
            admin_token: None,
        };
        assert!(auth.validate(true, false).is_err());
        assert!(auth.validate(false, true).is_ok());
        auth.data_token = Some("data".into());
        assert!(auth.validate(false, true).is_err());
        auth.admin_token = auth.data_token.clone();
        assert!(auth.validate(true, false).is_err());
        auth.admin_token = Some("admin".into());
        assert!(auth.validate(true, false).is_ok());
    }

    #[tokio::test]
    async fn remote_management_requires_an_explicit_admin_token() {
        use tower::ServiceExt;
        for data_token in [None, Some("data".to_owned())] {
            let app = Router::new()
                .route("/functions", post(|| async { "deployed" }))
                .route("/functions/{name}", delete(|| async { "deleted" }))
                .layer(axum::middleware::from_fn_with_state(
                    Arc::new(AuthConfig {
                        data_token,
                        admin_token: None,
                    }),
                    require_bearer_auth,
                ));
            for (method, path) in [("POST", "/functions"), ("DELETE", "/functions/inc")] {
                let req = axum::http::Request::builder()
                    .method(method)
                    .uri(path)
                    .header(header::AUTHORIZATION, "Bearer data")
                    .body(axum::body::Body::empty())
                    .unwrap();
                assert_eq!(app.clone().oneshot(req).await.unwrap().status(), 403);
            }
        }
    }

    #[tokio::test]
    async fn bearer_auth_protects_remote_routes_except_health() {
        use tower::ServiceExt;
        let app = Router::new()
            .route("/health", get(|| async { "ok" }))
            .route("/metrics", get(|| async { "m" }))
            .route("/functions", post(|| async { "deployed" }))
            .layer(axum::middleware::from_fn_with_state(
                Arc::new(AuthConfig {
                    data_token: Some("s3cr3t".to_string()),
                    admin_token: Some("adm1n".to_string()),
                }),
                require_bearer_auth,
            ));

        // /health is exempt.
        let h = axum::http::Request::builder()
            .uri("/health")
            .body(axum::body::Body::empty())
            .unwrap();
        assert_eq!(app.clone().oneshot(h).await.unwrap().status(), 200);

        // Missing token -> 401.
        let m1 = axum::http::Request::builder()
            .uri("/metrics")
            .body(axum::body::Body::empty())
            .unwrap();
        assert_eq!(app.clone().oneshot(m1).await.unwrap().status(), 401);

        let duplicate = axum::http::Request::builder()
            .uri("/metrics")
            .header(header::AUTHORIZATION, "Bearer s3cr3t")
            .header(header::AUTHORIZATION, "Bearer adm1n")
            .body(axum::body::Body::empty())
            .unwrap();
        let response = app.clone().oneshot(duplicate).await.unwrap();
        assert_eq!(response.status(), 401);
        assert!(response.headers().contains_key(header::WWW_AUTHENTICATE));

        // Wrong token -> 401.
        let m2 = axum::http::Request::builder()
            .uri("/metrics")
            .header(header::AUTHORIZATION, "Bearer wrong")
            .body(axum::body::Body::empty())
            .unwrap();
        assert_eq!(app.clone().oneshot(m2).await.unwrap().status(), 401);

        // Valid data token -> 200 on /metrics, 401 on admin POST /functions.
        let m3 = axum::http::Request::builder()
            .uri("/metrics")
            .header(header::AUTHORIZATION, "Bearer s3cr3t")
            .body(axum::body::Body::empty())
            .unwrap();
        assert_eq!(app.clone().oneshot(m3).await.unwrap().status(), 200);

        let a1 = axum::http::Request::builder()
            .method("POST")
            .uri("/functions")
            .header(header::AUTHORIZATION, "Bearer s3cr3t")
            .body(axum::body::Body::empty())
            .unwrap();
        assert_eq!(app.clone().oneshot(a1).await.unwrap().status(), 401);

        // Valid admin token -> 200 on POST /functions.
        let a2 = axum::http::Request::builder()
            .method("POST")
            .uri("/functions")
            .header(header::AUTHORIZATION, "Bearer adm1n")
            .body(axum::body::Body::empty())
            .unwrap();
        assert_eq!(app.clone().oneshot(a2).await.unwrap().status(), 200);
    }

    #[tokio::test]
    async fn remote_concurrency_limit_rejects_when_saturated() {
        use tower::ServiceExt;
        let sem = Arc::new(tokio::sync::Semaphore::new(1));
        let held = sem.clone().acquire_owned().await.unwrap();
        let app = Router::new()
            .route("/health", get(|| async { "ok" }))
            .layer(axum::middleware::from_fn_with_state(
                sem,
                remote_concurrency_limit,
            ));

        let req = axum::http::Request::builder()
            .uri("/health")
            .body(axum::body::Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(resp.headers()["was-admission"], "rejected");

        drop(held);
        let req2 = axum::http::Request::builder()
            .uri("/health")
            .body(axum::body::Body::empty())
            .unwrap();
        assert_eq!(app.oneshot(req2).await.unwrap().status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn pipeline_chains_functions_in_process_and_stops_on_trap() {
        let eng = guest::engine().unwrap();
        let inc_wasm = wat::parse_str(
            r#"(module (func (export "run") (param i32) (result i32) local.get 0 i32.const 1 i32.add))"#,
        )
        .unwrap();
        let sq_wasm = wat::parse_str(
            r#"(module (func (export "run") (param i32) (result i32) local.get 0 local.get 0 i32.mul))"#,
        )
        .unwrap();
        let trap_wasm = wat::parse_str(
            r#"(module (func (export "run") (param i32) (result i32) unreachable))"#,
        )
        .unwrap();
        let mk = |name: &str, wasm: &[u8]| {
            let g = guest::Guest::load(&eng, wasm, 10_000).unwrap();
            let spec: Spec = serde_json::from_str(&format!(
                r#"{{"name":"{name}","module":"x","class":"best_effort"}}"#
            ))
            .unwrap();
            Arc::new(scheduler::launch(spec, g, Instant::now()).unwrap())
        };
        let node = Arc::new(Node {
            name: "pipe-test".into(),
            engine: eng.clone(),
            epoch: Instant::now(),
            functions: RwLock::new(BTreeMap::from([
                ("inc".into(), mk("inc", &inc_wasm)),
                ("sq".into(), mk("sq", &sq_wasm)),
                ("trap".into(), mk("trap", &trap_wasm)),
            ])),
            deployments: deployment::Deployments::default(),
            async_inflight: Arc::new(AtomicUsize::new(0)),
            jobs: jobs::Pools::default(),
            logger: Arc::new(logger::AsyncLogger::disabled()),
        });

        // Happy path: inc(5) -> 6 -> sq(6) -> 36
        let mut headers = HeaderMap::new();
        headers.insert(
            "traceparent",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
                .parse()
                .unwrap(),
        );
        let resp = run_pipeline(
            State(node.clone()),
            headers,
            Json(PipelineRequest {
                steps: vec!["inc".into(), "sq".into()],
                input: Some(5),
                payload: None,
            }),
        )
        .await
        .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 4096).await.unwrap();
        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["output"], 36);
        assert_eq!(v["steps"].as_array().unwrap().len(), 2);
        let history = traces(State(node.clone())).await.into_response();
        let body = axum::body::to_bytes(history.into_body(), 4096)
            .await
            .unwrap();
        let records: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["trace_id"], "4bf92f3577b34da6a3ce929d0e0e4736");
        for i in 0..2 {
            assert_eq!(records[i]["trace_id"], v["trace_id"]);
            assert_eq!(records[i]["id"], v["steps"][i]["id"]);
        }

        // Trap in stage 1 stops before stage 2 and returns 422.
        let resp2 = run_pipeline(
            State(node),
            HeaderMap::new(),
            Json(PipelineRequest {
                steps: vec!["trap".into(), "sq".into()],
                input: Some(5),
                payload: None,
            }),
        )
        .await
        .unwrap();
        assert_eq!(resp2.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let body2 = axum::body::to_bytes(resp2.into_body(), 4096).await.unwrap();
        let v2: serde_json::Value = serde_json::from_slice(&body2).unwrap();
        assert_eq!(v2["steps"].as_array().unwrap().len(), 1);
    }
}
