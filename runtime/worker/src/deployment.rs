//! Deployment validation, admission and publication. Only lifecycle changes
//! take the async lock. Readers pin a generation with an Arc and release the
//! registry lock before doing any work.
mod startup;
use crate::{
    Error, MAX_FUNCTIONS, MAX_POOL_SLOTS, Node, guest,
    scheduler::{self, Spec},
    storage::{Publication, Revision, Store},
};
use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
};
use serde::{Deserialize, Serialize};
pub(super) use startup::{Prepared, Startup};
use std::{
    collections::{BTreeMap, HashSet},
    sync::Arc,
};
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore, watch};
use uuid::Uuid;

pub(super) struct Deployments {
    lock: Arc<Mutex<()>>,
    slots: Arc<Semaphore>,
    fenced: HashSet<String>,
    callable: watch::Sender<BTreeMap<String, crate::artifact::Build>>,
    pub(super) store: Option<Arc<Store>>,
}

impl Default for Deployments {
    fn default() -> Self {
        Self {
            lock: Arc::default(),
            slots: Arc::new(Semaphore::new(scheduler::MAX_RESIDENT_SLOTS)),
            fenced: HashSet::new(),
            callable: watch::channel(BTreeMap::new()).0,
            store: None,
        }
    }
}

impl Deployments {
    pub(super) fn inventory(&self) -> crate::heartbeat::Inventory {
        self.callable.subscribe()
    }

    // Called in publication order, after commit, outside the registry lock.
    // A slow scheduler only needs the latest snapshot. Never queue changes
    // or hold a reference to a retiring function on its behalf.
    pub(super) fn advertise(&self, name: &str, build: Option<&crate::artifact::Build>) {
        self.callable.send_if_modified(|inventory| match build {
            Some(build) if inventory.get(name) != Some(build) => {
                inventory.insert(name.to_owned(), build.clone());
                true
            }
            Some(_) => false,
            None => inventory.remove(name).is_some(),
        });
    }

    pub(super) fn from_config(specs: &[Spec]) -> Self {
        Self {
            fenced: specs
                .iter()
                .filter(|s| s.fenced)
                .map(|s| s.name.clone())
                .collect(),
            ..Self::default()
        }
    }

    // Includes preparation and draining generations, even when a stateless
    // worker holds no Wasmtime instance between calls.
    pub(super) fn reserve(&self, count: usize) -> Result<OwnedSemaphorePermit, Error> {
        self.slots
            .clone()
            .try_acquire_many_owned(count as u32)
            .map_err(|_| {
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "previous function generation still draining",
                )
            })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DeployRequest {
    name: String,
    wasm_b64: String,
    #[serde(default)]
    create_only: bool,
    #[serde(default, deserialize_with = "present_revision")]
    if_revision: Option<Uuid>,
    #[serde(default)]
    require_same_interface: bool,
    #[serde(default = "default_class")]
    class: String,
    period_us: Option<u64>,
    deadline_us: Option<u64>,
    max_queue_us: Option<u64>,
    input: Option<i32>,
    fuel: Option<u64>,
    concurrency: Option<usize>,
    #[serde(default)]
    stateful: bool,
    #[serde(default)]
    env: BTreeMap<String, String>,
    #[serde(default)]
    capabilities: Vec<String>,
}

// Omission is unconditional. An explicit null must never disable the check
// when a release script fails to extract the current revision.
fn present_revision<'de, D: serde::Deserializer<'de>>(value: D) -> Result<Option<Uuid>, D::Error> {
    Uuid::deserialize(value).map(Some)
}

fn default_class() -> String {
    "best_effort".into()
}

#[derive(Serialize)]
struct FunctionInfo<'a> {
    #[serde(flatten)]
    build: &'a crate::artifact::Build,
    #[serde(skip_serializing_if = "Option::is_none")]
    revision: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    schema: Option<&'a serde_json::Value>,
    name: &'a str,
    class: &'a str,
    abi: &'static str,
    concurrency: usize,
    stateful: bool,
    periodic: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_queue_us: Option<u64>,
}

fn decode_base64(input: &str) -> Result<Vec<u8>, &'static str> {
    use base64::prelude::*;
    let compact;
    let input = if input.bytes().any(|b| b.is_ascii_whitespace()) {
        compact = input
            .bytes()
            .filter(|b| !b.is_ascii_whitespace())
            .collect::<Vec<_>>();
        compact.as_slice()
    } else {
        input.as_bytes()
    };
    if input.is_empty() {
        return Err("empty module");
    }
    BASE64_STANDARD
        .decode(input)
        .map_err(|_| "invalid base64 module")
}

pub(super) async fn list_functions(
    State(node): State<Arc<Node>>,
) -> Result<axum::response::Response, Error> {
    // Schema serialization may be expensive. Do it outside the registry.
    let snapshot: Vec<_> = node
        .functions
        .read()
        .map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "state poisoned"))?
        .iter()
        .map(|(name, f)| (name.clone(), f.clone()))
        .collect();
    let list: Vec<FunctionInfo<'_>> = snapshot
        .iter()
        .map(|(name, f)| FunctionInfo {
            build: &f.build,
            revision: f.revision,
            schema: f.schema.as_ref(),
            name,
            class: &f.class,
            abi: guest::Guest::abi_name(f.abi),
            concurrency: f.concurrency,
            stateful: f.stateful,
            periodic: f.queue.is_none(),
            max_queue_us: f.max_queue_us,
        })
        .collect();
    Ok(Json(list).into_response())
}

// The proxy authorizes the path. Only the worker decodes deployment JSON.
pub(super) async fn deploy_named(
    state: State<Arc<Node>>,
    Path(name): Path<String>,
    request: Json<DeployRequest>,
) -> Result<axum::response::Response, Error> {
    if request.name != name {
        return Err((
            StatusCode::BAD_REQUEST,
            "deployment name does not match path",
        ));
    }
    deploy_function(state, request).await
}

pub(super) async fn deploy_function(
    State(node): State<Arc<Node>>,
    Json(req): Json<DeployRequest>,
) -> Result<axum::response::Response, Error> {
    install(node, req.name.clone(), Change::Upload(Box::new(req))).await
}

const DISABLED: Error = (StatusCode::CONFLICT, "worker persistence disabled");
const POISONED: Error = (StatusCode::INTERNAL_SERVER_ERROR, "state poisoned");

pub(super) fn storage_error(err: anyhow::Error) -> Error {
    eprintln!("worker storage: {err:#}");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        "worker storage error; verify state before retrying",
    )
}

pub(super) async fn history(
    State(node): State<Arc<Node>>,
    Path(name): Path<String>,
) -> Result<axum::response::Response, Error> {
    let store = node.deployments.store.clone().ok_or(DISABLED)?;
    let guard = node.deployments.lock.clone().lock_owned().await;
    tokio::task::spawn_blocking(move || {
        let _guard = guard;
        let entries = store.history(&name).map_err(storage_error)?;
        if entries.is_empty() {
            return Err((StatusCode::NOT_FOUND, "unknown function history"));
        }
        Ok(Json(entries).into_response())
    })
    .await
    .map_err(|_| POISONED)?
}

pub(super) async fn rollback(
    State(node): State<Arc<Node>>,
    Path((name, id)): Path<(String, Uuid)>,
) -> Result<axum::response::Response, Error> {
    install(node, name, Change::Rollback(id)).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Replacement {
    wasm_b64: String,
}

// Keep the full specification, including secrets, on the worker. A staged
// rollout can update only the bytes of the reviewed active revision.
pub(super) async fn replace_module(
    State(node): State<Arc<Node>>,
    Path((name, id)): Path<(String, Uuid)>,
    Json(body): Json<Replacement>,
) -> Result<axum::response::Response, Error> {
    install(node, name, Change::Replace(id, body.wasm_b64)).await
}

enum Change {
    Upload(Box<DeployRequest>),
    Replace(Uuid, String),
    Rollback(Uuid),
}

impl Change {
    // Called with the deployment lock held through publication. Take only a
    // short registry snapshot here. Compilation never blocks invocations.
    fn check_current(
        &self,
        node: &Node,
        name: &str,
    ) -> Result<Option<Arc<scheduler::Function>>, Error> {
        let (create, expected_id, same_interface) = match self {
            Self::Rollback(_) => return Ok(None),
            Self::Replace(id, _) => (false, Some(*id), true),
            Self::Upload(req) => (req.create_only, req.if_revision, req.require_same_interface),
        };
        if create && (expected_id.is_some() || same_interface) {
            return Err((
                StatusCode::BAD_REQUEST,
                "create_only conflicts with replacement conditions",
            ));
        }
        if !create && expected_id.is_none() && !same_interface {
            return Ok(None);
        }
        let current = node
            .functions
            .read()
            .map_err(|_| POISONED)?
            .get(name)
            .cloned();
        if create && current.is_some() {
            return Err((StatusCode::PRECONDITION_FAILED, "function already deployed"));
        }
        if let Some(expected) = expected_id
            && current.as_ref().and_then(|f| f.revision) != Some(expected)
        {
            return Err((
                StatusCode::PRECONDITION_FAILED,
                "active revision does not match",
            ));
        }
        if !same_interface {
            return Ok(None);
        }
        let current = current.ok_or((
            StatusCode::PRECONDITION_FAILED,
            "no active interface to compare",
        ))?;
        if matches!(self, Self::Replace(..)) && (current.stateful || current.queue.is_none()) {
            return Err((
                StatusCode::PRECONDITION_FAILED,
                "module rollout requires stateless on-demand functions",
            ));
        }
        if current.abi == guest::Abi::Bytes && current.schema.is_none() {
            return Err((
                StatusCode::PRECONDITION_FAILED,
                "active byte function has no declared schema",
            ));
        }
        Ok(Some(current))
    }

    fn prepare(self, node: &Node, name: &str) -> Result<(Spec, Vec<u8>, Publication), Error> {
        let req = match self {
            Self::Rollback(id) | Self::Replace(id, _) => {
                let rev = node
                    .deployments
                    .store
                    .as_ref()
                    .ok_or(DISABLED)?
                    .revision(name, id)
                    .map_err(storage_error)?
                    .ok_or((StatusCode::NOT_FOUND, "unknown revision"))?;
                if let Self::Replace(_, encoded) = self {
                    let bytes =
                        decode_base64(&encoded).map_err(|msg| (StatusCode::BAD_REQUEST, msg))?;
                    return Ok((rev.spec, bytes, Publication::Replace(id)));
                }
                return Ok((rev.spec, rev.bytes, Publication::Rollback(rev.id)));
            }
            Self::Upload(req) => *req,
        };
        let spec = Spec {
            name: req.name.clone(),
            module: String::new(),
            class: req.class,
            period_us: req.period_us,
            deadline_us: req.deadline_us,
            max_queue_us: req.max_queue_us,
            input: req.input,
            fuel: req.fuel,
            concurrency: req.concurrency,
            stateful: req.stateful,
            env: req.env,
            capabilities: req.capabilities,
            fenced: false,
        };
        if !spec.validate() {
            return Err((StatusCode::BAD_REQUEST, "invalid function spec"));
        }
        let bytes = decode_base64(&req.wasm_b64).map_err(|msg| (StatusCode::BAD_REQUEST, msg))?;
        Ok((spec, bytes, Publication::Upload))
    }
}

async fn install(
    node: Arc<Node>,
    name: String,
    change: Change,
) -> Result<axum::response::Response, Error> {
    if node.deployments.fenced.contains(&name) {
        return Err((
            StatusCode::CONFLICT,
            "update fenced functions in worker configuration",
        ));
    }
    let guard = node.deployments.lock.clone().lock_owned().await;
    tokio::task::spawn_blocking(move || {
        // Cancellation cannot split a durable commit from publication or
        // allow a second deployment to pass it. Never hold the registry lock
        // while compiling, launching threads or synchronizing storage.
        let _guard = guard;
        publish(&node, name, change)
    })
    .await
    .map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "deployment task failed"))?
}

fn publish(node: &Node, name: String, change: Change) -> Result<axum::response::Response, Error> {
    let expected_interface = change.check_current(node, &name)?;
    let (spec, bytes, mode) = change.prepare(node, &name)?;
    let concurrency = spec.concurrency.unwrap_or(1);
    {
        let guard = node
            .functions
            .read()
            .map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "state poisoned"))?;
        if !guard.contains_key(&name) && guard.len() >= MAX_FUNCTIONS {
            return Err((StatusCode::CONFLICT, "function limit reached (32)"));
        }
        let used_slots: usize = guard
            .iter()
            .filter(|(k, _)| k.as_str() != name.as_str())
            .map(|(_, f)| f.concurrency)
            .sum();
        if used_slots + concurrency > MAX_POOL_SLOTS {
            return Err((StatusCode::CONFLICT, "instance pool limit reached (128)"));
        }
    }
    let slots = node.deployments.reserve(concurrency)?;
    let mut pool = guest::prepare(&node.engine, &bytes, &spec).map_err(|err| {
        if err.is::<wasmtime::PoolConcurrencyLimitError>() {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                "previous function generation still draining",
            )
        } else if wasmparser::Parser::is_component(&bytes) {
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid or unsupported WIT component",
            )
        } else {
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid wasm module or schema",
            )
        }
    })?;
    // WIT field order is part of the MessagePack contract. Compare full
    // descriptors, including ordered arrays, before starting any new pool.
    if let Some(expected) = expected_interface
        && (pool.executors.first().map(|g| g.abi()) != Some(expected.abi)
            || expected.schema != pool.schema
            || expected.stateful != spec.stateful
            || expected.queue.is_none() != spec.period_us.is_some())
    {
        return Err((
            StatusCode::PRECONDITION_FAILED,
            "function interface changed",
        ));
    }
    for guest in &mut pool.executors {
        guest.attach_logger(&node.logger, &node.name, &spec.name);
    }
    let (mut function, activation) = scheduler::launch_pool(
        spec.clone(),
        pool,
        node.epoch,
        slots,
        node.logger.export.as_ref(),
    )
    .map_err(|err| {
        if err.kind() == std::io::ErrorKind::InvalidInput {
            (StatusCode::BAD_REQUEST, "invalid function configuration")
        } else {
            (StatusCode::SERVICE_UNAVAILABLE, "cannot launch function")
        }
    })?;

    let revision = if let Some(store) = &node.deployments.store {
        let rev = match mode {
            Publication::Rollback(id) => Revision { id, spec, bytes },
            _ => Revision::new(spec, bytes).map_err(storage_error)?,
        };
        store.publish(&rev, mode).map_err(storage_error)?;
        Some(rev.id)
    } else {
        None
    };
    function.revision = revision;
    let stateful = function.stateful;
    let function = Arc::new(function);
    let build = function.build.clone();
    let callable = function.queue.is_some();
    let abi_str = guest::Guest::abi_name(function.abi);
    let prev = {
        let mut guard = node
            .functions
            .write()
            .map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "state poisoned"))?;
        guard.insert(name.clone(), function)
    };
    if let Some(old) = &prev {
        old.retire();
    }
    if let Some(start) = activation {
        start
            .send(())
            .map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "periodic worker stopped"))?;
    }
    node.deployments
        .advertise(&name, callable.then_some(&build));
    let replaced = prev.is_some();
    drop(prev);
    let status = if replaced {
        StatusCode::OK
    } else {
        StatusCode::CREATED
    };
    let mut body = serde_json::json!({
        "node":node.name, "name":name, "abi":abi_str, "stateful":stateful,
        "sha256":build.sha256, "contract_sha256":build.contract_sha256,
        "status": if replaced {"updated"} else {"deployed"},
    });
    if let Some(id) = revision {
        body["revision"] = serde_json::json!(id);
    }
    Ok((status, Json(body)).into_response())
}

pub(super) async fn delete_function(
    State(node): State<Arc<Node>>,
    Path(name): Path<String>,
) -> Result<axum::response::Response, Error> {
    let guard = node.deployments.lock.clone().lock_owned().await;
    tokio::task::spawn_blocking(move || {
        let _guard = guard;
        if !node
            .functions
            .read()
            .map_err(|_| POISONED)?
            .contains_key(&name)
        {
            return Err((StatusCode::NOT_FOUND, "unknown function"));
        }
        if let Some(store) = &node.deployments.store {
            if node.deployments.fenced.contains(&name) {
                return Err((
                    StatusCode::CONFLICT,
                    "remove fenced functions in worker configuration",
                ));
            }
            store.remove(&name).map_err(storage_error)?;
        }
        let removed = node
            .functions
            .write()
            .map_err(|_| POISONED)?
            .remove(&name)
            .ok_or(POISONED)?;
        removed.retire();
        node.deployments.advertise(&name, None);
        Ok((
            StatusCode::OK,
            Json(serde_json::json!({
                "node":node.name, "name":name, "status":"deleted",
            })),
        )
            .into_response())
    })
    .await
    .map_err(|_| POISONED)?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Input, invoke, jobs, logger};
    use axum::http::HeaderMap;
    use std::{
        sync::{RwLock, atomic::AtomicUsize},
        time::Instant,
    };

    fn encode_base64(data: &[u8]) -> String {
        use base64::prelude::*;
        BASE64_STANDARD.encode(data)
    }

    #[test]
    fn invalid_deployment_conditions_cannot_be_ignored() {
        let body = serde_json::json!({"name":"calc","wasm_b64":"AA=="});
        assert!(serde_json::from_value::<DeployRequest>(body.clone()).is_ok());
        for key in ["if_revision", "create_only", "require_same_interface"] {
            for value in [serde_json::Value::Null, serde_json::json!("")] {
                let mut invalid = body.clone();
                invalid[key] = value;
                assert!(serde_json::from_value::<DeployRequest>(invalid).is_err());
            }
        }
        let invalid: DeployRequest = serde_json::from_value(serde_json::json!({
            "name":"calc", "wasm_b64":"AA==", "create_only":true, "require_same_interface":true
        }))
        .unwrap();
        assert!(matches!(
            Change::Upload(Box::new(invalid)).check_current(&test_node(), "calc"),
            Err((StatusCode::BAD_REQUEST, _))
        ));
    }

    #[test]
    fn base64_decode_valid_and_invalid() {
        for raw in [
            b"a".as_slice(),
            b"ab",
            b"abc",
            b"hello wasm!",
            &[0, 255, 1, 2],
        ] {
            assert_eq!(decode_base64(&encode_base64(raw)).unwrap(), raw);
        }
        for bad in ["", "abc", "a===", "!!!!", "AB==", "AAB="] {
            assert!(decode_base64(bad).is_err());
        }
    }

    fn test_node() -> Arc<Node> {
        Arc::new(Node {
            name: "dyn".into(),
            engine: guest::engine().unwrap(),
            epoch: Instant::now(),
            functions: RwLock::new(BTreeMap::new()),
            deployments: Deployments::default(),
            async_inflight: Arc::new(AtomicUsize::new(0)),
            jobs: jobs::Pools::default(),
            logger: Arc::new(logger::AsyncLogger::disabled()),
        })
    }

    #[tokio::test]
    async fn pinned_generation_bounds_replacement_and_releases_slots_after_drain() {
        let node = test_node();
        let slots = &node.deployments.slots;
        // Simulate other functions occupying all but two resident slots.
        let _busy = node
            .deployments
            .reserve(scheduler::MAX_RESIDENT_SLOTS - 2)
            .unwrap();
        let wasm = wat::parse_str(
            r#"(module (func (export "run") (param i32) (result i32) local.get 0))"#,
        )
        .unwrap();
        let deploy = |bytes: &[u8]| {
            let request = serde_json::json!({"name":"echo", "wasm_b64":encode_base64(bytes)});
            deploy_function(
                State(node.clone()),
                Json(serde_json::from_value(request).unwrap()),
            )
        };
        assert_eq!(
            deploy(b"invalid").await.unwrap_err().0,
            StatusCode::UNPROCESSABLE_ENTITY
        );
        assert_eq!(slots.available_permits(), 2);
        assert_eq!(deploy(&wasm).await.unwrap().status(), StatusCode::CREATED);
        let pinned = node.functions.read().unwrap()["echo"].clone();
        assert_eq!(deploy(&wasm).await.unwrap().status(), StatusCode::OK);
        let active = node.functions.read().unwrap()["echo"].clone();
        assert_eq!(
            deploy(&wasm).await.unwrap_err().0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert!(Arc::ptr_eq(
            &active,
            &node.functions.read().unwrap()["echo"]
        ));
        drop(pinned);
        let freed = tokio::time::timeout(std::time::Duration::from_secs(2), slots.acquire())
            .await
            .unwrap()
            .unwrap();
        drop(freed);
        assert_eq!(deploy(&wasm).await.unwrap().status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn dynamic_deploy_list_hot_reload_and_delete() {
        let node = test_node();
        let mut inventory = node.deployments.inventory();
        let v1 = wat::parse_str(
            r#"(module (func (export "run") (param i32) (result i32) local.get 0 i32.const 1 i32.add))"#,
        )
        .unwrap();
        let v2 = wat::parse_str(
            r#"(module (func (export "run") (param i32) (result i32) local.get 0 i32.const 10 i32.add))"#,
        )
        .unwrap();

        let body = serde_json::json!({"name":"other","wasm_b64":encode_base64(&v1)});
        let mismatch = deploy_named(
            State(node.clone()),
            Path("add".into()),
            Json(serde_json::from_value(body).unwrap()),
        )
        .await
        .unwrap_err();
        assert_eq!(mismatch.0, StatusCode::BAD_REQUEST);
        assert!(node.functions.read().unwrap().is_empty());
        assert!(!inventory.has_changed().unwrap());

        // Deploy v1 -> 201 Created.
        let r = deploy_function(
            State(node.clone()),
            Json(DeployRequest {
                name: "add".into(),
                wasm_b64: encode_base64(&v1),
                create_only: true,
                if_revision: None,
                require_same_interface: false,
                class: "best_effort".into(),
                period_us: None,
                deadline_us: None,
                max_queue_us: None,
                input: None,
                fuel: None,
                stateful: false,
                concurrency: None,
                env: BTreeMap::new(),
                capabilities: Vec::new(),
            }),
        )
        .await
        .unwrap();
        assert_eq!(r.status(), StatusCode::CREATED);
        assert!(inventory.has_changed().unwrap());
        let first = inventory.borrow_and_update()["add"].clone();
        assert_eq!(first.sha256, guest::sha256_hex(&v1));

        // List functions -> contains "add".
        let listed = list_functions(State(node.clone())).await.unwrap();
        let body = axum::body::to_bytes(listed.into_body(), 4096)
            .await
            .unwrap();
        let arr: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(arr[0]["name"], "add");
        assert_eq!(arr[0]["abi"], "i32");

        // Invoke v1 -> 6.
        let inv1 = invoke(
            State(node.clone()),
            Path("add".into()),
            HeaderMap::new(),
            Json(Input::I32 { input: 5 }),
        )
        .await
        .unwrap();
        let b1 = axum::body::to_bytes(inv1.into_body(), 4096).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&b1).unwrap()["output"],
            6
        );

        // Hot-reload v2 -> 200 OK, invoke -> 15.
        let r2 = deploy_function(
            State(node.clone()),
            Json(DeployRequest {
                name: "add".into(),
                wasm_b64: encode_base64(&v2),
                create_only: false,
                if_revision: None,
                require_same_interface: true,
                class: "best_effort".into(),
                period_us: None,
                deadline_us: None,
                max_queue_us: None,
                input: None,
                fuel: None,
                stateful: false,
                concurrency: Some(2),
                env: BTreeMap::new(),
                capabilities: Vec::new(),
            }),
        )
        .await
        .unwrap();
        assert_eq!(r2.status(), StatusCode::OK);
        assert!(inventory.has_changed().unwrap());
        let second = inventory.borrow_and_update()["add"].clone();
        assert_eq!(second.sha256, guest::sha256_hex(&v2));
        assert_eq!(first.contract_sha256, second.contract_sha256);
        let inv2 = invoke(
            State(node.clone()),
            Path("add".into()),
            HeaderMap::new(),
            Json(Input::I32 { input: 5 }),
        )
        .await
        .unwrap();
        let b2 = axum::body::to_bytes(inv2.into_body(), 4096).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&b2).unwrap()["output"],
            15
        );

        // Delete -> 200 OK, subsequent invoke -> 404.
        let del = delete_function(State(node.clone()), Path("add".into()))
            .await
            .unwrap();
        assert_eq!(del.status(), StatusCode::OK);
        assert!(inventory.has_changed().unwrap());
        assert!(inventory.borrow_and_update().is_empty());
        let missing = invoke(
            State(node),
            Path("add".into()),
            HeaderMap::new(),
            Json(Input::I32 { input: 5 }),
        )
        .await
        .unwrap();
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        assert_eq!(missing.headers()["was-admission"], "rejected");
    }
}
