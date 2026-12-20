#[cfg(test)]
use crate::guest::Guest;
use crate::{
    guest::{Abi, Executor, PreparedPool},
    telemetry::{Sample, Stats},
};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{
            AtomicBool, AtomicU64,
            Ordering::{Acquire, Relaxed, Release},
        },
    },
    thread,
    time::{Duration, Instant},
};
use tokio::sync::oneshot;

pub const MAX_CONCURRENCY: usize = 16;
pub const MAX_RESIDENT_SLOTS: usize = crate::MAX_POOL_SLOTS + MAX_CONCURRENCY;

#[derive(Clone, Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub name: String,
    pub module: String,
    pub class: String,
    pub period_us: Option<u64>,
    pub deadline_us: Option<u64>,
    // Omission must preserve the serialized seed used by existing stores.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_queue_us: Option<u64>,
    pub input: Option<i32>,
    pub fuel: Option<u64>,
    pub concurrency: Option<usize>,
    #[serde(default)]
    pub stateful: bool,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub capabilities: Vec<String>,
    #[serde(default)]
    pub fenced: bool,
}

pub fn valid_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_-.".contains(&c))
        && !matches!(name, "." | "..")
}

impl Spec {
    pub fn validate(&self) -> bool {
        let concurrency = self.concurrency.unwrap_or(1);
        valid_name(&self.name)
            && matches!(self.class.as_str(), "rt" | "best_effort")
            && (self.class != "rt" || self.deadline_us.is_some())
            && (self.period_us.is_some() || self.input.is_none())
            && (1..=MAX_CONCURRENCY).contains(&concurrency)
            && (self.period_us.is_none() || concurrency == 1)
            && self
                .max_queue_us
                .is_none_or(|us| us > 0 && self.period_us.is_none())
            && (!self.stateful || concurrency == 1)
            && self
                .period_us
                .is_none_or(|p| (1..=86_400_000_000).contains(&p))
            && self
                .deadline_us
                .is_none_or(|d| d > 0 && self.period_us.is_none_or(|p| d <= p))
            && (1..=100_000_000).contains(&self.fuel.unwrap_or(1_000_000))
            && self.env.len() <= 64
            && self
                .env
                .iter()
                .all(|(k, v)| valid_name(k) && v.len() <= 4096)
            && self.capabilities.iter().all(|c| c == "env")
            && (!self.fenced || self.period_us.is_some())
    }
}

pub enum Payload {
    I32(i32),
    Bytes(axum::body::Bytes, crate::component::Encoding),
}

pub struct InvokeResult {
    pub sample: Sample,
    pub output_bytes: Option<Vec<u8>>,
}

pub struct Job {
    pub release: Instant,
    pub trace: Option<crate::TraceContext>,
    pub input: Payload,
    pub reply: oneshot::Sender<InvokeResult>,
}

pub struct Function {
    pub build: crate::artifact::Build,
    pub revision: Option<uuid::Uuid>,
    pub schema: Option<serde_json::Value>,
    pub class: String,
    pub abi: Abi,
    pub concurrency: usize,
    pub stateful: bool,
    pub max_queue_us: Option<u64>,
    pub stats: Arc<Stats>,
    pub queue: Option<crossbeam_channel::Sender<Job>>,
    pub stop: Arc<AtomicBool>,
    /// Monotonic lease deadline in nanos since node epoch (`u64::MAX` when unfenced).
    pub lease_until_ns: Arc<AtomicU64>,
}

impl Drop for Function {
    fn drop(&mut self) {
        self.stop.store(true, Release);
    }
}

impl Function {
    // Monitoring snapshots can still hold an Arc after removal. Stop issuing
    // periodic work immediately, while admitted on-demand jobs drain normally.
    pub fn retire(&self) {
        if self.queue.is_none() {
            self.stop.store(true, Release);
        }
    }
}

struct Worker {
    guest: Executor,
    stats: Arc<Stats>,
    epoch: Instant,
    deadline: Option<Duration>,
    max_queue: Option<Duration>,
    // Drop after the guest. The registry may retire a generation while its
    // last call, instance reset or periodic tick is still running.
    _slot: tokio::sync::OwnedSemaphorePermit,
}

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

impl Worker {
    fn dispatch(&mut self, job: Job) {
        let out = self.execute(job.release, job.input, job.trace);
        let _ = job.reply.send(out);
        self.replenish();
    }

    fn replenish(&mut self) {
        if self.guest.replenish().is_err() {
            self.stats.reset_failures.fetch_add(1, Relaxed);
        }
    }

    fn execute(
        &mut self,
        release: Instant,
        input: Payload,
        trace: Option<crate::TraceContext>,
    ) -> InvokeResult {
        let id = NEXT_ID.fetch_add(1, Relaxed);
        let trace_id = trace.map(|ctx| ctx.id);
        let start = Instant::now();
        // Check before entering the guest. The release time is local to this
        // queue, including for stages and durable jobs after admission commit.
        let (status, output_i32, output_bytes, end) = if self
            .max_queue
            .is_some_and(|limit| start.saturating_duration_since(release) >= limit)
        {
            ("queue_timeout", None, None, start)
        } else {
            let (status, value, bytes) = match self.guest.execute(id, trace_id, input) {
                Ok((n, bytes)) => ("ok", n, bytes),
                Err(e) if e.is::<crate::component::InvalidInput>() => ("invalid_input", None, None),
                Err(_) => ("trap", None, None),
            };
            (status, value, bytes, Instant::now())
        };
        let elapsed = end.saturating_duration_since(release);
        let sample = Sample {
            id,
            trace_id,
            release_ns: release.saturating_duration_since(self.epoch).as_nanos() as u64,
            elapsed_ns: elapsed.as_nanos() as u64,
            execution_ns: end.saturating_duration_since(start).as_nanos() as u64,
            deadline_missed: self.deadline.is_some_and(|d| elapsed > d),
            status,
            output: output_i32,
        };
        self.stats.record(sample, trace.map(|ctx| ctx.parent));
        InvokeResult {
            sample,
            output_bytes,
        }
    }

    fn periodic(
        mut self,
        period: Duration,
        input: i32,
        stop: Arc<AtomicBool>,
        lease_until_ns: Arc<AtomicU64>,
    ) {
        let mut release = Instant::now() + period;
        while !stop.load(Acquire) {
            while let Some(wait) = release.checked_duration_since(Instant::now()) {
                if stop.load(Acquire) {
                    return;
                }
                thread::sleep(wait.min(Duration::from_millis(25)));
            }
            if stop.load(Acquire) {
                return;
            }
            let now_ns = Instant::now()
                .saturating_duration_since(self.epoch)
                .as_nanos()
                .min(u64::MAX as u128) as u64;
            if now_ns < lease_until_ns.load(Acquire) {
                self.execute(release, Payload::I32(input), None);
                self.replenish();
            } else {
                self.stats.standby_skips.fetch_add(1, Relaxed);
            }
            let (next, skipped) = advance(release, Instant::now(), period);
            release = next;
            self.stats.skipped.fetch_add(skipped, Relaxed);
        }
    }
}

// Stay on the original phase even if a guest or the host overruns several periods.
fn advance(release: Instant, now: Instant, period: Duration) -> (Instant, u64) {
    let elapsed = now.saturating_duration_since(release).as_nanos();
    let step = period.as_nanos();
    let remaining = Duration::from_nanos((step - elapsed % step) as u64);
    (now + remaining, (elapsed / step) as u64)
}

#[cfg(test)]
pub fn launch(spec: Spec, guest: Guest, epoch: Instant) -> std::io::Result<Function> {
    let slots = crate::deployment::Deployments::default()
        .reserve(1)
        .unwrap();
    let executor = Executor::Core(Box::new(guest));
    let pool = PreparedPool {
        build: crate::artifact::Build::new(&[], executor.abi(), None, &spec),
        executors: vec![executor],
        schema: None,
    };
    let (function, start) = launch_pool(spec, pool, epoch, slots, None)?;
    if let Some(start) = start {
        start.send(()).unwrap();
    }
    Ok(function)
}

pub fn launch_pool(
    spec: Spec,
    pool: PreparedPool,
    epoch: Instant,
    mut slots: tokio::sync::OwnedSemaphorePermit,
    export: Option<&crate::telemetry::export::Exporter>,
) -> std::io::Result<(Function, Option<oneshot::Sender<()>>)> {
    let PreparedPool {
        executors: mut guests,
        schema,
        build,
    } = pool;
    if guests.is_empty() || guests.len() > MAX_CONCURRENCY || slots.num_permits() != guests.len() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "invalid concurrency count",
        ));
    }
    let abi = guests[0].abi();
    let concurrency = guests.len();
    if spec.period_us.is_some() && (abi != Abi::I32 || concurrency != 1) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "periodic functions require run(i32) -> i32 ABI with concurrency 1",
        ));
    }
    let mut stats = Stats::new();
    stats.export = export.map(|e| e.source(&spec.name));
    let stats = Arc::new(stats);
    let deadline = spec.deadline_us.map(Duration::from_micros);
    let stop = Arc::new(AtomicBool::new(false));
    let lease_until_ns = Arc::new(AtomicU64::new(if spec.fenced { 0 } else { u64::MAX }));
    let mut activation = None;
    let queue = if let Some(us) = spec.period_us {
        let (start, ready) = oneshot::channel();
        activation = Some(start);
        let worker = Worker {
            guest: guests.pop().unwrap(),
            _slot: slots,
            stats: stats.clone(),
            epoch,
            deadline,
            max_queue: None,
        };
        let stop_flag = stop.clone();
        let until_flag = lease_until_ns.clone();
        thread::Builder::new().name(spec.name).spawn(move || {
            // A cancelled deployment or failed startup drops the sender.
            if ready.blocking_recv().is_err() {
                return;
            }
            worker.periodic(
                Duration::from_micros(us),
                spec.input.unwrap_or_default(),
                stop_flag,
                until_flag,
            )
        })?;
        None
    } else {
        let capacity = if spec.class == "rt" {
            concurrency
        } else {
            32 * concurrency
        };
        // Clone the bounded receiver, so each worker can wait for work
        // independently. Admission always uses try_send.
        let (tx, rx) = crossbeam_channel::bounded::<Job>(capacity);
        for (idx, guest) in guests.into_iter().enumerate() {
            let mut worker = Worker {
                guest,
                stats: stats.clone(),
                epoch,
                deadline,
                max_queue: spec.max_queue_us.map(Duration::from_micros),
                _slot: slots.split(1).expect("one reservation per worker"),
            };
            let rx = rx.clone();
            let stop_flag = stop.clone();
            let name = if concurrency == 1 {
                spec.name.clone()
            } else {
                format!("{}-{idx}", spec.name)
            };
            thread::Builder::new().name(name).spawn(move || {
                for job in rx {
                    if stop_flag.load(Acquire) {
                        break;
                    }
                    worker.dispatch(job);
                }
            })?;
        }
        Some(tx)
    };
    Ok((
        Function {
            revision: None,
            schema,
            build,
            stateful: spec.stateful,
            max_queue_us: spec.max_queue_us,
            class: spec.class,
            abi,
            concurrency,
            stats,
            queue,
            stop,
            lease_until_ns,
        },
        activation,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn phase_survives_overruns() {
        let t = Instant::now();
        let us = Duration::from_micros;
        for (cost, next, skips) in [(0, 10, 0), (9, 10, 0), (10, 20, 1), (37, 40, 3)] {
            assert_eq!(advance(t, t + us(cost), us(10)), (t + us(next), skips));
        }
    }

    #[test]
    fn invalid_timing_is_rejected() {
        let mut spec: Spec =
            serde_json::from_str(r#"{"name":"a","module":"x","class":"rt"}"#).unwrap();
        assert!(!spec.validate());
        spec.deadline_us = Some(5);
        assert!(spec.validate());
        assert!(
            serde_json::to_value(&spec)
                .unwrap()
                .get("max_queue_us")
                .is_none()
        );
        spec.max_queue_us = Some(0);
        assert!(!spec.validate());
        spec.max_queue_us = Some(2);
        assert!(spec.validate());
        spec.period_us = Some(10);
        assert!(!spec.validate());
        spec.max_queue_us = None;
        for period in [0, 4, u64::MAX] {
            spec.period_us = Some(period);
            assert!(!spec.validate());
        }
    }

    #[test]
    fn expired_job_does_not_mutate_or_reset_state() {
        let spec: Spec = serde_json::from_str(
            r#"{"name":"state","module":"x","class":"rt","deadline_us":20000000,
                "max_queue_us":10000000,"stateful":true}"#,
        )
        .unwrap();
        assert!(spec.validate());
        let engine = crate::guest::engine().unwrap();
        let wasm = wat::parse_str(
            r#"(module (global $n (mut i32) (i32.const 0))
               (func (export "run") (param i32) (result i32)
                 global.get $n local.get 0 global.set $n))"#,
        )
        .unwrap();
        let guests = crate::guest::prepare(&engine, &wasm, &spec).unwrap();
        let slots = crate::deployment::Deployments::default()
            .reserve(1)
            .unwrap();
        let (func, _) = launch_pool(spec, guests, Instant::now(), slots, None).unwrap();
        let call = |value, age| {
            let (reply, result) = oneshot::channel();
            func.queue
                .as_ref()
                .unwrap()
                .send(Job {
                    release: Instant::now() - Duration::from_secs(age),
                    trace: None,
                    input: Payload::I32(value),
                    reply,
                })
                .unwrap();
            result.blocking_recv().unwrap().sample
        };
        assert_eq!(call(5, 0).output, Some(0));
        let stale = call(99, 30);
        assert_eq!(stale.status, "queue_timeout");
        assert_eq!(stale.execution_ns, 0);
        assert!(stale.deadline_missed && stale.output.is_none());
        assert_eq!(call(7, 0).output, Some(5));
        let mut metrics = String::new();
        func.stats.render(&mut metrics, "");
        for expected in [
            "invocations_total{} 3",
            "queue_timeouts_total{} 1",
            "traps_total{} 0",
            "rejected_total{} 0",
        ] {
            assert!(metrics.contains(expected), "{metrics}");
        }
    }

    #[test]
    fn concurrency_validation_and_parallel_dispatch() {
        let mut spec: Spec = serde_json::from_str(
            r#"{"name":"par","module":"x","class":"best_effort","concurrency":0}"#,
        )
        .unwrap();
        assert!(!spec.validate());
        spec.concurrency = Some(17);
        assert!(!spec.validate());
        spec.concurrency = Some(2);
        spec.period_us = Some(1000);
        assert!(!spec.validate());
        spec.period_us = None;
        assert!(spec.validate());

        let eng = crate::guest::engine().unwrap();
        let wasm = wat::parse_str(
            r#"(module (func (export "run") (param i32) (result i32) local.get 0 i32.const 1 i32.add))"#,
        )
        .unwrap();
        spec.concurrency = Some(4);
        let guests = crate::guest::prepare(&eng, &wasm, &spec).unwrap();
        let slots = crate::deployment::Deployments::default()
            .reserve(4)
            .unwrap();
        let (func, start) = launch_pool(spec, guests, Instant::now(), slots, None).unwrap();
        assert!(start.is_none());
        assert_eq!(func.concurrency, 4);
        let q = func.queue.as_ref().unwrap();
        let mut receivers = Vec::new();
        for i in 0..16 {
            let (tx, rx) = oneshot::channel();
            q.send(Job {
                release: Instant::now(),
                trace: None,
                input: Payload::I32(i),
                reply: tx,
            })
            .unwrap();
            receivers.push((i, rx));
        }
        for (i, rx) in receivers {
            let res = rx.blocking_recv().unwrap();
            assert_eq!(res.sample.output, Some(i + 1));
        }
    }

    #[test]
    fn cancelled_periodic_deployment_never_ticks() {
        let engine = crate::guest::engine().unwrap();
        let wasm = wat::parse_str(
            r#"(module (func (export "run") (param i32) (result i32) local.get 0))"#,
        )
        .unwrap();
        let spec: Spec = serde_json::from_str(
            r#"{"name":"pending","module":"x","class":"best_effort","period_us":1}"#,
        )
        .unwrap();
        let guests = crate::guest::prepare(&engine, &wasm, &spec).unwrap();
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        let permit = slots.clone().try_acquire_owned().unwrap();
        let (staged, start) = launch_pool(spec, guests, Instant::now(), permit, None).unwrap();
        let start = start.expect("periodic activation");
        drop(start);
        let until = Instant::now() + Duration::from_secs(2);
        while slots.available_permits() == 0 && Instant::now() < until {
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(slots.available_permits(), 1);
        assert!(staged.stats.snapshot().is_empty());
    }

    #[test]
    fn fenced_periodic_skips_when_standby_and_executes_when_granted() {
        let eng = crate::guest::engine().unwrap();
        let wasm = wat::parse_str(
            r#"(module (func (export "run") (param i32) (result i32) local.get 0 i32.const 1 i32.add))"#,
        )
        .unwrap();
        let g = Guest::load(&eng, &wasm, 10_000).unwrap();
        let spec: Spec = serde_json::from_str(
            r#"{"name":"p","module":"x","class":"best_effort","period_us":10000,"input":5,"fenced":true}"#,
        )
        .unwrap();
        assert!(spec.validate());
        let func = launch(spec, g, Instant::now()).unwrap();
        // Standby: wait a few periods -> standby_skips > 0, zero traces executed.
        thread::sleep(Duration::from_millis(45));
        assert!(func.stats.standby_skips.load(Relaxed) > 0);
        assert!(func.stats.snapshot().is_empty());

        // Grant lease -> periodic execution begins.
        func.lease_until_ns.store(u64::MAX, Release);
        thread::sleep(Duration::from_millis(45));
        assert!(!func.stats.snapshot().is_empty());
    }
}
