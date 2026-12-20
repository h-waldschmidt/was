//! Optional, lossy OTLP export. Only fixed-size metadata crosses the channel.
//! The HTTP client, formatting and batch timers live on a dedicated thread.
mod otlp;

use super::Sample;
use crate::{logger::GuestLog, scheduler::valid_name};
use arrayvec::ArrayString;
use crossbeam_channel::{Receiver, Sender, bounded};
use std::{
    fmt::Write,
    io,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const CAPACITY: usize = 1024;
const BATCH: usize = 128;
const IDLE_POLL: Duration = Duration::from_millis(100);
const ACCUMULATE: Duration = Duration::from_millis(2);
const COOLDOWN: Duration = Duration::from_millis(250);

pub(crate) struct Exporter {
    producer: Producer,
    handle: Option<JoinHandle<()>>,
    epoch: Instant,
}

#[derive(Clone)]
struct Producer {
    tx: Sender<Event>,
    stats: Arc<Counters>,
}

#[derive(Default)]
struct Counters {
    closing: AtomicBool,
    spans: Counts,
    logs: Counts,
}

#[derive(Default)]
struct Counts {
    sent: AtomicU64,
    overflow: AtomicU64,
    rejected: AtomicU64,
    failures: AtomicU64,
}

pub(crate) struct Source {
    producer: Producer,
    function: ArrayString<64>,
}

// Deliberately exclude arguments, results, log text and environment values.
struct Event {
    function: ArrayString<64>,
    id: u64,
    trace: Option<[u8; 32]>,
    offset_ns: u64,
    kind: Kind,
}

enum Kind {
    Span {
        parent: Option<std::num::NonZeroU64>,
        elapsed_ns: u64,
        execution_ns: u64,
        deadline_missed: bool,
        status: &'static str,
    },
    Log(&'static str),
}

impl Source {
    pub(super) fn record(&self, sample: Sample, parent: Option<std::num::NonZeroU64>) {
        self.producer.send(Event {
            function: self.function,
            id: sample.id,
            trace: sample.trace_id,
            offset_ns: sample.release_ns,
            kind: Kind::Span {
                parent,
                elapsed_ns: sample.elapsed_ns,
                execution_ns: sample.execution_ns,
                deadline_missed: sample.deadline_missed,
                status: sample.status,
            },
        });
    }
}

impl Producer {
    fn send(&self, event: Event) -> bool {
        if let Err(err) = self.tx.try_send(event) {
            let counts = match err.into_inner().kind {
                Kind::Span { .. } => &self.stats.spans,
                Kind::Log(_) => &self.stats.logs,
            };
            counts.overflow.fetch_add(1, Relaxed);
            return false;
        }
        true
    }
}

impl Exporter {
    pub(crate) fn from_env(node: &str, epoch: Instant) -> io::Result<Option<Self>> {
        let addr = std::env::var_os("WAS_OTLP_ADDR");
        let tenant = std::env::var_os("WAS_OTLP_TENANT");
        if addr.is_none() && tenant.is_none() {
            return Ok(None);
        }
        let addr = addr.as_deref().and_then(|v| v.to_str()).unwrap_or_default();
        let tenant = tenant
            .as_deref()
            .and_then(|v| v.to_str())
            .unwrap_or_default();
        let address = destination(addr, tenant)?;
        let (tx, rx) = bounded(CAPACITY);
        let stats = Arc::<Counters>::default();
        let producer = Producer {
            tx,
            stats: stats.clone(),
        };
        let mut client = otlp::Client::new(address, tenant, node, epoch);
        let (ready, started) = std::sync::mpsc::sync_channel(1);
        let handle = thread::Builder::new()
            .name("was-otlp".into())
            .spawn(move || {
                match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => {
                        if ready.send(Ok(())).is_ok() {
                            consume(rx, &stats, &runtime, &mut client);
                        }
                    }
                    Err(err) => {
                        let _ = ready.send(Err(err));
                    }
                }
            })?;
        started.recv().map_err(io::Error::other)??;
        Ok(Some(Self {
            producer,
            handle: Some(handle),
            epoch,
        }))
    }

    pub(crate) fn source(&self, function: &str) -> Source {
        Source {
            producer: self.producer.clone(),
            function: ArrayString::from(function).expect("validated function name"),
        }
    }

    pub(crate) fn guest(&self, entry: &GuestLog) -> bool {
        self.producer.send(Event {
            function: ArrayString::from(entry.function.as_ref()).expect("validated function name"),
            id: entry.id,
            trace: entry
                .trace_id
                .as_ref()
                .and_then(|s| s.as_bytes().try_into().ok()),
            offset_ns: self.epoch.elapsed().as_nanos() as u64,
            kind: Kind::Log(entry.level),
        })
    }

    pub(crate) fn render(&self, out: &mut String, node: &str) {
        let _ = writeln!(
            out,
            "was_export_queue_depth{{node=\"{node}\"}} {}",
            self.producer.tx.len()
        );
        let _ = writeln!(
            out,
            "was_export_queue_capacity{{node=\"{node}\"}} {CAPACITY}"
        );
        for (signal, counts) in [
            ("spans", &self.producer.stats.spans),
            ("logs", &self.producer.stats.logs),
        ] {
            for (name, value) in [
                ("sent", &counts.sent),
                ("queue_drops", &counts.overflow),
                ("collector_drops", &counts.rejected),
                ("failures", &counts.failures),
            ] {
                let _ = writeln!(
                    out,
                    "was_export_{name}_total{{node=\"{node}\",signal=\"{signal}\"}} {}",
                    value.load(Relaxed)
                );
            }
        }
    }
}

fn destination(addr: &str, tenant: &str) -> io::Result<SocketAddr> {
    addr.parse::<SocketAddr>().ok()
        .filter(|a| a.ip().is_loopback() && a.port() != 0 && valid_name(tenant))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput,
            "set WAS_OTLP_ADDR to a loopback IP:port and WAS_OTLP_TENANT to a valid tenant name"))
}

impl Drop for Exporter {
    fn drop(&mut self) {
        // Worker generations may retain senders. Never wait for disconnection.
        self.producer.stats.closing.store(true, Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn consume(
    rx: Receiver<Event>,
    stats: &Counters,
    runtime: &tokio::runtime::Runtime,
    client: &mut otlp::Client,
) {
    let mut batch = Vec::with_capacity(BATCH);
    let mut resume = [Instant::now(); 2];
    loop {
        let last = stats.closing.load(Relaxed);
        batch.clear();
        if !last {
            let Ok(first) = rx.recv_timeout(IDLE_POLL) else {
                continue;
            };
            batch.push(first);
            // Leave a short accumulation window instead of waking a blocked
            // receiver for each invocation. Drain a full backlog immediately.
            if rx.len() < BATCH - 1 {
                thread::sleep(ACCUMULATE);
            }
        }
        batch.extend(rx.try_iter().take(BATCH - batch.len()));
        if !batch.is_empty() {
            for ((signal, counts), next) in [
                (otlp::Signal::Spans, &stats.spans),
                (otlp::Signal::Logs, &stats.logs),
            ]
            .into_iter()
            .zip(&mut resume)
            {
                let count = batch.iter().filter(|e| signal.includes(e)).count();
                if count == 0 {
                    continue;
                }
                if Instant::now() < *next {
                    counts.rejected.fetch_add(count as u64, Relaxed);
                    continue;
                }
                let rejected = match runtime.block_on(client.export(signal, &batch, count)) {
                    Ok(n) => n,
                    Err(()) => {
                        counts.failures.fetch_add(1, Relaxed);
                        *next = Instant::now() + COOLDOWN;
                        count
                    }
                };
                counts.rejected.fetch_add(rejected as u64, Relaxed);
                counts.sent.fetch_add((count - rejected) as u64, Relaxed);
            }
        }
        // Try one final bounded batch, even when the collector is unavailable.
        if last {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn destination_is_per_worker_and_loopback_only() {
        for address in [
            "",
            "127.0.0.1:0",
            "0.0.0.0:80",
            "localhost:4318",
            "192.0.2.1:4318",
            "[::]:4318",
        ] {
            assert!(destination(address, "team").is_err());
        }
        for tenant in ["", "..", "a/b", "one\ntwo", &"t".repeat(65)] {
            assert!(destination("127.0.0.1:4318", tenant).is_err());
        }
        for address in ["[::1]:4318", "127.0.0.1:4318"] {
            assert!(destination(address, "team-a").is_ok());
        }
    }

    #[test]
    fn blocked_receiver_never_backpressures_or_evicts_queued_work() {
        let (tx, rx) = bounded(CAPACITY);
        let stats = Arc::<Counters>::default();
        let producer = Producer {
            tx,
            stats: stats.clone(),
        };
        for id in 0..CAPACITY + 5 {
            let event = Event {
                function: ArrayString::from("a").unwrap(),
                id: id as u64,
                trace: None,
                offset_ns: 0,
                kind: Kind::Log("info"),
            };
            assert_eq!(producer.send(event), id < CAPACITY);
        }
        assert_eq!(stats.logs.overflow.load(Relaxed), 5);
        assert_eq!(stats.spans.overflow.load(Relaxed), 0);
        assert_eq!(rx.len(), CAPACITY);
        assert_eq!(rx.recv().unwrap().id, 0);
    }
}
