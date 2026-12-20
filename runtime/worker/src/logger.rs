//! Bounded non-blocking async structured logger.
//! Workers push fixed-size `LogEntry` records via `try_send` and never wait for I/O.
//! Drops are counted in `dropped` and exposed via Prometheus metrics.
use std::{
    fs::OpenOptions,
    io::{self, BufWriter, Write},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
        mpsc::{self, SyncSender},
    },
    thread::{self, JoinHandle},
};

const QUEUE_CAPACITY: usize = 4096;

// Indices are part of the core guest ABI. The legacy log import uses info.
pub const GUEST_LEVELS: [&str; 5] = ["trace", "debug", "info", "warn", "error"];
pub const INFO: i32 = 2;

#[derive(serde::Serialize)]
pub struct LogEntry {
    pub node: String,
    pub function: String,
    pub id: u64,
    pub status: &'static str,
    pub elapsed_ns: u64,
    pub execution_ns: u64,
    pub deadline_missed: bool,
    pub trace_id: Option<String>,
}

#[derive(serde::Serialize)]
pub struct GuestLog {
    pub node: Arc<str>,
    pub function: Arc<str>,
    pub id: u64,
    pub level: &'static str,
    pub message: arrayvec::ArrayString<256>,
    pub trace_id: Option<arrayvec::ArrayString<32>>,
}

#[derive(serde::Serialize)]
// Keep the bounded queue inline. Boxing would allocate on each guest log.
#[allow(clippy::large_enum_variant)]
#[serde(untagged)]
enum Record {
    Call(LogEntry),
    Guest(GuestLog),
}

pub struct AsyncLogger {
    pub(crate) export: Option<crate::telemetry::export::Exporter>,
    tx: Option<SyncSender<Record>>,
    min_guest_level: usize,
    dropped: Arc<AtomicU64>,
    handle: Option<JoinHandle<()>>,
}

impl AsyncLogger {
    /// No-op logger when structured logging is disabled.
    pub fn disabled() -> Self {
        Self {
            export: None,
            tx: None,
            min_guest_level: 0,
            dropped: Arc::new(AtomicU64::new(0)),
            handle: None,
        }
    }

    /// Starts a background logger thread writing JSON lines to `sink`.
    pub fn with_writer<W: Write + Send + 'static>(sink: W, capacity: usize) -> io::Result<Self> {
        let (tx, rx) = mpsc::sync_channel::<Record>(capacity.max(1));
        let dropped = Arc::new(AtomicU64::new(0));
        let dropped_bg = dropped.clone();
        let handle = thread::Builder::new()
            .name("async-logger".into())
            .spawn(move || {
                let mut writer = BufWriter::with_capacity(64 * 1024, sink);
                let mut line = Vec::with_capacity(256);
                let write_one =
                    |writer: &mut BufWriter<W>, line: &mut Vec<u8>, entry: Record| -> bool {
                        line.clear();
                        if serde_json::to_writer(&mut *line, &entry).is_err() {
                            dropped_bg.fetch_add(1, Relaxed);
                            return false;
                        }
                        line.push(b'\n');
                        if writer.write_all(line).is_err() {
                            dropped_bg.fetch_add(1, Relaxed);
                            return false;
                        }
                        true
                    };
                while let Ok(first) = rx.recv() {
                    let mut buffered = u64::from(write_one(&mut writer, &mut line, first));
                    for _ in 0..511 {
                        match rx.try_recv() {
                            Ok(next) => {
                                buffered += u64::from(write_one(&mut writer, &mut line, next));
                            }
                            Err(_) => break,
                        }
                    }
                    if writer.flush().is_err() && buffered > 0 {
                        dropped_bg.fetch_add(buffered, Relaxed);
                    }
                }
                let _ = writer.flush();
            })?;
        Ok(Self {
            export: None,
            tx: Some(tx),
            min_guest_level: 0,
            dropped,
            handle: Some(handle),
        })
    }

    /// Configures logging from environment:
    /// - `WAS_LOG_FILE=/path/to/file.jsonl` appends JSON lines to a file.
    /// - `WAS_LOG=json` writes JSON lines to stderr.
    /// - WAS_OTLP_ADDR and WAS_OTLP_TENANT enable independent, redacted export.
    pub fn from_env(node: &str, epoch: std::time::Instant) -> io::Result<Self> {
        let level = std::env::var_os("WAS_GUEST_LOG_LEVEL").unwrap_or_else(|| "trace".into());
        let min_guest_level = GUEST_LEVELS
            .iter()
            .position(|&s| level == s)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "WAS_GUEST_LOG_LEVEL must be trace, debug, info, warn or error",
                )
            })?;
        let mut logger = if let Ok(path) = std::env::var("WAS_LOG_FILE")
            && !path.is_empty()
        {
            let file = OpenOptions::new().create(true).append(true).open(path)?;
            Self::with_writer(file, QUEUE_CAPACITY)?
        } else if std::env::var("WAS_LOG").is_ok_and(|v| v == "json") {
            Self::with_writer(io::stderr(), QUEUE_CAPACITY)?
        } else {
            Self::disabled()
        };
        logger.min_guest_level = min_guest_level;
        logger.export = crate::telemetry::export::Exporter::from_env(node, epoch)?;
        Ok(logger)
    }

    pub fn min_guest_level(&self) -> usize {
        self.min_guest_level
    }

    pub fn is_enabled(&self) -> bool {
        self.tx.is_some()
    }

    /// Non-blocking enqueue; drops and counts on saturation.
    pub fn log(&self, entry: LogEntry) {
        self.enqueue(Record::Call(entry));
    }

    pub fn guest(&self, entry: GuestLog) -> bool {
        let exported = self
            .export
            .as_ref()
            .is_some_and(|export| export.guest(&entry));
        self.enqueue(Record::Guest(entry)) || exported
    }

    fn enqueue(&self, entry: Record) -> bool {
        if let Some(tx) = &self.tx
            && tx.try_send(entry).is_err()
        {
            self.dropped.fetch_add(1, Relaxed);
            return false;
        }
        self.is_enabled()
    }

    pub fn dropped(&self) -> u64 {
        self.dropped.load(Relaxed)
    }
}

impl Drop for AsyncLogger {
    fn drop(&mut self) {
        self.tx.take();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[derive(Clone, Default)]
    struct SharedBuf(Arc<Mutex<Vec<u8>>>);

    impl Write for SharedBuf {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn async_logger_flushes_jsonl_and_counts_drops() {
        let buf = SharedBuf::default();
        {
            let logger = AsyncLogger::with_writer(buf.clone(), 8).unwrap();
            assert!(logger.is_enabled());
            logger.log(LogEntry {
                node: "a".into(),
                function: "inc".into(),
                id: 7,
                status: "ok",
                elapsed_ns: 1200,
                execution_ns: 500,
                deadline_missed: false,
                trace_id: Some("4bf92f3577b34da6a3ce929d0e0e4736".into()),
            });
        }
        let text = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        let val: serde_json::Value = serde_json::from_str(text.trim()).unwrap();
        assert_eq!(val["node"], "a");
        assert_eq!(val["function"], "inc");
        assert_eq!(val["id"], 7);
        assert_eq!(val["trace_id"], "4bf92f3577b34da6a3ce929d0e0e4736");
    }

    struct BlockingSink(Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>);

    impl Write for BlockingSink {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            let (lock, cv) = &*self.0;
            let mut released = lock.lock().unwrap();
            while !*released {
                released = cv.wait(released).unwrap();
            }
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            let (lock, cv) = &*self.0;
            let mut released = lock.lock().unwrap();
            while !*released {
                released = cv.wait(released).unwrap();
            }
            Ok(())
        }
    }

    #[test]
    fn async_logger_counts_drops_when_queue_saturates() {
        let gate = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
        let logger = AsyncLogger::with_writer(BlockingSink(gate.clone()), 1).unwrap();
        for i in 0..32 {
            logger.log(LogEntry {
                node: "a".into(),
                function: "inc".into(),
                id: i,
                status: "ok",
                elapsed_ns: 100,
                execution_ns: 50,
                deadline_missed: false,
                trace_id: None,
            });
        }
        assert!(logger.dropped() > 0, "expected drops on saturated queue");
        {
            let (lock, cv) = &*gate;
            *lock.lock().unwrap() = true;
            cv.notify_all();
        }
        drop(logger);
    }

    #[test]
    #[ignore = "run with --release -- --ignored --nocapture to benchmark AsyncLogger"]
    fn async_logger_eval_bench() {
        use std::time::{Duration, Instant};

        fn run_case<W: Write + Send + 'static>(
            label: &str,
            sink: W,
            total: usize,
            rate_per_sec: Option<u64>,
        ) {
            let logger = AsyncLogger::with_writer(sink, QUEUE_CAPACITY).unwrap();
            let dropped = logger.dropped.clone();
            // Short warm-up so thread scheduling settles before timing.
            for i in 0..256 {
                logger.log(LogEntry {
                    node: "a".into(),
                    function: "inc".into(),
                    id: i,
                    status: "ok",
                    elapsed_ns: 45_000,
                    execution_ns: 20,
                    deadline_missed: false,
                    trace_id: None,
                });
            }
            let mut samples = Vec::with_capacity(total);
            let start_all = Instant::now();
            let period_ns = rate_per_sec.map(|r| 1_000_000_000 / r);
            for i in 0..total {
                if let Some(p) = period_ns {
                    let target = Duration::from_nanos((i as u64) * p);
                    while start_all.elapsed() < target {
                        std::hint::spin_loop();
                    }
                }
                let t0 = Instant::now();
                logger.log(LogEntry {
                    node: "a".into(),
                    function: "inc".into(),
                    id: i as u64,
                    status: "ok",
                    elapsed_ns: 45_000,
                    execution_ns: 20,
                    deadline_missed: false,
                    trace_id: Some("4bf92f3577b34da6a3ce929d0e0e4736".into()),
                });
                samples.push(t0.elapsed().as_nanos() as u64);
            }
            let elapsed_ms = start_all.elapsed().as_secs_f64() * 1000.0;
            drop(logger); // Join background thread before reading final drop count.
            let drops = dropped.load(Relaxed);
            samples.sort_unstable();
            let pct = |num: usize, den: usize| {
                samples[(samples.len() * num / den).min(samples.len() - 1)]
            };
            println!(
                "{label}: n={total} time={elapsed_ms:.1}ms drops={drops} ({:.2}%) p50={}ns p99={}ns p99.9={}ns max={}ns",
                (drops as f64) * 100.0 / (total as f64),
                pct(50, 100),
                pct(99, 100),
                pct(999, 1000),
                samples[samples.len() - 1],
            );
        }

        struct TempFileGuard(std::path::PathBuf);
        impl Drop for TempFileGuard {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(&self.0);
            }
        }
        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        run_case("paced_100k_discard", io::sink(), 50_000, Some(100_000));
        let p1 = TempFileGuard(
            std::env::temp_dir().join(format!("was-log-bench-1-{}-{ts}.jsonl", std::process::id())),
        );
        let f1 = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&p1.0)
            .unwrap();
        run_case("paced_100k_file", f1, 50_000, Some(100_000));
        let p2 = TempFileGuard(
            std::env::temp_dir().join(format!("was-log-bench-2-{}-{ts}.jsonl", std::process::id())),
        );
        let f2 = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&p2.0)
            .unwrap();
        run_case("unpaced_burst_file", f2, 100_000, None);
    }
}
