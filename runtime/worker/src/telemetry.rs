pub(crate) mod export;
use serde::Serialize;
use std::{
    collections::VecDeque,
    fmt::Write,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};

// Read kernel counters only at scrape time. Both include all worker threads.
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub fn render_process(out: &mut String, node: &str) {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: getrusage writes a complete rusage on success into this aligned slot.
    let usage = unsafe {
        if libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) != 0 {
            return;
        }
        usage.assume_init()
    };
    let seconds = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
    let cpu = seconds(usage.ru_utime) + seconds(usage.ru_stime);
    // Darwin returns bytes and Linux returns KiB.
    let peak = usage.ru_maxrss as u64 * if cfg!(target_os = "linux") { 1024 } else { 1 };
    let _ = writeln!(
        out,
        "was_process_cpu_seconds_total{{node=\"{node}\"}} {cpu:.6}"
    );
    let _ = writeln!(out, "was_process_peak_rss_bytes{{node=\"{node}\"}} {peak}");
    let _ = writeln!(
        out,
        "was_process_voluntary_context_switches_total{{node=\"{node}\"}} {}",
        usage.ru_nvcsw
    );
    let _ = writeln!(
        out,
        "was_process_involuntary_context_switches_total{{node=\"{node}\"}} {}",
        usage.ru_nivcsw
    );
}

#[derive(Clone, Copy, Serialize, Debug)]
pub struct Sample {
    pub id: u64,
    // Keep the worker path allocation-free. The API envelope serializes this
    // validated hexadecimal ID as a string.
    #[serde(skip)]
    pub trace_id: Option<[u8; 32]>,
    pub release_ns: u64,
    pub elapsed_ns: u64,
    pub execution_ns: u64,
    pub deadline_missed: bool,
    pub status: &'static str,
    pub output: Option<i32>,
}

const HIST_BOUNDS_NS: [u64; 13] = [
    1_000,
    5_000,
    10_000,
    25_000,
    50_000,
    100_000,
    250_000,
    500_000,
    1_000_000,
    5_000_000,
    25_000_000,
    100_000_000,
    1_000_000_000,
];

#[derive(Default)]
pub(crate) struct LatencyHistogram {
    buckets: [AtomicU64; HIST_BOUNDS_NS.len() + 1],
    sum_ns: AtomicU64,
}

impl LatencyHistogram {
    pub fn record(&self, ns: u64) {
        let bucket = HIST_BOUNDS_NS
            .iter()
            .position(|&b| ns <= b)
            .unwrap_or(HIST_BOUNDS_NS.len());
        self.buckets[bucket].fetch_add(1, Relaxed);
        self.sum_ns.fetch_add(ns, Relaxed);
    }

    pub fn render(&self, out: &mut String, metric: &str, labels: &str) {
        let mut cumulative = 0u64;
        for (idx, bound) in HIST_BOUNDS_NS.iter().enumerate() {
            cumulative += self.buckets[idx].load(Relaxed);
            writeln!(
                out,
                "was_{metric}_ns_bucket{{{labels},le=\"{bound}\"}} {cumulative}"
            )
            .unwrap();
        }
        cumulative += self.buckets[HIST_BOUNDS_NS.len()].load(Relaxed);
        writeln!(
            out,
            "was_{metric}_ns_bucket{{{labels},le=\"+Inf\"}} {cumulative}"
        )
        .unwrap();
        writeln!(
            out,
            "was_{metric}_ns_sum{{{labels}}} {}",
            self.sum_ns.load(Relaxed)
        )
        .unwrap();
        writeln!(out, "was_{metric}_ns_count{{{labels}}} {cumulative}").unwrap();
    }
}

#[derive(Default)]
pub struct Stats {
    pub(crate) export: Option<export::Source>,
    calls: AtomicU64,
    misses: AtomicU64,
    traps: AtomicU64,
    invalid_inputs: AtomicU64,
    queue_timeouts: AtomicU64,
    elapsed: AtomicU64,
    execution: AtomicU64,
    max: AtomicU64,
    lost: AtomicU64,
    histogram: LatencyHistogram,
    pub skipped: AtomicU64,
    pub standby_skips: AtomicU64,
    pub rejected: AtomicU64,
    pub reset_failures: AtomicU64,
    traces: Mutex<VecDeque<Sample>>,
}

const HISTORY: usize = 256;

impl Stats {
    pub fn new() -> Self {
        Self {
            traces: Mutex::new(VecDeque::with_capacity(HISTORY)),
            ..Self::default()
        }
    }

    pub fn record(&self, sample: Sample, parent: Option<std::num::NonZeroU64>) {
        self.calls.fetch_add(1, Relaxed);
        self.misses
            .fetch_add(sample.deadline_missed as u64, Relaxed);
        self.traps
            .fetch_add((sample.status == "trap") as u64, Relaxed);
        match sample.status {
            "queue_timeout" => {
                self.queue_timeouts.fetch_add(1, Relaxed);
            }
            "invalid_input" => {
                self.invalid_inputs.fetch_add(1, Relaxed);
            }
            _ => {}
        }
        self.elapsed.store(sample.elapsed_ns, Relaxed);
        self.execution.store(sample.execution_ns, Relaxed);
        self.max.fetch_max(sample.elapsed_ns, Relaxed);
        self.histogram.record(sample.elapsed_ns);
        if let Some(source) = &self.export {
            source.record(sample, parent);
        }
        // Observers may lose trace events, but cannot block a worker.
        if let Ok(mut traces) = self.traces.try_lock() {
            if traces.len() == HISTORY {
                traces.pop_front();
            }
            traces.push_back(sample);
        } else {
            self.lost.fetch_add(1, Relaxed);
        }
    }

    pub fn snapshot(&self) -> VecDeque<Sample> {
        self.traces
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn render(&self, out: &mut String, labels: &str) {
        for (metric, value) in [
            ("invocations_total", &self.calls),
            ("deadline_misses_total", &self.misses),
            ("queue_timeouts_total", &self.queue_timeouts),
            ("traps_total", &self.traps),
            ("reset_failures_total", &self.reset_failures),
            ("invalid_inputs_total", &self.invalid_inputs),
            ("last_elapsed_ns", &self.elapsed),
            ("last_execution_ns", &self.execution),
            ("max_elapsed_ns", &self.max),
            ("skipped_releases_total", &self.skipped),
            ("periodic_standby_skips_total", &self.standby_skips),
            ("rejected_total", &self.rejected),
            ("trace_drops_total", &self.lost),
        ] {
            writeln!(out, "was_{metric}{{{labels}}} {}", value.load(Relaxed)).unwrap();
        }
        self.histogram.render(out, "elapsed", labels);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounded_history_never_waits_for_reader() {
        let stats = Stats::new();
        let event = Sample {
            id: 0,
            trace_id: None,
            release_ns: 0,
            elapsed_ns: 5,
            execution_ns: 3,
            deadline_missed: true,
            status: "trap",
            output: None,
        };
        for id in 0..=HISTORY {
            stats.record(
                Sample {
                    id: id as u64,
                    ..event
                },
                None,
            );
        }
        let history = stats.traces.lock().unwrap();
        stats.record(event, None);
        assert_eq!(history.len(), HISTORY);
        assert_eq!(history.front().unwrap().id, 1);
        assert_eq!(stats.lost.load(Relaxed), 1);
        assert_eq!(stats.misses.load(Relaxed), HISTORY as u64 + 2);
    }

    #[test]
    fn histogram_buckets_are_cumulative_and_exact() {
        let stats = Stats::new();
        for elapsed_ns in [500, 12_000, 2_000_000_000] {
            stats.record(
                Sample {
                    id: 1,
                    trace_id: None,
                    release_ns: 0,
                    elapsed_ns,
                    execution_ns: elapsed_ns,
                    deadline_missed: false,
                    status: "ok",
                    output: Some(1),
                },
                None,
            );
        }
        let mut rendered = String::new();
        stats.render(&mut rendered, r#"node="a",function="inc",class="rt""#);
        assert!(
            rendered.contains(
                r#"was_elapsed_ns_bucket{node="a",function="inc",class="rt",le="1000"} 1"#
            )
        );
        assert!(
            rendered.contains(
                r#"was_elapsed_ns_bucket{node="a",function="inc",class="rt",le="25000"} 2"#
            )
        );
        assert!(
            rendered.contains(
                r#"was_elapsed_ns_bucket{node="a",function="inc",class="rt",le="+Inf"} 3"#
            )
        );
        assert!(
            rendered
                .contains(r#"was_elapsed_ns_sum{node="a",function="inc",class="rt"} 2000012500"#)
        );
        assert!(rendered.contains(r#"was_elapsed_ns_count{node="a",function="inc",class="rt"} 3"#));
    }
}
