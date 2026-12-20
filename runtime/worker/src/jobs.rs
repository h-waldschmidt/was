//! Worker-local, bounded asynchronous job histories. Each identity owns its
//! store across all function revisions, independent of proxy connections.
pub(crate) mod http;
mod journal;
mod writer;
use crate::{
    guest, output_text,
    scheduler::{self, Job, Payload},
    trace_string,
};
use base64::prelude::*;
use serde::{Deserialize, Serialize};
use std::{
    borrow::Cow,
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::Instant,
};
use uuid::Uuid;
pub(crate) use writer::Writer;

const MAX_JOBS: usize = 1024;
// A single invalid UTF-8 byte can expand to a three-byte replacement character.
const MAX_TEXT: usize = 3 * guest::MAX_PAYLOAD;

#[derive(Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
struct Limits {
    max_pending: usize,
    max_jobs: usize,
    max_result_bytes: usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Quota {
    client: String,
    limits: Limits,
}

pub(super) enum Pools {
    Local(Arc<JobStore>),
    Scoped(HashMap<String, Arc<JobStore>>),
}

impl Default for Pools {
    fn default() -> Self {
        Self::Local(Arc::default())
    }
}

impl Pools {
    pub(super) fn scoped(quotas: &[Quota]) -> Result<Self, &'static str> {
        let mut pools = HashMap::new();
        let mut available = MAX_JOBS;
        for quota in quotas {
            let client = quota
                .client
                .parse::<spiffe::SpiffeId>()
                .map_err(|_| "invalid job quota SPIFFE ID")?;
            let limits = quota.limits;
            if limits.max_pending == 0
                || limits.max_pending > limits.max_jobs
                || limits.max_jobs > available
                || !(size_of::<i32>()..=MAX_TEXT * limits.max_jobs)
                    .contains(&limits.max_result_bytes)
            {
                return Err("invalid job limits or total exceeds 1024 jobs");
            }
            available -= limits.max_jobs;
            let key = BASE64_URL_SAFE_NO_PAD.encode(client.to_string());
            if pools.insert(key, Arc::new(JobStore::new(limits))).is_some() {
                return Err("duplicate job quota SPIFFE ID");
            }
        }
        Ok(Self::Scoped(pools))
    }

    pub(super) fn pool(&self, owner: Option<&str>) -> Option<Arc<JobStore>> {
        match (self, owner) {
            (Self::Local(store), None) => Some(store.clone()),
            (Self::Scoped(pools), Some(key)) => pools.get(key).cloned(),
            _ => None,
        }
    }
}

impl Default for JobStore {
    fn default() -> Self {
        Self::new(Limits {
            max_pending: MAX_JOBS,
            max_jobs: MAX_JOBS,
            max_result_bytes: MAX_JOBS * MAX_TEXT,
        })
    }
}

impl JobRecord {
    fn result_bytes(&self) -> usize {
        self.output_payload.as_ref().map_or(0, |text| text.len())
            + self.output.map_or(0, |_| size_of::<i32>())
    }

    fn resolve(&mut self, result: Option<(crate::telemetry::Sample, Option<Box<str>>)>) {
        self.reservation = 0;
        if let Some((sample, payload)) = result {
            self.invocation_id = Some(sample.id);
            self.status = sample.status.into();
            self.output = sample.output;
            self.output_payload = payload;
            self.elapsed_ns = Some(sample.elapsed_ns);
            self.execution_ns = Some(sample.execution_ns);
        } else {
            self.status = "stopped".into();
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct JobRecord {
    #[serde(skip)]
    reservation: usize,
    job_id: Uuid,
    #[serde(skip_serializing_if = "Option::is_none")]
    invocation_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    trace_id: Option<String>,
    node: String,
    pub(super) function: String,
    status: Cow<'static, str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    revision: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    expires_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_payload: Option<Box<str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    elapsed_ns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    execution_ns: Option<u64>,
}

pub(super) struct JobStore {
    limits: Limits,
    inner: Mutex<JobHistory>,
    journal: Option<journal::Journal>,
}

#[derive(Default)]
struct JobHistory {
    reserved: usize,
    retained: usize,
    completed: VecDeque<Uuid>,
    records: HashMap<Uuid, JobRecord>,
    // At most one watch channel per pending job, allocated only on demand.
    // Receivers hold no history lock or reference to the output.
    waiters: HashMap<Uuid, tokio::sync::watch::Sender<()>>,
}

#[derive(Debug, PartialEq)]
pub(super) enum Rejection {
    InsufficientBudget,
    Unavailable,
    Busy(&'static str),
}

impl JobHistory {
    fn trim(&mut self, limits: Limits) -> Vec<Uuid> {
        let mut evicted = Vec::new();
        while self.records.len() > limits.max_jobs
            || self.retained + self.reserved > limits.max_result_bytes
        {
            let old = self.completed.pop_front().expect("completed job available");
            let record = self.records.remove(&old).expect("completed job recorded");
            self.retained -= record.result_bytes();
            evicted.push(old);
        }
        evicted
    }
}

impl JobStore {
    // This mutex guards the published history only. The worker serializes
    // durable mutations separately, so never hold this guard across disk I/O.
    fn history(&self) -> std::sync::MutexGuard<'_, JobHistory> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn available(&self) -> bool {
        self.journal
            .as_ref()
            .is_none_or(journal::Journal::available)
    }

    fn new(limits: Limits) -> Self {
        Self {
            limits,
            inner: Mutex::default(),
            journal: None,
        }
    }

    pub(super) fn try_submit(
        &self,
        node: &str,
        function: &str,
        queue: &crossbeam_channel::Sender<Job>,
        mut job: Job,
        revision: Option<Uuid>,
    ) -> Result<Uuid, Rejection> {
        use Rejection::{Busy, InsufficientBudget};
        let reservation = match &job.input {
            Payload::I32(_) => size_of::<i32>(),
            Payload::Bytes(..) => MAX_TEXT,
        };
        if reservation > self.limits.max_result_bytes {
            return Err(InsufficientBudget);
        }
        // Generate before dispatch, outside the store lock. Never overwrite a live result.
        let id = Uuid::new_v4();
        let mut guard = self.history();
        if guard.records.contains_key(&id) {
            return Err(Busy("job ID unavailable"));
        }
        // Reserve capacity through admission. A rejected request must neither
        // run nor evict an existing result, even if all slots are occupied.
        if guard.records.len() - guard.completed.len() >= self.limits.max_pending {
            return Err(Busy("all job slots busy"));
        }
        if guard.reserved + reservation > self.limits.max_result_bytes {
            return Err(Busy("job result budget exhausted"));
        }
        let rec = JobRecord {
            reservation,
            job_id: id,
            invocation_id: None,
            trace_id: trace_string(job.trace.map(|ctx| ctx.id)),
            node: node.to_string(),
            function: function.to_string(),
            status: "queued".into(),
            revision,
            expires_ms: None,
            output: None,
            output_payload: None,
            elapsed_ns: None,
            execution_ns: None,
        };
        if let Some(journal) = &self.journal {
            if !journal.available() {
                return Err(Rejection::Unavailable);
            }
            if queue.is_full() {
                return Err(Busy("worker busy or unavailable"));
            }
            drop(guard);
            journal.submit(&rec).map_err(|e| {
                eprintln!("cannot commit job admission: {e:#}");
                Rejection::Unavailable
            })?;
            guard = self.history();
        }
        job.release = Instant::now();
        if queue.try_send(job).is_err() {
            drop(guard);
            if let Some(journal) = &self.journal
                && !journal.check(journal.remove(&[id]))
            {
                self.history().waiters.clear();
            }
            return Err(Busy("worker busy or unavailable"));
        }
        guard.reserved += reservation;
        guard.records.insert(id, rec);
        let evicted = guard.trim(self.limits);
        drop(guard);
        if let Some(journal) = &self.journal
            && !journal.check(journal.remove(&evicted))
        {
            self.history().waiters.clear();
        }
        Ok(id)
    }

    pub(super) fn complete(&self, id: Uuid, res: Option<scheduler::InvokeResult>) {
        let res = res.map(|out| {
            (
                out.sample,
                out.output_bytes
                    .map(|bytes| output_text(bytes).into_boxed_str()),
            )
        });
        let mut guard = self.history();
        let Some(rec) = guard.records.get_mut(&id) else {
            return;
        };
        let reserved = rec.reservation;
        if reserved == 0 {
            return;
        }
        let retained = if let Some(journal) = &self.journal {
            // Leave the queued record visible until commit. A failed
            // write must never expose an uncommitted output to a reader.
            let mut terminal = rec.clone();
            drop(guard);
            terminal.resolve(res);
            if !journal.check(journal.finish(&mut terminal)) {
                self.history().waiters.clear();
                return;
            }
            let retained = terminal.result_bytes();
            guard = self.history();
            guard.records.insert(id, terminal);
            retained
        } else {
            rec.resolve(res);
            rec.result_bytes()
        };
        debug_assert!(retained <= reserved);
        guard.reserved -= reserved;
        guard.retained += retained;
        guard.completed.push_back(id);
        let signal = guard.waiters.remove(&id);
        drop(guard);
        drop(signal);
    }

    // Subscribe under the same lock as publication. A racing completion
    // either precedes this check or closes the channel, even before first poll.
    pub(super) fn subscribe(
        &self,
        id: Uuid,
        name: Option<&str>,
    ) -> Option<tokio::sync::watch::Receiver<()>> {
        let mut history = self.history();
        let record = history.records.get(&id)?;
        if record.reservation == 0
            || name.is_some_and(|s| s != record.function)
            || !self.available()
        {
            return None;
        }
        Some(
            history
                .waiters
                .entry(id)
                .or_insert_with(|| tokio::sync::watch::channel(()).0)
                .subscribe(),
        )
    }

    pub(super) fn get(&self, id: Uuid) -> Option<JobRecord> {
        let guard = self.history();
        guard
            .records
            .get(&id)
            .filter(|r| {
                r.expires_ms
                    .is_none_or(|expiry| crate::storage::now_ms().is_ok_and(|now| now < expiry))
            })
            .cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Rejection::{Busy, InsufficientBudget};
    use crossbeam_channel::bounded;
    use tokio::sync::oneshot;
    #[test]
    fn pending_jobs_cannot_be_evicted_or_dispatched_without_a_slot() {
        let jobs = JobStore::default();
        let (tx, rx) = bounded(1);
        let submit = || {
            let job = Job {
                release: Instant::now(),
                trace: None,
                input: Payload::I32(1),
                reply: oneshot::channel().0,
            };
            jobs.try_submit("node", "inc", &tx, job, None)
        };
        let mut ids = Vec::with_capacity(MAX_JOBS);
        for i in 0..MAX_JOBS {
            if i > 0 {
                rx.try_recv().unwrap();
            }
            ids.push(submit().unwrap());
        }
        assert_eq!(submit(), Err(Busy("all job slots busy")));
        jobs.complete(ids[1], None);
        assert_eq!(submit(), Err(Busy("worker busy or unavailable")));
        assert_eq!(jobs.get(ids[1]).unwrap().status, "stopped");
        rx.try_recv().unwrap();
        let replacement = submit().unwrap();
        assert!(!ids.contains(&replacement));
        assert_eq!(jobs.get(ids[0]).unwrap().status, "queued");
        assert!(jobs.get(ids[1]).is_none());
    }

    fn quota(client: &str, max_pending: usize, max_jobs: usize, max_result_bytes: usize) -> Quota {
        Quota {
            client: client.into(),
            limits: Limits {
                max_pending,
                max_jobs,
                max_result_bytes,
            },
        }
    }

    #[test]
    fn validates_partition_sizes_and_denies_unassigned_access() {
        let a = "spiffe://example.org/a";
        let b = "spiffe://example.org/b";
        for bad in [
            vec![quota(a, 0, 1, 4)],
            vec![quota(a, 2, 1, 8)],
            vec![quota(a, 1, 1, 3)],
            vec![quota(a, 1, 1, MAX_TEXT + 1)],
            vec![quota("invalid", 1, 1, 4)],
            vec![quota(a, 1, 1, 4), quota(a, 1, 1, 4)],
            vec![quota(a, 1, MAX_JOBS, 4), quota(b, 1, 1, 4)],
            vec![quota(a, 1, usize::MAX, 4)],
        ] {
            assert!(Pools::scoped(&bad).is_err());
        }
        let pools = Pools::scoped(&[quota(a, 1, MAX_JOBS, 4)]).unwrap();
        let key = BASE64_URL_SAFE_NO_PAD.encode(a);
        assert!(pools.pool(None).is_none());
        assert!(pools.pool(Some(&key)).is_some());
        assert!(
            pools
                .pool(Some(&BASE64_URL_SAFE_NO_PAD.encode(b)))
                .is_none()
        );
        assert!(Pools::default().pool(Some(&key)).is_none());
    }

    fn job(input: Payload) -> Job {
        Job {
            release: Instant::now(),
            trace: None,
            input,
            reply: oneshot::channel().0,
        }
    }

    fn bytes() -> Job {
        job(Payload::Bytes("{}".into(), crate::Encoding::Json))
    }

    #[test]
    fn pending_limit_spans_functions_and_stopped_jobs_release_slots() {
        let store = JobStore::new(quota("a", 1, 2, 8).limits);
        let (tx, rx) = bounded(2);
        let submit = |name| store.try_submit("node", name, &tx, job(Payload::I32(1)), None);
        let first = submit("a").unwrap();
        assert_eq!(submit("b"), Err(Busy("all job slots busy")));
        rx.try_recv().unwrap();
        assert!(rx.try_recv().is_err());
        store.complete(first, None);
        store.complete(first, None);
        assert!(submit("b").is_ok());
        assert_eq!(store.get(first).unwrap().status, "stopped");
        assert_eq!(
            store.try_submit("node", "c", &tx, bytes(), None),
            Err(InsufficientBudget)
        );
    }

    #[test]
    fn text_reservations_cover_invalid_utf8_and_shrink_to_actual_output() {
        let store = JobStore::new(quota("a", 3, 3, MAX_TEXT + 2).limits);
        let (tx, rx) = bounded(3);
        let submit = || store.try_submit("node", "bytes", &tx, bytes(), None);
        let complete = |id, output| {
            store.complete(
                id,
                Some(scheduler::InvokeResult {
                    sample: crate::telemetry::Sample {
                        id: 1,
                        trace_id: None,
                        release_ns: 0,
                        elapsed_ns: 0,
                        execution_ns: 0,
                        deadline_missed: false,
                        status: "ok",
                        output: None,
                    },
                    output_bytes: Some(output),
                }),
            )
        };
        let a = submit().unwrap();
        assert_eq!(submit(), Err(Busy("job result budget exhausted")));
        rx.try_recv().unwrap();
        assert!(rx.try_recv().is_err());
        complete(a, b"ok".to_vec());
        let b = submit().unwrap();
        complete(b, vec![0xff; guest::MAX_PAYLOAD]);
        assert_eq!(store.get(b).unwrap().result_bytes(), MAX_TEXT);
        assert_eq!(store.get(a).unwrap().result_bytes(), 2);
        let c = submit().unwrap();
        assert!(store.get(a).is_none() && store.get(b).is_none());
        assert_eq!(store.get(c).unwrap().status, "queued");
    }
}
