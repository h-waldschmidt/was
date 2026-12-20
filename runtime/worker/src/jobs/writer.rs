//! Serialize durable job mutations off the HTTP and guest execution threads.
use super::MAX_JOBS;
use crate::telemetry::LatencyHistogram;
use crossbeam_channel::{Sender, bounded, select_biased};
use std::{fmt::Write, sync::Arc, time::Instant};
use tokio::sync::{Semaphore, oneshot};

struct Work {
    queued: Instant,
    run: Box<dyn FnOnce() + Send>,
}

impl Work {
    fn new(run: impl FnOnce() + Send + 'static) -> Self {
        Self {
            queued: Instant::now(),
            run: Box::new(run),
        }
    }
}

#[derive(Default)]
struct Timings {
    wait: LatencyHistogram,
    work: LatencyHistogram,
}

impl Timings {
    fn execute(&self, work: Work) {
        let start = Instant::now();
        self.wait
            .record(start.duration_since(work.queued).as_nanos() as u64);
        (work.run)();
        self.work.record(start.elapsed().as_nanos() as u64);
    }
}

#[derive(Default)]
struct Metrics {
    admission: Timings,
    completion: Timings,
}

// Each owner can have at most one waiting request per pending slot, up to
// the default guest queue depth. The sum of pending limits is <= MAX_JOBS.
pub(super) fn admission_slots(pending: usize) -> Arc<Semaphore> {
    Arc::new(Semaphore::new(pending.min(32)))
}

pub(crate) struct Writer {
    admissions: Sender<Work>,
    completions: Sender<Work>,
    thread: std::thread::JoinHandle<()>,
    metrics: Arc<Metrics>,
}

impl Writer {
    pub(crate) fn start() -> std::io::Result<Self> {
        let (admissions, submits) = bounded::<Work>(MAX_JOBS);
        let (completions, results) = bounded::<Work>(MAX_JOBS);
        let metrics = Arc::<Metrics>::default();
        let timings = metrics.clone();
        let thread = std::thread::Builder::new()
            .name("job-journal".into())
            .spawn(move || {
                // Both senders live together in the store. A queued mutation
                // holds the store alive, so disconnect means there is no work.
                while let (Ok(work), stats) = select_biased! {
                    recv(results) -> result => (result, &timings.completion),
                    recv(submits) -> result => (result, &timings.admission),
                } {
                    stats.execute(work);
                }
            })?;
        Ok(Self {
            admissions,
            completions,
            thread,
            metrics,
        })
    }

    pub(super) fn available(&self) -> bool {
        !self.thread.is_finished()
    }

    pub(crate) fn render(&self, out: &mut String, node: &str) {
        for (operation, queue, stats) in [
            ("admission", &self.admissions, &self.metrics.admission),
            ("completion", &self.completions, &self.metrics.completion),
        ] {
            let labels = format!(r#"node="{node}",operation="{operation}""#);
            writeln!(
                out,
                "was_job_writer_queue_depth{{{labels}}} {}",
                queue.len()
            )
            .unwrap();
            stats.wait.render(out, "job_writer_wait", &labels);
            stats.work.render(out, "job_writer_work", &labels);
        }
    }

    pub(super) fn admit<T: Send + 'static>(
        &self,
        slots: &Arc<Semaphore>,
        operation: impl FnOnce() -> T + Send + 'static,
    ) -> Result<oneshot::Receiver<T>, super::Rejection> {
        let permit = slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| super::Rejection::Busy("job admission queue full"))?;
        let (reply, result) = oneshot::channel();
        let runtime = tokio::runtime::Handle::current();
        self.admissions
            .try_send(Work::new(move || {
                drop(permit);
                // Once started, persist, dispatch and register completion even
                // if the request times out while the transaction is in progress.
                if !reply.is_closed() {
                    let _entered = runtime.enter();
                    let _ = reply.send(operation());
                }
            }))
            .map_err(|_| super::Rejection::Unavailable)?;
        Ok(result)
    }

    pub(super) fn finish(&self, operation: impl FnOnce() + Send + 'static) {
        // Every completion owns a distinct, non-evictable pending record
        // until it is processed. At most MAX_JOBS can exist across all owners.
        if self.completions.try_send(Work::new(operation)).is_err() {
            eprintln!("job journal writer stopped before completion");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn full_owner_does_not_block_completions_or_another_owner() {
        let writer = Writer::start().unwrap();
        let caller = admission_slots(1);
        let other = admission_slots(MAX_JOBS);
        assert_eq!(other.available_permits(), 32);

        // Hold one transaction open. Cancel its client after execution
        // starts and cancel another client before its turn.
        let (entered, started) = oneshot::channel();
        let (release, proceed) = bounded(1);
        let (event, events) = bounded(4);
        let record = event.clone();
        let first = writer
            .admit(&caller, move || {
                entered.send(()).unwrap();
                proceed.recv_timeout(Duration::from_secs(5)).unwrap();
                record.send("first").unwrap();
            })
            .unwrap();
        started.await.unwrap();
        drop(first);
        let record = event.clone();
        drop(
            writer
                .admit(&caller, move || record.send("cancelled").unwrap())
                .unwrap(),
        );
        assert!(matches!(
            writer.admit(&caller, || ()),
            Err(crate::jobs::Rejection::Busy(_))
        ));
        let record = event.clone();
        let last = writer
            .admit(&other, move || record.send("other").unwrap())
            .unwrap();
        writer.finish(move || event.send("completion").unwrap());
        assert_eq!((writer.admissions.len(), writer.completions.len()), (2, 1));
        release.send(()).unwrap();
        last.await.unwrap();
        assert_eq!(
            events.try_iter().collect::<Vec<_>>(),
            ["first", "completion", "other"]
        );
        assert_eq!((writer.admissions.len(), writer.completions.len()), (0, 0));
        assert_eq!(caller.available_permits(), 1);
    }
}
