use super::*;
use rusqlite::functions::FunctionFlags;
use std::{env, os::unix::fs::DirBuilderExt, process};

struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        let path = env::temp_dir().join(format!("was-store-{}", Uuid::new_v4()));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn config(path: &Path) -> Config {
    Config {
        directory: path.to_owned(),
        job_ttl_secs: None,
    }
}

#[test]
fn storage_is_bound_to_the_node_and_principal() -> Result<()> {
    let dir = Directory::new();
    let open = |node: &str, id: Option<&str>| Store::open(config(&dir.0), node, id, &[]);
    let worker = Some("spiffe://example.org/worker-a");
    let (store, ready) = open("worker", worker)?;
    assert!(!ready);
    assert!(open("worker", worker).is_err());
    store.initialize(&[], &[])?;
    drop(store);
    assert!(open("other", worker).is_err());
    assert!(open("worker", None).is_err());
    assert!(open("worker", Some("spiffe://example.org/worker-b")).is_err());
    assert!(open("worker", worker)?.1);
    fs::remove_file(dir.0.join(DATABASE))?;
    assert!(open("worker", worker).is_err());
    Ok(())
}

fn revision(value: i32) -> Result<Revision> {
    let spec =
        serde_json::from_str(r#"{"name":"test","class":"best_effort","module":"test.wasm"}"#)?;
    let bytes = wat::parse_str(format!(
        r#"(module (func (export "run") (param i32) (result i32) i32.const {value}))"#
    ))?;
    Revision::new(spec, bytes)
}

// Real process exits inside SQLite statements bypass Rust destructors and
// connection cleanup. Only the test binary exposes this SQLite function.
#[test]
fn crash_during_publication() -> Result<()> {
    const CHILD: &str = "WAS_TEST_CRASH_STORE";
    const STAGE: &str = "WAS_TEST_CRASH_STAGE";
    const DIED: i32 = 86;
    if let Some(path) = env::var_os(CHILD) {
        let (store, ready) = Store::open(config(path.as_ref()), "worker", None, &[])?;
        assert!(ready);
        let stage = env::var(STAGE)?;
        if stage != "commit" {
            let action = match stage.as_str() {
                "module" => "INSERT ON modules",
                "revision" => "INSERT ON revisions",
                "activate" => "UPDATE ON active",
                _ => panic!("unknown crash point"),
            };
            let db = store.connection()?;
            db.create_scalar_function(
                "stop_process",
                0,
                FunctionFlags::SQLITE_INNOCUOUS,
                |_| -> rusqlite::Result<i32> { process::exit(DIED) },
            )?;
            db.execute_batch(&format!(
                "CREATE TEMP TRIGGER fault AFTER {action} BEGIN SELECT stop_process(); END"
            ))?;
        }
        store.publish(&revision(2)?, Publication::Upload)?;
        assert_eq!(stage, "commit", "missed fault");
        process::exit(DIED);
    }

    let dir = Directory::new();
    let (store, _) = Store::open(config(&dir.0), "worker", None, &[])?;
    let original = revision(1)?;
    let id = original.id;
    store.initialize(&[original], &[])?;
    drop(store);
    for stage in ["module", "revision", "activate", "commit"] {
        let child = process::Command::new(env::current_exe()?)
            .args(["--exact", "storage::tests::crash_during_publication"])
            .env(CHILD, &dir.0)
            .env(STAGE, stage)
            .output()?;
        assert_eq!(child.status.code(), Some(DIED), "{stage}: {child:?}");
        let (store, ready) = Store::open(config(&dir.0), "worker", None, &[])?;
        assert!(ready);
        let active = store.active()?;
        assert_eq!(active.len(), 1);
        let committed = stage == "commit";
        assert_eq!(active[0].1 != id, committed);
        let count = if committed { 2 } else { 1 };
        assert_eq!(store.history("test")?.len(), count);
        let modules: i64 =
            store
                .connection()?
                .query_row("SELECT COUNT(*) FROM modules", [], |r| r.get(0))?;
        assert_eq!(modules, count as i64);
        let saved = store.revision("test", active[0].1)?.unwrap();
        assert_eq!(saved.bytes, revision(count as i32)?.bytes);
    }
    Ok(())
}

#[test]
fn polling_never_waits_for_sql_or_exposes_uncommitted_work() -> Result<()> {
    use crate::{
        jobs::Pools,
        scheduler::{Job, Payload},
    };
    use crossbeam_channel::bounded;
    use std::{thread, time::Instant};

    let dir = Directory::new();
    let (store, _) = Store::open(config(&dir.0), "worker", None, &[])?;
    store.initialize(&[], &[])?;
    let mut pools = Pools::default();
    pools.restore(store.clone(), "worker")?;
    let jobs = pools.pool(None).unwrap();
    let (queue, worker) = bounded(1);
    let submit = || {
        jobs.try_submit(
            "worker",
            "inc",
            &queue,
            Job {
                release: Instant::now(),
                trace_id: None,
                input: Payload::I32(42),
                reply: tokio::sync::oneshot::channel().0,
            },
            None,
        )
        .unwrap()
    };
    let previous = submit();
    worker.recv()?;
    jobs.complete(previous, None);

    let (entered, waiting) = bounded(1);
    let (release, proceed) = bounded(1);
    {
        let db = store.connection()?;
        // Pause inside both the queued insert and terminal insert. A timeout
        // is only a deadlock guard, never a latency assertion.
        db.create_scalar_function(
            "pause_insert",
            0,
            FunctionFlags::SQLITE_INNOCUOUS,
            move |_| {
                entered.send(()).unwrap();
                Ok(proceed.recv_timeout(Duration::from_secs(5)).is_ok())
            },
        )?;
        db.execute_batch(
            "CREATE TEMP TRIGGER pause AFTER INSERT ON jobs
            WHEN NOT pause_insert() BEGIN SELECT RAISE(ABORT, 'reader blocked'); END",
        )?;
    }
    let status = |id| serde_json::to_value(jobs.get(id).unwrap()).unwrap()["status"].clone();
    thread::scope(|scope| {
        let submitter = scope.spawn(submit);
        waiting.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(status(previous), "stopped");
        assert!(worker.is_empty(), "dispatch before admission commit");
        release.send(()).unwrap();
        let id = submitter.join().unwrap();
        worker.recv().unwrap();
        let writer = jobs.clone();
        let finish = scope.spawn(move || writer.complete(id, None));
        waiting.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(status(previous), "stopped");
        assert_eq!(status(id), "queued");
        assert!(jobs.subscribe(previous, None).is_none());
        assert!(jobs.subscribe(id, Some("other")).is_none());
        let reader = jobs.subscribe(id, Some("inc")).unwrap();
        let second = jobs.subscribe(id, None).unwrap();
        assert!(!reader.has_changed().unwrap());
        release.send(()).unwrap();
        finish.join().unwrap();
        assert!(reader.has_changed().is_err());
        assert!(second.has_changed().is_err());
        assert_eq!(status(id), "stopped");
        assert!(jobs.subscribe(id, None).is_none());
    });
    Ok(())
}

#[test]
fn queue_timeout_is_terminal_after_restart() -> Result<()> {
    use crate::{
        jobs::Pools,
        scheduler::{InvokeResult, Job, Payload},
        telemetry::Sample,
    };

    let dir = Directory::new();
    let id = {
        let (store, _) = Store::open(config(&dir.0), "worker", None, &[])?;
        store.initialize(&[], &[])?;
        let mut pools = Pools::default();
        pools.restore(store, "worker")?;
        let jobs = pools.pool(None).unwrap();
        let (queue, worker) = crossbeam_channel::bounded(1);
        let id = jobs
            .try_submit(
                "worker",
                "inc",
                &queue,
                Job {
                    release: std::time::Instant::now(),
                    trace_id: None,
                    input: Payload::I32(42),
                    reply: tokio::sync::oneshot::channel().0,
                },
                None,
            )
            .unwrap();
        worker.try_recv()?;
        jobs.complete(
            id,
            Some(InvokeResult {
                sample: Sample {
                    id: 1,
                    trace_id: None,
                    release_ns: 0,
                    elapsed_ns: 50000,
                    execution_ns: 0,
                    deadline_missed: false,
                    status: "queue_timeout",
                    output: None,
                },
                output_bytes: None,
            }),
        );
        id
    };
    let (store, _) = Store::open(config(&dir.0), "worker", None, &[])?;
    let mut pools = Pools::default();
    pools.restore(store, "worker")?;
    let saved = serde_json::to_value(pools.pool(None).unwrap().get(id).unwrap())?;
    assert_eq!(saved["status"], "queue_timeout");
    assert!(saved["output"].is_null());
    Ok(())
}

// Exercise SQLite's real SQLITE_FULL rollback without consuming the host
// filesystem. This limit affects only this test connection.
fn limit_growth(store: &Store, extra_pages: i64) -> Result<()> {
    let db = store.connection()?;
    let pages: i64 = db.query_row("PRAGMA page_count", [], |r| r.get(0))?;
    let ceiling = pages + extra_pages;
    let applied: i64 = db.query_row(&format!("PRAGMA max_page_count={ceiling}"), [], |r| {
        r.get(0)
    })?;
    assert_eq!(applied, ceiling);
    Ok(())
}

#[test]
fn full_database_rolls_back_publication_without_orphan_modules() -> Result<()> {
    let dir = Directory::new();
    let (store, _) = Store::open(config(&dir.0), "worker", None, &[])?;
    let initial = revision(1)?;
    let id = initial.id;
    store.initialize(&[initial], &[])?;
    let mut update = revision(2)?;
    // The small module can be inserted, but the revision needs overflow pages.
    for i in 0..32 {
        update.spec.env.insert(format!("key{i}"), "x".repeat(4096));
    }
    assert!(update.spec.validate());
    limit_growth(&store, 0)?;
    let error = store.publish(&update, Publication::Upload).unwrap_err();
    assert_eq!(
        error
            .downcast_ref::<rusqlite::Error>()
            .and_then(rusqlite::Error::sqlite_error_code),
        Some(rusqlite::ErrorCode::DiskFull)
    );
    assert_eq!(store.active()?, [("test".into(), id)]);
    assert_eq!(store.history("test")?.len(), 1);
    let modules: i64 = store
        .connection()?
        .query_row("SELECT count(*) FROM modules", [], |r| r.get(0))?;
    assert_eq!(modules, 1);
    limit_growth(&store, 256)?;
    store.publish(&update, Publication::Upload)?;
    drop(store);
    let (reopened, ready) = Store::open(config(&dir.0), "worker", None, &[])?;
    assert!(ready);
    assert_eq!(reopened.active()?, [("test".into(), update.id)]);
    assert_eq!(reopened.history("test")?.len(), 2);
    Ok(())
}

#[test]
fn full_job_journal_rejects_before_dispatch_and_recovers_lost_results() -> Result<()> {
    use crate::{
        jobs::{Pools, Rejection},
        scheduler::{InvokeResult, Job, Payload},
        telemetry::Sample,
    };
    use std::time::Instant;

    let dir = Directory::new();
    let (queue, worker) = crossbeam_channel::bounded(1);
    let previous;
    let mut pending = Vec::new();
    {
        let (store, _) = Store::open(config(&dir.0), "worker", None, &[])?;
        store.initialize(&[], &[])?;
        let mut pools = Pools::default();
        pools.restore(store.clone(), "worker")?;
        let jobs = pools.pool(None).unwrap();
        let submit = || {
            jobs.try_submit(
                "worker",
                "echo",
                &queue,
                Job {
                    release: Instant::now(),
                    trace_id: None,
                    input: Payload::Bytes("{}".into(), crate::Encoding::Json),
                    reply: tokio::sync::oneshot::channel().0,
                },
                None,
            )
        };
        previous = submit().unwrap();
        worker.try_recv()?;
        jobs.complete(previous, None);
        limit_growth(&store, 0)?;
        // Fill the current leaf with real admissions. The first page split
        // needs additional space and must fail before enqueue.
        loop {
            match submit() {
                Ok(id) => {
                    worker.try_recv()?;
                    pending.push(id);
                }
                Err(Rejection::Unavailable) => break,
                other => panic!("expected a storage rejection, got {other:?}"),
            }
        }
        assert!(worker.is_empty());
        assert!(jobs.available());
        let count: i64 = store
            .connection()?
            .query_row("SELECT count(*) FROM jobs", [], |r| r.get(0))?;
        assert_eq!(count as usize, pending.len() + 1);

        // Space restored before dispatch permits new admissions. Exhausting it
        // during completion instead must invalidate reads and wake waiters.
        limit_growth(&store, 128)?;
        let id = submit().unwrap();
        worker.try_recv()?;
        pending.push(id);
        let waiter = jobs.subscribe(id, None).unwrap();
        limit_growth(&store, 0)?;
        jobs.complete(
            id,
            Some(InvokeResult {
                sample: Sample {
                    id: 1,
                    trace_id: None,
                    release_ns: 0,
                    elapsed_ns: 0,
                    execution_ns: 0,
                    deadline_missed: false,
                    status: "ok",
                    output: None,
                },
                output_bytes: Some(vec![b'x'; guest::MAX_PAYLOAD]),
            }),
        );
        assert!(!jobs.available());
        assert!(waiter.has_changed().is_err());
        assert_eq!(submit(), Err(Rejection::Unavailable));
        assert!(worker.is_empty());
        let saved = serde_json::to_value(jobs.get(id).unwrap())?;
        assert_eq!(saved["status"], "queued");
        assert!(saved.get("output_payload").is_none());
    }
    let (store, ready) = Store::open(config(&dir.0), "worker", None, &[])?;
    assert!(ready);
    let mut pools = Pools::default();
    pools.restore(store, "worker")?;
    let jobs = pools.pool(None).unwrap();
    assert!(jobs.available());
    assert_eq!(
        serde_json::to_value(jobs.get(previous).unwrap())?["status"],
        "stopped"
    );
    for id in pending {
        let saved = serde_json::to_value(jobs.get(id).unwrap())?;
        assert_eq!(saved["status"], "interrupted");
        assert!(saved.get("output_payload").is_none());
    }
    assert!(worker.is_empty());
    Ok(())
}
