//! Persist admission before dispatch. The queue is deliberately absent from
//! the database. A process death never causes a second guest invocation.
use super::{JobRecord, JobStore, MAX_JOBS, Pools};
use crate::storage::{Store, now_ms};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, params};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use uuid::Uuid;

pub(super) struct Journal {
    pub(super) db: Arc<Store>,
    pub(super) slots: Arc<tokio::sync::Semaphore>,
    owner: String,
    failed: AtomicBool,
}

fn insert(db: &Connection, owner: &str, record: &JobRecord) -> Result<()> {
    db.prepare_cached("INSERT INTO jobs(id,owner,record,expires_ms) VALUES(?1,?2,?3,?4)")?
        .execute(params![
            record.job_id.to_string(),
            owner,
            serde_json::to_string(record)?,
            record.expires_ms
        ])?;
    Ok(())
}

impl Journal {
    pub(super) fn available(&self) -> bool {
        !self.failed.load(Ordering::Acquire) && self.db.jobs.available()
    }

    pub(super) fn submit(&self, rec: &JobRecord) -> Result<()> {
        insert(&*self.db.connection()?, &self.owner, rec)
    }

    pub(super) fn remove(&self, ids: &[Uuid]) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let mut db = self.db.connection()?;
        let tx = db.transaction()?;
        for id in ids {
            ensure!(
                tx.prepare_cached("DELETE FROM jobs WHERE id=?1 AND owner=?2")?
                    .execute(params![id.to_string(), self.owner])?
                    == 1,
                "missing job"
            );
        }
        tx.commit()?;
        Ok(())
    }

    pub(super) fn finish(&self, rec: &mut JobRecord) -> Result<()> {
        rec.expires_ms = Some(now_ms()? + self.db.job_ttl_ms);
        let mut db = self.db.connection()?;
        let tx = db.transaction()?;
        // A new sequence number preserves completion order across restarts.
        ensure!(
            tx.prepare_cached("DELETE FROM jobs WHERE id=?1 AND owner=?2 AND expires_ms IS NULL")?
                .execute(params![rec.job_id.to_string(), self.owner])?
                == 1,
            "missing pending job"
        );
        insert(&tx, &self.owner, rec)?;
        tx.commit()?;
        Ok(())
    }

    // Once a post-dispatch write fails, never report an undurable result or
    // permit further changes to this owner's history. Restart reconciles it.
    pub(super) fn check(&self, result: Result<()>) -> bool {
        if let Err(e) = result {
            self.failed.store(true, Ordering::Release);
            eprintln!("job journal unavailable until restart: {e:#}");
            return false;
        }
        true
    }
}

impl Pools {
    pub(crate) fn restore(&mut self, store: Arc<Store>, node: &str) -> Result<()> {
        let now = now_ms()?;
        let mut db = store.connection()?;
        let tx = db.transaction()?;
        tx.execute("DELETE FROM jobs WHERE expires_ms<=?1", [now])?;
        let mut discard = Vec::new();
        let mut interrupted = Vec::new();
        {
            // Terminal rows precede unfinished calls, whose interruption
            // becomes the most recent completion on recovery.
            let mut query = tx.prepare(
                "SELECT owner,id,record,expires_ms FROM jobs ORDER BY expires_ms IS NULL,seq",
            )?;
            let mut rows = query.query([])?;
            let mut count = 0;
            while let Some(row) = rows.next()? {
                count += 1;
                // Each owner can have one extra intent if eviction failed.
                // That owner's journal stops accepting work until recovery.
                ensure!(count <= 2 * MAX_JOBS, "invalid persistent job count");
                let owner = row.get_ref(0)?.as_str()?;
                let id = Uuid::parse_str(row.get_ref(1)?.as_str()?)?;
                let Some(pool) = self.pool((!owner.is_empty()).then_some(owner)) else {
                    // Revoked quota partitions cannot consume a new owner's budget.
                    discard.push(id);
                    continue;
                };
                let mut rec: JobRecord = serde_json::from_str(row.get_ref(2)?.as_str()?)?;
                ensure!(
                    rec.job_id == id
                        && rec.node == node
                        && rec.expires_ms == row.get(3)?
                        && crate::scheduler::valid_name(&rec.function),
                    "inconsistent stored job"
                );
                if rec.expires_ms.is_none() {
                    ensure!(
                        rec.status == "queued" && rec.result_bytes() == 0,
                        "invalid pending job"
                    );
                    rec.status = "interrupted".into();
                    rec.expires_ms = Some(now + store.job_ttl_ms);
                    interrupted.push((owner.to_owned(), rec.clone()));
                } else {
                    ensure!(
                        matches!(
                            rec.status.as_ref(),
                            "ok" | "trap"
                                | "invalid_input"
                                | "stopped"
                                | "interrupted"
                                | "queue_timeout"
                        ),
                        "invalid terminal job"
                    );
                }
                let mut history = pool.inner.lock().expect("private store during startup");
                history.retained += rec.result_bytes();
                history.records.insert(id, rec);
                history.completed.push_back(id);
                discard.extend(history.trim(pool.limits));
            }
        }
        for (owner, rec) in interrupted {
            tx.execute("DELETE FROM jobs WHERE id=?1", [rec.job_id.to_string()])?;
            insert(&tx, &owner, &rec)?;
        }
        for id in discard {
            tx.execute("DELETE FROM jobs WHERE id=?1", [id.to_string()])?;
        }
        tx.commit()?;
        let attach = |owner: String, pool: &mut Arc<JobStore>| -> Result<()> {
            let pool = Arc::get_mut(pool).context("shared job store before recovery")?;
            pool.journal = Some(Journal {
                db: store.clone(),
                slots: super::writer::admission_slots(pool.limits.max_pending),
                owner,
                failed: AtomicBool::new(false),
            });
            Ok(())
        };
        match self {
            Self::Local(pool) => attach(String::new(), pool)?,
            Self::Scoped(pools) => {
                for (owner, pool) in pools {
                    attach(owner.clone(), pool)?;
                }
            }
        }
        Ok(())
    }
}
