//! Optional single-host state. One owner per private directory. The Wasm bytes,
//! revision and active pointer share a transaction and a backup boundary.
use crate::{guest, scheduler::Spec};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use uuid::Uuid;

#[cfg(test)]
mod tests;

const DATABASE: &str = "state.sqlite3";
const MARKER: &str = ".was-initialized";
const SCHEMA_VERSION: i64 = 1;
const MAX_MODULE: usize = 16 << 20;
const DEFAULT_TTL_SECS: u64 = 86400;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Config {
    pub directory: PathBuf,
    pub job_ttl_secs: Option<u64>,
}

pub(crate) struct Store {
    db: Mutex<Connection>,
    pub job_ttl_ms: i64,
    pub jobs: crate::jobs::Writer,
    // Retain the advisory lock until the last outstanding operation finishes.
    _owner: DirectoryLock,
}

struct DirectoryLock(File);

impl Drop for DirectoryLock {
    fn drop(&mut self) {
        // A concurrent process spawn can briefly inherit the open file
        // description. Release the lock at teardown even in that window.
        if let Err(e) = self.0.unlock() {
            eprintln!("cannot unlock worker state directory: {e}");
        }
    }
}

pub(crate) struct Revision {
    pub id: Uuid,
    pub spec: Spec,
    pub bytes: Vec<u8>,
}

pub(crate) enum Publication {
    Upload,
    Rollback(Uuid),
    // Reserve one retained revision for an immediate operator rollback.
    Replace(Uuid),
}

#[derive(Serialize)]
pub(crate) struct Description {
    revision: Uuid,
    sha256: String,
    created_ms: i64,
    active: bool,
}

pub(crate) fn now_ms() -> Result<i64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis()
        .try_into()?)
}

fn private(path: &Path, directory: bool) -> Result<()> {
    let m = path.symlink_metadata()?;
    // SAFETY: geteuid has no preconditions or pointer arguments.
    ensure!(
        m.uid() == unsafe { libc::geteuid() } && m.mode() & 0o077 == 0,
        "{} must be private and owned by the worker",
        path.display()
    );
    ensure!(
        if directory {
            m.is_dir()
        } else {
            m.is_file() && m.nlink() == 1
        },
        "invalid state path {}",
        path.display()
    );
    Ok(())
}

fn directory(path: &Path) -> Result<File> {
    ensure!(path.is_absolute(), "storage.directory must be absolute");
    private(path, true)?;
    Ok(File::open(path)?)
}

fn create(path: &Path) -> Result<()> {
    OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(path)?;
    Ok(())
}

fn check(db: &Connection) -> Result<()> {
    let version: i64 = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    ensure!(
        version == SCHEMA_VERSION,
        "unsupported or missing worker state schema"
    );
    let status: String = db.query_row("PRAGMA quick_check", [], |r| r.get(0))?;
    ensure!(status == "ok", "SQLite integrity check failed");
    ensure!(
        !db.prepare("PRAGMA foreign_key_check")?.exists([])?,
        "broken worker state references"
    );
    let mut statement = db.prepare("SELECT digest,bytes FROM modules")?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let bytes = row.get_ref(1)?.as_blob()?;
        ensure!(
            bytes.len() <= MAX_MODULE && guest::sha256_hex(bytes) == row.get_ref(0)?.as_str()?,
            "stored module digest mismatch"
        );
    }
    Ok(())
}

fn configure(db: &Connection) -> Result<()> {
    db.busy_timeout(Duration::from_millis(500))?;
    let mode: String = db.query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))?;
    ensure!(mode == "wal", "SQLite WAL unavailable");
    db.execute_batch(
        "PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON; PRAGMA trusted_schema=OFF;",
    )?;
    Ok(())
}

impl Revision {
    pub fn new(mut spec: Spec, bytes: Vec<u8>) -> Result<Self> {
        ensure!(!spec.fenced && spec.validate(), "invalid stored function");
        ensure!(
            (1..=MAX_MODULE).contains(&bytes.len()),
            "stored module must be nonempty and at most 16 MiB"
        );
        // Source paths are never used as instructions during recovery.
        spec.module.clear();
        Ok(Self {
            id: Uuid::new_v4(),
            spec,
            bytes,
        })
    }

    fn insert(&self, tx: &Transaction<'_>) -> Result<()> {
        let digest = guest::sha256_hex(&self.bytes);
        let inserted = tx.execute(
            "INSERT INTO modules(digest,bytes) VALUES(?1,?2) ON CONFLICT(digest) DO NOTHING",
            params![digest, self.bytes],
        )?;
        if inserted == 0 {
            ensure!(
                tx.query_row(
                    "SELECT bytes=?2 FROM modules WHERE digest=?1",
                    params![digest, self.bytes],
                    |row| row.get::<_, bool>(0)
                )?,
                "stored module digest mismatch"
            );
        }
        tx.execute(
            "INSERT INTO revisions(id,name,created_ms,digest,spec) VALUES(?1,?2,?3,?4,?5)",
            params![
                self.id.to_string(),
                self.spec.name,
                now_ms()?,
                digest,
                serde_json::to_string(&self.spec)?
            ],
        )?;
        self.activate(tx)
    }

    fn activate(&self, tx: &Transaction<'_>) -> Result<()> {
        tx.execute(
            "INSERT INTO active(name,id) VALUES(?1,?2)
            ON CONFLICT(name) DO UPDATE SET id=excluded.id",
            params![self.spec.name, self.id.to_string()],
        )?;
        Ok(())
    }

    fn fetch(db: &Connection, name: &str, id: Uuid) -> Result<Option<Self>> {
        let Some((json, digest, bytes)) = db
            .query_row(
                "SELECT r.spec,r.digest,m.bytes FROM revisions r JOIN modules m USING(digest)
             WHERE r.name=?1 AND r.id=?2",
                params![name, id.to_string()],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, Vec<u8>>(2)?,
                    ))
                },
            )
            .optional()?
        else {
            return Ok(None);
        };
        let spec: Spec = serde_json::from_str(&json)?;
        ensure!(
            spec.name == name && spec.validate() && !spec.fenced && spec.module.is_empty(),
            "invalid stored specification for {name}"
        );
        ensure!(
            bytes.len() <= MAX_MODULE && guest::sha256_hex(&bytes) == digest,
            "stored module digest mismatch for {name}"
        );
        Ok(Some(Self { id, spec, bytes }))
    }
}

impl Store {
    // All filesystem access happens during startup or on blocking threads.
    // The synchronous invocation and metrics paths never acquire this mutex.
    pub fn connection(&self) -> Result<MutexGuard<'_, Connection>> {
        self.db
            .lock()
            .map_err(|_| anyhow::anyhow!("worker store lock poisoned"))
    }

    pub fn open(
        config: Config,
        node: &str,
        identity: Option<&str>,
        seeds: &[Spec],
    ) -> Result<(Arc<Self>, bool)> {
        let ttl = config.job_ttl_secs.unwrap_or(DEFAULT_TTL_SECS);
        ensure!(
            (1..=31_536_000).contains(&ttl),
            "job_ttl_secs must be 1..31536000"
        );
        let dir = config.directory;
        let owner = directory(&dir)?;
        owner
            .try_lock()
            .context("state directory already in use or locking unsupported")?;
        let owner = DirectoryLock(owner);
        let path = dir.join(DATABASE);
        let fresh = !path.try_exists()?;
        if fresh {
            ensure!(
                fs::read_dir(&dir)?.next().is_none(),
                "missing database in nonempty state directory"
            );
            create(&path)?;
        }
        private(&path, false)?;
        let mut db = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        let identity = identity.unwrap_or_default();
        let seed = guest::sha256_hex(&serde_json::to_vec(seeds)?);
        if fresh {
            configure(&db)?;
            let tx = db.transaction()?;
            tx.execute_batch(include_str!("schema.sql"))?;
            tx.execute(
                "INSERT INTO metadata VALUES(1,?1,?2,?3,0)",
                params![node, identity, seed],
            )?;
            tx.commit()?;
        } else {
            check(&db)?;
            configure(&db)?;
        }
        let (worker, principal, saved, ready) = db.query_row(
            "SELECT node,identity,seed,ready FROM metadata WHERE singleton=1",
            [],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, bool>(3)?,
                ))
            },
        )?;
        ensure!(
            worker == node && principal == identity,
            "worker name or identity differs from saved state"
        );
        if ready && !seeds.is_empty() {
            ensure!(
                saved == seed,
                "configured seed functions changed; use live deployment or an empty seed list"
            );
        }
        // A missing database must not silently reseed a previously used directory.
        let marker = dir.join(MARKER);
        if !marker.try_exists()? {
            create(&marker)?;
            owner.0.sync_all()?;
        }
        private(&marker, false)?;
        Ok((
            Arc::new(Self {
                db: Mutex::new(db),
                job_ttl_ms: (ttl * 1000) as i64,
                jobs: crate::jobs::Writer::start().context("start job journal writer")?,
                _owner: owner,
            }),
            ready,
        ))
    }

    pub fn initialize(&self, revisions: &[Revision], seeds: &[Spec]) -> Result<()> {
        let mut db = self.connection()?;
        let tx = db.transaction()?;
        let seed = guest::sha256_hex(&serde_json::to_vec(seeds)?);
        ensure!(
            tx.execute("UPDATE metadata SET ready=1,seed=?1 WHERE ready=0", [seed])? == 1,
            "store already initialized"
        );
        for rev in revisions {
            rev.insert(&tx)?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn active(&self) -> Result<Vec<(String, Uuid)>> {
        let db = self.connection()?;
        let mut stmt = db.prepare("SELECT name,id FROM active ORDER BY name")?;
        let mut rows = stmt.query([])?;
        let mut result = Vec::new();
        while let Some(row) = rows.next()? {
            ensure!(
                result.len() < crate::MAX_FUNCTIONS,
                "too many persisted functions"
            );
            let id = Uuid::parse_str(row.get_ref(1)?.as_str()?)?;
            result.push((row.get(0)?, id));
        }
        Ok(result)
    }

    pub fn history(&self, name: &str) -> Result<Vec<Description>> {
        let db = self.connection()?;
        let mut stmt = db.prepare(
            "SELECT r.id,digest,created_ms,a.id IS NOT NULL
            FROM revisions r LEFT JOIN active a USING(name,id) WHERE r.name=?1 ORDER BY seq DESC",
        )?;
        let mut rows = stmt.query([name])?;
        let mut history = Vec::new();
        while let Some(r) = rows.next()? {
            history.push(Description {
                revision: Uuid::parse_str(r.get_ref(0)?.as_str()?)?,
                sha256: r.get(1)?,
                created_ms: r.get(2)?,
                active: r.get(3)?,
            });
        }
        Ok(history)
    }

    pub fn revision(&self, name: &str, id: Uuid) -> Result<Option<Revision>> {
        Revision::fetch(&*self.connection()?, name, id)
    }

    pub fn publish(&self, rev: &Revision, mode: Publication) -> Result<()> {
        let mut db = self.connection()?;
        let tx = db.transaction()?;
        if matches!(mode, Publication::Rollback(_)) {
            rev.activate(&tx)?;
        } else {
            let keep = match mode {
                Publication::Replace(id) => Some(id.to_string()),
                _ => None,
            };
            rev.insert(&tx)?;
            // A rollback can make the oldest retained generation active.
            // For a module swap, keep that generation inside both limits.
            tx.execute(
                "DELETE FROM revisions WHERE seq IN (
                SELECT seq FROM revisions WHERE name=?1 AND id IS NOT ?2
                ORDER BY seq DESC LIMIT -1 OFFSET (16 - (?2 IS NOT NULL))
                ) AND id NOT IN (SELECT id FROM active)",
                params![rev.spec.name, keep],
            )?;
            prune(&tx, keep.as_deref())?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn remove(&self, name: &str) -> Result<()> {
        let mut db = self.connection()?;
        let tx = db.transaction()?;
        ensure!(
            tx.execute("DELETE FROM active WHERE name=?1", [name])? == 1,
            "missing active revision"
        );
        prune(&tx, None)?;
        tx.commit()?;
        Ok(())
    }
}

fn prune(tx: &Transaction<'_>, keep: Option<&str>) -> Result<()> {
    tx.execute(
        "DELETE FROM revisions WHERE seq IN (
        SELECT seq FROM revisions WHERE id NOT IN (SELECT id FROM active) AND id IS NOT ?1
        ORDER BY seq DESC LIMIT -1 OFFSET (512 - (?1 IS NOT NULL)))",
        [keep],
    )?;
    tx.execute(
        "DELETE FROM modules WHERE NOT EXISTS (
        SELECT 1 FROM revisions r WHERE r.digest=modules.digest)",
        [],
    )?;
    Ok(())
}

// A backup is one consistent SQLite snapshot, including the module store.
// Publish only after checking the copy. Never replace a live database or an
// earlier backup, even if another process creates the destination concurrently.
pub fn snapshot(source: &Path, destination: &Path, restore: bool) -> Result<()> {
    let (src, dst) = if restore {
        (source.to_path_buf(), destination.join(DATABASE))
    } else {
        directory(source)?;
        (source.join(DATABASE), destination.to_path_buf())
    };
    ensure!(
        src.is_absolute() && dst.is_absolute(),
        "use absolute paths for state and backups"
    );
    private(&src, false)?;
    let parent = dst.parent().context("missing destination directory")?;
    let dir = directory(parent)?;
    if restore {
        dir.try_lock().context("destination is in use")?;
        ensure!(
            fs::read_dir(parent)?.next().is_none(),
            "restore into an empty directory"
        );
    }
    ensure!(!dst.try_exists()?, "destination already exists");
    let input = Connection::open_with_flags(src, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    // Hold a read transaction for a consistent view even under job churn.
    input.execute_batch("BEGIN")?;
    let ready: bool = input.query_row("SELECT ready FROM metadata WHERE singleton=1", [], |r| {
        r.get(0)
    })?;
    ensure!(ready, "uninitialized worker database");
    let tmp = parent.join(format!(".snapshot-{}", Uuid::new_v4()));
    create(&tmp)?;
    let copy = (|| -> Result<()> {
        input.backup(rusqlite::MAIN_DB, &tmp, None)?;
        let db = Connection::open(&tmp)?;
        let mode: String = db.query_row("PRAGMA journal_mode=DELETE", [], |r| r.get(0))?;
        ensure!(mode == "delete", "backup requires a standalone database");
        check(&db)?;
        drop(db);
        File::open(&tmp)?.sync_all()?;
        fs::hard_link(&tmp, &dst)?;
        Ok(())
    })();
    let unlink = fs::remove_file(&tmp);
    copy?;
    unlink?;
    dir.sync_all()?;
    Ok(())
}
