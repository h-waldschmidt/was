//! Prepare a complete registry before starting any periodic function or
//! accepting traffic. A new store imports the configured functions once.
use super::{Deployments, MAX_FUNCTIONS, MAX_POOL_SLOTS, Revision, Spec, Store, guest};
use crate::{jobs, storage};
use anyhow::{Context, Result, ensure};
use std::{collections::HashSet, fs};
use uuid::Uuid;

pub(crate) struct Prepared {
    pub spec: Spec,
    pub pool: guest::PreparedPool,
    pub revision: Option<Uuid>,
}

struct Bootstrap {
    seeds: Vec<Spec>,
    revisions: Vec<Revision>,
}

pub(crate) struct Startup {
    pub deployments: Deployments,
    pub prepared: Vec<Prepared>,
    bootstrap: Option<Bootstrap>,
}

impl Startup {
    pub fn prepare(
        engine: &wasmtime::Engine,
        node: &str,
        identity: Option<&str>,
        settings: Option<storage::Config>,
        mut configured: Vec<Spec>,
    ) -> Result<Self> {
        let mut startup = Self {
            deployments: Deployments::from_config(&configured),
            prepared: Vec::new(),
            bootstrap: None,
        };
        let mut names = HashSet::new();
        let mut total_slots = 0;
        let mut validate = |spec: &Spec| -> Result<()> {
            ensure!(
                spec.validate() && names.insert(spec.name.clone()),
                "invalid or duplicate function {}",
                spec.name
            );
            ensure!(names.len() <= MAX_FUNCTIONS, "too many functions");
            total_slots += spec.concurrency.unwrap_or(1);
            ensure!(
                total_slots <= MAX_POOL_SLOTS,
                "total function concurrency exceeds pool limit ({MAX_POOL_SLOTS})"
            );
            Ok(())
        };

        if let Some(settings) = settings {
            let seeds: Vec<_> = configured.iter().filter(|s| !s.fenced).cloned().collect();
            let (store, ready) = Store::open(settings, node, identity, &seeds)?;
            if ready {
                configured.retain(|s| s.fenced);
                // Only one module's bytes need to be resident during recovery.
                for (name, id) in store.active()? {
                    let rev = store
                        .revision(&name, id)?
                        .context("missing active revision")?;
                    validate(&rev.spec)?;
                    startup.add(engine, rev.spec, rev.bytes, Some(id))?;
                }
            } else {
                startup.bootstrap = Some(Bootstrap {
                    seeds,
                    revisions: Vec::new(),
                });
            }
            startup.deployments.store = Some(store);
        }
        for spec in configured {
            validate(&spec)?;
            let bytes = fs::read(&spec.module).with_context(|| spec.module.clone())?;
            startup.add(engine, spec, bytes, None)?;
        }
        Ok(startup)
    }

    fn add(
        &mut self,
        engine: &wasmtime::Engine,
        spec: Spec,
        bytes: Vec<u8>,
        mut revision: Option<Uuid>,
    ) -> Result<()> {
        let pool = guest::prepare(engine, &bytes, &spec).with_context(|| spec.name.clone())?;
        if let Some(bootstrap) = &mut self.bootstrap
            && !spec.fenced
        {
            let rev = Revision::new(spec.clone(), bytes)?;
            revision = Some(rev.id);
            bootstrap.revisions.push(rev);
        }
        self.prepared.push(Prepared {
            spec,
            pool,
            revision,
        });
        Ok(())
    }

    // Only commit the initial seed set after all pools launched successfully.
    pub fn finish(self, jobs: &mut jobs::Pools, node: &str) -> Result<Deployments> {
        if let Some(store) = &self.deployments.store {
            if let Some(bootstrap) = self.bootstrap {
                store.initialize(&bootstrap.revisions, &bootstrap.seeds)?;
            }
            jobs.restore(store.clone(), node)?;
        }
        Ok(self.deployments)
    }
}
