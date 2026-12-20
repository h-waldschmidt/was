//! Optional WASI Preview 1 & Preview 2 (Component Model) support behind `--features wasi`.
//!
//! Sandboxing is strictly default-deny:
//! - No preopened directories (no host filesystem access)
//! - No ambient host environment variables (only explicit `env` when `allow_env == true`)
//! - No network sockets
//! - Bounded `ResourceTable` (256 entries) and bounded stdout/stderr capture (`MAX_PAYLOAD` = 64 KiB)
//! - Same Wasmtime fuel, epoch interruption, and 16 MiB linear-memory caps as core `Guest`.
//!
//! Note: Synchronous WASI `poll_oneoff` / `wasi:clocks` calls can block an OS thread outside
//! Wasmtime's Wasm-instruction fuel/epoch checks; use core `Guest` for untrusted multi-tenant
//! workloads until async Tokio-backed WASI execution is enabled.
use crate::guest::{Abi, GuestBackend, MAX_MEMORY_BYTES, MAX_PAYLOAD};
use std::{collections::BTreeMap, sync::Arc};
use wasmtime::{
    Config, Engine, Error, Linker, Module, Store, StoreLimits, StoreLimitsBuilder, TypedFunc,
    component::{Component, Linker as ComponentLinker},
};
use wasmtime_wasi::{
    ResourceTable, WasiCtx, WasiCtxBuilder, WasiCtxView, WasiView,
    p1::{self, WasiP1Ctx},
    p2,
    p2::pipe::MemoryOutputPipe,
};

const DEFAULT_EPOCH_TICKS: u64 = 500; // 5s at 10ms epoch tick
const POST_RETURN_FUEL: u64 = 10_000;
const MAX_WASI_RESOURCES: usize = 256;
const MAX_ENV_KEYS: usize = 64;
const MAX_ENV_VAL_BYTES: usize = 4096;

/// Creates a Wasmtime engine configured for WASI Preview 1 & Preview 2 Component Model guests.
#[allow(dead_code)]
pub fn wasi_engine() -> wasmtime::Result<Engine> {
    let mut config = Config::new();
    config
        .wasm_component_model(true)
        .consume_fuel(true)
        .epoch_interruption(true)
        .cranelift_nan_canonicalization(true)
        .wasm_relaxed_simd(false)
        .wasm_simd(true);
    crate::guest::engine_with_ticker(&config)
}

fn validate_env(env: &BTreeMap<String, String>) -> wasmtime::Result<()> {
    if env.len() > MAX_ENV_KEYS {
        return Err(Error::msg(format!("env exceeds max {MAX_ENV_KEYS} keys")));
    }
    for (k, v) in env {
        if k.is_empty() || k.len() > 256 || v.len() > MAX_ENV_VAL_BYTES {
            return Err(Error::msg("invalid env key or value length"));
        }
    }
    Ok(())
}

struct WasiP1State {
    limits: StoreLimits,
    wasi: WasiP1Ctx,
}

/// Sandboxed WASI Preview 1 (`wasi_snapshot_preview1`) guest implementing `GuestBackend`.
pub struct WasiP1Guest {
    store: Store<WasiP1State>,
    run: TypedFunc<i32, i32>,
    stdout: MemoryOutputPipe,
    fuel: u64,
}

impl WasiP1Guest {
    pub fn load(
        engine: &Engine,
        bytes: &[u8],
        fuel: u64,
        env: Arc<BTreeMap<String, String>>,
        allow_env: bool,
    ) -> wasmtime::Result<Self> {
        validate_env(&env)?;
        let module = Module::new(engine, bytes)?;
        let limits = StoreLimitsBuilder::new()
            .memory_size(MAX_MEMORY_BYTES)
            .memories(1)
            .tables(1)
            .table_elements(4096)
            .build();
        let stdout = MemoryOutputPipe::new(MAX_PAYLOAD);
        let stderr = MemoryOutputPipe::new(MAX_PAYLOAD);
        let mut builder = WasiCtxBuilder::new();
        builder
            .allow_blocking_current_thread(false)
            .stdout(stdout.clone())
            .stderr(stderr);
        if allow_env {
            for (k, v) in env.iter() {
                builder.env(k, v);
            }
        }
        let wasi = builder.build_p1();
        let mut store = Store::new(engine, WasiP1State { limits, wasi });
        store.limiter(|s| &mut s.limits);
        store.set_fuel(fuel)?;
        store.set_epoch_deadline(DEFAULT_EPOCH_TICKS);

        let mut linker: Linker<WasiP1State> = Linker::new(engine);
        p1::add_to_linker_sync(&mut linker, |s| &mut s.wasi)?;
        let instance = linker.instantiate(&mut store, &module)?;
        let run = instance
            .get_typed_func::<i32, i32>(&mut store, "run")
            .map_err(|_| Error::msg("WASI P1 module must export run(i32) -> i32"))?;

        Ok(Self {
            store,
            run,
            stdout,
            fuel,
        })
    }

    /// Returns bytes written to WASI stdout (capped at `MAX_PAYLOAD`).
    #[allow(dead_code)]
    pub fn stdout_bytes(&self) -> Vec<u8> {
        self.stdout.contents().to_vec()
    }
}

impl GuestBackend for WasiP1Guest {
    fn abi(&self) -> Abi {
        Abi::I32
    }

    fn invoke(&mut self, input: i32) -> Result<i32, Box<dyn std::error::Error + Send + Sync>> {
        self.store.set_fuel(self.fuel)?;
        self.store.set_epoch_deadline(DEFAULT_EPOCH_TICKS);
        Ok(self.run.call(&mut self.store, input)?)
    }

    fn invoke_bytes(
        &mut self,
        _input: &[u8],
    ) -> Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>> {
        Err("WasiP1Guest expects integer ABI".into())
    }
}

struct WasiP2State {
    limits: StoreLimits,
    table: ResourceTable,
    wasi: WasiCtx,
}

impl WasiView for WasiP2State {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi,
            table: &mut self.table,
        }
    }
}

type CompRunFunc = wasmtime::component::TypedFunc<(i32,), (i32,)>;

/// Sandboxed WASI Preview 2 Component Model guest implementing `GuestBackend`
/// for components exporting `run: func(x: s32) -> s32`.
/// Re-instantiates cleanly if a previous call traps and poisons the component instance.
pub struct WasiComponentGuest {
    engine: Engine,
    component: Component,
    env: Arc<BTreeMap<String, String>>,
    allow_env: bool,
    fuel: u64,
    store: Store<WasiP2State>,
    run: CompRunFunc,
    poisoned: bool,
}

impl WasiComponentGuest {
    fn instantiate_inner(
        engine: &Engine,
        component: &Component,
        fuel: u64,
        env: &BTreeMap<String, String>,
        allow_env: bool,
    ) -> wasmtime::Result<(Store<WasiP2State>, CompRunFunc)> {
        let limits = StoreLimitsBuilder::new()
            .memory_size(MAX_MEMORY_BYTES)
            .memories(2)
            .tables(2)
            .table_elements(4096)
            .build();
        let stdout = MemoryOutputPipe::new(MAX_PAYLOAD);
        let stderr = MemoryOutputPipe::new(MAX_PAYLOAD);
        let mut builder = WasiCtxBuilder::new();
        builder
            .allow_blocking_current_thread(false)
            .stdout(stdout)
            .stderr(stderr);
        if allow_env {
            for (k, v) in env {
                builder.env(k, v);
            }
        }
        let mut table = ResourceTable::new();
        table.set_max_capacity(MAX_WASI_RESOURCES);
        let state = WasiP2State {
            limits,
            table,
            wasi: builder.build(),
        };
        let mut store = Store::new(engine, state);
        store.limiter(|s| &mut s.limits);
        store.set_fuel(fuel)?;
        store.set_epoch_deadline(DEFAULT_EPOCH_TICKS);

        let mut linker: ComponentLinker<WasiP2State> = ComponentLinker::new(engine);
        p2::add_to_linker_sync(&mut linker)?;
        let instance = linker.instantiate(&mut store, component)?;
        let run = instance
            .get_typed_func::<(i32,), (i32,)>(&mut store, "run")
            .map_err(|_| Error::msg("WASI P2 component must export run(s32) -> s32"))?;
        Ok((store, run))
    }

    pub fn load(
        engine: &Engine,
        bytes: &[u8],
        fuel: u64,
        env: Arc<BTreeMap<String, String>>,
        allow_env: bool,
    ) -> wasmtime::Result<Self> {
        validate_env(&env)?;
        let component = Component::new(engine, bytes)?;
        let (store, run) = Self::instantiate_inner(engine, &component, fuel, &env, allow_env)?;
        Ok(Self {
            engine: engine.clone(),
            component,
            env,
            allow_env,
            fuel,
            store,
            run,
            poisoned: false,
        })
    }
}

impl GuestBackend for WasiComponentGuest {
    fn abi(&self) -> Abi {
        Abi::I32
    }

    fn invoke(&mut self, input: i32) -> Result<i32, Box<dyn std::error::Error + Send + Sync>> {
        if self.poisoned {
            let (store, run) = Self::instantiate_inner(
                &self.engine,
                &self.component,
                self.fuel,
                &self.env,
                self.allow_env,
            )?;
            self.store = store;
            self.run = run;
            self.poisoned = false;
        }
        self.store.set_fuel(self.fuel)?;
        self.store.set_epoch_deadline(DEFAULT_EPOCH_TICKS);
        let res = self.run.call(&mut self.store, (input,));
        match res {
            Ok((out,)) => {
                // Top up bounded fuel so post_return cannot starve on leftover fuel.
                let _ = self.store.set_fuel(POST_RETURN_FUEL);
                self.store.set_epoch_deadline(DEFAULT_EPOCH_TICKS);
                if let Err(err) = self.run.post_return(&mut self.store) {
                    self.poisoned = true;
                    return Err(err.into());
                }
                Ok(out)
            }
            Err(err) => {
                self.poisoned = true;
                Err(err.into())
            }
        }
    }

    fn invoke_bytes(
        &mut self,
        _input: &[u8],
    ) -> Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>> {
        Err("WasiComponentGuest expects integer ABI".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wasi_engine_advances_epoch_deadlines() {
        let engine = wasi_engine().unwrap();
        let wasm = wat::parse_str(
            r#"(module (func (export "run") (param i32) (result i32) local.get 0))"#,
        )
        .unwrap();
        let mut guest = WasiP1Guest::load(&engine, &wasm, 100_000, Arc::default(), false).unwrap();
        guest.store.set_epoch_deadline(1);
        // Bounded calls keep this regression test finite even if the ticker stops.
        for _ in 0..100 {
            std::thread::sleep(std::time::Duration::from_millis(5));
            if let Err(err) = guest.run.call(&mut guest.store, 7) {
                assert_eq!(err.downcast_ref(), Some(&wasmtime::Trap::Interrupt));
                assert_eq!(guest.invoke(7).unwrap(), 7);
                return;
            }
        }
        panic!("WASI epoch deadline never expired");
    }

    #[test]
    fn wasi_p1_guest_runs_sandboxed_with_explicit_env_and_fuel_cap() {
        let wasm = wat::parse_str(
            r#"(module
                (import "wasi_snapshot_preview1" "environ_sizes_get"
                    (func $env_sizes (param i32 i32) (result i32)))
                (memory (export "memory") 1)
                (func (export "run") (param i32) (result i32)
                    local.get 0
                    i32.const -999
                    i32.eq
                    if
                        (loop $spin (br $spin))
                    end
                    (drop (call $env_sizes (i32.const 0) (i32.const 4)))
                    (i32.add (local.get 0) (i32.load (i32.const 0))))
            )"#,
        )
        .unwrap();
        let engine = wasi_engine().unwrap();
        let mut env = BTreeMap::new();
        env.insert("API_KEY".into(), "secret".into());
        let env = Arc::new(env);

        // With allow_env = false, guest sees 0 environment variables (no ambient host leak).
        let mut denied: Box<dyn GuestBackend> =
            Box::new(WasiP1Guest::load(&engine, &wasm, 10_000, env.clone(), false).unwrap());
        assert_eq!(denied.invoke(10).unwrap(), 10);

        // With allow_env = true, guest sees exactly the 1 configured env var.
        let mut allowed: Box<dyn GuestBackend> =
            Box::new(WasiP1Guest::load(&engine, &wasm, 10_000, env, true).unwrap());
        assert_eq!(allowed.invoke(10).unwrap(), 11);

        // Infinite loop traps on fuel exhaustion and subsequent calls recover cleanly.
        assert!(allowed.invoke(-999).is_err());
        assert_eq!(allowed.invoke(20).unwrap(), 21);
    }

    #[test]
    fn wasi_p2_component_guest_runs_and_recovers_after_trap() {
        let comp = wat::parse_str(
            r#"(component
                (core module $m
                    (func (export "run") (param i32) (result i32)
                        local.get 0
                        i32.eqz
                        if
                            unreachable
                        end
                        local.get 0
                        i32.const 1
                        i32.add)
                )
                (core instance $i (instantiate $m))
                (func (export "run") (param "x" s32) (result s32)
                    (canon lift (core func $i "run")))
            )"#,
        )
        .unwrap();
        let engine = wasi_engine().unwrap();
        let mut guest: Box<dyn GuestBackend> = Box::new(
            WasiComponentGuest::load(&engine, &comp, 100_000, Arc::new(BTreeMap::new()), false)
                .unwrap(),
        );
        assert_eq!(guest.abi(), Abi::I32);
        assert_eq!(guest.invoke(41).unwrap(), 42);
        // Trap poisons the component instance; next call must cleanly re-instantiate.
        assert!(guest.invoke(0).is_err());
        assert_eq!(guest.invoke(9).unwrap(), 10);
    }
}
