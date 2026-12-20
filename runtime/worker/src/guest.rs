use std::{collections::BTreeMap, sync::Arc, time::Duration};
use wasmtime::{
    Caller, Config, Engine, Error, InstanceAllocationStrategy, Linker, Memory, Module,
    PoolingAllocationConfig, Store, StoreLimits, StoreLimitsBuilder, TypedFunc,
};

mod observability;

pub const MAX_MEMORY_BYTES: usize = 16 << 20;
pub const MAX_PAYLOAD: usize = 64 << 10;
const EPOCH_TICK_MS: u64 = 10;
const DEFAULT_MAX_WALL_MS: u64 = 5_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Abi {
    I32,
    Bytes,
    Wit,
}

/// Runtime backend boundary keeping Wasmtime first-class while allowing an
/// optional WAMR Rust backend behind `--features wamr` without touching callers.
#[allow(dead_code)]
pub trait GuestBackend: Send {
    fn abi(&self) -> Abi;
    fn invoke(&mut self, input: i32) -> Result<i32, Box<dyn std::error::Error + Send + Sync>>;
    fn invoke_bytes(
        &mut self,
        input: &[u8],
    ) -> Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>>;
}

impl GuestBackend for Guest {
    fn abi(&self) -> Abi {
        Guest::abi(self)
    }
    fn invoke(&mut self, input: i32) -> Result<i32, Box<dyn std::error::Error + Send + Sync>> {
        Guest::invoke(self, input).map_err(Into::into)
    }
    fn invoke_bytes(
        &mut self,
        input: &[u8],
    ) -> Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>> {
        Guest::invoke_bytes(self, input).map_err(Into::into)
    }
}

pub fn engine() -> wasmtime::Result<Engine> {
    let mut pool = PoolingAllocationConfig::default();
    // Stage one full replacement while the previous generation still serves calls.
    let slots = crate::scheduler::MAX_RESIDENT_SLOTS as u32;
    // Rust wasm32-wasip2 builds can include an adapter alongside the guest.
    // Budget both instances per slot, still sharing one memory and table.
    const CORES_PER_COMPONENT: u32 = 2;
    pool.total_core_instances(slots * CORES_PER_COMPONENT)
        .total_component_instances(slots)
        .max_core_instances_per_component(CORES_PER_COMPONENT)
        .max_memories_per_component(1)
        .max_tables_per_component(1)
        .total_memories(slots)
        .max_memories_per_module(1)
        .max_memory_size(MAX_MEMORY_BYTES)
        .total_tables(slots)
        .max_tables_per_module(1)
        .table_elements(4096);
    let mut config = Config::new();
    config
        .wasm_component_model(true)
        .allocation_strategy(InstanceAllocationStrategy::Pooling(pool))
        .consume_fuel(true)
        .epoch_interruption(true)
        .cranelift_nan_canonicalization(true)
        .wasm_relaxed_simd(false)
        .wasm_simd(true);
    engine_with_ticker(&config)
}

// Every engine that sets epoch deadlines needs its own advancing clock.
pub(crate) fn engine_with_ticker(config: &Config) -> wasmtime::Result<Engine> {
    let engine = Engine::new(config)?;
    let weak = engine.weak();
    std::thread::Builder::new()
        .name("wasm-epoch".into())
        .spawn(move || {
            loop {
                std::thread::sleep(Duration::from_millis(EPOCH_TICK_MS));
                let Some(eng) = weak.upgrade() else {
                    break;
                };
                eng.increment_epoch();
            }
        })
        .map_err(|e| Error::msg(format!("failed to start epoch ticker: {e}")))?;
    Ok(engine)
}

const MAX_CWASM_BYTES: u64 = 16 << 20;

pub fn compile(engine: &Engine, bytes: &[u8]) -> wasmtime::Result<Module> {
    if let Some(dir) = std::env::var_os("WAS_AOT_CACHE_DIR").filter(|v| !v.is_empty()) {
        return compile_with_cache_dir(engine, bytes, std::path::Path::new(&dir));
    }
    Module::new(engine, bytes)
}

fn cache_dir_is_trusted(dir: &std::path::Path) -> bool {
    let Ok(meta) = std::fs::symlink_metadata(dir) else {
        return false;
    };
    if !meta.file_type().is_dir() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        // Require current user ownership and no group/world write bits before
        // deserializing native AOT code from disk.
        if meta.uid() != rustix::process::geteuid().as_raw() || (meta.mode() & 0o022 != 0) {
            return false;
        }
    }
    true
}

fn read_trusted_cwasm(path: &std::path::Path) -> Option<Vec<u8>> {
    use std::io::Read;
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        #[cfg(target_os = "macos")]
        const O_NOFOLLOW: i32 = 0x0100;
        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        const O_NOFOLLOW: i32 = 0o400000;
        #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
        const O_NOFOLLOW: i32 = 0o100000;
        #[cfg(any(
            target_os = "macos",
            all(target_os = "linux", target_arch = "x86_64"),
            all(target_os = "linux", target_arch = "aarch64")
        ))]
        opts.custom_flags(O_NOFOLLOW);
    }
    let file = opts.open(path).ok()?;
    let meta = file.metadata().ok()?;
    if !meta.file_type().is_file() || meta.len() > MAX_CWASM_BYTES {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.uid() != rustix::process::geteuid().as_raw() || (meta.mode() & 0o022 != 0) {
            return None;
        }
    }
    let mut buf = Vec::with_capacity(meta.len() as usize);
    file.take(MAX_CWASM_BYTES + 1).read_to_end(&mut buf).ok()?;
    if (buf.len() as u64) > MAX_CWASM_BYTES {
        return None;
    }
    Some(buf)
}

fn engine_compat_hex(engine: &Engine) -> String {
    use std::hash::{Hash, Hasher};
    struct Fnv1a(u64);
    impl Hasher for Fnv1a {
        fn finish(&self) -> u64 {
            self.0
        }
        fn write(&mut self, bytes: &[u8]) {
            for &b in bytes {
                self.0 ^= u64::from(b);
                self.0 = self.0.wrapping_mul(0x100000001b3);
            }
        }
    }
    let mut h = Fnv1a(0xcbf29ce484222325);
    engine.precompile_compatibility_hash().hash(&mut h);
    format!("{:016x}", h.finish())
}

pub(crate) fn compile_with_cache_dir(
    engine: &Engine,
    bytes: &[u8],
    dir: &std::path::Path,
) -> wasmtime::Result<Module> {
    if !cache_dir_is_trusted(dir) {
        return Module::new(engine, bytes);
    }
    let key = format!(
        "{}-{}-{}-{}.cwasm",
        std::env::consts::ARCH,
        std::env::consts::OS,
        engine_compat_hex(engine),
        sha256_hex(bytes)
    );
    let path = dir.join(&key);
    if let Some(buf) = read_trusted_cwasm(&path) {
        // SAFETY: `dir` and the opened file descriptor are verified owned by the current
        // user and non-group/world-writable, opened with O_NOFOLLOW and read into an owned
        // buffer (no mmap TOCTOU). Wasmtime validates its compilation header before loading.
        if let Ok(module) = unsafe { Module::deserialize(engine, &buf) } {
            return Ok(module);
        }
    }
    let module = Module::new(engine, bytes)?;
    if let Ok(serialized) = module.serialize()
        && (serialized.len() as u64) <= MAX_CWASM_BYTES
    {
        static TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let seq = TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let tmp = dir.join(format!(".{key}.{}.{seq}.tmp", std::process::id()));
        if write_private_file(&tmp, &serialized).is_err() || std::fs::rename(&tmp, &path).is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
    }
    Ok(module)
}

fn write_private_file(path: &std::path::Path, data: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts.open(path)?;
    f.write_all(data)?;
    f.sync_all()
}

pub(crate) fn sha256_hex(data: &[u8]) -> String {
    use aws_lc_rs::digest::{SHA256, digest};
    use std::fmt::Write;
    let mut out = String::with_capacity(64);
    for byte in digest(&SHA256, data).as_ref() {
        write!(out, "{byte:02x}").expect("writing to a String cannot fail");
    }
    out
}

pub enum Executor {
    Core(Box<Guest>),
    Wit {
        plan: Arc<crate::component::Plan>,
        fuel: u64,
    },
}

const EPOCH_TICKS: u64 = DEFAULT_MAX_WALL_MS / EPOCH_TICK_MS;

impl Executor {
    pub fn replenish(&mut self) -> wasmtime::Result<()> {
        if let Self::Core(g) = self
            && !matches!(g.slot, CoreSlot::Ready(_))
        {
            // Free the old pool slot before acquiring its replacement.
            if let CoreSlot::Spent(old) = std::mem::replace(&mut g.slot, CoreSlot::Empty) {
                drop(old);
            }
            g.slot = CoreSlot::Ready(g.plan.instantiate()?);
        }
        Ok(())
    }

    pub fn abi(&self) -> Abi {
        match self {
            Self::Core(g) => g.abi(),
            Self::Wit { .. } => Abi::Wit,
        }
    }
    pub fn attach_logger(
        &mut self,
        logger: &Arc<crate::logger::AsyncLogger>,
        node: &str,
        function: &str,
    ) {
        if let Self::Core(g) = self {
            g.attach_logger(logger, node, function);
        }
    }

    pub fn execute(
        &mut self,
        id: u64,
        trace: Option<[u8; 32]>,
        input: crate::scheduler::Payload,
    ) -> wasmtime::Result<(Option<i32>, Option<Vec<u8>>)> {
        use crate::scheduler::Payload;
        match self {
            Self::Core(g) => {
                g.begin_call(id, trace);
                match input {
                    Payload::I32(x) => Ok((Some(g.invoke(x)?), None)),
                    Payload::Bytes(bytes, _) => Ok((None, Some(g.invoke_bytes(&bytes)?))),
                }
            }
            Self::Wit { plan, fuel } => {
                let Payload::Bytes(bytes, encoding) = input else {
                    return Err(Error::msg("expected typed payload"));
                };
                Ok((
                    None,
                    Some(plan.invoke(&bytes, encoding, *fuel, EPOCH_TICKS)?),
                ))
            }
        }
    }
}

// Keep the identity, schema and executable pool together from compilation
// through publication. Startup, replacement and rollback use this same path.
pub struct PreparedPool {
    pub executors: Vec<Executor>,
    pub schema: Option<serde_json::Value>,
    pub build: crate::artifact::Build,
}

pub fn prepare(
    engine: &Engine,
    bytes: &[u8],
    spec: &crate::scheduler::Spec,
) -> wasmtime::Result<PreparedPool> {
    let count = spec.concurrency.unwrap_or(1);
    let fuel = spec.fuel.unwrap_or(1_000_000);
    let mut guests = Vec::with_capacity(count);
    let schema = if wasmparser::Parser::is_component(bytes) {
        if spec.stateful
            || !spec.capabilities.is_empty()
            || !spec.env.is_empty()
            || spec.period_us.is_some()
        {
            return Err(Error::msg(
                "components require a stateless on-demand function without capabilities",
            ));
        }
        let plan = Arc::new(crate::component::Plan::compile(engine, bytes)?);
        plan.instantiate(fuel, EPOCH_TICKS)?;
        for _ in 0..count {
            guests.push(Executor::Wit {
                plan: plan.clone(),
                fuel,
            });
        }
        Some(plan.schema.clone())
    } else {
        let module = compile(engine, bytes)?;
        let env = Arc::new(spec.env.clone());
        let allow_env = spec.capabilities.iter().any(|c| c == "env");
        let plan = Arc::new(CorePlan::new(engine, &module, fuel, env, allow_env)?);
        for _ in 0..count {
            let g = Guest::new(plan.clone(), spec.stateful)?;
            guests.push(Executor::Core(Box::new(g)));
        }
        schema(bytes)?
    };
    let abi = guests
        .first()
        .ok_or_else(|| Error::msg("empty pool"))?
        .abi();
    Ok(PreparedPool {
        build: crate::artifact::Build::new(bytes, abi, schema.as_ref(), spec),
        executors: guests,
        schema,
    })
}

enum Entry {
    I32(TypedFunc<i32, i32>),
    Bytes {
        memory: Memory,
        alloc: TypedFunc<i32, i32>,
        dealloc: Option<TypedFunc<(i32, i32), ()>>,
        run_bytes: TypedFunc<(i32, i32), i64>,
    },
}

// Inspect the optional interface once per deployment, never per call.
pub fn schema(bytes: &[u8]) -> wasmtime::Result<Option<serde_json::Value>> {
    let mut found = None;
    for payload in wasmparser::Parser::new(0).parse_all(bytes) {
        if let wasmparser::Payload::CustomSection(section) = payload?
            && section.name() == "was.schema"
        {
            if found.is_some() || section.data().len() > 8192 {
                return Err(Error::msg("duplicate or oversized was.schema"));
            }
            let value: serde_json::Value = serde_json::from_slice(section.data())?;
            if !value["input"].is_object() || !value["output"].is_object() {
                return Err(Error::msg("was.schema requires input and output schemas"));
            }
            found = Some(value);
        }
    }
    Ok(found)
}

#[derive(Clone)]
struct LogTarget {
    node: Arc<str>,
    function: Arc<str>,
    min_level: usize,
    logger: std::sync::Weak<crate::logger::AsyncLogger>,
}

struct HostState {
    id: u64,
    trace_id: Option<[u8; 32]>,
    log_target: Option<LogTarget>,
    remaining_logs: u8,
    limits: StoreLimits,
    env: Arc<BTreeMap<String, String>>,
}

struct CorePlan {
    pre: wasmtime::InstancePre<HostState>,
    env: Arc<BTreeMap<String, String>>,
    fuel: u64,
}

enum CoreSlot {
    Ready(CoreInstance),
    Spent(CoreInstance),
    Empty,
}

pub struct Guest {
    plan: Arc<CorePlan>,
    slot: CoreSlot,
    abi: Abi,
    stateful: bool,
    log_target: Option<LogTarget>,
    id: u64,
    trace_id: Option<[u8; 32]>,
    epoch_ticks: u64,
}

struct CoreInstance {
    store: Store<HostState>,
    entry: Entry,
    fuel: u64,
    epoch_ticks: u64,
}

impl Guest {
    pub fn attach_logger(
        &mut self,
        logger: &Arc<crate::logger::AsyncLogger>,
        node: &str,
        function: &str,
    ) {
        if logger.is_enabled() || logger.export.is_some() {
            self.log_target = Some(LogTarget {
                node: node.into(),
                function: function.into(),
                min_level: logger.min_guest_level(),
                logger: Arc::downgrade(logger),
            });
        }
    }

    pub fn begin_call(&mut self, id: u64, trace_id: Option<[u8; 32]>) {
        self.id = id;
        self.trace_id = trace_id;
    }

    #[cfg(test)]
    pub fn load(engine: &Engine, bytes: &[u8], fuel: u64) -> wasmtime::Result<Self> {
        let module = compile(engine, bytes)?;
        Self::instantiate(engine, &module, fuel)
    }

    #[cfg(test)]
    pub fn instantiate(engine: &Engine, module: &Module, fuel: u64) -> wasmtime::Result<Self> {
        Self::instantiate_with_env(engine, module, fuel, Arc::new(BTreeMap::new()), false)
    }

    #[cfg(test)]
    pub fn instantiate_with_env(
        engine: &Engine,
        module: &Module,
        fuel: u64,
        env: Arc<BTreeMap<String, String>>,
        allow_env: bool,
    ) -> wasmtime::Result<Self> {
        Self::new(
            Arc::new(CorePlan::new(engine, module, fuel, env, allow_env)?),
            false,
        )
    }

    fn new(plan: Arc<CorePlan>, stateful: bool) -> wasmtime::Result<Self> {
        let first = plan.instantiate()?;
        Ok(Self {
            abi: first.abi(),
            slot: CoreSlot::Ready(first),
            plan,
            stateful,
            log_target: None,
            id: 0,
            trace_id: None,
            epoch_ticks: EPOCH_TICKS,
        })
    }

    // Consume the entire store. Memory, tables, globals and dropped segments
    // all belong to it. Only a successful stateful call may return it.
    fn call<T>(
        &mut self,
        run: impl FnOnce(&mut CoreInstance) -> wasmtime::Result<T>,
    ) -> wasmtime::Result<T> {
        let mut instance = match std::mem::replace(&mut self.slot, CoreSlot::Empty) {
            CoreSlot::Ready(instance) => instance,
            other => {
                drop(other);
                self.plan.instantiate()?
            }
        };
        instance.epoch_ticks = self.epoch_ticks;
        let state = instance.store.data_mut();
        state.id = self.id;
        state.trace_id = self.trace_id;
        state.remaining_logs = 4;
        state.log_target.clone_from(&self.log_target);
        let output = run(&mut instance)?;
        self.slot = if self.stateful {
            CoreSlot::Ready(instance)
        } else {
            CoreSlot::Spent(instance)
        };
        Ok(output)
    }

    pub fn invoke(&mut self, input: i32) -> wasmtime::Result<i32> {
        self.call(|g| g.invoke(input))
    }

    pub fn invoke_bytes(&mut self, input: &[u8]) -> wasmtime::Result<Vec<u8>> {
        self.call(|g| g.invoke_bytes(input))
    }

    pub fn abi(&self) -> Abi {
        self.abi
    }

    #[cfg(test)]
    pub fn set_max_wall(&mut self, max_wall: Duration) {
        self.epoch_ticks = ((max_wall.as_millis() as u64) / EPOCH_TICK_MS).max(1);
    }

    pub fn abi_name(abi: Abi) -> &'static str {
        match abi {
            Abi::I32 => "i32",
            Abi::Bytes => "bytes",
            Abi::Wit => "wit",
        }
    }
}

impl CorePlan {
    fn new(
        engine: &Engine,
        module: &Module,
        fuel: u64,
        env: Arc<BTreeMap<String, String>>,
        allow_env: bool,
    ) -> wasmtime::Result<Self> {
        let mut linker = Linker::new(engine);
        observability::register(&mut linker)?;
        if allow_env {
            linker.func_wrap(
                "was",
                "env_get",
                |mut caller: Caller<'_, HostState>,
                 key_ptr: i32,
                 key_len: i32,
                 val_ptr: i32,
                 val_cap: i32|
                 -> i32 {
                    if key_ptr < 0 || !(0..=256).contains(&key_len) || val_ptr < 0 || val_cap < 0 {
                        return -2;
                    }
                    let Some(wasmtime::Extern::Memory(mem)) = caller.get_export("memory") else {
                        return -2;
                    };
                    let (kp, kl, vp, vc) = (
                        key_ptr as usize,
                        key_len as usize,
                        val_ptr as usize,
                        val_cap as usize,
                    );
                    let (data, state) = mem.data_and_store_mut(&mut caller);
                    let Some(key_end) = kp.checked_add(kl) else {
                        return -2;
                    };
                    if key_end > data.len() {
                        return -2;
                    }
                    let Ok(key) = std::str::from_utf8(&data[kp..key_end]) else {
                        return -1;
                    };
                    let val = match state.env.get(key) {
                        Some(v) => v.as_bytes(),
                        None => return -1,
                    };
                    if val.len() > vc {
                        return -2;
                    }
                    let Some(val_end) = vp.checked_add(val.len()) else {
                        return -2;
                    };
                    if val_end > data.len() {
                        return -2;
                    }
                    data[vp..val_end].copy_from_slice(val);
                    val.len() as i32
                },
            )?;
        }
        let pre = linker.instantiate_pre(module)?;
        Ok(Self { pre, env, fuel })
    }

    fn instantiate(&self) -> wasmtime::Result<CoreInstance> {
        let engine = self.pre.module().engine();
        let fuel = self.fuel;
        let env = self.env.clone();
        let limits = StoreLimitsBuilder::new()
            .memory_size(MAX_MEMORY_BYTES)
            .memories(1)
            .tables(1)
            .table_elements(4096)
            .build();
        let mut store = Store::new(
            engine,
            HostState {
                limits,
                env,
                id: 0,
                trace_id: None,
                log_target: None,
                remaining_logs: 0,
            },
        );
        store.limiter(|state| &mut state.limits);
        store.set_fuel(fuel)?;
        let epoch_ticks = EPOCH_TICKS;
        store.set_epoch_deadline(epoch_ticks);
        let instance = self.pre.instantiate(&mut store)?;
        let entry = if instance.get_export(&mut store, "run_bytes").is_some() {
            let run_bytes = instance.get_typed_func::<(i32, i32), i64>(&mut store, "run_bytes")?;
            let memory = instance
                .get_memory(&mut store, "memory")
                .ok_or_else(|| Error::msg("byte-payload module must export memory"))?;
            let alloc = instance.get_typed_func::<i32, i32>(&mut store, "alloc")?;
            let dealloc = if instance.get_export(&mut store, "dealloc").is_some() {
                Some(instance.get_typed_func::<(i32, i32), ()>(&mut store, "dealloc")?)
            } else {
                None
            };
            Entry::Bytes {
                memory,
                alloc,
                dealloc,
                run_bytes,
            }
        } else {
            Entry::I32(instance.get_typed_func(&mut store, "run")?)
        };
        Ok(CoreInstance {
            store,
            entry,
            fuel,
            epoch_ticks,
        })
    }
}

impl CoreInstance {
    pub fn abi(&self) -> Abi {
        match self.entry {
            Entry::I32(_) => Abi::I32,
            Entry::Bytes { .. } => Abi::Bytes,
        }
    }

    pub fn invoke(&mut self, input: i32) -> wasmtime::Result<i32> {
        let Entry::I32(run) = &self.entry else {
            return Err(Error::msg("function expects byte payload, not i32"));
        };
        self.store.set_fuel(self.fuel)?;
        self.store.set_epoch_deadline(self.epoch_ticks);
        run.call(&mut self.store, input)
    }

    pub fn invoke_bytes(&mut self, input: &[u8]) -> wasmtime::Result<Vec<u8>> {
        let Entry::Bytes {
            memory,
            alloc,
            dealloc,
            run_bytes,
        } = &self.entry
        else {
            return Err(Error::msg("function expects i32 input, not byte payload"));
        };
        if input.len() > MAX_PAYLOAD {
            return Err(Error::msg(format!(
                "input payload exceeds {MAX_PAYLOAD} bytes"
            )));
        }
        self.store.set_fuel(self.fuel)?;
        self.store.set_epoch_deadline(self.epoch_ticks);
        let in_len = input.len();
        let in_ptr = if in_len == 0 {
            0usize
        } else {
            let raw = alloc.call(&mut self.store, in_len as i32)?;
            if raw <= 0 {
                return Err(Error::msg("guest alloc failed"));
            }
            let ptr = raw as usize;
            let end = ptr
                .checked_add(in_len)
                .ok_or_else(|| Error::msg("guest alloc overflow"))?;
            let mem = memory.data_mut(&mut self.store);
            if end > mem.len() {
                return Err(Error::msg("guest alloc out of bounds"));
            }
            mem[ptr..end].copy_from_slice(input);
            ptr
        };
        let call_res: wasmtime::Result<Vec<u8>> = (|| {
            let packed = run_bytes.call(&mut self.store, (in_ptr as i32, in_len as i32))? as u64;
            let out_ptr = (packed >> 32) as usize;
            let out_len = (packed & 0xFFFF_FFFF) as usize;
            if out_len > MAX_PAYLOAD {
                return Err(Error::msg(format!(
                    "output payload exceeds {MAX_PAYLOAD} bytes"
                )));
            }
            if out_len == 0 {
                return Ok(Vec::new());
            }
            let end = out_ptr
                .checked_add(out_len)
                .ok_or_else(|| Error::msg("guest output overflow"))?;
            let mem = memory.data(&self.store);
            if end > mem.len() {
                return Err(Error::msg("guest output out of bounds"));
            }
            Ok(mem[out_ptr..end].to_vec())
        })();
        // Always release the host-allocated input buffer (never dealloc guest-owned output slices).
        // Provide a small dedicated fuel allowance so a near-limit run_bytes does not starve dealloc.
        if let Some(dealloc) = dealloc
            && in_len > 0
        {
            self.store.set_fuel(10_000)?;
            self.store.set_epoch_deadline(2);
            dealloc.call(&mut self.store, (in_ptr as i32, in_len as i32))?;
        }
        call_res
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn load(source: &str) -> wasmtime::Result<Guest> {
        Guest::load(&engine()?, &wat::parse_str(source)?, 1000)
    }

    #[test]
    fn guest_imports_bound_memory_and_reset_log_budget() {
        let mut guest = load(
            r#"(module
            (import "was" "log" (func $log (param i32 i32) (result i32)))
            (import "was" "invocation_id" (func $id (result i64)))
            (memory (export "memory") 1)
            (data (i32.const 0) "x")
            (func (export "run") (param i32) (result i32)
              (if (i32.eq (local.get 0) (i32.const 1)) (then
                (drop (call $log (i32.const 0) (i32.const 1)))
                (drop (call $log (i32.const 0) (i32.const 1)))
                (drop (call $log (i32.const 0) (i32.const 1)))
                (drop (call $log (i32.const 0) (i32.const 1)))))
              local.get 0 i32.const 1 call $log
              call $id i32.wrap_i64 i32.add))"#,
        )
        .unwrap();
        let logger =
            Arc::new(crate::logger::AsyncLogger::with_writer(std::io::sink(), 16).unwrap());
        guest.attach_logger(&logger, "a", "log");
        guest.begin_call(10, None);
        assert_eq!(guest.invoke(65536).unwrap(), 9);
        assert_eq!(guest.invoke(0).unwrap(), 11);
        assert_eq!(guest.invoke(1).unwrap(), 10);
        guest.begin_call(20, None);
        assert_eq!(guest.invoke(0).unwrap(), 21);
    }

    #[test]
    fn trace_import_bounds_writes_and_refreshes_reused_instances() {
        let mut guest = load(
            r#"(module
            (import "was" "trace_id" (func $trace (param i32 i32) (result i32)))
            (memory (export "memory") 1)
            (func (export "run") (param $ptr i32) (result i32)
              (if (i32.eq (local.get $ptr) (i32.const 1))
                (then (return (call $trace (i32.const 0) (i32.const 31)))))
              (if (i32.eq (local.get $ptr) (i32.const 2))
                (then (return (i32.load8_u (i32.const 65535)))))
              (call $trace (local.get $ptr) (i32.const 32))))"#,
        )
        .unwrap();
        guest.stateful = true;
        guest.begin_call(1, Some([b'a'; 32]));
        assert_eq!(guest.invoke(-1).unwrap(), -1);
        assert_eq!(guest.invoke(1).unwrap(), -1);
        assert_eq!(guest.invoke(65505).unwrap(), -1);
        assert_eq!(guest.invoke(2).unwrap(), 0);
        assert_eq!(guest.invoke(65504).unwrap(), 32);
        assert_eq!(guest.invoke(2).unwrap(), i32::from(b'a'));
        guest.begin_call(2, None);
        assert_eq!(guest.invoke(65504).unwrap(), 0);
        guest.begin_call(3, Some([b'b'; 32]));
        assert_eq!(guest.invoke(65504).unwrap(), 32);
        assert_eq!(guest.invoke(2).unwrap(), i32::from(b'b'));
    }

    #[test]
    fn log_levels_share_the_legacy_log_budget() {
        let mut guest = load(
            r#"(module
            (import "was" "log_level" (func $level (param i32 i32 i32) (result i32)))
            (import "was" "log" (func $log (param i32 i32) (result i32)))
            (memory (export "memory") 1)
            (data (i32.const 0) "x")
            (func (export "run") (param $levelnum i32) (result i32)
              (drop (call $log (i32.const 0) (i32.const 1)))
              (drop (call $log (i32.const 0) (i32.const 1)))
              (drop (call $log (i32.const 0) (i32.const 1)))
              (drop (call $log (i32.const 0) (i32.const 1)))
              (call $level (local.get $levelnum) (i32.const 0) (i32.const 1))))"#,
        )
        .unwrap();
        let logger =
            Arc::new(crate::logger::AsyncLogger::with_writer(std::io::sink(), 32).unwrap());
        guest.attach_logger(&logger, "a", "log");
        assert_eq!(guest.invoke(4).unwrap(), 0);
        guest.log_target.as_mut().unwrap().min_level = 3;
        assert_eq!(guest.invoke(1).unwrap(), 0);
        assert_eq!(guest.invoke(3).unwrap(), 1);
        assert_eq!(guest.invoke(4).unwrap(), 1);
        assert_eq!(guest.invoke(5).unwrap(), -1);
        assert_eq!(guest.invoke(-1).unwrap(), -1);
        assert_eq!(logger.dropped(), 0);
    }

    #[test]
    fn invalid_guest_metadata_fails_at_deploy_time() {
        let invalid = wat::parse_str(r#"(module (@custom "was.schema" "{}"))"#).unwrap();
        assert!(schema(&invalid).is_err());
        assert!(
            schema(&wat::parse_str("(module)").unwrap())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn failing_cleanup_is_a_trap() {
        let mut guest = load(
            r#"(module (memory (export "memory") 1)
            (func (export "alloc") (param i32) (result i32) i32.const 16)
            (func (export "run_bytes") (param i32 i32) (result i64) i64.const 0)
            (func (export "dealloc") (param i32 i32) unreachable))"#,
        )
        .unwrap();
        assert!(guest.invoke_bytes(b"x").is_err());
    }

    #[test]
    fn fuel_resets_after_trap() {
        let mut guest = load(
            r#"(module (func (export "run") (param i32) (result i32)
            local.get 0 if loop br 0 end end i32.const 42))"#,
        )
        .unwrap();
        let err = guest.invoke(1).unwrap_err();
        assert_eq!(err.downcast_ref(), Some(&wasmtime::Trap::OutOfFuel));
        assert_eq!(guest.invoke(0).unwrap(), 42);
    }

    #[test]
    fn writes_before_a_trap_are_discarded() {
        let mut guest = load(
            r#"(module (global $n (mut i32) (i32.const 0))
            (func (export "run") (param i32) (result i32)
            local.get 0 if i32.const 7 global.set $n unreachable end global.get $n))"#,
        )
        .unwrap();
        assert_eq!(guest.invoke(0).unwrap(), 0);
        assert!(guest.invoke(1).is_err());
        assert_eq!(guest.invoke(0).unwrap(), 0);
    }

    #[test]
    fn core_resets_globals_memory_tables_and_growth() {
        let eng = engine().unwrap();
        let bytes = wat::parse_str(
            r#"(module
            (memory 1 2)
            (data (i32.const 0) "\05")
            (global $n (mut i32) (i32.const 3))
            (table 1 2 funcref)
            (func (export "run") (param $mode i32) (result i32)
                (local $old i32)
                (local.set $old
                    (i32.add (i32.add (global.get $n) (i32.load (i32.const 0)))
                             (i32.add (memory.size) (table.size))))
                (global.set $n (i32.const 7))
                (i32.store (i32.const 0) (i32.const 9))
                (drop (memory.grow (i32.const 1)))
                (drop (table.grow (ref.null func) (i32.const 1)))
                (if (i32.eq (local.get $mode) (i32.const 1)) (then unreachable))
                (if (i32.eq (local.get $mode) (i32.const 2)) (then (loop br 0)))
                (local.get $old)))"#,
        )
        .unwrap();
        for stateful in [false, true] {
            let spec = serde_json::from_value(serde_json::json!({
                "name":"probe","module":"x","class":"best_effort","stateful":stateful,"fuel":1000
            }))
            .unwrap();
            let mut guests = prepare(&eng, &bytes, &spec).unwrap().executors;
            let mut guest = guests.pop().unwrap();
            let mut run = |mode| {
                let result = guest.execute(1, None, crate::scheduler::Payload::I32(mode));
                guest.replenish().unwrap();
                result.map(|(n, _)| n.unwrap())
            };
            for _ in 0..160 {
                assert_eq!(run(0).unwrap(), 10);
                assert_eq!(run(0).unwrap(), if stateful { 20 } else { 10 });
                assert_eq!(
                    run(1).unwrap_err().downcast_ref(),
                    Some(&wasmtime::Trap::UnreachableCodeReached)
                );
                assert_eq!(run(0).unwrap(), 10);
                assert_eq!(
                    run(2).unwrap_err().downcast_ref(),
                    Some(&wasmtime::Trap::OutOfFuel)
                );
            }
        }
    }

    #[test]
    fn byte_calls_discard_state_on_guest_or_cleanup_failure() {
        let mut guest = load(
            r#"(module
            (memory (export "memory") 1)
            (func (export "alloc") (param i32) (result i32) i32.const 16)
            (func (export "run_bytes") (param i32 i32) (result i64)
                (i32.store8 (i32.const 1) (i32.load8_u (i32.const 0)))
                (i32.store8 (i32.const 0) (i32.load8_u (i32.const 16)))
                (if (i32.eq (i32.load8_u (i32.const 0)) (i32.const 2)) (then unreachable))
                i64.const 4294967297)
            (func (export "dealloc") (param i32 i32)
                (if (i32.eq (i32.load8_u (i32.const 0)) (i32.const 3)) (then unreachable))))"#,
        )
        .unwrap();
        for stateful in [false, true] {
            guest.stateful = stateful;
            for bad in [2, 3] {
                assert_eq!(guest.invoke_bytes(&[1]).unwrap(), [0]);
                assert_eq!(guest.invoke_bytes(&[1]).unwrap(), [u8::from(stateful)]);
                assert!(guest.invoke_bytes(&[bad]).is_err());
            }
        }
    }

    #[test]
    fn rejects_bad_contracts() {
        for source in [
            r#"(module (func (export "run")))"#,
            r#"(module (import "env" "run" (func (param i32) (result i32))) (export "run" (func 0)))"#,
            r#"(module (memory 257) (func (export "run") (param i32) (result i32) local.get 0))"#,
        ] {
            assert!(load(source).is_err());
        }
    }

    #[test]
    fn pooling_allocator_handles_repeated_instantiation() {
        let eng = engine().unwrap();
        let wasm = wat::parse_str(
            r#"(module (memory 1) (func (export "run") (param i32) (result i32)
            local.get 0 i32.const 1 i32.add))"#,
        )
        .unwrap();
        for i in 0..48 {
            let mut g = Guest::load(&eng, &wasm, 1000).unwrap();
            assert_eq!(g.invoke(i).unwrap(), i + 1);
        }
    }

    #[test]
    fn bytes_abi_transforms_payload() {
        // Uppercases ASCII a-z in-place in linear memory.
        let mut guest = load(
            r#"(module
                (memory (export "memory") 1)
                (func (export "alloc") (param $len i32) (result i32)
                    i32.const 1024)
                (func (export "dealloc") (param i32) (param i32))
                (func (export "run_bytes") (param $ptr i32) (param $len i32) (result i64)
                    (local $i i32)
                    (local $b i32)
                    (block $done
                        (loop $loop
                            (br_if $done (i32.ge_u (local.get $i) (local.get $len)))
                            (local.set $b (i32.load8_u (i32.add (local.get $ptr) (local.get $i))))
                            (if (i32.and (i32.ge_u (local.get $b) (i32.const 97))
                                         (i32.le_u (local.get $b) (i32.const 122)))
                                (then
                                    (i32.store8 (i32.add (local.get $ptr) (local.get $i))
                                                (i32.sub (local.get $b) (i32.const 32)))))
                            (local.set $i (i32.add (local.get $i) (i32.const 1)))
                            (br $loop)))
                    (i64.or
                        (i64.shl (i64.extend_i32_u (local.get $ptr)) (i64.const 32))
                        (i64.extend_i32_u (local.get $len)))))"#,
        )
        .unwrap();
        assert_eq!(guest.abi(), Abi::Bytes);
        assert_eq!(
            guest.invoke_bytes(b"hello world!").unwrap(),
            b"HELLO WORLD!"
        );
        assert_eq!(guest.invoke_bytes(b"").unwrap(), b"");
    }

    #[test]
    fn bytes_abi_rejects_out_of_bounds_output() {
        let mut guest = load(
            r#"(module
                (memory (export "memory") 1)
                (func (export "alloc") (param i32) (result i32) i32.const 1024)
                (func (export "run_bytes") (param i32) (param i32) (result i64)
                    (i64.or (i64.shl (i64.const 65500) (i64.const 32)) (i64.const 100))))"#,
        )
        .unwrap();
        assert!(guest.invoke_bytes(b"hi").is_err());
    }

    #[test]
    fn bytes_abi_fuel_resets_after_trap() {
        let mut guest = load(
            r#"(module
                (memory (export "memory") 1)
                (func (export "alloc") (param i32) (result i32) i32.const 1024)
                (func (export "run_bytes") (param $ptr i32) (param $len i32) (result i64)
                    (if (i32.and (i32.gt_u (local.get $len) (i32.const 0))
                                 (i32.eq (i32.load8_u (local.get $ptr)) (i32.const 120)))
                        (then (loop $spin (br $spin))))
                    (i64.or (i64.shl (i64.extend_i32_u (local.get $ptr)) (i64.const 32))
                            (i64.extend_i32_u (local.get $len)))))"#,
        )
        .unwrap();
        assert!(guest.invoke_bytes(b"x").is_err());
        assert_eq!(guest.invoke_bytes(b"ok").unwrap(), b"ok");
    }

    #[test]
    fn epoch_interruption_stops_high_fuel_spin() {
        let eng = engine().unwrap();
        let wasm = wat::parse_str(
            r#"(module (func (export "run") (param i32) (result i32)
            local.get 0 if loop br 0 end end i32.const 9))"#,
        )
        .unwrap();
        // A fast host can burn 100 million units before the third 10 ms
        // tick. Keep a finite backstop, well beyond the interrupt budget.
        let mut guest = Guest::load(&eng, &wasm, 4_000_000_000).unwrap();
        guest.set_max_wall(Duration::from_millis(30));
        let start = std::time::Instant::now();
        let err = guest.invoke(1).unwrap_err();
        assert_eq!(err.downcast_ref(), Some(&wasmtime::Trap::Interrupt));
        assert!(start.elapsed() < Duration::from_millis(500));
        // The next call must be able to run after an epoch interrupt.
        assert_eq!(guest.invoke(0).unwrap(), 9);
    }

    #[test]
    fn env_capability_injects_config_and_denies_without_allowlist() {
        let eng = engine().unwrap();
        let wasm = wat::parse_str(
            r#"(module
                (import "was" "env_get" (func $env_get (param i32 i32 i32 i32) (result i32)))
                (memory (export "memory") 1)
                (data (i32.const 0) "API_KEY")
                (data (i32.const 16) "MISSING")
                (func (export "run") (param $mode i32) (result i32)
                    (if (result i32) (i32.eq (local.get $mode) (i32.const 0))
                        (then (call $env_get (i32.const 0) (i32.const 7) (i32.const 64) (i32.const 32)))
                        (else (if (result i32) (i32.eq (local.get $mode) (i32.const 1))
                            (then (call $env_get (i32.const 16) (i32.const 7) (i32.const 64) (i32.const 32)))
                            (else (call $env_get (i32.const 0) (i32.const 7) (i32.const 64) (i32.const 2))))))))"#,
        )
        .unwrap();
        let module = compile(&eng, &wasm).unwrap();
        let env = Arc::new(BTreeMap::from([("API_KEY".into(), "secret123".into())]));

        // Default-deny: without "env" capability, instantiation fails.
        assert!(Guest::instantiate_with_env(&eng, &module, 10_000, env.clone(), false).is_err());

        // With "env" capability: returns 9 for API_KEY, -1 for MISSING, -2 for cap=2.
        let mut g = Guest::instantiate_with_env(&eng, &module, 10_000, env, true).unwrap();
        assert_eq!(g.invoke(0).unwrap(), 9);
        assert_eq!(g.invoke(1).unwrap(), -1);
        assert_eq!(g.invoke(2).unwrap(), -2);
    }

    #[test]
    fn multi_tenant_isolation_env_fuel_trap_and_memory() {
        let eng = engine().unwrap();
        // Tenant A: reads SECRET_A, can trap or attempt oversized memory growth.
        let wasm_a = wat::parse_str(
            r#"(module
                (import "was" "env_get" (func $env_get (param i32 i32 i32 i32) (result i32)))
                (memory (export "memory") 1)
                (data (i32.const 0) "SECRET_A")
                (data (i32.const 16) "SECRET_B")
                (func (export "run") (param $mode i32) (result i32)
                    (if (result i32) (i32.eq (local.get $mode) (i32.const 0))
                        (then (call $env_get (i32.const 0) (i32.const 8) (i32.const 64) (i32.const 32)))
                        (else (if (result i32) (i32.eq (local.get $mode) (i32.const 1))
                            (then (call $env_get (i32.const 16) (i32.const 8) (i32.const 64) (i32.const 32)))
                            (else (if (result i32) (i32.eq (local.get $mode) (i32.const 2))
                                (then (memory.grow (i32.const 512)))
                                (else (if (result i32) (i32.eq (local.get $mode) (i32.const 4))
                                    (then (i32.load8_u (i32.const 64)))
                                    (else (loop $spin (br $spin)) (i32.const 0)))))))))))"#,
        )
        .unwrap();
        let mod_a = compile(&eng, &wasm_a).unwrap();
        let env_a = Arc::new(BTreeMap::from([("SECRET_A".into(), "alpha".into())]));
        let env_b = Arc::new(BTreeMap::from([("SECRET_B".into(), "bravo123".into())]));

        let mut tenant_a = Guest::instantiate_with_env(&eng, &mod_a, 5_000, env_a, true).unwrap();
        let mut tenant_b = Guest::instantiate_with_env(&eng, &mod_a, 5_000, env_b, true).unwrap();

        // Exercise isolation between two explicitly stateful tenants.
        tenant_a.stateful = true;
        tenant_b.stateful = true;
        // Tenant A sees SECRET_A (len 5, writes 'a'=97 at mem[64]) and cannot see Tenant B's SECRET_B (-1).
        assert_eq!(tenant_a.invoke(0).unwrap(), 5);
        assert_eq!(tenant_a.invoke(4).unwrap(), i32::from(b'a'));
        assert_eq!(tenant_a.invoke(1).unwrap(), -1);
        // Tenant B's linear memory at offset 64 is still 0 (isolated from Tenant A), and sees SECRET_B (len 8).
        assert_eq!(tenant_b.invoke(4).unwrap(), 0);
        assert_eq!(tenant_b.invoke(0).unwrap(), -1);
        assert_eq!(tenant_b.invoke(1).unwrap(), 8);
        assert_eq!(tenant_b.invoke(4).unwrap(), i32::from(b'b'));

        // Tenant A tries to grow beyond 16 MiB (returns -1) and exhausts fuel (OutOfFuel trap).
        assert_eq!(tenant_a.invoke(2).unwrap(), -1);
        let err = tenant_a.invoke(3).unwrap_err();
        assert_eq!(err.downcast_ref(), Some(&wasmtime::Trap::OutOfFuel));

        // Tenant B remains completely unaffected.
        assert_eq!(tenant_b.invoke(1).unwrap(), 8);
    }

    #[test]
    fn sha256_matches_nist_vectors() {
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            sha256_hex(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
        );
    }

    #[test]
    fn aot_cache_miss_hit_corruption_and_world_writable_guard() {
        let engine = engine().unwrap();
        let bytes = wat::parse_str(
            r#"(module (func (export "run") (param i32) (result i32)
                local.get 0 i32.const 1 i32.add))"#,
        )
        .unwrap();
        let dir = std::env::temp_dir().join(format!("was-aot-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        }

        // 1. Cache miss compiles and writes .cwasm file.
        let m1 = compile_with_cache_dir(&engine, &bytes, &dir).unwrap();
        assert_eq!(
            Guest::instantiate(&engine, &m1, 1000)
                .unwrap()
                .invoke(41)
                .unwrap(),
            42
        );
        let cwasm_path = dir.join(format!(
            "{}-{}-{}-{}.cwasm",
            std::env::consts::ARCH,
            std::env::consts::OS,
            engine_compat_hex(&engine),
            sha256_hex(&bytes)
        ));
        assert!(cwasm_path.is_file(), "expected .cwasm file on cache miss");

        // 2. Cache hit deserializes and executes identically.
        let m2 = compile_with_cache_dir(&engine, &bytes, &dir).unwrap();
        assert_eq!(
            Guest::instantiate(&engine, &m2, 1000)
                .unwrap()
                .invoke(99)
                .unwrap(),
            100
        );

        // 3. Corrupted .cwasm safely falls back to fresh compilation and repairs cache.
        std::fs::write(&cwasm_path, b"corrupted-cwasm").unwrap();
        let m3 = compile_with_cache_dir(&engine, &bytes, &dir).unwrap();
        assert_eq!(
            Guest::instantiate(&engine, &m3, 1000)
                .unwrap()
                .invoke(7)
                .unwrap(),
            8
        );
        assert!(std::fs::metadata(&cwasm_path).unwrap().len() > 15);

        // 4. Group-writable (0o770) and world-writable (0o777) cache directories are refused.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for mode in [0o770, 0o777] {
                std::fs::remove_file(&cwasm_path).unwrap();
                std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(mode)).unwrap();
                let m4 = compile_with_cache_dir(&engine, &bytes, &dir).unwrap();
                assert_eq!(
                    Guest::instantiate(&engine, &m4, 1000)
                        .unwrap()
                        .invoke(1)
                        .unwrap(),
                    2
                );
                assert!(!cwasm_path.exists(), "must not write to mode {mode:o} dir");
                std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
                let _ = compile_with_cache_dir(&engine, &bytes, &dir).unwrap();
            }
        }

        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod reload_tests {
    use super::*;

    #[test]
    fn full_pool_can_stage_one_maximum_size_replacement() {
        let engine = engine().unwrap();
        let bytes = wat::parse_str(
            r#"(module (memory 1) (table 1 funcref)
            (func (export "run") (param i32) (result i32) local.get 0))"#,
        )
        .unwrap();
        let module = compile(&engine, &bytes).unwrap();
        let _instances: Vec<_> = (0..crate::MAX_POOL_SLOTS + crate::scheduler::MAX_CONCURRENCY)
            .map(|_| Guest::instantiate(&engine, &module, 1000).unwrap())
            .collect();
    }
}
