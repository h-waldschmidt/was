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
