use crate::guest::{Abi, GuestBackend, MAX_MEMORY_BYTES, MAX_PAYLOAD};
use std::{
    ffi::{CStr, CString, c_char, c_void},
    sync::OnceLock,
};

type WasmModuleT = *mut c_void;
type WasmModuleInstT = *mut c_void;
type WasmExecEnvT = *mut c_void;
type WasmFunctionInstT = *mut c_void;

const STACK_SIZE: u32 = 16 * 1024;
const HEAP_SIZE: u32 = 0;
const MAX_MEMORY_PAGES: u32 = (MAX_MEMORY_BYTES / 65536) as u32;
const WASM_I32: u8 = 0;
const WASM_I64: u8 = 1;

#[repr(C)]
struct InstantiationArgs {
    default_stack_size: u32,
    host_managed_heap_size: u32,
    max_memory_pages: u32,
}

unsafe extern "C" {
    fn wasm_runtime_init() -> bool;
    fn wasm_runtime_thread_env_inited() -> bool;
    fn wasm_runtime_init_thread_env() -> bool;
    fn wasm_runtime_destroy_thread_env();
    fn wasm_runtime_load(
        buf: *mut u8,
        size: u32,
        error_buf: *mut c_char,
        error_buf_size: u32,
    ) -> WasmModuleT;
    fn wasm_runtime_unload(module: WasmModuleT);
    fn wasm_runtime_instantiate_ex(
        module: WasmModuleT,
        args: *const InstantiationArgs,
        error_buf: *mut c_char,
        error_buf_size: u32,
    ) -> WasmModuleInstT;
    fn wasm_runtime_deinstantiate(module_inst: WasmModuleInstT);
    fn wasm_runtime_create_exec_env(module_inst: WasmModuleInstT, stack_size: u32) -> WasmExecEnvT;
    fn wasm_runtime_destroy_exec_env(exec_env: WasmExecEnvT);
    fn wasm_runtime_lookup_function(
        module_inst: WasmModuleInstT,
        name: *const c_char,
    ) -> WasmFunctionInstT;
    fn wasm_func_get_param_count(func_inst: WasmFunctionInstT, module_inst: WasmModuleInstT)
    -> u32;
    fn wasm_func_get_result_count(
        func_inst: WasmFunctionInstT,
        module_inst: WasmModuleInstT,
    ) -> u32;
    fn wasm_func_get_param_types(
        func_inst: WasmFunctionInstT,
        module_inst: WasmModuleInstT,
        param_types: *mut u8,
    );
    fn wasm_func_get_result_types(
        func_inst: WasmFunctionInstT,
        module_inst: WasmModuleInstT,
        result_types: *mut u8,
    );
    fn wasm_runtime_call_wasm(
        exec_env: WasmExecEnvT,
        function: WasmFunctionInstT,
        argc: u32,
        argv: *mut u32,
    ) -> bool;
    fn wasm_runtime_get_exception(module_inst: WasmModuleInstT) -> *const c_char;
    fn wasm_runtime_clear_exception(module_inst: WasmModuleInstT);
    fn wasm_runtime_validate_app_addr(
        module_inst: WasmModuleInstT,
        app_offset: u64,
        size: u64,
    ) -> bool;
    fn wasm_runtime_addr_app_to_native(
        module_inst: WasmModuleInstT,
        app_offset: u64,
    ) -> *mut c_void;
}

static WAMR_INIT: OnceLock<bool> = OnceLock::new();

fn ensure_runtime_init() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let ok = *WAMR_INIT.get_or_init(|| unsafe { wasm_runtime_init() });
    if !ok {
        return Err("wasm_runtime_init failed".into());
    }
    Ok(())
}

struct ThreadEnvGuard {
    owned: bool,
}

impl Drop for ThreadEnvGuard {
    fn drop(&mut self) {
        if self.owned {
            unsafe { wasm_runtime_destroy_thread_env() };
        }
    }
}

thread_local! {
    static WAMR_THREAD_ENV: std::cell::OnceCell<Result<ThreadEnvGuard, &'static str>> =
        const { std::cell::OnceCell::new() };
}

fn ensure_thread_env() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    WAMR_THREAD_ENV.with(|cell| {
        let res = cell.get_or_init(|| unsafe {
            if wasm_runtime_thread_env_inited() {
                Ok(ThreadEnvGuard { owned: false })
            } else if wasm_runtime_init_thread_env() {
                Ok(ThreadEnvGuard { owned: true })
            } else {
                Err("wasm_runtime_init_thread_env failed")
            }
        });
        match res {
            Ok(_) => Ok(()),
            Err(msg) => Err((*msg).into()),
        }
    })
}

fn c_error_buf(buf: &[u8]) -> String {
    CStr::from_bytes_until_nul(buf)
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|_| String::from_utf8_lossy(buf).into_owned())
}

fn lookup_fn(inst: WasmModuleInstT, name: &str) -> Option<WasmFunctionInstT> {
    let cname = CString::new(name).ok()?;
    let ptr = unsafe { wasm_runtime_lookup_function(inst, cname.as_ptr()) };
    if ptr.is_null() { None } else { Some(ptr) }
}

fn verify_signature(
    inst: WasmModuleInstT,
    func: WasmFunctionInstT,
    name: &str,
    want_params: &[u8],
    want_results: &[u8],
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let pcount = unsafe { wasm_func_get_param_count(func, inst) } as usize;
    let rcount = unsafe { wasm_func_get_result_count(func, inst) } as usize;
    if pcount != want_params.len() || rcount != want_results.len() {
        return Err(format!(
            "wamr export {name:?} has wrong arity: got ({pcount} -> {rcount}), want ({} -> {})",
            want_params.len(),
            want_results.len()
        )
        .into());
    }
    let mut got_params = vec![0u8; pcount];
    let mut got_results = vec![0u8; rcount];
    if pcount > 0 {
        unsafe { wasm_func_get_param_types(func, inst, got_params.as_mut_ptr()) };
    }
    if rcount > 0 {
        unsafe { wasm_func_get_result_types(func, inst, got_results.as_mut_ptr()) };
    }
    if got_params != want_params || got_results != want_results {
        return Err(format!(
            "wamr export {name:?} has wrong types: got ({got_params:?} -> {got_results:?}), want ({want_params:?} -> {want_results:?})"
        )
        .into());
    }
    Ok(())
}

enum WamrEntry {
    I32(WasmFunctionInstT),
    Bytes {
        alloc: WasmFunctionInstT,
        dealloc: Option<WasmFunctionInstT>,
        run_bytes: WasmFunctionInstT,
    },
}

/// Optional WAMR (WebAssembly Micro Runtime) backend implementing `GuestBackend`
/// for both `Abi::I32` (`run(i32) -> i32`) and `Abi::Bytes` (`alloc`/`run_bytes`/`dealloc`).
///
/// Note: WAMR execution is unmetered unless WAMR watchdog/termination hooks are configured;
/// use Wasmtime (default) for fuel-metered multi-tenant workloads.
pub struct WamrGuest {
    // Raw boxed slice kept alive until after wasm_runtime_unload to avoid Stacked Borrows
    // retagging hazards from moving a Box<[u8]> while WAMR holds interior pointers.
    buf: *mut [u8],
    module: WasmModuleT,
    inst: WasmModuleInstT,
    env: WasmExecEnvT,
    entry: WamrEntry,
}

// SAFETY: A WamrGuest owns its buffer, module, instance, and exec_env exclusively and is
// invoked from one worker thread at a time (Send, not Sync). Each invoking thread initializes
// its WAMR thread environment via `ensure_thread_env()`.
unsafe impl Send for WamrGuest {}

impl Drop for WamrGuest {
    fn drop(&mut self) {
        unsafe {
            if !self.env.is_null() {
                wasm_runtime_destroy_exec_env(self.env);
            }
            if !self.inst.is_null() {
                wasm_runtime_deinstantiate(self.inst);
            }
            if !self.module.is_null() {
                wasm_runtime_unload(self.module);
            }
            if !self.buf.is_null() {
                drop(Box::from_raw(self.buf));
            }
        }
    }
}

impl WamrGuest {
    /// Loads a WebAssembly bytecode module (`\0asm`) into WAMR, enforces `MAX_MEMORY_BYTES`,
    /// and strictly validates exported ABI signatures.
    pub fn load(bytes: &[u8]) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        if !bytes.starts_with(b"\0asm") {
            return Err("wamr safe load requires WebAssembly bytecode (\\0asm)".into());
        }
        unsafe { Self::load_unchecked(bytes) }
    }

    /// Loads a precompiled WAMR `.aot` native binary into WAMR.
    ///
    /// # Safety
    /// `bytes` must be a trusted `.aot` module compiled for this host architecture and WAMR version.
    #[allow(dead_code)]
    pub unsafe fn load_aot(bytes: &[u8]) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        unsafe { Self::load_unchecked(bytes) }
    }

    unsafe fn load_unchecked(
        bytes: &[u8],
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        ensure_runtime_init()?;
        ensure_thread_env()?;
        let len = u32::try_from(bytes.len()).map_err(|_| "module exceeds u32::MAX bytes")?;
        let buf = Box::into_raw(bytes.to_vec().into_boxed_slice());
        let mut err_buf = [0u8; 256];

        let module = unsafe {
            wasm_runtime_load(
                buf as *mut u8,
                len,
                err_buf.as_mut_ptr() as *mut c_char,
                (err_buf.len() - 1) as u32,
            )
        };
        if module.is_null() {
            let msg = c_error_buf(&err_buf);
            unsafe { drop(Box::from_raw(buf)) };
            return Err(format!("wamr load failed: {msg}").into());
        }

        err_buf.fill(0);
        let args = InstantiationArgs {
            default_stack_size: STACK_SIZE,
            host_managed_heap_size: HEAP_SIZE,
            max_memory_pages: MAX_MEMORY_PAGES,
        };
        let inst = unsafe {
            wasm_runtime_instantiate_ex(
                module,
                &args,
                err_buf.as_mut_ptr() as *mut c_char,
                (err_buf.len() - 1) as u32,
            )
        };
        if inst.is_null() {
            let msg = c_error_buf(&err_buf);
            unsafe {
                wasm_runtime_unload(module);
                drop(Box::from_raw(buf));
            }
            return Err(format!("wamr instantiate failed: {msg}").into());
        }

        let env = unsafe { wasm_runtime_create_exec_env(inst, STACK_SIZE) };
        if env.is_null() {
            unsafe {
                wasm_runtime_deinstantiate(inst);
                wasm_runtime_unload(module);
                drop(Box::from_raw(buf));
            }
            return Err("wamr create_exec_env failed".into());
        }

        let cleanup = || unsafe {
            wasm_runtime_destroy_exec_env(env);
            wasm_runtime_deinstantiate(inst);
            wasm_runtime_unload(module);
            drop(Box::from_raw(buf));
        };

        let entry = if let (Some(alloc), Some(run_bytes)) =
            (lookup_fn(inst, "alloc"), lookup_fn(inst, "run_bytes"))
        {
            if let Err(e) = verify_signature(inst, alloc, "alloc", &[WASM_I32], &[WASM_I32])
                .and_then(|()| {
                    verify_signature(
                        inst,
                        run_bytes,
                        "run_bytes",
                        &[WASM_I32, WASM_I32],
                        &[WASM_I64],
                    )
                })
            {
                cleanup();
                return Err(e);
            }
            let dealloc = lookup_fn(inst, "dealloc");
            if let Some(df) = dealloc
                && let Err(e) = verify_signature(inst, df, "dealloc", &[WASM_I32, WASM_I32], &[])
            {
                cleanup();
                return Err(e);
            }
            WamrEntry::Bytes {
                alloc,
                dealloc,
                run_bytes,
            }
        } else if let Some(run) = lookup_fn(inst, "run") {
            if let Err(e) = verify_signature(inst, run, "run", &[WASM_I32], &[WASM_I32]) {
                cleanup();
                return Err(e);
            }
            WamrEntry::I32(run)
        } else {
            cleanup();
            return Err("wamr module must export run(i32)->i32 or alloc+run_bytes".into());
        };

        Ok(Self {
            buf,
            module,
            inst,
            env,
            entry,
        })
    }

    fn take_exception(&self, fallback: &str) -> Box<dyn std::error::Error + Send + Sync> {
        let msg = unsafe {
            let exc = wasm_runtime_get_exception(self.inst);
            let s = if exc.is_null() {
                fallback.to_string()
            } else {
                CStr::from_ptr(exc).to_string_lossy().into_owned()
            };
            wasm_runtime_clear_exception(self.inst);
            s
        };
        msg.into()
    }
}

impl GuestBackend for WamrGuest {
    fn abi(&self) -> Abi {
        match self.entry {
            WamrEntry::I32(_) => Abi::I32,
            WamrEntry::Bytes { .. } => Abi::Bytes,
        }
    }

    fn invoke(&mut self, input: i32) -> Result<i32, Box<dyn std::error::Error + Send + Sync>> {
        ensure_thread_env()?;
        let WamrEntry::I32(func) = self.entry else {
            return Err("function expects byte payload ABI, not integer ABI".into());
        };
        let mut argv = [input as u32];
        let ok = unsafe { wasm_runtime_call_wasm(self.env, func, 1, argv.as_mut_ptr()) };
        if !ok {
            return Err(self.take_exception("wamr trap"));
        }
        Ok(argv[0] as i32)
    }

    fn invoke_bytes(
        &mut self,
        input: &[u8],
    ) -> Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>> {
        ensure_thread_env()?;
        let WamrEntry::Bytes {
            alloc,
            dealloc,
            run_bytes,
        } = self.entry
        else {
            return Err("function expects integer ABI, not byte payload ABI".into());
        };
        if input.len() > MAX_PAYLOAD {
            return Err(
                format!("input payload {} exceeds {MAX_PAYLOAD} bytes", input.len()).into(),
            );
        }
        let in_len = input.len() as u32;
        let in_ptr = if in_len > 0 {
            let mut alloc_argv = [in_len];
            let ok = unsafe { wasm_runtime_call_wasm(self.env, alloc, 1, alloc_argv.as_mut_ptr()) };
            if !ok {
                return Err(self.take_exception("wamr alloc trap"));
            }
            let ptr = alloc_argv[0];
            if (ptr as i32) <= 0 {
                return Err("wamr guest alloc returned null or negative pointer".into());
            }
            if !unsafe {
                wasm_runtime_validate_app_addr(self.inst, u64::from(ptr), u64::from(in_len))
            } {
                return Err("wamr guest alloc returned out-of-bounds pointer".into());
            }
            let native = unsafe { wasm_runtime_addr_app_to_native(self.inst, u64::from(ptr)) };
            if native.is_null() {
                return Err("wamr addr_app_to_native returned null".into());
            }
            unsafe {
                std::ptr::copy_nonoverlapping(input.as_ptr(), native as *mut u8, input.len());
            }
            ptr
        } else {
            0
        };

        let mut call_argv = [in_ptr, in_len];
        let ok = unsafe { wasm_runtime_call_wasm(self.env, run_bytes, 2, call_argv.as_mut_ptr()) };
        let call_res = if ok {
            let packed = u64::from(call_argv[0]) | (u64::from(call_argv[1]) << 32);
            let out_ptr = (packed >> 32) as u32;
            let out_len = (packed & 0xffff_ffff) as u32;
            if (out_len as usize) > MAX_PAYLOAD {
                Err(format!("output payload {out_len} exceeds {MAX_PAYLOAD} bytes").into())
            } else if out_len == 0 {
                Ok(Vec::new())
            } else if !unsafe {
                wasm_runtime_validate_app_addr(self.inst, u64::from(out_ptr), u64::from(out_len))
            } {
                Err("wamr guest returned out-of-bounds slice".into())
            } else {
                let native =
                    unsafe { wasm_runtime_addr_app_to_native(self.inst, u64::from(out_ptr)) };
                if native.is_null() {
                    Err("wamr output addr_app_to_native returned null".into())
                } else {
                    let slice = unsafe {
                        std::slice::from_raw_parts(native as *const u8, out_len as usize)
                    };
                    Ok(slice.to_vec())
                }
            }
        } else {
            Err(self.take_exception("wamr run_bytes trap"))
        };

        if let Some(dealloc_fn) = dealloc
            && in_len > 0
        {
            let mut dealloc_argv = [in_ptr, in_len];
            if !unsafe {
                wasm_runtime_call_wasm(self.env, dealloc_fn, 2, dealloc_argv.as_mut_ptr())
            } {
                let derr = self.take_exception("wamr dealloc trap");
                if call_res.is_ok() {
                    return Err(derr);
                }
            }
        }
        call_res
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wamr_i32_and_trap_recovery_through_guest_backend() {
        let wasm = wat::parse_str(
            r#"(module
                (func (export "run") (param i32) (result i32)
                    local.get 0
                    i32.eqz
                    if
                        unreachable
                    end
                    local.get 0
                    i32.const 1
                    i32.add)
            )"#,
        )
        .unwrap();
        let mut backend: Box<dyn GuestBackend> = Box::new(WamrGuest::load(&wasm).unwrap());
        assert_eq!(backend.abi(), Abi::I32);
        assert_eq!(backend.invoke(41).unwrap(), 42);
        assert!(backend.invoke(0).is_err(), "expected trap on 0");
        assert_eq!(backend.invoke(99).unwrap(), 100);
        // Verify Send across a freshly spawned OS thread.
        let handle = std::thread::spawn(move || backend.invoke(7).unwrap());
        assert_eq!(handle.join().unwrap(), 8);
    }

    #[test]
    fn wamr_bytes_abi_transforms_payload_and_rejects_bad_signatures() {
        let wasm = wat::parse_str(
            r#"(module
                (memory (export "memory") 1)
                (func (export "alloc") (param i32) (result i32)
                    i32.const 1024)
                (func (export "run_bytes") (param $ptr i32) (param $len i32) (result i64)
                    (local $i i32)
                    (block $done
                        (loop $loop
                            (br_if $done (i32.ge_u (local.get $i) (local.get $len)))
                            (i32.store8
                                (i32.add (local.get $ptr) (local.get $i))
                                (i32.sub
                                    (i32.load8_u (i32.add (local.get $ptr) (local.get $i)))
                                    (i32.const 32)))
                            (local.set $i (i32.add (local.get $i) (i32.const 1)))
                            (br $loop)
                        )
                    )
                    (i64.or
                        (i64.shl (i64.extend_i32_u (local.get $ptr)) (i64.const 32))
                        (i64.extend_i32_u (local.get $len))))
            )"#,
        )
        .unwrap();
        let mut backend: Box<dyn GuestBackend> = Box::new(WamrGuest::load(&wasm).unwrap());
        assert_eq!(backend.abi(), Abi::Bytes);
        assert_eq!(backend.invoke_bytes(b"hello").unwrap(), b"HELLO");
        assert_eq!(backend.invoke_bytes(b"").unwrap(), b"");
        assert!(backend.invoke(1).is_err());

        // Reject wrong return type (would overflow [u32; 1] without signature check).
        let bad_sig = wat::parse_str(
            r#"(module (func (export "run") (param i32) (result i64) i64.const 1))"#,
        )
        .unwrap();
        assert!(WamrGuest::load(&bad_sig).is_err());

        // Safe load must reject non-\0asm payloads (e.g., .aot binaries).
        assert!(WamrGuest::load(b"\0aotfake").is_err());
    }
}
