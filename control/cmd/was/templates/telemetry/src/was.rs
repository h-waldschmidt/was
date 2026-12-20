//! Bounded imports for core wasm32 guests. The host supplies the invocation
//! context and adds it to guest logs without parsing the message.
#[link(wasm_import_module = "was")]
unsafe extern "C" {
    #[link_name = "invocation_id"]
    fn current_id() -> u64;
    #[link_name = "trace_id"]
    fn read_trace(ptr: *mut u8, capacity: usize) -> i32;
    fn log_level(level: i32, ptr: *const u8, len: usize) -> i32;
}

pub fn invocation_id() -> u64 {
    // SAFETY: this scalar import takes no guest pointers.
    unsafe { current_id() }
}

pub fn trace_id(buffer: &mut [u8; 32]) -> Option<&str> {
    // SAFETY: the entire destination is exclusively borrowed for the call.
    let n = unsafe { read_trace(buffer.as_mut_ptr(), buffer.len()) };
    if n == 32 {
        core::str::from_utf8(buffer).ok()
    } else {
        None
    }
}

#[repr(i32)]
pub enum Level {
    Trace = 0,
    Debug = 1,
    Info = 2,
    Warn = 3,
    Error = 4,
}

/// Returns true if the host accepted the message into its logging queue.
pub fn log(level: Level, message: &str) -> bool {
    // SAFETY: the host reads the UTF-8 bytes synchronously and never retains the pointer.
    unsafe { log_level(level as i32, message.as_ptr(), message.len()) == 1 }
}
