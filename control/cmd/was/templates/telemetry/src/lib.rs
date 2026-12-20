mod types;
pub mod was;
use types::{Batch, Summary};

const CONTRACT: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/schema.json"));
#[used]
#[unsafe(link_section = "was.schema")]
static SCHEMA: [u8; CONTRACT.len()] = *include_bytes!(concat!(env!("OUT_DIR"), "/schema.json"));

// A worker enters one Wasm instance serially. Both buffers are private to it.
static mut INPUT: [u8; 65536] = [0; 65536];
static mut OUTPUT: [u8; 256] = [0; 256];

#[unsafe(no_mangle)]
pub extern "C" fn alloc(n: usize) -> *mut u8 {
    if n > 65536 {
        return core::ptr::null_mut();
    }
    (&raw mut INPUT).cast()
}

#[unsafe(no_mangle)]
pub extern "C" fn run_bytes(ptr: *const u8, n: usize) -> u64 {
    if n == 0 || ptr != alloc(n) || n > 65536 {
        core::arch::wasm32::unreachable()
    }
    // Only the validated range of INPUT is accessible through this slice.
    let bytes = unsafe { core::slice::from_raw_parts((&raw const INPUT).cast(), n) };
    let Ok(batch) = serde_json::from_slice::<Batch>(bytes) else {
        core::arch::wasm32::unreachable()
    };
    let limits = batch.limits.low..=batch.limits.high;
    if limits.is_empty() {
        core::arch::wasm32::unreachable()
    }
    let mut trace = [0; 32];
    let summary = Summary {
        sensor: batch.sensor,
        outside: batch
            .readings
            .iter()
            .filter(|x| !limits.contains(*x))
            .count() as u32,
        sum: batch.readings.iter().map(|&x| i64::from(x)).sum(),
        invocation: was::invocation_id(),
        trace_id: was::trace_id(&mut trace),
    };
    if summary.outside > 0 {
        was::log(was::Level::Warn, "reading outside limits");
    }
    let out = unsafe { &mut *(&raw mut OUTPUT) };
    let mut remaining = &mut out[..];
    if serde_json::to_writer(&mut remaining, &summary).is_err() {
        core::arch::wasm32::unreachable()
    }
    let len = 256 - remaining.len();
    ((out.as_ptr() as u64) << 32) | len as u64
}
