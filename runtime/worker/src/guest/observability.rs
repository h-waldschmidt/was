//! Core guest imports for invocation context and bounded, asynchronous logging.
use super::HostState;
use wasmtime::{Caller, Linker};

pub(super) fn register(linker: &mut Linker<HostState>) -> wasmtime::Result<()> {
    linker.func_wrap("was", "invocation_id", |caller: Caller<'_, HostState>| {
        caller.data().id as i64
    })?;
    linker.func_wrap("was", "log", guest_log)?;
    linker.func_wrap("was", "log_level", guest_log_level)?;
    linker.func_wrap("was", "trace_id", guest_trace_id)?;
    Ok(())
}

fn guest_trace_id(mut caller: Caller<'_, HostState>, ptr: i32, capacity: i32) -> i32 {
    if ptr < 0 || capacity < 32 {
        return -1;
    }
    let Some(wasmtime::Extern::Memory(memory)) = caller.get_export("memory") else {
        return -1;
    };
    let (data, state) = memory.data_and_store_mut(&mut caller);
    let Some(out) = data.get_mut(ptr as usize..ptr as usize + 32) else {
        return -1;
    };
    let Some(id) = &state.trace_id else {
        return 0;
    };
    out.copy_from_slice(id);
    32
}

fn guest_log(caller: Caller<'_, HostState>, ptr: i32, len: i32) -> i32 {
    guest_log_level(caller, crate::logger::INFO, ptr, len)
}

fn guest_log_level(mut caller: Caller<'_, HostState>, level: i32, ptr: i32, len: i32) -> i32 {
    let Some(&label) = crate::logger::GUEST_LEVELS.get(level as usize) else {
        return -1;
    };
    if ptr < 0 || !(1..=256).contains(&len) {
        return -1;
    }
    let Some(wasmtime::Extern::Memory(memory)) = caller.get_export("memory") else {
        return -1;
    };
    let (data, state) = memory.data_and_store_mut(&mut caller);
    if state.remaining_logs == 0 {
        return 0;
    }
    let Some(target) = &state.log_target else {
        return 0;
    };
    if (level as usize) < target.min_level {
        return 0;
    }
    let Some(logger) = target.logger.upgrade() else {
        return 0;
    };
    let end = ptr as usize + len as usize;
    let Some(bytes) = data.get(ptr as usize..end) else {
        return -1;
    };
    let Ok(text) = std::str::from_utf8(bytes) else {
        return -1;
    };
    let Ok(message) = arrayvec::ArrayString::from(text) else {
        return -1;
    };
    state.remaining_logs -= 1;
    i32::from(
        logger.guest(crate::logger::GuestLog {
            node: target.node.clone(),
            function: target.function.clone(),
            id: state.id,
            level: label,
            message,
            trace_id: state
                .trace_id
                .as_ref()
                .and_then(|id| arrayvec::ArrayString::from_byte_string(id).ok()),
        }),
    )
}
