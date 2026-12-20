//! Local shared-memory request/reply. One server per endpoint prevents fan-out.
use iceoryx2::{
    active_request::ActiveRequest,
    port::{
        client::Client, listener::Listener as EventListener, notifier::Notifier, server::Server,
    },
    prelude::*,
};
use std::{
    collections::HashMap,
    ffi::{CStr, c_char},
    panic::{AssertUnwindSafe, catch_unwind},
    ptr,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

static STOP: AtomicBool = AtomicBool::new(false);

pub fn request_stop() {
    STOP.store(true, Ordering::Relaxed);
}

pub fn is_stopped() -> bool {
    STOP.load(Ordering::Relaxed)
}

type Ipc = ipc_threadsafe::Service;
// iceoryx2 0.10 assigns request IDs per client, starting at zero. After a
// disconnect another client can reuse both the server slot and the request
// ID. Check the original port ID before exposing any reply across the ABI.
type Recipient = [u8; 16];
type Pending = iceoryx2::pending_response::PendingResponse<Ipc, [u8], (), [u8], Recipient>;
type Reply = iceoryx2::response::Response<Ipc, [u8], Recipient>;
type Reader = Server<Ipc, [u8], (), [u8], Recipient>;
struct Writer {
    client: Client<Ipc, [u8], (), [u8], Recipient>,
    requests: Notifier<Ipc>,
    replies: EventListener<Ipc>,
    _endpoint: Arc<Endpoint>,
}
type Token = ActiveRequest<Ipc, [u8], (), [u8], Recipient>;
const REQUEST: usize = (512 << 10) + 1024;
const RESPONSE: usize = (4 << 20) + 3;
type Error = Box<dyn std::error::Error>;

fn service_name(name: &str) -> Result<ServiceName, Error> {
    Ok(format!("was/v1/{name}").as_str().try_into()?)
}

pub struct Listener {
    reader: Reader,
    requests: EventListener<Ipc>,
    replies: Arc<Notifier<Ipc>>,
}
pub struct Request(Token, Arc<Notifier<Ipc>>);

// The shared-memory queues are authoritative. Notifications can coalesce or
// fail during reconnects, so recheck the queue and shutdown flag periodically.
const POLL_BUDGET: Duration = Duration::from_micros(60);
const RECHECK: Duration = Duration::from_millis(5);

fn events(
    node: &iceoryx2::node::Node<Ipc>,
    name: &str,
    direction: &str,
) -> Result<iceoryx2::service::port_factory::event::PortFactory<Ipc>, Error> {
    let path: ServiceName = format!("was/v1/{direction}/{name}").as_str().try_into()?;
    Ok(node
        .service_builder(&path)
        .event()
        .max_nodes(33)
        .max_notifiers(32)
        .max_listeners(32)
        .open_or_create()?)
}

fn reply_name(id: u128) -> Result<PortName, Error> {
    Ok(PortName::new(&format!("{id:032x}"))?)
}

impl Listener {
    pub fn bind(name: &str) -> Result<Self, Error> {
        set_log_level_from_env_or(LogLevel::Error);
        let node = NodeBuilder::new()
            .signal_handling_mode(SignalHandlingMode::Disabled)
            .create::<Ipc>()
            .map_err(|e| format!(
                "cannot create IPC node for shm://{name} ({e}). Check free space and permissions for \
                 IPC metadata (default /tmp/iceoryx2) and shared memory. Set IOX2_LOG_LEVEL=debug for details"
            ))?;
        let service = node
            .service_builder(&service_name(name)?)
            .request_response::<[u8], [u8]>()
            .response_user_header::<Recipient>()
            .max_servers(1)
            .max_clients(32)
            .max_nodes(33)
            .max_active_requests_per_client(1)
            .max_response_buffer_size(1)
            .enable_safe_overflow_for_requests(false)
            .enable_safe_overflow_for_responses(false)
            .open_or_create()
            .map_err(|e| format!("cannot open IPC request service shm://{name} ({e})"))?;
        if service.static_config().max_servers() != 1 {
            return Err("IPC endpoint permits fan-out".into());
        }
        let server = service
            .server_builder()
            .initial_max_slice_len(2048)
            .allocation_strategy(AllocationStrategy::BestFit)
            .backpressure_strategy(BackpressureStrategy::DiscardData)
            .create()
            .map_err(|e| format!("cannot create IPC server shm://{name} ({e})"))?;
        Ok(Self {
            reader: server,
            requests: events(&node, name, "requests")
                .map_err(|e| format!("cannot open request events for shm://{name} ({e})"))?
                .listener_builder()
                .create()
                .map_err(|e| format!("cannot listen for requests on shm://{name} ({e})"))?,
            replies: Arc::new(
                events(&node, name, "replies")
                    .map_err(|e| format!("cannot open reply events for shm://{name} ({e})"))?
                    .notifier_builder()
                    .create()
                    .map_err(|e| format!("cannot create reply notifier for shm://{name} ({e})"))?,
            ),
        })
    }

    fn receive(&self) -> Result<Option<Request>, iceoryx2::port::ReceiveError> {
        let Some(token) = self.reader.receive()? else {
            return Ok(None);
        };
        let request = Request(token, self.replies.clone());
        if request.bytes().len() > REQUEST {
            let _ = request.respond(400, false, b"oversized request");
            return Ok(None);
        }
        Ok(Some(request))
    }

    /// Check for arrivals first on every iteration. The caller may use idle
    /// cycles for nonblocking work, within the same budget as an empty spin.
    /// On expiry or connection trouble continue with `wait_request`.
    pub fn spin(&self, mut idle: impl FnMut()) -> Option<Request> {
        let start = Instant::now();
        while !is_stopped() && start.elapsed() < POLL_BUDGET {
            match self.receive() {
                Ok(Some(request)) => return Some(request),
                Ok(None) => idle(),
                Err(_) => break,
            }
            std::hint::spin_loop();
        }
        None
    }

    pub fn next_request(&self) -> Result<Option<Request>, Error> {
        match self.spin(|| {}) {
            Some(request) => Ok(Some(request)),
            None => self.wait_request(),
        }
    }

    pub fn wait_request(&self) -> Result<Option<Request>, Error> {
        let mut logged_conn_err = false;
        loop {
            if STOP.load(Ordering::Relaxed) {
                return Ok(None);
            }
            match self.receive() {
                Ok(Some(request)) => return Ok(Some(request)),
                Ok(None) | Err(iceoryx2::port::ReceiveError::ExceedsMaxBorrows) => {
                    logged_conn_err = false;
                    match self.requests.timed_wait(|_| {}, RECHECK) {
                        Ok(_)
                        | Err(iceoryx2::port::listener::ListenerWaitError::InterruptSignal) => {}
                        Err(err) => return Err(err.into()),
                    }
                }
                Err(iceoryx2::port::ReceiveError::ConnectionFailure(err)) => {
                    // Transient FD exhaustion or mid-connect client exit should not crash was-node.
                    if !logged_conn_err {
                        eprintln!("local IPC connection error (retrying): {err:?}");
                        logged_conn_err = true;
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum CallError {
    NotSent,
    Unknown,
    Deadline,
}

// Private C ABI. Timing is local to one client exchange. No extra bytes or
// clock synchronization are required on the request or response wire.
#[derive(Default)]
#[repr(C)]
struct CallTiming {
    send_ns: u64,
    wait_ns: u64,
    parked_ns: u64,
    parks: u32,
    empty_wakes: u32,
}

impl Writer {
    fn call(&self, data: &[u8], timeout: Duration) -> Result<Reply, CallError> {
        self.exchange::<false>(data, timeout, &mut CallTiming::default())
    }

    fn exchange<const TIMED: bool>(
        &self,
        data: &[u8],
        timeout: Duration,
        timing: &mut CallTiming,
    ) -> Result<Reply, CallError> {
        let start = TIMED.then(Instant::now);
        let request = self
            .client
            .loan_slice_uninit(data.len())
            .map_err(|_| CallError::NotSent)?;
        let pending = request
            .write_from_slice(data)
            .send()
            .map_err(|_| CallError::Unknown)?;
        // This is the immutable delivery count, independent of later disconnects.
        if pending.number_of_server_connections() == 0 {
            return Err(CallError::NotSent);
        }
        let _ = self.requests.notify();
        let sent = Instant::now();
        if let Some(start) = start {
            timing.send_ns = sent.duration_since(start).as_nanos() as u64;
        }
        let reply = self.wait_reply::<TIMED>(&pending, sent, timeout, timing)?;
        if TIMED {
            timing.wait_ns = sent.elapsed().as_nanos() as u64;
        }
        Ok(reply)
    }

    fn wait_reply<const TIMED: bool>(
        &self,
        pending: &Pending,
        start: Instant,
        timeout: Duration,
        timing: &mut CallTiming,
    ) -> Result<Reply, CallError> {
        // One response per request, one server. Do not release the client
        // while the server is still retiring its ActiveRequest. Otherwise
        // its destructor can close the next occupant of this slot.
        // STOP gates new listener work. Outbound calls already in flight
        // (including shutdown drain requests) keep their own deadline.
        while pending.is_connected() {
            let elapsed = start.elapsed();
            if elapsed >= timeout {
                return Err(CallError::Deadline);
            }
            if elapsed < POLL_BUDGET {
                std::hint::spin_loop();
                continue;
            }
            let result = self
                .replies
                .timed_wait(|_| {}, (timeout - elapsed).min(RECHECK));
            if TIMED {
                timing.parks += 1;
                timing.parked_ns += (start.elapsed() - elapsed).as_nanos() as u64;
                // A zero return can be a timeout or coalescing. It is not
                // proof that a notification was lost.
                timing.empty_wakes += u32::from(matches!(result, Ok(0)));
            }
        }
        let reply = pending.receive().ok().flatten().ok_or(CallError::Unknown)?;
        if *reply.user_header() != self.client.id().value().to_le_bytes() {
            return Err(CallError::Unknown);
        }
        Ok(reply)
    }
}

impl Request {
    pub fn bytes(&self) -> &[u8] {
        self.0.payload()
    }
    pub fn respond(self, status: u16, rejected: bool, body: &[u8]) -> Result<(), Error> {
        if body.len() > RESPONSE - 3 {
            return self.respond(500, false, b"oversized response");
        }
        let mut reply = self.0.loan_slice_uninit(body.len() + 3)?;
        let origin = self.0.origin().value();
        *reply.user_header_mut() = origin.to_le_bytes();
        let header = [
            status.to_le_bytes()[0],
            status.to_le_bytes()[1],
            u8::from(rejected),
        ];
        let payload = reply.payload_mut();
        for (dst, src) in payload[..3].iter_mut().zip(header) {
            dst.write(src);
        }
        for (dst, &src) in payload[3..].iter_mut().zip(body) {
            dst.write(src);
        }
        // SAFETY: all three header bytes and the entire body were initialized.
        let reply = unsafe { reply.assume_init() };
        reply.send()?;
        // Closing the channel publishes completion. Do it before waking
        // the client, including when event delivery is slower than polling.
        drop(self.0);
        if let Ok(name) = reply_name(origin) {
            self.1.for_each_listener(|target, details| {
                if details.listener_name == name {
                    let _ = target.notify();
                    return CallbackProgression::Stop;
                }
                CallbackProgression::Continue
            });
        }
        Ok(())
    }
}

// Opening three services for every new client makes short bursts expensive.
// Keep their factories alive only while writers for this endpoint exist.
struct Endpoint {
    service: iceoryx2::service::port_factory::request_response::PortFactory<
        Ipc,
        [u8],
        (),
        [u8],
        Recipient,
    >,
    requests: iceoryx2::service::port_factory::event::PortFactory<Ipc>,
    replies: iceoryx2::service::port_factory::event::PortFactory<Ipc>,
}

fn endpoint(name: &str) -> Result<Arc<Endpoint>, Error> {
    static ENDPOINTS: std::sync::LazyLock<Mutex<HashMap<String, Weak<Endpoint>>>> =
        std::sync::LazyLock::new(Default::default);
    let lookup = || ENDPOINTS.lock().map_err(|_| "IPC endpoint lock poisoned");
    if let Some(endpoint) = lookup()?.get(name).and_then(Weak::upgrade) {
        return Ok(endpoint);
    }
    // Never hold the registry lock across filesystem operations.
    set_log_level_from_env_or(LogLevel::Error);
    let node = NodeBuilder::new()
        .signal_handling_mode(SignalHandlingMode::Disabled)
        .create::<Ipc>()?;
    let service = node
        .service_builder(&service_name(name)?)
        .request_response::<[u8], [u8]>()
        .response_user_header::<Recipient>()
        .open()?;
    if service.static_config().max_servers() != 1 {
        return Err("IPC endpoint permits fan-out".into());
    }
    let endpoint = Arc::new(Endpoint {
        requests: events(&node, name, "requests")?,
        replies: events(&node, name, "replies")?,
        service,
    });
    let mut registry = lookup()?;
    if let Some(existing) = registry.get(name).and_then(Weak::upgrade) {
        return Ok(existing);
    }
    registry.retain(|_, entry| entry.strong_count() > 0);
    registry.insert(name.to_owned(), Arc::downgrade(&endpoint));
    Ok(endpoint)
}

fn connect(name: &str) -> Result<Writer, Error> {
    let endpoint = endpoint(name)?;
    let client = endpoint
        .service
        .client_builder()
        .initial_max_slice_len(2048)
        .allocation_strategy(AllocationStrategy::BestFit)
        .backpressure_strategy(BackpressureStrategy::DiscardData)
        .create()?;
    Ok(Writer {
        requests: endpoint.requests.notifier_builder().create()?,
        replies: endpoint
            .replies
            .listener_builder()
            .name(&reply_name(client.id().value())?)
            .create()?,
        client,
        _endpoint: endpoint,
    })
}

/// Safe Rust helper to send a single request/reply frame to a local `shm://NAME` endpoint.
pub fn call_once(name: &str, data: &[u8], timeout: Duration) -> Result<Vec<u8>, Error> {
    if data.len() > REQUEST {
        return Err("request exceeds IPC limit".into());
    }
    let client = connect(name)?;
    match client.call(data, timeout) {
        Ok(reply) => Ok(reply.payload().to_vec()),
        Err(CallError::NotSent) => Err("server unavailable".into()),
        Err(CallError::Unknown) => Err("IPC reply unavailable; execution outcome unknown".into()),
        Err(CallError::Deadline) => Err("IPC reply timed out".into()),
    }
}

// Private C ABI for the Go executables. Go owns each handle exclusively until
// close/reply. All input and output buffers are borrowed for one call only.
#[unsafe(no_mangle)]
unsafe extern "C" fn was_connect(name: *const c_char) -> *mut Writer {
    if name.is_null() {
        return ptr::null_mut();
    }
    catch_unwind(AssertUnwindSafe(|| {
        let name = unsafe { CStr::from_ptr(name) }.to_str().unwrap_or_default();
        connect(name).map_or(ptr::null_mut(), |client| Box::into_raw(Box::new(client)))
    }))
    .unwrap_or(ptr::null_mut())
}

#[unsafe(no_mangle)]
unsafe extern "C" fn was_close(client: *mut Writer) {
    if !client.is_null() {
        let _ = catch_unwind(AssertUnwindSafe(|| drop(unsafe { Box::from_raw(client) })));
    }
}

// Only -1 proves non-delivery. Both -2 (lost reply) and -3 (deadline)
// leave execution uncertain, so neither is safe to replay.
// data and out may share one exclusively owned frame. Finish consuming
// the request before writing any reply bytes. Leave it intact on -1.
// The optional timing record must be disjoint from both.
#[unsafe(no_mangle)]
unsafe extern "C" fn was_exchange(
    client: *const Writer,
    data: *const u8,
    len: usize,
    out: *mut u8,
    cap: usize,
    timeout_ns: u64,
    timing: *mut CallTiming,
) -> i32 {
    if client.is_null() || out.is_null() || (len > 0 && data.is_null()) || len > REQUEST {
        return -1;
    }
    catch_unwind(AssertUnwindSafe(|| {
        let client = unsafe { &*client };
        let slice = if len == 0 {
            &[]
        } else {
            unsafe { std::slice::from_raw_parts(data, len) }
        };
        let timeout = Duration::from_nanos(timeout_ns);
        let result = if timing.is_null() {
            client.call(slice, timeout)
        } else {
            // SAFETY: the caller provides exclusive, aligned, writable storage
            // for one CallTiming for the duration of this call.
            let mut stats = CallTiming::default();
            let reply = client.exchange::<true>(slice, timeout, &mut stats);
            unsafe { timing.write(stats) };
            reply
        };
        let reply = match result {
            Ok(reply) => reply,
            Err(CallError::NotSent) => return -1,
            Err(CallError::Unknown) => return -2,
            Err(CallError::Deadline) => return -3,
        };
        let bytes = reply.payload();
        if bytes.len() > cap {
            return -2;
        }
        // SAFETY: the request borrow ended before this write. The caller
        // provides cap writable bytes, disjoint from the shared reply.
        unsafe { ptr::copy_nonoverlapping(bytes.as_ptr(), out, bytes.len()) };
        bytes.len() as i32
    }))
    .unwrap_or(-2)
}

#[unsafe(no_mangle)]
unsafe extern "C" fn was_bind(name: *const c_char) -> *mut Listener {
    if name.is_null() {
        return ptr::null_mut();
    }
    catch_unwind(AssertUnwindSafe(|| {
        let name = unsafe { CStr::from_ptr(name) }.to_str().unwrap_or_default();
        match Listener::bind(name) {
            Ok(listener) => Box::into_raw(Box::new(listener)),
            Err(error) => {
                eprintln!("{error}");
                ptr::null_mut()
            }
        }
    }))
    .unwrap_or(ptr::null_mut())
}

#[unsafe(no_mangle)]
extern "C" fn was_stop() {
    request_stop();
}

#[unsafe(no_mangle)]
unsafe extern "C" fn was_close_listener(server: *mut Listener) {
    if !server.is_null() {
        let _ = catch_unwind(AssertUnwindSafe(|| drop(unsafe { Box::from_raw(server) })));
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn was_receive(
    server: *const Listener,
    out: *mut u8,
    cap: usize,
    len: *mut usize,
) -> *mut Request {
    if server.is_null() || out.is_null() || len.is_null() {
        return ptr::null_mut();
    }
    catch_unwind(AssertUnwindSafe(|| {
        let server = unsafe { &*server };
        let Ok(Some(request)) = server.next_request() else {
            return ptr::null_mut();
        };
        let bytes = request.bytes();
        if bytes.len() > cap || bytes.len() > REQUEST {
            let _ = request.respond(400, false, b"oversized request");
            return ptr::null_mut();
        }
        unsafe {
            ptr::copy_nonoverlapping(bytes.as_ptr(), out, bytes.len());
            *len = bytes.len();
        }
        Box::into_raw(Box::new(request))
    }))
    .unwrap_or(ptr::null_mut())
}

#[unsafe(no_mangle)]
unsafe extern "C" fn was_reply(
    request: *mut Request,
    status: u16,
    rejected: bool,
    data: *const u8,
    len: usize,
) {
    if request.is_null() {
        return;
    }
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let request = unsafe { Box::from_raw(request) };
        let bytes = if len == 0 || data.is_null() {
            &[]
        } else {
            unsafe { std::slice::from_raw_parts(data, len) }
        };
        let _ = request.respond(status, rejected, bytes);
    }));
}

#[cfg(test)]
mod tests {
    use super::*;
    // The shutdown flag is process-wide. Do not race a receive test with it.
    static STOP_TEST: Mutex<()> = Mutex::new(());

    #[test]
    fn service_name_prefix_is_valid() {
        assert!(service_name("worker-a").is_ok());
        assert!(service_name("node_1.2").is_ok());
    }

    #[test]
    fn duplicate_listener_reports_the_failing_endpoint() -> Result<(), Error> {
        let name = format!("duplicate-{}", std::process::id());
        let _first = Listener::bind(&name)?;
        let message = Listener::bind(&name)
            .err()
            .expect("second server")
            .to_string();
        assert!(message.contains(&format!("shm://{name}")), "{message}");
        Ok(())
    }

    #[test]
    fn concurrent_clients_release_services_after_last_close() -> Result<(), Error> {
        let name = format!("pool-test-{}", std::process::id());
        let _server = Listener::bind(&name)?;
        let first = connect(&name)?;
        let weak = Arc::downgrade(&first._endpoint);
        let clients = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..4)
                .map(|_| scope.spawn(|| connect(&name).expect("attach client")))
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().unwrap())
                .collect::<Vec<_>>()
        });
        for client in &clients {
            assert!(Arc::ptr_eq(&first._endpoint, &client._endpoint));
            assert_ne!(first.client.id(), client.client.id());
        }
        drop(first);
        assert!(weak.upgrade().is_some());
        drop(clients);
        assert!(weak.upgrade().is_none());
        let _fresh = connect(&name)?;
        Ok(())
    }

    #[test]
    fn response_only_wakes_originating_client() -> Result<(), Error> {
        let name = format!("reply-test-{}", std::process::id());
        let server = Listener::bind(&name)?;
        let idle = connect(&name)?;
        let client = connect(&name)?;
        let pending = client
            .client
            .loan_slice_uninit(1)?
            .write_from_slice(b"x")
            .send()?;
        client.requests.notify()?;
        let timeout = Duration::from_secs(1);
        assert!(server.requests.timed_wait(|_| {}, timeout)? > 0);
        let token = server.reader.receive()?.expect("request");
        Request(token, server.replies.clone()).respond(200, false, b"ok")?;
        assert!(client.replies.timed_wait(|_| {}, timeout)? > 0);
        assert_eq!(idle.replies.try_wait(|_| {})?, 0);
        assert_eq!(
            pending.receive()?.expect("reply").payload(),
            &[200, 0, 0, b'o', b'k']
        );
        Ok(())
    }

    #[test]
    fn queued_request_wins_over_idle_work_without_a_notification() -> Result<(), Error> {
        let _guard = STOP_TEST.lock().unwrap();
        let name = format!("spin-test-{}", std::process::id());
        let server = Listener::bind(&name)?;
        let client = connect(&name)?;
        let pending = client
            .client
            .loan_slice_uninit(1)?
            .write_from_slice(b"x")
            .send()?;
        // Intentionally skip notify. An arrival between the spin and park
        // must also be discovered by the queue check in wait_request.
        let request = match server.spin(|| panic!("polled idle work ahead of an arrival")) {
            Some(request) => request,
            None => server.wait_request()?.expect("queued request"),
        };
        assert_eq!(request.bytes(), b"x");
        request.respond(200, false, b"ok")?;
        assert!(pending.receive()?.is_some());
        drop(pending);
        let _second = client
            .client
            .loan_slice_uninit(1)?
            .write_from_slice(b"y")
            .send()?;
        assert_eq!(
            server.wait_request()?.expect("request before park").bytes(),
            b"y"
        );
        Ok(())
    }

    #[test]
    fn shutdown_drains_dispatched_call_even_if_reply_notification_is_lost() -> Result<(), Error> {
        let _guard = STOP_TEST.lock().unwrap();
        let name = format!("drain-test-{}", std::process::id());
        let server = Listener::bind(&name)?;
        let client = connect(&name)?;
        let pending = client
            .client
            .loan_slice_uninit(1)?
            .write_from_slice(b"x")
            .send()?;
        let token = server.reader.receive()?.expect("dispatched request");
        let mut reply = token.loan_slice_uninit(3)?;
        *reply.user_header_mut() = token.origin().value().to_le_bytes();
        let reply = reply.write_from_slice(&[200, 0, 0]);
        request_stop();
        let result = std::thread::scope(|scope| {
            scope.spawn(move || {
                std::thread::sleep(Duration::from_millis(1));
                reply.send().unwrap();
                drop(token);
            });
            client.wait_reply::<false>(
                &pending,
                Instant::now(),
                Duration::from_secs(1),
                &mut CallTiming::default(),
            )
        });
        STOP.store(false, Ordering::Relaxed);
        assert_eq!(result.unwrap().payload(), &[200, 0, 0]);
        Ok(())
    }

    #[test]
    fn retired_client_cannot_answer_a_new_client() -> Result<(), Error> {
        let _guard = STOP_TEST.lock().unwrap();
        let name = format!("retire-test-{}", std::process::id());
        let server = Listener::bind(&name)?;
        let old = connect(&name)?;
        let pending = old
            .client
            .loan_slice_uninit(1)?
            .write_from_slice(b"a")
            .send()?;
        let late = server.wait_request()?.expect("first request");
        drop(pending);
        drop(old);
        let new = connect(&name)?;
        let pending = new
            .client
            .loan_slice_uninit(1)?
            .write_from_slice(b"b")
            .send()?;
        let current = server.wait_request()?.expect("new request");
        let _ = late.respond(200, false, b"stale");
        let _ = current.respond(200, false, b"fresh");
        // When an abandoned server token closes the replacement channel,
        // report an unknown outcome. Never expose the previous caller's data.
        match new.wait_reply::<false>(
            &pending,
            Instant::now(),
            Duration::from_secs(1),
            &mut CallTiming::default(),
        ) {
            Ok(reply) => assert_eq!(reply.payload(), b"\xc8\0\0fresh"),
            Err(err) => assert_eq!(err, CallError::Unknown),
        }
        Ok(())
    }

    #[test]
    fn measured_exchange_preserves_response_and_accounts_for_waits() -> Result<(), Error> {
        let _guard = STOP_TEST.lock().unwrap();
        let name = format!("measured-test-{}", std::process::id());
        let server = Listener::bind(&name)?;
        let client = connect(&name)?;
        let mut out = [b'x'; 8];
        let mut stats = CallTiming::default();
        let status = std::thread::scope(|scope| {
            // Keep the server port alive until the client has consumed its
            // response. Disconnects have separate unknown-outcome coverage.
            scope.spawn(|| {
                let request = server.next_request().unwrap().unwrap();
                assert_eq!(request.bytes(), b"x");
                request.respond(200, false, b"y").unwrap();
            });
            // SAFETY: the exclusively owned frame outlives the exchange
            // and the timing record does not overlap it.
            let frame = out.as_mut_ptr();
            unsafe {
                was_exchange(
                    &client,
                    frame,
                    1,
                    frame,
                    out.len(),
                    2_000_000_000,
                    &mut stats,
                )
            }
        });
        assert_eq!(status, 4);
        assert_eq!(&out[..4], &[200, 0, 0, b'y']);
        assert!(stats.send_ns + stats.wait_ns > 0);
        assert!(stats.parked_ns <= stats.wait_ns);
        assert!(stats.empty_wakes <= stats.parks);
        Ok(())
    }

    #[test]
    fn non_delivery_preserves_in_place_request() -> Result<(), Error> {
        let name = format!("retry-frame-{}", std::process::id());
        let server = Listener::bind(&name)?;
        let client = connect(&name)?;
        drop(server);
        let mut frame = *b"POST /raw/f\nabc";
        let original = frame;
        let p = frame.as_mut_ptr();
        // SAFETY: the frame is exclusively owned for the synchronous call.
        let result = unsafe {
            was_exchange(
                &client,
                p,
                frame.len(),
                p,
                frame.len(),
                100_000_000,
                ptr::null_mut(),
            )
        };
        assert_eq!(result, -1);
        assert_eq!(frame, original);
        Ok(())
    }

    #[test]
    fn deadline_is_distinct_from_non_delivery() -> Result<(), Error> {
        let name = format!("timeout-test-{}", std::process::id());
        let server = Listener::bind(&name)?;
        let client = connect(&name)?;
        let mut out = [0; 8];
        // SAFETY: the live client and nonoverlapping buffers outlive this call.
        let status = unsafe {
            was_exchange(
                &client,
                b"x".as_ptr(),
                1,
                out.as_mut_ptr(),
                out.len(),
                0,
                ptr::null_mut(),
            )
        };
        assert_eq!(status, -3);
        drop(server);
        Ok(())
    }

    #[test]
    fn stop_flag_transitions() {
        let _guard = STOP_TEST.lock().unwrap();
        STOP.store(false, Ordering::Relaxed);
        assert!(!is_stopped());
        request_stop();
        assert!(is_stopped());
        STOP.store(false, Ordering::Relaxed);
    }
}
