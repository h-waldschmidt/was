use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request,
};
use std::{
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Waker},
    time::{Duration, Instant},
};
use tower::ServiceExt;
use was_ipc::Listener;

fn progress<F: Future<Output = ()>>(pending: &mut Option<Pin<Box<F>>>, cx: &mut Context<'_>) {
    if let Some(task) = pending
        && task.as_mut().poll(cx).is_ready()
    {
        *pending = None;
    }
}

// IPC carries a path, newline and optional JSON body. Reuse the in-process
// handlers so admission, error codes, tracing and metering stay identical.
pub fn serve(
    listener: Listener,
    app: Router,
    runtime: tokio::runtime::Handle,
) -> Result<(), Box<dyn std::error::Error>> {
    let _runtime = runtime.enter();
    let inflight = Arc::new(AtomicUsize::new(0));
    let mut pending = None;
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        // Use the existing idle spin to finish at most one short call.
        // New arrivals take priority. Never park with a noop waker: spawn
        // polls the future again, including a completion racing the handoff.
        let next = listener.spin(|| progress(&mut pending, &mut cx));
        if let Some(task) = pending.take() {
            runtime.spawn(task);
        }
        let token = match next {
            Some(token) => token,
            None => {
                let Some(token) = listener.wait_request()? else {
                    break;
                };
                token
            }
        };
        let data = token.bytes();
        let Some(end) = data.iter().position(|b| *b == b'\n') else {
            let _ = token.respond(400, false, b"missing path");
            continue;
        };
        let first_line = &data[..end];
        let mut traceparent: Option<&str> = None;
        let (method, path) = if let Some(sp) = first_line.iter().position(|b| *b == b' ') {
            let Ok(m) = std::str::from_utf8(&first_line[..sp]) else {
                let _ = token.respond(400, false, b"bad method");
                continue;
            };
            if !matches!(m, "GET" | "POST" | "DELETE") {
                let _ = token.respond(405, false, b"method not allowed");
                continue;
            }
            let rest = &first_line[sp + 1..];
            if let Some(sp2) = rest.iter().position(|b| *b == b' ') {
                let tp_bytes = &rest[sp2 + 1..];
                if tp_bytes.is_empty()
                    || tp_bytes.len() > 128
                    || !tp_bytes.iter().all(|b| b.is_ascii_hexdigit() || *b == b'-')
                {
                    let _ = token.respond(400, false, b"bad path");
                    continue;
                }
                traceparent = std::str::from_utf8(tp_bytes).ok();
                (m, &rest[..sp2])
            } else {
                (m, rest)
            }
        } else if first_line.starts_with(b"/invoke/") {
            ("POST", first_line)
        } else {
            ("GET", first_line)
        };
        if !path.starts_with(b"/") {
            let _ = token.respond(400, false, b"bad path");
            continue;
        }
        let mut builder = Request::builder().method(method).uri(path).header(
            "content-type",
            if path.starts_with(b"/raw/") {
                "application/octet-stream"
            } else {
                "application/json"
            },
        );
        if let Some(tp) = traceparent {
            builder = builder.header("traceparent", tp);
        }
        let request = builder.body(Body::from(data[end + 1..].to_vec()));
        let Ok(request) = request else {
            let _ = token.respond(400, false, b"bad path");
            continue;
        };
        let service = app.clone();
        let counter = inflight.clone();
        counter.fetch_add(1, Ordering::Relaxed);
        let invocation = path.starts_with(b"/invoke/") || path.starts_with(b"/raw/");
        let mut task = Box::pin(async move {
            struct Guard(Arc<AtomicUsize>);
            impl Drop for Guard {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Ordering::Release);
                }
            }
            let _guard = Guard(counter);
            let Ok(response) = service.oneshot(request).await;
            let status = response.status().as_u16();
            let rejected = response.headers().contains_key("was-admission");
            match to_bytes(response.into_body(), 4 << 20).await {
                Ok(data) => {
                    let _ = token.respond(status, rejected, &data);
                }
                Err(_) => {
                    let _ = token.respond(500, false, b"response too large");
                }
            }
        });
        if !invocation {
            runtime.spawn(task);
        } else if task.as_mut().poll(&mut cx).is_pending() {
            pending = Some(task);
        }
    }
    // Drain in-flight replies before dropping the Listener so clients don't get lost replies.
    let deadline = Instant::now() + Duration::from_secs(5);
    while inflight.load(Ordering::Acquire) > 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    Ok(())
}
