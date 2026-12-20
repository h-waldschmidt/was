//! Registration is an idempotent control-plane call. Never downgrade a TLS peer.
pub mod workload;
use crate::{is_local_interface, network, scheduler::valid_name};
use axum::{
    body::Body,
    http::{Request, StatusCode, header},
};
use hyper_util::rt::TokioIo;
use serde_json::Value;
use std::{collections::BTreeMap, net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    time::timeout,
};
use tokio_rustls::{TlsConnector, rustls::pki_types::ServerName};

type Error = Box<dyn std::error::Error + Send + Sync>;
const TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) type Inventory = tokio::sync::watch::Receiver<BTreeMap<String, crate::artifact::Build>>;

// Serialize an immutable snapshot before doing any I/O. Empty must be
// explicit so an empty worker is never mistaken for a legacy replica.
fn announcement(metadata: &Value, inventory: &mut Inventory) -> String {
    let mut body = metadata.clone();
    let snapshot = inventory.borrow_and_update().clone();
    body["functions"] = serde_json::json!(snapshot.keys().collect::<Vec<_>>());
    body["builds"] = serde_json::json!(snapshot);
    body.to_string()
}

#[derive(Clone)]
enum Target {
    Local(String),
    Remote {
        addr: SocketAddr,
        tls: TlsConnector,
        authorization: headers::Authorization<headers::authorization::Bearer>,
    },
}

#[derive(Clone)]
pub struct Registration {
    target: Target,
    metadata: Value,
}

impl Registration {
    pub fn clone_target(&self) -> Self {
        self.clone()
    }
}

fn registration_body(
    name: &str,
    local: bool,
    listen: Option<SocketAddr>,
    secure: bool,
    capacity: Option<usize>,
) -> Result<Value, Error> {
    let address = if local {
        format!("shm://{name}")
    } else {
        let addr = listen
            .filter(|a| a.port() != 0)
            .ok_or("remote scheduler requires a bound remote listener")?;
        if secure {
            format!("https://{addr}")
        } else {
            addr.to_string()
        }
    };
    let capacity = capacity.unwrap_or(if local { 8 } else { 64 });
    if !(1..=if local { 32 } else { 4096 }).contains(&capacity) {
        return Err("invalid registration capacity".into());
    }
    Ok(serde_json::json!({"address":address,"capacity":capacity}))
}

fn scheduler_address(raw: &str) -> Result<SocketAddr, Error> {
    let addr: SocketAddr = raw.parse()?;
    let ip = addr.ip();
    if addr.port() == 0
        || ip.is_unspecified()
        || ip.is_multicast()
        || ip.is_loopback()
        || ip != ip.to_canonical()
        || is_local_interface(ip)
    {
        return Err("invalid remote scheduler address, use shm://NAME on the same host".into());
    }
    Ok(addr)
}

impl Registration {
    pub fn new(
        scheduler: &str,
        name: &str,
        listen: Option<SocketAddr>,
        secure: bool,
        capacity: Option<usize>,
        token: Option<&str>,
    ) -> Result<Self, Error> {
        let local = scheduler.strip_prefix("shm://");
        let metadata = registration_body(name, local.is_some(), listen, secure, capacity)?;
        let target = if let Some(id) = local {
            if !valid_name(id) || id == name {
                return Err("invalid or self-referencing local scheduler".into());
            }
            Target::Local(id.to_owned())
        } else {
            let https = scheduler.strip_prefix("https://");
            let addr = scheduler_address(https.unwrap_or(scheduler))?;
            let env = |key| std::env::var(key).ok().filter(|v| !v.is_empty());
            let token = token
                .filter(|t| !t.is_empty())
                .ok_or("set WAS_SCHEDULER_TOKEN for remote registration")?;
            let tls = network::client_tls(
                &env("WAS_TLS_CA").ok_or("set WAS_TLS_CA for scheduler TLS")?,
                env("WAS_TLS_CERT").as_deref(),
                env("WAS_TLS_KEY").as_deref(),
            )?;
            let authorization = headers::Authorization::bearer(token)?;
            Target::Remote {
                addr,
                tls,
                authorization,
            }
        };
        Ok(Self { target, metadata })
    }

    async fn post_json(&self, path: &str, body: &str) -> Result<StatusCode, Error> {
        match &self.target {
            Target::Local(name) => {
                let name = name.clone();
                let frame = format!("POST {path}\n{body}");
                let reply = tokio::task::spawn_blocking(move || {
                    was_ipc::call_once(&name, frame.as_bytes(), TIMEOUT).map_err(|e| e.to_string())
                })
                .await??;
                let [lo, hi, _, ..] = reply[..] else {
                    return Err("truncated scheduler reply".into());
                };
                Ok(StatusCode::from_u16(u16::from_le_bytes([lo, hi]))?)
            }
            Target::Remote {
                addr,
                tls,
                authorization,
            } => {
                if is_local_interface(addr.ip()) {
                    return Err("scheduler is on a local interface".into());
                }
                let mut req = Request::post(path)
                    .header(header::HOST, addr.to_string())
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::CONNECTION, "close")
                    .body(Body::from(body.to_owned()))?;
                use headers::HeaderMapExt;
                req.headers_mut().typed_insert(authorization.clone());
                let socket = TcpStream::connect(addr).await?;
                let stream = tls
                    .connect(ServerName::IpAddress(addr.ip().into()), socket)
                    .await?;
                post(stream, req).await
            }
        }
    }

    pub async fn run_periodic_lease(
        &self,
        lease_name: String,
        holder: String,
        ttl_ms: u64,
        epoch: std::time::Instant,
        stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
        lease_until_ns: std::sync::Arc<std::sync::atomic::AtomicU64>,
    ) {
        let path = format!("/leases/{lease_name}");
        let body = serde_json::json!({ "holder": holder, "ttl_ms": ttl_ms }).to_string();
        let ttl = Duration::from_millis(ttl_ms);
        let safety = Duration::from_millis((ttl_ms / 10).clamp(100, 500));
        let poll = Duration::from_millis((ttl_ms / 3).clamp(200, 5000));
        while !was_ipc::is_stopped() && !stop.load(std::sync::atomic::Ordering::Acquire) {
            let req_start = std::time::Instant::now();
            let granted = matches!(
                timeout(TIMEOUT, self.post_json(&path, &body)).await,
                Ok(Ok(StatusCode::OK))
            );
            if granted {
                let until = req_start
                    .saturating_duration_since(epoch)
                    .saturating_add(ttl.saturating_sub(safety))
                    .as_nanos()
                    .min(u64::MAX as u128) as u64;
                lease_until_ns.store(until, std::sync::atomic::Ordering::Release);
            } else {
                lease_until_ns.store(0, std::sync::atomic::Ordering::Release);
            }
            let deadline = tokio::time::Instant::now() + poll;
            while !was_ipc::is_stopped()
                && !stop.load(std::sync::atomic::Ordering::Acquire)
                && tokio::time::Instant::now() < deadline
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        lease_until_ns.store(0, std::sync::atomic::Ordering::Release);
    }

    pub async fn run(self, interval: Duration, mut inventory: Inventory) {
        let mut failing = false;
        let mut body = announcement(&self.metadata, &mut inventory);
        while !was_ipc::is_stopped() {
            let failure = match timeout(TIMEOUT, self.post_json("/nodes/register", &body)).await {
                Ok(Ok(status)) if status.is_success() => None,
                Ok(Ok(status)) => Some(format!("scheduler replied {status}")),
                Ok(Err(err)) => Some(err.to_string()),
                Err(_) => Some("timeout".to_owned()),
            };
            match (failing, &failure) {
                (false, Some(reason)) => eprintln!("scheduler registration failed: {reason}"),
                (true, None) => eprintln!("scheduler registration recovered"),
                _ => {}
            }
            failing = failure.is_some();
            tokio::select! {
                _=network::stopped()=>break,
                result=inventory.changed()=> {
                    if result.is_err() { break; }
                    body = announcement(&self.metadata, &mut inventory);
                }
                _=tokio::time::sleep(interval)=>{}
            }
        }
    }
}

async fn post<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    stream: S,
    req: Request<Body>,
) -> Result<StatusCode, Error> {
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await?;
    let reply = sender.send_request(req);
    tokio::pin!(reply);
    // Drive I/O and the response together so a timeout drops the whole connection.
    tokio::select! {
        result = &mut reply => Ok(result?.status()),
        // Hyper may complete the driver and publish the final reply on the same poll.
        result = conn => { result?; Ok(reply.await?.status()) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn registration_uses_reachable_endpoint() {
        assert!(registration_body("a", false, None, false, None).is_err());
        assert!(registration_body("a", true, None, false, Some(33)).is_err());
        for addr in ["127.0.0.1:8080", "[::1]:8080", "0.0.0.0:80", "192.0.2.1:0"] {
            assert!(scheduler_address(addr).is_err());
        }
        let body = registration_body(
            "a",
            false,
            Some("192.0.2.2:9876".parse().unwrap()),
            true,
            None,
        )
        .unwrap();
        assert_eq!(body["address"], "https://192.0.2.2:9876");
    }

    #[test]
    fn remote_registration_requires_its_own_credential() {
        for token in [None, Some("")] {
            let result = Registration::new(
                "https://192.0.2.1:8080",
                "a",
                Some("192.0.2.2:9876".parse().unwrap()),
                true,
                None,
                token,
            );
            assert!(
                result
                    .err()
                    .unwrap()
                    .to_string()
                    .contains("WAS_SCHEDULER_TOKEN")
            );
        }
    }

    #[tokio::test]
    async fn registration_observes_rejection_even_when_scheduler_closes() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (client, mut server) = tokio::io::duplex(8192);
        let req = Request::post("/nodes/register")
            .header(header::HOST, "example")
            .body(Body::empty())
            .unwrap();
        let reply = async move {
            let mut buf = [0; 512];
            server.read_exact(&mut buf[..4]).await.unwrap();
            assert_eq!(&buf[..4], b"POST");
            server
                .write_all(
                    b"HTTP/1.1 401 Unauthorized\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
                )
                .await
                .unwrap();
        };
        let (status, _) = tokio::join!(post(client, req), reply);
        assert_eq!(status.unwrap(), StatusCode::UNAUTHORIZED);
    }
}
