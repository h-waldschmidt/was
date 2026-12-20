//! SPIFFE registration is outbound only. The proxy owns routing and capacity.
use super::{Error, Inventory, TIMEOUT, announcement, post};
use crate::network;
use axum::{
    body::Body,
    http::{Request, StatusCode, header},
};
use serde::Deserialize;
use spiffe::{SpiffeId, X509SourceBuilder, X509Svid, x509_source::SvidPicker};
use spiffe_rustls::{TerminalSourcePolicy, authorizer, mtls_client};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{net::TcpStream, time::timeout};
use tokio_rustls::{TlsConnector, rustls::pki_types::ServerName};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub(crate) job_quotas: Vec<crate::jobs::Quota>,
    id: String,
    proxy_id: String,
    proxy: SocketAddr,
}

struct Identity(SpiffeId);

impl SvidPicker for Identity {
    fn pick_svid(&self, svids: &[Arc<X509Svid>]) -> Option<usize> {
        svids.iter().position(|s| s.spiffe_id() == &self.0)
    }
}

pub struct Worker {
    pub(crate) identity: String,
    proxy: SocketAddr,
    connector: TlsConnector,
    name: String,
    metadata: serde_json::Value,
    interval: Duration,
}

impl Config {
    pub async fn prepare(self, name: String, interval: Duration) -> Result<Worker, Error> {
        if self.proxy.port() == 0
            || self.proxy.ip().is_unspecified()
            || self.proxy.ip().is_multicast()
        {
            return Err("invalid registration proxy address".into());
        }
        let id = self.id.parse::<SpiffeId>()?;
        let identity = id.to_string();
        let expected = self.proxy_id.parse::<SpiffeId>()?;
        if id == expected {
            return Err("worker and proxy require distinct SPIFFE IDs".into());
        }
        let endpoint = std::env::var("SPIFFE_ENDPOINT_SOCKET")?;
        if !endpoint.starts_with("unix:///") {
            return Err("expected absolute Unix SPIFFE_ENDPOINT_SOCKET".into());
        }
        let source = X509SourceBuilder::new()
            .endpoint(endpoint)
            .picker(Identity(id))
            .initial_sync_timeout(Duration::from_secs(10))
            .build()
            .await?;
        source.svid()?;
        let tls = mtls_client(source)
            .authorize(authorizer::exact([expected])?)
            .terminal_source_policy(TerminalSourcePolicy::FailClosed)
            .build()?;
        let metadata = serde_json::json!({
            "instance": uuid::Uuid::new_v4(),
            "heartbeat_ms": interval.as_millis()
        });
        Ok(Worker {
            identity,
            proxy: self.proxy,
            connector: TlsConnector::from(Arc::new(tls)),
            name,
            metadata,
            interval,
        })
    }
}

impl Worker {
    async fn send(&self, action: &str, body: &str) -> Result<(), Error> {
        // A new handshake on each renewal observes certificate and bundle changes.
        let socket = TcpStream::connect(self.proxy).await?;
        let stream = self
            .connector
            .connect(ServerName::IpAddress(self.proxy.ip().into()), socket)
            .await?;
        let req = Request::post(format!("/workers/{}/{action}", self.name))
            .header(header::HOST, self.proxy.to_string())
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::CONNECTION, "close")
            .body(Body::from(body.to_owned()))?;
        let status = post(stream, req).await?;
        if status != StatusCode::NO_CONTENT {
            return Err(format!("proxy returned {status}").into());
        }
        Ok(())
    }

    pub async fn run(self, mut inventory: Inventory) {
        let mut timer = tokio::time::interval(self.interval);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut healthy = None;
        let stopped = network::stopped();
        tokio::pin!(stopped);
        let mut body = announcement(&self.metadata, &mut inventory);
        loop {
            tokio::select! {
                biased;
                _ = &mut stopped => break,
                changed = inventory.changed() => {
                    if changed.is_err() { break; }
                    body = announcement(&self.metadata, &mut inventory);
                    timer.reset();
                }
                _ = timer.tick() => {}
            }
            let result = tokio::select! {
                biased;
                _ = &mut stopped => break,
                res = timeout(TIMEOUT, self.send("register", &body)) => res,
            };
            let success = matches!(result, Ok(Ok(())));
            if healthy != Some(success) {
                match result {
                    Ok(Ok(())) => eprintln!("SPIFFE worker registered"),
                    Ok(Err(err)) => eprintln!("SPIFFE registration failed: {err}"),
                    Err(_) => eprintln!("SPIFFE registration timed out"),
                }
                healthy = Some(success);
            }
        }
        if matches!(
            timeout(TIMEOUT, self.send("drain", &body)).await,
            Ok(Ok(()))
        ) {
            eprintln!("SPIFFE worker drained");
        } else {
            eprintln!("SPIFFE drain unconfirmed; registration expires at the proxy");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn rejects_invalid_proxy_before_contacting_agent() {
        let worker = "spiffe://example.org/a/worker";
        let proxy = "spiffe://example.org/a/proxy";
        for (addr, expected) in [
            ("192.0.2.10:8443", worker),
            ("192.0.2.10:0", proxy),
            ("[::]:8443", proxy),
            ("224.0.0.1:8443", proxy),
        ] {
            let config = Config {
                job_quotas: vec![],
                id: worker.into(),
                proxy_id: expected.into(),
                proxy: addr.parse().unwrap(),
            };
            let error = config
                .prepare("worker".into(), Duration::from_secs(5))
                .await
                .err()
                .expect("invalid proxy accepted");
            let message = if expected == worker {
                "worker and proxy require distinct SPIFFE IDs"
            } else {
                "invalid registration proxy address"
            };
            assert_eq!(error.to_string(), message);
        }
    }
}
