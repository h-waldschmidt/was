//! HTTP/1.1 framing, TLS and connection lifetime for remote workers.
use axum::{Router, extract::ConnectInfo};
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use rustix::{
    io::Errno,
    process::{Resource, getrlimit},
};
use std::{io, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpListener,
    sync::watch,
    task::JoinSet,
    time::timeout,
};
use tokio_rustls::{
    TlsAcceptor, TlsConnector,
    rustls::{
        self, RootCertStore,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
        server::WebPkiClientVerifier,
    },
};

type Error = Box<dyn std::error::Error + Send + Sync>;
const HEADER_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_CONNECTIONS: usize = 512;
const MIN_RECOMMENDED_NOFILE: u64 = 64;

fn low_fd_limit(soft_limit: Option<u64>) -> Option<u64> {
    soft_limit.filter(|&n| n < MIN_RECOMMENDED_NOFILE)
}

/// Logs a startup warning if RLIMIT_NOFILE is below the minimum needed for iceoryx2 SHM + network.
pub fn check_fd_budget() {
    if let Some(n) = low_fd_limit(getrlimit(Resource::Nofile).current) {
        eprintln!(
            "warning: RLIMIT_NOFILE soft limit ({n}) is below minimum recommended ({MIN_RECOMMENDED_NOFILE}) for iceoryx2 SHM + network; raise ulimit -n"
        );
    }
}

type Identity = (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>);

fn identity(cert: &str, key: &str) -> Result<Identity, Error> {
    let chain = CertificateDer::pem_file_iter(cert)?.collect::<Result<Vec<_>, _>>()?;
    Ok((chain, PrivateKeyDer::from_pem_file(key)?))
}

fn roots(path: &str) -> Result<RootCertStore, Error> {
    let mut store = RootCertStore::empty();
    for cert in CertificateDer::pem_file_iter(path)? {
        store.add(cert?)?
    }
    if store.is_empty() {
        return Err("empty CA file".into());
    }
    Ok(store)
}

fn acceptor((chain, key): Identity, ca: Option<RootCertStore>) -> Result<TlsAcceptor, Error> {
    let builder = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])?;
    let builder = match ca {
        Some(roots) => builder.with_client_cert_verifier(
            WebPkiClientVerifier::builder_with_provider(
                Arc::new(roots),
                Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
            )
            .build()?,
        ),
        None => builder.with_no_client_auth(),
    };
    Ok(TlsAcceptor::from(Arc::new(
        builder.with_single_cert(chain, key)?,
    )))
}

fn connector(roots: RootCertStore, identity: Option<Identity>) -> Result<TlsConnector, Error> {
    let builder = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])?
    .with_root_certificates(roots);
    let config = match identity {
        Some((chain, key)) => builder.with_client_auth_cert(chain, key)?,
        None => builder.with_no_client_auth(),
    };
    Ok(TlsConnector::from(Arc::new(config)))
}

pub fn server_tls(
    cert: Option<&str>,
    key: Option<&str>,
    client_ca: Option<&str>,
) -> Result<Option<TlsAcceptor>, Error> {
    match (cert, key, client_ca) {
        (None, None, None) => Ok(None),
        (Some(cert), Some(key), ca) => Ok(Some(acceptor(
            identity(cert, key)?,
            ca.map(roots).transpose()?,
        )?)),
        _ => Err("tls_cert and tls_key are required together when enabling TLS or mTLS".into()),
    }
}

pub fn client_tls(ca: &str, cert: Option<&str>, key: Option<&str>) -> Result<TlsConnector, Error> {
    let pair = match (cert, key) {
        (None, None) => None,
        (Some(cert), Some(key)) => Some(identity(cert, key)?),
        _ => return Err("WAS_TLS_CERT and WAS_TLS_KEY must be configured together".into()),
    };
    connector(roots(ca)?, pair)
}

async fn http<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    stream: S,
    app: Router,
    mut shutdown: watch::Receiver<()>,
) -> Result<(), hyper::Error> {
    let mut stream = tokio_io_timeout::TimeoutStream::new(stream);
    stream.set_write_timeout(Some(Duration::from_secs(10)));
    let conn = hyper::server::conn::http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_TIMEOUT)
        .serve_connection(
            TokioIo::new(Box::pin(stream)),
            TowerToHyperService::new(app),
        );
    tokio::pin!(conn);
    tokio::select! {
        result=&mut conn=>result,
        _=shutdown.changed()=>{
            conn.as_mut().graceful_shutdown();
            conn.await
        }
    }
}

pub async fn stopped() {
    while !was_ipc::is_stopped() {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

// Keep at least half the descriptor budget available to iceoryx2 and the runtime.
fn connection_limit(soft_limit: Option<u64>) -> usize {
    soft_limit.map_or(MAX_CONNECTIONS, |n| {
        (n / 2).clamp(1, MAX_CONNECTIONS as u64) as usize
    })
}

fn resource_pressure(error: &io::Error) -> bool {
    matches!(
        Errno::from_io_error(error),
        Some(Errno::MFILE | Errno::NFILE | Errno::NOBUFS | Errno::NOMEM)
    )
}

pub async fn serve(listener: TcpListener, app: Router, tls: Option<TlsAcceptor>) -> io::Result<()> {
    let (shutdown, rx) = watch::channel(());
    let mut connections = JoinSet::new();
    let stop = stopped();
    tokio::pin!(stop);
    let limit = connection_limit(getrlimit(Resource::Nofile).current);
    let mut backing_off = false;
    loop {
        let accepted = tokio::select! {
            _ = &mut stop => break,
            Some(result) = connections.join_next(), if !connections.is_empty() => {
                if let Err(e) = result {
                    eprintln!("remote connection task failed: {e}");
                }
                continue;
            }
            accepted = listener.accept(), if connections.len() < limit => accepted,
        };
        let (stream, peer) = match accepted {
            Ok(pair) => pair,
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::ConnectionAborted
                        | io::ErrorKind::ConnectionReset
                        | io::ErrorKind::Interrupted
                ) =>
            {
                continue;
            }
            Err(e) if resource_pressure(&e) => {
                if !backing_off {
                    eprintln!("remote listener temporarily overloaded: {e}");
                    backing_off = true;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
            Err(e) => return Err(e),
        };
        backing_off = false;
        let app = app.clone().layer(axum::Extension(ConnectInfo(peer)));
        let tls = tls.clone();
        let rx = rx.clone();
        connections.spawn(async move {
            let _ = stream.set_nodelay(true);
            if let Some(tls) = tls {
                if let Ok(Ok(stream)) = timeout(HEADER_TIMEOUT, tls.accept(stream)).await {
                    let _ = http(stream, app, rx).await;
                }
            } else {
                let _ = http(stream, app, rx).await;
            }
        });
    }
    drop(shutdown);
    let _ = timeout(Duration::from_secs(5), async {
        while connections.join_next().await.is_some() {}
    })
    .await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    #[test]
    fn listener_preserves_descriptors_and_retries_resource_errors() {
        assert_eq!(connection_limit(Some(128)), 64);
        assert_eq!(connection_limit(Some(65536)), MAX_CONNECTIONS);
        assert_eq!(connection_limit(None), MAX_CONNECTIONS);
        assert_eq!(low_fd_limit(Some(48)), Some(48));
        assert_eq!(low_fd_limit(Some(64)), None);
        assert_eq!(low_fd_limit(Some(128)), None);
        assert_eq!(low_fd_limit(None), None);
        for error in [Errno::MFILE, Errno::NFILE, Errno::NOBUFS, Errno::NOMEM] {
            assert!(resource_pressure(&error.into()));
        }
        assert!(!resource_pressure(&Errno::BADF.into()));
    }

    #[tokio::test(start_paused = true)]
    async fn incomplete_headers_time_out() {
        let (mut client, server) = tokio::io::duplex(8192);
        let (_tx, rx) = watch::channel(());
        client
            .write_all(b"POST /invoke/inc HTTP/1.1\r\n")
            .await
            .unwrap();
        let result = timeout(
            HEADER_TIMEOUT + Duration::from_secs(1),
            http(server, Router::new(), rx),
        )
        .await;
        assert!(result.unwrap().unwrap_err().is_timeout());
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_reader_cannot_hold_a_connection_slot_forever() {
        let (mut client, server) = tokio::io::duplex(128);
        let (_tx, rx) = watch::channel(());
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let app = Router::new().route("/", axum::routing::get(|| async { "x".repeat(8192) }));
        let result = timeout(Duration::from_secs(12), http(server, app, rx)).await;
        assert!(result.expect("server did not stop writing").is_err());
    }

    #[tokio::test]
    async fn mutual_tls_requires_a_client_certificate() {
        let cert = rcgen::generate_simple_self_signed(vec!["192.0.2.1".into()]).unwrap();
        let identity = || {
            (
                vec![cert.cert.der().clone()],
                PrivateKeyDer::try_from(cert.signing_key.serialize_der()).unwrap(),
            )
        };
        let mut roots = RootCertStore::empty();
        roots.add(cert.cert.der().clone()).unwrap();
        let server = acceptor(identity(), Some(roots.clone())).unwrap();
        for authenticated in [false, true] {
            let client = connector(roots.clone(), authenticated.then(identity)).unwrap();
            let (a, b) = tokio::io::duplex(16384);
            let name = rustls::pki_types::ServerName::try_from("192.0.2.1").unwrap();
            let (server_result, client_result) =
                tokio::join!(server.accept(a), client.connect(name, b));
            assert_eq!(server_result.is_ok(), authenticated);
            if authenticated {
                assert_eq!(
                    client_result.unwrap().get_ref().1.protocol_version(),
                    Some(rustls::ProtocolVersion::TLSv1_3)
                );
            }
        }
    }

    #[test]
    fn incomplete_tls_configuration_cannot_start_plaintext() {
        assert!(server_tls(None, None, Some("ca")).is_err());
        assert!(server_tls(Some("cert"), None, None).is_err());
        assert!(server_tls(None, Some("key"), None).is_err());
        assert!(server_tls(None, None, None).unwrap().is_none());
    }
}
