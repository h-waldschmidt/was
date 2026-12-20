//! OTLP/HTTP JSON to a local collector. Reuse one HTTP/1 connection, never
//! follow redirects or replay a batch with an uncertain outcome.
use super::{Event, Kind};
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use hyper::client::conn::http1::{Builder, SendRequest};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    time::{Duration, Instant, SystemTime},
};
use tokio::{net::TcpStream, task::JoinHandle, time::timeout};
use uuid::Uuid;

const REQUEST_TIMEOUT: Duration = Duration::from_millis(200);
const RESPONSE_LIMIT: usize = 16 << 10;

#[derive(Clone, Copy)]
pub(super) enum Signal {
    Spans,
    Logs,
}

impl Signal {
    pub(super) fn includes(self, event: &Event) -> bool {
        matches!(
            (self, &event.kind),
            (Self::Spans, Kind::Span { .. }) | (Self::Logs, Kind::Log(_))
        )
    }

    fn path(self) -> &'static str {
        match self {
            Self::Spans => "/v1/traces",
            Self::Logs => "/v1/logs",
        }
    }

    fn rejected(self, body: &[u8], count: usize) -> Result<usize, ()> {
        let reply: Value = serde_json::from_slice(body).map_err(|_| ())?;
        let Some(partial) = reply.as_object().ok_or(())?.get("partialSuccess") else {
            return Ok(0);
        };
        let key = match self {
            Self::Spans => "rejectedSpans",
            Self::Logs => "rejectedLogRecords",
        };
        let Some(value) = partial.as_object().ok_or(())?.get(key) else {
            return Ok(0); // a warning without rejected records
        };
        let n = match value {
            Value::String(s) => s.parse::<usize>().map_err(|_| ())?,
            Value::Number(n) => usize::try_from(n.as_u64().ok_or(())?).map_err(|_| ())?,
            _ => return Err(()),
        };
        (n <= count).then_some(n).ok_or(())
    }
}

struct Connection {
    sender: SendRequest<Body>,
    driver: JoinHandle<()>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.driver.abort();
    }
}

pub(super) struct Client {
    address: SocketAddr,
    connection: Option<Connection>,
    resource: Value,
    epoch_ns: u64,
    instance: Uuid,
}

impl Client {
    pub(super) fn new(address: SocketAddr, tenant: &str, node: &str, epoch: Instant) -> Self {
        let instance = Uuid::new_v4();
        let resource = json!({"attributes":[
            attribute("service.name", "was-node"),
            attribute("service.namespace", tenant),
            attribute("service.instance.id", &instance.to_string()),
            attribute("was.node", node),
        ]});
        // Map monotonic releases to a wall clock once. Clock corrections
        // during a call must not change its duration or log ordering.
        let epoch_ns = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .saturating_sub(epoch.elapsed())
            .as_nanos() as u64;
        Self {
            address,
            connection: None,
            resource,
            epoch_ns,
            instance,
        }
    }

    fn record(&self, event: &Event) -> Value {
        // Invocation IDs are process-wide. The per-process prefix prevents
        // collisions on worker restart and between workers in one trace.
        let (prefix, salt) = self.instance.as_u64_pair();
        let trace_id = event
            .trace
            .as_ref()
            .and_then(|b| std::str::from_utf8(b).ok())
            .map(str::to_owned)
            .unwrap_or_else(|| format!("{prefix:016x}{:016x}", event.id));
        let span_id = format!("{:016x}", (event.id ^ salt).max(1));
        let time = self.epoch_ns.saturating_add(event.offset_ns);
        let id = attribute("was.invocation.id", &event.id.to_string());
        match event.kind {
            Kind::Span {
                parent,
                elapsed_ns,
                execution_ns,
                deadline_missed,
                status,
            } => {
                let mut span = json!({
                    "traceId":trace_id, "spanId":span_id, "name":event.function.as_str(), "kind":1,
                    "startTimeUnixNano":time.to_string(),
                    "endTimeUnixNano":time.saturating_add(elapsed_ns).to_string(),
                    "status":{"code":if status == "ok" { 0 } else { 2 }},
                    "attributes":[id, attribute("was.status", status),
                        {"key":"was.execution_ns","value":{"intValue":execution_ns.to_string()}},
                        {"key":"was.deadline_missed","value":{"boolValue":deadline_missed}}]
                });
                if let Some(parent) = parent {
                    span["parentSpanId"] = Value::String(format!("{parent:016x}"));
                }
                span
            }
            Kind::Log(level) => json!({
                "traceId":trace_id, "spanId":span_id, "timeUnixNano":time.to_string(),
                "severityText":level,
                "severityNumber":match level {
                    "trace"=>1, "debug"=>5, "warn"=>13, "error"=>17, _=>9,
                },
                "body":{"stringValue":"[redacted]"},
                "attributes":[id,attribute("was.function", event.function.as_str())]
            }),
        }
    }

    fn payload(&self, signal: Signal, events: &[Event]) -> Vec<u8> {
        let records = events
            .iter()
            .filter(|e| signal.includes(e))
            .map(|e| self.record(e))
            .collect::<Vec<_>>();
        let scope = json!({"name":"was.worker"});
        let body = match signal {
            Signal::Spans => json!({"resourceSpans":[{"resource":self.resource,
                "scopeSpans":[{"scope":scope, "spans":records}]}]}),
            Signal::Logs => json!({"resourceLogs":[{"resource":self.resource,
                "scopeLogs":[{"scope":scope, "logRecords":records}]}]}),
        };
        serde_json::to_vec(&body).expect("serializable OTLP fields")
    }

    pub(super) async fn export(
        &mut self,
        signal: Signal,
        events: &[Event],
        count: usize,
    ) -> Result<usize, ()> {
        let body = self.payload(signal, events);
        let result = timeout(REQUEST_TIMEOUT, self.post(signal, body, count))
            .await
            .unwrap_or(Err(()));
        if result.is_err() {
            self.connection = None;
        }
        result
    }

    async fn post(&mut self, signal: Signal, data: Vec<u8>, count: usize) -> Result<usize, ()> {
        if self
            .connection
            .as_ref()
            .is_some_and(|c| c.sender.is_closed())
        {
            self.connection = None;
        }
        if self.connection.is_none() {
            let stream = TcpStream::connect(self.address).await.map_err(|_| ())?;
            let (sender, conn) = Builder::new()
                .max_buf_size(RESPONSE_LIMIT)
                .handshake(TokioIo::new(stream))
                .await
                .map_err(|_| ())?;
            let driver = tokio::spawn(async move {
                let _ = conn.await;
            });
            self.connection = Some(Connection { sender, driver });
        }
        let req = Request::post(signal.path())
            .header(header::HOST, self.address.to_string())
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(data))
            .map_err(|_| ())?;
        let sender = &mut self.connection.as_mut().ok_or(())?.sender;
        sender.ready().await.map_err(|_| ())?;
        let res = sender.send_request(req).await.map_err(|_| ())?;
        if res.status() != StatusCode::OK
            || !res
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.split(';').next())
                .is_some_and(|v| v.trim().eq_ignore_ascii_case("application/json"))
        {
            return Err(());
        }
        let response = to_bytes(Body::new(res.into_body()), RESPONSE_LIMIT)
            .await
            .map_err(|_| ())?;
        signal.rejected(&response, count)
    }
}

fn attribute(name: &str, value: &str) -> Value {
    json!({"key":name,"value":{"stringValue":value}})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partial_acceptance_never_counts_more_than_the_batch() {
        assert_eq!(Signal::Spans.rejected(b"{}", 4), Ok(0));
        assert_eq!(
            Signal::Spans.rejected(br#"{"partialSuccess":{"rejectedSpans":"2"}}"#, 4),
            Ok(2)
        );
        assert_eq!(
            Signal::Logs.rejected(br#"{"partialSuccess":{"rejectedLogRecords":1}}"#, 4),
            Ok(1)
        );
        for body in [
            "",
            "bad",
            "null",
            r#"{"partialSuccess":{"rejectedSpans":"5"}}"#,
            r#"{"partialSuccess":{"rejectedSpans":-1}}"#,
        ] {
            assert!(Signal::Spans.rejected(body.as_bytes(), 4).is_err());
        }
    }
}
