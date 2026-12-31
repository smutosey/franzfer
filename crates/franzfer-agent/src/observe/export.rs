//! OTLP/HTTP JSON to a local collector. Fixed capacity and bounded requests.
//! Delivery never waits for the collector, including while it is unavailable.
use super::{DROPPED, EXPORTED, Identity};
use anyhow::{Result, ensure};
use axum::body::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{Request, StatusCode, client::conn::http1};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;
use tokio::{
    net::TcpStream,
    sync::{mpsc, oneshot},
    time::timeout,
};

const CAPACITY: usize = 256;
const BATCH: usize = 32;
static SEQ: AtomicU64 = AtomicU64::new(0);

pub(super) struct Span {
    pub id: [u8; 16],
    pub ts: u64,
    pub event: &'static str,
    pub detail: Option<String>,
    pub size: Option<u64>,
    pub elapsed: Duration,
    pub failed: bool,
}

pub(super) enum Message {
    Span(Span),
    Flush(oneshot::Sender<()>),
}

pub(super) fn sample(id: &[u8; 16], rate: u16) -> bool {
    *id != [0; 16] && (u16::from_be_bytes([id[0], id[1]]) % 1000) < rate
}

fn attribute(key: &str, value: &str) -> Value {
    json!({"key":key,"value":{"stringValue":value}})
}
fn resource(i: &Identity) -> Value {
    json!({"attributes":[
        attribute("service.name","franzfer"),
        attribute("service.version",env!("CARGO_PKG_VERSION")),
        attribute("service.instance.id",&i.node),
        attribute("franzfer.cluster",&i.cluster),
        attribute("franzfer.route",&i.route),
        attribute("franzfer.role",i.role),
        attribute("franzfer.sender",&i.sender),
        attribute("franzfer.recipient",&i.recipient)
    ]})
}
impl Span {
    fn encode(&self) -> Value {
        // Transfer identity crosses all processes in the existing wire protocol.
        // Do not infer a parent span or a network duration from wall clock skew.
        let mut hash = Sha256::new();
        hash.update(self.id);
        hash.update(self.ts.to_be_bytes());
        hash.update(SEQ.fetch_add(1, Relaxed).to_be_bytes());
        hash.update(self.event);
        let digest = hash.finalize();
        let mut attributes = vec![attribute("franzfer.transfer_id", &hex::encode(self.id))];
        if let Some(size) = self.size {
            attributes.push(json!({"key":"franzfer.bytes","value":{"intValue":size.to_string()}}));
        }
        if let Some(detail) = &self.detail {
            attributes.push(attribute("franzfer.detail", detail));
        }
        let start = self.ts.saturating_sub(self.elapsed.as_nanos() as u64);
        json!({"traceId":hex::encode(self.id),"spanId":hex::encode(&digest[..8]),"flags":1,
            "name":format!("franzfer.{}",self.event),"kind":1,
            "startTimeUnixNano":start.to_string(),"endTimeUnixNano":self.ts.to_string(),
            "status":{"code":if self.failed { 2 } else { 0 }},
            "attributes":attributes})
    }
}
fn encode(resource: &Value, batch: &[Span]) -> Vec<u8> {
    json!({"resourceSpans":[{"resource":resource,
        "scopeSpans":[{"scope":{"name":"franzfer.transfer"},
            "spans":batch.iter().map(Span::encode).collect::<Vec<_>>()}]}]})
    .to_string()
    .into_bytes()
}
pub(super) async fn flush(tx: &mpsc::Sender<Message>) -> bool {
    let (ack, done) = oneshot::channel();
    timeout(Duration::from_secs(2), async {
        tx.send(Message::Flush(ack)).await.is_ok() && done.await.is_ok()
    })
    .await
    .unwrap_or(false)
}

pub(super) fn start(addr: SocketAddr, i: &Identity) -> mpsc::Sender<Message> {
    let (tx, mut rx) = mpsc::channel(CAPACITY);
    let identity = resource(i);
    tokio::spawn(async move {
        let mut messages = Vec::with_capacity(BATCH);
        let mut batch = Vec::with_capacity(BATCH);
        let mut waiting = Vec::new();
        while rx.recv_many(&mut messages, BATCH).await != 0 {
            for message in messages.drain(..) {
                match message {
                    Message::Span(span) => batch.push(span),
                    Message::Flush(ack) => waiting.push(ack),
                }
            }
            let count = batch.len() as u64;
            if count > 0 {
                let response = timeout(
                    Duration::from_secs(2),
                    post(addr, encode(&identity, &batch)),
                )
                .await;
                let rejected = match response {
                    Ok(Ok(n)) => n.min(count),
                    _ => count,
                };
                DROPPED.fetch_add(rejected, Relaxed);
                EXPORTED.fetch_add(count - rejected, Relaxed);
                batch.clear();
            }
            for ack in waiting.drain(..) {
                let _ = ack.send(());
            }
        }
    });
    tx
}
async fn post(addr: SocketAddr, body: Vec<u8>) -> Result<u64> {
    let socket = TcpStream::connect(addr).await?;
    let (mut client, connection) = http1::Builder::new()
        .max_buf_size(16384)
        .handshake(TokioIo::new(socket))
        .await?;
    let request = Request::post("/v1/traces")
        .header("Host", addr.to_string())
        .header("Connection", "close")
        .header("Content-Type", "application/json")
        .body(Full::new(Bytes::from(body)))?;
    let reply = async move {
        let res = client.send_request(request).await?;
        ensure!(
            res.status() == StatusCode::OK,
            "trace collector rejected batch"
        );
        let body = Limited::new(res.into_body(), 8192)
            .collect()
            .await
            .map_err(|_| anyhow::anyhow!("invalid collector response"))?
            .to_bytes();
        let response: Value = serde_json::from_slice(&body)?;
        let n = response.pointer("/partialSuccess/rejectedSpans");
        Ok(match n {
            None => 0,
            Some(Value::String(s)) => s.parse()?,
            Some(v) => v
                .as_u64()
                .ok_or_else(|| anyhow::anyhow!("invalid rejectedSpans"))?,
        })
    };
    tokio::pin!(reply);
    // Keep connection and response in the same cancellation scope.
    tokio::select! {
        result=&mut reply=>result,
        done=connection=>{done?;reply.await},
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn sample_boundaries_and_shared_trace() {
        let id = [1; 16];
        assert!(!sample(&id, 0));
        assert!(!sample(&[0; 16], 1000));
        assert!(sample(&id, 1000));
        let span = Span {
            id,
            ts: 123,
            event: "published",
            size: Some(1024),
            detail: None,
            elapsed: Duration::ZERO,
            failed: false,
        };
        let data: Value = serde_json::from_slice(&encode(&json!({}), &[span])).unwrap();
        let out = &data["resourceSpans"][0]["scopeSpans"][0]["spans"][0];
        assert_eq!(out["name"], "franzfer.published");
        assert_eq!(out["traceId"], hex::encode(id));
        assert_eq!(out["spanId"].as_str().unwrap().len(), 16);
        assert_eq!(out["startTimeUnixNano"], "123");
    }
    #[tokio::test]
    async fn local_http_recognizes_partial_rejection() -> Result<()> {
        use axum::{Router, routing::post as route};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let app = Router::new().route(
            "/v1/traces",
            route(|| async { r#"{"partialSuccess":{"rejectedSpans":"2"}}"# }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let rejected = timeout(Duration::from_secs(3), post(addr, b"{}".to_vec())).await??;
        assert_eq!(rejected, 2);
        server.abort();
        Ok(())
    }

    #[tokio::test]
    async fn flush_follows_the_last_post_and_retains_failure_duration() -> Result<()> {
        use axum::{Router, routing::post as route};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (seen, mut received) = mpsc::channel(1);
        let app = Router::new().route(
            "/v1/traces",
            route(move |body: Bytes| async move {
                seen.send(body).await.unwrap();
                "{}"
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let c = toml::from_str(include_str!("../../../../deploy/examples/franzfer.toml"))?;
        let tx = start(addr, &Identity::new(&c));
        let span = Span {
            id: [4; 16],
            ts: 160,
            elapsed: Duration::from_nanos(60),
            event: "s3_download",
            size: Some(33),
            failed: true,
            detail: Some("object".into()),
        };
        assert!(tx.try_send(Message::Span(span)).is_ok());
        assert!(flush(&tx).await);
        let body: Value = serde_json::from_slice(&received.try_recv()?)?;
        let event = &body["resourceSpans"][0]["scopeSpans"][0]["spans"][0];
        assert_eq!(event["status"]["code"], 2);
        assert_eq!(event["name"], "franzfer.s3_download");
        assert_eq!(event["traceId"], hex::encode([4; 16]));
        assert_eq!(event["startTimeUnixNano"], "100");
        assert_eq!(event["endTimeUnixNano"], "160");
        server.abort();
        Ok(())
    }

    #[tokio::test]
    async fn flush_detects_closed_exporter() {
        let (tx, rx) = mpsc::channel(1);
        drop(rx);
        assert!(!flush(&tx).await);
    }
}
