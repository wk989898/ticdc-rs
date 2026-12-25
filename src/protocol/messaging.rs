//! Capture-to-capture message loss. Public HTTP, PD, etcd and local delivery
//! are outside the message center. Commands retain their fenced request while
//! retrying; event streams use their own sequence and replay protocol.
use anyhow::{Context, Result};
use axum::{
    body::Body,
    extract::{Request, State},
    middleware::Next,
    response::Response,
};
use serde::de::DeserializeOwned;
use std::time::Duration;

#[path = "messaging/frames.rs"]
mod frames;
pub(crate) use frames::FrameDecoder;

pub(crate) const SENDER: &str = "x-ticdc-rs-message-sender";
const POINT: &str = "ticdc-rs/messaging/InjectDropRemoteMessage";
const RETRY: Duration = Duration::from_millis(200);
const ACK_WAIT: Duration = Duration::from_secs(3);
const SMALL_ACK_WAIT: Duration = Duration::from_millis(500);
const REDO_ACK_WAIT: Duration = Duration::from_millis(250);

pub(crate) async fn dropped(local: &str, remote: &str, stream: &str, topic: &str) -> bool {
    dropped_with(
        local,
        remote,
        stream,
        topic,
        crate::failpoints::active(POINT),
    )
    .await
}
async fn dropped_with(
    local: &str,
    remote: &str,
    stream: &str,
    topic: &str,
    injection: impl std::future::Future<Output = bool>,
) -> bool {
    if local.is_empty() || remote.is_empty() || local == remote || !injection.await {
        return false;
    }
    log::info!("Inject Drop Remote Message localID={local} remoteID={remote} streamType={stream} topic={topic}");
    true
}

pub(crate) async fn request(
    request: reqwest::RequestBuilder,
    authority: &crate::presence::Authority,
    target: &str,
    topic: &str,
) -> Result<reqwest::RequestBuilder> {
    tokio::time::timeout(ACK_WAIT, async {
        while dropped(&authority.local_capture_id, target, "command", topic).await {
            authority.check().await?;
            tokio::time::sleep(RETRY).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await
    .map_err(|_| LostReply)??;
    Ok(request.header(SENDER, &authority.local_capture_id))
}

/// Idempotent control commands can be resent with their original
/// epoch/round after an acknowledgement disappears. Streaming data requests
/// instead retain their source input and use the caller's durable recovery.
pub(crate) async fn command(
    request: reqwest::RequestBuilder,
    authority: &crate::presence::Authority,
    target: &str,
    topic: &str,
) -> Result<Reply> {
    command_with_wait(request, authority, target, topic, ACK_WAIT, 2).await
}

/// Brief acknowledgements for idempotent commands use a short body deadline.
/// Four bounded attempts retain the original request and recheck authority
/// after a lost reply.
pub(crate) async fn command_small(
    request: reqwest::RequestBuilder,
    authority: &crate::presence::Authority,
    target: &str,
    topic: &str,
) -> Result<Reply> {
    command_with_wait(request, authority, target, topic, REDO_ACK_WAIT, 4).await
}

async fn command_with_wait(
    request: reqwest::RequestBuilder,
    authority: &crate::presence::Authority,
    target: &str,
    topic: &str,
    wait: Duration,
    attempts: usize,
) -> Result<Reply> {
    for attempt in 0..attempts {
        let outgoing = request
            .try_clone()
            .context("peer command body cannot be replayed")?;
        let response = self::request(outgoing, authority, target, topic)
            .await?
            .send()
            .await?;
        match Reply::read_with_wait(response, wait).await {
            Err(error) if error.is::<LostReply>() && attempt + 1 < attempts => {
                authority.check().await?;
                log::info!(
                    "retry peer command acknowledgement target={target} topic={topic} attempt={}",
                    attempt + 1
                );
            }
            reply => return reply,
        }
    }
    unreachable!()
}

/// A lost reply leaves the RPC's HTTP stream open, just like an established
/// message-center connection with no application acknowledgement. Its body
/// owns no task and disappears when the caller cancels the request.
pub(crate) async fn reply(State(local): State<String>, request: Request, next: Next) -> Response {
    let sender = request
        .headers()
        .get(SENDER)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let topic = request.uri().path().to_owned();
    let mut response = next.run(request).await;
    let json = response
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .is_some_and(|h| h == "application/json");
    if json && dropped(&local, &sender, "command", &format!("{topic}/reply")).await {
        response
            .headers_mut()
            .remove(axum::http::header::CONTENT_LENGTH);
        *response.body_mut() = Body::from_stream(tokio_stream::pending::<
            Result<axum::body::Bytes, std::io::Error>,
        >());
    }
    response
}

#[derive(Debug)]
pub(crate) struct LostReply;
impl std::fmt::Display for LostReply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("peer acknowledgement timed out")
    }
}
impl std::error::Error for LostReply {}

pub(crate) struct Reply {
    status: reqwest::StatusCode,
    bytes: axum::body::Bytes,
}
impl Reply {
    /// Start the acknowledgement deadline after headers arrive. A slow SQL
    /// handler can run until cancellation without inheriting this deadline.
    pub(crate) async fn read(response: reqwest::Response) -> Result<Self> {
        Self::read_with_wait(response, ACK_WAIT).await
    }
    /// MQ acknowledgements contain only a small completion record. This
    /// deadline still starts after its potentially slow broker/SQL handler.
    pub(crate) async fn read_small(response: reqwest::Response) -> Result<Self> {
        Self::read_with_wait(response, SMALL_ACK_WAIT).await
    }
    /// Redo replies contain receipts, revisions or bounded replay membership.
    /// Their body deadline begins after persistence or SQL execution and headers.
    pub(crate) async fn read_redo(response: reqwest::Response) -> Result<Self> {
        Self::read_with_wait(response, REDO_ACK_WAIT).await
    }
    async fn read_with_wait(response: reqwest::Response, wait: Duration) -> Result<Self> {
        let status = response.status();
        let bytes = tokio::time::timeout(wait, response.bytes())
            .await
            .map_err(|_| LostReply)??;
        Ok(Self { status, bytes })
    }
    pub(crate) fn status(&self) -> reqwest::StatusCode {
        self.status
    }
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub(crate) fn text(&self) -> String {
        String::from_utf8_lossy(&self.bytes).into_owned()
    }
    pub(crate) fn json<T: DeserializeOwned>(&self) -> Result<T> {
        serde_json::from_slice(&self.bytes).context("decode peer acknowledgement")
    }
    pub(crate) fn error_for_status(self) -> Result<Self> {
        anyhow::ensure!(self.status.is_success(), "peer returned {}", self.status);
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn local_delivery_does_not_consume_a_remote_loss_injection() {
        for (local, remote) in [("a", "a"), ("", "a"), ("a", "")] {
            assert!(
                !dropped_with(local, remote, "event", "test", async {
                    panic!("local delivery consumed remote injection")
                })
                .await
            );
        }
        assert!(dropped_with("a", "b", "event", "test", async { true }).await);
        assert!(!dropped_with("a", "b", "command", "test", async { false }).await);
    }

    #[tokio::test]
    async fn missing_acknowledgement_times_out_and_cancellation_releases_its_body() {
        use axum::{routing::get, Router};
        use std::sync::{Arc, Mutex};
        let (sender, receiver) =
            tokio::sync::mpsc::channel::<Result<axum::body::Bytes, std::io::Error>>(1);
        let receiver = Arc::new(Mutex::new(Some(receiver)));
        let app =
            Router::new().route(
                "/",
                get(move || {
                    let receiver = receiver.lock().unwrap().take().unwrap();
                    async move {
                        Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(receiver))
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let response = tokio::time::timeout(
            Duration::from_secs(5),
            reqwest::get(format!("http://{address}/")),
        )
        .await
        .unwrap()
        .unwrap();
        let error = Reply::read(response).await.err().unwrap();
        assert!(error.is::<LostReply>(), "{error:#}");
        tokio::time::timeout(Duration::from_secs(2), sender.closed())
            .await
            .unwrap();
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn small_write_ack_waits_expire_after_headers_without_limiting_a_slow_handler() {
        use axum::{routing::get, Json, Router};
        let app = Router::new()
            .route(
                "/missing",
                get(|| async {
                    Body::from_stream(tokio_stream::pending::<
                        Result<axum::body::Bytes, std::io::Error>,
                    >())
                }),
            )
            .route(
                "/slow",
                get(|| async {
                    tokio::time::sleep(Duration::from_millis(650)).await;
                    Json(serde_json::json!({"committed":true}))
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        for redo in [false, true] {
            let response = reqwest::get(format!("http://{address}/missing"))
                .await
                .unwrap();
            let started = std::time::Instant::now();
            let reply = if redo {
                Reply::read_redo(response).await
            } else {
                Reply::read_small(response).await
            };
            let error = reply.err().unwrap();
            assert!(error.is::<LostReply>());
            assert!(started.elapsed() < if redo { SMALL_ACK_WAIT } else { ACK_WAIT });
            let started = std::time::Instant::now();
            let response = reqwest::get(format!("http://{address}/slow"))
                .await
                .unwrap();
            assert!(started.elapsed() >= Duration::from_millis(650));
            let reply = if redo {
                Reply::read_redo(response).await
            } else {
                Reply::read_small(response).await
            };
            assert_eq!(
                reply.unwrap().json::<serde_json::Value>().unwrap()["committed"],
                true
            );
        }
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn acknowledgement_deadline_does_not_limit_the_sql_handler_before_headers() {
        use axum::{routing::get, Json, Router};
        let app = Router::new().route(
            "/",
            get(|| async {
                tokio::time::sleep(ACK_WAIT + Duration::from_millis(20)).await;
                Json(serde_json::json!({"committed":true}))
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let started = std::time::Instant::now();
        let response = reqwest::get(format!("http://{address}/")).await.unwrap();
        assert!(started.elapsed() >= ACK_WAIT);
        let reply = Reply::read(response).await.unwrap();
        assert_eq!(
            reply.json::<serde_json::Value>().unwrap()["committed"],
            true
        );
        server.abort();
        let _ = server.await;
    }
}
