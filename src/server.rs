//! The HTTP server that accepts events.

use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http::header::{
    ALLOW, AUTHORIZATION, CONNECTION, CONTENT_LENGTH, CONTENT_TYPE, WWW_AUTHENTICATE,
};
use http::{HeaderMap, HeaderName, Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Semaphore};

use crate::binding;
use crate::config::Config;
use crate::live::Live;
use crate::log::{AppendError, Log};
use crate::metrics;
use crate::record::Record;
use crate::route;

/// Where events are posted.
const PATH: &str = "/events";
/// Further connections wait to be accepted.
const MAX_CONNECTIONS: usize = 4096;
const HEADER_TIMEOUT: Duration = Duration::from_secs(10);
/// Bounds the request line and headers.
const MAX_HEAD: usize = 64 * 1024;

pub struct Server {
    /// How long a client may take to send a body.
    pub body_timeout: Duration,
    listener: TcpListener,
    state: State,
}

#[derive(Clone)]
struct State {
    config: Arc<Live<Config>>,
    log: Arc<Log>,
}

impl Server {
    pub async fn bind(config: Arc<Live<Config>>, log: Arc<Log>) -> io::Result<Self> {
        let listener = TcpListener::bind(config.get().server.listen).await?;
        Ok(Self {
            body_timeout: Duration::from_secs(30),
            listener,
            state: State { config, log },
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Accepts connections until the task is dropped.
    pub async fn run(self) {
        self.run_until(std::future::pending()).await;
    }

    /// Accepts connections until `stop` completes, then returns once the requests already in
    /// progress have been answered.
    pub async fn run_until(self, stop: impl Future<Output = ()>) {
        let free = Arc::new(Semaphore::new(MAX_CONNECTIONS));
        let (stopping, stopped) = watch::channel(false);
        let mut stop = std::pin::pin!(stop);
        loop {
            let accepted = async {
                let permit = free.clone().acquire_owned().await;
                (permit, self.listener.accept().await)
            };
            let (permit, accepted) = tokio::select! {
                accepted = accepted => accepted,
                () = &mut stop => break,
            };
            match accepted {
                Ok((stream, _)) => {
                    let state = self.state.clone();
                    let connection = serve(stream, state, self.body_timeout, stopped.clone());
                    tokio::spawn(async move {
                        connection.await;
                        drop(permit);
                    });
                }
                // Such as running out of file descriptors, which may pass.
                Err(problem) => {
                    eprintln!("warning: cannot accept a connection: {problem}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
        // Closed first, so that new clients are refused rather than left waiting.
        drop(self.listener);
        let _ = stopping.send(true);
        let all = u32::try_from(MAX_CONNECTIONS).expect("a small number");
        let _ = free.acquire_many(all).await;
    }
}

async fn serve(
    stream: TcpStream,
    state: State,
    body_timeout: Duration,
    mut stopping: watch::Receiver<bool>,
) {
    let service = service_fn(move |request| {
        let state = state.clone();
        async move { Ok::<_, Infallible>(respond(state, body_timeout, request).await) }
    });
    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_TIMEOUT)
        .max_buf_size(MAX_HEAD);
    let mut connection = std::pin::pin!(builder.serve_connection(TokioIo::new(stream), service));
    // An error here is the client going away or not speaking HTTP.
    tokio::select! {
        _ = connection.as_mut() => {}
        _ = stopping.changed() => {
            connection.as_mut().graceful_shutdown();
            let _ = connection.await;
        }
    }
}

async fn respond(
    state: State,
    body_timeout: Duration,
    request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let path = request.uri().path();
    if matches!(path, "/healthz" | "/readyz" | "/metrics") {
        if request.method() != Method::GET {
            let response = answer(StatusCode::METHOD_NOT_ALLOWED, "only GET is served");
            return with(response, ALLOW, "GET");
        }
        return match path {
            "/healthz" => answer(StatusCode::OK, "ok"),
            "/readyz" => readiness(&state),
            _ => {
                let text = state.log.metrics().render(gauges(&state));
                let response = answer(StatusCode::OK, &text);
                with(response, CONTENT_TYPE, "text/plain; version=0.0.4")
            }
        };
    }
    let posting = path == PATH;
    let log = state.log.clone();
    let response = handle(state, body_timeout, request).await;
    if posting {
        let status = format!("status=\"{}\"", response.status().as_u16());
        log.metrics().add(metrics::INGEST, &status, 1);
    }
    response
}

/// Not ready when there may be no room for the next event.
fn readiness(state: &State) -> Response<Full<Bytes>> {
    let largest = state.config.get().server.max_event_size;
    if state.log.used_bytes().saturating_add(largest) > state.log.max_disk() {
        return answer(StatusCode::SERVICE_UNAVAILABLE, "the disk limit is reached");
    }
    answer(StatusCode::OK, "ok")
}

fn gauges(state: &State) -> Vec<(&'static str, String, u64)> {
    let log = &state.log;
    let mut gauges = vec![
        (metrics::DISK_USED, String::new(), log.used_bytes()),
        (metrics::DISK_LIMIT, String::new(), log.max_disk()),
    ];
    let next = log.next_offset();
    for name in state.config.get().destinations.keys() {
        let unread = next.saturating_sub(log.cursor(name).unwrap_or(0));
        gauges.push((metrics::UNREAD, metrics::destination(name), unread));
    }
    gauges
}

async fn handle(
    state: State,
    body_timeout: Duration,
    request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    if request.uri().path() != PATH {
        return answer(StatusCode::NOT_FOUND, "post events to /events");
    }
    if request.method() != Method::POST {
        let response = answer(StatusCode::METHOD_NOT_ALLOWED, "only POST is served");
        return with(response, ALLOW, "POST");
    }
    // Held while the request is read, so that a reload does not change its limits half way.
    let config = state.config.get();
    let (head, body) = request.into_parts();
    if let Some(token) = &config.server.bearer_token {
        if !carries(&head.headers, token) {
            let response = answer(StatusCode::UNAUTHORIZED, "a valid bearer token is needed");
            return with(response, WWW_AUTHENTICATE, "Bearer");
        }
    }

    let limit = config.server.max_event_size;
    let too_large = || {
        let response = answer(StatusCode::PAYLOAD_TOO_LARGE, "the event is too large");
        with(response, CONNECTION, "close")
    };
    let declared = head.headers.get(CONTENT_LENGTH);
    let declared = declared.and_then(|v| v.to_str().ok()?.parse::<u64>().ok());
    if declared.is_some_and(|length| length > limit) {
        return too_large();
    }
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let body = Limited::new(body, limit).collect();
    let body = match tokio::time::timeout(body_timeout, body).await {
        Ok(Ok(body)) => body.to_bytes().to_vec(),
        Ok(Err(problem)) if problem.is::<LengthLimitError>() => return too_large(),
        Ok(Err(_)) => return answer(StatusCode::BAD_REQUEST, "the body could not be read"),
        Err(_) => {
            let response = answer(StatusCode::REQUEST_TIMEOUT, "the body took too long");
            return with(response, CONNECTION, "close");
        }
    };

    let trace = ["traceparent", "tracestate"]
        .into_iter()
        .filter_map(|name| {
            let value = head.headers.get(name)?.to_str().ok()?;
            Some((name.to_string(), value.to_string()))
        })
        .collect();
    let event = match binding::parse(&head.headers, body) {
        Ok(event) => event,
        Err(problem) => return answer(StatusCode::BAD_REQUEST, &problem),
    };
    // Routed by the config of this moment, which stays current until the record is queued: a
    // reload that has replaced it can then count on no more records following the old routes.
    let queued = state.config.with(|config| {
        let to = route::destinations(&config.routes, &event.attributes);
        if to.is_empty() {
            return None;
        }
        let record = Record {
            to: to.into_iter().map(String::from).collect(),
            mode: event.mode,
            attributes: event.attributes.all().clone(),
            body: event.body,
            trace,
        };
        Some(state.log.append(record.encode()))
    });
    let Some(queued) = queued else {
        return answer(
            StatusCode::UNPROCESSABLE_ENTITY,
            "no route matches the event",
        );
    };
    let stored = match queued {
        Ok(pending) => pending.stored().await,
        Err(problem) => Err(problem),
    };
    match stored {
        Ok(_) => answer(StatusCode::ACCEPTED, ""),
        Err(problem @ AppendError::Busy) => {
            answer(StatusCode::TOO_MANY_REQUESTS, &problem.to_string())
        }
        Err(problem @ (AppendError::Full | AppendError::Stopped)) => {
            answer(StatusCode::SERVICE_UNAVAILABLE, &problem.to_string())
        }
    }
}

/// Whether the request holds `Authorization: Bearer <token>`.
fn carries(headers: &HeaderMap, token: &str) -> bool {
    let value = headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok());
    let Some((scheme, given)) = value.and_then(|v| v.split_once(' ')) else {
        return false;
    };
    // Every byte is compared, so timing does not show how much of a guess was right.
    let differences = given
        .bytes()
        .zip(token.bytes())
        .fold(0, |all, (a, b)| all | (a ^ b));
    scheme.eq_ignore_ascii_case("bearer") && given.len() == token.len() && differences == 0
}

fn answer(status: StatusCode, text: &str) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::copy_from_slice(text.as_bytes())));
    *response.status_mut() = status;
    response
}

fn with(
    mut response: Response<Full<Bytes>>,
    name: HeaderName,
    value: &'static str,
) -> Response<Full<Bytes>> {
    response
        .headers_mut()
        .insert(name, http::HeaderValue::from_static(value));
    response
}
