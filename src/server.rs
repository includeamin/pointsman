//! The HTTP server that accepts events.

use std::convert::Infallible;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http::header::{ALLOW, AUTHORIZATION, CONNECTION, CONTENT_LENGTH, WWW_AUTHENTICATE};
use http::{HeaderMap, HeaderName, Method, Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

use crate::binding;
use crate::config::Config;
use crate::live::Live;
use crate::log::{AppendError, Log};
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
        let free = Arc::new(Semaphore::new(MAX_CONNECTIONS));
        loop {
            let permit = free.clone().acquire_owned().await;
            match self.listener.accept().await {
                Ok((stream, _)) => {
                    let connection = serve(stream, self.state.clone(), self.body_timeout);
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
    }
}

async fn serve(stream: TcpStream, state: State, body_timeout: Duration) {
    let service = service_fn(move |request| {
        let state = state.clone();
        async move { Ok::<_, Infallible>(handle(state, body_timeout, request).await) }
    });
    // An error here is the client going away or not speaking HTTP.
    let _ = http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_TIMEOUT)
        .max_buf_size(MAX_HEAD)
        .serve_connection(TokioIo::new(stream), service)
        .await;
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
