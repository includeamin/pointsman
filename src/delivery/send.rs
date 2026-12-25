//! One attempt to deliver an event over HTTP.

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::io;
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use http::header::{HeaderName, HeaderValue, CONTENT_TYPE, RETRY_AFTER};
use http::{HeaderMap, Method, Request, StatusCode};
use http_body_util::{BodyExt, Full, Limited};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioTimer};
use percent_encoding::{utf8_percent_encode, AsciiSet, CONTROLS};

use crate::binding::Mode;
use crate::config::{Destination, Retry};
use crate::record::Record;

pub(super) type HttpClient = Client<HttpsConnector<HttpConnector>, Full<Bytes>>;

/// What the HTTP binding says to encode in a header value: anything outside printable ASCII,
/// besides space, `"` and `%`.
const ENCODED: &AsciiSet = &CONTROLS.add(b' ').add(b'"').add(b'%');
/// The most a receiver can ask us to wait.
const MAX_RETRY_AFTER: Duration = Duration::from_secs(3600);
/// How much of a response is read to keep its connection usable.
const MAX_RESPONSE: usize = 64 * 1024;

pub(super) enum Outcome {
    Delivered,
    /// May succeed later.
    Failed {
        reason: String,
        retry_after: Option<Duration>,
    },
    /// Will not succeed however often it is tried.
    Rejected {
        reason: String,
    },
}

/// The client, and whether it has any certificates to trust. `needs_tls` makes having none an
/// error.
pub(super) fn client(needs_tls: bool) -> io::Result<(HttpClient, bool)> {
    // The system's certificates, so that an internal authority is trusted.
    let found = rustls_native_certs::load_native_certs();
    let mut roots = rustls::RootCertStore::empty();
    roots.add_parsable_certificates(found.certs);
    let trusts_any = !roots.is_empty();
    if needs_tls && !trusts_any {
        let problem = format!("no trusted certificates found: {:?}", found.errors);
        return Err(io::Error::other(problem));
    }
    // Deprecated by rustls for lacking post-quantum key exchange. Its replacement, aws-lc-rs,
    // is a large C library; worth revisiting.
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let tls = rustls::ClientConfig::builder_with_provider(provider.into())
        .with_safe_default_protocol_versions()
        .map_err(io::Error::other)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let mut connector = HttpConnector::new();
    connector.enforce_http(false);
    connector.set_nodelay(true);
    let connector = HttpsConnectorBuilder::new()
        .with_tls_config(tls)
        .https_or_http()
        .enable_http1()
        .wrap_connector(connector);
    let client = Client::builder(TokioExecutor::new())
        .pool_timer(TokioTimer::new())
        .build(connector);
    Ok((client, trusts_any))
}

/// The request for an event, in the content mode it arrived in.
fn request(destination: &Destination, record: Record) -> Result<Request<Full<Bytes>>, String> {
    let value = |name: &str, value: &str| {
        HeaderValue::from_str(value).map_err(|_| format!("`{name}` cannot be sent in a header"))
    };
    let mut headers = HeaderMap::new();
    match record.mode {
        Mode::Structured => {
            let json = HeaderValue::from_static("application/cloudevents+json");
            headers.insert(CONTENT_TYPE, json);
        }
        Mode::Binary => {
            for (name, text) in &record.attributes {
                if name == "datacontenttype" {
                    headers.insert(CONTENT_TYPE, value(name, text)?);
                    continue;
                }
                let header = HeaderName::try_from(format!("ce-{name}"))
                    .map_err(|_| format!("`{name}` cannot be a header"))?;
                let text = utf8_percent_encode(text, ENCODED).to_string();
                headers.insert(header, value(name, &text)?);
            }
        }
    }
    for (name, text) in &record.trace {
        let header = HeaderName::try_from(name).map_err(|_| format!("bad header `{name}`"))?;
        headers.insert(header, value(name, text)?);
    }
    for (name, text) in &destination.headers {
        let header = HeaderName::try_from(name).map_err(|_| format!("bad header `{name}`"))?;
        headers.insert(header, value(name, text)?);
    }
    let mut request = Request::new(Full::new(Bytes::from(record.body)));
    *request.method_mut() = Method::POST;
    *request.uri_mut() = destination.url.clone();
    *request.headers_mut() = headers;
    Ok(request)
}

pub(super) async fn send(client: &HttpClient, to: &Destination, record: Record) -> Outcome {
    let request = match request(to, record) {
        Ok(request) => request,
        Err(reason) => return Outcome::Rejected { reason },
    };
    let failed = |reason| Outcome::Failed {
        reason,
        retry_after: None,
    };
    let response = match tokio::time::timeout(to.timeout, client.request(request)).await {
        Err(_) => return failed("timed out".into()),
        Ok(Err(problem)) => return failed(describe(&problem)),
        Ok(Ok(response)) => response,
    };
    let status = response.status();
    let retry_after = response
        .headers()
        .get(RETRY_AFTER)
        .and_then(|v| parse_retry_after(v.to_str().ok()?));
    // The status decides; the body is read only so that the connection can be reused.
    let body = Limited::new(response.into_body(), MAX_RESPONSE).collect();
    let _ = tokio::time::timeout(to.timeout, body).await;

    let reason = format!("status {}", status.as_u16());
    if status.is_success() {
        Outcome::Delivered
    } else if status.is_server_error()
        || status == StatusCode::REQUEST_TIMEOUT
        || status == StatusCode::TOO_MANY_REQUESTS
    {
        Outcome::Failed {
            reason,
            retry_after,
        }
    } else {
        Outcome::Rejected { reason }
    }
}

/// An error with its causes, which say what actually went wrong.
fn describe(problem: &dyn std::error::Error) -> String {
    let mut text = problem.to_string();
    let mut cause = problem.source();
    while let Some(next) = cause {
        text = format!("{text}: {next}");
        cause = next.source();
    }
    text
}

/// Seconds, or a date to wait until.
fn parse_retry_after(value: &str) -> Option<Duration> {
    let value = value.trim();
    if let Ok(seconds) = value.parse() {
        return Some(Duration::from_secs(seconds));
    }
    let until = httpdate::parse_http_date(value).ok()?;
    until.duration_since(SystemTime::now()).ok()
}

/// How long to wait after `attempts` tries: doubling, with jitter so that events that failed
/// together do not all return together.
pub(super) fn wait(retry: Retry, attempts: u32, retry_after: Option<Duration>) -> Duration {
    let doubled = 1u32.checked_shl(attempts.saturating_sub(1));
    let longest = retry
        .backoff
        .checked_mul(doubled.unwrap_or(u32::MAX))
        .map_or(retry.max_backoff, |wait| wait.min(retry.max_backoff));
    let half = longest / 2;
    let random = RandomState::new().hash_one(attempts);
    let spread = u64::try_from(half.as_nanos()).unwrap_or(u64::MAX - 1);
    let jittered = half + Duration::from_nanos(random % (spread + 1));
    retry_after.map_or(jittered, |asked| jittered.max(asked.min(MAX_RETRY_AFTER)))
}
