use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::prelude::{Engine, BASE64_STANDARD};
use pointsman::binding::Mode;
use pointsman::config::load;
use pointsman::delivery;
use pointsman::live::Live;
use pointsman::log::{AppendError, Log, Options};
use pointsman::record::Record;
use tempfile::TempDir;

// A receiver that records what it gets and answers as told.

#[derive(Debug, Clone)]
struct Received {
    at: Instant,
    head: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

#[derive(Default)]
struct Reply {
    status: u16,
    headers: String,
    delay: Duration,
}

fn status(status: u16) -> Reply {
    Reply {
        status,
        ..Reply::default()
    }
}

struct Receiver {
    address: SocketAddr,
    requests: Arc<Mutex<Vec<Received>>>,
    most_at_once: Arc<AtomicUsize>,
}

impl Receiver {
    /// `reply` is given the number of the request, from 1, and the request.
    fn at(
        address: &str,
        reply: impl Fn(usize, &Received) -> Reply + Send + Sync + 'static,
    ) -> Self {
        let listener = TcpListener::bind(address).unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let most_at_once = Arc::new(AtomicUsize::new(0));
        let busy = Arc::new(AtomicUsize::new(0));
        let reply = Arc::new(reply);
        let (log, most) = (requests.clone(), most_at_once.clone());
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = BufReader::new(stream.unwrap());
                let (log, most, busy, reply) =
                    (log.clone(), most.clone(), busy.clone(), reply.clone());
                std::thread::spawn(move || {
                    while let Some(request) = read(&mut stream) {
                        most.fetch_max(busy.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                        let number = {
                            let mut log = log.lock().unwrap();
                            log.push(request.clone());
                            log.len()
                        };
                        let reply = reply(number, &request);
                        std::thread::sleep(reply.delay);
                        busy.fetch_sub(1, Ordering::SeqCst);
                        let answer = format!(
                            "HTTP/1.1 {} X\r\ncontent-length: 0\r\n{}\r\n",
                            reply.status, reply.headers
                        );
                        if stream.get_mut().write_all(answer.as_bytes()).is_err() {
                            break;
                        }
                    }
                });
            }
        });
        Self {
            address,
            requests,
            most_at_once,
        }
    }

    fn new(reply: impl Fn(usize, &Received) -> Reply + Send + Sync + 'static) -> Self {
        Self::at("127.0.0.1:0", reply)
    }

    fn ok() -> Self {
        Self::new(|_, _| status(200))
    }

    fn url(&self) -> String {
        format!("http://{}/in", self.address)
    }

    fn requests(&self) -> Vec<Received> {
        self.requests.lock().unwrap().clone()
    }

    fn bodies(&self) -> Vec<String> {
        let mut bodies: Vec<String> = self
            .requests()
            .iter()
            .map(|r| String::from_utf8_lossy(&r.body).into_owned())
            .collect();
        bodies.sort();
        bodies
    }
}

fn read(stream: &mut impl BufRead) -> Option<Received> {
    let mut head = String::new();
    stream.read_line(&mut head).ok().filter(|&n| n > 0)?;
    let mut headers = BTreeMap::new();
    loop {
        let mut line = String::new();
        stream.read_line(&mut line).ok().filter(|&n| n > 0)?;
        let Some((name, value)) = line.trim_end().split_once(": ") else {
            break;
        };
        headers.insert(name.to_ascii_lowercase(), value.to_string());
    }
    let length = headers.get("content-length");
    let mut body = vec![0; length.map_or(0, |l| l.parse().unwrap())];
    stream.read_exact(&mut body).ok()?;
    Some(Received {
        at: Instant::now(),
        head: head.trim_end().to_string(),
        headers,
        body,
    })
}

// pointsman without its HTTP server: records go straight into the log.

struct Gateway {
    runtime: tokio::runtime::Runtime,
    log: Arc<Log>,
}

const FAST: &str = "retry: { max_attempts: 50, backoff: 10ms, max_backoff: 50ms }, timeout: 2s";

/// `destinations` are (name, extra settings in YAML, url).
fn yaml(dir: &Path, max_disk: &str, destinations: &[(&str, &str, String)]) -> String {
    let mut yaml = format!(
        "storage: {{ path: '{}', max_disk: {max_disk} }}\ndestinations:\n",
        dir.display()
    );
    for (name, settings, url) in destinations {
        yaml += &format!("  {name}: {{ url: '{url}', {settings} }}\n");
    }
    yaml + "routes: []\n"
}

fn try_start(yaml: &str, drop_removed: bool) -> std::io::Result<Gateway> {
    let config = load(yaml, &|_| None).unwrap();
    let mut options = Options::new(&config.storage);
    options.segment_size = 512;
    let log = Arc::new(Log::open(options).unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    {
        let _inside = runtime.enter();
        delivery::start(Arc::new(Live::new(config)), log.clone(), drop_removed)?;
    }
    Ok(Gateway { runtime, log })
}

fn start(dir: &Path, destinations: &[(&str, &str, String)]) -> Gateway {
    try_start(&yaml(dir, "1MiB", destinations), false).unwrap()
}

impl Gateway {
    fn send(&self, to: &[&str], body: &str) {
        self.send_record(Record {
            to: to.iter().map(|s| s.to_string()).collect(),
            mode: Mode::Binary,
            attributes: [
                ("specversion", "1.0"),
                ("id", body),
                ("source", "/s"),
                ("type", "t"),
            ]
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .into(),
            body: body.as_bytes().to_vec(),
        });
    }

    fn send_record(&self, record: Record) {
        let pending = self.log.append(record.encode()).unwrap();
        pending.wait().unwrap();
    }

    /// Stops delivery and releases the log.
    fn stop(self) {
        drop(self.runtime);
        assert_eq!(
            Arc::strong_count(&self.log),
            1,
            "something still holds the log"
        );
    }
}

#[track_caller]
fn eventually(what: &str, check: impl Fn() -> bool) {
    let start = Instant::now();
    while !check() {
        assert!(start.elapsed() < Duration::from_secs(10), "never: {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn settle() {
    std::thread::sleep(Duration::from_millis(600));
}

fn dead(dir: &Path, name: &str) -> Vec<serde_json::Value> {
    let path: PathBuf = dir.join("dead").join(format!("{name}.jsonl"));
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[test]
fn a_binary_event_is_delivered_in_binary_mode_with_the_configured_headers() {
    let receiver = Receiver::ok();
    let dir = TempDir::new().unwrap();
    let settings = "headers: { authorization: 'Bearer t0ken' }";
    let gateway = start(dir.path(), &[("a", settings, receiver.url())]);
    let attributes = [
        ("specversion", "1.0"),
        ("id", "1"),
        ("source", "/shop"),
        ("type", "order.created"),
        ("subject", "Euro € \"100\" %"),
        ("datacontenttype", "application/json"),
    ];
    gateway.send_record(Record {
        to: vec!["a".into()],
        mode: Mode::Binary,
        attributes: attributes.map(|(k, v)| (k.into(), v.into())).into(),
        body: b"{\"n\": 1}".to_vec(),
    });
    eventually("delivered", || receiver.requests().len() == 1);
    let got = &receiver.requests()[0];
    assert_eq!(got.head, "POST /in HTTP/1.1");
    assert_eq!(got.body, b"{\"n\": 1}");
    assert_eq!(got.headers["ce-specversion"], "1.0");
    assert_eq!(got.headers["ce-source"], "/shop");
    assert_eq!(
        got.headers["ce-subject"],
        "Euro%20%E2%82%AC%20%22100%22%20%25"
    );
    assert_eq!(got.headers["content-type"], "application/json");
    assert_eq!(got.headers["authorization"], "Bearer t0ken");
    assert!(!got.headers.contains_key("ce-datacontenttype"));
}

#[test]
fn a_structured_event_is_delivered_as_received() {
    let receiver = Receiver::ok();
    let dir = TempDir::new().unwrap();
    let gateway = start(dir.path(), &[("a", "", receiver.url())]);
    let body = br#"{ "specversion": "1.0", "id": "1",  "data": 1.50 }"#.to_vec();
    gateway.send_record(Record {
        to: vec!["a".into()],
        mode: Mode::Structured,
        attributes: [("type".into(), "t".into())].into(),
        body: body.clone(),
    });
    eventually("delivered", || receiver.requests().len() == 1);
    let got = &receiver.requests()[0];
    assert_eq!(got.body, body);
    assert_eq!(got.headers["content-type"], "application/cloudevents+json");
    assert!(!got.headers.contains_key("ce-type"));
}

#[test]
fn each_destination_gets_the_events_addressed_to_it() {
    let (a, b) = (Receiver::ok(), Receiver::ok());
    let dir = TempDir::new().unwrap();
    let gateway = start(dir.path(), &[("a", "", a.url()), ("b", "", b.url())]);
    gateway.send(&["a"], "for-a");
    gateway.send(&["b"], "for-b");
    gateway.send(&["a", "b"], "for-both");
    eventually("delivered", || a.requests().len() + b.requests().len() == 4);
    settle();
    assert_eq!(a.bodies(), ["for-a", "for-both"]);
    assert_eq!(b.bodies(), ["for-b", "for-both"]);
}

#[test]
fn temporary_failures_are_retried_until_the_event_is_accepted() {
    let receiver = Receiver::new(|n, _| status([503, 429, 408, 500, 200, 200][n.min(6) - 1]));
    let dir = TempDir::new().unwrap();
    let gateway = start(dir.path(), &[("a", FAST, receiver.url())]);
    gateway.send(&["a"], "x");
    eventually("accepted", || receiver.requests().len() == 5);
    settle();
    assert_eq!(receiver.requests().len(), 5);
    assert!(dead(dir.path(), "a").is_empty());
}

#[test]
fn a_receiver_that_is_down_gets_the_event_once_it_is_back() {
    let address = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let dir = TempDir::new().unwrap();
    let gateway = start(dir.path(), &[("a", FAST, format!("http://{address}/in"))]);
    gateway.send(&["a"], "x");
    std::thread::sleep(Duration::from_millis(100));
    let receiver = Receiver::at(&address.to_string(), |_, _| status(200));
    eventually("delivered", || receiver.requests().len() == 1);
}

#[test]
fn a_request_that_takes_too_long_is_retried() {
    let receiver = Receiver::new(|n, _| Reply {
        status: 200,
        delay: Duration::from_millis(if n == 1 { 1000 } else { 0 }),
        ..Reply::default()
    });
    let dir = TempDir::new().unwrap();
    let settings = "timeout: 100ms, retry: { backoff: 10ms }";
    let gateway = start(dir.path(), &[("a", settings, receiver.url())]);
    gateway.send(&["a"], "x");
    eventually("retried", || receiver.requests().len() == 2);
}

#[test]
fn a_permanent_failure_is_dead_lettered_without_retrying() {
    for code in [400, 404, 302] {
        let target = Receiver::ok();
        let location = format!("location: {}\r\n", target.url());
        let receiver = Receiver::new(move |_, _| Reply {
            status: code,
            headers: location.clone(),
            ..Reply::default()
        });
        let dir = TempDir::new().unwrap();
        let gateway = start(dir.path(), &[("a", FAST, receiver.url())]);
        gateway.send(&["a"], "payload");
        eventually("dead-lettered", || dead(dir.path(), "a").len() == 1);
        settle();
        assert_eq!(receiver.requests().len(), 1, "{code}");
        assert!(target.requests().is_empty(), "a redirect was followed");
        let letter = &dead(dir.path(), "a")[0];
        assert_eq!(letter["attempts"], 1);
        assert!(letter["reason"]
            .as_str()
            .unwrap()
            .contains(&code.to_string()));
        assert_eq!(letter["mode"], "binary");
        assert_eq!(letter["attributes"]["id"], "payload");
        assert_eq!(letter["body_base64"], BASE64_STANDARD.encode("payload"));
        assert!(letter["time"].as_str().unwrap().ends_with("GMT"));
    }
}

#[test]
fn after_the_last_attempt_an_event_is_dead_lettered_or_dropped() {
    let failing = Receiver::new(|_, _| status(503));
    let dropping = Receiver::new(|_, _| status(503));
    let dir = TempDir::new().unwrap();
    let three = "retry: { max_attempts: 3, backoff: 10ms }";
    let dropped = "retry: { max_attempts: 2, backoff: 10ms }, on_failure: drop";
    let gateway = start(
        dir.path(),
        &[("a", three, failing.url()), ("b", dropped, dropping.url())],
    );
    gateway.send(&["a", "b"], "x");
    eventually("given up", || dead(dir.path(), "a").len() == 1);
    settle();
    assert_eq!(failing.requests().len(), 3);
    assert_eq!(dropping.requests().len(), 2);
    assert_eq!(dead(dir.path(), "a")[0]["attempts"], 3);
    assert!(dead(dir.path(), "b").is_empty());
}

#[test]
fn waits_grow_between_attempts_and_retry_after_is_honoured() {
    let receiver = Receiver::new(|n, _| match n {
        1 | 2 => status(503),
        3 => Reply {
            status: 429,
            headers: "retry-after: 1\r\n".into(),
            ..Reply::default()
        },
        _ => status(200),
    });
    let dir = TempDir::new().unwrap();
    let settings = "retry: { backoff: 200ms }";
    let gateway = start(dir.path(), &[("a", settings, receiver.url())]);
    gateway.send(&["a"], "x");
    eventually("accepted", || receiver.requests().len() == 4);
    let at: Vec<Instant> = receiver.requests().iter().map(|r| r.at).collect();
    // Jitter takes each wait down to half of 200 ms, then half of 400 ms.
    assert!(at[1] - at[0] >= Duration::from_millis(100));
    assert!(at[2] - at[1] >= Duration::from_millis(200));
    assert!(at[3] - at[2] >= Duration::from_millis(1000));
}

#[test]
fn no_more_than_the_configured_number_of_requests_are_in_flight() {
    let receiver = Receiver::new(|_, _| Reply {
        status: 200,
        delay: Duration::from_millis(50),
        ..Reply::default()
    });
    let dir = TempDir::new().unwrap();
    let gateway = start(dir.path(), &[("a", "concurrency: 3", receiver.url())]);
    for n in 0..20 {
        gateway.send(&["a"], &n.to_string());
    }
    eventually("delivered", || receiver.requests().len() == 20);
    assert_eq!(receiver.most_at_once.load(Ordering::SeqCst), 3);
}

#[test]
fn an_event_that_keeps_failing_holds_up_neither_others_nor_the_log() {
    let receiver = Receiver::new(|_, r| status(if r.body == b"bad" { 503 } else { 200 }));
    let dir = TempDir::new().unwrap();
    let settings = "retry: { backoff: 1h, max_backoff: 1h }";
    let gateway = start(dir.path(), &[("a", settings, receiver.url())]);
    gateway.send(&["a"], "bad");
    for n in 0..40 {
        gateway.send(&["a"], &n.to_string());
    }
    eventually("delivered", || receiver.requests().len() == 41);
    let segments = || std::fs::read_dir(dir.path().join("log")).unwrap().count();
    eventually("old segments deleted", || segments() == 1);
}

#[test]
fn waiting_events_and_their_attempts_survive_a_restart() {
    let receiver = Receiver::new(|_, _| status(503));
    let dir = TempDir::new().unwrap();
    let settings = "retry: { max_attempts: 2, backoff: 3s }";
    let destinations = [("a", settings, receiver.url())];
    let gateway = start(dir.path(), &destinations);
    gateway.send(&["a"], "x");
    eventually("first attempt", || receiver.requests().len() == 1);
    // Long enough for the cursor to be saved, and too short for the retry.
    settle();
    gateway.stop();
    let _gateway = start(dir.path(), &destinations);
    eventually("given up", || dead(dir.path(), "a").len() == 1);
    assert_eq!(receiver.requests().len(), 2);
}

#[test]
fn delivered_events_are_not_sent_again_after_a_restart() {
    let receiver = Receiver::ok();
    let dir = TempDir::new().unwrap();
    let destinations = [("a", "", receiver.url())];
    let gateway = start(dir.path(), &destinations);
    gateway.send(&["a"], "x");
    eventually("delivered", || receiver.requests().len() == 1);
    settle();
    gateway.stop();
    let _gateway = start(dir.path(), &destinations);
    settle();
    assert_eq!(receiver.requests().len(), 1);
}

#[test]
fn a_destination_with_waiting_events_cannot_silently_disappear() {
    let down = "http://127.0.0.1:1/in".to_string();
    let other = Receiver::ok();
    let dir = TempDir::new().unwrap();
    let both = [("gone", "", down), ("kept", "", other.url())];
    let without = [("kept", "", other.url())];
    let gateway = start(dir.path(), &both);
    gateway.send(&["gone"], "waiting");
    gateway.send(&["gone", "kept"], "shared");
    eventually("delivered", || other.requests().len() == 1);
    settle();
    gateway.stop();

    let config = yaml(dir.path(), "1MiB", &without);
    let problem = try_start(&config, false)
        .err()
        .expect("refused")
        .to_string();
    assert!(
        problem.contains("gone") && problem.contains("--drop-removed"),
        "{problem}"
    );
    assert!(dead(dir.path(), "gone").is_empty());

    try_start(&config, true).unwrap().stop();
    let letters = dead(dir.path(), "gone");
    let mut ids: Vec<&str> = letters
        .iter()
        .map(|l| l["attributes"]["id"].as_str().unwrap())
        .collect();
    ids.sort();
    assert_eq!(ids, ["shared", "waiting"]);
    assert!(letters[0]["reason"].as_str().unwrap().contains("removed"));
    // Nothing is left to complain about.
    try_start(&config, false).unwrap().stop();
    assert_eq!(dead(dir.path(), "gone").len(), 2);
}

#[test]
fn events_stored_for_a_destination_that_never_ran_count_as_waiting() {
    let dir = TempDir::new().unwrap();
    let url = "http://127.0.0.1:1/in".to_string();
    let config = load(
        &yaml(dir.path(), "1MiB", &[("gone", "", url.clone())]),
        &|_| None,
    )
    .unwrap();
    let log = Log::open(Options::new(&config.storage)).unwrap();
    let record = Record {
        to: vec!["gone".into()],
        mode: Mode::Binary,
        attributes: Default::default(),
        body: vec![],
    };
    log.append(record.encode()).unwrap().wait().unwrap();
    drop(log);
    let without = yaml(dir.path(), "1MiB", &[("kept", "", url)]);
    assert!(try_start(&without, false).is_err());
}

#[test]
fn a_destination_with_nothing_waiting_can_be_removed() {
    let (a, b) = (Receiver::ok(), Receiver::ok());
    let dir = TempDir::new().unwrap();
    let gateway = start(dir.path(), &[("a", "", a.url()), ("b", "", b.url())]);
    gateway.send(&["a", "b"], "x");
    eventually("delivered", || a.requests().len() + b.requests().len() == 2);
    settle();
    gateway.stop();
    start(dir.path(), &[("a", "", a.url())]).stop();
}

#[test]
fn dead_letters_count_against_the_disk_limit() {
    let receiver = Receiver::new(|_, _| status(400));
    let dir = TempDir::new().unwrap();
    let config = yaml(dir.path(), "4KiB", &[("a", "", receiver.url())]);
    let gateway = try_start(&config, false).unwrap();
    let record = Record {
        to: vec!["a".into()],
        mode: Mode::Binary,
        attributes: Default::default(),
        body: vec![b'x'; 300],
    }
    .encode();
    let mut accepted = 0;
    let refused = loop {
        match gateway.log.append(record.clone()).unwrap().wait() {
            Ok(_) => accepted += 1,
            Err(problem) => break problem,
        }
        assert!(accepted < 40, "the limit was never reached");
        eventually("dead-lettered", || dead(dir.path(), "a").len() == accepted);
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(refused, AppendError::Full);
    // Without them, the log alone would be nearly empty.
    assert!(accepted < 10, "{accepted}");
}

#[test]
fn stopping_with_requests_in_flight_is_not_a_failure() {
    let receiver = Receiver::new(|_, _| Reply {
        status: 200,
        delay: Duration::from_millis(5),
        ..Reply::default()
    });
    // The runtime cancels tasks in no particular order, so this takes a few tries to hit.
    for _ in 0..100 {
        let dir = TempDir::new().unwrap();
        let gateway = start(dir.path(), &[("a", "", receiver.url())]);
        for n in 0..8 {
            gateway.send(&["a"], &n.to_string());
        }
        gateway.stop();
    }
}
