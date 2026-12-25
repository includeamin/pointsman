use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pointsman::binding::Mode;
use pointsman::config::{load, Config};
use pointsman::live::Live;
use pointsman::log::{Log, Options};
use pointsman::record::Record;
use pointsman::server::Server;
use tempfile::TempDir;

struct Running {
    address: SocketAddr,
    log: Arc<Log>,
    config: Arc<Live<Config>>,
    // Stops the server when dropped, before the directory goes.
    _runtime: tokio::runtime::Runtime,
    _dir: TempDir,
}

fn start_with(server: &str, max_disk: &str, tweak: impl FnOnce(&mut Options)) -> Running {
    let dir = TempDir::new().unwrap();
    let yaml = format!(
        r#"
server: {{ listen: "127.0.0.1:0", max_event_size: 1KiB{server} }}
storage: {{ path: "{}", max_disk: {max_disk} }}
destinations:
  billing: {{ url: "http://billing/events" }}
  audit: {{ url: "http://audit/events" }}
routes:
  - match: {{ type: "order.*" }}
    to: [billing, audit]
"#,
        dir.path().display()
    );
    let config = load(&yaml, &|_| None).unwrap();
    let mut options = Options::new(&config.storage);
    tweak(&mut options);
    let log = Arc::new(Log::open(options).unwrap());
    let config = Arc::new(Live::new(config));
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut server = runtime
        .block_on(Server::bind(config.clone(), log.clone()))
        .unwrap();
    server.body_timeout = Duration::from_millis(300);
    let address = server.local_addr().unwrap();
    runtime.spawn(server.run());
    Running {
        address,
        log,
        config,
        _runtime: runtime,
        _dir: dir,
    }
}

fn start() -> Running {
    start_with("", "1MiB", |_| {})
}

/// Sends raw bytes and returns the status and the whole response.
fn exchange(address: SocketAddr, request: &[u8]) -> (u16, String) {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    // The server may answer and close before reading everything.
    let _ = stream.write_all(request);
    let mut response = Vec::new();
    let _ = stream.read_to_end(&mut response);
    let response = String::from_utf8_lossy(&response).into_owned();
    let status = response
        .split(' ')
        .nth(1)
        .and_then(|code| code.parse().ok());
    (
        status.unwrap_or_else(|| panic!("no response: {response:?}")),
        response,
    )
}

fn request(line: &str, headers: &str, body: &[u8]) -> Vec<u8> {
    let mut request = format!(
        "{line} HTTP/1.1\r\nhost: x\r\nconnection: close\r\ncontent-length: {}\r\n{headers}\r\n",
        body.len()
    )
    .into_bytes();
    request.extend_from_slice(body);
    request
}

fn event(kind: &str) -> String {
    format!("ce-specversion: 1.0\r\nce-id: 1\r\nce-source: /shop\r\nce-type: {kind}\r\n")
}

fn post(running: &Running, headers: &str, body: &[u8]) -> (u16, String) {
    exchange(running.address, &request("POST /events", headers, body))
}

fn stored(running: &Running) -> Vec<Record> {
    let mut reader = running.log.reader(0);
    let mut records = Vec::new();
    while let Some((_, bytes)) = reader.next_record().unwrap() {
        records.push(Record::decode(&bytes).unwrap());
    }
    records
}

#[test]
fn an_accepted_event_is_stored_with_its_destinations_before_the_answer() {
    let running = start();
    let (status, _) = post(&running, &event("order.created"), b"payload");
    assert_eq!(status, 202);
    let records = stored(&running);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].to, ["billing", "audit"]);
    assert_eq!(records[0].mode, Mode::Binary);
    assert_eq!(records[0].body, b"payload");
    assert_eq!(records[0].attributes["type"], "order.created");
}

#[test]
fn a_structured_event_is_accepted() {
    let running = start();
    let body = br#"{"specversion":"1.0","id":"2","source":"/s","type":"order.paid"}"#;
    let headers = "content-type: application/cloudevents+json\r\n";
    assert_eq!(post(&running, headers, body).0, 202);
    assert_eq!(stored(&running)[0].body, body);
}

#[test]
fn an_invalid_event_is_400_and_says_why() {
    let running = start();
    let (status, response) = post(&running, "ce-specversion: 1.0\r\n", b"");
    assert_eq!(status, 400);
    assert!(response.contains("`id`"), "{response}");
    assert!(stored(&running).is_empty());
}

#[test]
fn an_event_no_route_matches_is_422() {
    let running = start();
    assert_eq!(post(&running, &event("user.created"), b"").0, 422);
    assert!(stored(&running).is_empty());
}

#[test]
fn a_body_over_the_limit_is_413_however_it_is_sent() {
    let running = start();
    let headers = event("order.created");
    assert_eq!(post(&running, &headers, &[b'a'; 1024]).0, 202);
    assert_eq!(post(&running, &headers, &[b'a'; 1025]).0, 413);
    let chunked = format!(
        "POST /events HTTP/1.1\r\nhost: x\r\nconnection: close\r\ntransfer-encoding: chunked\r\n{headers}\r\n401\r\n{}\r\n0\r\n\r\n",
        "a".repeat(0x401)
    );
    assert_eq!(exchange(running.address, chunked.as_bytes()).0, 413);
    assert_eq!(stored(&running).len(), 1);
}

#[test]
fn a_body_that_stalls_is_408() {
    let running = start();
    let unfinished = format!(
        "POST /events HTTP/1.1\r\nhost: x\r\ncontent-length: 10\r\n{}\r\nabc",
        event("order.created")
    );
    assert_eq!(exchange(running.address, unfinished.as_bytes()).0, 408);
}

#[test]
fn with_a_token_set_only_requests_that_carry_it_are_accepted() {
    let running = start_with(", auth: { bearer_token: s3cret }", "1MiB", |_| {});
    let headers = event("order.created");
    for authorization in [
        "",
        "authorization: Bearer wrong\r\n",
        "authorization: Bearer s3cre\r\n",
        "authorization: Basic s3cret\r\n",
    ] {
        let (status, response) = post(&running, &format!("{headers}{authorization}"), b"");
        assert_eq!(status, 401, "{authorization:?}");
        assert!(response.to_lowercase().contains("www-authenticate: bearer"));
        assert!(!response.contains("s3cret"));
    }
    let good = format!("{headers}authorization: Bearer s3cret\r\n");
    assert_eq!(post(&running, &good, b"").0, 202);
    assert_eq!(stored(&running).len(), 1);
}

#[test]
fn only_posting_to_events_is_served() {
    let running = start();
    assert_eq!(
        exchange(running.address, &request("POST /other", "", b"")).0,
        404
    );
    assert_eq!(
        exchange(running.address, &request("GET /events", "", b"")).0,
        405
    );
}

#[test]
fn a_full_queue_is_429() {
    let gate = Arc::new(Mutex::new(()));
    let held = gate.clone();
    let running = start_with("", "1MiB", |options| {
        options.queue = 1;
        options.group_commit_wait = Duration::ZERO;
        options.sync = Arc::new(move |file| {
            let _open = held.lock().unwrap();
            file.sync_data()
        });
    });
    let closed = gate.lock().unwrap();
    // One is being synced and one waits; the rest find the queue full.
    let waiting: Vec<_> = (0..2)
        .map(|_| {
            let address = running.address;
            let sent = std::thread::spawn(move || {
                exchange(
                    address,
                    &request("POST /events", &event("order.created"), b""),
                )
                .0
            });
            std::thread::sleep(Duration::from_millis(100));
            sent
        })
        .collect();
    assert_eq!(post(&running, &event("order.created"), b"").0, 429);
    drop(closed);
    for one in waiting {
        assert_eq!(one.join().unwrap(), 202);
    }
}

#[test]
fn a_full_disk_is_503() {
    let running = start_with("", "300B", |_| {});
    let headers = event("order.created");
    let statuses: Vec<u16> = (0..4)
        .map(|_| post(&running, &headers, &[b'a'; 100]).0)
        .collect();
    assert_eq!(statuses.first(), Some(&202));
    assert_eq!(statuses.last(), Some(&503));
}

#[test]
fn many_clients_at_once_all_get_their_events_stored() {
    let running = start();
    let clients: Vec<_> = (0..64)
        .map(|_| {
            let address = running.address;
            std::thread::spawn(move || {
                exchange(
                    address,
                    &request("POST /events", &event("order.created"), b"x"),
                )
                .0
            })
        })
        .collect();
    for client in clients {
        assert_eq!(client.join().unwrap(), 202);
    }
    assert_eq!(stored(&running).len(), 64);
}

#[test]
fn an_event_is_routed_by_the_config_current_when_it_is_stored() {
    let running = start();
    let body = b"{}";
    let request = request("POST /events", &event("order.placed"), body);
    let mut stream = TcpStream::connect(running.address).unwrap();
    stream
        .write_all(&request[..request.len() - body.len()])
        .unwrap();
    std::thread::sleep(Duration::from_millis(100));
    // Reloaded while the body is still on its way.
    let mut changed = (*running.config.get()).clone();
    changed.routes[0].to = vec!["audit".into()];
    running.config.replace(changed);
    stream.write_all(body).unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 202"), "{response}");
    assert_eq!(stored(&running)[0].to, ["audit"]);
}
