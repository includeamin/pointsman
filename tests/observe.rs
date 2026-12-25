//! Metrics, health, tracing headers and stopping, seen from outside the binary.

mod common;
use common::*;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use tempfile::TempDir;

struct Pointsman {
    child: Child,
    address: String,
    config: PathBuf,
}

impl Drop for Pointsman {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A config with one destination, `a`, for events of type `t`.
fn config(dir: &TempDir, url: &str, storage: &str, destination: &str) -> PathBuf {
    let path = dir.path().join("config.yaml");
    let yaml = format!(
        "server: {{ listen: '127.0.0.1:0' }}\n\
         storage: {{ path: '{}'{storage} }}\n\
         destinations: {{ a: {{ url: '{url}'{destination} }} }}\n\
         routes: [{{ match: {{ type: t }}, to: [a] }}]\n",
        dir.path().join("data").display()
    );
    std::fs::write(&path, yaml).unwrap();
    path
}

impl Pointsman {
    fn run(config: PathBuf) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_pointsman"))
            .arg("run")
            .arg(&config)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stderr = BufReader::new(child.stderr.take().unwrap());
        let mut first = String::new();
        stderr.read_line(&mut first).unwrap();
        // Read on, so that the process never blocks on a full pipe.
        std::thread::spawn(move || std::io::copy(&mut stderr, &mut std::io::sink()));
        let address = first.trim().strip_prefix("listening on ").unwrap();
        Self {
            address: address.to_string(),
            child,
            config,
        }
    }

    fn exchange(&self, request: &str) -> (u16, String) {
        let mut stream = TcpStream::connect(&self.address).unwrap();
        stream.write_all(request.as_bytes()).unwrap();
        answer(stream)
    }

    fn get(&self, path: &str) -> (u16, String) {
        self.exchange(&format!(
            "GET {path} HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n"
        ))
    }

    fn post(&self, kind: &str, headers: &str) -> u16 {
        self.exchange(&event(kind, headers, "{}")).0
    }

    /// The value of the metric line that starts with `name`, labels included.
    fn metric(&self, name: &str) -> Option<u64> {
        let (status, text) = self.get("/metrics");
        assert_eq!(status, 200, "{text}");
        let mut lines = text.lines();
        let line = lines.find_map(|line| line.strip_prefix(name)?.strip_prefix(' '));
        line.map(|value| value.parse().unwrap())
    }

    fn signal(&self, name: &str) {
        let status = Command::new("kill")
            .args([name, &self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(status.success());
    }

    #[track_caller]
    fn exit(&mut self) -> ExitStatus {
        let start = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(start.elapsed() < Duration::from_secs(10), "did not exit");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}

fn event(kind: &str, headers: &str, body: &str) -> String {
    format!(
        "POST /events HTTP/1.1\r\nhost: x\r\nconnection: close\r\ncontent-length: {}\r\n\
         ce-specversion: 1.0\r\nce-id: 1\r\nce-source: /s\r\nce-type: {kind}\r\n{headers}\r\n{body}",
        body.len()
    )
}

fn answer(mut stream: TcpStream) -> (u16, String) {
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let status = response.split(' ').nth(1).unwrap().parse().unwrap();
    let body = response.split_once("\r\n\r\n").unwrap().1.to_string();
    (status, body)
}

#[test]
fn health_and_readiness_are_served_without_a_token() {
    let dir = TempDir::new().unwrap();
    let path = config(&dir, "http://127.0.0.1:1/in", "", "");
    let text = std::fs::read_to_string(&path).unwrap();
    let guarded = text.replace("0' }", "0', auth: { bearer_token: secret } }");
    std::fs::write(&path, guarded).unwrap();
    let pointsman = Pointsman::run(path);
    assert_eq!(pointsman.get("/healthz").0, 200);
    assert_eq!(pointsman.get("/readyz").0, 200);
    assert_eq!(pointsman.get("/metrics").0, 200);
}

#[test]
fn readiness_fails_while_the_disk_is_full() {
    let dir = TempDir::new().unwrap();
    let small = ", max_disk: 1KiB";
    let pointsman = Pointsman::run(config(&dir, "http://127.0.0.1:1/in", small, ""));
    // Less room than the largest event allowed.
    let (status, why) = pointsman.get("/readyz");
    assert_eq!(status, 503);
    assert!(why.contains("disk"), "{why}");
    assert_eq!(pointsman.get("/healthz").0, 200);
}

#[test]
fn metrics_count_what_came_in_and_what_became_of_it() {
    let receiver = Receiver::new(|number, _| status(if number == 1 { 503 } else { 200 }));
    let dir = TempDir::new().unwrap();
    let pointsman = Pointsman::run(config(&dir, &receiver.url(), "", ""));
    assert_eq!(pointsman.post("t", ""), 202);
    assert_eq!(pointsman.post("other", ""), 422);
    eventually("delivered", || receiver.requests().len() == 2);
    settle();
    let metric = |name: &str| pointsman.metric(name);
    assert_eq!(
        metric(r#"pointsman_ingest_requests_total{status="202"}"#),
        Some(1)
    );
    assert_eq!(
        metric(r#"pointsman_ingest_requests_total{status="422"}"#),
        Some(1)
    );
    let deliveries = |result: &str| {
        metric(&format!(
            r#"pointsman_deliveries_total{{destination="a",result="{result}"}}"#
        ))
    };
    assert_eq!(deliveries("failed"), Some(1));
    assert_eq!(deliveries("delivered"), Some(1));
    assert_eq!(
        metric(r#"pointsman_retries_pending{destination="a"}"#),
        Some(0)
    );
    assert_eq!(
        metric(r#"pointsman_unread_records{destination="a"}"#),
        Some(0)
    );
    assert!(metric("pointsman_disk_used_bytes").unwrap() > 0);
    assert_eq!(metric("pointsman_disk_limit_bytes"), Some(2 << 30));
    let (_, text) = pointsman.get("/metrics");
    assert!(
        text.contains("# TYPE pointsman_deliveries_total counter"),
        "{text}"
    );
}

#[test]
fn metrics_show_events_given_up_on_and_waiting() {
    let receiver = Receiver::new(|_, _| status(400));
    let dir = TempDir::new().unwrap();
    let pointsman = Pointsman::run(config(&dir, &receiver.url(), "", ""));
    pointsman.post("t", "");
    let letters = r#"pointsman_dead_lettered_total{destination="a"}"#;
    eventually("dead-lettered", || pointsman.metric(letters) == Some(1));
    let rejected = r#"pointsman_deliveries_total{destination="a",result="rejected"}"#;
    assert_eq!(pointsman.metric(rejected), Some(1));

    let dir = TempDir::new().unwrap();
    let waiting = ", retry: { backoff: 1m }";
    let pointsman = Pointsman::run(config(&dir, "http://127.0.0.1:1/in", "", waiting));
    pointsman.post("t", "");
    let pending = r#"pointsman_retries_pending{destination="a"}"#;
    eventually("waiting", || pointsman.metric(pending) == Some(1));

    let dir = TempDir::new().unwrap();
    let dropping = ", on_failure: drop";
    let pointsman = Pointsman::run(config(&dir, &receiver.url(), "", dropping));
    pointsman.post("t", "");
    let dropped = r#"pointsman_dropped_total{destination="a"}"#;
    eventually("dropped", || pointsman.metric(dropped) == Some(1));
}

#[test]
fn metrics_count_reloads() {
    let dir = TempDir::new().unwrap();
    let pointsman = Pointsman::run(config(&dir, "http://127.0.0.1:1/in", "", ""));
    let reloads = |result: &str| {
        pointsman.metric(&format!(
            r#"pointsman_config_reloads_total{{result="{result}"}}"#
        ))
    };
    assert_eq!(reloads("refused"), Some(0));
    pointsman.signal("-HUP");
    eventually("applied", || reloads("applied") == Some(1));
    std::fs::write(&pointsman.config, "nonsense").unwrap();
    pointsman.signal("-HUP");
    eventually("refused", || reloads("refused") == Some(1));
}

#[test]
fn trace_headers_are_passed_on_to_the_destination() {
    let receiver = Receiver::ok();
    let dir = TempDir::new().unwrap();
    let pointsman = Pointsman::run(config(&dir, &receiver.url(), "", ""));
    let parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    pointsman.post(
        "t",
        &format!("traceparent: {parent}\r\ntracestate: a=1\r\n"),
    );
    eventually("delivered", || receiver.requests().len() == 1);
    pointsman.post("t", "");
    eventually("delivered", || receiver.requests().len() == 2);
    let requests = receiver.requests();
    assert_eq!(requests[0].headers["traceparent"], parent);
    assert_eq!(requests[0].headers["tracestate"], "a=1");
    // Transport headers, so not attributes of the event.
    assert!(!requests[0].headers.contains_key("ce-traceparent"));
    assert!(!requests[1].headers.contains_key("traceparent"));
}

#[test]
fn stopping_finishes_what_is_in_progress_and_nothing_is_sent_twice() {
    let receiver = Receiver::new(|_, _| Reply {
        status: 200,
        delay: Duration::from_millis(800),
        ..Reply::default()
    });
    let dir = TempDir::new().unwrap();
    let path = config(&dir, &receiver.url(), "", "");
    let mut pointsman = Pointsman::run(path.clone());
    assert_eq!(pointsman.post("t", ""), 202);
    eventually("being delivered", || receiver.requests().len() == 1);

    // A request whose body is still on its way.
    let request = event("other", "", "{}");
    let mut slow = TcpStream::connect(&pointsman.address).unwrap();
    slow.write_all(&request.as_bytes()[..request.len() - 2])
        .unwrap();
    std::thread::sleep(Duration::from_millis(100));

    pointsman.signal("-TERM");
    std::thread::sleep(Duration::from_millis(200));
    assert!(
        TcpStream::connect(&pointsman.address).is_err(),
        "still accepting"
    );
    slow.write_all(b"{}").unwrap();
    assert_eq!(answer(slow).0, 422);
    assert!(pointsman.exit().success());

    let _again = Pointsman::run(path);
    settle();
    assert_eq!(receiver.requests().len(), 1);
}

#[test]
fn a_second_signal_stops_at_once() {
    let receiver = Receiver::new(|_, _| Reply {
        status: 200,
        delay: Duration::from_secs(60),
        ..Reply::default()
    });
    let dir = TempDir::new().unwrap();
    let mut pointsman = Pointsman::run(config(&dir, &receiver.url(), "", ", timeout: 30s"));
    pointsman.post("t", "");
    eventually("being delivered", || receiver.requests().len() == 1);
    pointsman.signal("-INT");
    std::thread::sleep(Duration::from_millis(200));
    assert!(
        pointsman.child.try_wait().unwrap().is_none(),
        "did not wait"
    );
    pointsman.signal("-INT");
    pointsman.exit();
}
