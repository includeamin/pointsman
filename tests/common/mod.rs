//! Helpers for driving delivery without the HTTP server.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use pointsman::binding::Mode;
use pointsman::config::load;
use pointsman::delivery;
use pointsman::live::Live;
use pointsman::log::{Log, Options};
use pointsman::record::Record;

// A receiver that records what it gets and answers as told.

#[derive(Debug, Clone)]
pub struct Received {
    pub at: Instant,
    pub head: String,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

#[derive(Default)]
pub struct Reply {
    pub status: u16,
    pub headers: String,
    pub delay: Duration,
}

pub fn status(status: u16) -> Reply {
    Reply {
        status,
        ..Reply::default()
    }
}

pub struct Receiver {
    pub address: SocketAddr,
    requests: Arc<Mutex<Vec<Received>>>,
    pub most_at_once: Arc<AtomicUsize>,
}

impl Receiver {
    /// `reply` is given the number of the request, from 1, and the request.
    pub fn at(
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

    pub fn new(reply: impl Fn(usize, &Received) -> Reply + Send + Sync + 'static) -> Self {
        Self::at("127.0.0.1:0", reply)
    }

    pub fn ok() -> Self {
        Self::new(|_, _| status(200))
    }

    pub fn url(&self) -> String {
        format!("http://{}/in", self.address)
    }

    pub fn requests(&self) -> Vec<Received> {
        self.requests.lock().unwrap().clone()
    }

    pub fn bodies(&self) -> Vec<String> {
        let mut bodies: Vec<String> = self
            .requests()
            .iter()
            .map(|r| String::from_utf8_lossy(&r.body).into_owned())
            .collect();
        bodies.sort();
        bodies
    }
}

pub fn read(stream: &mut impl BufRead) -> Option<Received> {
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

pub struct Gateway {
    pub runtime: tokio::runtime::Runtime,
    pub log: Arc<Log>,
    pub delivery: delivery::Delivery,
}

pub const FAST: &str = "retry: { max_attempts: 50, backoff: 10ms, max_backoff: 50ms }, timeout: 2s";

/// `destinations` are (name, extra settings in YAML, url).
pub fn yaml(dir: &Path, max_disk: &str, destinations: &[(&str, &str, String)]) -> String {
    let mut yaml = format!(
        "storage: {{ path: '{}', max_disk: {max_disk} }}\ndestinations:\n",
        dir.display()
    );
    for (name, settings, url) in destinations {
        yaml += &format!("  {name}: {{ url: '{url}', {settings} }}\n");
    }
    yaml + "routes: []\n"
}

pub fn try_start(yaml: &str, drop_removed: bool) -> std::io::Result<Gateway> {
    let config = load(yaml, &|_| None).unwrap();
    let mut options = Options::new(&config.storage);
    options.segment_size = 512;
    let log = Arc::new(Log::open(options).unwrap());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let delivery = {
        let _inside = runtime.enter();
        delivery::start(Arc::new(Live::new(config)), log.clone(), drop_removed)?
    };
    Ok(Gateway {
        runtime,
        log,
        delivery,
    })
}

pub fn start(dir: &Path, destinations: &[(&str, &str, String)]) -> Gateway {
    try_start(&yaml(dir, "1MiB", destinations), false).unwrap()
}

impl Gateway {
    pub fn send(&self, to: &[&str], body: &str) {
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
            trace: Default::default(),
        });
    }

    pub fn send_record(&self, record: Record) {
        let pending = self.log.append(record.encode()).unwrap();
        pending.wait().unwrap();
    }

    /// Stops delivery and releases the log.
    pub fn stop(self) {
        drop(self.runtime);
        drop(self.delivery);
        assert_eq!(
            Arc::strong_count(&self.log),
            1,
            "something still holds the log"
        );
    }
}

#[track_caller]
pub fn eventually(what: &str, check: impl Fn() -> bool) {
    let start = Instant::now();
    while !check() {
        assert!(start.elapsed() < Duration::from_secs(10), "never: {what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

pub fn settle() {
    std::thread::sleep(Duration::from_millis(600));
}

pub fn dead(dir: &Path, name: &str) -> Vec<serde_json::Value> {
    let path: PathBuf = dir.join("dead").join(format!("{name}.jsonl"));
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}
