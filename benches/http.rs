//! Events accepted per second over HTTP: `cargo bench --bench http`.
//!
//! The server and the clients share one machine. Each client keeps one connection and waits for
//! an answer before sending the next event.

use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::{Duration, Instant};

use pointsman::config::load;
use pointsman::live::Live;
use pointsman::log::{Log, Options};
use pointsman::server::Server;

const RUN: Duration = Duration::from_secs(3);

fn main() {
    println!("clients   events/s    p50 ms    p99 ms");
    for clients in [1, 64, 256, 1024] {
        run(clients);
    }
}

fn run(clients: usize) {
    let dir = tempfile::TempDir::new().expect("temporary directory");
    let yaml = format!(
        "server: {{ listen: '127.0.0.1:0' }}\nstorage: {{ path: '{}', max_disk: 4GiB }}\n\
         destinations: {{ a: {{ url: 'http://a' }} }}\nroutes: [{{ match: {{}}, to: [a] }}]\n",
        dir.path().display()
    );
    let config = load(&yaml, &|_| None).expect("config");
    let log = Arc::new(Log::open(Options::new(&config.storage)).expect("open"));
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let server = runtime
        .block_on(Server::bind(Arc::new(Live::new(config)), log))
        .expect("bind");
    let address = server.local_addr().expect("address");
    runtime.spawn(server.run());

    // Leaves time to connect everyone, one at a time.
    let start = Instant::now() + Duration::from_millis(3 * clients as u64);
    let mut latencies: Vec<Duration> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..clients)
            .map(|_| {
                // A burst of connections can overflow the listen queue: 128 on macOS.
                let stream = TcpStream::connect(address).expect("connect");
                std::thread::sleep(Duration::from_millis(2));
                scope.spawn(move || send(stream, start))
            })
            .collect();
        threads
            .into_iter()
            .flat_map(|thread| thread.join().expect("client"))
            .collect()
    });
    let elapsed = start.elapsed().as_secs_f64();
    latencies.sort_unstable();
    let at = |percent: usize| latencies[(latencies.len() - 1) * percent / 100].as_secs_f64() * 1e3;
    println!(
        "{clients:>7}  {:>9.0}  {:>8.2}  {:>8.2}",
        latencies.len() as f64 / elapsed,
        at(50),
        at(99),
    );
}

fn send(stream: TcpStream, start: Instant) -> Vec<Duration> {
    let mut request = b"POST /events HTTP/1.1\r\nhost: x\r\ncontent-length: 1024\r\n\
        ce-specversion: 1.0\r\nce-id: 1\r\nce-source: /bench\r\nce-type: bench\r\n\r\n"
        .to_vec();
    request.extend([7; 1024]);
    stream.set_nodelay(true).expect("no delay");
    let mut responses = BufReader::new(stream);
    std::thread::sleep(start.saturating_duration_since(Instant::now()));
    let mut latencies = Vec::new();
    let mut line = String::new();
    while start.elapsed() < RUN {
        let sent = Instant::now();
        responses.get_mut().write_all(&request).expect("send");
        // A 202 has no body, so it ends at the first empty line.
        line.clear();
        responses.read_line(&mut line).expect("status");
        assert!(line.contains(" 202 "), "{line}");
        while line != "\r\n" {
            line.clear();
            responses.read_line(&mut line).expect("header");
        }
        latencies.push(sent.elapsed());
    }
    latencies
}
