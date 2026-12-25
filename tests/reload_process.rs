//! What makes the running binary reload its config.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{channel, Receiver};
use std::time::{Duration, Instant};

struct Pointsman {
    child: Child,
    address: String,
    log: Receiver<String>,
    config: PathBuf,
    dir: tempfile::TempDir,
}

impl Drop for Pointsman {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn write(path: &Path, data: &Path, token: &str, server: &str) {
    let yaml = format!(
        "server: {{ listen: '127.0.0.1:0', auth: {{ bearer_token: {token} }}{server} }}\n\
         storage: {{ path: '{}' }}\n\
         destinations: {{ a: {{ url: 'http://127.0.0.1:1/in' }} }}\n\
         routes: [{{ match: {{}}, to: [a] }}]\n",
        data.display()
    );
    std::fs::write(path, yaml).unwrap();
}

impl Pointsman {
    fn run(server: &str) -> Self {
        let dir = tempfile::TempDir::new().unwrap();
        let config = dir.path().join("config.yaml");
        write(&config, &dir.path().join("data"), "one", server);
        let mut child = Command::new(env!("CARGO_BIN_EXE_pointsman"))
            .arg("run")
            .arg(&config)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stderr = BufReader::new(child.stderr.take().unwrap());
        let (lines, log) = channel();
        std::thread::spawn(move || {
            for line in stderr.lines() {
                let _ = lines.send(line.unwrap());
            }
        });
        let first = log.recv_timeout(Duration::from_secs(10)).unwrap();
        let address = first.strip_prefix("listening on ").unwrap().to_string();
        Self {
            child,
            address,
            log,
            config,
            dir,
        }
    }

    fn change(&self, token: &str, server: &str) {
        write(&self.config, &self.dir.path().join("data"), token, server);
    }

    fn hang_up(&self) {
        let status = Command::new("kill")
            .args(["-HUP", &self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(status.success());
    }

    /// Whether an event carrying `token` is accepted.
    fn accepts(&self, token: &str) -> bool {
        let mut stream = TcpStream::connect(&self.address).unwrap();
        let request = format!(
            "POST /events HTTP/1.1\r\nhost: x\r\nconnection: close\r\ncontent-length: 0\r\n\
             authorization: Bearer {token}\r\nce-specversion: 1.0\r\nce-id: 1\r\n\
             ce-source: /s\r\nce-type: t\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        response.starts_with("HTTP/1.1 202")
    }

    /// Waits for a line of output that contains `text`.
    fn says(&self, text: &str) {
        let start = Instant::now();
        let mut seen = String::new();
        while start.elapsed() < Duration::from_secs(10) {
            if let Ok(line) = self.log.recv_timeout(Duration::from_millis(100)) {
                if line.contains(text) {
                    return;
                }
                seen += &line;
                seen += "\n";
            }
        }
        panic!("never said `{text}`, only:\n{seen}");
    }
}

#[test]
fn hang_up_reloads_a_valid_config_and_keeps_the_old_one_otherwise() {
    let pointsman = Pointsman::run("");
    pointsman.change("two", "");
    // Not watched, so nothing happens by itself.
    std::thread::sleep(Duration::from_millis(2500));
    assert!(pointsman.accepts("one"));
    pointsman.hang_up();
    pointsman.says("reloaded the config");
    assert!(pointsman.accepts("two") && !pointsman.accepts("one"));

    std::fs::write(&pointsman.config, "destinations: {}\nroutes: []\n").unwrap();
    pointsman.hang_up();
    pointsman.says("reload refused");
    pointsman.says("at least one destination");
    assert!(pointsman.accepts("two"));
}

#[test]
fn a_watched_config_is_reloaded_when_it_changes() {
    let watched = ", watch_config: true";
    let pointsman = Pointsman::run(watched);
    pointsman.change("two", watched);
    pointsman.says("reloaded the config");
    assert!(pointsman.accepts("two") && !pointsman.accepts("one"));

    std::fs::write(&pointsman.config, "not: a: config").unwrap();
    pointsman.says("reload refused");
    assert!(pointsman.accepts("two"));
}
