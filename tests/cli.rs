use std::io::{BufRead, BufReader, Read, Write};
use std::process::Command;

#[test]
fn reports_its_version() {
    let out = Command::new(env!("CARGO_BIN_EXE_pointsman"))
        .arg("--version")
        .output()
        .unwrap();
    assert!(out.status.success());
    assert_eq!(
        String::from_utf8_lossy(&out.stdout),
        format!("pointsman {}\n", env!("CARGO_PKG_VERSION"))
    );
}

#[test]
fn help_prints_the_usage_to_stdout() {
    for flag in ["--help", "-h"] {
        let out = Command::new(env!("CARGO_BIN_EXE_pointsman"))
            .arg(flag)
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(0), "{flag}");
        assert!(String::from_utf8_lossy(&out.stdout).starts_with("usage: pointsman "));
        assert!(out.stderr.is_empty(), "{flag}");
    }
}

fn check(name: &str, contents: &str) -> std::process::Output {
    let path = std::env::temp_dir().join(format!("pointsman-{name}-{}", std::process::id()));
    std::fs::write(&path, contents).unwrap();
    Command::new(env!("CARGO_BIN_EXE_pointsman"))
        .arg("check")
        .arg(path)
        .output()
        .unwrap()
}

#[test]
fn check_accepts_a_valid_file() {
    let out = check(
        "good.yaml",
        "destinations: { a: { url: 'http://a' } }\nroutes: [{ match: {}, to: [a] }]\n",
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&out.stdout),
        "ok: 1 destination, 1 route\n"
    );
}

#[test]
fn check_reports_an_invalid_file() {
    let out = check("bad.yaml", "destinations: {}\nroutes: []\n");
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("destination"));
}

#[test]
fn check_without_a_file_is_a_usage_error() {
    let out = Command::new(env!("CARGO_BIN_EXE_pointsman"))
        .arg("check")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
}

#[test]
fn run_serves_events_at_the_configured_address() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("config.yaml");
    let config = format!(
        "server: {{ listen: '127.0.0.1:0' }}\nstorage: {{ path: '{}' }}\ndestinations: {{ a: {{ url: 'http://a' }} }}\nroutes: [{{ match: {{}}, to: [a] }}]\n",
        dir.path().join("data").display()
    );
    std::fs::write(&path, config).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_pointsman"))
        .arg("run")
        .arg(&path)
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
    let address = lines
        .find_map(|line| {
            line.unwrap()
                .strip_prefix("listening on ")
                .map(str::to_string)
        })
        .expect("never listened");
    let mut stream = std::net::TcpStream::connect(address).unwrap();
    stream
        .write_all(b"POST /events HTTP/1.1\r\nhost: x\r\nconnection: close\r\ncontent-length: 0\r\nce-specversion: 1.0\r\nce-id: 1\r\nce-source: /s\r\nce-type: t\r\n\r\n")
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(response.starts_with("HTTP/1.1 202"), "{response}");
}

#[test]
fn run_refuses_an_invalid_config() {
    let path = std::env::temp_dir().join(format!("pointsman-run-bad-{}", std::process::id()));
    std::fs::write(&path, "destinations: {}\nroutes: []\n").unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_pointsman"))
        .arg("run")
        .arg(path)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("destination"));
}
