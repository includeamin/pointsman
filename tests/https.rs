//! Delivery to an HTTPS destination whose certificate comes from a private authority.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::sync::{mpsc, Arc};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_rustls::rustls::pki_types::PrivateKeyDer;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::TlsAcceptor;

struct Killed(Child);

impl Drop for Killed {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn delivers_over_tls_trusting_the_systems_certificates() {
    let made = rcgen::generate_simple_self_signed(["localhost".to_string()]).unwrap();
    let dir = tempfile::TempDir::new().unwrap();
    let trusted = dir.path().join("ca.pem");
    std::fs::write(&trusted, made.cert.pem()).unwrap();

    let key = PrivateKeyDer::Pkcs8(made.signing_key.serialize_der().into());
    let provider = tokio_rustls::rustls::crypto::CryptoProvider::get_default().cloned();
    #[allow(deprecated)]
    let provider =
        provider.unwrap_or_else(|| tokio_rustls::rustls::crypto::ring::default_provider().into());
    let tls = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![made.cert.der().clone()], key)
        .unwrap();

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let listener = runtime
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let port = listener.local_addr().unwrap().port();
    let (got, received) = mpsc::channel();
    runtime.spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut stream = TlsAcceptor::from(Arc::new(tls))
            .accept(stream)
            .await
            .unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"secret-payload") {
            let mut chunk = [0; 1024];
            let read = stream.read(&mut chunk).await.unwrap();
            assert!(read > 0, "closed early");
            request.extend_from_slice(&chunk[..read]);
        }
        let answer = b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
        stream.write_all(answer).await.unwrap();
        stream.flush().await.unwrap();
        got.send(String::from_utf8_lossy(&request).into_owned())
            .unwrap();
    });

    let config = dir.path().join("config.yaml");
    let yaml = format!(
        "server: {{ listen: '127.0.0.1:0' }}\nstorage: {{ path: '{}' }}\n\
         destinations: {{ a: {{ url: 'https://localhost:{port}/secure' }} }}\n\
         routes: [{{ match: {{}}, to: [a] }}]\n",
        dir.path().join("data").display()
    );
    std::fs::write(&config, yaml).unwrap();
    let mut gateway = Killed(
        Command::new(env!("CARGO_BIN_EXE_pointsman"))
            .args(["run", "--drop-removed"])
            .arg(&config)
            // Where rustls looks for the system's certificates, if set.
            .env("SSL_CERT_FILE", &trusted)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut lines = BufReader::new(gateway.0.stderr.take().unwrap()).lines();
    let address = lines
        .find_map(|line| {
            line.unwrap()
                .strip_prefix("listening on ")
                .map(str::to_string)
        })
        .expect("never listened");

    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .write_all(b"POST /events HTTP/1.1\r\nhost: x\r\nconnection: close\r\ncontent-length: 14\r\nce-specversion: 1.0\r\nce-id: 1\r\nce-source: /s\r\nce-type: t\r\n\r\nsecret-payload")
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 202"), "{response}");

    let request = received
        .recv_timeout(Duration::from_secs(10))
        .expect("nothing was delivered");
    assert!(request.starts_with("POST /secure HTTP/1.1"), "{request}");
    assert!(request.contains("ce-type: t"), "{request}");
}
