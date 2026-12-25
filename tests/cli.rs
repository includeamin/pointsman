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
