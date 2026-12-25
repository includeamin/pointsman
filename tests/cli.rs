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
