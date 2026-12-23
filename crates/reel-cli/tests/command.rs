//! Runs the real `reel` program.

use std::process::Command;

#[test]
fn a_failed_upload_is_reported() {
    let output = Command::new(env!("CARGO_BIN_EXE_reel"))
        .args(["put", "no-such-file.mp4"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let message = String::from_utf8(output.stderr).unwrap();
    assert!(
        message.contains("cannot upload no-such-file.mp4"),
        "{message}"
    );
    assert!(message.contains("cannot read the file"), "{message}");
}
