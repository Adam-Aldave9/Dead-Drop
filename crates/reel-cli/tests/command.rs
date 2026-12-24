//! Runs the real `reel` program.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    io,
    net::Ipv4Addr,
    process::{Command, Output, Stdio},
};

use reel_env::Env;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Runs `reel cluster status` against a node that gives this answer.
async fn cluster_status(status: &str, body: &str, stdout: Stdio) -> Output {
    let any = (Ipv4Addr::LOCALHOST, 0).into();
    let listener = Env::real().network.listen(any).await.unwrap();
    let gateway = format!("http://{}", listener.local_addr().unwrap());
    let size = body.len();
    let answer = format!("HTTP/1.1 {status}\r\ncontent-length: {size}\r\n\r\n{body}");
    let answering = tokio::spawn(async move {
        let (mut connection, _) = listener.accept().await.unwrap();
        let _ = connection.read(&mut [0; 1_024]).await.unwrap();
        connection.write_all(answer.as_bytes()).await.unwrap();
    });
    let output = Command::new(env!("CARGO_BIN_EXE_reel"))
        .args(["cluster", "status", "--gateway", &gateway])
        .stdout(stdout)
        .output();
    answering.await.unwrap();
    output.unwrap()
}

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

#[test]
fn a_node_that_cannot_be_reached_is_reported() {
    let output = Command::new(env!("CARGO_BIN_EXE_reel"))
        .args(["cluster", "status", "--gateway", "http://127.0.0.1:1"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let message = String::from_utf8(output.stderr).unwrap();
    assert!(
        message.contains("cannot ask http://127.0.0.1:1 about the cluster"),
        "{message}"
    );
    assert!(message.contains("cannot reach the server"), "{message}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_status_is_reported() {
    let body = r#"{"error":"it is stopping"}"#;
    let output = cluster_status("503 Service Unavailable", body, Stdio::piped()).await;
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let message = String::from_utf8(output.stderr).unwrap();
    assert!(message.contains("it is stopping"), "{message}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_status_that_nobody_reads_is_an_error() {
    let body = r#"{"epoch":0,"leader":null,"nodes":[]}"#;
    let (reader, writer) = io::pipe().unwrap();
    drop(reader);
    let output = cluster_status("200 OK", body, writer.into()).await;
    let message = String::from_utf8(output.stderr).unwrap();
    assert_eq!(output.status.code(), Some(1), "{message}");
}
