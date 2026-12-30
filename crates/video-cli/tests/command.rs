//! Runs the real `video` program.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    io,
    net::Ipv4Addr,
    process::{Command, Output, Stdio},
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    task::JoinHandle,
};
use video_env::Env;
use video_types::{Epoch, NodeId, OwnerKey, api::ClusterStatus};

const NOBODY: &str = "http://127.0.0.1:1";

/// Without a leader, it is the answer of a node that finds none.
fn status_of(epoch: u64, leader: Option<u64>) -> String {
    let status = ClusterStatus {
        epoch: Epoch::new(epoch),
        leader: leader.map(NodeId::new),
        ..ClusterStatus::default()
    };
    serde_json::to_string(&status).unwrap()
}

/// Starts a node that gives this answer to one request.
async fn node(status: &str, body: &str) -> (String, JoinHandle<Vec<String>>) {
    node_with(&[(status, body)]).await
}

/// Starts a node that gives these answers, each to a connection of its own. It returns what it was
/// asked.
async fn node_with(answers: &[(&str, &str)]) -> (String, JoinHandle<Vec<String>>) {
    let any = (Ipv4Addr::LOCALHOST, 0).into();
    let listener = Env::real().network.listen(any).await.unwrap();
    let gateway = format!("http://{}", listener.local_addr().unwrap());
    let answers: Vec<_> = answers
        .iter()
        .map(|(status, body)| {
            let size = body.len();
            format!("HTTP/1.1 {status}\r\ncontent-length: {size}\r\n\r\n{body}")
        })
        .collect();
    let answering = tokio::spawn(async move {
        let mut asked = Vec::new();
        for answer in answers {
            let (mut connection, _) = listener.accept().await.unwrap();
            let mut request = vec![0; 1_024];
            let size = connection.read(&mut request).await.unwrap();
            request.truncate(size);
            connection.write_all(answer.as_bytes()).await.unwrap();
            // The client leaves once it has the answer.
            let _ = connection.read_to_end(&mut request).await;
            asked.push(String::from_utf8(request).unwrap());
        }
        asked
    });
    (gateway, answering)
}

fn cluster_status(gateways: &[&str], stdout: Stdio) -> Output {
    Command::new(env!("CARGO_BIN_EXE_video"))
        .args(["cluster", "status", "--admin", &gateways.join(",")])
        .stdout(stdout)
        .output()
        .unwrap()
}

#[test]
fn a_failed_upload_is_reported() {
    let output = Command::new(env!("CARGO_BIN_EXE_video"))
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

#[tokio::test(flavor = "multi_thread")]
async fn an_upload_prints_its_link_and_tells_the_key_apart_from_it() {
    let id = "00112233445566778899aabbccddeeff";
    let opened = format!(r#"{{"id":"{id}","deadline":0,"part_size":4194304}}"#);
    let saved = format!(
        r#"{{"id":"{id}","title":"Cargo","name":"Cargo.toml","media_type":"video/mp4","kind":"other","size":4,"created_at":0}}"#
    );
    let answers = [("201 Created", &*opened), ("200 OK", &*saved)];
    let (gateway, answering) = node_with(&answers).await;
    let output = Command::new(env!("CARGO_BIN_EXE_video"))
        .args(["put", "Cargo.toml", "--gateway", &gateway])
        .output()
        .unwrap();
    let shown = String::from_utf8(output.stderr).unwrap();
    assert!(output.status.success(), "{shown}");
    let link = format!("{gateway}/f/{id}");
    assert_eq!(output.stdout, format!("{link}\n").as_bytes());

    let (_, key) = shown.split_once(&format!("{link}#key=")).unwrap();
    let key: OwnerKey = key.trim_end().parse().unwrap();
    let asked = answering.await.unwrap();
    assert!(!asked[0].contains("video-owner-key"), "{}", asked[0]);
    let sent = format!("video-owner-key: {key}\r\n");
    assert!(asked[1].contains(&sent), "{}", asked[1]);
}

#[test]
fn a_node_that_cannot_be_reached_is_reported() {
    let output = cluster_status(&[NOBODY], Stdio::piped());
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let message = String::from_utf8(output.stderr).unwrap();
    assert!(
        message.contains("cannot ask http://127.0.0.1:1 about the cluster"),
        "{message}"
    );
    assert!(message.contains("cannot reach the server"), "{message}");
}

#[test]
fn a_load_that_cannot_start_is_reported() {
    let id = "00112233445566778899aabbccddeeff";
    let load = |video: &str, settings: &[&str]| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_video"));
        command.args(["load", video, "--gateway", NOBODY]);
        let output = command.args(settings).output().unwrap();
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        String::from_utf8(output.stderr).unwrap()
    };
    let link = format!("{NOBODY}/f/{id}");
    let message = load(&link, &["--viewers", "2", "--over", "0s", "--for", "1m"]);
    assert!(message.contains(&format!("cannot watch {id}")), "{message}");
    assert!(message.contains("cannot look up the video"), "{message}");
    assert!(message.contains("cannot reach the server"), "{message}");
    let message = load("talk", &[]);
    assert!(message.contains("write the link"), "{message}");
    let message = load(id, &["--viewers", "0"]);
    assert!(message.contains("--viewers"), "{message}");
    let message = load(id, &["--for", "4s"]);
    assert!(message.contains("before all viewers have"), "{message}");
    for time in ["5", "m", "-5s", "1.5m", "2h", "18446744073709551615m"] {
        let message = load(id, &[&format!("--for={time}")]);
        assert!(message.contains("for example 90s or 2m"), "{message}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_status_is_reported() {
    let body = r#"{"error":"it is stopping"}"#;
    let (gateway, answering) = node("503 Service Unavailable", body).await;
    let output = cluster_status(&[&gateway], Stdio::piped());
    answering.await.unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let message = String::from_utf8(output.stderr).unwrap();
    assert!(message.contains("it is stopping"), "{message}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_status_that_nobody_reads_is_an_error() {
    let (gateway, answering) = node("200 OK", &status_of(0, None)).await;
    let (reader, writer) = io::pipe().unwrap();
    drop(reader);
    let output = cluster_status(&[&gateway], writer.into());
    answering.await.unwrap();
    let message = String::from_utf8(output.stderr).unwrap();
    assert_eq!(output.status.code(), Some(1), "{message}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_status_comes_from_a_gateway_that_knows_the_leader() {
    let (alone, asked_first) = node("200 OK", &status_of(0, None)).await;
    let (follower, asked_next) = node("200 OK", &status_of(3, Some(2))).await;
    let output = cluster_status(&[NOBODY, &alone, &follower, NOBODY], Stdio::piped());
    asked_first.await.unwrap();
    asked_next.await.unwrap();
    let shown = String::from_utf8(output.stdout).unwrap();
    assert!(shown.starts_with("epoch 3, node 2 leads"), "{shown}");

    let (alone, asked) = node("200 OK", &status_of(0, None)).await;
    let output = cluster_status(&[NOBODY, &alone, NOBODY], Stdio::piped());
    asked.await.unwrap();
    let shown = String::from_utf8(output.stdout).unwrap();
    assert!(shown.starts_with("epoch 0, no leader"), "{shown}");
}
