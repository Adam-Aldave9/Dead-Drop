//! Runs the real `reeld` program.

#![allow(
    clippy::unwrap_used,
    reason = "Clippy exempts test functions, but not their helpers"
)]

use std::{
    io::{BufRead, BufReader},
    process::{Child, Command, Stdio},
    time::Duration,
};

use http_body_util::Empty;
use hyper::{Request, StatusCode, body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use reel_env::Env;

struct Node {
    process: Child,
    port: u16,
}

impl Node {
    fn start() -> Self {
        let mut process = Command::new(env!("CARGO_BIN_EXE_reeld"))
            .args(["--listen", "127.0.0.1:0"])
            .env_remove("RUST_LOG")
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut log = String::new();
        BufReader::new(process.stdout.take().unwrap())
            .read_line(&mut log)
            .unwrap();
        let (_, address) = log.trim().split_once("address=127.0.0.1:").unwrap();
        Self {
            port: address.parse().unwrap(),
            process,
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

#[tokio::test]
async fn it_answers_http() {
    let node = Node::start();
    let env = Env::real();
    let limit = Duration::from_secs(10);
    let connecting = env.network.connect("127.0.0.1", node.port);
    let stream = env.timeout(limit, connecting).await.unwrap().unwrap();
    let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await.unwrap();
    let connection = tokio::spawn(connection);

    let request = Request::get("/")
        .header("host", "node")
        .body(Empty::<Bytes>::new())
        .unwrap();
    let response = env.timeout(limit, sender.send_request(request)).await;
    assert_eq!(response.unwrap().unwrap().status(), StatusCode::NOT_FOUND);
    drop(sender);
    connection.await.unwrap().unwrap();
}
