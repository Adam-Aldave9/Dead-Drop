#![allow(
    clippy::disallowed_methods,
    reason = "the only crate that may touch the real clock, disk, network and randomness"
)]

use std::{io, net::SocketAddr};

use tokio::net::TcpListener;

pub async fn listen(address: SocketAddr) -> io::Result<TcpListener> {
    TcpListener::bind(address).await
}
