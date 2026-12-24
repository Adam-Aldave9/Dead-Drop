use std::{
    io::{self, IsTerminal, Write},
    path::PathBuf,
};

use anyhow::Context;
use clap::{Args as Arguments, Parser, Subcommand};
use reel_cli::{Gateway, Progress};
use reel_env::Env;

#[derive(Parser)]
#[command(name = "reel", version, about)]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Upload a video and print its address. If this is interrupted, run it again: it sends
    /// only the parts that the server lacks.
    Put {
        /// The video. Its name becomes the title.
        file: PathBuf,

        #[command(flatten)]
        server: Server,
    },

    /// Look at the cluster.
    #[command(subcommand)]
    Cluster(ClusterCommand),
}

#[derive(Subcommand)]
enum ClusterCommand {
    /// Show which node leads, which nodes respond, and what each one stores.
    Status {
        #[command(flatten)]
        server: Server,
    },
}

#[derive(Arguments)]
struct Server {
    /// Address of a Reel node.
    #[arg(
        long,
        env = "REEL_GATEWAY",
        default_value = "http://127.0.0.1:8080",
        value_name = "URL"
    )]
    gateway: Gateway,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    match Args::parse().command {
        Command::Put { file, server } => put(file, server.gateway).await,
        Command::Cluster(ClusterCommand::Status { server }) => status(server.gateway).await,
    }
}

async fn status(gateway: Gateway) -> anyhow::Result<()> {
    let status = reel_cli::cluster_status(Env::real(), gateway.clone()).await;
    let status = status.with_context(|| format!("cannot ask {gateway} about the cluster"))?;
    print(&reel_cli::table(&status))
}

async fn put(file: PathBuf, gateway: Gateway) -> anyhow::Result<()> {
    let result = reel_cli::put(Env::real(), gateway.clone(), &file, show).await;
    if io::stderr().is_terminal() {
        eprintln!();
    }
    let video = result.with_context(|| format!("cannot upload {}", file.display()))?;
    print(&format!("{gateway}/v1/videos/{}/original\n", video.id))
}

/// Unlike `print!`, it does not panic if nobody reads the output.
fn print(text: &str) -> anyhow::Result<()> {
    Ok(io::stdout().write_all(text.as_bytes())?)
}

/// Keeps one line of a terminal up to date.
fn show(progress: Progress<'_>) {
    if !io::stderr().is_terminal() {
        return;
    }
    let line = match progress {
        Progress::Read { parts, of } => format!("read {parts} of {of} parts"),
        Progress::Sent { parts, of } => format!("sent {parts} of {of} missing parts"),
        Progress::Waiting(error) => format!("{error}; trying again"),
    };
    eprint!("\r\x1b[K{line}");
}
