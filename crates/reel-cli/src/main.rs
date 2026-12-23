use std::{
    io::{self, IsTerminal},
    path::PathBuf,
};

use anyhow::Context;
use clap::{Parser, Subcommand};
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

        /// Address of a Reel node.
        #[arg(
            long,
            env = "REEL_GATEWAY",
            default_value = "http://127.0.0.1:8080",
            value_name = "URL"
        )]
        gateway: Gateway,
    },
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    match Args::parse().command {
        Command::Put { file, gateway } => put(file, gateway).await,
    }
}

async fn put(file: PathBuf, gateway: Gateway) -> anyhow::Result<()> {
    let result = reel_cli::put(Env::real(), gateway.clone(), &file, show).await;
    if io::stderr().is_terminal() {
        eprintln!();
    }
    let video = result.with_context(|| format!("cannot upload {}", file.display()))?;
    println!("{gateway}/v1/videos/{}/original", video.id);
    Ok(())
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
