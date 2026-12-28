use std::{
    io::{self, IsTerminal, Write},
    num::NonZeroU32,
    path::PathBuf,
    time::Duration,
};

use anyhow::Context;
use clap::{Args as Arguments, Parser, Subcommand};
use video_cli::{Crowd, Gateways, Progress, Uploaded, VideoLink};
use video_env::Env;
use video_types::VideoId;

#[derive(Parser)]
#[command(name = "video", version, about)]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Upload a video and print the link to its page. If this is interrupted, run it again: it sends
    /// only the parts that the server lacks. A second link goes to stderr. Keep it, because only with
    /// that one can you delete the video later.
    Put {
        /// The video. Its name becomes the title.
        file: PathBuf,

        #[command(flatten)]
        server: Server,
    },

    /// Let many viewers watch a video at once, and print how it went. Each one plays it once, from
    /// beginning to end, unless `--for` says how long this goes on.
    Load {
        /// The link to the page of the video, or its ID. `--gateway` says which nodes to ask.
        video: VideoLink,

        /// How many watch at a time, each starting at another node if there are several.
        #[arg(long, default_value = "20", value_name = "NUMBER")]
        viewers: NonZeroU32,

        /// How long it takes until all of them have started, for example 90s or 2m.
        #[arg(long, default_value = "5s", value_name = "TIME", value_parser = duration)]
        over: Duration,

        /// When everyone leaves, for example after 5m. Until then, a new viewer takes the place of
        /// each one that reaches the end.
        #[arg(long = "for", value_name = "TIME", value_parser = duration)]
        length: Option<Duration>,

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
        /// Admin address of a node, or of several with commas between them. When one fails,
        /// the next one takes over.
        #[arg(
            long,
            env = "VIDEO_ADMIN",
            default_value = "http://127.0.0.1:8090",
            value_name = "URL"
        )]
        admin: Gateways,
    },
}

#[derive(Arguments)]
struct Server {
    /// Address of a node, or of several with commas between them. When one fails, the next
    /// one takes over.
    #[arg(
        long,
        env = "VIDEO_GATEWAY",
        default_value = "http://127.0.0.1:8080",
        value_name = "URL"
    )]
    gateway: Gateways,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    match Args::parse().command {
        Command::Put { file, server } => put(file, server.gateway).await,
        Command::Load {
            video,
            viewers,
            over,
            length,
            server,
        } => {
            let crowd = Crowd {
                viewers,
                over,
                length,
            };
            load(video.id, crowd, server.gateway).await
        }
        Command::Cluster(ClusterCommand::Status { admin }) => status(admin).await,
    }
}

async fn status(gateways: Gateways) -> anyhow::Result<()> {
    let status = video_cli::cluster_status(Env::real(), gateways.clone()).await;
    let status = status.with_context(|| format!("cannot ask {gateways} about the cluster"))?;
    print(&video_cli::table(&status))
}

fn duration(text: &str) -> Result<Duration, &'static str> {
    let read = || {
        let (number, seconds) = match text.strip_suffix('m') {
            Some(minutes) => (minutes, 60),
            None => (text.strip_suffix('s')?, 1),
        };
        let number: u64 = number.parse().ok()?;
        number.checked_mul(seconds).map(Duration::from_secs)
    };
    read().ok_or("write it as seconds or minutes, for example 90s or 2m")
}

async fn load(video: VideoId, crowd: Crowd, gateways: Gateways) -> anyhow::Result<()> {
    let load = video_cli::load(Env::real(), gateways, video, crowd).await;
    let load = load.with_context(|| format!("cannot watch {video}"))?;
    print(&video_cli::summary(&load))?;
    let (gave_up, viewers) = (load.gave_up().count(), load.viewers.len());
    anyhow::ensure!(gave_up == 0, "{gave_up} of {viewers} viewers gave up");
    Ok(())
}

async fn put(file: PathBuf, gateways: Gateways) -> anyhow::Result<()> {
    let result = video_cli::put(Env::real(), gateways, &file, show).await;
    if io::stderr().is_terminal() {
        eprintln!();
    }
    let uploaded = result.with_context(|| format!("cannot upload {}", file.display()))?;
    let link = VideoLink {
        id: uploaded.video.id,
    };
    let Uploaded { gateway, key, .. } = uploaded;
    eprintln!(
        "To delete the video later: {}",
        link.to_manage(&gateway, &key)
    );
    print(&format!("{}\n", link.at(&gateway)))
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
