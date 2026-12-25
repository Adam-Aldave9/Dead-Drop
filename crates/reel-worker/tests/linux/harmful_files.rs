//! Files that are named like videos and make FFmpeg open something else.

use std::{
    net::Ipv4Addr,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use reel_env::Env;
use reel_worker::{Call, CallError, Ffmpeg, Tool};

use super::{Stored, files_in, make, options};

const CLIP: &str = "-f lavfi -i testsrc2=size=64x64:rate=10 -t 1";

async fn call(file: &[u8], tool: Tool, folder: &Path) -> Result<Vec<u8>, CallError> {
    let (chunks, original) = Stored::with(file);
    let ffmpeg = Ffmpeg::open(Env::real(), Arc::new(chunks)).await.unwrap();
    let output_options = options(match tool {
        Tool::Ffmpeg => "-frames:v 1 -f framemd5 -",
        Tool::Ffprobe => "-show_entries stream=codec_name -of csv=p=0",
    });
    let call = Call {
        tool,
        input_options: vec![],
        output_options,
    };
    ffmpeg.call(call, &original, folder).await
}

#[tokio::test]
#[ignore = "needs the FFmpeg of the image"]
async fn the_four_formats_are_read() {
    let folder = tempfile::tempdir().unwrap();
    for (name, codec) in [
        ("clip.mp4", "h264"),
        ("clip.mov", "h264"),
        ("clip.mkv", "h264"),
        ("clip.webm", "vp9"),
    ] {
        let clip = make(folder.path(), name, CLIP);
        let probed = call(&clip, Tool::Ffprobe, folder.path()).await.unwrap();
        assert_eq!(String::from_utf8(probed).unwrap().trim(), codec, "{name}");
        let picture = call(&clip, Tool::Ffmpeg, folder.path()).await.unwrap();
        assert!(!picture.is_empty(), "{name}");
    }
}

#[tokio::test]
#[ignore = "needs the FFmpeg of the image"]
async fn a_file_that_leads_elsewhere_is_refused() {
    let folder = tempfile::tempdir().unwrap();
    make(folder.path(), "secret.mp4", CLIP);
    make(folder.path(), "secret.ts", CLIP);
    let secret = folder.path().join("secret").display().to_string();

    let network = Env::real().network;
    let listener = network
        .listen((Ipv4Addr::LOCALHOST, 0).into())
        .await
        .unwrap();
    let elsewhere = format!("http://{}/secret", listener.local_addr().unwrap());
    let visits = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&visits);
    let counting = tokio::spawn(async move {
        while listener.accept().await.is_ok() {
            counted.fetch_add(1, Ordering::Relaxed);
        }
    });

    let playlist = |target: &str| {
        format!("#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXTINF:1,\n{target}.ts\n#EXT-X-ENDLIST\n")
    };
    let script = |target: &str| format!("ffconcat version 1.0\nfile '{target}.mp4'\n");
    let image = make(
        folder.path(),
        "image.png",
        "-f lavfi -i testsrc2=size=64x64 -frames:v 1",
    );
    for (name, file) in [
        ("script to a file", script(&secret).into_bytes()),
        ("script to an address", script(&elsewhere).into_bytes()),
        ("playlist to a file", playlist(&secret).into_bytes()),
        ("playlist to an address", playlist(&elsewhere).into_bytes()),
        ("image", image),
        ("text", b"This is not a video.".repeat(100)),
    ] {
        for tool in [Tool::Ffprobe, Tool::Ffmpeg] {
            let refused = call(&file, tool, folder.path()).await;
            let Err(CallError::Failed(reason)) = refused else {
                panic!("{name}, {tool}: {refused:?}");
            };
            println!("{name}, {tool}: {reason:?}");
            assert!(!reason.as_str().contains("127.0.0.1"), "{reason}");
        }
    }
    assert_eq!(visits.load(Ordering::Relaxed), 0);
    counting.abort();
    let own = ["image.png", "secret.mp4", "secret.ts"];
    assert_eq!(
        files_in(folder.path()),
        own.map(|name| folder.path().join(name))
    );
}
