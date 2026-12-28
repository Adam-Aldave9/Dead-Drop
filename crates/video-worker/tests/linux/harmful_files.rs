//! Files that are named like videos and make FFmpeg open something else.

use std::{
    net::Ipv4Addr,
    path::Path,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use video_env::Env;
use video_worker::{Call, CallError, Ffmpeg, Tool};

use super::{Stored, files_in, make, options};

const CLIP: &str = "-f lavfi -i testsrc2=size=64x64:rate=10 -t 1";

async fn call(file: &[u8], tool: Tool, folder: &Path) -> Result<Vec<u8>, CallError> {
    call_with(file, tool, "", folder).await
}

async fn call_with(
    file: &[u8],
    tool: Tool,
    input_options: &str,
    folder: &Path,
) -> Result<Vec<u8>, CallError> {
    let (chunks, original) = Stored::with(file);
    let ffmpeg = Ffmpeg::open(Env::real(), Arc::new(chunks)).await.unwrap();
    let output_options = options(match tool {
        Tool::Ffmpeg => "-frames:v 1 -f framemd5 -",
        Tool::Ffprobe => "-show_entries stream=codec_name -of csv=p=0",
    });
    let call = Call {
        tool,
        input_options: options(input_options),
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

/// Makes a MOV file say that its pictures are in another file, as an alias of classic Mac OS.
fn point_elsewhere(file: &[u8], target: &str) -> Vec<u8> {
    let mut alias = vec![0; 4 + 10 + 28 + 12 + 64 + 16 + 4 + 16];
    let mut path = target.as_bytes().to_vec();
    path.resize(target.len().next_multiple_of(2), 0);
    // An absolute path, and the end of the list.
    alias.extend([0, 2]);
    alias.extend((path.len() as u16).to_be_bytes());
    alias.extend(path);
    alias.extend([0xff, 0xff, 0, 0]);
    let mut entry = (alias.len() as u32 + 8).to_be_bytes().to_vec();
    entry.extend(b"alis");
    entry.extend(alias);

    let mut changed = file.to_vec();
    let mut start = 0;
    let mut end = file.len();
    let boxes = ["moov", "trak", "mdia", "minf", "dinf", "dref"];
    for name in boxes {
        let size = |at: usize| u32::from_be_bytes(file[at..at + 4].try_into().unwrap()) as usize;
        while &file[start + 4..start + 8] != name.as_bytes() {
            start += size(start);
            assert!(start < end, "{name}");
        }
        end = start + size(start);
        let longer = (end - start + entry.len() - 12) as u32;
        changed[start..start + 4].copy_from_slice(&longer.to_be_bytes());
        start += 8;
    }
    // Behind a version and the number of entries, which is 1.
    assert_eq!(&file[start + 12..start + 16], b"url ");
    changed.splice(start + 8..start + 20, entry);
    changed
}

#[tokio::test]
#[ignore = "needs the FFmpeg of the image"]
async fn a_mov_file_cannot_show_pictures_of_another_file() {
    let folder = tempfile::tempdir().unwrap();
    let folder = folder.path();
    // Without compression, both files have their pictures at the same places.
    let plain =
        |color| format!("-f lavfi -i color={color}:s=64x64:r=10:d=1 -c:v rawvideo -pix_fmt rgb24");
    let own = make(folder, "own.mov", &plain("blue"));
    let secret = make(folder, "secret.mov", &plain("red"));
    let shown = call(&secret, Tool::Ffmpeg, folder).await.unwrap();
    let secret_picture = checksum(&shown).unwrap();

    let path = folder.join("secret.mov").display().to_string();
    let harmful = point_elsewhere(&own, &path);
    let on_disk = folder.join("harmful.mov");
    let written = Env::real().disk.create_new(&on_disk).unwrap();
    written.write_at(0, &harmful).unwrap();
    let follow = "-enable_drefs 1 -use_absolute_path 1";
    let shown = Command::new("ffmpeg")
        .args(["-v", "error"])
        .args(follow.split_whitespace())
        .arg("-i")
        .arg(&on_disk)
        .args("-frames:v 1 -f framemd5 -".split_whitespace())
        .output()
        .unwrap();
    assert_eq!(checksum(&shown.stdout), Some(secret_picture.clone()));

    let shown = call(&harmful, Tool::Ffmpeg, folder).await.unwrap();
    assert_eq!(checksum(&shown), None);
    // Even with these options, FFmpeg may not open a file.
    let shown = call_with(&harmful, Tool::Ffmpeg, follow, folder).await;
    let picture = shown.ok().and_then(|it| checksum(&it));
    assert_ne!(picture, Some(secret_picture));
}

/// Of the only picture that `framemd5` lists.
fn checksum(listing: &[u8]) -> Option<String> {
    let listing = String::from_utf8(listing.to_vec()).unwrap();
    let picture = listing.lines().find(|line| !line.starts_with('#'))?;
    Some(picture.rsplit(',').next()?.trim().to_owned())
}
