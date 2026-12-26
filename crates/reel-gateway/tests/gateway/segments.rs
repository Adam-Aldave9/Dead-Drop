use crate::library::{Answer, NODE, TALK, send};

async fn get(path: &str) -> Answer {
    let path = format!("/v1/videos/{TALK}/{path}");
    send(format!(
        "GET {path} HTTP/1.1\r\nhost: gateway\r\nconnection: close\r\n\r\n"
    ))
    .await
}

#[tokio::test]
async fn a_segment_names_the_node_that_had_it() {
    let node = NODE.to_string();
    for path in ["hls/1/360p/0.m4s", "hls/1/360p/init-0.mp4"] {
        let answer = get(path).await;
        assert_eq!((answer.status, &*answer.body), (200, "data"), "{path}");
        assert_eq!(answer.header("reel-node"), Some(&*node), "{path}");
        assert_eq!(answer.header("content-type"), Some("video/mp4"), "{path}");
    }
    for path in ["master.m3u8", "hls/1/360p.m3u8", "hls/1/360p/9.m4s"] {
        assert_eq!(get(path).await.header("reel-node"), None, "{path}");
    }
}
