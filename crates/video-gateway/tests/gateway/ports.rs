//! What each of the two ports answers, and to whom.

use video_types::{OwnerKey, VideoId};

use crate::library::{Answer, KEY, NEW, TALK, UNKNOWN, exchange, routers};

const ID: &str = "00112233445566778899aabbccddeeff";

#[derive(Debug, Clone, Copy)]
enum Port {
    Public,
    Admin,
}

const BOTH: [Port; 2] = [Port::Public, Port::Admin];

/// `more` are further lines of the head.
async fn ask(port: Port, method: &str, path: &str, more: &str) -> Answer {
    let routers = routers(|_| {});
    let router = match port {
        Port::Public => routers.public,
        Port::Admin => routers.admin,
    };
    let request =
        format!("{method} {path} HTTP/1.1\r\nconnection: close\r\ncontent-length: 0\r\n{more}\r\n");
    exchange(router, request).await
}

fn with_key(key: &OwnerKey) -> String {
    format!("host: gateway\r\nvideo-owner-key: {key}\r\n")
}

fn details(video: VideoId) -> String {
    format!("/v1/videos/{video}")
}

#[tokio::test]
async fn only_the_admin_port_lists_videos_and_shows_the_cluster() {
    let host = "host: gateway\r\n";
    for path in ["/v1/videos", "/v1/cluster"] {
        let answer = ask(Port::Public, "GET", path, host).await;
        answer.assert_refused(404, "nothing at this address");
        assert_eq!(
            ask(Port::Admin, "GET", path, host).await.status,
            200,
            "{path}"
        );
    }
    for path in ["/v1/cluster/viewers", "/v1/cluster/events"] {
        let answer = ask(Port::Public, "GET", path, host).await;
        answer.assert_refused(404, "nothing at this address");
        let answer = ask(Port::Admin, "GET", path, host).await;
        answer.assert_refused(503, "has no analytics node");
    }
    for path in ["/v1/videos", "/v1/cluster"] {
        for method in ["POST", "DELETE"] {
            let answer = ask(Port::Public, method, path, host).await;
            answer.assert_refused(404, "nothing at this address");
            let answer = ask(Port::Admin, method, path, host).await;
            answer.assert_refused(405, "does not support the method");
        }
    }
}

#[tokio::test]
async fn both_ports_take_uploads_and_play_videos() {
    let host = "host: gateway\r\n";
    let video = details(TALK);
    for port in BOTH {
        for (path, status) in [
            ("/v1/limits", 200),
            (&*video, 200),
            (&format!("{video}/original"), 200),
            (&format!("{video}/download"), 200),
            (&format!("{video}/master.m3u8"), 200),
            (&format!("{video}/hls/1/360p.m3u8"), 200),
            (&format!("{video}/hls/1/360p/0.m4s"), 200),
            (&format!("{video}/analytics"), 503),
            ("/readyz", 503),
        ] {
            let answer = ask(port, "GET", path, host).await;
            assert_eq!(answer.status, status, "{port:?} {path}: {}", answer.body);
        }
        for (method, path, status) in [
            // This gateway saves nothing, so it gets past the ports and no further.
            ("POST", "/v1/uploads", 503),
            ("PUT", &*format!("/v1/uploads/{ID}/parts/0"), 400),
            ("POST", &format!("/v1/uploads/{ID}/commit"), 415),
            ("POST", &format!("{video}/events"), 415),
        ] {
            let answer = ask(port, method, path, host).await;
            assert_eq!(answer.status, status, "{port:?} {path}: {}", answer.body);
        }
    }
}

#[tokio::test]
async fn only_the_uploader_changes_a_video_through_the_public_port() {
    let nobody = "host: gateway\r\n".to_owned();
    let other = with_key(&OwnerKey::from_bytes([8; 16]));
    let uploader = with_key(&KEY);
    for (method, path, done) in [("DELETE", "", 204), ("POST", "/process", 202)] {
        let change = async |port, video, more: &str| {
            let path = format!("{}{path}", details(video));
            ask(port, method, &path, more).await
        };
        assert_eq!(change(Port::Public, TALK, &uploader).await.status, done);
        for (video, more) in [
            (TALK, &nobody),
            (TALK, &other),
            (NEW, &nobody),
            (NEW, &uploader),
        ] {
            let answer = change(Port::Public, video, more).await;
            answer.assert_refused(403, "only whoever uploaded this video");
            assert_eq!(change(Port::Admin, video, more).await.status, done);
        }
        let answer = change(Port::Public, UNKNOWN, &uploader).await;
        answer.assert_refused(404, "no such video");
        let answer = change(Port::Public, TALK, "video-owner-key: 09\r\n").await;
        answer.assert_refused(400, "Video-Owner-Key");
    }
}

#[tokio::test]
async fn a_video_says_whether_it_belongs_to_the_key() {
    let other = with_key(&OwnerKey::from_bytes([8; 16]));
    let uploader = with_key(&KEY);
    for port in BOTH {
        for (video, more, yours) in [
            (TALK, &uploader, Some("true")),
            (TALK, &other, Some("false")),
            (NEW, &uploader, Some("false")),
            (TALK, &String::new(), None),
        ] {
            let answer = ask(port, "GET", &details(video), more).await;
            assert_eq!(answer.status, 200, "{}", answer.body);
            let said = answer.body.split_once(r#""yours":"#);
            let said = said.map(|(_, rest)| rest.trim_end_matches('}'));
            assert_eq!(said, yours, "{}", answer.body);
        }
        let answer = ask(port, "GET", &details(TALK), "video-owner-key: 09\r\n").await;
        answer.assert_refused(400, "Video-Owner-Key");
    }
}

#[tokio::test]
async fn the_admin_port_has_no_domain_name() {
    let path = details(NEW);
    for host in [
        "",
        "host: localhost:8090\r\n",
        "host: node-1:8090\r\n",
        "host: 127.0.0.1:8090\r\n",
        "host: [::1]:8090\r\n",
    ] {
        assert_eq!(
            ask(Port::Admin, "GET", "/v1/videos", host).await.status,
            200,
            "{host}"
        );
        assert_eq!(
            ask(Port::Admin, "DELETE", &path, host).await.status,
            204,
            "{host}"
        );
    }
    for host in [
        "host: evil.example\r\n",
        "host: evil.example:8090\r\n",
        "host: 127.0.0.1.evil.example:8090\r\n",
        "host: localhost\r\nhost: evil.example\r\n",
    ] {
        for (method, path) in [
            ("GET", "/v1/videos"),
            ("GET", "/nothing"),
            ("POST", "/v1/videos"),
            ("DELETE", &*path),
        ] {
            let answer = ask(Port::Admin, method, path, host).await;
            answer.assert_refused(403, "domain name");
        }
        let watched = ask(Port::Public, "GET", &details(TALK), host).await;
        assert_eq!(watched.status, 200, "{host}");
    }
    let full = "http://evil.example/v1/videos";
    let answer = ask(Port::Admin, "GET", full, "host: localhost\r\n").await;
    answer.assert_refused(403, "domain name");
}
