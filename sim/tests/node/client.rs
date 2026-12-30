use std::time::Duration;

use http_body_util::{BodyExt, Full};
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    client::conn::http1,
};
use hyper_util::rt::TokioIo;
use serde::de::DeserializeOwned;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use video_env::{Env, sim::SimDisk};
use video_types::{
    ChunkId, UploadId, VideoId,
    api::{ClusterStatus, CommitUpload, Failure, OpenedUpload, StoredPart, VideoInfo, VideoList},
};

use crate::{ADMIN_PORT, GATEWAY, NODES, PORT};

const POLL: Duration = Duration::from_millis(100);

pub struct Client {
    pub env: Env,
    gateway: &'static str,
    port: u16,
}

pub struct Answer {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
}

impl Answer {
    pub fn json<T: DeserializeOwned>(&self) -> T {
        serde_json::from_slice(&self.body).unwrap()
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(|value| value.to_str().unwrap())
    }

    #[track_caller]
    pub fn assert_refused(&self, status: u16) {
        assert_eq!(self.status, status, "{:?}", self.body);
        assert!(!self.json::<Failure>().error.is_empty());
    }
}

pub fn request(method: Method, path: &str, body: impl Into<Bytes>) -> Request<Full<Bytes>> {
    Request::builder()
        .method(method)
        .uri(path)
        .header("host", GATEWAY)
        .body(Full::new(body.into()))
        .unwrap()
}

pub fn with(
    mut request: Request<Full<Bytes>>,
    name: &'static str,
    value: &str,
) -> Request<Full<Bytes>> {
    request.headers_mut().insert(name, value.parse().unwrap());
    request
}

pub fn part(upload: UploadId, number: usize, data: impl Into<Bytes>) -> Request<Full<Bytes>> {
    let path = format!("/v1/uploads/{upload}/parts/{number}");
    request(Method::PUT, &path, data)
}

pub fn commit(upload: UploadId, commit: &CommitUpload) -> Request<Full<Bytes>> {
    let path = format!("/v1/uploads/{upload}/commit");
    let json = serde_json::to_vec(commit).unwrap();
    with(
        request(Method::POST, &path, json),
        "content-type",
        "application/json",
    )
}

pub fn mp4(title: &str, parts: Vec<ChunkId>) -> CommitUpload {
    CommitUpload {
        title: title.into(),
        name: "talk.mp4".into(),
        media_type: "video/mp4".into(),
        parts,
    }
}

pub fn original(id: VideoId) -> String {
    format!("/v1/videos/{id}/original")
}

pub fn download(id: VideoId) -> String {
    format!("/v1/videos/{id}/download")
}

impl Client {
    pub fn new() -> Self {
        Self::of(GATEWAY)
    }

    pub fn of(gateway: &'static str) -> Self {
        Self {
            env: Env::simulated(2, SimDisk::new()),
            gateway,
            port: PORT,
        }
    }

    /// The same client at the admin port.
    pub fn admin(&self) -> Self {
        Self {
            env: self.env.clone(),
            gateway: self.gateway,
            port: ADMIN_PORT,
        }
    }

    /// Waits until the nodes know each other, because a new group takes no uploads at first.
    pub async fn ready(&self) {
        while !self.can_connect().await || self.cluster().await.nodes.len() < NODES.len() {
            self.env.clock.sleep(POLL).await;
        }
        // A node hears of a new cluster map with its next check-in.
        self.wait(2).await;
    }

    pub async fn cluster(&self) -> ClusterStatus {
        self.admin().get("/v1/cluster").await.json()
    }

    /// Which node leads, counted from zero.
    pub async fn leader(&self) -> usize {
        self.cluster().await.leader.unwrap().get() as usize - 1
    }

    /// The gateway lists what it has applied, which can be a moment behind the leader.
    pub async fn videos(&self) -> Vec<VideoInfo> {
        self.wait(1).await;
        let answer = self.admin().get("/v1/videos").await;
        answer.json::<VideoList>().videos
    }

    pub async fn can_connect(&self) -> bool {
        let connecting = self.env.network.connect(self.gateway, self.port);
        let connected = self.env.timeout(Duration::from_secs(1), connecting).await;
        matches!(connected, Ok(Ok(_)))
    }

    pub async fn wait(&self, seconds: u64) {
        self.env.clock.sleep(Duration::from_secs(seconds)).await;
    }

    /// Uses a new connection, and leaves the body for the caller to read.
    pub async fn start(&self, request: Request<Full<Bytes>>) -> Response<Incoming> {
        let connecting = self.env.network.connect(self.gateway, self.port);
        let stream = connecting.await.unwrap();
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await.unwrap();
        tokio::spawn(connection);
        sender.send_request(request).await.unwrap()
    }

    pub async fn send(&self, request: Request<Full<Bytes>>) -> Answer {
        let (head, body) = self.start(request).await.into_parts();
        Answer {
            status: head.status,
            headers: head.headers,
            body: body.collect().await.unwrap().to_bytes(),
        }
    }

    pub async fn get(&self, path: &str) -> Answer {
        self.send(request(Method::GET, path, "")).await
    }

    pub async fn open(&self) -> OpenedUpload {
        let answer = self.send(request(Method::POST, "/v1/uploads", "")).await;
        assert_eq!(answer.status, StatusCode::CREATED);
        answer.json()
    }

    pub async fn store(&self, upload: UploadId, number: usize, data: &[u8]) -> ChunkId {
        let answer = self.send(part(upload, number, data.to_vec())).await;
        assert_eq!(answer.status, StatusCode::OK, "{:?}", answer.body);
        let hash = answer.json::<StoredPart>().hash;
        assert_eq!(hash, ChunkId::of(data));
        hash
    }

    pub async fn upload(&self, title: &str, data: &[u8]) -> VideoInfo {
        let upload = self.open().await;
        let mut parts = Vec::new();
        for (number, data) in data.chunks(upload.part_size as usize).enumerate() {
            parts.push(self.store(upload.id, number, data).await);
        }
        let answer = self.send(commit(upload.id, &mp4(title, parts))).await;
        assert_eq!(answer.status, StatusCode::OK, "{:?}", answer.body);
        answer.json()
    }

    /// Sends a part exactly as written, and returns everything that comes back.
    pub async fn store_raw(&self, upload: UploadId, length: &str, body: &str) -> String {
        let connecting = self.env.network.connect(self.gateway, self.port);
        let mut stream = connecting.await.unwrap();
        let request = format!(
            "PUT /v1/uploads/{upload}/parts/0 HTTP/1.1\r\nhost: {GATEWAY}\r\nconnection: close\r\n{length}\r\n\r\n{body}"
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).await.unwrap();
        answer
    }
}
