use std::{
    pin::pin,
    sync::{
        Mutex, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Method, Request, StatusCode,
    client::conn::http1,
    header::{CONTENT_TYPE, HOST},
    http,
};
use hyper_util::rt::TokioIo;
use reel_env::Env;
use reel_types::{RequestId, api::Failure};
use serde::de::DeserializeOwned;
use tokio::time::Instant;

use crate::{
    Gateway, Gateways, Progress, PutError, StatusError,
    error::{Refusal, RequestError},
};

const CONNECT_TIME: Duration = Duration::from_secs(5);
/// The gateway gives a body the same time to arrive.
const REQUEST_TIME: Duration = Duration::from_secs(60);
/// A node answers in one second, even if it finds no leader.
const STATUS_TIME: Duration = Duration::from_secs(5);
const PATIENCE: Duration = Duration::from_secs(120);
const FIRST_PAUSE: Duration = Duration::from_millis(200);
const LONGEST_PAUSE: Duration = Duration::from_secs(5);
/// Room for the hashes of the largest file, when all of its parts are missing.
const MAX_ANSWER: usize = 2 * 1024 * 1024;

pub(crate) type Report = Box<dyn Fn(Progress<'_>) + Send + Sync>;

/// Repeats each request until a gateway gives a final answer, or until nothing has
/// progressed for two minutes. It stays with one gateway until that one fails.
pub(crate) struct Client {
    env: Env,
    gateways: Gateways,
    turn: AtomicUsize,
    report: Report,
    last_progress: Mutex<Instant>,
}

pub(crate) struct Answer {
    pub(crate) status: StatusCode,
    body: Bytes,
}

impl Answer {
    pub(crate) fn json<T: DeserializeOwned>(&self) -> Result<T, PutError> {
        Ok(serde_json::from_slice(&self.body)?)
    }

    pub(crate) fn accepted<T: DeserializeOwned>(&self) -> Result<T, PutError> {
        if self.status.is_success() {
            self.json()
        } else {
            Err(self.refusal().into())
        }
    }

    fn refusal(&self) -> Refusal {
        let reason = match serde_json::from_slice::<Failure>(&self.body) {
            Ok(failure) => failure.error,
            Err(_) => "it gave no reason".to_owned(),
        };
        Refusal {
            status: self.status,
            reason,
        }
    }

    fn may_change(&self) -> bool {
        match self.status {
            StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS => true,
            StatusCode::INSUFFICIENT_STORAGE => false,
            status => status.is_server_error(),
        }
    }
}

impl Client {
    pub(crate) fn new(env: Env, gateways: Gateways, report: Report) -> Self {
        Self {
            last_progress: Mutex::new(env.clock.instant()),
            env,
            gateways,
            turn: AtomicUsize::new(0),
            report,
        }
    }

    pub(crate) fn new_request_id(&self) -> RequestId {
        RequestId::from_bytes(self.env.random_bytes())
    }

    /// The gateway that is in use, which is the one that gave the last answer.
    pub(crate) fn gateway(&self) -> &Gateway {
        self.gateways.turn(self.turn.load(Ordering::Relaxed))
    }

    /// Asks only once, because the answer is about this moment.
    pub(crate) async fn get<T: DeserializeOwned>(
        &self,
        gateway: &Gateway,
        path: &str,
    ) -> Result<T, StatusError> {
        let request = request(Method::GET, path)
            .header(HOST, gateway.host_header()?)
            .body(Full::default())?;
        let exchange = self.exchange(gateway, request);
        let exchange = self.env.timeout(STATUS_TIME, exchange);
        let answer = exchange.await.map_err(RequestError::from)??;
        if answer.status.is_success() {
            Ok(serde_json::from_slice(&answer.body)?)
        } else {
            Err(RequestError::from(answer.refusal()).into())
        }
    }

    pub(crate) async fn post(
        &self,
        path: &str,
        request_id: RequestId,
        json: Bytes,
    ) -> Result<Answer, PutError> {
        let request = request(Method::POST, path)
            .header("idempotency-key", request_id.to_string())
            .header(CONTENT_TYPE, "application/json");
        self.send(request.body(Full::new(json))?).await
    }

    pub(crate) async fn put(&self, path: &str, data: Bytes) -> Result<Answer, PutError> {
        let request = request(Method::PUT, path).body(Full::new(data))?;
        self.send(request).await
    }

    pub(crate) fn progress(&self, progress: Progress<'_>) {
        *self
            .last_progress
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = self.env.clock.instant();
        (self.report)(progress);
    }

    /// Waits before another try, longer after each failure.
    pub(crate) async fn pause(
        &self,
        failures: &mut u32,
        error: RequestError,
    ) -> Result<(), PutError> {
        (self.report)(Progress::Waiting(&error));
        let longest = FIRST_PAUSE
            .saturating_mul(1 << (*failures).min(8))
            .min(LONGEST_PAUSE);
        *failures = failures.saturating_add(1);
        let [random] = self.env.random_bytes();
        let pause = longest / 2 + longest / 2 * u32::from(random) / 255;
        self.env.clock.sleep(pause.min(self.time_left())).await;
        if self.time_left().is_zero() {
            return Err(PutError::Stalled(error));
        }
        Ok(())
    }

    fn time_left(&self) -> Duration {
        let last_progress = *self
            .last_progress
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        PATIENCE.saturating_sub(self.env.clock.instant() - last_progress)
    }

    async fn send(&self, request: Request<Full<Bytes>>) -> Result<Answer, PutError> {
        let mut failures = 0;
        loop {
            let limit = REQUEST_TIME.min(self.time_left());
            let turn = self.turn.load(Ordering::Relaxed);
            let gateway = self.gateways.turn(turn);
            let mut request = request.clone();
            request.headers_mut().insert(HOST, gateway.host_header()?);
            let exchange = self.exchange(gateway, request);
            let error = match self.env.timeout(limit, exchange).await {
                Ok(Ok(answer)) if answer.may_change() => answer.refusal().into(),
                Ok(Ok(answer)) => return Ok(answer),
                Ok(Err(error)) => error,
                Err(timed_out) => timed_out.into(),
            };
            // Of several requests that fail together, only one moves on to the next gateway.
            let _ = self.turn.compare_exchange(
                turn,
                turn.wrapping_add(1),
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
            self.pause(&mut failures, error).await?;
        }
    }

    async fn exchange(
        &self,
        gateway: &Gateway,
        request: Request<Full<Bytes>>,
    ) -> Result<Answer, RequestError> {
        let network = &self.env.network;
        let connecting = network.connect(gateway.host(), gateway.port());
        let stream = self
            .env
            .timeout(CONNECT_TIME, connecting)
            .await?
            .map_err(RequestError::Unreachable)?;
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await.map_err(cut)?;
        let mut answering = pin!(async move {
            let (head, body) = sender
                .send_request(request)
                .await
                .map_err(cut)?
                .into_parts();
            let body = Limited::new(body, MAX_ANSWER).collect().await;
            Ok(Answer {
                status: head.status,
                body: body.map_err(RequestError::Cut)?.to_bytes(),
            })
        });
        // Data moves only while the connection is polled. If it ends first, the answer or
        // the reason why there is none has already arrived.
        tokio::select! {
            biased;
            answer = &mut answering => answer,
            _ = connection => answering.await,
        }
    }
}

fn request(method: Method, path: &str) -> http::request::Builder {
    Request::builder().method(method).uri(path)
}

fn cut(error: hyper::Error) -> RequestError {
    RequestError::Cut(error.into())
}
