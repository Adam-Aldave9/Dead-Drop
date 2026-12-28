use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
};

use axum::{
    extract::State,
    http::{
        HeaderName, HeaderValue, Method, Uri,
        header::{CACHE_CONTROL, CONTENT_TYPE, REFERRER_POLICY, X_CONTENT_TYPE_OPTIONS},
    },
    response::{IntoResponse, Response},
};
use hyper::body::Bytes;
use video_env::{Disk, EntryKind, Env, JobLost};

use crate::{FOR_GOOD, Gateway, error::ApiError, port::Port};

/// Every page is this file, and looks at its own address to find out what to show.
const START: &str = "/index.html";
const ADMIN: &str = "/admin";
/// The page of a video. Its ID follows, but the page also has a sentence for anything else.
const VIDEOS: &str = "/f/";
/// The build puts a hash of each file here into its name.
const NAMED_BY_CONTENT: &str = "/assets/";

/// Whoever knows the address of a video can watch it, so no other site may learn it.
const SECRET_ADDRESS: [(HeaderName, HeaderValue); 2] = [
    (REFERRER_POLICY, HeaderValue::from_static("no-referrer")),
    (
        HeaderName::from_static("x-robots-tag"),
        HeaderValue::from_static("noindex"),
    ),
];

/// The files of the web page, kept in memory. Without any, a gateway serves only the API.
#[derive(Default)]
pub struct WebPage {
    /// By their path in the address.
    files: BTreeMap<String, Bytes>,
}

#[derive(Debug, thiserror::Error)]
pub enum WebPageError {
    #[error("there is no index.html")]
    NoStart,
    #[error("cannot read {}", path.display())]
    Unreadable { path: PathBuf, source: io::Error },
    #[error(transparent)]
    JobLost(#[from] JobLost),
}

impl WebPage {
    pub async fn load(env: &Env, folder: PathBuf) -> Result<Self, WebPageError> {
        let disk = env.disk.clone();
        let loading = env.blocking(move || {
            let mut files = BTreeMap::new();
            read_folder(&*disk, &folder, "/", &mut files).map(|()| files)
        });
        let files = loading.await??;
        if !files.contains_key(START) {
            return Err(WebPageError::NoStart);
        }
        Ok(Self { files })
    }
}

fn read_folder(
    disk: &dyn Disk,
    folder: &Path,
    address: &str,
    files: &mut BTreeMap<String, Bytes>,
) -> Result<(), WebPageError> {
    let unreadable = |path: &Path| {
        let path = path.to_owned();
        |source| WebPageError::Unreadable { path, source }
    };
    for entry in disk.read_dir(folder).map_err(unreadable(folder))? {
        let Some(name) = entry.path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        let address = format!("{address}{name}");
        match entry.kind {
            EntryKind::File { size } => {
                let data = read_file(disk, &entry.path, size).map_err(unreadable(&entry.path))?;
                files.insert(address, data);
            }
            EntryKind::Folder => read_folder(disk, &entry.path, &format!("{address}/"), files)?,
            EntryKind::Other => {}
        }
    }
    Ok(())
}

fn read_file(disk: &dyn Disk, path: &Path, size: u64) -> io::Result<Bytes> {
    let size = usize::try_from(size).map_err(io::Error::other)?;
    let mut data = vec![0; size];
    disk.open(path)?.read_at(0, &mut data)?;
    Ok(data.into())
}

pub(crate) async fn show(
    State(gateway): State<Gateway>,
    method: Method,
    address: Uri,
) -> Result<Response, ApiError> {
    let path = match address.path() {
        ADMIN if gateway.port == Port::Public => return Err(ApiError::NoSuchAddress),
        "/" | ADMIN => START,
        path if path.starts_with(VIDEOS) => START,
        path => path,
    };
    let data = gateway.web_page.files.get(path);
    let data = data.ok_or(ApiError::NoSuchAddress)?.clone();
    if method != Method::GET && method != Method::HEAD {
        return Err(ApiError::WrongMethod);
    }
    let lifetime = if path.starts_with(NAMED_BY_CONTENT) {
        FOR_GOOD
    } else {
        "no-cache"
    };
    let headers = [
        (CONTENT_TYPE, media_type(path)),
        (CACHE_CONTROL, lifetime),
        (X_CONTENT_TYPE_OPTIONS, "nosniff"),
    ];
    let mut response = (headers, data).into_response();
    if path == START {
        response.headers_mut().extend(SECRET_ADDRESS);
    }
    Ok(response)
}

fn media_type(path: &str) -> &'static str {
    match path.rsplit_once('.').map(|(_, ending)| ending) {
        Some("html") => "text/html; charset=utf-8",
        Some("js") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("svg") => "image/svg+xml",
        _ => "application/octet-stream",
    }
}
