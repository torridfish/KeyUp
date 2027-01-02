//! Remote storage adapters shared by the media cache and the sync engine.
//!
//! Two storage kinds are supported:
//! * HTTP (`mode = http`): read-only, fetches files as `<url>/<song>/<name>` with an optional
//!   bearer token.
//! * WebDAV (`mode = webdav`): reads the same way (Basic auth with a user name and password,
//!   or a bearer token when no user name is configured) and can write with `MKCOL`/`PUT` and list
//!   collections with `PROPFIND`.
use crate::config::{MediaCacheConfig, MediaSourceConfig};
use crate::error::{ApiResult, AppError};
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream;
use kara_core::{ErrorCode, RemoteStorageMode, RemoteStorageSettings};
use reqwest::{Client, Method, RequestBuilder, Response, StatusCode};
use serde::{Deserialize, Serialize};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::io::AsyncReadExt;

/// Metadata JSON files are capped to stay well below memory limits.
pub const MAX_METADATA_BYTES: u64 = 16 * 1024 * 1024;
const UPLOAD_CHUNK: usize = 64 * 1024;
/// Uploads may legitimately exceed a minute for large media files, so the upload client has no
/// total read timeout. A stall is detected by the lack of progress on the request body instead.
const UPLOAD_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Capability description returned by `probe` and shown in the settings page.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StorageCapabilities {
    pub configured: bool,
    pub mode: RemoteStorageMode,
    pub url: String,
    pub reachable: bool,
    pub readable: bool,
    pub webdav: bool,
    pub writable: bool,
    pub error: Option<String>,
}
/// One collection entry returned by WebDAV `PROPFIND`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RemoteEntry {
    /// File or folder name relative to the listed collection.
    pub name: String,
    /// Path relative to the storage root.
    pub path: String,
    pub is_dir: bool,
    pub bytes: Option<u64>,
    pub modified_ms: Option<f64>,
    pub etag: Option<String>,
}

/// One configured remote storage.
#[derive(Clone, Debug)]
pub struct RemoteStorageConfig {
    pub mode: RemoteStorageMode,
    pub url: String,
    pub token: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
}
impl RemoteStorageConfig {
    pub fn from_source(s: &MediaSourceConfig) -> Self {
        Self {
            mode: s.mode,
            url: normalize_base(&s.url),
            token: clean(s.token.as_deref()),
            username: clean(s.username.as_deref()),
            password: clean(s.password.as_deref()),
        }
    }
}

/// The active remote storage: the settings page configuration when enabled and non-empty, or the
/// environment/catalog fallback otherwise.
pub fn active_config(
    settings: &RemoteStorageSettings,
    fallback: Option<MediaCacheConfig>,
) -> Option<RemoteStorageConfig> {
    let cfg = crate::config::media_cache_config(settings, fallback)?;
    let name = crate::config::default_source_name(&cfg)?;
    cfg.sources.get(name).map(RemoteStorageConfig::from_source)
}

pub fn client() -> Client {
    Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .read_timeout(Duration::from_secs(60))
        .build()
        .unwrap_or_else(|_| Client::new())
}

/// A separate client for writes: `read_timeout` on the read client covers the whole request
/// including a large upload body, so uploads use a client without that total timeout and rely on
/// the body progress watchdog in `send_upload` instead.
pub fn upload_client() -> Client {
    Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .build()
        .unwrap_or_else(|_| Client::new())
}

fn normalize_base(url: &str) -> String {
    url.trim().trim_end_matches('/').to_owned()
}
/// Only a genuinely absent resource is "missing". Authorization, server and transport errors must
/// stay visible to callers instead of looking like a file that does not exist.
fn is_missing(status: StatusCode) -> bool {
    status == StatusCode::NOT_FOUND || status == StatusCode::GONE
}
/// Precondition attached to an upload, so a concurrent remote edit is never overwritten silently.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PutCondition {
    /// No precondition; the caller has no usable version information.
    Any,
    /// Only create: fail with `412` when a file already exists (`If-None-Match: *`).
    Create,
    /// Only replace the version with this entity tag: fail with `412` when it changed.
    IfMatch(String),
}

/// Remove credentials embedded in a URL before showing it in status responses or logs. Settings
/// URLs reject credentials, but environment catalogs may come from older deployments.
pub fn redact_url(url: &str) -> String {
    match url::Url::parse(url) {
        Ok(mut u) => {
            if !u.username().is_empty() || u.password().is_some() {
                let _ = u.set_username("");
                let _ = u.set_password(None);
            }
            let mut s = u.to_string();
            while s.ends_with('/') && s.len() > 1 && !url.ends_with('/') {
                s.pop();
            }
            s
        }
        Err(_) => url.to_owned(),
    }
}

/// Whether a remote base URL is acceptable: http(s), with a host, and without embedded
/// credentials, a query or a fragment (the same rules as the settings page).
pub fn valid_url(url: &str) -> bool {
    url::Url::parse(url.trim()).is_ok_and(|u| {
        matches!(u.scheme(), "http" | "https")
            && u.host_str().is_some()
            && u.username().is_empty()
            && u.password().is_none_or(str::is_empty)
            && u.query().is_none()
            && u.fragment().is_none()
    })
}
fn clean(s: Option<&str>) -> Option<String> {
    s.map(str::trim).filter(|s| !s.is_empty()).map(str::to_owned)
}

pub fn adapter_with_client(cfg: &RemoteStorageConfig, client: Client) -> Arc<dyn StorageAdapter> {
    let base = normalize_base(&cfg.url);
    match cfg.mode {
        RemoteStorageMode::Http => Arc::new(HttpAdapter { client, base, token: cfg.token.clone() }),
        RemoteStorageMode::Webdav => Arc::new(WebdavAdapter {
            client,
            upload_client: upload_client(),
            base,
            token: cfg.token.clone(),
            username: cfg.username.clone(),
            password: cfg.password.clone(),
        }),
    }
}

fn with_auth(
    req: RequestBuilder,
    mode: RemoteStorageMode,
    token: &Option<String>,
    username: &Option<String>,
    password: &Option<String>,
) -> RequestBuilder {
    match mode {
        RemoteStorageMode::Http => match token {
            Some(token) => req.bearer_auth(token),
            None => req,
        },
        RemoteStorageMode::Webdav => {
            if let Some(user) = username.as_deref().filter(|u| !u.is_empty()) {
                req.basic_auth(user, password.clone().or_else(|| Some(String::new())))
            } else if let Some(token) = token {
                req.bearer_auth(token)
            } else {
                req
            }
        }
    }
}

fn endpoint(base: &str, path: &str) -> String {
    let path = path.trim_matches('/');
    if path.is_empty() { format!("{base}/") } else { format!("{base}/{path}") }
}
fn collection_endpoint(base: &str, dir: &str) -> String {
    let dir = dir.trim_matches('/');
    if dir.is_empty() { format!("{base}/") } else { format!("{base}/{dir}/") }
}

fn unavailable(what: &str, e: impl std::fmt::Display) -> AppError {
    tracing::warn!("remote storage {what}: {e}");
    AppError::new(ErrorCode::SourceUnavailable, "remote storage is unavailable")
}
fn source_error(message: &str) -> AppError {
    AppError::new(ErrorCode::SourceUnavailable, message)
}

#[async_trait]
pub trait StorageAdapter: Send + Sync {
    fn mode(&self) -> RemoteStorageMode;
    fn base(&self) -> &str;
    fn can_write(&self) -> bool {
        self.mode() == RemoteStorageMode::Webdav
    }
    async fn probe(&self) -> StorageCapabilities;
    /// Open a file for reading. `404` is `Ok(None)`, other failures are errors.
    async fn get(&self, path: &str) -> ApiResult<Option<Response>>;
    async fn get_bytes(&self, path: &str, max: u64) -> ApiResult<Option<Vec<u8>>> {
        let Some(mut resp) = self.get(path).await? else {
            return Ok(None);
        };
        if resp.content_length().is_some_and(|n| n > max) {
            return Err(source_error("remote file is too large"));
        }
        let mut out = Vec::new();
        while let Some(chunk) = resp.chunk().await.map_err(|e| unavailable("read", e))? {
            if out.len() as u64 + chunk.len() as u64 > max {
                return Err(source_error("remote file is too large"));
            }
            out.extend_from_slice(&chunk);
        }
        Ok(Some(out))
    }
    async fn stat(&self, path: &str) -> ApiResult<Option<RemoteEntry>>;
    async fn list(&self, dir: &str) -> ApiResult<Vec<RemoteEntry>>;
    async fn put_bytes(&self, path: &str, bytes: Vec<u8>, condition: PutCondition)
    -> ApiResult<()>;
    async fn put_file(&self, path: &str, file: &Path, condition: PutCondition) -> ApiResult<()>;
    /// Move (rename/replace) a remote file. Used to install a completed upload atomically.
    async fn move_file(&self, from: &str, to: &str) -> ApiResult<()>;
    /// Delete a remote file. A missing file is `Ok(())`.
    async fn delete_file(&self, path: &str) -> ApiResult<()>;
    async fn mkcol(&self, dir: &str) -> ApiResult<()>;
}

struct HttpAdapter {
    client: Client,
    base: String,
    token: Option<String>,
}

#[async_trait]
impl StorageAdapter for HttpAdapter {
    fn mode(&self) -> RemoteStorageMode {
        RemoteStorageMode::Http
    }
    fn base(&self) -> &str {
        &self.base
    }
    async fn probe(&self) -> StorageCapabilities {
        let mut caps = StorageCapabilities {
            configured: true,
            mode: RemoteStorageMode::Http,
            url: redact_url(&self.base),
            reachable: false,
            readable: false,
            webdav: false,
            writable: false,
            error: None,
        };
        let url = endpoint(&self.base, "");
        let req = with_auth(
            self.client.request(Method::OPTIONS, url.clone()),
            RemoteStorageMode::Http,
            &self.token,
            &None,
            &None,
        );
        let status = match tokio::time::timeout(Duration::from_secs(10), req.send()).await {
            Err(_) => {
                caps.error = Some("remote storage timed out".into());
                return caps;
            }
            Ok(Err(e)) => {
                caps.error = Some(format!("remote storage is unreachable: {}", e.without_url()));
                return caps;
            }
            Ok(Ok(resp)) => resp.status(),
        };
        caps.reachable = true;
        if status.is_success() || status.is_redirection() {
            caps.readable = true;
            return caps;
        }
        // OPTIONS is commonly refused or not implemented even when GET works. Confirm with a
        // read before reporting bad credentials or an unusable server.
        if status.is_server_error() {
            caps.error = Some(format!("remote storage returned HTTP {}", status.as_u16()));
            return caps;
        }
        let get =
            with_auth(self.client.get(url), RemoteStorageMode::Http, &self.token, &None, &None);
        let root_status = match tokio::time::timeout(Duration::from_secs(10), get.send()).await {
            Err(_) => {
                caps.error = Some("remote storage timed out".into());
                return caps;
            }
            Ok(Err(e)) => {
                caps.error = Some(format!("remote storage is unreachable: {}", e.without_url()));
                return caps;
            }
            Ok(Ok(resp)) => resp.status(),
        };
        if root_status.is_success()
            || root_status.is_redirection()
            || root_status == StatusCode::RANGE_NOT_SATISFIABLE
        {
            caps.readable = true;
            return caps;
        }
        if root_status == StatusCode::UNAUTHORIZED {
            caps.error = Some("remote storage rejected the credentials".into());
            return caps;
        }
        if root_status == StatusCode::FORBIDDEN || is_missing(root_status) {
            // A static host often refuses OPTIONS and directory listing for `/` while serving
            // song files below it. Request a harmless missing path to distinguish a host that
            // simply hides indexes from a credential or server failure.
            let probe_url = endpoint(&self.base, &format!(".kara-probe-{}", crate::util::new_id()));
            let probe = with_auth(
                self.client.get(probe_url),
                RemoteStorageMode::Http,
                &self.token,
                &None,
                &None,
            );
            match tokio::time::timeout(Duration::from_secs(10), probe.send()).await {
                Err(_) => caps.error = Some("remote storage timed out".into()),
                Ok(Err(e)) => {
                    caps.error =
                        Some(format!("remote storage is unreachable: {}", e.without_url()));
                }
                Ok(Ok(resp)) => {
                    let status = resp.status();
                    if status.is_success() || status.is_redirection() || is_missing(status) {
                        caps.readable = true;
                    } else if status == StatusCode::UNAUTHORIZED
                        || (status == StatusCode::FORBIDDEN && self.token.is_some())
                    {
                        caps.error = Some("remote storage rejected the credentials".into());
                    } else if status == StatusCode::FORBIDDEN {
                        caps.readable = true;
                    } else {
                        caps.error =
                            Some(format!("remote storage returned HTTP {}", status.as_u16()));
                    }
                }
            }
        } else {
            caps.error = Some(format!("remote storage returned HTTP {}", root_status.as_u16()));
        }
        caps
    }
    async fn get(&self, path: &str) -> ApiResult<Option<Response>> {
        let req = with_auth(
            self.client.get(endpoint(&self.base, path)),
            RemoteStorageMode::Http,
            &self.token,
            &None,
            &None,
        );
        let resp = req.send().await.map_err(|e| unavailable("fetch", e))?;
        let status = resp.status();
        if is_missing(status) {
            return Ok(None);
        }
        if !status.is_success() {
            tracing::warn!("remote storage fetch {path}: HTTP {}", status.as_u16());
            return Err(source_error("remote storage is unavailable"));
        }
        Ok(Some(resp))
    }
    async fn stat(&self, path: &str) -> ApiResult<Option<RemoteEntry>> {
        let req = with_auth(
            self.client.head(endpoint(&self.base, path)),
            RemoteStorageMode::Http,
            &self.token,
            &None,
            &None,
        );
        let mut resp = req.send().await.map_err(|e| unavailable("stat", e))?;
        let mut status = resp.status();
        if matches!(status, StatusCode::METHOD_NOT_ALLOWED | StatusCode::NOT_IMPLEMENTED) {
            // Plain HTTP servers do not always support HEAD; GET exposes the same headers.
            let req = with_auth(
                self.client.get(endpoint(&self.base, path)),
                RemoteStorageMode::Http,
                &self.token,
                &None,
                &None,
            );
            resp = req.send().await.map_err(|e| unavailable("stat", e))?;
            status = resp.status();
        }
        if is_missing(status) {
            return Ok(None);
        }
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            return Err(source_error("remote storage rejected the credentials"));
        }
        if !status.is_success() {
            tracing::warn!("remote storage stat {path}: HTTP {}", status.as_u16());
            return Err(source_error("remote storage is unavailable"));
        }
        let headers = resp.headers().clone();
        Ok(Some(RemoteEntry {
            name: path.rsplit('/').next().unwrap_or(path).to_owned(),
            path: path.trim_matches('/').to_owned(),
            is_dir: false,
            bytes: headers
                .get(reqwest::header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse().ok()),
            modified_ms: headers
                .get(reqwest::header::LAST_MODIFIED)
                .and_then(|v| v.to_str().ok())
                .and_then(parse_http_date),
            etag: headers
                .get(reqwest::header::ETAG)
                .and_then(|v| v.to_str().ok())
                .map(|v| v.trim_matches('"').to_owned()),
        }))
    }
    async fn list(&self, _dir: &str) -> ApiResult<Vec<RemoteEntry>> {
        // Plain HTTP storage has no folder listing; callers use known song IDs.
        Ok(vec![])
    }
    async fn put_bytes(
        &self,
        _path: &str,
        _bytes: Vec<u8>,
        _condition: PutCondition,
    ) -> ApiResult<()> {
        Err(AppError::forbidden("remote storage is read-only in HTTP mode"))
    }
    async fn put_file(&self, _path: &str, _file: &Path, _condition: PutCondition) -> ApiResult<()> {
        Err(AppError::forbidden("remote storage is read-only in HTTP mode"))
    }
    async fn move_file(&self, _from: &str, _to: &str) -> ApiResult<()> {
        Err(AppError::forbidden("remote storage is read-only in HTTP mode"))
    }
    async fn delete_file(&self, _path: &str) -> ApiResult<()> {
        Err(AppError::forbidden("remote storage is read-only in HTTP mode"))
    }
    async fn mkcol(&self, _dir: &str) -> ApiResult<()> {
        Err(AppError::forbidden("remote storage is read-only in HTTP mode"))
    }
}

struct WebdavAdapter {
    client: Client,
    upload_client: Client,
    base: String,
    token: Option<String>,
    username: Option<String>,
    password: Option<String>,
}
enum ProbeWrite {
    Ok,
    Rejected(StatusCode),
}
impl WebdavAdapter {
    fn auth(&self, req: RequestBuilder) -> RequestBuilder {
        with_auth(req, RemoteStorageMode::Webdav, &self.token, &self.username, &self.password)
    }
    fn propfind(&self, url: String, depth: &str) -> RequestBuilder {
        let method = Method::from_bytes(b"PROPFIND").expect("valid method");
        let body = r#"<?xml version="1.0" encoding="utf-8"?><d:propfind xmlns:d="DAV:"><d:allprop/></d:propfind>"#;
        self.auth(self.client.request(method, url))
            .header("Depth", depth)
            .header(reqwest::header::CONTENT_TYPE, "application/xml; charset=utf-8")
            .body(body.to_owned())
    }
    fn capabilities(
        &self,
        reachable: bool,
        webdav: bool,
        writable: bool,
        error: Option<String>,
    ) -> StorageCapabilities {
        StorageCapabilities {
            configured: true,
            mode: RemoteStorageMode::Webdav,
            url: redact_url(&self.base),
            reachable,
            readable: reachable && error.is_none(),
            webdav,
            writable: webdav && writable,
            error,
        }
    }
}

#[async_trait]
impl StorageAdapter for WebdavAdapter {
    fn mode(&self) -> RemoteStorageMode {
        RemoteStorageMode::Webdav
    }
    fn base(&self) -> &str {
        &self.base
    }
    async fn probe(&self) -> StorageCapabilities {
        let url = collection_endpoint(&self.base, "");
        let req = self.auth(self.client.request(Method::OPTIONS, url.clone()));
        let (status, headers) =
            match tokio::time::timeout(Duration::from_secs(10), req.send()).await {
                Err(_) => {
                    return self.capabilities(
                        false,
                        false,
                        false,
                        Some("remote storage timed out".into()),
                    );
                }
                Ok(Err(e)) => {
                    return self.capabilities(
                        false,
                        false,
                        false,
                        Some(format!("remote storage is unreachable: {}", e.without_url())),
                    );
                }
                Ok(Ok(resp)) => (resp.status(), resp.headers().clone()),
            };
        if status.is_server_error() {
            return self.capabilities(
                true,
                false,
                false,
                Some(format!("remote storage returned HTTP {}", status.as_u16())),
            );
        }
        let dav =
            headers.get("dav").and_then(|v| v.to_str().ok()).is_some_and(|v| !v.trim().is_empty());
        let allow = headers
            .get(reqwest::header::ALLOW)
            .and_then(|v| v.to_str().ok())
            .map(|v| {
                v.split(|c: char| c == ',' || c.is_whitespace())
                    .filter(|s| !s.is_empty())
                    .map(str::to_ascii_uppercase)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        // `Allow` is only a hint. Collections commonly omit PUT/MKCOL even when the server is
        // writable (sabre/dav, Apache mod_dav, Go x/net/webdav), so the actual capability is
        // confirmed with a temporary write below.
        let mut webdav = dav
            || allow.iter().any(|m| {
                matches!(m.as_str(), "PROPFIND" | "MKCOL" | "PUT" | "COPY" | "MOVE" | "LOCK")
            });
        let mut error = None;
        if !webdav {
            // Servers may answer OPTIONS with 403/404/405 or omit DAV methods, while still
            // supporting PROPFIND. Check before deciding the server or credentials are bad.
            let req = self.propfind(collection_endpoint(&self.base, ""), "0");
            match tokio::time::timeout(Duration::from_secs(10), req.send()).await {
                Ok(Ok(resp)) => {
                    let status = resp.status();
                    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
                        return self.capabilities(
                            true,
                            false,
                            false,
                            Some("remote storage rejected the credentials".into()),
                        );
                    }
                    if status.is_server_error() {
                        error = Some(format!("remote storage returned HTTP {}", status.as_u16()));
                    } else if status == StatusCode::MULTI_STATUS || status.is_success() {
                        webdav = true;
                    } else if status == StatusCode::NOT_FOUND
                        || status == StatusCode::METHOD_NOT_ALLOWED
                        || status == StatusCode::NOT_IMPLEMENTED
                    {
                        error = Some(format!(
                            "remote storage is not a WebDAV server (HTTP {})",
                            status.as_u16()
                        ));
                    }
                }
                Ok(Err(e)) => {
                    error = Some(format!("remote storage is unreachable: {}", e.without_url()));
                }
                Err(_) => {
                    error = Some("remote storage timed out".into());
                }
            }
        }
        if !webdav && error.is_none() {
            error = if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
                Some("remote storage rejected the credentials".into())
            } else {
                Some("remote storage is not a writable WebDAV server".into())
            };
        }
        let mut writable = false;
        if webdav {
            match self.temp_write_probe().await {
                Ok(ProbeWrite::Ok) => writable = true,
                Ok(ProbeWrite::Rejected(status)) => {
                    if status == StatusCode::UNAUTHORIZED && error.is_none() {
                        error = Some("remote storage rejected the credentials".into());
                    }
                }
                Err(e) => {
                    tracing::warn!("remote storage write probe: {e}");
                    if error.is_none() {
                        error = Some(format!("remote storage write probe failed: {e}"));
                    }
                }
            }
        }
        self.capabilities(true, webdav, writable, error)
    }
    async fn get(&self, path: &str) -> ApiResult<Option<Response>> {
        let req = self.auth(self.client.get(endpoint(&self.base, path)));
        let resp = req.send().await.map_err(|e| unavailable("fetch", e))?;
        let status = resp.status();
        if is_missing(status) {
            return Ok(None);
        }
        if !status.is_success() {
            tracing::warn!("remote storage fetch {path}: HTTP {}", status.as_u16());
            return Err(source_error("remote storage is unavailable"));
        }
        Ok(Some(resp))
    }
    async fn stat(&self, path: &str) -> ApiResult<Option<RemoteEntry>> {
        let path = path.trim_matches('/');
        let url = endpoint(&self.base, path);
        let req = self.propfind(url.clone(), "0");
        let resp = req.send().await.map_err(|e| unavailable("stat", e))?;
        let status = resp.status();
        if is_missing(status) {
            return Ok(None);
        }
        if status == StatusCode::METHOD_NOT_ALLOWED || status == StatusCode::NOT_IMPLEMENTED {
            if path.is_empty() {
                // Root PROPFIND failed and a root HEAD does not describe a collection.
                return Err(source_error("remote storage does not support WebDAV listing"));
            }
            return self.head_stat(path).await;
        }
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            return Err(source_error("remote storage rejected the credentials"));
        }
        if !(status == StatusCode::MULTI_STATUS || status.is_success()) {
            tracing::warn!("remote storage stat {path}: HTTP {}", status.as_u16());
            return Err(source_error("remote storage is unavailable"));
        }
        let body = resp.text().await.map_err(|e| unavailable("stat body", e))?;
        let entries = parse_multistatus(&body, &self.base);
        let Some(mut entry) = entries.into_iter().next() else {
            return self.head_stat(path).await;
        };
        entry.name = path.rsplit('/').next().unwrap_or(path).to_owned();
        entry.path = path.to_owned();
        entry.is_dir = false;
        Ok(Some(entry))
    }
    async fn list(&self, dir: &str) -> ApiResult<Vec<RemoteEntry>> {
        let dir = dir.trim_matches('/');
        let url = collection_endpoint(&self.base, dir);
        let req = self.propfind(url, "1");
        let resp = req.send().await.map_err(|e| unavailable("list", e))?;
        let status = resp.status();
        if is_missing(status) {
            return Ok(vec![]);
        }
        if status == StatusCode::METHOD_NOT_ALLOWED || status == StatusCode::NOT_IMPLEMENTED {
            return Err(source_error("remote storage does not support WebDAV listing"));
        }
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            return Err(source_error("remote storage rejected the credentials"));
        }
        if !(status == StatusCode::MULTI_STATUS || status.is_success()) {
            tracing::warn!("remote storage list {dir}: HTTP {}", status.as_u16());
            return Err(source_error("remote storage is unavailable"));
        }
        let body = resp.text().await.map_err(|e| unavailable("list body", e))?;
        Ok(parse_multistatus(&body, &self.base)
            .into_iter()
            .filter_map(|mut e| {
                if e.path.is_empty() || e.path.trim_matches('/') == dir {
                    return None;
                }
                let p = e.path.trim_matches('/');
                let rest = if dir.is_empty() {
                    p
                } else {
                    let prefix = format!("{dir}/");
                    p.strip_prefix(&prefix)?
                };
                if rest.is_empty() || rest.contains('/') {
                    return None;
                }
                e.name = rest.to_owned();
                e.path = p.to_owned();
                Some(e)
            })
            .collect())
    }
    async fn put_bytes(
        &self,
        path: &str,
        bytes: Vec<u8>,
        condition: PutCondition,
    ) -> ApiResult<()> {
        let progress = Arc::new(AtomicU64::new(0));
        let started = Instant::now();
        let len = bytes.len() as u64;
        let stream = bytes_stream(bytes, progress.clone(), started);
        let req = self
            .with_condition(
                self.auth(self.upload_client.put(endpoint(&self.base, path))),
                &condition,
            )
            .header(reqwest::header::CONTENT_LENGTH, len)
            .body(reqwest::Body::wrap_stream(stream));
        let resp = self.send_upload(req, progress, path).await?;
        self.check_put_status(resp, path)
    }
    async fn put_file(&self, path: &str, file: &Path, condition: PutCondition) -> ApiResult<()> {
        let f = tokio::fs::File::open(file).await.map_err(AppError::internal)?;
        let len = f.metadata().await.map_err(AppError::internal)?.len();
        let progress = Arc::new(AtomicU64::new(0));
        let started = Instant::now();
        let stream = file_stream(f, progress.clone(), started);
        let req = self
            .with_condition(
                self.auth(self.upload_client.put(endpoint(&self.base, path))),
                &condition,
            )
            .header(reqwest::header::CONTENT_LENGTH, len)
            .body(reqwest::Body::wrap_stream(stream));
        let resp = self.send_upload(req, progress, path).await?;
        self.check_put_status(resp, path)
    }
    async fn move_file(&self, from: &str, to: &str) -> ApiResult<()> {
        let method = Method::from_bytes(b"MOVE").expect("valid method");
        let req = self
            .auth(self.client.request(method, endpoint(&self.base, from)))
            .header("Destination", endpoint(&self.base, to))
            .header("Overwrite", "T");
        let resp = req.send().await.map_err(|e| unavailable("move", e))?;
        let status = resp.status();
        if status.is_success() {
            Ok(())
        } else if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            Err(source_error("remote storage rejected the credentials"))
        } else {
            tracing::warn!("remote storage move {from} -> {to}: HTTP {}", status.as_u16());
            Err(source_error("remote storage write failed"))
        }
    }
    async fn delete_file(&self, path: &str) -> ApiResult<()> {
        let method = Method::from_bytes(b"DELETE").expect("valid method");
        let req = self.auth(self.client.request(method, endpoint(&self.base, path)));
        let resp = req.send().await.map_err(|e| unavailable("delete", e))?;
        let status = resp.status();
        if status.is_success() || is_missing(status) {
            Ok(())
        } else if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            Err(source_error("remote storage rejected the credentials"))
        } else {
            tracing::warn!("remote storage delete {path}: HTTP {}", status.as_u16());
            Err(source_error("remote storage write failed"))
        }
    }
    async fn mkcol(&self, dir: &str) -> ApiResult<()> {
        let method = Method::from_bytes(b"MKCOL").expect("valid method");
        let req = self.auth(self.client.request(method, collection_endpoint(&self.base, dir)));
        let resp = req.send().await.map_err(|e| unavailable("mkcol", e))?;
        let status = resp.status();
        if status.is_success() || status == StatusCode::METHOD_NOT_ALLOWED {
            // 405 means the collection already exists for many WebDAV servers.
            Ok(())
        } else if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            Err(source_error("remote storage rejected the credentials"))
        } else {
            tracing::warn!("remote storage mkcol {dir}: HTTP {}", status.as_u16());
            Err(source_error("remote storage write failed"))
        }
    }
}
impl WebdavAdapter {
    fn with_condition(&self, req: RequestBuilder, condition: &PutCondition) -> RequestBuilder {
        match condition {
            PutCondition::Any => req,
            PutCondition::Create => req.header(reqwest::header::IF_NONE_MATCH, "*"),
            PutCondition::IfMatch(etag) => req.header(
                reqwest::header::IF_MATCH,
                format!("\"{}\"", etag.trim().trim_matches('"')),
            ),
        }
    }
    async fn delete_url(&self, url: String) -> Option<StatusCode> {
        let method = Method::from_bytes(b"DELETE").expect("valid method");
        let req = self.auth(self.client.request(method, url));
        match tokio::time::timeout(Duration::from_secs(5), req.send()).await {
            Ok(Ok(resp)) => Some(resp.status()),
            _ => None,
        }
    }
    /// Confirm write access with real writes instead of trusting the `Allow` header of a
    /// collection, which commonly omits PUT, MKCOL and MOVE even on writable servers. Media
    /// uploads rely on MOVE, so the probe checks PUT followed by MOVE. Fixed probe names keep
    /// repeated probes from accumulating files when the server refuses DELETE.
    async fn temp_write_probe(&self) -> Result<ProbeWrite, String> {
        let src = "kara-sync-probe".to_owned();
        let dst = "kara-sync-probe-moved".to_owned();
        let src_url = endpoint(&self.base, &src);
        let dst_url = endpoint(&self.base, &dst);
        let req =
            self.auth(self.client.put(src_url.clone())).header(reqwest::header::CONTENT_LENGTH, 0);
        let resp = tokio::time::timeout(Duration::from_secs(10), req.send())
            .await
            .map_err(|_| "timed out".to_owned())?
            .map_err(|e| e.without_url().to_string())?;
        let status = resp.status();
        if !status.is_success() {
            let _ = self.delete_url(src_url).await;
            return Ok(ProbeWrite::Rejected(status));
        }
        let method = Method::from_bytes(b"MOVE").expect("valid method");
        let req = self
            .auth(self.client.request(method, src_url.clone()))
            .header("Destination", dst_url.clone())
            .header("Overwrite", "T");
        let move_result = tokio::time::timeout(Duration::from_secs(10), req.send()).await;
        let _ = self.delete_url(src_url).await;
        let _ = self.delete_url(dst_url).await;
        let status = match move_result {
            Err(_) => return Err("timed out".to_owned()),
            Ok(Err(e)) => return Err(e.without_url().to_string()),
            Ok(Ok(resp)) => resp.status(),
        };
        if status.is_success() { Ok(ProbeWrite::Ok) } else { Ok(ProbeWrite::Rejected(status)) }
    }
    /// Send an upload while allowing an arbitrarily long transfer as long as the body keeps
    /// making progress. The read client's total 60 second timeout would otherwise abort large
    /// files; here the timer only fires when the stream has produced no new chunk for a while.
    async fn send_upload(
        &self,
        req: RequestBuilder,
        progress: Arc<AtomicU64>,
        path: &str,
    ) -> ApiResult<Response> {
        let mut fut = Box::pin(req.send());
        let mut last_seen = 0u64;
        let mut idle_since = tokio::time::Instant::now();
        loop {
            match tokio::time::timeout(UPLOAD_IDLE_TIMEOUT, &mut fut).await {
                Ok(res) => return res.map_err(|e| unavailable("put", e)),
                Err(_) => {
                    let p = progress.load(Ordering::Relaxed);
                    if p != last_seen {
                        last_seen = p;
                        idle_since = tokio::time::Instant::now();
                        continue;
                    }
                    if idle_since.elapsed() >= UPLOAD_IDLE_TIMEOUT {
                        tracing::warn!("remote storage put {path}: upload stalled");
                        return Err(source_error("remote storage upload timed out"));
                    }
                }
            }
        }
    }
    fn check_put_status(&self, resp: Response, path: &str) -> ApiResult<()> {
        let status = resp.status();
        if status.is_success() {
            Ok(())
        } else if status == StatusCode::PRECONDITION_FAILED {
            Err(AppError::conflict("remote storage file changed on the server"))
        } else if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            Err(source_error("remote storage rejected the credentials"))
        } else {
            tracing::warn!("remote storage put {path}: HTTP {}", status.as_u16());
            Err(source_error("remote storage write failed"))
        }
    }
    async fn head_stat(&self, path: &str) -> ApiResult<Option<RemoteEntry>> {
        let req = self.auth(self.client.head(endpoint(&self.base, path)));
        let resp = req.send().await.map_err(|e| unavailable("stat", e))?;
        let status = resp.status();
        if is_missing(status) {
            return Ok(None);
        }
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            return Err(source_error("remote storage rejected the credentials"));
        }
        if !status.is_success() {
            tracing::warn!("remote storage head {path}: HTTP {}", status.as_u16());
            return Err(source_error("remote storage is unavailable"));
        }
        let headers = resp.headers().clone();
        Ok(Some(RemoteEntry {
            name: path.rsplit('/').next().unwrap_or(path).to_owned(),
            path: path.trim_matches('/').to_owned(),
            is_dir: false,
            bytes: headers
                .get(reqwest::header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse().ok()),
            modified_ms: headers
                .get(reqwest::header::LAST_MODIFIED)
                .and_then(|v| v.to_str().ok())
                .and_then(parse_http_date),
            etag: headers
                .get(reqwest::header::ETAG)
                .and_then(|v| v.to_str().ok())
                .map(|v| v.trim_matches('"').to_owned()),
        }))
    }
}

fn file_stream(
    file: tokio::fs::File,
    progress: Arc<AtomicU64>,
    started: Instant,
) -> impl futures_util::Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
    stream::unfold((file, progress, started), |(mut f, progress, started)| async move {
        let mut buf = vec![0u8; UPLOAD_CHUNK];
        match f.read(&mut buf).await {
            Ok(0) => None,
            Ok(n) => {
                progress.store(started.elapsed().as_millis() as u64 + 1, Ordering::Relaxed);
                buf.truncate(n);
                Some((Ok(Bytes::from(buf)), (f, progress, started)))
            }
            Err(e) => Some((Err(e), (f, progress, started))),
        }
    })
}

fn bytes_stream(
    bytes: Vec<u8>,
    progress: Arc<AtomicU64>,
    started: Instant,
) -> impl futures_util::Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
    stream::unfold(
        (bytes, 0usize, progress, started),
        |(bytes, offset, progress, started)| async move {
            if offset >= bytes.len() {
                return None;
            }
            let end = (offset + UPLOAD_CHUNK).min(bytes.len());
            progress.store(started.elapsed().as_millis() as u64 + 1, Ordering::Relaxed);
            let chunk = Bytes::copy_from_slice(&bytes[offset..end]);
            Some((Ok(chunk), (bytes, end, progress, started)))
        },
    )
}

#[derive(Default)]
struct RawEntry {
    href: String,
    is_dir: bool,
    bytes: Option<u64>,
    modified_ms: Option<f64>,
    etag: Option<String>,
}

fn local_name(tag: &str) -> String {
    let tag = tag.trim();
    let tag = tag.split_whitespace().next().unwrap_or(tag).trim_start_matches('/');
    tag.rsplit(':').next().unwrap_or(tag).to_ascii_lowercase()
}

fn unescape_xml(s: &str) -> String {
    let s = s.trim();
    if !s.contains('&') {
        return s.to_owned();
    }
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(i) = rest.find('&') {
        out.push_str(&rest[..i]);
        let after = &rest[i + 1..];
        if let Some(end) = after.find(';') {
            let ent = &after[..end];
            match ent {
                "amp" => out.push('&'),
                "lt" => out.push('<'),
                "gt" => out.push('>'),
                "quot" => out.push('"'),
                "apos" => out.push('\''),
                x if x.starts_with("#x") || x.starts_with("#X") => {
                    if let Ok(v) = u32::from_str_radix(&x[2..], 16)
                        && let Some(c) = char::from_u32(v)
                    {
                        out.push(c);
                    }
                }
                x if x.starts_with('#') => {
                    if let Ok(v) = x[1..].parse::<u32>()
                        && let Some(c) = char::from_u32(v)
                    {
                        out.push(c);
                    }
                }
                _ => out.push('&'),
            }
            rest = &after[end + 1..];
        } else {
            out.push_str(&rest[i..]);
            return out;
        }
    }
    out.push_str(rest);
    out
}

/// Parse a WebDAV multistatus document without pulling in an XML dependency. Only the small set
/// of properties used by storage sync is read.
fn parse_multistatus(xml: &str, base_url: &str) -> Vec<RemoteEntry> {
    let mut out = Vec::new();
    let mut stack: Vec<String> = Vec::new();
    let mut cur: Option<RawEntry> = None;
    let mut text = String::new();
    let mut i = 0usize;
    while i < xml.len() {
        let Some(lt) = xml[i..].find('<') else {
            if cur.is_some() {
                text.push_str(&xml[i..]);
            }
            break;
        };
        if cur.is_some() {
            text.push_str(&xml[i..i + lt]);
        } else {
            text.clear();
        }
        let start = i + lt;
        let Some(gt) = xml[start..].find('>') else { break };
        let gt = start + gt;
        let raw = &xml[start + 1..gt];
        i = gt + 1;
        if raw.starts_with('?') || raw.starts_with('!') {
            continue;
        }
        let closing = raw.starts_with('/');
        let self_closing = raw.trim_end().ends_with('/');
        let name = local_name(raw.trim_start_matches('/').trim_end_matches('/'));
        if name.is_empty() {
            continue;
        }
        if closing {
            let value = unescape_xml(&text);
            if let Some(entry) = cur.as_mut() {
                match name.as_str() {
                    "href" => entry.href = value,
                    "getcontentlength" => entry.bytes = value.parse().ok(),
                    "getlastmodified" => entry.modified_ms = parse_http_date(&value),
                    "getetag" => entry.etag = Some(value.trim_matches('"').to_owned()),
                    _ => {}
                }
            }
            if name == "response" {
                if let Some(entry) = cur.take() {
                    if let Some(e) = entry_into_remote(entry, base_url) {
                        out.push(e);
                    }
                }
                stack.clear();
            } else if stack.last().is_some_and(|n| *n == name) {
                stack.pop();
            }
            text.clear();
        } else if self_closing {
            if name == "collection"
                && let Some(entry) = cur.as_mut()
            {
                entry.is_dir = true;
            }
            text.clear();
        } else {
            if name == "response" {
                cur = Some(RawEntry::default());
            }
            stack.push(name);
            text.clear();
        }
    }
    out
}

fn entry_into_remote(entry: RawEntry, base_url: &str) -> Option<RemoteEntry> {
    let path = href_to_relative(&entry.href, base_url)?;
    if path.is_empty() {
        return None;
    }
    let name = path.trim_matches('/').rsplit('/').next().unwrap_or("").to_owned();
    Some(RemoteEntry {
        name,
        path: path.trim_matches('/').to_owned(),
        is_dir: entry.is_dir || entry.href.trim_end().ends_with('/'),
        bytes: entry.bytes,
        modified_ms: entry.modified_ms,
        etag: entry.etag,
    })
}

fn href_to_relative(href: &str, base_url: &str) -> Option<String> {
    let href = href.trim();
    if href.is_empty() {
        return None;
    }
    let base = url::Url::parse(base_url).ok()?;
    let base_encoded = base.path().trim_end_matches('/').to_owned();
    let raw_path = if href.starts_with("http://") || href.starts_with("https://") {
        url::Url::parse(href).ok()?.path().to_owned()
    } else if href.starts_with("//") {
        url::Url::parse(&format!("{}:{}", base.scheme(), href)).ok()?.path().to_owned()
    } else {
        let without = href.split(['?', '#']).next().unwrap_or(href);
        if without.starts_with('/') {
            without.to_owned()
        } else if base_encoded.is_empty() {
            format!("/{without}")
        } else {
            format!("{base_encoded}/{without}")
        }
    };
    let decoded_path = percent_encoding::percent_decode_str(&raw_path).decode_utf8_lossy();
    let decoded_path = decoded_path.trim_end_matches('/');
    let decoded_base = percent_encoding::percent_decode_str(&base_encoded).decode_utf8_lossy();
    let decoded_base = decoded_base.trim_end_matches('/');
    let rel = if decoded_base.is_empty() {
        decoded_path.trim_start_matches('/').to_owned()
    } else if decoded_path == decoded_base {
        return None;
    } else if let Some(rest) = decoded_path.strip_prefix(decoded_base)
        && rest.starts_with('/')
    {
        rest.trim_start_matches('/').to_owned()
    } else {
        return None;
    };
    Some(rel)
}

fn parse_http_date(s: &str) -> Option<f64> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    if let Ok(d) = chrono::DateTime::parse_from_rfc2822(s) {
        return Some(d.timestamp_millis() as f64);
    }
    if let Ok(d) = chrono::NaiveDateTime::parse_from_str(s, "%a, %d %b %Y %H:%M:%S GMT") {
        return Some(d.and_utc().timestamp_millis() as f64);
    }
    if let Ok(d) = chrono::NaiveDateTime::parse_from_str(s, "%A, %d-%b-%y %H:%M:%S GMT") {
        return Some(d.and_utc().timestamp_millis() as f64);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, body::Bytes as AxumBytes, http::StatusCode, response::IntoResponse};
    use std::sync::{Arc, Mutex};

    fn propfind_response(hrefs: &[(&str, bool, Option<u64>, &str)]) -> String {
        let mut xml =
            String::from(r#"<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:">"#);
        for (href, dir, bytes, modified) in hrefs {
            xml.push_str("<D:response><D:href>");
            xml.push_str(href);
            xml.push_str("</D:href><D:propstat><D:prop><D:resourcetype>");
            if *dir {
                xml.push_str("<D:collection/>");
            }
            xml.push_str("</D:resourcetype>");
            if let Some(n) = bytes {
                xml.push_str(&format!("<D:getcontentlength>{n}</D:getcontentlength>"));
            }
            xml.push_str(&format!(
                "<D:getlastmodified>{modified}</D:getlastmodified><D:getetag>\"abc\"</D:getetag>"
            ));
            xml.push_str("</D:prop></D:propstat></D:response>");
        }
        xml.push_str("</D:multistatus>");
        xml
    }

    #[tokio::test]
    async fn parses_webdav_multistatus_and_resolves_paths() {
        let xml = propfind_response(&[
            ("/base/", true, None, "Sat, 02 Jan 2027 10:00:00 GMT"),
            ("/base/song-0/", true, None, "Sat, 02 Jan 2027 10:00:00 GMT"),
        ]);
        let entries = parse_multistatus(&xml, "http://example.test/base");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].path, "song-0");
        assert_eq!(entries[0].name, "song-0");
        assert!(entries[0].is_dir);
        assert_eq!(entries[0].modified_ms, Some(1_798_884_000_000.0));
    }

    #[tokio::test]
    async fn resolves_encoded_base_paths_absolute_hrefs_and_segment_boundaries() {
        let xml = propfind_response(&[
            ("/dav/My%20Music/", true, None, "Sat, 02 Jan 2027 10:00:00 GMT"),
            ("/dav/My%20Music/song-0/", true, None, "Sat, 02 Jan 2027 10:00:00 GMT"),
            (
                "http://example.test/dav/My%20Music/song-1/chart.json",
                false,
                Some(5),
                "Sat, 02 Jan 2027 10:00:00 GMT",
            ),
            ("song-2/f0.json", false, Some(7), "Sat, 02 Jan 2027 10:00:00 GMT"),
            // Same string prefix but not a whole path segment: must be rejected.
            ("/dav/My%20Music2/other/", true, None, "Sat, 02 Jan 2027 10:00:00 GMT"),
        ]);
        let entries = parse_multistatus(&xml, "http://example.test/dav/My%20Music");
        let paths: Vec<&str> = entries.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(paths, ["song-0", "song-1/chart.json", "song-2/f0.json"]);
        assert!(
            href_to_relative("/dav/My%20Music2/other/", "http://example.test/dav/My%20Music")
                .is_none()
        );
        assert_eq!(
            href_to_relative(
                "https://example.test/dav/My%20Music/song-0/chart.json",
                "https://example.test/dav/My%20Music"
            )
            .as_deref(),
            Some("song-0/chart.json")
        );
    }

    #[tokio::test]
    async fn http_probe_accepts_static_host_without_root_listing_but_not_bad_credentials() {
        // Static hosts often refuse OPTIONS and return 403/404 for `/` while serving files.
        let app =
            Router::new().fallback(|method: axum::http::Method, uri: axum::http::Uri| async move {
                if uri.path().trim_matches('/') == "broken-auth" {
                    return (StatusCode::UNAUTHORIZED, "").into_response();
                }
                let _ = method;
                (StatusCode::NOT_FOUND, "").into_response()
            });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let cfg = RemoteStorageConfig {
            mode: RemoteStorageMode::Http,
            url: format!("http://{addr}"),
            token: None,
            username: None,
            password: None,
        };
        let caps = adapter_with_client(&cfg, client()).probe().await;
        assert!(caps.reachable && caps.readable, "{caps:?}");
        assert!(caps.error.is_none(), "{caps:?}");

        let core_app = Router::new().fallback(|method: axum::http::Method| async move {
            if method == axum::http::Method::OPTIONS {
                (StatusCode::NOT_FOUND, "").into_response()
            } else {
                (StatusCode::UNAUTHORIZED, "").into_response()
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, core_app).await;
        });
        let cfg = RemoteStorageConfig {
            mode: RemoteStorageMode::Http,
            url: format!("http://{addr}"),
            token: Some("bad".into()),
            username: None,
            password: None,
        };
        let caps = adapter_with_client(&cfg, client()).probe().await;
        assert!(caps.reachable && !caps.readable, "{caps:?}");
        assert!(caps.error.is_some(), "{caps:?}");
    }

    #[test]
    fn validates_and_redacts_remote_urls() {
        assert!(valid_url("https://storage.example/base"));
        assert!(!valid_url("https://user:password@storage.example"));
        assert!(!valid_url("https://storage.example?q=1"));
        assert!(!valid_url("ftp://storage.example"));
        assert_eq!(
            redact_url("https://user:password@storage.example/base"),
            "https://storage.example/base"
        );
        assert_eq!(redact_url("https://storage.example/base"), "https://storage.example/base");
    }

    #[tokio::test]
    async fn webdav_adapter_reads_writes_and_lists_with_basic_auth() {
        #[derive(Default)]
        struct Store {
            files: std::collections::HashMap<String, Vec<u8>>,
            dirs: std::collections::HashSet<String>,
            auth: Vec<String>,
        }
        let store = Arc::new(Mutex::new(Store::default()));
        let store_for_app = store.clone();
        let app = Router::new().fallback(
            move |method: axum::http::Method,
                  uri: axum::http::Uri,
                  headers: axum::http::HeaderMap,
                  body: AxumBytes| {
                let store = store_for_app.clone();
                async move {
                    let path = uri.path().trim_matches('/').to_string();
                    let method_s = method.as_str().to_ascii_uppercase();
                    if method_s == "OPTIONS" {
                        return (
                            StatusCode::OK,
                            [
                                ("dav", "1, 2".to_string()),
                                ("allow", "OPTIONS, GET, HEAD, PROPFIND, MKCOL, PUT".to_string()),
                            ],
                        )
                            .into_response();
                    }
                    {
                        let mut s = store.lock().unwrap();
                        if let Some(a) = headers.get(reqwest::header::AUTHORIZATION) {
                            s.auth.push(a.to_str().unwrap().to_string());
                        }
                    }
                    match method_s.as_str() {
                        "MKCOL" => {
                            store
                                .lock()
                                .unwrap()
                                .dirs
                                .insert(path.trim_end_matches('/').to_string());
                            (StatusCode::CREATED, "").into_response()
                        }
                        "PUT" => {
                            store.lock().unwrap().files.insert(path, body.to_vec());
                            (StatusCode::CREATED, "").into_response()
                        }
                        "MOVE" => {
                            let dest = headers
                                .get("destination")
                                .and_then(|v| v.to_str().ok())
                                .and_then(|v| v.parse::<reqwest::Url>().ok())
                                .map(|u| u.path().trim_matches('/').to_string());
                            let Some(dest) = dest else {
                                return (StatusCode::BAD_REQUEST, "").into_response();
                            };
                            let Some(data) = store.lock().unwrap().files.remove(&path) else {
                                return (StatusCode::NOT_FOUND, "").into_response();
                            };
                            store.lock().unwrap().files.insert(dest, data);
                            (StatusCode::CREATED, "").into_response()
                        }
                        "DELETE" => {
                            store.lock().unwrap().files.remove(&path);
                            (StatusCode::NO_CONTENT, "").into_response()
                        }
                        "GET" | "HEAD" => {
                            let Some(data) = store.lock().unwrap().files.get(&path).cloned() else {
                                return (StatusCode::NOT_FOUND, "").into_response();
                            };
                            (StatusCode::OK, data).into_response()
                        }
                        "PROPFIND" => {
                            let depth = headers
                                .get("depth")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("1")
                                .to_string();
                            let s = store.lock().unwrap();
                            if depth == "0" {
                                if !s.files.contains_key(&path) && !s.dirs.contains(&path) {
                                    return (StatusCode::NOT_FOUND, "").into_response();
                                }
                                let bytes = s.files.get(&path).map(|v| v.len() as u64);
                                let href = format!("/{}/", path);
                                let xml = propfind_response(&[(
                                    &href,
                                    bytes.is_none(),
                                    bytes,
                                    "Sat, 02 Jan 2027 10:00:00 GMT",
                                )]);
                                return (
                                    StatusCode::MULTI_STATUS,
                                    [(reqwest::header::CONTENT_TYPE, "application/xml")],
                                    xml,
                                )
                                    .into_response();
                            }
                            let prefix =
                                if path.is_empty() { String::new() } else { format!("{path}/") };
                            let mut rows = Vec::new();
                            for d in &s.dirs {
                                if let Some(rest) = d.strip_prefix(&prefix)
                                    && !rest.is_empty()
                                    && !rest.contains('/')
                                {
                                    rows.push((
                                        format!("/{d}/"),
                                        true,
                                        None,
                                        "Sat, 02 Jan 2027 10:00:00 GMT",
                                    ));
                                }
                            }
                            for (f, data) in &s.files {
                                if let Some(rest) = f.strip_prefix(&prefix)
                                    && !rest.is_empty()
                                    && !rest.contains('/')
                                {
                                    rows.push((
                                        format!("/{f}"),
                                        false,
                                        Some(data.len() as u64),
                                        "Sat, 02 Jan 2027 10:00:00 GMT",
                                    ));
                                }
                            }
                            let refs: Vec<(&str, bool, Option<u64>, &str)> =
                                rows.iter().map(|(h, d, b, m)| (h.as_str(), *d, *b, *m)).collect();
                            (
                                StatusCode::MULTI_STATUS,
                                [(reqwest::header::CONTENT_TYPE, "application/xml")],
                                propfind_response(&refs),
                            )
                                .into_response()
                        }
                        _ => (StatusCode::METHOD_NOT_ALLOWED, "").into_response(),
                    }
                }
            },
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let cfg = RemoteStorageConfig {
            mode: RemoteStorageMode::Webdav,
            url: format!("http://{addr}"),
            token: None,
            username: Some("alice".into()),
            password: Some("s3cret".into()),
        };
        let adapter = adapter_with_client(&cfg, client());
        let caps = adapter.probe().await;
        assert!(caps.reachable && caps.readable && caps.webdav && caps.writable, "{caps:?}");
        adapter.mkcol("song-0").await.unwrap();
        adapter.put_bytes("song-0/chart.json", b"{}".to_vec(), PutCondition::Create).await.unwrap();
        let bytes = adapter.get_bytes("song-0/chart.json", 100).await.unwrap().unwrap();
        assert_eq!(bytes, b"{}");
        let listed = adapter.list("song-0").await.unwrap();
        assert_eq!(listed.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(), ["chart.json"]);
        assert!(store.lock().unwrap().auth.iter().all(|a| a == "Basic YWxpY2U6czNjcmV0"));
        let missing = adapter.get_bytes("song-0/missing", 100).await.unwrap();
        assert!(missing.is_none());
    }

    #[test]
    fn http_adapter_reports_read_only_capabilities() {
        let cfg = RemoteStorageConfig {
            mode: RemoteStorageMode::Http,
            url: "http://127.0.0.1:1".into(),
            token: None,
            username: None,
            password: None,
        };
        let adapter = adapter_with_client(&cfg, client());
        assert!(!adapter.can_write());
    }

    async fn probe_against(
        allow: Option<&str>,
        dav: bool,
        put_status: StatusCode,
    ) -> StorageCapabilities {
        use axum::http::{HeaderValue, header};
        let allow = allow.map(str::to_owned);
        let app = Router::new().fallback(move |method: axum::http::Method| {
            let allow = allow.clone();
            async move {
                match method.as_str() {
                    "OPTIONS" => {
                        let mut resp = StatusCode::OK.into_response();
                        if dav {
                            resp.headers_mut().insert("dav", HeaderValue::from_static("1, 2"));
                        }
                        if let Some(allow) = allow {
                            resp.headers_mut()
                                .insert(header::ALLOW, HeaderValue::from_str(&allow).unwrap());
                        }
                        resp
                    }
                    "PUT" => put_status.into_response(),
                    "DELETE" => StatusCode::NO_CONTENT.into_response(),
                    "MOVE" => StatusCode::CREATED.into_response(),
                    "PROPFIND" => StatusCode::MULTI_STATUS.into_response(),
                    _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
                }
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let cfg = RemoteStorageConfig {
            mode: RemoteStorageMode::Webdav,
            url: format!("http://{addr}"),
            token: None,
            username: None,
            password: None,
        };
        adapter_with_client(&cfg, client()).probe().await
    }

    #[tokio::test]
    async fn webdav_probe_confirms_writes_instead_of_trusting_collection_allow() {
        // Collections commonly omit methods that do not apply to an existing collection even
        // though the server is writable.
        let cases = [
            (
                "sabre/dav (Nextcloud, ownCloud)",
                "OPTIONS, GET, HEAD, DELETE, PROPFIND, PUT, COPY, MOVE, LOCK, UNLOCK",
            ),
            (
                "Apache mod_dav",
                "OPTIONS, GET, HEAD, POST, DELETE, PROPFIND, PROPPATCH, COPY, MOVE, LOCK, UNLOCK",
            ),
            (
                "Go x/net/webdav",
                "OPTIONS, GET, HEAD, POST, DELETE, PROPFIND, PROPPATCH, COPY, MOVE, LOCK, UNLOCK",
            ),
        ];
        for (name, allow) in cases {
            let caps = probe_against(Some(allow), true, StatusCode::CREATED).await;
            assert!(
                caps.reachable && caps.readable && caps.webdav && caps.writable,
                "{name}: {caps:?}"
            );
            assert!(caps.error.is_none(), "{name}: {caps:?}");
        }
        // OPTIONS without DAV or Allow headers still gets confirmed through PROPFIND and a write.
        let caps = probe_against(None, false, StatusCode::CREATED).await;
        assert!(caps.webdav && caps.writable, "{caps:?}");
    }

    #[tokio::test]
    async fn webdav_probe_reports_read_only_when_put_is_rejected() {
        // An Allow header advertising PUT/MKCOL is only a hint; a rejected write wins.
        let allow = "OPTIONS, GET, HEAD, PROPFIND, MKCOL, PUT";
        let caps = probe_against(Some(allow), true, StatusCode::FORBIDDEN).await;
        assert!(caps.reachable && caps.readable && caps.webdav, "{caps:?}");
        assert!(!caps.writable, "{caps:?}");
        assert!(caps.error.is_none(), "{caps:?}");
    }

    #[tokio::test]
    async fn http_stat_and_get_only_map_404_and_410_to_missing() {
        use axum::http::{HeaderValue, header};
        let app =
            Router::new().fallback(|method: axum::http::Method, uri: axum::http::Uri| async move {
                let status = match uri.path().trim_matches('/') {
                    "missing/file" => StatusCode::NOT_FOUND,
                    "gone/file" => StatusCode::GONE,
                    "denied/file" => StatusCode::UNAUTHORIZED,
                    "broken/file" => StatusCode::INTERNAL_SERVER_ERROR,
                    "ok/file" => StatusCode::OK,
                    _ => StatusCode::NOT_FOUND,
                };
                let mut resp = status.into_response();
                if status == StatusCode::OK {
                    resp.headers_mut()
                        .insert(header::CONTENT_LENGTH, HeaderValue::from_static("4"));
                    if method == axum::http::Method::GET {
                        return (StatusCode::OK, "data").into_response();
                    }
                }
                resp
            });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let cfg = RemoteStorageConfig {
            mode: RemoteStorageMode::Http,
            url: format!("http://{addr}"),
            token: None,
            username: None,
            password: None,
        };
        let adapter = adapter_with_client(&cfg, client());
        assert!(adapter.stat("missing/file").await.unwrap().is_none());
        assert!(adapter.stat("gone/file").await.unwrap().is_none());
        assert!(adapter.stat("denied/file").await.is_err());
        assert!(adapter.stat("broken/file").await.is_err());
        let entry = adapter.stat("ok/file").await.unwrap().unwrap();
        assert_eq!(entry.bytes, Some(4));
        assert!(adapter.get_bytes("missing/file", 100).await.unwrap().is_none());
        assert!(adapter.get_bytes("gone/file", 100).await.unwrap().is_none());
        assert!(adapter.get_bytes("denied/file", 100).await.is_err());
        assert!(adapter.get_bytes("broken/file", 100).await.is_err());
        assert_eq!(adapter.get_bytes("ok/file", 100).await.unwrap().unwrap(), b"data");
    }

    #[tokio::test]
    async fn webdav_head_fallback_only_maps_404_and_410_to_missing() {
        use axum::http::{HeaderValue, header};
        let app =
            Router::new().fallback(|method: axum::http::Method, uri: axum::http::Uri| async move {
                if method == "PROPFIND" {
                    return (StatusCode::METHOD_NOT_ALLOWED, "").into_response();
                }
                let status = match uri.path().trim_matches('/') {
                    "missing/file" => StatusCode::NOT_FOUND,
                    "gone/file" => StatusCode::GONE,
                    "denied/file" => StatusCode::UNAUTHORIZED,
                    "broken/file" => StatusCode::INTERNAL_SERVER_ERROR,
                    "ok/file" => StatusCode::OK,
                    _ => StatusCode::NOT_FOUND,
                };
                let mut resp = status.into_response();
                if status == StatusCode::OK {
                    resp.headers_mut()
                        .insert(header::CONTENT_LENGTH, HeaderValue::from_static("4"));
                    if method == axum::http::Method::GET {
                        return (StatusCode::OK, "data").into_response();
                    }
                }
                resp
            });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let cfg = RemoteStorageConfig {
            mode: RemoteStorageMode::Webdav,
            url: format!("http://{addr}"),
            token: None,
            username: None,
            password: None,
        };
        let adapter = adapter_with_client(&cfg, client());
        assert!(adapter.stat("missing/file").await.unwrap().is_none());
        assert!(adapter.stat("gone/file").await.unwrap().is_none());
        assert!(adapter.stat("denied/file").await.is_err());
        assert!(adapter.stat("broken/file").await.is_err());
        assert_eq!(adapter.stat("ok/file").await.unwrap().unwrap().bytes, Some(4));
        assert!(adapter.get_bytes("missing/file", 100).await.unwrap().is_none());
        assert!(adapter.get_bytes("gone/file", 100).await.unwrap().is_none());
        assert!(adapter.get_bytes("denied/file", 100).await.is_err());
        assert!(adapter.get_bytes("broken/file", 100).await.is_err());
        assert_eq!(adapter.get_bytes("ok/file", 100).await.unwrap().unwrap(), b"data");
    }

    #[tokio::test]
    async fn webdav_probe_requires_move_and_cleans_probe_files() {
        use axum::http::HeaderValue;
        let files = Arc::new(Mutex::new(std::collections::HashSet::<String>::new()));
        let shared = files.clone();
        let app =
            Router::new().fallback(move |method: axum::http::Method, uri: axum::http::Uri| {
                let files = shared.clone();
                async move {
                    let path = uri.path().trim_matches('/').to_string();
                    match method.as_str() {
                        "OPTIONS" => {
                            let mut resp = StatusCode::OK.into_response();
                            resp.headers_mut().insert("dav", HeaderValue::from_static("1, 2"));
                            resp
                        }
                        "PUT" => {
                            files.lock().unwrap().insert(path);
                            (StatusCode::CREATED, "").into_response()
                        }
                        "MOVE" => (StatusCode::METHOD_NOT_ALLOWED, "").into_response(),
                        "DELETE" => {
                            files.lock().unwrap().remove(&path);
                            (StatusCode::NO_CONTENT, "").into_response()
                        }
                        "PROPFIND" => (StatusCode::MULTI_STATUS, "").into_response(),
                        _ => (StatusCode::METHOD_NOT_ALLOWED, "").into_response(),
                    }
                }
            });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let cfg = RemoteStorageConfig {
            mode: RemoteStorageMode::Webdav,
            url: format!("http://{addr}"),
            token: None,
            username: None,
            password: None,
        };
        let caps = adapter_with_client(&cfg, client()).probe().await;
        assert!(caps.reachable && caps.webdav, "{caps:?}");
        assert!(!caps.writable, "MOVE failure must make the remote not writable: {caps:?}");
        assert!(files.lock().unwrap().is_empty(), "probe files were not cleaned up");
    }

    #[tokio::test]
    async fn webdav_probe_reports_put_unauthorized_instead_of_hiding_it() {
        use axum::http::HeaderValue;
        let app = Router::new().fallback(|method: axum::http::Method| async move {
            match method.as_str() {
                "OPTIONS" => {
                    let mut resp = StatusCode::OK.into_response();
                    resp.headers_mut().insert("dav", HeaderValue::from_static("1, 2"));
                    resp
                }
                "PUT" => (StatusCode::UNAUTHORIZED, "").into_response(),
                "DELETE" => (StatusCode::NO_CONTENT, "").into_response(),
                "MOVE" => (StatusCode::CREATED, "").into_response(),
                "PROPFIND" => (StatusCode::MULTI_STATUS, "").into_response(),
                _ => (StatusCode::METHOD_NOT_ALLOWED, "").into_response(),
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let cfg = RemoteStorageConfig {
            mode: RemoteStorageMode::Webdav,
            url: format!("http://{addr}"),
            token: None,
            username: None,
            password: None,
        };
        let caps = adapter_with_client(&cfg, client()).probe().await;
        assert!(!caps.writable, "{caps:?}");
        assert!(
            caps.error.as_deref().is_some_and(|e| e.contains("credentials")),
            "bad credentials were hidden: {caps:?}"
        );
    }

    #[tokio::test]
    async fn webdav_probe_does_not_accumulate_files_when_delete_is_refused() {
        use axum::http::HeaderValue;
        let files = Arc::new(Mutex::new(std::collections::HashSet::<String>::new()));
        let shared = files.clone();
        let app =
            Router::new().fallback(move |method: axum::http::Method, uri: axum::http::Uri| {
                let files = shared.clone();
                async move {
                    let path = uri.path().trim_matches('/').to_string();
                    match method.as_str() {
                        "OPTIONS" => {
                            let mut resp = StatusCode::OK.into_response();
                            resp.headers_mut().insert("dav", HeaderValue::from_static("1, 2"));
                            resp
                        }
                        "PUT" => {
                            files.lock().unwrap().insert(path);
                            (StatusCode::CREATED, "").into_response()
                        }
                        "MOVE" => {
                            let mut files = files.lock().unwrap();
                            if files.remove(&path) {
                                files.insert("kara-sync-probe-moved".to_owned());
                                (StatusCode::CREATED, "").into_response()
                            } else {
                                (StatusCode::NOT_FOUND, "").into_response()
                            }
                        }
                        "DELETE" => (StatusCode::METHOD_NOT_ALLOWED, "").into_response(),
                        "PROPFIND" => (StatusCode::MULTI_STATUS, "").into_response(),
                        _ => (StatusCode::METHOD_NOT_ALLOWED, "").into_response(),
                    }
                }
            });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let cfg = RemoteStorageConfig {
            mode: RemoteStorageMode::Webdav,
            url: format!("http://{addr}"),
            token: None,
            username: None,
            password: None,
        };
        let adapter = adapter_with_client(&cfg, client());
        for _ in 0..4 {
            let caps = adapter.probe().await;
            assert!(caps.writable, "{caps:?}");
        }
        let left = files.lock().unwrap();
        assert!(left.len() <= 2, "probe files accumulated: {left:?}");
    }
}
