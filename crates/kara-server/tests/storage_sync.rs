mod common;
use common::*;
use reqwest::Method;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU16, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

#[derive(Clone)]
struct DavFile {
    bytes: Vec<u8>,
    modified_ms: f64,
}
#[derive(Default)]
struct DavState {
    files: BTreeMap<String, DavFile>,
    dirs: HashSet<String>,
    auth_seen: Vec<String>,
    ops: Vec<String>,
    delay_ms: u64,
}
impl DavState {
    fn put(&mut self, path: &str, bytes: Vec<u8>, modified_ms: f64) {
        let path = path.trim_matches('/').to_owned();
        let mut parts: Vec<&str> = path.split('/').collect();
        parts.pop();
        let mut prefix = String::new();
        for p in parts {
            if !prefix.is_empty() {
                prefix.push('/');
            }
            prefix.push_str(p);
            self.dirs.insert(prefix.clone());
        }
        self.files.insert(path, DavFile { bytes, modified_ms });
    }
}

fn etag_of(path: &str, len: usize) -> String {
    format!("etag-/{path}-{len}")
}

fn http_date(ms: f64) -> String {
    chrono::DateTime::from_timestamp_millis(ms as i64)
        .unwrap()
        .format("%a, %d %b %Y %H:%M:%S GMT")
        .to_string()
}

fn propfind_xml(rows: &[(String, bool, Option<u64>, f64)]) -> String {
    let mut xml =
        String::from(r#"<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:">"#);
    for (href, is_dir, bytes, modified_ms) in rows {
        xml.push_str("<D:response><D:href>");
        xml.push_str(href);
        xml.push_str("</D:href><D:propstat><D:prop><D:resourcetype>");
        if *is_dir {
            xml.push_str("<D:collection/>");
        }
        xml.push_str("</D:resourcetype>");
        if let Some(n) = bytes {
            xml.push_str(&format!("<D:getcontentlength>{n}</D:getcontentlength>"));
        }
        xml.push_str(&format!(
            "<D:getlastmodified>{}</D:getlastmodified><D:getetag>\"{}\"</D:getetag>",
            http_date(*modified_ms),
            etag_of(href.trim_start_matches('/'), bytes.unwrap_or(0) as usize)
        ));
        xml.push_str("</D:prop></D:propstat></D:response>");
    }
    xml.push_str("</D:multistatus>");
    xml
}

/// A GET that signals when it has been entered and waits until the test releases it, so a local
/// edit can be made deterministically while the download is in flight.
struct GetGate {
    entered: Arc<tokio::sync::Semaphore>,
    release: Arc<tokio::sync::Semaphore>,
}
impl GetGate {
    fn new() -> Self {
        Self {
            entered: Arc::new(tokio::sync::Semaphore::new(0)),
            release: Arc::new(tokio::sync::Semaphore::new(0)),
        }
    }
    async fn wait_entered(&self) {
        let _ = self.entered.acquire().await;
    }
    fn release(&self) {
        self.release.add_permits(1);
    }
}

#[derive(Clone)]
struct DavHooks {
    /// One-shot edits applied to the server state after GET has read the old bytes, simulating
    /// another device writing while this sync is deciding what to upload.
    after_get: Arc<Mutex<BTreeMap<String, DavFile>>>,
    gates: Arc<Mutex<BTreeMap<String, Arc<GetGate>>>>,
    options_gate: Arc<Mutex<Option<Arc<GetGate>>>>,
    propfind_status: Arc<AtomicU16>,
    fail_move_subpaths: Arc<AtomicBool>,
}

struct DavMock {
    state: Arc<Mutex<DavState>>,
    url: String,
    hooks: DavHooks,
}
impl DavMock {
    async fn start(writable: bool, expected_auth: Option<String>) -> Self {
        Self::start_with(writable, expected_auth, None).await
    }
    async fn start_with(
        writable: bool,
        expected_auth: Option<String>,
        allow: Option<String>,
    ) -> Self {
        let state = Arc::new(Mutex::new(DavState::default()));
        let hooks = DavHooks {
            after_get: Arc::new(Mutex::new(BTreeMap::new())),
            gates: Arc::new(Mutex::new(BTreeMap::new())),
            options_gate: Arc::new(Mutex::new(None)),
            propfind_status: Arc::new(AtomicU16::new(0)),
            fail_move_subpaths: Arc::new(AtomicBool::new(false)),
        };
        let srv_state = state.clone();
        let srv_hooks = hooks.clone();
        let allow = allow.unwrap_or_else(|| {
            if writable {
                "OPTIONS, GET, HEAD, PROPFIND, MKCOL, PUT".to_string()
            } else {
                "OPTIONS, GET, HEAD, PROPFIND".to_string()
            }
        });
        let app = axum::Router::new().fallback(
            move |method: axum::http::Method,
                  uri: axum::http::Uri,
                  headers: axum::http::HeaderMap,
                  body: axum::body::Bytes| {
                let state = srv_state.clone();
                let hooks = srv_hooks.clone();
                let expected = expected_auth.clone();
                let allow = allow.clone();
                async move {
                    use axum::http::{HeaderValue, StatusCode, header};
                    use axum::response::IntoResponse;
                    let path = uri.path().trim_matches('/').to_string();
                    let method_s = method.as_str().to_ascii_uppercase();
                    {
                        let mut s = state.lock().unwrap();
                        if let Some(a) = headers.get(header::AUTHORIZATION) {
                            s.auth_seen.push(a.to_str().unwrap_or("").to_string());
                        }
                    }
                    if method_s != "OPTIONS" {
                        let delay = state.lock().unwrap().delay_ms;
                        if delay > 0 {
                            tokio::time::sleep(Duration::from_millis(delay)).await;
                        }
                    }
                    if let Some(expected) = expected.as_deref() {
                        let got = headers
                            .get(header::AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        if got != expected {
                            return (StatusCode::UNAUTHORIZED, "").into_response();
                        }
                    }
                    match method_s.as_str() {
                        "OPTIONS" => {
                            let gate = hooks.options_gate.lock().unwrap().clone();
                            if let Some(gate) = gate {
                                gate.entered.add_permits(1);
                                let _ = gate.release.acquire().await;
                            }
                            let mut resp = StatusCode::OK.into_response();
                            resp.headers_mut().insert("dav", HeaderValue::from_static("1, 2"));
                            resp.headers_mut()
                                .insert(header::ALLOW, HeaderValue::from_str(&allow).unwrap());
                            resp
                        }
                        "MKCOL" => {
                            if !writable {
                                return (StatusCode::FORBIDDEN, "").into_response();
                            }
                            state
                                .lock()
                                .unwrap()
                                .dirs
                                .insert(path.trim_end_matches('/').to_string());
                            state.lock().unwrap().ops.push(format!("MKCOL {path}"));
                            (StatusCode::CREATED, "").into_response()
                        }
                        "PUT" => {
                            if !writable {
                                return (StatusCode::FORBIDDEN, "").into_response();
                            }
                            let len = body.len();
                            {
                                let s = state.lock().unwrap();
                                let existing = s.files.get(&path);
                                if let Some(im) = headers.get(header::IF_MATCH) {
                                    let want = im
                                        .to_str()
                                        .unwrap_or("")
                                        .trim()
                                        .trim_matches('"')
                                        .to_string();
                                    let current = existing.map(|f| etag_of(&path, f.bytes.len()));
                                    if current.as_deref() != Some(want.as_str()) {
                                        return (StatusCode::PRECONDITION_FAILED, "")
                                            .into_response();
                                    }
                                } else if let Some(inm) = headers.get(header::IF_NONE_MATCH)
                                    && inm.to_str().unwrap_or("").trim() == "*"
                                    && existing.is_some()
                                {
                                    return (StatusCode::PRECONDITION_FAILED, "").into_response();
                                }
                            }
                            let now =
                                SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis()
                                    as f64;
                            {
                                let mut s = state.lock().unwrap();
                                s.put(&path, body.to_vec(), now);
                                s.ops.push(format!("PUT {path}"));
                            }
                            let tag = format!("\"{}\"", etag_of(&path, len));
                            (
                                StatusCode::CREATED,
                                [(header::ETAG, HeaderValue::from_str(&tag).unwrap())],
                                "",
                            )
                                .into_response()
                        }
                        "DELETE" => {
                            if !writable {
                                return (StatusCode::FORBIDDEN, "").into_response();
                            }
                            state.lock().unwrap().files.remove(&path);
                            state.lock().unwrap().ops.push(format!("DELETE {path}"));
                            (StatusCode::NO_CONTENT, "").into_response()
                        }
                        "MOVE" => {
                            if !writable {
                                return (StatusCode::FORBIDDEN, "").into_response();
                            }
                            let dest = headers
                                .get("destination")
                                .and_then(|v| v.to_str().ok())
                                .and_then(|v| v.parse::<reqwest::Url>().ok())
                                .map(|u| u.path().trim_matches('/').to_string());
                            let Some(dest) = dest else {
                                return (StatusCode::BAD_REQUEST, "").into_response();
                            };
                            if hooks.fail_move_subpaths.load(Ordering::Relaxed)
                                && (path.contains('/') || dest.contains('/'))
                            {
                                return (StatusCode::BAD_GATEWAY, "").into_response();
                            }
                            let mut s = state.lock().unwrap();
                            let Some(file) = s.files.remove(&path) else {
                                return (StatusCode::NOT_FOUND, "").into_response();
                            };
                            s.put(&dest, file.bytes, file.modified_ms);
                            s.ops.push(format!("MOVE {path}->{dest}"));
                            (StatusCode::CREATED, "").into_response()
                        }
                        "GET" => {
                            let Some(file) = state.lock().unwrap().files.get(&path).cloned() else {
                                return (StatusCode::NOT_FOUND, "").into_response();
                            };
                            let gate = hooks.gates.lock().unwrap().get(&path).cloned();
                            if let Some(gate) = gate {
                                gate.entered.add_permits(1);
                                let _ = gate.release.acquire().await;
                            }
                            if let Some(edit) = hooks.after_get.lock().unwrap().remove(&path) {
                                state.lock().unwrap().put(&path, edit.bytes, edit.modified_ms);
                            }
                            (StatusCode::OK, file.bytes).into_response()
                        }
                        "HEAD" => {
                            let Some(file) = state.lock().unwrap().files.get(&path).cloned() else {
                                return (StatusCode::NOT_FOUND, "").into_response();
                            };
                            let mut resp = StatusCode::OK.into_response();
                            resp.headers_mut().insert(
                                header::CONTENT_LENGTH,
                                HeaderValue::from_str(&file.bytes.len().to_string()).unwrap(),
                            );
                            let tag = format!("\"{}\"", etag_of(&path, file.bytes.len()));
                            resp.headers_mut()
                                .insert(header::ETAG, HeaderValue::from_str(&tag).unwrap());
                            resp
                        }
                        "PROPFIND" => {
                            let forced = hooks.propfind_status.load(Ordering::Relaxed);
                            if forced != 0 {
                                let status = StatusCode::from_u16(forced).unwrap();
                                return (status, "").into_response();
                            }
                            let depth = headers
                                .get("depth")
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("1")
                                .to_string();
                            let s = state.lock().unwrap();
                            let mut rows: Vec<(String, bool, Option<u64>, f64)> = Vec::new();
                            if depth == "0" {
                                if let Some(f) = s.files.get(&path) {
                                    rows.push((
                                        format!("/{path}"),
                                        false,
                                        Some(f.bytes.len() as u64),
                                        f.modified_ms,
                                    ));
                                } else if path.is_empty() || s.dirs.contains(&path) {
                                    let href = if path.is_empty() {
                                        "/".to_string()
                                    } else {
                                        format!("/{path}/")
                                    };
                                    rows.push((href, true, None, 1_700_000_000_000.0));
                                } else {
                                    return (StatusCode::NOT_FOUND, "").into_response();
                                }
                            } else {
                                if !path.is_empty() && !s.dirs.contains(&path) {
                                    return (StatusCode::NOT_FOUND, "").into_response();
                                }
                                let prefix = if path.is_empty() {
                                    String::new()
                                } else {
                                    format!("{path}/")
                                };
                                for d in &s.dirs {
                                    if let Some(rest) = d.strip_prefix(&prefix)
                                        && !rest.is_empty()
                                        && !rest.contains('/')
                                    {
                                        rows.push((
                                            format!("/{d}/"),
                                            true,
                                            None,
                                            1_700_000_000_000.0,
                                        ));
                                    }
                                }
                                for (f, file) in &s.files {
                                    if let Some(rest) = f.strip_prefix(&prefix)
                                        && !rest.is_empty()
                                        && !rest.contains('/')
                                    {
                                        rows.push((
                                            format!("/{f}"),
                                            false,
                                            Some(file.bytes.len() as u64),
                                            file.modified_ms,
                                        ));
                                    }
                                }
                            }
                            (
                                StatusCode::MULTI_STATUS,
                                [(header::CONTENT_TYPE, "application/xml")],
                                propfind_xml(&rows),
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
        Self { state, url: format!("http://{addr}"), hooks }
    }
    fn put(&self, path: &str, bytes: Vec<u8>, modified_ms: f64) {
        self.state.lock().unwrap().put(path, bytes, modified_ms);
    }
    fn get(&self, path: &str) -> Option<Vec<u8>> {
        self.state.lock().unwrap().files.get(path.trim_matches('/')).map(|f| f.bytes.clone())
    }
    fn remove(&self, path: &str) {
        self.state.lock().unwrap().files.remove(path.trim_matches('/'));
    }
    fn auth_seen(&self) -> Vec<String> {
        self.state.lock().unwrap().auth_seen.clone()
    }
    fn set_propfind_status(&self, status: u16) {
        self.hooks.propfind_status.store(status, Ordering::Relaxed);
    }
    fn gate_options(&self) -> Arc<GetGate> {
        let gate = Arc::new(GetGate::new());
        *self.hooks.options_gate.lock().unwrap() = Some(gate.clone());
        gate
    }
    fn clear_options_gate(&self) {
        *self.hooks.options_gate.lock().unwrap() = None;
    }
    fn set_fail_move_subpaths(&self, fail: bool) {
        self.hooks.fail_move_subpaths.store(fail, Ordering::Relaxed);
    }
    fn gate_get(&self, path: &str) -> Arc<GetGate> {
        let gate = Arc::new(GetGate::new());
        self.hooks.gates.lock().unwrap().insert(path.trim_matches('/').to_owned(), gate.clone());
        gate
    }
    fn replace_after_next_get(&self, path: &str, bytes: Vec<u8>, modified_ms: f64) {
        self.hooks
            .after_get
            .lock()
            .unwrap()
            .insert(path.trim_matches('/').to_owned(), DavFile { bytes, modified_ms });
    }
    fn ops(&self) -> Vec<String> {
        self.state.lock().unwrap().ops.clone()
    }
    fn set_delay(&self, ms: u64) {
        self.state.lock().unwrap().delay_ms = ms;
    }
}

fn set_mtime(path: &std::path::Path, ms: u64) {
    let f = std::fs::File::options().write(true).open(path).unwrap();
    f.set_modified(UNIX_EPOCH + Duration::from_millis(ms)).unwrap();
}

fn read(path: &std::path::Path) -> Vec<u8> {
    std::fs::read(path).unwrap()
}

/// Startup completes song packages in the background (adds contour/difficulty fields and writes
/// song.json in the current format). Wait for that so metadata stamps are stable during tests.
async fn wait_for_song_packages(s: &Server) {
    let lib = s.dir.join("library");
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        let ready = ["song-0", "song-1", "song-2"].iter().all(|id| {
            std::fs::read(lib.join(id).join("song.json"))
                .ok()
                .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
                .is_some_and(|v| v.get("version").is_some())
        });
        if ready {
            return;
        }
        assert!(std::time::Instant::now() < deadline, "song package completion did not finish");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn patch_remote(s: &Server, owner: &str, body: Value) -> Value {
    let (st, saved) =
        s.call(Method::PATCH, "/settings", Some(owner), json!({"remote_storage": body})).await;
    assert_eq!(st, 200, "{saved}");
    saved
}

async fn run_storage_job(s: &Server, owner: &str, path: &str) -> Value {
    let (st, started) = s.post(path, Some(owner), json!({})).await;
    assert_eq!(st, 202, "start {path}: {started}");
    wait_storage_job(s, owner, &started).await
}

async fn wait_storage_job(s: &Server, owner: &str, started: &Value) -> Value {
    let started_at = started["started_at"].as_f64().unwrap_or(0.0);
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let (st, status) = s.get("/storage/status", Some(owner)).await;
        assert_eq!(st, 200, "{status}");
        if status["job"].is_null()
            && status["last_sync"].as_object().is_some_and(|r| {
                (r["started_at"].as_f64().unwrap_or(-1.0) - started_at).abs() < 0.001
            })
        {
            return status["last_sync"].clone();
        }
        assert!(std::time::Instant::now() < deadline, "job timed out: {status}");
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

/// Plain HTTP storage stays read-only: prefetch downloads missing metadata, probe reports the
/// read-only capability, and write endpoints are refused.
#[tokio::test]
async fn http_remote_storage_prefetch_and_read_only_probe() {
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    let lib = s.dir.join("library");
    let chart0 = read(&lib.join("song-0/chart.json"));
    let f00 = read(&lib.join("song-0/f0.json"));
    std::fs::remove_file(lib.join("song-0/chart.json")).unwrap();
    std::fs::remove_file(lib.join("song-0/f0.json")).unwrap();

    let files: Arc<Mutex<BTreeMap<String, Vec<u8>>>> = Arc::new(Mutex::new(BTreeMap::from([
        ("song-0/chart.json".to_owned(), chart0.clone()),
        ("song-0/f0.json".to_owned(), f00.clone()),
    ])));
    let fstate = files.clone();
    let app =
        axum::Router::new().fallback(move |method: axum::http::Method, uri: axum::http::Uri| {
            let fstate = fstate.clone();
            async move {
                use axum::http::StatusCode;
                use axum::response::IntoResponse;
                if method == axum::http::Method::OPTIONS {
                    return (StatusCode::NO_CONTENT, "").into_response();
                }
                if method != axum::http::Method::GET && method != axum::http::Method::HEAD {
                    return (StatusCode::NOT_FOUND, "").into_response();
                }
                let p = uri.path().trim_matches('/').to_string();
                let Some(bytes) = fstate.lock().unwrap().get(&p).cloned() else {
                    return (StatusCode::NOT_FOUND, "").into_response();
                };
                (StatusCode::OK, bytes).into_response()
            }
        });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let url = format!("http://{addr}");

    let saved = patch_remote(
        &s,
        &o,
        json!({"enabled": true, "url": url, "mode": "http", "cache_songs": 2}),
    )
    .await;
    assert_eq!(saved["remote_storage"]["mode"], "http");

    let (st, caps) = s.post("/storage/probe", Some(&o), json!({})).await;
    assert_eq!(st, 200, "{caps}");
    assert_eq!(
        (
            caps["reachable"].as_bool(),
            caps["readable"].as_bool(),
            caps["webdav"].as_bool(),
            caps["writable"].as_bool(),
            caps["mode"].as_str()
        ),
        (Some(true), Some(true), Some(false), Some(false), Some("http"))
    );

    let prefetched = run_storage_job(&s, &o, "/storage/prefetch").await;
    assert_eq!(prefetched["kind"], "prefetch");
    assert_eq!(read(&lib.join("song-0/chart.json")), chart0);
    assert_eq!(read(&lib.join("song-0/f0.json")), f00);
    let song0 =
        prefetched["songs"].as_array().unwrap().iter().find(|x| x["song_id"] == "song-0").unwrap();
    assert!(song0["downloaded"].as_array().unwrap().iter().any(|f| f == "chart.json"));
    assert!(song0["downloaded"].as_array().unwrap().iter().any(|f| f == "f0.json"));
    assert_eq!(prefetched["counts"]["downloaded"], 2);

    let (st, _) = s.post("/storage/sync", Some(&o), json!({})).await;
    assert_eq!(st, 403);
    let (st, _) = s.post("/storage/upload", Some(&o), json!({})).await;
    assert_eq!(st, 403);

    let (st, status) = s.get("/storage/status", Some(&o)).await;
    assert_eq!(st, 200, "{status}");
    assert_eq!(status["configured"], true);
    assert_eq!(status["mode"], "http");
    assert_eq!(status["capabilities"]["writable"], false);
    assert_eq!(status["last_sync"]["kind"], "prefetch");
    s.stop().await;
}

/// Writable WebDAV: the first sync records baselines, prefetch pulls newer remote metadata and
/// remote-only metadata, sync uploads local edits, and conflicts leave both sides untouched.
#[tokio::test]
async fn webdav_prefetch_sync_upload_and_conflicts() {
    let dav = DavMock::start(true, Some("Basic YWxpY2U6c2VjcmV0".into())).await;
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    let lib = s.dir.join("library");

    let chart0 = read(&lib.join("song-0/chart.json"));
    let f00 = read(&lib.join("song-0/f0.json"));
    let chart1 = read(&lib.join("song-1/chart.json"));
    let song0_json = read(&lib.join("song-0/song.json"));
    let instrumental0 = read(&lib.join("song-0/instrumental.flac"));

    let saved = patch_remote(
        &s,
        &o,
        json!({
            "enabled": true,
            "url": dav.url,
            "mode": "webdav",
            "username": "alice",
            "password": "secret",
            "token": "bearer-should-not-be-used",
            "cache_songs": 2
        }),
    )
    .await;
    assert_eq!(saved["remote_storage"]["mode"], "webdav");
    assert_eq!(saved["remote_storage"]["username"], "alice");
    assert_eq!(saved["remote_storage"]["has_password"], true);
    assert_eq!(saved["remote_storage"]["password"], "");
    assert_eq!(saved["remote_storage"]["token"], "");
    assert_eq!(saved["remote_storage"]["has_token"], true);

    let (st, caps) = s.post("/storage/probe", Some(&o), json!({})).await;
    assert_eq!(st, 200, "{caps}");
    assert_eq!(
        (
            caps["reachable"].as_bool(),
            caps["readable"].as_bool(),
            caps["webdav"].as_bool(),
            caps["writable"].as_bool(),
            caps["mode"].as_str()
        ),
        (Some(true), Some(true), Some(true), Some(true), Some("webdav"))
    );

    // Empty remote: the first sync uploads local metadata/media and records baselines.
    let first = run_storage_job(&s, &o, "/storage/sync").await;
    assert!(first["errors"].as_array().unwrap().is_empty(), "{first}");
    assert_eq!(dav.get("song-0/chart.json").unwrap(), chart0);
    assert_eq!(dav.get("song-0/f0.json").unwrap(), f00);
    assert_eq!(dav.get("song-0/song.json").unwrap(), song0_json);
    assert_eq!(dav.get("song-0/instrumental.flac").unwrap(), instrumental0);

    // song-0 chart: remote edit is newer -> prefetch downloads remote.
    let remote_chart0 = [chart0.as_slice(), b"\n"].concat();
    dav.put("song-0/chart.json", remote_chart0.clone(), 1_800_000_000_000.0);
    // song-0 f0: local edit -> prefetch skips it, sync uploads it.
    let local_f00 = [f00.as_slice(), b"\n"].concat();
    std::fs::write(lib.join("song-0/f0.json"), &local_f00).unwrap();
    set_mtime(&lib.join("song-0/f0.json"), 1_800_000_000_000);
    // song-1 chart: both sides changed -> conflict, neither side overwritten.
    let local_chart1 = [chart1.as_slice(), b"\n"].concat();
    std::fs::write(lib.join("song-1/chart.json"), &local_chart1).unwrap();
    set_mtime(&lib.join("song-1/chart.json"), 1_800_000_000_000);
    let remote_chart1 = [chart1.as_slice(), b" remote"].concat();
    dav.put("song-1/chart.json", remote_chart1.clone(), 1_800_000_000_000.0);
    // A song that exists only remotely.
    let mut song1_value: Value =
        serde_json::from_slice(&read(&lib.join("song-1/song.json"))).unwrap();
    song1_value["id"] = json!("remote-1");
    song1_value["title"] = json!("Remote Only");
    dav.put("remote-1/song.json", serde_json::to_vec(&song1_value).unwrap(), 1_800_000_000_000.0);
    let mut chart_value: Value =
        serde_json::from_slice(&read(&lib.join("song-1/chart.json"))).unwrap();
    chart_value["song_id"] = json!("remote-1");
    dav.put("remote-1/chart.json", serde_json::to_vec(&chart_value).unwrap(), 1_800_000_000_000.0);
    let mut f0_value: Value = serde_json::from_slice(&read(&lib.join("song-1/f0.json"))).unwrap();
    f0_value["song_id"] = json!("remote-1");
    dav.put("remote-1/f0.json", serde_json::to_vec(&f0_value).unwrap(), 1_800_000_000_000.0);

    // Prefetch: downloads newer remote metadata and remote-only metadata, creates the song.
    let prefetched = run_storage_job(&s, &o, "/storage/prefetch").await;
    assert_eq!(read(&lib.join("song-0/chart.json")), remote_chart0);
    assert!(lib.join("remote-1/song.json").is_file());
    assert!(lib.join("remote-1/chart.json").is_file());
    assert!(lib.join("remote-1/f0.json").is_file());
    assert_eq!(s.get("/songs/remote-1", Some(&o)).await.0, 200);
    let p0 =
        prefetched["songs"].as_array().unwrap().iter().find(|x| x["song_id"] == "song-0").unwrap();
    assert!(p0["downloaded"].as_array().unwrap().iter().any(|f| f == "chart.json"));
    let pr = prefetched["songs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["song_id"] == "remote-1")
        .unwrap();
    assert_eq!(pr["downloaded"].as_array().unwrap().len(), 3);
    // Prefetch does not upload anything.
    assert_eq!(prefetched["counts"]["uploaded"], 0);
    assert_eq!(dav.get("song-0/f0.json").unwrap(), f00);
    assert!(
        prefetched["conflicts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| { c["song_id"] == "song-1" && c["file"] == "chart.json" }),
        "{prefetched}"
    );

    // Sync: local edit uploads, conflicts stay untouched.
    let report = run_storage_job(&s, &o, "/storage/sync").await;
    assert_eq!(report["kind"], "sync");
    let song0 =
        report["songs"].as_array().unwrap().iter().find(|x| x["song_id"] == "song-0").unwrap();
    assert!(
        song0["uploaded"].as_array().unwrap().iter().any(|x| x == "f0.json"),
        "song-0 f0.json not uploaded: {song0}"
    );
    assert_eq!(dav.get("song-0/f0.json").unwrap(), local_f00);
    assert_eq!(read(&lib.join("song-1/chart.json")), local_chart1);
    assert_eq!(dav.get("song-1/chart.json").unwrap(), remote_chart1);
    assert!(
        report["conflicts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| { c["song_id"] == "song-1" && c["file"] == "chart.json" })
    );
    assert_eq!(report["counts"]["conflicts"], 1, "{report}");
    assert!(report["errors"].as_array().unwrap().is_empty(), "{report}");
    assert!(
        dav.auth_seen().iter().all(|a| a == "Basic YWxpY2U6c2VjcmV0"),
        "WebDAV requests must use the configured Basic credentials"
    );

    // A second sync has nothing left to transfer (the unresolved conflict is still reported).
    let again = run_storage_job(&s, &o, "/storage/sync").await;
    assert_eq!(again["counts"]["uploaded"], 0, "{again}");
    assert_eq!(again["counts"]["downloaded"], 0, "{again}");
    assert_eq!(again["counts"]["conflicts"], 1);

    // Upload-only also respects baselines and reports a remote deletion instead of recreating it.
    dav.remove("song-0/f0.json");
    let upload = run_storage_job(&s, &o, "/storage/upload").await;
    assert_eq!(upload["kind"], "upload");
    assert!(
        upload["conflicts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["song_id"] == "song-0" && c["file"] == "f0.json"),
        "{upload}"
    );
    assert!(dav.get("song-0/f0.json").is_none(), "deleted remote file was recreated");
    assert_eq!(upload["counts"]["downloaded"], 0);

    // Without a baseline (fresh manifest), upload missing still restores missing remote files.
    std::fs::remove_file(lib.join(".remote-sync.json")).unwrap();
    let upload = run_storage_job(&s, &o, "/storage/upload").await;
    let song0 =
        upload["songs"].as_array().unwrap().iter().find(|x| x["song_id"] == "song-0").unwrap();
    assert!(song0["uploaded"].as_array().unwrap().iter().any(|f| f == "f0.json"), "{upload}");
    assert_eq!(upload["counts"]["downloaded"], 0);
    assert_eq!(dav.get("song-0/f0.json").unwrap(), local_f00);
    s.stop().await;
}

/// A read-only WebDAV server reports webdav but not writable, and sync is refused.
#[tokio::test]
async fn webdav_read_only_capability_blocks_writes() {
    let dav = DavMock::start(false, None).await;
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    patch_remote(&s, &o, json!({"enabled": true, "url": dav.url, "mode": "webdav"})).await;
    let (st, caps) = s.post("/storage/probe", Some(&o), json!({})).await;
    assert_eq!(st, 200, "{caps}");
    assert_eq!(caps["webdav"], true);
    assert_eq!(caps["writable"], false);
    assert_eq!(caps["readable"], true);
    let (st, err) = s.post("/storage/sync", Some(&o), json!({})).await;
    assert_eq!(st, 403, "{err}");
    assert!(dav.auth_seen().is_empty());
    s.stop().await;
}

/// WebDAV settings keep credentials out of API responses and backups, but persist the mode and
/// secrets in settings.json so a restart keeps them.
#[tokio::test]
async fn webdav_settings_persist_and_secrets_stay_hidden() {
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    let saved = patch_remote(
        &s,
        &o,
        json!({
            "enabled": true,
            "url": "https://dav.example/base/",
            "mode": "webdav",
            "username": "alice",
            "password": "hunter2dav",
            "token": "token-secret",
            "cache_songs": 4
        }),
    )
    .await;
    assert_eq!(saved["remote_storage"]["url"], "https://dav.example/base");
    assert_eq!(saved["remote_storage"]["mode"], "webdav");
    assert_eq!(saved["remote_storage"]["password"], "");
    assert_eq!(saved["remote_storage"]["has_password"], true);
    assert_eq!(saved["remote_storage"]["token"], "");
    assert_eq!(saved["remote_storage"]["has_token"], true);
    assert_eq!(saved["remote_storage"]["password_dropped"], false);

    let raw = std::fs::read_to_string(s.dir.join("settings.json")).unwrap();
    assert!(raw.contains("hunter2dav"));
    assert!(raw.contains("token-secret"));
    let disk: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(disk["remote_storage"]["mode"], "webdav");
    assert_eq!(disk["remote_storage"]["username"], "alice");
    assert_eq!(disk["remote_storage"]["password"], "hunter2dav");

    let (st, visible) = s.get("/settings", Some(&o)).await;
    assert_eq!(st, 200);
    let text = visible.to_string();
    assert!(!text.contains("hunter2dav"));
    assert!(!text.contains("token-secret"));
    assert_eq!(visible["remote_storage"]["has_password"], true);
    assert_eq!(visible["remote_storage"]["mode"], "webdav");

    // Changing the host drops both stored secrets and marks both as dropped in the response.
    let dropped = patch_remote(&s, &o, json!({"url": "https://other-dav.example"})).await;
    assert_eq!(dropped["remote_storage"]["has_password"], false);
    assert_eq!(dropped["remote_storage"]["has_token"], false);
    assert_eq!(dropped["remote_storage"]["password_dropped"], true);
    assert_eq!(dropped["remote_storage"]["token_dropped"], true);

    // Restore WebDAV settings, then restart with the same data folder.
    patch_remote(
        &s,
        &o,
        json!({
            "url": "https://dav.example/base",
            "mode": "webdav",
            "username": "alice",
            "password": "hunter2dav",
            "token": "token-secret"
        }),
    )
    .await;
    let dir = s.pause().await;
    let s2 = start(Opts { dir: Some(dir), ..Default::default() }).await;
    let (st, got) = s2.get("/settings", Some(&o)).await;
    assert_eq!(st, 200);
    assert_eq!(got["remote_storage"]["mode"], "webdav");
    assert_eq!(got["remote_storage"]["username"], "alice");
    assert_eq!(got["remote_storage"]["has_password"], true);
    assert_eq!(got["remote_storage"]["has_token"], true);
    assert_eq!(got["remote_storage"]["password"], "");
    assert_eq!(got["remote_storage"]["token"], "");
    assert_eq!(got["remote_storage"]["cache_songs"], 4);
    s2.stop().await;
}

/// WebDAV repairs truncated or replaced local media with a temp PUT + MOVE, and uploads media
/// before song.json so other clients never see metadata pointing at missing files.
#[tokio::test]
async fn webdav_repairs_media_atomically_and_uploads_it_before_song_json() {
    let dav = DavMock::start(true, Some("Basic YWxpY2U6c2VjcmV0".into())).await;
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    let lib = s.dir.join("library");
    let instrumental0 = read(&lib.join("song-0/instrumental.flac"));
    // An authoritative song.json declares the local media size, allowing repair of a truncated
    // remote file on the first sync without a baseline.
    let mut song0_value: Value =
        serde_json::from_slice(&read(&lib.join("song-0/song.json"))).unwrap();
    song0_value["stems"]["instrumental"]["bytes"] = json!(instrumental0.len() as f64);
    std::fs::write(lib.join("song-0/song.json"), serde_json::to_vec(&song0_value).unwrap())
        .unwrap();
    // Remote has a truncated media file and no song.json yet.
    dav.put("song-0/instrumental.flac", b"partial".to_vec(), 1_700_000_000_000.0);
    patch_remote(
        &s,
        &o,
        json!({
            "enabled": true,
            "url": dav.url,
            "mode": "webdav",
            "username": "alice",
            "password": "secret",
            "cache_songs": 2
        }),
    )
    .await;

    let report = run_storage_job(&s, &o, "/storage/sync").await;
    let song0 =
        report["songs"].as_array().unwrap().iter().find(|x| x["song_id"] == "song-0").unwrap();
    assert!(song0["uploaded"].as_array().unwrap().iter().any(|f| f == "instrumental.flac"));
    assert!(song0["uploaded"].as_array().unwrap().iter().any(|f| f == "song.json"));
    assert_eq!(dav.get("song-0/instrumental.flac").unwrap(), instrumental0);
    let ops = dav.ops();
    let media_idx = ops
        .iter()
        .position(|op| {
            op == "MOVE song-0/.instrumental.flac.tmp->song-0/instrumental.flac"
                || (op.starts_with("MOVE song-0/.")
                    && op.ends_with(".tmp->song-0/instrumental.flac"))
        })
        .unwrap_or_else(|| panic!("no atomic media move in ops: {ops:?}"));
    let song_idx = ops
        .iter()
        .position(|op| op == "PUT song-0/song.json")
        .unwrap_or_else(|| panic!("no song.json upload in ops: {ops:?}"));
    assert!(media_idx < song_idx, "media must be uploaded before song.json: {ops:?}");
    assert!(
        dav.state.lock().unwrap().files.keys().all(|k| !k.contains(".tmp")),
        "temporary upload file was not moved away: {:?}",
        dav.state.lock().unwrap().files.keys().collect::<Vec<_>>()
    );

    // Replacing local media uploads the new content over the old remote size.
    let replacement: Vec<u8> = (0..120_000u32).map(|x| (x % 239) as u8).collect();
    std::fs::write(lib.join("song-0/instrumental.flac"), &replacement).unwrap();
    set_mtime(&lib.join("song-0/instrumental.flac"), 1_700_000_300_000);
    let report = run_storage_job(&s, &o, "/storage/sync").await;
    let song0 =
        report["songs"].as_array().unwrap().iter().find(|x| x["song_id"] == "song-0").unwrap();
    assert!(
        song0["uploaded"].as_array().unwrap().iter().any(|f| f == "instrumental.flac"),
        "{song0}"
    );
    assert_eq!(dav.get("song-0/instrumental.flac").unwrap(), replacement);
    assert!(report["errors"].as_array().unwrap().is_empty(), "{report}");
    s.stop().await;
}

/// Background sync jobs reject concurrent starts with 409, can be cancelled, and a settings
/// change discards the old job's report instead of restoring it after reset.
#[tokio::test]
async fn storage_jobs_run_in_background_cancel_and_ignore_stale_reports() {
    let dav = DavMock::start(true, Some("Basic YWxpY2U6c2VjcmV0".into())).await;
    dav.set_delay(60);
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    patch_remote(
        &s,
        &o,
        json!({
            "enabled": true,
            "url": dav.url,
            "mode": "webdav",
            "username": "alice",
            "password": "secret",
            "cache_songs": 2
        }),
    )
    .await;

    let (st, started) = s.post("/storage/prefetch", Some(&o), json!({})).await;
    assert_eq!(st, 202, "{started}");
    assert_eq!(started["running"], true);
    let (st, conflict) = s.post("/storage/prefetch", Some(&o), json!({})).await;
    assert_eq!(st, 409, "{conflict}");
    let (st, _) = s.post("/storage/sync", Some(&o), json!({})).await;
    assert_eq!(st, 409);

    let (st, _) = s.call(Method::DELETE, "/storage/job", Some(&o), json!({})).await;
    assert_eq!(st, 204);
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let (st, status) = s.get("/storage/status", Some(&o)).await;
        assert_eq!(st, 200);
        if status["job"].is_null() {
            assert!(status["last_sync"].is_object() || status["last_sync"].is_null());
            break;
        }
        assert!(std::time::Instant::now() < deadline, "cancel did not finish: {status}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // A settings change resets state and cancels the running job; its late report must not return.
    let (st, started) = s.post("/storage/prefetch", Some(&o), json!({})).await;
    assert_eq!(st, 202, "{started}");
    patch_remote(&s, &o, json!({"cache_songs": 3})).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let (st, status) = s.get("/storage/status", Some(&o)).await;
        assert_eq!(st, 200);
        if status["job"].is_null() {
            assert!(status["last_sync"].is_null(), "outdated report restored: {status}");
            assert!(status["capabilities"].is_null(), "outdated capabilities restored: {status}");
            break;
        }
        assert!(std::time::Instant::now() < deadline, "stale job did not finish: {status}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    s.stop().await;
}

/// Deletions after a baseline are reported as conflicts instead of silently resurrecting a
/// deleted local or remote file.
#[tokio::test]
async fn webdav_sync_reports_deletions_instead_of_resurrecting() {
    let dav = DavMock::start(true, Some("Basic YWxpY2U6c2VjcmV0".into())).await;
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    let lib = s.dir.join("library");
    patch_remote(
        &s,
        &o,
        json!({
            "enabled": true,
            "url": dav.url,
            "mode": "webdav",
            "username": "alice",
            "password": "secret",
            "cache_songs": 2
        }),
    )
    .await;
    let first = run_storage_job(&s, &o, "/storage/sync").await;
    assert!(first["errors"].as_array().unwrap().is_empty(), "{first}");

    // Deleting a local metadata file must not download it again on prefetch.
    std::fs::remove_file(lib.join("song-0/f0.json")).unwrap();
    let prefetch = run_storage_job(&s, &o, "/storage/prefetch").await;
    assert!(!lib.join("song-0/f0.json").exists(), "deleted local file was resurrected");
    assert!(
        prefetch["conflicts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["song_id"] == "song-0" && c["file"] == "f0.json"),
        "{prefetch}"
    );
    // Keeping the deleted local side accepts the deletion by removing the remote copy too.
    let (st, body) = s
        .post(
            "/storage/resolve",
            Some(&o),
            json!({"song_id": "song-0", "file": "f0.json", "keep": "local"}),
        )
        .await;
    assert_eq!(st, 204, "{body}");
    assert!(dav.get("song-0/f0.json").is_none(), "accepted local deletion left remote file");
    let after = run_storage_job(&s, &o, "/storage/prefetch").await;
    assert!(
        !after["conflicts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["song_id"] == "song-0" && c["file"] == "f0.json"),
        "accepted deletion conflict returned: {after}"
    );

    // Deleting a remote metadata file must not upload it again on sync.
    dav.remove("song-0/chart.json");
    let sync = run_storage_job(&s, &o, "/storage/sync").await;
    assert!(dav.get("song-0/chart.json").is_none(), "deleted remote file was reuploaded");
    assert!(lib.join("song-0/chart.json").is_file());
    assert!(
        sync["conflicts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["song_id"] == "song-0" && c["file"] == "chart.json"),
        "{sync}"
    );
    // Keeping the deleted remote side accepts the deletion by removing the local copy too.
    let (st, body) = s
        .post(
            "/storage/resolve",
            Some(&o),
            json!({"song_id": "song-0", "file": "chart.json", "keep": "remote"}),
        )
        .await;
    assert_eq!(st, 204, "{body}");
    assert!(!lib.join("song-0/chart.json").exists(), "accepted remote deletion left local file");
    let after = run_storage_job(&s, &o, "/storage/sync").await;
    assert!(
        !after["conflicts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["song_id"] == "song-0" && c["file"] == "chart.json"),
        "accepted deletion conflict returned: {after}"
    );

    // Deleting a whole local song must not be resurrected by remote discovery.
    std::fs::remove_dir_all(lib.join("song-1")).unwrap();
    let prefetch = run_storage_job(&s, &o, "/storage/prefetch").await;
    assert!(!lib.join("song-1/song.json").exists(), "deleted song was resurrected");
    assert!(
        prefetch["conflicts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["song_id"] == "song-1" && c["file"] == "song.json"),
        "{prefetch}"
    );
    s.stop().await;
}

/// Conflict resolution can keep either side and updates the manifest/report.
#[tokio::test]
async fn webdav_conflict_resolution_keeps_chosen_side() {
    let dav = DavMock::start(true, Some("Basic YWxpY2U6c2VjcmV0".into())).await;
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    let lib = s.dir.join("library");
    let local_chart = read(&lib.join("song-0/chart.json"));
    let remote_chart = [local_chart.as_slice(), b" remote"].concat();
    dav.put("song-0/chart.json", remote_chart.clone(), 1_700_000_000_000.0);
    set_mtime(&lib.join("song-0/chart.json"), 1_700_000_000_000);
    patch_remote(
        &s,
        &o,
        json!({
            "enabled": true,
            "url": dav.url,
            "mode": "webdav",
            "username": "alice",
            "password": "secret"
        }),
    )
    .await;
    let report = run_storage_job(&s, &o, "/storage/sync").await;
    assert_eq!(report["counts"]["conflicts"], 1, "{report}");
    let (st, body) = s
        .post(
            "/storage/resolve",
            Some(&o),
            json!({"song_id": "song-0", "file": "chart.json", "keep": "local"}),
        )
        .await;
    assert_eq!(st, 204, "{body}");
    assert_eq!(dav.get("song-0/chart.json").unwrap(), local_chart);
    let (st, status) = s.get("/storage/status", Some(&o)).await;
    assert_eq!(st, 200);
    assert_eq!(status["last_sync"]["counts"]["conflicts"], 0, "{status}");
    s.stop().await;
}

/// B1: mainstream WebDAV servers omit PUT/MKCOL from a collection's Allow header even when the
/// server is writable. The probe confirms with a temporary write, and sync still works.
#[tokio::test]
async fn webdav_probe_accepts_realistic_allow_headers_and_syncs() {
    let cases = [
        ("sabre", "OPTIONS, GET, HEAD, DELETE, PROPFIND, PUT, COPY, MOVE, LOCK, UNLOCK"),
        (
            "apache",
            "OPTIONS, GET, HEAD, POST, DELETE, PROPFIND, PROPPATCH, COPY, MOVE, LOCK, UNLOCK",
        ),
        ("go", "OPTIONS, GET, HEAD, POST, DELETE, PROPFIND, PROPPATCH, COPY, MOVE, LOCK, UNLOCK"),
    ];
    for (name, allow) in cases {
        let dav = DavMock::start_with(true, None, Some(allow.to_string())).await;
        let s = start(Opts::default()).await;
        let (o, _) = s.owner().await;
        wait_for_song_packages(&s).await;
        patch_remote(
            &s,
            &o,
            json!({"enabled": true, "url": dav.url, "mode": "webdav", "cache_songs": 2}),
        )
        .await;
        let (st, caps) = s.post("/storage/probe", Some(&o), json!({})).await;
        assert_eq!(st, 200, "{name}: {caps}");
        assert_eq!(
            (caps["webdav"].as_bool(), caps["writable"].as_bool(), caps["readable"].as_bool()),
            (Some(true), Some(true), Some(true)),
            "{name}: {caps}"
        );
        let report = run_storage_job(&s, &o, "/storage/sync").await;
        assert!(report["errors"].as_array().unwrap().is_empty(), "{name}: {report}");
        assert!(report["counts"]["uploaded"].as_u64().unwrap() > 0, "{name}: {report}");
        s.stop().await;
    }
}

/// B2: after a baseline exists, a local edit must not be uploaded by prefetch.
#[tokio::test]
async fn prefetch_never_uploads_after_baseline() {
    let dav = DavMock::start(true, None).await;
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    let lib = s.dir.join("library");
    patch_remote(
        &s,
        &o,
        json!({"enabled": true, "url": dav.url, "mode": "webdav", "cache_songs": 2}),
    )
    .await;
    let report = run_storage_job(&s, &o, "/storage/sync").await;
    assert!(report["errors"].as_array().unwrap().is_empty(), "{report}");
    let synced_f0 = dav.get("song-0/f0.json").unwrap();

    let local_f0 = [read(&lib.join("song-0/f0.json")).as_slice(), b" local"].concat();
    std::fs::write(lib.join("song-0/f0.json"), &local_f0).unwrap();

    let prefetch = run_storage_job(&s, &o, "/storage/prefetch").await;
    assert_eq!(prefetch["counts"]["uploaded"], 0, "{prefetch}");
    assert!(prefetch["errors"].as_array().unwrap().is_empty(), "{prefetch}");
    assert_eq!(dav.get("song-0/f0.json").unwrap(), synced_f0);
    assert_eq!(read(&lib.join("song-0/f0.json")), local_f0);
    s.stop().await;
}

/// B2: in HTTP mode prefetch must skip the local edit instead of attempting a read-only upload.
#[tokio::test]
async fn http_prefetch_does_not_try_to_upload_local_edits() {
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    let lib = s.dir.join("library");
    let chart0 = read(&lib.join("song-0/chart.json"));
    std::fs::remove_file(lib.join("song-0/chart.json")).unwrap();
    let files: Arc<Mutex<BTreeMap<String, Vec<u8>>>> =
        Arc::new(Mutex::new(BTreeMap::from([("song-0/chart.json".to_owned(), chart0.clone())])));
    let fstate = files.clone();
    let app =
        axum::Router::new().fallback(move |method: axum::http::Method, uri: axum::http::Uri| {
            let fstate = fstate.clone();
            async move {
                use axum::http::{StatusCode, header};
                use axum::response::IntoResponse;
                if method != axum::http::Method::GET && method != axum::http::Method::HEAD {
                    return (StatusCode::NOT_FOUND, "").into_response();
                }
                let p = uri.path().trim_matches('/').to_string();
                let Some(bytes) = fstate.lock().unwrap().get(&p).cloned() else {
                    return (StatusCode::NOT_FOUND, "").into_response();
                };
                if method == axum::http::Method::HEAD {
                    let mut resp = StatusCode::OK.into_response();
                    resp.headers_mut().insert(
                        header::CONTENT_LENGTH,
                        axum::http::HeaderValue::from_str(&bytes.len().to_string()).unwrap(),
                    );
                    return resp;
                }
                (StatusCode::OK, bytes).into_response()
            }
        });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let url = format!("http://{addr}");
    patch_remote(&s, &o, json!({"enabled": true, "url": url, "mode": "http", "cache_songs": 2}))
        .await;
    let report = run_storage_job(&s, &o, "/storage/prefetch").await;
    assert_eq!(read(&lib.join("song-0/chart.json")), chart0);

    let edited = [chart0.as_slice(), b" local"].concat();
    std::fs::write(lib.join("song-0/chart.json"), &edited).unwrap();
    let prefetch = run_storage_job(&s, &o, "/storage/prefetch").await;
    assert_eq!(prefetch["counts"]["uploaded"], 0, "{prefetch}");
    assert!(prefetch["errors"].as_array().unwrap().is_empty(), "{prefetch}");
    assert_eq!(read(&lib.join("song-0/chart.json")), edited);
    let _ = report;
    s.stop().await;
}

/// B3: baselines belong to one remote. Switching to another server must discard them and must not
/// let older files on the new server overwrite local edits.
#[tokio::test]
async fn switching_remote_discards_baselines() {
    let dav_a = DavMock::start(true, None).await;
    let dav_b = DavMock::start(true, None).await;
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    let lib = s.dir.join("library");
    patch_remote(
        &s,
        &o,
        json!({"enabled": true, "url": dav_a.url, "mode": "webdav", "cache_songs": 2}),
    )
    .await;
    let report = run_storage_job(&s, &o, "/storage/sync").await;
    assert!(report["errors"].as_array().unwrap().is_empty(), "{report}");
    let manifest: Value =
        serde_json::from_slice(&std::fs::read(lib.join(".remote-sync.json")).unwrap()).unwrap();
    assert_eq!(manifest["remote"], dav_a.url);
    assert!(manifest["files"]["song-0"]["chart.json"].is_object(), "{manifest}");

    let local_chart0 = read(&lib.join("song-0/chart.json"));
    let local_f00 = read(&lib.join("song-0/f0.json"));
    let older_chart = [local_chart0.as_slice(), b"\n"].concat();
    let older_f0 = [local_f00.as_slice(), b"\n"].concat();
    dav_b.put("song-0/chart.json", older_chart.clone(), 1_700_000_000_000.0);
    dav_b.put("song-0/f0.json", older_f0.clone(), 1_700_000_000_000.0);

    patch_remote(
        &s,
        &o,
        json!({"enabled": true, "url": dav_b.url, "mode": "webdav", "cache_songs": 2}),
    )
    .await;
    assert!(!lib.join(".remote-sync.json").exists(), "switch must discard baselines");

    // Without a baseline, different content on B is a conflict; older/newer timestamps do not
    // silently pick a side.
    let prefetch = run_storage_job(&s, &o, "/storage/prefetch").await;
    assert_eq!(read(&lib.join("song-0/chart.json")), local_chart0);
    assert_eq!(read(&lib.join("song-0/f0.json")), local_f00);
    assert_eq!(dav_b.get("song-0/chart.json").unwrap(), older_chart);
    assert_eq!(prefetch["counts"]["uploaded"], 0, "{prefetch}");
    for file in ["chart.json", "f0.json"] {
        assert!(
            prefetch["conflicts"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["song_id"] == "song-0" && c["file"] == file),
            "expected conflict for {file}: {prefetch}"
        );
    }
    let song0 =
        prefetch["songs"].as_array().unwrap().iter().find(|x| x["song_id"] == "song-0").unwrap();
    assert!(
        !song0["downloaded"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f == "chart.json" || f == "f0.json"),
        "{prefetch}"
    );
    let manifest: Value =
        serde_json::from_slice(&std::fs::read(lib.join(".remote-sync.json")).unwrap()).unwrap();
    assert_eq!(manifest["remote"], dav_b.url);

    // Sync also reports the conflicts instead of overwriting B.
    let sync = run_storage_job(&s, &o, "/storage/sync").await;
    assert_eq!(dav_b.get("song-0/chart.json").unwrap(), older_chart);
    assert!(
        sync["conflicts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["song_id"] == "song-0" && c["file"] == "chart.json"),
        "{sync}"
    );
    for file in ["chart.json", "f0.json"] {
        let (st, body) = s
            .post(
                "/storage/resolve",
                Some(&o),
                json!({"song_id": "song-0", "file": file, "keep": "local"}),
            )
            .await;
        assert_eq!(st, 204, "{file}: {body}");
    }
    assert_eq!(dav_b.get("song-0/chart.json").unwrap(), local_chart0);
    assert_eq!(dav_b.get("song-0/f0.json").unwrap(), local_f00);
    assert!(sync["errors"].as_array().unwrap().is_empty(), "{sync}");

    // A newer remote edit on B is downloaded using the new baseline.
    let newer_chart = [local_chart0.as_slice(), b"\n\n"].concat();
    dav_b.put("song-0/chart.json", newer_chart.clone(), 1_800_000_000_000.0);
    let prefetch = run_storage_job(&s, &o, "/storage/prefetch").await;
    let local_now = read(&lib.join("song-0/chart.json"));
    assert_eq!(local_now.len(), newer_chart.len(), "{prefetch}");
    assert_eq!(local_now, newer_chart, "{prefetch}");
    assert!(
        !prefetch["conflicts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["song_id"] == "song-0" && c["file"] == "chart.json"),
        "{prefetch}"
    );
    s.stop().await;
}

/// M2: with no baseline, timestamps only one second apart (common with HTTP dates) must not pick
/// a side; both sides stay untouched and a conflict is reported.
#[tokio::test]
async fn first_sync_conflicts_when_timestamps_are_too_close() {
    let dav = DavMock::start(true, None).await;
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    let lib = s.dir.join("library");
    let chart1 = read(&lib.join("song-1/chart.json"));
    let f01 = read(&lib.join("song-1/f0.json"));
    let remote_chart = [chart1.as_slice(), b" remote"].concat();
    let remote_f0 = [f01.as_slice(), b" remote"].concat();
    dav.put("song-1/chart.json", remote_chart.clone(), 1_700_000_000_000.0);
    dav.put("song-1/f0.json", remote_f0.clone(), 1_700_000_010_000.0);
    // Local chart is 0.8 s newer than the remote; local f0 is 0.8 s older than the remote.
    set_mtime(&lib.join("song-1/chart.json"), 1_700_000_000_800);
    set_mtime(&lib.join("song-1/f0.json"), 1_700_000_009_200);
    patch_remote(
        &s,
        &o,
        json!({"enabled": true, "url": dav.url, "mode": "webdav", "cache_songs": 2}),
    )
    .await;
    let report = run_storage_job(&s, &o, "/storage/sync").await;
    for file in ["chart.json", "f0.json"] {
        assert!(
            report["conflicts"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["song_id"] == "song-1" && c["file"] == file),
            "expected conflict for {file}: {report}"
        );
    }
    assert_eq!(read(&lib.join("song-1/chart.json")), chart1);
    assert_eq!(read(&lib.join("song-1/f0.json")), f01);
    assert_eq!(dav.get("song-1/chart.json").unwrap(), remote_chart);
    assert_eq!(dav.get("song-1/f0.json").unwrap(), remote_f0);
    assert!(report["errors"].as_array().unwrap().is_empty(), "{report}");
    s.stop().await;
}

/// M1: a remote edit between reading and uploading is rejected by If-Match instead of being
/// overwritten, and the upload is reported as a conflict.
#[tokio::test]
async fn remote_edit_during_upload_is_reported_as_conflict() {
    let dav = DavMock::start(true, None).await;
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    let lib = s.dir.join("library");
    patch_remote(
        &s,
        &o,
        json!({"enabled": true, "url": dav.url, "mode": "webdav", "cache_songs": 2}),
    )
    .await;
    let report = run_storage_job(&s, &o, "/storage/sync").await;
    assert!(report["errors"].as_array().unwrap().is_empty(), "{report}");

    let local_f0 = [read(&lib.join("song-0/f0.json")).as_slice(), b" local"].concat();
    std::fs::write(lib.join("song-0/f0.json"), &local_f0).unwrap();
    let other_device = b"{\"from\":\"another-device\"}".to_vec();
    dav.replace_after_next_get("song-0/f0.json", other_device.clone(), 1_800_000_000_000.0);

    let report = run_storage_job(&s, &o, "/storage/sync").await;
    assert!(
        report["conflicts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["song_id"] == "song-0" && c["file"] == "f0.json"),
        "{report}"
    );
    assert_eq!(dav.get("song-0/f0.json").unwrap(), other_device);
    assert_eq!(read(&lib.join("song-0/f0.json")), local_f0);
    assert!(report["errors"].as_array().unwrap().is_empty(), "{report}");
    s.stop().await;
}

/// M1: a local edit made while a download is in flight is not overwritten.
#[tokio::test]
async fn local_edit_during_download_is_kept() {
    let dav = DavMock::start(true, None).await;
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    let lib = s.dir.join("library");
    patch_remote(
        &s,
        &o,
        json!({"enabled": true, "url": dav.url, "mode": "webdav", "cache_songs": 2}),
    )
    .await;
    let report = run_storage_job(&s, &o, "/storage/sync").await;
    assert!(report["errors"].as_array().unwrap().is_empty(), "{report}");

    let mut song_value: Value =
        serde_json::from_slice(&read(&lib.join("song-0/song.json"))).unwrap();
    song_value["title"] = json!("Remote Title");
    let remote_song = serde_json::to_vec(&song_value).unwrap();
    dav.put("song-0/song.json", remote_song.clone(), 1_800_000_000_000.0);

    let gate = dav.gate_get("song-0/song.json");
    let http = s.http.clone();
    let base = s.base.clone();
    let token = o.clone();
    let task = tokio::spawn(async move {
        let req = http.post(format!("{base}/storage/prefetch")).bearer_auth(token).json(&json!({}));
        send(req).await
    });
    gate.wait_entered().await;

    let (st, song) =
        s.call(Method::PATCH, "/songs/song-0", Some(&o), json!({"title": "Local Title"})).await;
    assert_eq!(st, 200, "{song}");
    assert_eq!(song["title"], "Local Title");

    gate.release();
    let (st, started) = task.await.unwrap();
    assert_eq!(st, 202, "{started}");
    let prefetch = wait_storage_job(&s, &o, &started).await;
    let local: Value = serde_json::from_slice(&read(&lib.join("song-0/song.json"))).unwrap();
    assert_eq!(local["title"], "Local Title");
    assert_eq!(dav.get("song-0/song.json").unwrap(), remote_song);
    assert!(
        prefetch["conflicts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["song_id"] == "song-0" && c["file"] == "song.json"),
        "{prefetch}"
    );
    s.stop().await;
}

/// M5: HTTP HEAD failures are reported instead of looking like missing remote files.
#[tokio::test]
async fn http_head_errors_are_reported() {
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    let lib = s.dir.join("library");
    let chart0 = read(&lib.join("song-0/chart.json"));
    std::fs::remove_file(lib.join("song-0/chart.json")).unwrap();
    std::fs::remove_file(lib.join("song-0/f0.json")).unwrap();
    let files: Arc<Mutex<BTreeMap<String, Vec<u8>>>> =
        Arc::new(Mutex::new(BTreeMap::from([("song-0/chart.json".to_owned(), chart0.clone())])));
    let fstate = files.clone();
    let head_status = Arc::new(AtomicU16::new(401));
    let hs = head_status.clone();
    let app =
        axum::Router::new().fallback(move |method: axum::http::Method, uri: axum::http::Uri| {
            let fstate = fstate.clone();
            let head_status = hs.load(Ordering::Relaxed);
            async move {
                use axum::http::{HeaderValue, StatusCode, header};
                use axum::response::IntoResponse;
                if method == axum::http::Method::HEAD && head_status != 0 {
                    let status = StatusCode::from_u16(head_status).unwrap();
                    return (status, "").into_response();
                }
                let p = uri.path().trim_matches('/').to_string();
                let Some(bytes) = fstate.lock().unwrap().get(&p).cloned() else {
                    return (StatusCode::NOT_FOUND, "").into_response();
                };
                if method == axum::http::Method::HEAD {
                    let mut resp = StatusCode::OK.into_response();
                    resp.headers_mut().insert(
                        header::CONTENT_LENGTH,
                        HeaderValue::from_str(&bytes.len().to_string()).unwrap(),
                    );
                    return resp;
                }
                if method == axum::http::Method::GET {
                    return (StatusCode::OK, bytes).into_response();
                }
                (StatusCode::METHOD_NOT_ALLOWED, "").into_response()
            }
        });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let url = format!("http://{addr}");
    patch_remote(&s, &o, json!({"enabled": true, "url": url, "mode": "http", "cache_songs": 2}))
        .await;

    for status in [401u16, 500] {
        head_status.store(status, Ordering::Relaxed);
        let report = run_storage_job(&s, &o, "/storage/prefetch").await;
        let errors = report["errors"].as_array().unwrap();
        assert!(!errors.is_empty(), "{status}: {report}");
        assert_eq!(report["counts"]["errors"].as_u64().unwrap() as usize, errors.len(), "{report}");
        assert_eq!(report["counts"]["downloaded"], 0, "{status}: {report}");
        assert!(!lib.join("song-0/chart.json").exists());
    }

    head_status.store(0, Ordering::Relaxed);
    let report = run_storage_job(&s, &o, "/storage/prefetch").await;
    assert!(report["errors"].as_array().unwrap().is_empty(), "{report}");
    assert_eq!(read(&lib.join("song-0/chart.json")), chart0);
    s.stop().await;
}

/// M5: a failed root listing is reported instead of silently missing remote-only songs.
#[tokio::test]
async fn webdav_root_listing_errors_are_reported() {
    let dav = DavMock::start(true, None).await;
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    patch_remote(
        &s,
        &o,
        json!({"enabled": true, "url": dav.url, "mode": "webdav", "cache_songs": 2}),
    )
    .await;
    for status in [401u16, 500] {
        dav.set_propfind_status(status);
        let report = run_storage_job(&s, &o, "/storage/prefetch").await;
        let errors = report["errors"].as_array().unwrap();
        assert!(
            errors.iter().any(|e| e["message"]
                .as_str()
                .unwrap_or("")
                .contains("could not list the remote folder")),
            "{status}: {report}"
        );
        assert_eq!(report["counts"]["errors"].as_u64().unwrap() as usize, errors.len(), "{report}");
        assert_eq!(report["counts"]["downloaded"], 0, "{status}: {report}");
    }
    dav.set_propfind_status(0);
    let report = run_storage_job(&s, &o, "/storage/prefetch").await;
    assert!(report["errors"].as_array().unwrap().is_empty(), "{report}");
    s.stop().await;
}

/// M2: without a baseline, a much newer remote timestamp (often upload time, not edit time) must
/// not silently overwrite local edits, and a newer local timestamp must not overwrite remote ones.
#[tokio::test]
async fn first_sync_conflicts_even_when_timestamps_differ() {
    let dav = DavMock::start(true, None).await;
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    let lib = s.dir.join("library");
    let chart1 = read(&lib.join("song-1/chart.json"));
    let f01 = read(&lib.join("song-1/f0.json"));
    let remote_chart = [chart1.as_slice(), b" remote"].concat();
    let remote_f0 = [f01.as_slice(), b" remote"].concat();
    // Remote chart looks much newer than local; remote f0 looks much older than local.
    dav.put("song-1/chart.json", remote_chart.clone(), 2_000_000_000_000.0);
    dav.put("song-1/f0.json", remote_f0.clone(), 1_600_000_000_000.0);
    set_mtime(&lib.join("song-1/chart.json"), 1_700_000_000_000);
    set_mtime(&lib.join("song-1/f0.json"), 1_900_000_000_000);
    patch_remote(
        &s,
        &o,
        json!({"enabled": true, "url": dav.url, "mode": "webdav", "cache_songs": 2}),
    )
    .await;
    let report = run_storage_job(&s, &o, "/storage/sync").await;
    for file in ["chart.json", "f0.json"] {
        assert!(
            report["conflicts"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["song_id"] == "song-1" && c["file"] == file),
            "expected conflict for {file}: {report}"
        );
    }
    assert_eq!(read(&lib.join("song-1/chart.json")), chart1);
    assert_eq!(read(&lib.join("song-1/f0.json")), f01);
    assert_eq!(dav.get("song-1/chart.json").unwrap(), remote_chart);
    assert_eq!(dav.get("song-1/f0.json").unwrap(), remote_f0);
    assert!(report["errors"].as_array().unwrap().is_empty(), "{report}");
    s.stop().await;
}

/// N1: after a baseline exists, newer remote media with the same name and a different size is a
/// conflict, not an overwrite with old local media, even after the newer remote song.json is
/// downloaded. Resolving in favour of the remote downloads the new media.
#[tokio::test]
async fn newer_remote_media_is_not_overwritten_by_old_local_media() {
    let dav = DavMock::start(true, None).await;
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    let lib = s.dir.join("library");
    patch_remote(
        &s,
        &o,
        json!({"enabled": true, "url": dav.url, "mode": "webdav", "cache_songs": 2}),
    )
    .await;
    let first = run_storage_job(&s, &o, "/storage/sync").await;
    assert!(first["errors"].as_array().unwrap().is_empty(), "{first}");
    let old_media = read(&lib.join("song-0/instrumental.flac"));
    let new_media: Vec<u8> = (0..150_000u32).map(|x| (x % 233) as u8).collect();
    let mut song_value: Value =
        serde_json::from_slice(&read(&lib.join("song-0/song.json"))).unwrap();
    song_value["title"] = json!("Reprocessed Remote");
    song_value["stems"]["instrumental"]["bytes"] = json!(new_media.len() as f64);
    let new_song = serde_json::to_vec(&song_value).unwrap();
    dav.put("song-0/song.json", new_song.clone(), 1_900_000_000_000.0);
    dav.put("song-0/instrumental.flac", new_media.clone(), 1_900_000_000_000.0);

    let report = run_storage_job(&s, &o, "/storage/sync").await;
    assert_eq!(dav.get("song-0/song.json").unwrap(), new_song, "newer song.json not downloaded");
    assert_eq!(read(&lib.join("song-0/instrumental.flac")), old_media);
    assert_eq!(dav.get("song-0/instrumental.flac").unwrap(), new_media);
    assert!(
        report["conflicts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["song_id"] == "song-0" && c["file"] == "instrumental.flac"),
        "{report}"
    );
    let song0 =
        report["songs"].as_array().unwrap().iter().find(|x| x["song_id"] == "song-0").unwrap();
    assert!(
        !song0["uploaded"].as_array().unwrap().iter().any(|f| f == "instrumental.flac"),
        "conflicting remote media was overwritten: {report}"
    );
    assert!(report["errors"].as_array().unwrap().is_empty(), "{report}");

    // Keep remote downloads the new media and records a baseline.
    let (st, body) = s
        .post(
            "/storage/resolve",
            Some(&o),
            json!({"song_id": "song-0", "file": "instrumental.flac", "keep": "remote"}),
        )
        .await;
    assert_eq!(st, 204, "{body}");
    assert_eq!(read(&lib.join("song-0/instrumental.flac")), new_media);
    let again = run_storage_job(&s, &o, "/storage/sync").await;
    assert_eq!(again["counts"]["conflicts"], 0, "{again}");
    assert_eq!(again["counts"]["uploaded"], 0, "{again}");
    s.stop().await;
}

/// N1: without a baseline, a remote file whose size differs from local may only be overwritten
/// when the local song.json confirms the local file's size.
#[tokio::test]
async fn first_sync_media_without_matching_song_json_is_a_conflict() {
    let dav = DavMock::start(true, None).await;
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    // Fixture song.json declares 0 bytes; remote media differs.
    dav.put("song-0/instrumental.flac", b"remote-different".to_vec(), 1_900_000_000_000.0);
    patch_remote(
        &s,
        &o,
        json!({"enabled": true, "url": dav.url, "mode": "webdav", "cache_songs": 2}),
    )
    .await;
    let report = run_storage_job(&s, &o, "/storage/sync").await;
    assert!(
        report["conflicts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["song_id"] == "song-0" && c["file"] == "instrumental.flac"),
        "{report}"
    );
    assert_eq!(dav.get("song-0/instrumental.flac").unwrap(), b"remote-different");
    assert!(report["errors"].as_array().unwrap().is_empty(), "{report}");
    s.stop().await;
}

/// N2: a client disconnect during the capability probe releases the job slot instead of blocking
/// every later sync with 409 until restart.
#[tokio::test]
async fn abandoned_start_request_releases_job_slot() {
    let dav = DavMock::start(true, None).await;
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    patch_remote(
        &s,
        &o,
        json!({"enabled": true, "url": dav.url, "mode": "webdav", "cache_songs": 2}),
    )
    .await;
    let gate = dav.gate_options();
    let http = s.http.clone();
    let base = s.base.clone();
    let token = o.clone();
    let task = tokio::spawn(async move {
        let _ = http
            .post(format!("{base}/storage/sync"))
            .bearer_auth(token)
            .json(&json!({}))
            .send()
            .await;
    });
    gate.wait_entered().await;
    task.abort();
    let _ = task.await;
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        let (st, status) = s.get("/storage/status", Some(&o)).await;
        assert_eq!(st, 200);
        if status["job"].is_null() {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "job slot stuck after disconnect: {status}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    gate.release();
    dav.clear_options_gate();
    let (st, started) = s.post("/storage/sync", Some(&o), json!({})).await;
    assert_eq!(st, 202, "slot was not released: {started}");
    let report = wait_storage_job(&s, &o, &started).await;
    assert!(report["errors"].as_array().unwrap().is_empty(), "{report}");
    s.stop().await;
}

/// N3: cancellation while a downloaded song is between writing song.json and reindexing must still
/// leave the song indexed.
#[tokio::test]
async fn cancellation_after_song_json_write_still_reindexes_downloaded_song() {
    let dav = DavMock::start(true, None).await;
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    let lib = s.dir.join("library");
    let mut song: Value = serde_json::from_slice(&read(&lib.join("song-1/song.json"))).unwrap();
    song["id"] = json!("remote-1");
    song["title"] = json!("Remote Only");
    dav.put("remote-1/song.json", serde_json::to_vec(&song).unwrap(), 1_800_000_000_000.0);
    let mut chart: Value = serde_json::from_slice(&read(&lib.join("song-1/chart.json"))).unwrap();
    chart["song_id"] = json!("remote-1");
    dav.put("remote-1/chart.json", serde_json::to_vec(&chart).unwrap(), 1_800_000_000_000.0);
    let mut f0: Value = serde_json::from_slice(&read(&lib.join("song-1/f0.json"))).unwrap();
    f0["song_id"] = json!("remote-1");
    dav.put("remote-1/f0.json", serde_json::to_vec(&f0).unwrap(), 1_800_000_000_000.0);
    patch_remote(
        &s,
        &o,
        json!({"enabled": true, "url": dav.url, "mode": "webdav", "cache_songs": 2}),
    )
    .await;

    let gate = dav.gate_get("remote-1/chart.json");
    let (st, started) = s.post("/storage/prefetch", Some(&o), json!({})).await;
    assert_eq!(st, 202, "{started}");
    gate.wait_entered().await;
    // song.json has been written; the job is now blocked while downloading chart.json.
    assert!(lib.join("remote-1/song.json").is_file());
    let (st, _) = s.call(Method::DELETE, "/storage/job", Some(&o), json!({})).await;
    assert_eq!(st, 204);
    tokio::time::sleep(Duration::from_millis(50)).await;
    gate.release();
    let report = wait_storage_job(&s, &o, &started).await;
    assert!(lib.join("remote-1/song.json").is_file(), "{report}");
    assert_eq!(s.get("/songs/remote-1", Some(&o)).await.0, 200, "song was not indexed: {report}");
    s.stop().await;
}

/// N4: when MOVE fails at runtime the temporary file is deleted and a direct upload fallback still
/// completes the media upload.
#[tokio::test]
async fn media_move_failure_falls_back_and_cleans_temp_files() {
    let dav = DavMock::start(true, None).await;
    dav.set_fail_move_subpaths(true);
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    let lib = s.dir.join("library");
    let instrumental0 = read(&lib.join("song-0/instrumental.flac"));
    patch_remote(
        &s,
        &o,
        json!({"enabled": true, "url": dav.url, "mode": "webdav", "cache_songs": 2}),
    )
    .await;
    let report = run_storage_job(&s, &o, "/storage/sync").await;
    assert!(report["errors"].as_array().unwrap().is_empty(), "{report}");
    assert_eq!(dav.get("song-0/instrumental.flac").unwrap(), instrumental0);
    let ops = dav.ops();
    assert!(
        ops.iter().any(|op| { op.starts_with("DELETE song-0/.") && op.ends_with(".tmp") }),
        "temporary upload file was not cleaned up: {ops:?}"
    );
    let files = dav.state.lock().unwrap().files.keys().cloned().collect::<Vec<_>>();
    assert!(
        files.iter().all(|k| !k.contains(".tmp") && !k.starts_with("kara-sync-probe")),
        "temporary files left behind: {files:?}"
    );
    s.stop().await;
}

/// Minor: resolve refuses to run while a background job is active.
#[tokio::test]
async fn resolve_conflict_rejects_while_job_is_running() {
    let dav = DavMock::start(true, None).await;
    dav.set_delay(80);
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    patch_remote(
        &s,
        &o,
        json!({"enabled": true, "url": dav.url, "mode": "webdav", "cache_songs": 2}),
    )
    .await;
    let (st, started) = s.post("/storage/prefetch", Some(&o), json!({})).await;
    assert_eq!(st, 202, "{started}");
    let (st, body) = s
        .post(
            "/storage/resolve",
            Some(&o),
            json!({"song_id": "song-0", "file": "chart.json", "keep": "local"}),
        )
        .await;
    assert_eq!(st, 409, "{body}");
    wait_storage_job(&s, &o, &started).await;
    s.stop().await;
}

/// Minor: resolving a conflict in favour of local uses the remote ETag shown in the conflict, so an
/// unseen remote edit is rejected instead of overwritten.
#[tokio::test]
async fn resolve_keep_local_rejects_unseen_remote_edit() {
    let dav = DavMock::start(true, None).await;
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    let lib = s.dir.join("library");
    let local_chart = read(&lib.join("song-0/chart.json"));
    let remote_chart = [local_chart.as_slice(), b" remote"].concat();
    dav.put("song-0/chart.json", remote_chart.clone(), 1_700_000_000_000.0);
    set_mtime(&lib.join("song-0/chart.json"), 1_700_000_000_000);
    patch_remote(
        &s,
        &o,
        json!({"enabled": true, "url": dav.url, "mode": "webdav", "cache_songs": 2}),
    )
    .await;
    let report = run_storage_job(&s, &o, "/storage/sync").await;
    assert!(
        report["conflicts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["song_id"] == "song-0" && c["file"] == "chart.json"),
        "{report}"
    );
    let unseen = [remote_chart.as_slice(), b" unseen"].concat();
    dav.put("song-0/chart.json", unseen.clone(), 1_800_000_000_000.0);
    let (st, body) = s
        .post(
            "/storage/resolve",
            Some(&o),
            json!({"song_id": "song-0", "file": "chart.json", "keep": "local"}),
        )
        .await;
    assert_eq!(st, 409, "{body}");
    assert_eq!(dav.get("song-0/chart.json").unwrap(), unseen);
    assert_eq!(read(&lib.join("song-0/chart.json")), local_chart);
    s.stop().await;
}

/// Minor: changing only the username discards baselines, while disabling storage keeps the manifest.
#[tokio::test]
async fn username_change_resets_baselines_and_disable_keeps_manifest() {
    let dav = DavMock::start(true, None).await;
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    wait_for_song_packages(&s).await;
    let lib = s.dir.join("library");
    patch_remote(
        &s,
        &o,
        json!({
            "enabled": true,
            "url": dav.url,
            "mode": "webdav",
            "username": "alice",
            "cache_songs": 2
        }),
    )
    .await;
    let report = run_storage_job(&s, &o, "/storage/sync").await;
    assert!(report["errors"].as_array().unwrap().is_empty(), "{report}");
    assert!(lib.join(".remote-sync.json").is_file());
    patch_remote(&s, &o, json!({"username": "bob"})).await;
    assert!(!lib.join(".remote-sync.json").exists(), "username change must reset baselines");

    let report = run_storage_job(&s, &o, "/storage/sync").await;
    assert!(report["errors"].as_array().unwrap().is_empty(), "{report}");
    assert!(lib.join(".remote-sync.json").is_file());
    patch_remote(&s, &o, json!({"enabled": false})).await;
    assert!(lib.join(".remote-sync.json").is_file(), "disable must keep baselines");
    patch_remote(&s, &o, json!({"enabled": true})).await;
    let report = run_storage_job(&s, &o, "/storage/sync").await;
    assert_eq!(report["counts"]["conflicts"], 0, "{report}");
    assert_eq!(report["counts"]["uploaded"], 0, "{report}");
    assert_eq!(report["counts"]["downloaded"], 0, "{report}");
    s.stop().await;
}
