mod common;
use common::*;
use reqwest::Method;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashSet},
    sync::{Arc, Mutex},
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
    fn mkdir(&mut self, path: &str) {
        let mut prefix = String::new();
        for p in path.trim_matches('/').split('/').filter(|p| !p.is_empty()) {
            if !prefix.is_empty() {
                prefix.push('/');
            }
            prefix.push_str(p);
            self.dirs.insert(prefix.clone());
        }
    }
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
            "<D:getlastmodified>{}</D:getlastmodified><D:getetag>\"etag-{}-{}\"</D:getetag>",
            http_date(*modified_ms),
            href,
            bytes.unwrap_or(0)
        ));
        xml.push_str("</D:prop></D:propstat></D:response>");
    }
    xml.push_str("</D:multistatus>");
    xml
}

struct DavMock {
    state: Arc<Mutex<DavState>>,
    url: String,
}
impl DavMock {
    async fn start(writable: bool, expected_auth: Option<String>) -> Self {
        let state = Arc::new(Mutex::new(DavState::default()));
        let srv_state = state.clone();
        let app = axum::Router::new().fallback(
            move |method: axum::http::Method,
                  uri: axum::http::Uri,
                  headers: axum::http::HeaderMap,
                  body: axum::body::Bytes| {
                let state = srv_state.clone();
                let expected = expected_auth.clone();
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
                            let mut resp = StatusCode::OK.into_response();
                            resp.headers_mut().insert("dav", HeaderValue::from_static("1, 2"));
                            let allow = if writable {
                                "OPTIONS, GET, HEAD, PROPFIND, MKCOL, PUT"
                            } else {
                                "OPTIONS, GET, HEAD, PROPFIND"
                            };
                            resp.headers_mut()
                                .insert(header::ALLOW, HeaderValue::from_static(allow));
                            resp
                        }
                        "MKCOL" => {
                            if !writable {
                                return (StatusCode::FORBIDDEN, "").into_response();
                            }
                            state.lock().unwrap().mkdir(&path);
                            (StatusCode::CREATED, "").into_response()
                        }
                        "PUT" => {
                            if !writable {
                                return (StatusCode::FORBIDDEN, "").into_response();
                            }
                            let now =
                                SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis()
                                    as f64;
                            state.lock().unwrap().put(&path, body.to_vec(), now);
                            (StatusCode::CREATED, "").into_response()
                        }
                        "GET" => {
                            let Some(file) = state.lock().unwrap().files.get(&path).cloned() else {
                                return (StatusCode::NOT_FOUND, "").into_response();
                            };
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
                            resp
                        }
                        "PROPFIND" => {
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
        Self { state, url: format!("http://{addr}") }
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
}

fn set_mtime(path: &std::path::Path, ms: u64) {
    let f = std::fs::File::options().write(true).open(path).unwrap();
    f.set_modified(UNIX_EPOCH + Duration::from_millis(ms)).unwrap();
}

fn read(path: &std::path::Path) -> Vec<u8> {
    std::fs::read(path).unwrap()
}

async fn patch_remote(s: &Server, owner: &str, body: Value) -> Value {
    let (st, saved) =
        s.call(Method::PATCH, "/settings", Some(owner), json!({"remote_storage": body})).await;
    assert_eq!(st, 200, "{saved}");
    saved
}

/// Plain HTTP storage stays read-only: prefetch downloads missing metadata, probe reports the
/// read-only capability, and write endpoints are refused.
#[tokio::test]
async fn http_remote_storage_prefetch_and_read_only_probe() {
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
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

    let (st, report) = s.post("/storage/prefetch", Some(&o), json!({})).await;
    assert_eq!(st, 200, "{report}");
    assert_eq!(report["kind"], "prefetch");
    assert_eq!(read(&lib.join("song-0/chart.json")), chart0);
    assert_eq!(read(&lib.join("song-0/f0.json")), f00);
    let song0 =
        report["songs"].as_array().unwrap().iter().find(|x| x["song_id"] == "song-0").unwrap();
    assert!(song0["downloaded"].as_array().unwrap().iter().any(|f| f == "chart.json"));
    assert!(song0["downloaded"].as_array().unwrap().iter().any(|f| f == "f0.json"));
    assert_eq!(report["counts"]["downloaded"], 2);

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

/// Writable WebDAV: prefetch pulls newer/remote-only metadata, sync uploads local-newer and
/// missing metadata plus missing media, and reports conflicts without overwriting either side.
#[tokio::test]
async fn webdav_prefetch_sync_upload_and_conflicts() {
    let dav = DavMock::start(true, Some("Basic YWxpY2U6c2VjcmV0".into())).await;
    let s = start(Opts::default()).await;
    let (o, _) = s.owner().await;
    let lib = s.dir.join("library");

    let chart0 = read(&lib.join("song-0/chart.json"));
    let f00 = read(&lib.join("song-0/f0.json"));
    let chart1 = read(&lib.join("song-1/chart.json"));
    let song0_json = read(&lib.join("song-0/song.json"));
    let instrumental0 = read(&lib.join("song-0/instrumental.flac"));

    // song-0 chart: remote is newer -> download remote.
    let remote_chart0 = [chart0.as_slice(), b"\n"].concat();
    dav.put("song-0/chart.json", remote_chart0.clone(), 1_700_000_100_000.0);
    set_mtime(&lib.join("song-0/chart.json"), 1_700_000_000_000);
    // song-0 f0: local is newer -> upload local.
    let local_f00 = [f00.as_slice(), b"\n"].concat();
    std::fs::write(lib.join("song-0/f0.json"), &local_f00).unwrap();
    set_mtime(&lib.join("song-0/f0.json"), 1_700_000_200_000);
    dav.put("song-0/f0.json", f00.clone(), 1_700_000_000_000.0);
    // song-0 song.json and instrumental.flac are missing remotely -> upload.
    // song-1 chart: equal timestamps but different content -> conflict, neither side overwritten.
    let local_chart1 = [chart1.as_slice(), b"\n"].concat();
    std::fs::write(lib.join("song-1/chart.json"), &local_chart1).unwrap();
    set_mtime(&lib.join("song-1/chart.json"), 1_700_000_000_000);
    dav.put("song-1/chart.json", chart1.clone(), 1_700_000_000_000.0);
    // A song that exists only remotely.
    let mut song1_value: Value =
        serde_json::from_slice(&read(&lib.join("song-1/song.json"))).unwrap();
    song1_value["id"] = json!("remote-1");
    song1_value["title"] = json!("Remote Only");
    dav.put("remote-1/song.json", serde_json::to_vec(&song1_value).unwrap(), 1_700_000_050_000.0);
    let chart1_bytes = read(&lib.join("song-1/chart.json"));
    // use a valid chart with id remote-1
    let mut chart_value: Value =
        serde_json::from_slice(&read(&lib.join("song-1/chart.json"))).unwrap();
    chart_value["song_id"] = json!("remote-1");
    dav.put("remote-1/chart.json", serde_json::to_vec(&chart_value).unwrap(), 1_700_000_050_000.0);
    let mut f0_value: Value = serde_json::from_slice(&read(&lib.join("song-1/f0.json"))).unwrap();
    f0_value["song_id"] = json!("remote-1");
    dav.put("remote-1/f0.json", serde_json::to_vec(&f0_value).unwrap(), 1_700_000_050_000.0);
    let _ = chart1_bytes;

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

    // Prefetch: downloads newer remote metadata and remote-only metadata, creates the song.
    let (st, prefetched) = s.post("/storage/prefetch", Some(&o), json!({})).await;
    assert_eq!(st, 200, "{prefetched}");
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
    assert!(dav.get("song-0/f0.json").is_some());
    assert_eq!(dav.get("song-0/f0.json").unwrap(), f00);
    assert!(
        prefetched["conflicts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| { c["song_id"] == "song-1" && c["file"] == "chart.json" })
    );

    // Sync: local-newer/missing metadata and missing media upload, conflict stays untouched.
    let (st, report) = s.post("/storage/sync", Some(&o), json!({})).await;
    assert_eq!(st, 200, "{report}");
    assert_eq!(report["kind"], "sync");
    let song0 =
        report["songs"].as_array().unwrap().iter().find(|x| x["song_id"] == "song-0").unwrap();
    for f in ["f0.json", "song.json", "instrumental.flac"] {
        assert!(
            song0["uploaded"].as_array().unwrap().iter().any(|x| x == f),
            "song-0 {f} not uploaded: {song0}"
        );
    }
    assert_eq!(dav.get("song-0/f0.json").unwrap(), local_f00);
    let remote_song0: Value =
        serde_json::from_slice(&dav.get("song-0/song.json").unwrap()).unwrap();
    assert_eq!(remote_song0["id"], "song-0");
    assert_eq!(
        remote_song0["title"],
        serde_json::from_slice::<Value>(&song0_json).unwrap()["title"]
    );
    assert_eq!(dav.get("song-0/instrumental.flac").unwrap(), instrumental0);
    assert_eq!(read(&lib.join("song-1/chart.json")), local_chart1);
    assert_eq!(dav.get("song-1/chart.json").unwrap(), chart1);
    assert!(
        report["conflicts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| { c["song_id"] == "song-1" && c["file"] == "chart.json" })
    );
    assert_eq!(report["counts"]["conflicts"], 1);
    assert!(report["errors"].as_array().unwrap().is_empty(), "{report}");
    assert!(
        dav.auth_seen().iter().all(|a| a == "Basic YWxpY2U6c2VjcmV0"),
        "WebDAV requests must use the configured Basic credentials"
    );

    // A second sync has nothing left to transfer (the unresolved conflict is still reported).
    let (st, again) = s.post("/storage/sync", Some(&o), json!({})).await;
    assert_eq!(st, 200, "{again}");
    assert_eq!(again["counts"]["uploaded"], 0, "{again}");
    assert_eq!(again["counts"]["downloaded"], 0, "{again}");
    assert_eq!(again["counts"]["conflicts"], 1);

    // Upload missing: restore a deleted remote file without downloading anything.
    dav.remove("song-0/f0.json");
    let (st, upload) = s.post("/storage/upload", Some(&o), json!({})).await;
    assert_eq!(st, 200, "{upload}");
    assert_eq!(upload["kind"], "upload");
    let song0 =
        upload["songs"].as_array().unwrap().iter().find(|x| x["song_id"] == "song-0").unwrap();
    assert!(song0["uploaded"].as_array().unwrap().iter().any(|f| f == "f0.json"));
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
