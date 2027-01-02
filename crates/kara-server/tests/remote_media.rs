//! Remote media cache: export, chart locking, native playback and room outlines.
mod common;
use axum::{
    Router, extract::Path as AxumPath, http::StatusCode, response::IntoResponse, routing::get,
};
use common::*;
use kara_core::*;
use kara_server::services::*;
use reqwest::Method;
use serde_json::{Value, json};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};

async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

async fn remote_source(s: &Server, owner: &str, url: String) {
    let (st, v) = s
        .call(
            Method::PATCH,
            "/settings",
            Some(owner),
            json!({"remote_storage": {"enabled": true, "url": url, "cache_songs": 8}}),
        )
        .await;
    assert_eq!(st, 200, "{v}");
}

/// Exporting fetches every selected asset that was evicted, and reports an error instead of silently
/// leaving out a selected asset that the remote store cannot provide.
#[tokio::test]
async fn export_fetches_evicted_media_and_fails_explicitly() {
    let dir = temp();
    let lib = dir.join("library");
    fixtures(&lib);
    // Give song-1 an original too, so an export would succeed while silently dropping the missing
    // instrumental if it only looked at local files.
    let song1 = lib.join("song-1/song.json");
    let mut v: Value = serde_json::from_slice(&std::fs::read(&song1).unwrap()).unwrap();
    std::fs::write(lib.join("song-1/original.flac"), [9u8; 64]).unwrap();
    v["stems"]["original"] =
        json!({"path": "original.flac", "mime": "audio/flac", "bytes": 64.0, "gain_db": 0.0});
    std::fs::write(&song1, serde_json::to_vec(&v).unwrap()).unwrap();
    // Selected media is only in remote storage now.
    std::fs::remove_file(lib.join("song-0/instrumental.flac")).unwrap();
    std::fs::remove_file(lib.join("song-1/instrumental.flac")).unwrap();

    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let router = Router::new().route(
        "/{id}/{name}",
        get(move |AxumPath((id, name)): AxumPath<(String, String)>| {
            let h = h.clone();
            async move {
                h.fetch_add(1, SeqCst);
                if id == "song-1" && name == "instrumental.flac" {
                    return (StatusCode::INTERNAL_SERVER_ERROR, "failed").into_response();
                }
                if name == "instrumental.flac" {
                    return (StatusCode::OK, b"remote-instrumental".to_vec()).into_response();
                }
                (StatusCode::NOT_FOUND, "missing").into_response()
            }
        }),
    );
    let url = serve(router).await;
    let s = start(Opts { dir: Some(dir), ..Default::default() }).await;
    let (o, _) = s.owner().await;
    remote_source(&s, &o, url).await;

    let (st, e) = s
        .post(
            "/songs/export",
            Some(&o),
            json!({"song_ids": ["song-0"], "playlist_id": null, "video": false, "original": false}),
        )
        .await;
    assert_eq!(st, 201, "{e}");
    let u = e["download_url"].as_str().unwrap().strip_prefix("/api/v1").unwrap();
    let r = s.req(Method::GET, u).bearer_auth(&o).send().await.unwrap();
    assert_eq!(r.status(), 200);
    let bytes = r.bytes().await.unwrap();
    assert!(
        bytes.windows(b"remote-instrumental".len()).any(|w| w == b"remote-instrumental"),
        "the fetched instrumental is in the archive"
    );
    assert!(hits.load(SeqCst) >= 1);

    let (st, e) = s
        .post(
            "/songs/export",
            Some(&o),
            json!({"song_ids": ["song-1"], "playlist_id": null, "video": false, "original": true}),
        )
        .await;
    assert_eq!(st, 502, "{e}");
    assert_eq!(e["code"], "source_unavailable");
    s.stop().await;
}

/// A multi-song export skips only the song whose media is missing, with remote storage off and on;
/// a missing cover is optional and never drops a song.
#[tokio::test]
async fn export_skips_one_bad_song_and_keeps_the_others() {
    let dir = temp();
    let lib = dir.join("library");
    fixtures(&lib);
    std::fs::remove_file(lib.join("song-1/instrumental.flac")).unwrap();
    // Song-2 claims a cover that does not exist on disk or in remote storage.
    let song2 = lib.join("song-2/song.json");
    let mut v: Value = serde_json::from_slice(&std::fs::read(&song2).unwrap()).unwrap();
    v["cover"] = json!({"path": "cover.jpg", "mime": "image/jpeg", "bytes": 4.0, "gain_db": 0.0});
    std::fs::write(&song2, serde_json::to_vec(&v).unwrap()).unwrap();

    // Remote storage off: missing media is a per-song skip, not a whole-export error.
    let s = start(Opts { dir: Some(dir), ..Default::default() }).await;
    let (o, _) = s.owner().await;
    let export = |ids: Value, video: bool| {
        let s = &s;
        let o = &o;
        async move {
            s.post(
                "/songs/export",
                Some(o),
                json!({"song_ids": ids, "playlist_id": null, "video": video, "original": false}),
            )
            .await
        }
    };
    let (st, e) = export(json!(["song-0", "song-1"]), false).await;
    assert_eq!(st, 201, "{e}");
    assert_eq!(e["skipped"].as_array().unwrap().len(), 1, "{e}");
    assert_eq!(e["skipped"][0]["song_id"], "song-1");
    let u = e["download_url"].as_str().unwrap().strip_prefix("/api/v1").unwrap();
    let r = s.req(Method::GET, u).bearer_auth(&o).send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert!(!r.bytes().await.unwrap().is_empty());

    // No song can be exported: fail with the per-song error.
    let (st, e) = export(json!(["song-1"]), false).await;
    assert_ne!(st, 201, "{e}");
    assert_eq!(e["code"], "not_found");

    // The missing cover does not block or skip its song.
    let (st, e) = export(json!(["song-2"]), false).await;
    assert_eq!(st, 201, "{e}");
    assert!(e["skipped"].as_array().unwrap().is_empty(), "{e}");
    s.stop().await;

    // Remote storage on: a remote 404 for the missing file also skips only that song.
    let dir = temp();
    let lib = dir.join("library");
    fixtures(&lib);
    std::fs::remove_file(lib.join("song-1/instrumental.flac")).unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let router = Router::new().route(
        "/{id}/{name}",
        get(move |AxumPath((id, name)): AxumPath<(String, String)>| {
            let h = h.clone();
            async move {
                h.fetch_add(1, SeqCst);
                if id == "song-0" && name == "instrumental.flac" {
                    return (StatusCode::OK, b"remote-instrumental".to_vec()).into_response();
                }
                (StatusCode::NOT_FOUND, "missing").into_response()
            }
        }),
    );
    let url = serve(router).await;
    let s = start(Opts { dir: Some(dir), ..Default::default() }).await;
    let (o, _) = s.owner().await;
    remote_source(&s, &o, url).await;
    let (st, e) = s
        .post(
            "/songs/export",
            Some(&o),
            json!({"song_ids": ["song-0", "song-1"], "playlist_id": null, "video": false, "original": false}),
        )
        .await;
    assert_eq!(st, 201, "{e}");
    assert_eq!(e["skipped"].as_array().unwrap().len(), 1, "{e}");
    assert_eq!(e["skipped"][0]["song_id"], "song-1");
    assert_eq!(e["skipped"][0]["error"]["code"], "not_found");
    assert!(hits.load(SeqCst) >= 1);
    s.stop().await;
}

/// A chart file the song claims to have is required: a remote 404 must not silently drop lyrics.
#[tokio::test]
async fn export_fails_when_a_claimed_chart_is_missing() {
    let dir = temp();
    let lib = dir.join("library");
    fixtures(&lib);
    std::fs::remove_file(lib.join("song-0/chart.json")).unwrap();
    let router = Router::new().route(
        "/{id}/{name}",
        get(move |AxumPath((_id, name)): AxumPath<(String, String)>| async move {
            if name == "chart.json" {
                return (StatusCode::NOT_FOUND, "missing").into_response();
            }
            (StatusCode::NOT_FOUND, "missing").into_response()
        }),
    );
    let url = serve(router).await;
    let s = start(Opts { dir: Some(dir), ..Default::default() }).await;
    let (o, _) = s.owner().await;
    remote_source(&s, &o, url).await;
    let (st, e) = s
        .post(
            "/songs/export",
            Some(&o),
            json!({"song_ids": ["song-0"], "playlist_id": null, "video": false, "original": false}),
        )
        .await;
    assert_ne!(st, 201, "{e}");
    assert_eq!(e["code"], "not_found", "{e}");
    s.stop().await;
}

/// A missing f0.json is optional: a chart with notes is enough to export a song.
#[tokio::test]
async fn export_accepts_a_missing_f0() {
    let dir = temp();
    let lib = dir.join("library");
    fixtures(&lib);
    std::fs::remove_file(lib.join("song-0/f0.json")).unwrap();
    let s = start(Opts { dir: Some(dir), ..Default::default() }).await;
    let (o, _) = s.owner().await;
    let (st, e) = s
        .post(
            "/songs/export",
            Some(&o),
            json!({"song_ids": ["song-0"], "playlist_id": null, "video": false, "original": false}),
        )
        .await;
    assert_eq!(st, 201, "{e}");
    assert!(e["skipped"].as_array().unwrap().is_empty(), "{e}");
    let u = e["download_url"].as_str().unwrap().strip_prefix("/api/v1").unwrap();
    let r = s.req(Method::GET, u).bearer_auth(&o).send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert!(!r.bytes().await.unwrap().is_empty());
    s.stop().await;
}

/// One slow remote chart fetch must not hold the global chart lock while another song is edited.
#[tokio::test]
async fn remote_chart_fetch_does_not_hold_the_chart_lock() {
    let dir = temp();
    let lib = dir.join("library");
    fixtures(&lib);
    let chart0: Vec<u8> = std::fs::read(lib.join("song-0/chart.json")).unwrap();
    let chart1: Vec<u8> = std::fs::read(lib.join("song-1/chart.json")).unwrap();
    std::fs::remove_file(lib.join("song-0/chart.json")).unwrap();

    let (release, eventually) = tokio::sync::watch::channel(false);
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let c0 = chart0.clone();
    let router = Router::new().route(
        "/{id}/{name}",
        get(move |AxumPath((id, name)): AxumPath<(String, String)>| {
            let mut wait = eventually.clone();
            let h = h.clone();
            let c0 = c0.clone();
            async move {
                if id == "song-0" && name == "chart.json" {
                    h.fetch_add(1, SeqCst);
                    let _ = wait.wait_for(|v| *v).await;
                    return (StatusCode::OK, c0).into_response();
                }
                (StatusCode::NOT_FOUND, "missing").into_response()
            }
        }),
    );
    let url = serve(router).await;
    let s = start(Opts { dir: Some(dir), ..Default::default() }).await;
    let (o, _) = s.owner().await;
    remote_source(&s, &o, url).await;

    let ch0: Value = serde_json::from_slice(&chart0).unwrap();
    let ch1: Value = serde_json::from_slice(&chart1).unwrap();
    let slow = {
        let r = s.req(Method::PUT, "/songs/song-0/chart").bearer_auth(&o).json(&ch0);
        tokio::spawn(async move { send(r).await })
    };
    for _ in 0..200 {
        if hits.load(SeqCst) >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(hits.load(SeqCst) >= 1, "the slow chart was never requested");

    let started = Instant::now();
    let (st, b) = tokio::time::timeout(
        Duration::from_secs(1),
        s.call(Method::PUT, "/songs/song-1/chart", Some(&o), ch1),
    )
    .await
    .expect("another chart edit was blocked by the remote fetch");
    assert_eq!(st, 200, "{b}");
    assert!(started.elapsed() < Duration::from_secs(1));

    let _ = release.send(true);
    let (st, b) = slow.await.unwrap();
    assert_eq!(st, 200, "{b}");
    s.stop().await;
}

/// A remote chart that does not answer within a short deadline does not hold up room actions, and
/// the failed chart is not requested again by the very next action.
#[tokio::test]
async fn room_outlines_have_a_deadline_and_remember_failures() {
    let s =
        start(Opts { patch: json!({"party": {"autoplay": false}}), ..Default::default() }).await;
    let (o, _) = s.owner().await;
    let lib = s.dir.join("library");
    let chart0 = std::fs::read(lib.join("song-0/chart.json")).unwrap();

    let (release, eventually) = tokio::sync::watch::channel(false);
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let c0 = chart0.clone();
    let router = Router::new().route(
        "/{id}/{name}",
        get(move |AxumPath((_id, name)): AxumPath<(String, String)>| {
            let mut wait = eventually.clone();
            let h = h.clone();
            let c0 = c0.clone();
            async move {
                if name == "chart.json" {
                    h.fetch_add(1, SeqCst);
                    if tokio::time::timeout(Duration::from_secs(4), wait.wait_for(|v| *v))
                        .await
                        .is_err()
                    {
                        return (StatusCode::NOT_FOUND, "timeout").into_response();
                    }
                    return (StatusCode::OK, c0).into_response();
                }
                (StatusCode::NOT_FOUND, "missing").into_response()
            }
        }),
    );
    let url = serve(router).await;
    remote_source(&s, &o, url).await;
    std::fs::remove_file(lib.join("song-0/chart.json")).unwrap();

    let (a, _) = s.account("A", Role::Member).await;
    let (b, _) = s.account("B", Role::Member).await;
    let pa = s.get("/me", Some(&a)).await.1["profile"].clone();
    let pb = s.get("/me", Some(&b)).await.1["profile"].clone();
    let singers = json!([
        {"part": "a", "profile": pa},
        {"part": "b", "profile": pb}
    ]);
    let mut w = s.ws(json!({"kind": "stage"})).await;
    let started = Instant::now();
    w.send(json!({
        "type": "enqueue",
        "song_id": "song-0",
        "key": null,
        "next": false,
        "singers": singers.clone()
    }))
    .await;
    let r =
        w.room("two singers queued", |r| r["queue"].as_array().is_some_and(|q| q.len() == 1)).await;
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(3),
        "room action waited for the unreachable chart: {elapsed:?}"
    );
    assert_eq!(hits.load(SeqCst), 1);
    let n = hits.load(SeqCst);
    let item = r["queue"][0]["id"].clone();

    let started = Instant::now();
    w.send(json!({
        "type": "update_item",
        "item_id": item,
        "rate": 1.1,
        "singers": singers,
        "key": null,
        "scoring": null,
        "reactions": null,
        "keep": null
    }))
    .await;
    w.room("updated", |r| r["queue"][0]["rate"] == 1.1).await;
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "a failed chart was requested again too soon: {:?}",
        started.elapsed()
    );
    assert_eq!(hits.load(SeqCst), n, "the failed chart was not called again");
    let _ = release.send(true);
    tokio::time::sleep(Duration::from_millis(100)).await;
    s.stop().await;
}

/// A shared archive must not be built from a partly evicted song: missing media is fetched first,
/// and the request fails (without caching an incomplete copy) when remote storage cannot supply it.
#[tokio::test]
async fn shared_archive_fetches_evicted_media_and_fails_when_unavailable() {
    let dir = temp();
    let lib = dir.join("library");
    fixtures(&lib);
    std::fs::remove_file(lib.join("song-0/instrumental.flac")).unwrap();

    let available = Arc::new(AtomicBool::new(false));
    let a = available.clone();
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let router = Router::new().route(
        "/{id}/{name}",
        get(move |AxumPath((_id, name)): AxumPath<(String, String)>| {
            let (a, h) = (a.clone(), h.clone());
            async move {
                if name == "instrumental.flac" {
                    h.fetch_add(1, SeqCst);
                    if a.load(SeqCst) {
                        return (StatusCode::OK, b"remote-instrumental".to_vec()).into_response();
                    }
                }
                (StatusCode::NOT_FOUND, "missing").into_response()
            }
        }),
    );
    let url = serve(router).await;
    let s = start(Opts { dir: Some(dir), ..Default::default() }).await;
    let (o, _) = s.owner().await;
    remote_source(&s, &o, url).await;

    let (st, v) = s
        .call(Method::PATCH, "/compute/share", Some(&o), json!({"enabled": true, "library": true}))
        .await;
    assert_eq!(st, 200, "{v}");
    let code = s.post("/compute/share/code", Some(&o), Value::Null).await.1["code"]
        .as_str()
        .unwrap()
        .to_string();
    let (st, v) = s.post("/compute/pair", None, json!({"code": code, "name": "peer"})).await;
    assert_eq!(st, 201, "{v}");
    let token = v["token"].as_str().unwrap().to_string();

    let r = s
        .req(Method::GET, "/compute/songs/song-0/archive")
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404, "an archive missing media must not be served complete");
    assert!(hits.load(SeqCst) >= 1, "the evicted media was never requested");

    available.store(true, SeqCst);
    let r = s
        .req(Method::GET, "/compute/songs/song-0/archive")
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let bytes = r.bytes().await.unwrap();
    assert!(
        bytes.windows(b"remote-instrumental".len()).any(|w| w == b"remote-instrumental"),
        "the fetched media is in the shared archive"
    );
    s.stop().await;
}

/// An audio engine that records calls and can be checked while a load is pending.
struct LogAudio {
    log: Mutex<Vec<String>>,
    transports: Mutex<Vec<Transport>>,
    tx: tokio::sync::broadcast::Sender<AudioEvent>,
}
impl LogAudio {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            log: Default::default(),
            transports: Default::default(),
            tx: tokio::sync::broadcast::channel(8).0,
        })
    }
    fn add(&self, s: String) {
        self.log.lock().unwrap().push(s);
    }
    fn has(&self, s: &str) -> bool {
        self.log.lock().unwrap().iter().any(|x| x == s)
    }
    fn index(&self, s: &str) -> Option<usize> {
        self.log.lock().unwrap().iter().position(|x| x == s)
    }
    fn emit(&self, e: AudioEvent) {
        let _ = self.tx.send(e);
    }
    fn last_transport(&self) -> Option<Transport> {
        self.transports.lock().unwrap().last().cloned()
    }
    async fn wait_for(&self, s: &str, wait: Duration) -> bool {
        let end = Instant::now() + wait;
        while Instant::now() < end {
            if self.has(s) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.has(s)
    }
}
#[async_trait::async_trait]
impl NativeAudio for LogAudio {
    fn available(&self) -> bool {
        true
    }
    async fn devices(&self) -> SvcResult<Vec<AudioDevice>> {
        Ok(vec![])
    }
    async fn calibrate(&self, _: AudioSettings, _: Option<String>) -> SvcResult<Calibration> {
        Err(ApiError::new(ErrorCode::Internal, "unused"))
    }
    async fn configure(&self, _: &AudioSettings) -> SvcResult<()> {
        Ok(())
    }
    async fn load(&self, s: StageLoad) -> SvcResult<()> {
        self.add(format!("load {}", s.song.id));
        Ok(())
    }
    fn set_transport(&self, t: &Transport) {
        self.transports.lock().unwrap().push(t.clone());
    }
    fn set_mics(&self, _: &[MicConfig]) {}
    fn stop(&self) {
        self.add("stop".into());
    }
    fn subscribe(&self) -> tokio::sync::broadcast::Receiver<AudioEvent> {
        self.tx.subscribe()
    }
}

/// Native playback must process skip/stop while a remote download is pending, and must not apply
/// the stale loaded song afterwards.
#[tokio::test]
async fn native_audio_skips_while_media_downloads() {
    let dir = temp();
    let lib = dir.join("library");
    fixtures(&lib);
    let instrumental = std::fs::read(lib.join("song-0/instrumental.flac")).unwrap();
    let (release, eventually) = tokio::sync::watch::channel(false);
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let router = Router::new().route(
        "/{id}/{name}",
        get(move |AxumPath((_id, name)): AxumPath<(String, String)>| {
            let mut wait = eventually.clone();
            let h = h.clone();
            let instrumental = instrumental.clone();
            async move {
                if name == "instrumental.flac" {
                    h.fetch_add(1, SeqCst);
                    let _ = wait.wait_for(|v| *v).await;
                    return (StatusCode::OK, instrumental).into_response();
                }
                (StatusCode::NOT_FOUND, "missing").into_response()
            }
        }),
    );
    let url = serve(router).await;
    let audio = LogAudio::new();
    let s = start(Opts {
        dir: Some(dir),
        native: true,
        audio: Some(audio.clone()),
        patch: json!({"party": {"autoplay": false}}),
        ..Default::default()
    })
    .await;
    let (o, _) = s.owner().await;
    remote_source(&s, &o, url).await;
    std::fs::remove_file(lib.join("song-0/instrumental.flac")).unwrap();

    let mut w = s.ws(json!({"kind": "stage", "token": o})).await;
    w.send(Ws::enqueue("song-0")).await;
    w.room("queued", |r| r["queue"].as_array().is_some_and(|q| q.len() == 1)).await;
    w.send(json!({"type": "play"})).await;
    for _ in 0..200 {
        if hits.load(SeqCst) >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(hits.load(SeqCst) >= 1, "the instrumental download did not start");

    // The loop must still handle skip/stop while the download is pending.
    w.send(json!({"type": "skip"})).await;
    assert!(
        audio.wait_for("stop", Duration::from_secs(1)).await,
        "audio control loop blocked on the download: {:?}",
        audio.log.lock().unwrap()
    );
    let _ = release.send(true);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !audio.has("load song-0"),
        "a stale load result was applied after skip: {:?}",
        audio.log.lock().unwrap()
    );
    s.stop().await;
}

/// Skipping to a queued remote song stops the old engine, discards the old song's end event,
/// ignores its live events and holds play until the new song has loaded.
#[tokio::test]
async fn native_audio_stops_and_discards_old_song_while_next_downloads() {
    let dir = temp();
    let lib = dir.join("library");
    fixtures(&lib);
    let instrumental = std::fs::read(lib.join("song-1/instrumental.flac")).unwrap();
    let (release, eventually) = tokio::sync::watch::channel(false);
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let router = Router::new().route(
        "/{id}/{name}",
        get(move |AxumPath((id, name)): AxumPath<(String, String)>| {
            let mut wait = eventually.clone();
            let h = h.clone();
            let instrumental = instrumental.clone();
            async move {
                if id == "song-1" && name == "instrumental.flac" {
                    h.fetch_add(1, SeqCst);
                    let _ = wait.wait_for(|v| *v).await;
                    return (StatusCode::OK, instrumental).into_response();
                }
                (StatusCode::NOT_FOUND, "missing").into_response()
            }
        }),
    );
    let url = serve(router).await;
    let audio = LogAudio::new();
    let s = start(Opts {
        dir: Some(dir),
        native: true,
        audio: Some(audio.clone()),
        patch: json!({"party": {"autoplay": true, "start_countdown_s": 0, "show_result_ms": 60000}}),
        ..Default::default()
    })
    .await;
    let (o, _) = s.owner().await;
    remote_source(&s, &o, url).await;
    std::fs::remove_file(lib.join("song-1/instrumental.flac")).unwrap();

    let mut w = s.ws(json!({"kind": "stage", "token": o})).await;
    w.send(Ws::enqueue("song-0")).await;
    w.send(Ws::enqueue("song-1")).await;
    w.room("two songs queued", |r| {
        r["current"]["song"]["id"] == "song-0"
            && r["queue"].as_array().is_some_and(|q| q.len() == 1)
    })
    .await;
    w.send(json!({"type": "play"})).await;
    assert!(
        audio.wait_for("load song-0", Duration::from_secs(2)).await,
        "song-0 did not load: {:?}",
        audio.log.lock().unwrap()
    );
    for _ in 0..200 {
        if audio.last_transport().is_some_and(|t| t.playing) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(audio.last_transport().is_some_and(|t| t.playing), "song-0 is not playing");

    w.send(json!({"type": "skip"})).await;
    w.room("song-1 ready", |r| r["current"]["song"]["id"] == "song-1" && r["phase"] == "ready")
        .await;
    for _ in 0..200 {
        if hits.load(SeqCst) >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(hits.load(SeqCst) >= 1, "song-1 download did not start");
    assert!(
        audio.has("stop"),
        "the old engine was not stopped before the new download: {:?}",
        audio.log.lock().unwrap()
    );
    assert!(
        audio.index("stop").unwrap() > audio.index("load song-0").unwrap(),
        "stop did not come after loading song-0: {:?}",
        audio.log.lock().unwrap()
    );
    assert!(!audio.has("load song-1"));

    // Play during the download enters the singing screen but holds the clock at the start.
    w.send(json!({"type": "play"})).await;
    let r = w
        .room("play pressed", |r| r["phase"] == "singing" && r["transport"]["playing"] == false)
        .await;
    let at_press = r["transport"]["position_ms"].as_f64().unwrap();
    assert!(at_press.abs() < 1000.0, "playback started partway in: {at_press}");

    // Give the room clock time to advance, so a stale engine position would be accepted if it
    // were not ignored while the download is pending.
    tokio::time::sleep(Duration::from_millis(1700)).await;
    audio.emit(AudioEvent::Position { position_ms: 30_000.0, playing: true });
    audio.emit(AudioEvent::Live(LiveScore {
        part: Part::A,
        total: 80.0,
        combo: 5,
        last_line: None,
        techniques: vec![],
    }));
    audio.emit(AudioEvent::Pitch { part: Part::A, frames: vec![] });
    let score: ScoreResult = serde_json::from_value(score(90.0)).unwrap();
    audio.emit(AudioEvent::Ended {
        scores: vec![SingerScore { singer: None, part: Part::A, score }],
        recording: None,
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let r = s.get("/rooms/local", None).await.1;
    assert_eq!(r["phase"], "singing", "stale events changed the room: {r}");
    assert_eq!(r["current"]["song"]["id"], "song-1", "{r}");
    assert!(
        r["transport"]["position_ms"].as_f64().unwrap() < 5000.0,
        "stale position moved the transport: {r}"
    );

    let _ = release.send(true);
    assert!(
        audio.wait_for("load song-1", Duration::from_secs(3)).await,
        "song-1 did not load: {:?}",
        audio.log.lock().unwrap()
    );
    let mut r = s.get("/rooms/local", None).await.1;
    for _ in 0..200 {
        if r["current"]["song"]["id"] == "song-1"
            && r["phase"] == "singing"
            && r["transport"]["playing"] == true
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        r = s.get("/rooms/local", None).await.1;
    }
    assert_eq!(
        (&r["current"]["song"]["id"], &r["phase"], &r["transport"]["playing"]),
        (&json!("song-1"), &json!("singing"), &json!(true)),
        "{r}"
    );
    assert!(
        r["transport"]["position_ms"].as_f64().unwrap().abs() < 1000.0,
        "resumed song did not start at the beginning: {r}"
    );
    let saved = s
        .app()
        .db
        .read(|c| {
            Ok(c.query_row("SELECT COUNT(*) FROM performances WHERE song_id='song-1'", [], |r| {
                r.get::<_, i64>(0)
            })?)
        })
        .await
        .unwrap();
    assert_eq!(saved, 0, "the old song's end was saved as song-1's result");
    s.stop().await;
}

/// Pausing while the current song is still downloading must hold the starting position, not store
/// the download time in `position_ms`, and the song must stay paused after it loads.
#[tokio::test]
async fn native_audio_pause_during_download_keeps_start_position() {
    let dir = temp();
    let lib = dir.join("library");
    fixtures(&lib);
    let instrumental = std::fs::read(lib.join("song-0/instrumental.flac")).unwrap();
    let (release, eventually) = tokio::sync::watch::channel(false);
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let router = Router::new().route(
        "/{id}/{name}",
        get(move |AxumPath((_id, name)): AxumPath<(String, String)>| {
            let mut wait = eventually.clone();
            let h = h.clone();
            let instrumental = instrumental.clone();
            async move {
                if name == "instrumental.flac" {
                    h.fetch_add(1, SeqCst);
                    let _ = wait.wait_for(|v| *v).await;
                    return (StatusCode::OK, instrumental).into_response();
                }
                (StatusCode::NOT_FOUND, "missing").into_response()
            }
        }),
    );
    let url = serve(router).await;
    let audio = LogAudio::new();
    let s = start(Opts {
        dir: Some(dir),
        native: true,
        audio: Some(audio.clone()),
        patch: json!({"party": {"autoplay": false}}),
        ..Default::default()
    })
    .await;
    let (o, _) = s.owner().await;
    remote_source(&s, &o, url).await;
    std::fs::remove_file(lib.join("song-0/instrumental.flac")).unwrap();

    let mut w = s.ws(json!({"kind": "stage", "token": o})).await;
    w.send(Ws::enqueue("song-0")).await;
    w.room("queued", |r| r["queue"].as_array().is_some_and(|q| q.len() == 1)).await;
    w.send(json!({"type": "play"})).await;
    for _ in 0..200 {
        if hits.load(SeqCst) >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(hits.load(SeqCst) >= 1, "the instrumental download did not start");
    // If the clock were running, this would be stored in position_ms when pausing.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    w.send(json!({"type": "pause"})).await;
    for _ in 0..100 {
        if s.get("/rooms/local", None).await.1["transport"]["playing"] == false {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let r = s.get("/rooms/local", None).await.1;
    assert_eq!(r["transport"]["playing"], false, "{r}");
    assert!(
        r["transport"]["position_ms"].as_f64().unwrap().abs() < 500.0,
        "pause stored download time: {r}"
    );

    let _ = release.send(true);
    assert!(
        audio.wait_for("load song-0", Duration::from_secs(3)).await,
        "song-0 did not load: {:?}",
        audio.log.lock().unwrap()
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    let r = s.get("/rooms/local", None).await.1;
    assert_eq!(r["transport"]["playing"], false, "paused song resumed by itself: {r}");
    assert!(
        r["transport"]["position_ms"].as_f64().unwrap().abs() < 500.0,
        "the song resumed partway in after a pause during download: {r}"
    );

    // Pressing play after loading starts from the beginning.
    w.send(json!({"type": "play"})).await;
    let mut r = s.get("/rooms/local", None).await.1;
    for _ in 0..100 {
        r = s.get("/rooms/local", None).await.1;
        if r["transport"]["playing"] == true {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(r["transport"]["playing"], true, "{r}");
    assert!(
        r["transport"]["position_ms"].as_f64().unwrap().abs() < 1000.0,
        "playback resumed partway in: {r}"
    );
    s.stop().await;
}

/// Changing the rate during a download must not freeze the elapsed download time into the
/// starting position.
#[tokio::test]
async fn native_audio_rate_change_during_download_keeps_start_position() {
    let dir = temp();
    let lib = dir.join("library");
    fixtures(&lib);
    let instrumental = std::fs::read(lib.join("song-0/instrumental.flac")).unwrap();
    let (release, eventually) = tokio::sync::watch::channel(false);
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let router = Router::new().route(
        "/{id}/{name}",
        get(move |AxumPath((_id, name)): AxumPath<(String, String)>| {
            let mut wait = eventually.clone();
            let h = h.clone();
            let instrumental = instrumental.clone();
            async move {
                if name == "instrumental.flac" {
                    h.fetch_add(1, SeqCst);
                    let _ = wait.wait_for(|v| *v).await;
                    return (StatusCode::OK, instrumental).into_response();
                }
                (StatusCode::NOT_FOUND, "missing").into_response()
            }
        }),
    );
    let url = serve(router).await;
    let audio = LogAudio::new();
    let s = start(Opts {
        dir: Some(dir),
        native: true,
        audio: Some(audio.clone()),
        patch: json!({"party": {"autoplay": false}}),
        ..Default::default()
    })
    .await;
    let (o, _) = s.owner().await;
    remote_source(&s, &o, url).await;
    std::fs::remove_file(lib.join("song-0/instrumental.flac")).unwrap();

    let mut w = s.ws(json!({"kind": "stage", "token": o})).await;
    w.send(Ws::enqueue("song-0")).await;
    w.room("queued", |r| r["queue"].as_array().is_some_and(|q| q.len() == 1)).await;
    w.send(json!({"type": "play"})).await;
    for _ in 0..200 {
        if hits.load(SeqCst) >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(hits.load(SeqCst) >= 1, "the instrumental download did not start");
    tokio::time::sleep(Duration::from_millis(1500)).await;
    w.send(json!({"type": "set_rate", "rate": 1.5})).await;
    for _ in 0..100 {
        if s.get("/rooms/local", None).await.1["transport"]["rate"] == 1.5 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let r = s.get("/rooms/local", None).await.1;
    assert_eq!(r["transport"]["rate"], 1.5, "{r}");
    assert!(
        r["transport"]["position_ms"].as_f64().unwrap().abs() < 500.0,
        "rate change stored download time: {r}"
    );

    let _ = release.send(true);
    assert!(
        audio.wait_for("load song-0", Duration::from_secs(3)).await,
        "song-0 did not load: {:?}",
        audio.log.lock().unwrap()
    );
    let mut r = s.get("/rooms/local", None).await.1;
    for _ in 0..100 {
        r = s.get("/rooms/local", None).await.1;
        if r["transport"]["playing"] == true {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(r["transport"]["playing"], true, "{r}");
    assert_eq!(r["transport"]["rate"], 1.5, "{r}");
    assert!(
        r["transport"]["position_ms"].as_f64().unwrap().abs() < 1000.0,
        "song started partway in after a rate change during download: {r}"
    );
    s.stop().await;
}

/// Skipping while the current song is still downloading must advance without counting as a sung
/// performance, even after more time than the sung threshold has passed.
#[tokio::test]
async fn native_audio_skip_during_download_does_not_count_as_sung() {
    let dir = temp();
    let lib = dir.join("library");
    fixtures(&lib);
    // Make the first line start immediately so the old running clock passed the sung threshold.
    let chart_path = lib.join("song-0/chart.json");
    let mut chart: Value = serde_json::from_slice(&std::fs::read(&chart_path).unwrap()).unwrap();
    chart["lines"][0]["start_ms"] = json!(0);
    std::fs::write(&chart_path, serde_json::to_vec(&chart).unwrap()).unwrap();

    let instrumental = std::fs::read(lib.join("song-0/instrumental.flac")).unwrap();
    let (release, eventually) = tokio::sync::watch::channel(false);
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let router = Router::new().route(
        "/{id}/{name}",
        get(move |AxumPath((id, name)): AxumPath<(String, String)>| {
            let mut wait = eventually.clone();
            let h = h.clone();
            let instrumental = instrumental.clone();
            async move {
                if id == "song-0" && name == "instrumental.flac" {
                    h.fetch_add(1, SeqCst);
                    let _ = wait.wait_for(|v| *v).await;
                    return (StatusCode::OK, instrumental).into_response();
                }
                (StatusCode::NOT_FOUND, "missing").into_response()
            }
        }),
    );
    let url = serve(router).await;
    let audio = LogAudio::new();
    let s = start(Opts {
        dir: Some(dir),
        native: true,
        audio: Some(audio.clone()),
        patch: json!({"party": {"autoplay": true, "start_countdown_s": 0}}),
        ..Default::default()
    })
    .await;
    let (o, _) = s.owner().await;
    remote_source(&s, &o, url).await;
    std::fs::remove_file(lib.join("song-0/instrumental.flac")).unwrap();

    let mut w = s.ws(json!({"kind": "stage", "token": o})).await;
    w.send(Ws::enqueue("song-0")).await;
    w.room("first current", |r| r["current"]["song"]["id"] == "song-0").await;
    w.send(Ws::enqueue("song-1")).await;
    w.room("second queued", |r| r["queue"].as_array().is_some_and(|q| q.len() == 1)).await;
    w.send(json!({"type": "play"})).await;
    for _ in 0..200 {
        if hits.load(SeqCst) >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(hits.load(SeqCst) >= 1, "the instrumental download did not start");
    // Long enough for the old clock to pass first line + SUNG_MS.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    w.send(json!({"type": "skip"})).await;
    let mut r = s.get("/rooms/local", None).await.1;
    for _ in 0..100 {
        r = s.get("/rooms/local", None).await.1;
        if r["current"]["song"]["id"] == "song-1" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(r["current"]["song"]["id"], "song-1", "skip did not advance during download: {r}");
    assert_eq!(r["phase"], "ready", "{r}");
    assert_eq!(r["history"][0]["item"]["song"]["id"], "song-0", "{r}");
    assert_eq!(r["history"][0]["skipped"], true, "skip during download counted as sung: {r}");
    let saved = s
        .app()
        .db
        .read(|c| {
            Ok(c.query_row("SELECT COUNT(*) FROM performances WHERE song_id='song-0'", [], |r| {
                r.get::<_, i64>(0)
            })?)
        })
        .await
        .unwrap();
    assert_eq!(saved, 0, "a skipped download was saved as a sung performance");
    let _ = release.send(true);
    s.stop().await;
}

/// The optional pitch file must not delay playback when its remote source stalls.
#[tokio::test]
async fn native_audio_load_does_not_wait_for_stalled_optional_pitch() {
    let dir = temp();
    let lib = dir.join("library");
    fixtures(&lib);
    let (release, eventually) = tokio::sync::watch::channel(false);
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let router = Router::new().route(
        "/{id}/{name}",
        get(move |AxumPath((_id, name)): AxumPath<(String, String)>| {
            let mut wait = eventually.clone();
            let h = h.clone();
            async move {
                if name == "f0.json" {
                    h.fetch_add(1, SeqCst);
                    let _ =
                        tokio::time::timeout(Duration::from_secs(30), wait.wait_for(|v| *v)).await;
                    return (StatusCode::NOT_FOUND, "stalled").into_response();
                }
                (StatusCode::NOT_FOUND, "missing").into_response()
            }
        }),
    );
    let url = serve(router).await;
    let audio = LogAudio::new();
    let s = start(Opts {
        dir: Some(dir),
        native: true,
        audio: Some(audio.clone()),
        patch: json!({"party": {"autoplay": false}}),
        ..Default::default()
    })
    .await;
    let (o, _) = s.owner().await;
    remote_source(&s, &o, url).await;
    std::fs::remove_file(lib.join("song-0/f0.json")).unwrap();

    let mut w = s.ws(json!({"kind": "stage", "token": o})).await;
    w.send(Ws::enqueue("song-0")).await;
    w.room("queued", |r| r["queue"].as_array().is_some_and(|q| q.len() == 1)).await;
    let started = Instant::now();
    w.send(json!({"type": "play"})).await;
    assert!(
        audio.wait_for("load song-0", Duration::from_secs(4)).await,
        "playback waited for the stalled pitch file: {:?}",
        audio.log.lock().unwrap()
    );
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "playback waited for the stalled pitch file: {:?}",
        started.elapsed()
    );
    assert!(hits.load(SeqCst) >= 1, "the optional pitch was not requested");
    let _ = release.send(true);
    s.stop().await;
}

/// A cover is fetched on demand by the image route and by export, but is never indexed for
/// eviction, so removing other media cannot lose it.
#[tokio::test]
async fn covers_are_fetched_on_request_and_export_without_being_cached() {
    let dir = temp();
    let lib = dir.join("library");
    fixtures(&lib);
    let cover = b"\xff\xd8\xffremote-cover".to_vec();
    let song_path = lib.join("song-0/song.json");
    let mut song: Value = serde_json::from_slice(&std::fs::read(&song_path).unwrap()).unwrap();
    song["cover"] = json!({
        "path": "cover.jpg",
        "mime": "image/jpeg",
        "bytes": cover.len() as f64,
        "gain_db": 0.0
    });
    std::fs::write(&song_path, serde_json::to_vec(&song).unwrap()).unwrap();

    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let cov = cover.clone();
    let router = Router::new().route(
        "/{id}/{name}",
        get(move |AxumPath((_id, name)): AxumPath<(String, String)>| {
            let h = h.clone();
            let cov = cov.clone();
            async move {
                if name == "cover.jpg" {
                    h.fetch_add(1, SeqCst);
                    return (StatusCode::OK, cov).into_response();
                }
                (StatusCode::NOT_FOUND, "missing").into_response()
            }
        }),
    );
    let url = serve(router).await;
    let s = start(Opts { dir: Some(dir), ..Default::default() }).await;
    let (o, _) = s.owner().await;
    remote_source(&s, &o, url).await;

    let indexed_cover = || {
        std::fs::read(lib.join(".media-cache.json"))
            .ok()
            .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
            .is_some_and(|v| v["files"].get("song-0").and_then(|f| f.get("cover.jpg")).is_some())
    };

    // The image route fetches a missing cover instead of returning 404.
    let r =
        s.req(Method::GET, "/songs/song-0/files/cover.jpg").bearer_auth(&o).send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.bytes().await.unwrap().as_ref(), cover.as_slice());
    assert_eq!(hits.load(SeqCst), 1);
    assert_eq!(std::fs::read(lib.join("song-0/cover.jpg")).unwrap(), cover);
    assert!(!indexed_cover());

    // Export fetches a missing cover too, and includes it in the archive.
    std::fs::remove_file(lib.join("song-0/cover.jpg")).unwrap();
    let (st, e) = s
        .post(
            "/songs/export",
            Some(&o),
            json!({"song_ids": ["song-0"], "playlist_id": null, "video": false, "original": true}),
        )
        .await;
    assert_eq!(st, 201, "{e}");
    let u = e["download_url"].as_str().unwrap().strip_prefix("/api/v1").unwrap();
    let bytes = s.req(Method::GET, u).bearer_auth(&o).send().await.unwrap().bytes().await.unwrap();
    assert!(
        bytes.windows(cover.len()).any(|w| w == cover.as_slice()),
        "the fetched cover is in the archive"
    );
    assert_eq!(hits.load(SeqCst), 2);
    assert!(!indexed_cover());

    // Once local, the cover is served without another remote request.
    let r =
        s.req(Method::GET, "/songs/song-0/files/cover.jpg").bearer_auth(&o).send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.bytes().await.unwrap().as_ref(), cover.as_slice());
    assert_eq!(hits.load(SeqCst), 2);
    s.stop().await;
}

/// A chart the remote store does not have (404) counts as a failure, so the next room action does
/// not immediately ask for it again.
#[tokio::test]
async fn room_outlines_remember_missing_chart_as_failure() {
    let s =
        start(Opts { patch: json!({"party": {"autoplay": false}}), ..Default::default() }).await;
    let (o, _) = s.owner().await;
    let lib = s.dir.join("library");
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let router = Router::new().route(
        "/{id}/{name}",
        get(move |AxumPath((_id, name)): AxumPath<(String, String)>| {
            let h = h.clone();
            async move {
                if name == "chart.json" {
                    h.fetch_add(1, SeqCst);
                    return (StatusCode::NOT_FOUND, "missing").into_response();
                }
                (StatusCode::NOT_FOUND, "missing").into_response()
            }
        }),
    );
    let url = serve(router).await;
    remote_source(&s, &o, url).await;
    std::fs::remove_file(lib.join("song-0/chart.json")).unwrap();

    let (a, _) = s.account("A", Role::Member).await;
    let (b, _) = s.account("B", Role::Member).await;
    let pa = s.get("/me", Some(&a)).await.1["profile"].clone();
    let pb = s.get("/me", Some(&b)).await.1["profile"].clone();
    let singers = json!([
        {"part": "a", "profile": pa},
        {"part": "b", "profile": pb}
    ]);
    let mut w = s.ws(json!({"kind": "stage"})).await;
    w.send(json!({
        "type": "enqueue",
        "song_id": "song-0",
        "key": null,
        "next": false,
        "singers": singers.clone()
    }))
    .await;
    let r =
        w.room("two singers queued", |r| r["queue"].as_array().is_some_and(|q| q.len() == 1)).await;
    assert_eq!(hits.load(SeqCst), 1);
    let item = r["queue"][0]["id"].clone();

    let started = Instant::now();
    w.send(json!({
        "type": "update_item",
        "item_id": item,
        "rate": 1.1,
        "singers": singers,
        "key": null,
        "scoring": null,
        "reactions": null,
        "keep": null
    }))
    .await;
    w.room("updated", |r| r["queue"][0]["rate"] == 1.1).await;
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "the missing chart was requested again: {:?}",
        started.elapsed()
    );
    assert_eq!(hits.load(SeqCst), 1, "a 404 was remembered as a failure");
    s.stop().await;
}

/// Many uncached duet songs share one deadline, so one room action does not wait for each song in
/// turn, and only the charts that were actually requested are remembered as failed.
#[tokio::test]
async fn room_outlines_many_stalled_songs_share_one_deadline() {
    let s =
        start(Opts { patch: json!({"party": {"autoplay": false}}), ..Default::default() }).await;
    let (o, _) = s.owner().await;
    let lib = s.dir.join("library");
    let chart0 = std::fs::read(lib.join("song-0/chart.json")).unwrap();
    let base: Value =
        serde_json::from_slice(&std::fs::read(lib.join("song-0/song.json")).unwrap()).unwrap();
    let mut songs = Vec::new();
    for i in 0..40 {
        let id = format!("stress-{i:02}");
        let dir = lib.join(&id);
        std::fs::create_dir_all(&dir).unwrap();
        let mut song = base.clone();
        song["id"] = json!(id);
        let bytes = serde_json::to_vec(&song).unwrap();
        std::fs::write(dir.join("song.json"), &bytes).unwrap();
        songs.push(serde_json::from_slice::<Song>(&bytes).unwrap());
    }

    let (release, eventually) = tokio::sync::watch::channel(false);
    let hits = Arc::new(AtomicUsize::new(0));
    let h = hits.clone();
    let asked = Arc::new(Mutex::new(std::collections::HashMap::<String, usize>::new()));
    let a = asked.clone();
    let c0 = chart0.clone();
    let router = Router::new().route(
        "/{id}/{name}",
        get(move |AxumPath((id, name)): AxumPath<(String, String)>| {
            let mut wait = eventually.clone();
            let (h, a, c0) = (h.clone(), a.clone(), c0.clone());
            async move {
                if name == "chart.json" {
                    h.fetch_add(1, SeqCst);
                    *a.lock().unwrap().entry(id).or_default() += 1;
                    if tokio::time::timeout(Duration::from_secs(4), wait.wait_for(|v| *v))
                        .await
                        .is_err()
                    {
                        return (StatusCode::NOT_FOUND, "timeout").into_response();
                    }
                    return (StatusCode::OK, c0).into_response();
                }
                (StatusCode::NOT_FOUND, "missing").into_response()
            }
        }),
    );
    let url = serve(router).await;
    remote_source(&s, &o, url).await;

    let started = Instant::now();
    let outlines = s.app().outlines(songs.clone()).await;
    let elapsed = started.elapsed();
    assert!(outlines.is_empty());
    assert!(
        elapsed < Duration::from_secs(3),
        "one action waited for every song in turn: {elapsed:?}"
    );
    let first = asked.lock().unwrap().clone();
    assert!(!first.is_empty());
    assert!(first.len() <= 4, "more charts were requested than there are slots: {first:?}");
    let before = hits.load(SeqCst);
    let started = Instant::now();
    let outlines = s.app().outlines(songs).await;
    assert!(outlines.is_empty());
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "failed charts were waited on one by one: {:?}",
        started.elapsed()
    );
    let after = asked.lock().unwrap().clone();
    for (id, n) in &first {
        assert_eq!(
            after.get(id).copied().unwrap_or(0),
            *n,
            "a failed chart was requested again: {id}"
        );
    }
    assert!(
        hits.load(SeqCst) > before,
        "songs that never got a slot were not tried in the next round"
    );
    let _ = release.send(true);
    tokio::time::sleep(Duration::from_millis(200)).await;
    s.stop().await;
}
