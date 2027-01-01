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
        atomic::{AtomicUsize, Ordering::SeqCst},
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

/// An audio engine that records calls and can be checked while a load is pending.
struct LogAudio {
    log: Mutex<Vec<String>>,
    tx: tokio::sync::broadcast::Sender<AudioEvent>,
}
impl LogAudio {
    fn new() -> Arc<Self> {
        Arc::new(Self { log: Default::default(), tx: tokio::sync::broadcast::channel(8).0 })
    }
    fn add(&self, s: String) {
        self.log.lock().unwrap().push(s);
    }
    fn has(&self, s: &str) -> bool {
        self.log.lock().unwrap().iter().any(|x| x == s)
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
    fn set_transport(&self, _: &Transport) {}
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
