//! HTTP, WebSocket, rooms and accounts. Can run on its own, or be embedded in the desktop app with
//! [`run`].
pub mod adapters;
pub mod api;
pub mod assets;
pub mod backup;
pub mod badges;
pub mod compute;
pub mod config;
pub mod containers;
pub mod cookies;
pub mod db;
pub mod demo;
pub mod error;
pub mod events;
pub mod files;
pub mod images;
pub mod library;
pub mod media_cache;
pub mod model_folder;
pub mod music_servers;
pub mod net;
pub mod performances;
pub mod phone_mics;
pub mod playlists;
pub mod profiles;
pub mod recording;
pub mod remote_storage;
pub mod rooms;
pub mod search;
pub mod security;
pub mod services;
pub mod settings;
pub mod skins;
pub mod state;
pub mod storage_sync;
pub mod tls;
pub mod tunnel;
pub mod util;
pub mod ws;

use anyhow::Context;
use axum::{
    Router,
    http::{HeaderName, HeaderValue, Method, header},
    middleware,
    response::IntoResponse,
};
pub use config::{DemoOptions, Range, ServerConfig};
use state::{App, AppState};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tower_http::{
    compression::{
        CompressionLayer,
        predicate::{NotForContentType, Predicate, SizeAbove},
    },
    cors::{AllowOrigin, CorsLayer},
};

/// A running server.
pub struct ServerHandle {
    app: AppState,
}
impl ServerHandle {
    pub fn addr(&self) -> Option<SocketAddr> {
        self.app.net.address(false)
    }
    pub fn https_addr(&self) -> Option<SocketAddr> {
        self.app.net.address(true)
    }
    /// The URL for opening the interface on this computer.
    pub fn local_url(&self) -> String {
        self.app.net.local_url().unwrap_or_default()
    }
    pub fn info(&self) -> kara_core::ServerInfo {
        api::system::server_info(&self.app)
    }
    /// The one-time setup code while not yet set up; the host screen can show it for a remote
    /// device to enter.
    pub fn setup_code(&self) -> Option<String> {
        self.app.setup_code()
    }
    pub fn state(&self) -> &AppState {
        &self.app
    }
    /// Stop accepting connections, tell WebSockets to close, save, then return.
    pub async fn shutdown(self) {
        self.app.shutdown.cancel();
        net::stop(&self.app);
        self.app.tasks.close();
        if tokio::time::timeout(Duration::from_secs(8), self.app.tasks.wait()).await.is_err() {
            tracing::warn!("some connections did not close in time");
        }
        self.app.save_rooms().await;
        self.app.services.imports.shutdown().await;
        // The router holds the app. Unless it is released, the database stays open and the same
        // process cannot restart cleanly.
        self.app.net.set_router(None);
    }
}

pub fn router(app: &AppState) -> Router {
    let compress = CompressionLayer::new().compress_when(
        SizeAbove::new(1024)
            .and(NotForContentType::const_new("audio/"))
            .and(NotForContentType::const_new("video/"))
            .and(NotForContentType::const_new("image/"))
            .and(NotForContentType::const_new("font/"))
            .and(NotForContentType::const_new("application/octet-stream"))
            .and(NotForContentType::const_new("text/event-stream")),
    );
    let mut r = Router::new()
        .nest("/api/v1", api::router())
        .route(
            "/api/{*rest}",
            axum::routing::any(|| async { error::AppError::not_found("route").into_response() }),
        )
        .fallback(assets::serve)
        .with_state(app.clone())
        .layer(compress);
    // Cross-origin access is fully closed by default; only explicitly listed origins are
    // exceptions.
    let origins: Vec<HeaderValue> =
        app.cfg.allow_origins.iter().filter_map(|o| o.parse().ok()).collect();
    if !origins.is_empty() {
        r = r.layer(
            CorsLayer::new()
                .allow_origin(AllowOrigin::list(origins))
                .allow_credentials(true)
                .allow_methods([
                    Method::GET,
                    Method::POST,
                    Method::PUT,
                    Method::PATCH,
                    Method::DELETE,
                ])
                .allow_headers([
                    header::AUTHORIZATION,
                    header::CONTENT_TYPE,
                    header::RANGE,
                    header::IF_MATCH,
                    HeaderName::from_static("x-setup-code"),
                ])
                .expose_headers([header::CONTENT_RANGE, header::ETAG, header::ACCEPT_RANGES]),
        );
    }
    r.layer(middleware::from_fn_with_state(app.clone(), security::guard))
}

pub async fn run(mut cfg: ServerConfig) -> anyhow::Result<ServerHandle> {
    // Switching to aws-lc requires NASM and CMake, which would make installing from source harder
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    if cfg.demo.is_some() {
        cfg.data_dir = cfg.data_dir.join("demo");
        cfg.mdns = false;
    }
    std::fs::create_dir_all(&cfg.data_dir)
        .with_context(|| format!("cannot create the folder {}", cfg.data_dir.display()))?;
    cfg.data_dir = std::path::absolute(&cfg.data_dir)?;
    let mut settings = match &cfg.demo {
        Some(d) if !settings::file(&cfg).exists() || d.setup => {
            demo::settings(settings::default_library(&cfg), d.setup)
        }
        _ => settings::load(&cfg)?,
    };
    settings::repair(&cfg, &mut settings)?;
    let db_file = cfg.data_dir.join(if cfg.demo.as_ref().is_some_and(|d| d.setup) {
        "setup.db"
    } else {
        "karaoke.db"
    });
    if cfg.demo.as_ref().is_some_and(|d| d.setup) {
        for x in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{x}", db_file.display()));
        }
    }
    let db = db::Db::open(&db_file)?;
    db.write_sync(profiles::purge)?;
    let library = std::path::PathBuf::from(&settings.library_path);
    if let Err(e) = std::fs::create_dir_all(&library) {
        tracing::error!("cannot use the library folder {}: {e}", library.display());
    }
    if let Some(d) = &cfg.demo {
        demo::seed(&db, &library, d.setup)?;
        demo::seed_server(&cfg.data_dir)?;
    }
    let mut services = match (cfg.services.clone(), &cfg.demo) {
        (Some(s), _) => s,
        (None, Some(d)) => services::Services {
            link: Arc::new(adapters::Cloudflared::new(
                &cfg.data_dir,
                Arc::new(services::Unavailable::default()),
            )),
            imports: demo::fakes::DemoImports::new(library, Duration::from_millis(350)),
            search: Arc::new(demo::fakes::DemoSearch),
            models: Arc::new(demo::fakes::DemoModels::default()),
            audio: Arc::new(demo::audio::DemoAudio::new(d.native_audio)),
            archives: adapters::LazyArchives::new(cfg.clone(), settings.clone()),
            takes: adapters::takes(&cfg, &settings),
            lyrics: Arc::new(services::BasicLyrics),
        },
        (None, None) => adapters::connect(&cfg, &settings).await,
    };
    let media_cache = crate::media_cache::MediaCache::new(crate::config::media_cache_config(
        &settings.remote_storage,
        cfg.media_cache.clone(),
    ));
    let remote = compute::remote::Remote::new(
        &services,
        db.clone(),
        &cfg.data_dir,
        &settings,
        media_cache.clone(),
    );
    services.imports = remote.clone();
    remote.start().await;
    let rooms = rooms::Rooms::restore(&db, &settings)?;
    let voices = rooms::Voices::default();
    for (id, fx) in db.write_sync(profiles::all_fx)? {
        voices.set(&id, Some(fx));
    }
    voices.set_limits(db.write_sync(profiles::queue_limits)?);
    let app: AppState =
        Arc::new(App::new(cfg, db, settings, rooms, voices, services, remote, media_cache));
    // Clean leftover partial downloads before resumed jobs (which may download metadata) start.
    app.media_cache.cleanup_parts(&app.library()).await;
    let a = Arc::downgrade(&app);
    app.services.imports.before_work(Arc::new(move |id, stages| {
        let a = a.clone();
        Box::pin(async move {
            let Some(a) = a.upgrade() else {
                return Ok(Box::new(()) as Box<dyn std::any::Any + Send>);
            };
            // Drafts (new lyrics being prepared) use the recordings of their song.
            let song_id = id.strip_suffix("~fix").unwrap_or(&id).to_string();
            let lib = a.library();
            let holds = ensure_work_media(&a.media_cache, &lib, &song_id, &stages)
                .await
                .map_err(|e| e.0)?;
            Ok(Box::new(holds) as Box<dyn std::any::Any + Send>)
        })
    }));
    let a = Arc::downgrade(&app);
    app.services.imports.watch_songs(Arc::new(move |s| {
        a.upgrade().is_some_and(|a| a.rooms.all().iter().any(|r| r.lock().sings(s)))
    }));
    let a = Arc::downgrade(&app);
    app.remote.watch_rooms(Arc::new(move |s| {
        a.upgrade().is_none_or(|a| {
            let now = util::now_ms();
            a.rooms
                .all()
                .iter()
                .any(|r| r.lock().last_seen(s, now).is_some_and(|t| now - t < 3_600_000.0))
        })
    }));
    app.sync_rooms();
    app.net.set_router(Some(router(&app)));
    if !net::apply(&app).await {
        anyhow::bail!(
            "cannot open the port, another server may be running; choose another one with --port"
        );
    }

    app.spawn(app.clone().run_room_clock());
    app.spawn(events::imports(app.clone()));
    app.spawn(events::info(app.clone()));
    app.spawn(events::native_audio(app.clone()));
    app.spawn(net::watch(app.clone()));
    app.spawn(maintenance(app.clone()));
    if app.cfg.demo.is_some() {
        app.spawn(demo::render_media(app.clone()));
    }
    app.rooms.local().poke.notify_one();
    if app.cfg.headless
        && let Some(c) = app.setup_code()
    {
        state::print_setup_code(&c);
    }
    Ok(ServerHandle { app })
}

/// Fetches the metadata and media files needed by `stages` for an existing song, and keeps the
/// song held until the returned guards are dropped.
async fn ensure_work_media(
    cache: &crate::media_cache::MediaCache,
    lib: &std::path::Path,
    song_id: &str,
    stages: &[kara_core::Stage],
) -> crate::error::ApiResult<Vec<crate::media_cache::MediaCacheHold>> {
    let holds = vec![cache.hold(song_id)];
    for f in ["chart.json", "f0.json"] {
        cache.ensure_optional(lib, song_id, f).await?;
    }
    let dir = library::dir(lib, song_id)?;
    let read_dir = dir.clone();
    let song = tokio::task::spawn_blocking(move || {
        library::read_json::<kara_core::Song>(&read_dir.join("song.json"))
    })
    .await
    .map_err(crate::error::AppError::internal)??;
    if let Some(song) = song {
        let (required, optional) = work_assets(&song, stages);
        // Stems that the pending stages will regenerate are not fetched at all. Fetching an old
        // copy would only waste bandwidth and could fail the job before the new separation runs.
        for name in optional {
            cache.ensure_optional(lib, song_id, &name).await?;
        }
        for name in required {
            cache.ensure(lib, song_id, &name).await.map_err(|e| {
                let mut err = e.0;
                err.message = format!("cannot load {name} needed by this job: {}", err.message);
                crate::error::AppError(err)
            })?;
        }
    }
    Ok(holds)
}

/// Media files that the given stages need from a song package: the ones that must be local, and
/// the ones that may be fetched when present but are not required.
fn work_assets(song: &kara_core::Song, stages: &[kara_core::Stage]) -> (Vec<String>, Vec<String>) {
    let (required, optional) = work_asset_requirements(stages);
    let names = |kinds: &[kara_core::StemKind]| {
        let mut names: Vec<String> = vec![];
        for k in kinds {
            if let Some(a) = song.stems.get(k.key())
                && !names.contains(&a.path)
            {
                names.push(a.path.clone());
            }
        }
        names
    };
    let required = names(&required);
    let optional: Vec<String> =
        names(&optional).into_iter().filter(|n| !required.contains(n)).collect();
    (required, optional)
}

/// Stem kinds that must be local for the pending `stages`, and those that may be absent without
/// failing the job. A stage with optional inputs can list them here; when `Separate` runs again,
/// every stem it produces will be made from the original, so none of them are fetched at all.
fn work_asset_requirements(
    stages: &[kara_core::Stage],
) -> (Vec<kara_core::StemKind>, Vec<kara_core::StemKind>) {
    let all = work_asset_kinds(stages);
    if stages.contains(&kara_core::Stage::Separate) {
        (vec![kara_core::StemKind::Original], vec![])
    } else {
        (all, vec![])
    }
}

fn work_asset_kinds(stages: &[kara_core::Stage]) -> Vec<kara_core::StemKind> {
    use kara_core::{Stage, StemKind};
    let mut kinds: Vec<StemKind> = vec![];
    let mut add = |k: StemKind| {
        if !kinds.contains(&k) {
            kinds.push(k);
        }
    };
    for stage in stages {
        match stage {
            Stage::Fetch | Stage::Lyrics => {}
            Stage::Separate => add(StemKind::Original),
            Stage::Transcribe | Stage::Verify => {
                add(StemKind::Lead);
                add(StemKind::Vocals);
            }
            Stage::Align | Stage::Melody => {
                for k in [
                    StemKind::Lead,
                    StemKind::Vocals,
                    StemKind::Backing,
                    StemKind::Male,
                    StemKind::Female,
                    StemKind::Original,
                ] {
                    add(k);
                }
            }
            Stage::Package => {
                add(StemKind::Original);
                add(StemKind::Instrumental);
            }
        }
    }
    kinds
}

/// Rebuild the index at startup, then clear expired sign-ins and uploaded files every hour.
async fn maintenance(app: AppState) {
    let _ = tokio::task::spawn_blocking(search::warm_up).await;
    events::prune_waiting(&app, util::now_ms()).await;
    match app.scan_library(false).await {
        Ok(n) => tracing::info!("the library has {n} songs"),
        Err(e) => tracing::error!("cannot scan the library: {e}"),
    }
    match library::complete_songs(&app).await {
        Ok(0) => {}
        Ok(n) => tracing::info!("added the melody outline of {n} songs"),
        Err(e) => tracing::error!("cannot add melody outlines: {e}"),
    }
    let mut every = tokio::time::interval(Duration::from_secs(3600));
    loop {
        tokio::select! { _ = app.shutdown.cancelled() => return, _ = every.tick() => {} }
        app.media_cache.enforce_limit(&app.library()).await;
        app.share.prune();
        if let Err(e) = app.db.write(profiles::purge).await {
            tracing::warn!("purge: {e}");
        }
        app.services.imports.housekeeping().await;
        events::prune_waiting(&app, util::now_ms()).await;
        if let Err(e) = library::remove_expired(&app, util::now_ms()).await {
            tracing::warn!("temporary songs: {e}");
        }
        match app.db.write(|c| compute::share::purge(c, util::now_ms())).await {
            Ok(v) => {
                for id in v {
                    if let Ok(d) = api::uploads::dir(&app, &id) {
                        let _ = tokio::fs::remove_dir_all(d).await;
                    }
                }
            }
            Err(e) => tracing::warn!("compute jobs: {e}"),
        }
        let a = app.clone();
        if let Ok(Err(e)) =
            tokio::task::spawn_blocking(move || backup::daily(&a, util::now_ms())).await
        {
            tracing::warn!("daily backup: {e}");
        }
        let (a, lib) = (app.clone(), app.library());
        // Do not delete recordings when the list cannot be read.
        // Once a guest leaves, their scores are no longer credited to them and nobody can delete
        // their recordings, so those are cleared too.
        if let Err(e) = app.db.write(|c| Ok(c.execute("UPDATE performances SET recording=NULL,voice=NULL WHERE recording IS NOT NULL AND profile_id IS NULL", [])?)).await { tracing::warn!("recordings of guests: {e}"); }
        let kept = app
            .db
            .read(|c| {
                Ok(c.prepare("SELECT recording FROM performances WHERE recording IS NOT NULL")?
                    .query_map([], |r| r.get::<_, String>(0))?
                    .collect::<Result<std::collections::HashSet<_>, _>>()?)
            })
            .await
            .ok();
        // The order cannot be reversed: restoring writes the backup first and only then removes the
        // scores from the database.
        let kept = kept.and_then(|mut k| {
            backup::recordings(&app.cfg.data_dir).ok().map(|r| {
                k.extend(r);
                k
            })
        });
        let _ = tokio::task::spawn_blocking(move || {
            api::uploads::clean(&a, kept);
            api::takes::prune(&a);
            for e in std::fs::read_dir(lib)
                .into_iter()
                .flatten()
                .flatten()
                .filter(|e| e.file_name().to_string_lossy().starts_with(".trash-"))
            {
                let _ = std::fs::remove_dir_all(e.path());
            }
        })
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kara_core::{Stage, StemKind};

    #[test]
    fn reprocessing_fetches_the_inputs_of_the_requested_stages() {
        assert_eq!(work_asset_kinds(&[Stage::Separate]), [StemKind::Original]);
        assert_eq!(work_asset_kinds(&[Stage::Transcribe]), [StemKind::Lead, StemKind::Vocals]);
        assert_eq!(
            work_asset_kinds(&[Stage::Package]),
            [StemKind::Original, StemKind::Instrumental]
        );
        assert_eq!(
            work_asset_kinds(&[Stage::Align]),
            [
                StemKind::Lead,
                StemKind::Vocals,
                StemKind::Backing,
                StemKind::Male,
                StemKind::Female,
                StemKind::Original
            ]
        );
        // With dependents, the inputs of every requested stage are fetched once.
        assert_eq!(
            work_asset_kinds(&[Stage::Lyrics, Stage::Verify, Stage::Align, Stage::Package]),
            [
                StemKind::Lead,
                StemKind::Vocals,
                StemKind::Backing,
                StemKind::Male,
                StemKind::Female,
                StemKind::Original,
                StemKind::Instrumental
            ]
        );
        assert!(work_asset_kinds(&[Stage::Fetch, Stage::Lyrics]).is_empty());
    }

    #[test]
    fn reprocessing_with_separation_requires_only_the_original() {
        let (required, optional) = work_asset_requirements(&[Stage::Separate, Stage::Align]);
        assert_eq!(required, [StemKind::Original]);
        assert!(optional.is_empty(), "stems regenerated by Separate are not fetched: {optional:?}");
        // Without a new separation every input stays required, as before.
        let (required, optional) = work_asset_requirements(&[Stage::Align]);
        assert!(optional.is_empty());
        assert!(required.contains(&StemKind::Lead) && required.contains(&StemKind::Original));
    }

    #[tokio::test]
    async fn reprocessing_fetches_the_media_of_its_stages() {
        use axum::{
            Router, extract::Path as AxumPath, http::StatusCode, response::IntoResponse,
            routing::get,
        };
        let dir = std::env::temp_dir().join(format!("kara-work-{}", crate::util::new_id()));
        let song_dir = dir.join("song-0");
        std::fs::create_dir_all(&song_dir).unwrap();
        let song = serde_json::json!({
            "id": "song-0", "title": "T", "title_reading": null, "artist": "A", "artist_reading": null,
            "album": null, "year": null, "lang": "ja", "duration_ms": 1000, "bpm": 90.0,
            "musical_key": null, "tags": [],
            "source": {"platform": "youtube", "url": null, "external_id": "song-0", "uploader": null},
            "stems": {
                "original": {"path": "original.flac", "mime": "audio/flac", "bytes": 0.0, "gain_db": 0.0},
                "instrumental": {"path": "instrumental.flac", "mime": "audio/flac", "bytes": 0.0, "gain_db": 0.0},
                "lead": {"path": "vocals.flac", "mime": "audio/flac", "bytes": 0.0, "gain_db": 0.0}
            },
            "video": null, "cover": null, "color": null, "preview_ms": 0, "sections": [],
            "range": {"low": 55.0, "high": 74.0, "p10": 58.0, "p90": 70.0}, "difficulty": 3.0, "parts": 1,
            "readiness": {"playable": true, "stems": true, "lyrics": true, "timing": true, "melody": true, "video": false},
            "quality": {"lyrics": 1.0, "timing": 1.0, "melody": 1.0, "origin": "user", "needs_review": false, "conflicts": 0},
            "added_at": 1000.0, "added_by": null, "play_count": 0, "last_played_at": null
        });
        std::fs::write(song_dir.join("song.json"), serde_json::to_vec(&song).unwrap()).unwrap();
        let requested = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let names = requested.clone();
        let router = Router::new().route(
            "/{id}/{name}",
            get(move |AxumPath((_id, name)): AxumPath<(String, String)>| {
                let names = names.clone();
                async move {
                    names.lock().unwrap().push(name.clone());
                    if name == "original.flac" {
                        (StatusCode::OK, b"remote-original".to_vec()).into_response()
                    } else {
                        (StatusCode::NOT_FOUND, "missing").into_response()
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        let cfg = crate::config::MediaCacheConfig {
            sources: std::collections::HashMap::from([(
                "default".to_owned(),
                crate::config::MediaSourceConfig::http(format!("http://{addr}"), None),
            )]),
            default_source: Some("default".to_owned()),
            songs: Default::default(),
            cache_songs: 4,
        };
        let cache = crate::media_cache::MediaCache::new(Some(cfg));
        let holds = ensure_work_media(&cache, &dir, "song-0", &[Stage::Separate]).await.unwrap();
        assert_eq!(holds.len(), 1);
        assert_eq!(std::fs::read(song_dir.join("original.flac")).unwrap(), b"remote-original");
        // When separation runs, the other stems are outputs: they must not be fetched at all, and
        // their absence from remote storage must not fail a job that needs only the original.
        let first = requested.lock().unwrap().clone();
        assert!(first.iter().any(|n| n == "original.flac"), "{first:?}");
        assert!(!first.iter().any(|n| n == "vocals.flac" || n == "instrumental.flac"), "{first:?}");
        std::fs::remove_file(song_dir.join("original.flac")).unwrap();
        requested.lock().unwrap().clear();
        let holds = ensure_work_media(&cache, &dir, "song-0", &[Stage::Separate, Stage::Align])
            .await
            .unwrap();
        assert_eq!(holds.len(), 1);
        assert_eq!(std::fs::read(song_dir.join("original.flac")).unwrap(), b"remote-original");
        let second = requested.lock().unwrap().clone();
        assert!(second.iter().any(|n| n == "original.flac"), "{second:?}");
        assert!(
            !second.iter().any(|n| n == "vocals.flac" || n == "instrumental.flac"),
            "{second:?}"
        );
        let _ = std::fs::remove_dir_all(dir);
    }
}
