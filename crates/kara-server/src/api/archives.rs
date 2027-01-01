//! `.kara` song files: export downloads and imports.
use super::{Body, imports::can_keep, uploads};
use crate::{
    error::{ApiResult, AppError},
    files::{self, Content},
    library, playlists,
    security::Auth,
    services::Download,
    state::AppState,
    util::{hex, now_ms, random_bytes},
};
use axum::{
    Json,
    body::Body as Raw,
    extract::{Path, State},
    http::{HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
};
use kara_core::*;
use std::{
    collections::HashSet,
    time::{Duration, Instant},
};

/// How long a prepared download is kept without use before being discarded. It only takes memory;
/// the content is read directly from the library.
const KEEP: Duration = Duration::from_secs(24 * 3600);
const MAX_READY: usize = 50;
pub struct Ready {
    file: Download,
    used: Instant,
    /// Keep the exported songs' downloaded media from being evicted while the archive is ready.
    _holds: Vec<crate::media_cache::MediaCacheHold>,
}

#[derive(serde::Serialize)]
pub struct Exported {
    download_url: String,
    name: String,
    bytes: f64,
    skipped: Vec<Skipped>,
    expires_at: f64,
}
#[derive(serde::Serialize)]
pub struct Skipped {
    song_id: Id,
    error: ApiError,
}
/// Fetches and holds every file the archive of `o` will contain, then prepares the archive.
///
/// `collect()` in the pipeline leaves out any file it cannot find on disk, so exporting a song whose
/// media has been evicted would silently produce an incomplete `.kara`. Every caller that builds an
/// archive goes through here: each selected file is fetched (or that song is reported in
/// `skipped`), and the songs stay held until the returned guards are dropped so eviction cannot
/// remove a file while the archive is still being streamed. A cover and a missing `f0.json` are
/// optional and do not block an export; a chart that the song claims to have does.
pub(crate) async fn export_held(
    db: &crate::db::Db,
    cache: &crate::media_cache::MediaCache,
    lib: &std::path::Path,
    archives: &dyn crate::services::Archives,
    mut o: ExportOptions,
    name: Option<String>,
) -> ApiResult<(Download, Vec<crate::media_cache::MediaCacheHold>)> {
    let ids = o.song_ids.clone();
    let songs: Vec<Song> = db
        .read(move |c| ids.iter().map(|i| library::need(c, i)).collect::<ApiResult<Vec<_>>>())
        .await?;
    let mut holds = Vec::with_capacity(songs.len());
    let mut good = Vec::with_capacity(songs.len());
    let mut skipped: Vec<(Id, ApiError)> = Vec::new();
    for song in &songs {
        match prepare_song(cache, lib, song, &o).await {
            Ok(mut song_holds) => {
                holds.append(&mut song_holds);
                good.push(song.id.clone());
            }
            Err(e) => skipped.push((song.id.clone(), e.0)),
        }
    }
    if good.is_empty() {
        let (id, mut err) = skipped
            .into_iter()
            .next()
            .expect("an empty export option list is already rejected by the callers");
        err.message = format!("song {id}: {}", err.message);
        return Err(AppError(err));
    }
    o.song_ids = good;
    let mut d = archives.export(o, name).await?;
    d.skipped.extend(skipped);
    Ok((d, holds))
}

/// Prepares one song for an archive: fetches its metadata and selected media, and keeps it held
/// until the returned guards are dropped.
async fn prepare_song(
    cache: &crate::media_cache::MediaCache,
    lib: &std::path::Path,
    song: &Song,
    o: &ExportOptions,
) -> ApiResult<Vec<crate::media_cache::MediaCacheHold>> {
    let id = &song.id;
    let holds = vec![cache.hold(id)];
    let needed = [
        ("chart.json", song.readiness.lyrics || song.readiness.timing || song.readiness.melody),
        ("f0.json", false),
    ];
    for (name, required) in needed {
        match cache.ensure(lib, id, name).await {
            Ok(path) => {
                if required && !path.is_file() {
                    return Err(AppError::new(
                        ErrorCode::NotFound,
                        format!("cannot export: {name} is missing and cannot be fetched"),
                    ));
                }
            }
            Err(e) if !required && e.0.code == ErrorCode::NotFound => {}
            Err(e) if required && e.0.code == ErrorCode::NotFound => {
                return Err(AppError::new(
                    ErrorCode::NotFound,
                    format!("cannot export: {name} is missing and cannot be fetched"),
                ));
            }
            Err(e) => return Err(e),
        }
    }
    let cover = song.cover.as_ref().map(|c| c.path.as_str());
    for asset in kara_pipeline::archive::export_asset_names(song, o) {
        let optional = cover == Some(asset.as_str());
        match cache.ensure(lib, id, &asset).await {
            Ok(path) => {
                if !path.is_file() && !optional {
                    return Err(AppError::new(
                        ErrorCode::NotFound,
                        format!("cannot export: {asset} is missing and cannot be fetched"),
                    ));
                }
            }
            Err(e) if optional && e.0.code == ErrorCode::NotFound => {}
            Err(e) => {
                let mut err = e.0;
                err.message = format!("cannot load {asset} for the archive: {}", err.message);
                return Err(AppError(err));
            }
        }
    }
    Ok(holds)
}

pub async fn export(
    State(app): State<AppState>,
    auth: Auth,
    Body(mut o): Body<ExportOptions>,
) -> ApiResult<(StatusCode, Json<Exported>)> {
    let me = auth.member()?.clone();
    app.limiter.check(&format!("export:{}", me.id), 30, 600.0)?;
    let mut name = None;
    if let Some(p) = o.playlist_id.take() {
        let l = app
            .db
            .read(move |c| {
                let l = playlists::get(c, &p)?;
                if playlists::can_view(&l, Some(&me)) {
                    Ok(l)
                } else {
                    Err(AppError::not_found("playlist"))
                }
            })
            .await?;
        o.song_ids.extend(l.items.into_iter().filter_map(|i| i.song).map(|s| s.id));
        name = Some(l.name);
    }
    let mut seen = HashSet::new();
    o.song_ids.retain(|i| seen.insert(i.clone()));
    if o.song_ids.is_empty() {
        return Err(AppError::invalid("choose at least one song"));
    }
    // Preparing reads every file to compute checksums, so only one at a time.
    let _one = app.exporting.acquire().await.map_err(AppError::internal)?;
    let (file, holds) =
        export_held(&app.db, &app.media_cache, &app.library(), &*app.services.archives, o, name)
            .await?;
    let id = hex(&random_bytes::<16>());
    let out = Exported {
        download_url: format!("/api/v1/exports/{id}"),
        name: file.name.clone(),
        bytes: file.bytes as f64,
        skipped: file
            .skipped
            .iter()
            .map(|(s, e)| Skipped { song_id: s.clone(), error: e.clone() })
            .collect(),
        expires_at: now_ms() + KEEP.as_millis() as f64,
    };
    let mut g = app.exports.lock().unwrap_or_else(|e| e.into_inner());
    g.retain(|_, r| r.used.elapsed() < KEEP);
    if g.len() >= MAX_READY
        && let Some(k) = g.iter().min_by_key(|x| x.1.used).map(|x| x.0.clone())
    {
        g.remove(&k);
    }
    g.insert(id, Ready { file, used: Instant::now(), _holds: holds });
    Ok((StatusCode::CREATED, Json(out)))
}
pub async fn download(
    State(app): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
    method: Method,
    headers: HeaderMap,
) -> ApiResult<Response> {
    auth.reader()?;
    let f = {
        let mut g = app.exports.lock().unwrap_or_else(|e| e.into_inner());
        let r = g
            .get_mut(&id)
            .filter(|r| r.used.elapsed() < KEEP)
            .ok_or_else(|| AppError::not_found("export"))?;
        r.used = Instant::now();
        r.file.clone()
    };
    // iOS automatically unzips application/zip, so use the generic binary type.
    let c = Content {
        len: f.bytes,
        etag: format!("\"{id}\""),
        modified: None,
        mime: "application/octet-stream",
        cache: "private, no-cache",
        download: Some(&f.name),
    };
    Ok(match files::plan(&method, &headers, c) {
        Ok((status, h, start, size)) => {
            (status, h, Raw::from_stream((f.open)(start, start + size))).into_response()
        }
        Err(r) => r,
    })
}

pub async fn info(
    State(app): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
) -> ApiResult<Json<ArchiveInfo>> {
    let me = can_keep(&app, &auth)?;
    // The directory has to be read from disk every time.
    super::imports::limit(&app, me, "archive", 60)?;
    Ok(Json(app.services.archives.inspect(uploads::own(&app, &me.id, &id, true)?, id).await?))
}
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Import {
    #[serde(default)]
    indexes: Vec<u32>,
    on_duplicate: OnDuplicate,
    playlist_name: Option<String>,
}
pub async fn import(
    State(app): State<AppState>,
    auth: Auth,
    Path(id): Path<String>,
    Body(b): Body<Import>,
) -> ApiResult<Json<Vec<Song>>> {
    let me = can_keep(&app, &auth)?.clone();
    // The file is kept on failure and can be retried repeatedly; only one is processed at a time,
    // and everyone else has to wait.
    super::imports::limit(&app, &me, "archive-import", 30)?;
    if b.playlist_name.is_some() || b.on_duplicate == OnDuplicate::Replace {
        auth.member()?;
    }
    if let Some(n) = &b.playlist_name {
        playlists::name_ok(n)?;
    }
    let path = uploads::own(&app, &me.id, &id, true)?;
    let (a, folder) = (app.clone(), uploads::dir(&app, &id)?);
    // It finishes even if the page is closed midway; large files take several minutes.
    let work = tokio::spawn(async move {
        let r = a
            .services
            .archives
            .import(path, b.indexes, b.on_duplicate, Some(me.id.clone()))
            .await?;
        for (i, e) in &r.failed {
            tracing::warn!("archive song {i}: {e}");
        }
        if r.songs.is_empty() {
            return Err(r
                .failed
                .into_iter()
                .next()
                .map_or_else(|| AppError::invalid("the archive is empty"), |f| AppError(f.1)));
        }
        let mut out = vec![];
        for s in &r.songs {
            if let Some(s) = library::reindex(&a.db, &a.library(), s).await? {
                a.song_changed(&s);
                out.push(s);
            }
        }
        if let Some(n) = b.playlist_name {
            let l =
                a.make_playlist(&me, &n, out.iter().map(|s| (s.id.clone(), 0)).collect()).await?;
            a.playlist_changed(&l);
        }
        // When some songs fail, keep the uploaded file so it can be retried.
        if r.failed.is_empty() {
            let _ = tokio::fs::remove_dir_all(folder).await;
        }
        Ok(out)
    });
    Ok(Json(work.await.map_err(AppError::internal)??))
}
