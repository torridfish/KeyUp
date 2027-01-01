//! On-demand media cache for metadata-only libraries.
//!
//! A song folder always keeps its metadata (`song.json`, `chart.json`, `f0.json`, cover, ...).
//! Large media files may be absent; when a client asks for one, it is fetched from the configured
//! remote store into the song folder and kept in a small LRU cache of songs. Only files recorded
//! in `.media-cache.json` are ever evicted, and metadata files are never removed.
use crate::{
    config::{MediaCacheConfig, MediaSourceConfig},
    error::{ApiResult, AppError},
    library,
};
use kara_core::{Chart, ErrorCode, F0Track, Song};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, RwLock},
    time::{Duration, UNIX_EPOCH},
};
use tokio::io::AsyncWriteExt;

/// Where the list of cached media files is kept inside the library folder.
const INDEX_FILE: &str = ".media-cache.json";
/// Recently used songs are protected from eviction, so a playing song or a render in progress
/// cannot lose its files underneath it.
const PROTECT_RECENT_MS: f64 = 10.0 * 60.0 * 1000.0;

#[derive(Default, Serialize, Deserialize)]
struct IndexFile {
    #[serde(default)]
    files: HashMap<String, BTreeSet<String>>,
}
#[derive(Default)]
struct State {
    library: Option<PathBuf>,
    /// Files this cache downloaded; only these may be evicted.
    files: HashMap<String, BTreeSet<String>>,
    /// Last time a song was used, in milliseconds since the Unix epoch.
    last_used: HashMap<String, f64>,
}
struct Part {
    path: PathBuf,
    armed: bool,
}
impl Part {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }
    fn disarm(&mut self) {
        self.armed = false;
    }
}
impl Drop for Part {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

struct Inner {
    cfg: RwLock<Option<MediaCacheConfig>>,
    client: reqwest::Client,
    state: Mutex<State>,
    /// One download at a time for each `<song>/<file>`.
    locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Songs that are actively being used, such as a mix being rendered.
    holds: Mutex<HashMap<String, usize>>,
    evicting: tokio::sync::Mutex<()>,
}
pub struct MediaCache {
    inner: Arc<Inner>,
}
/// Keeps a song's media from being evicted until the value is dropped.
pub struct MediaCacheHold {
    inner: Arc<Inner>,
    id: String,
}
impl std::fmt::Debug for MediaCacheHold {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MediaCacheHold").field("id", &self.id).finish()
    }
}
impl Drop for MediaCacheHold {
    fn drop(&mut self) {
        let mut g = self.inner.holds.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(n) = g.get_mut(&self.id) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                g.remove(&self.id);
            }
        }
    }
}
impl MediaCache {
    pub fn new(cfg: Option<MediaCacheConfig>) -> Self {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(Duration::from_secs(60))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            inner: Arc::new(Inner {
                cfg: RwLock::new(normalize_config(cfg)),
                client,
                state: Mutex::new(State::default()),
                locks: Mutex::new(HashMap::new()),
                holds: Mutex::new(HashMap::new()),
                evicting: tokio::sync::Mutex::new(()),
            }),
        }
    }
    /// Replace the remote storage configuration at runtime. `None` disables fetching.
    pub fn set_config(&self, cfg: Option<MediaCacheConfig>) {
        *self.inner.cfg.write().unwrap_or_else(|e| e.into_inner()) = normalize_config(cfg);
    }
    /// The current configuration, with URLs normalized; `None` when disabled.
    pub fn config(&self) -> Option<MediaCacheConfig> {
        self.inner.config()
    }
    pub fn enabled(&self) -> bool {
        self.inner.enabled()
    }
    /// Record that a song was used, so it is not the first one evicted.
    pub fn touch(&self, id: &str) {
        self.inner.touch(id);
    }
    /// Keep a song's media until the returned value is dropped.
    pub fn hold(&self, id: &str) -> MediaCacheHold {
        if self.inner.enabled() {
            let mut g = self.inner.holds.lock().unwrap_or_else(|e| e.into_inner());
            *g.entry(id.to_owned()).or_insert(0) += 1;
        }
        MediaCacheHold { inner: self.inner.clone(), id: id.to_owned() }
    }
    /// Make sure the files used by `SongPaths::slots()` are local: the instrumental (or the
    /// original when there is no instrumental), the lead (or the vocals when there is no lead),
    /// and the backing track when it belongs to those slots.
    pub async fn ensure_slots(&self, library_path: &Path, song: &Song) -> ApiResult<()> {
        if !self.enabled() {
            return Ok(());
        }
        let has = |key: &str| song.stems.contains_key(key);
        if has("instrumental") {
            self.ensure(library_path, &song.id, &song.stems["instrumental"].path).await?;
            if has("lead") {
                self.ensure(library_path, &song.id, &song.stems["lead"].path).await?;
                if has("backing") {
                    self.ensure(library_path, &song.id, &song.stems["backing"].path).await?;
                }
            } else if has("vocals") {
                self.ensure(library_path, &song.id, &song.stems["vocals"].path).await?;
            } else if has("backing") {
                self.ensure(library_path, &song.id, &song.stems["backing"].path).await?;
            }
        } else if has("original") {
            self.ensure(library_path, &song.id, &song.stems["original"].path).await?;
        }
        Ok(())
    }
    /// Make sure `name` is in the song folder, downloading it from the remote store if needed.
    /// Returns the local path; when no media cache is configured, the path is returned as-is and
    /// the caller's file open decides whether it exists.
    pub async fn ensure(&self, library_path: &Path, id: &str, name: &str) -> ApiResult<PathBuf> {
        Inner::ensure(self.inner.clone(), library_path, id, name).await
    }
    /// Like [`ensure`](Self::ensure), but a file that is absent from the remote store is left as
    /// absent instead of returning `NotFound`. Other errors still propagate.
    pub async fn ensure_optional(
        &self,
        library_path: &Path,
        id: &str,
        name: &str,
    ) -> ApiResult<()> {
        match self.ensure(library_path, id, name).await {
            Ok(_) => Ok(()),
            Err(e) if e.0.code == ErrorCode::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }
    /// Remove leftover `.part` files, e.g. from a request that was cancelled.
    pub async fn cleanup_parts(&self, library_path: &Path) {
        let lib = library_path.to_path_buf();
        let _ = tokio::task::spawn_blocking(move || {
            for e in fs::read_dir(&lib).into_iter().flatten().flatten() {
                if e.file_type().is_ok_and(|t| t.is_dir()) {
                    remove_parts(&e.path());
                }
            }
        })
        .await;
    }
    #[cfg(test)]
    fn age_all(&self, ms: f64) {
        let mut g = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        for v in g.last_used.values_mut() {
            *v -= ms;
        }
    }
}
impl Inner {
    fn enabled(&self) -> bool {
        self.cfg.read().unwrap_or_else(|e| e.into_inner()).is_some()
    }
    fn config(&self) -> Option<MediaCacheConfig> {
        self.cfg.read().unwrap_or_else(|e| e.into_inner()).clone()
    }
    fn touch(&self, id: &str) {
        if !self.enabled() {
            return;
        }
        let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
        g.last_used.insert(id.to_owned(), crate::util::now_ms());
    }
    async fn sync_index(&self, library_path: &Path) {
        let need = {
            let g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            g.library.as_deref() != Some(library_path)
        };
        if !need {
            return;
        }
        let data = tokio::fs::read(library_path.join(INDEX_FILE))
            .await
            .ok()
            .and_then(|b| serde_json::from_slice::<IndexFile>(&b).ok())
            .unwrap_or_default();
        let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if g.library.as_deref() != Some(library_path) {
            g.library = Some(library_path.to_path_buf());
            g.files = data.files;
            g.last_used.clear();
        }
    }
    async fn save_index(&self, library_path: &Path) {
        let data = {
            let g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            serde_json::to_vec(&IndexFile { files: g.files.clone() })
        };
        let Ok(data) = data else { return };
        let path = library_path.join(INDEX_FILE);
        let r = tokio::task::spawn_blocking(move || crate::util::write_atomic(&path, &data)).await;
        match r {
            Ok(Err(e)) => tracing::warn!("media cache index: {e}"),
            Err(e) => tracing::warn!("media cache index task: {e}"),
            _ => {}
        }
    }
    async fn ensure(
        this: Arc<Self>,
        library_path: &Path,
        id: &str,
        name: &str,
    ) -> ApiResult<PathBuf> {
        let dir = library::dir(library_path, id)?;
        if !valid_name(name) {
            return Err(AppError::not_found("file"));
        }
        let path = dir.join(name);
        if path.is_file() {
            if !is_metadata(name) {
                this.touch(id);
            }
            return Ok(path);
        }
        let Some(cfg) = this.config() else {
            return Ok(path);
        };
        if !dir.is_dir() {
            return Err(AppError::not_found("file"));
        }
        this.sync_index(library_path).await;

        let metadata = is_metadata(name);
        if metadata {
            let dir_for_song = dir.clone();
            let wanted = name.to_owned();
            let ready = tokio::task::spawn_blocking(move || -> ApiResult<bool> {
                let Some(song) = library::read_json::<Song>(&dir_for_song.join("song.json"))?
                else {
                    return Err(AppError::not_found("file"));
                };
                Ok(match wanted.as_str() {
                    "chart.json" => {
                        song.readiness.lyrics || song.readiness.timing || song.readiness.melody
                    }
                    "f0.json" => song.readiness.melody,
                    _ => true,
                })
            })
            .await
            .map_err(AppError::internal)??;
            if !ready {
                return Ok(path);
            }
        }
        // Only assets listed in song.json may be fetched; metadata files are also allowed.
        let expected = if metadata {
            None
        } else {
            let dir_for_song = dir.clone();
            let wanted = name.to_owned();
            let found = tokio::task::spawn_blocking(move || -> ApiResult<Option<f64>> {
                let Some(song) = library::read_json::<Song>(&dir_for_song.join("song.json"))?
                else {
                    return Err(AppError::not_found("file"));
                };
                let asset = song
                    .stems
                    .values()
                    .chain(song.video.iter())
                    .chain(song.cover.iter())
                    .find(|a| a.path == wanted);
                Ok(asset.map(|a| a.bytes))
            })
            .await
            .map_err(AppError::internal)??;
            Some(found.ok_or_else(|| AppError::not_found("file"))?)
        };
        let source = source_for(&cfg, id, name).cloned();
        let Some(source) = source else {
            if metadata {
                return Ok(path);
            }
            return Err(AppError::new(
                ErrorCode::SourceUnavailable,
                "media source is not configured",
            ));
        };

        let key = format!("{id}/{name}");
        let lock = {
            let mut g = this.locks.lock().unwrap_or_else(|e| e.into_inner());
            g.entry(key.clone()).or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))).clone()
        };
        let guard = lock.lock_owned().await;
        if path.is_file() {
            if !is_metadata(name) {
                this.touch(id);
            }
            return Ok(path);
        }
        let task = {
            let this = this.clone();
            let dir = dir.clone();
            let id = id.to_owned();
            let name = name.to_owned();
            let library_path = library_path.to_path_buf();
            tokio::spawn(async move {
                let r = this
                    .download_and_store(
                        library_path,
                        id,
                        name,
                        dir,
                        expected.unwrap_or(0.0),
                        source,
                    )
                    .await;
                drop(guard);
                if r.is_ok() {
                    this.locks.lock().unwrap_or_else(|e| e.into_inner()).remove(&key);
                }
                r
            })
        };
        task.await.map_err(AppError::internal)??;
        Ok(path)
    }
    async fn download_and_store(
        self: &Arc<Self>,
        library_path: PathBuf,
        id: String,
        name: String,
        dir: PathBuf,
        expected: f64,
        source: MediaSourceConfig,
    ) -> ApiResult<()> {
        let url = format!("{}/{id}/{name}", source.url);
        let mut req = self.client.get(&url);
        if let Some(token) = &source.token {
            req = req.bearer_auth(token);
        }
        let mut resp = req.send().await.map_err(|e| {
            tracing::warn!("media cache fetch {id}/{name}: {e}");
            AppError::new(ErrorCode::SourceUnavailable, "media source is unavailable")
        })?;
        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Err(AppError::not_found("file"));
        }
        if !status.is_success() {
            tracing::warn!("media cache fetch {id}/{name}: HTTP {}", status.as_u16());
            return Err(AppError::new(ErrorCode::SourceUnavailable, "media source is unavailable"));
        }
        let tmp = dir
            .join(format!(".{name}.{}.part", crate::util::hex(&crate::util::random_bytes::<6>())));
        let mut part = Part::new(tmp.clone());
        let mut written = 0u64;
        let write = async {
            let mut f = tokio::fs::File::create(&tmp).await?;
            while let Some(chunk) = resp.chunk().await.map_err(|e| {
                tracing::warn!("media cache read {id}/{name}: {e}");
                AppError::new(ErrorCode::SourceUnavailable, "media source is unavailable")
            })? {
                written += chunk.len() as u64;
                f.write_all(&chunk).await?;
            }
            f.sync_all().await?;
            Ok::<_, AppError>(())
        }
        .await;
        write?;
        if expected > 0.0 && written != expected.round() as u64 {
            tracing::warn!(
                "media cache fetch {id}/{name}: expected {expected} bytes, got {written}"
            );
            return Err(AppError::new(
                ErrorCode::SourceUnavailable,
                "media source returned a different size",
            ));
        }
        if is_metadata(&name) {
            let bytes = tokio::fs::read(&tmp).await.map_err(AppError::internal)?;
            let valid = match name.as_str() {
                "chart.json" => serde_json::from_slice::<Chart>(&bytes).is_ok(),
                "f0.json" => serde_json::from_slice::<F0Track>(&bytes).is_ok(),
                _ => true,
            };
            if !valid {
                tracing::warn!("media cache fetch {id}/{name}: invalid metadata");
                return Err(AppError::new(
                    ErrorCode::SourceUnavailable,
                    "media source returned invalid metadata",
                ));
            }
        }
        tokio::fs::rename(&tmp, &dir.join(&name)).await.map_err(AppError::internal)?;
        part.disarm();
        if is_metadata(&name) {
            return Ok(());
        }
        {
            let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            g.files.entry(id.clone()).or_default().insert(name.clone());
        }
        self.touch(&id);
        self.save_index(&library_path).await;
        self.evict(&library_path, &id).await;
        self.save_index(&library_path).await;
        Ok(())
    }
    /// Remove media files from least-recently-used songs until at most `songs` songs have media.
    /// Metadata files, local-only songs, recent songs, held songs and the song being fetched are
    /// never removed.
    async fn evict(&self, library_path: &Path, keep: &str) {
        let Some(cfg) = self.config() else { return };
        let _one = self.evicting.lock().await;
        let now = crate::util::now_ms();
        let holds: HashSet<String> = {
            let g = self.holds.lock().unwrap_or_else(|e| e.into_inner());
            g.iter().filter(|(_, n)| **n > 0).map(|(k, _)| k.clone()).collect()
        };
        let snapshot: Vec<(String, BTreeSet<String>, f64)> = {
            let g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            g.files
                .iter()
                .map(|(id, files)| {
                    (id.clone(), files.clone(), g.last_used.get(id).copied().unwrap_or(0.0))
                })
                .collect()
        };
        let lib = library_path.to_path_buf();
        let info = tokio::task::spawn_blocking(move || {
            let mut out: Vec<(f64, String, Vec<String>)> = Vec::new();
            for (id, files, last) in snapshot {
                if !crate::util::is_id(&id) {
                    continue;
                }
                let dir = lib.join(&id);
                if !dir.join("song.json").is_file() {
                    continue;
                }
                let mut existing = Vec::new();
                let mut newest = 0.0f64;
                for name in files {
                    if !valid_name(&name) {
                        continue;
                    }
                    let p = dir.join(&name);
                    let Ok(m) = fs::metadata(&p) else { continue };
                    if !m.is_file() {
                        continue;
                    }
                    existing.push(name);
                    let t = m
                        .modified()
                        .ok()
                        .and_then(|x| x.duration_since(UNIX_EPOCH).ok())
                        .map_or(0.0, |d| d.as_millis() as f64);
                    newest = newest.max(t);
                }
                if !existing.is_empty() {
                    out.push((if last > 0.0 { last } else { newest }, id, existing));
                }
            }
            out
        })
        .await
        .unwrap_or_default();
        let mut cached = info;
        cached.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
        let mut victims = Vec::new();
        while cached.len() > cfg.cache_songs.max(1) {
            let Some(pos) = cached.iter().position(|(last, id, _)| {
                id != keep && !holds.contains(id) && now - *last >= PROTECT_RECENT_MS
            }) else {
                break;
            };
            victims.push(cached.remove(pos));
        }
        if victims.is_empty() {
            return;
        }
        let victim_files: Vec<(String, Vec<String>)> =
            victims.iter().map(|(_, id, files)| (id.clone(), files.clone())).collect();
        let lib = library_path.to_path_buf();
        let _ = tokio::task::spawn_blocking(move || {
            for (id, files) in victim_files {
                let dir = lib.join(&id);
                if !dir.join("song.json").is_file() {
                    continue;
                }
                for name in files {
                    if !valid_name(&name) {
                        continue;
                    }
                    let p = dir.join(&name);
                    if let Err(e) = fs::remove_file(&p)
                        && e.kind() != std::io::ErrorKind::NotFound
                    {
                        tracing::warn!("media cache: could not remove {}: {e}", p.display());
                    }
                }
            }
        })
        .await;
        {
            let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            for (_, id, files) in &victims {
                if let Some(set) = g.files.get_mut(id) {
                    for f in files {
                        set.remove(f);
                    }
                    if set.is_empty() {
                        g.files.remove(id);
                        g.last_used.remove(id);
                    }
                }
            }
        }
        self.save_index(library_path).await;
    }
}

fn normalize_config(cfg: Option<MediaCacheConfig>) -> Option<MediaCacheConfig> {
    cfg.map(|mut c| {
        for source in c.sources.values_mut() {
            source.url = source.url.trim().trim_end_matches('/').to_owned();
        }
        c.cache_songs = c.cache_songs.max(1);
        c
    })
}
fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 100
        && !name.starts_with('.')
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
}
fn is_metadata(name: &str) -> bool {
    matches!(name, "chart.json" | "f0.json")
}
fn source_for<'a>(
    cfg: &'a MediaCacheConfig,
    id: &str,
    name: &str,
) -> Option<&'a MediaSourceConfig> {
    let song = cfg.songs.get(id);
    let chosen = if is_metadata(name) {
        song.and_then(|s| s.metadata_source.as_deref())
            .or_else(|| song.and_then(|s| s.source.as_deref()))
    } else {
        song.and_then(|s| s.media_source.as_deref())
            .or_else(|| song.and_then(|s| s.source.as_deref()))
    };
    cfg.sources.get(chosen.or(cfg.default_source.as_deref())?)
}
fn remove_parts(dir: &Path) {
    for e in fs::read_dir(dir).into_iter().flatten().flatten() {
        let name = e.file_name();
        let name = name.to_string_lossy();
        if name.starts_with('.')
            && name.ends_with(".part")
            && e.metadata().is_ok_and(|m| m.is_file())
        {
            let _ = fs::remove_file(e.path());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Router, extract::Path as AxumPath, http::StatusCode, response::IntoResponse, routing::get,
    };
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};

    async fn remote() -> (String, Arc<AtomicUsize>) {
        let hits = Arc::new(AtomicUsize::new(0));
        let h = hits.clone();
        let app = Router::new().route(
            "/{id}/{name}",
            get(move |AxumPath((id, name)): AxumPath<(String, String)>| {
                let hits = h.clone();
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    if name == "missing.flac" || name == "f0.json" {
                        return (StatusCode::NOT_FOUND, "missing").into_response();
                    }
                    if name == "fail.flac" {
                        return (StatusCode::INTERNAL_SERVER_ERROR, "failed").into_response();
                    }
                    if name == "slow.flac" {
                        tokio::time::sleep(Duration::from_millis(80)).await;
                    }
                    if name == "chart.json" {
                        let chart = json!({
                            "version": 1, "song_id": id, "lines": [], "notes": [],
                            "offset_ms": 0, "beats_ms": [], "downbeats_ms": []
                        });
                        return (StatusCode::OK, chart.to_string()).into_response();
                    }
                    (StatusCode::OK, format!("{id}/{name}")).into_response()
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}"), hits)
    }
    fn write_song(dir: &Path, id: &str, names: &[&str]) {
        let mut stems = serde_json::Map::new();
        for name in names {
            let bytes = format!("{id}/{name}").len() as f64;
            stems.insert(
                name.trim_end_matches(".flac").to_owned(),
                json!({"path": name, "mime": "audio/flac", "bytes": bytes, "gain_db": 0.0}),
            );
        }
        let song = json!({
            "id": id, "title": id, "title_reading": null, "artist": "Test", "artist_reading": null,
            "album": null, "year": null, "lang": "ja", "duration_ms": 1000, "bpm": 90.0,
            "musical_key": null, "tags": [], "source": {"platform": "youtube", "url": null, "external_id": id, "uploader": null},
            "stems": stems, "video": null, "cover": {"path": "cover.jpg", "mime": "image/jpeg", "bytes": 8.0, "gain_db": 0.0},
            "color": null, "preview_ms": 0, "sections": [], "range": {"low": 55.0, "high": 74.0, "p10": 58.0, "p90": 70.0},
            "difficulty": 3.0, "parts": 1,
            "readiness": {"playable": true, "stems": true, "lyrics": true, "timing": true, "melody": true, "video": false},
            "quality": {"lyrics": 1.0, "timing": 1.0, "melody": 1.0, "origin": "user", "needs_review": false, "conflicts": 0},
            "added_at": 1000.0, "added_by": null, "play_count": 0, "last_played_at": null
        });
        fs::write(dir.join("song.json"), serde_json::to_vec(&song).unwrap()).unwrap();
        for name in ["chart.json", "cover.jpg"] {
            fs::write(dir.join(name), b"metadata").unwrap();
        }
    }
    fn library() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("kara-media-{}", crate::util::new_id()));
        for id in ["song-0", "song-1", "song-2"] {
            let d = dir.join(id);
            fs::create_dir_all(&d).unwrap();
            write_song(&d, id, &["instrumental.flac", "missing.flac", "fail.flac", "slow.flac"]);
        }
        dir
    }
    fn config(source: String, songs: usize) -> Option<MediaCacheConfig> {
        Some(MediaCacheConfig {
            sources: HashMap::from([(
                "default".to_owned(),
                MediaSourceConfig { url: source, token: None },
            )]),
            default_source: Some("default".to_owned()),
            songs: HashMap::new(),
            cache_songs: songs,
        })
    }

    #[tokio::test]
    async fn fetches_once_and_uses_local_cache() {
        let (source, hits) = remote().await;
        let lib = library();
        let cache = MediaCache::new(config(source, 2));
        let p = cache.ensure(&lib, "song-0", "instrumental.flac").await.unwrap();
        assert_eq!(fs::read(p).unwrap(), b"song-0/instrumental.flac");
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        cache.ensure(&lib, "song-0", "instrumental.flac").await.unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn parallel_fetches_share_one_download() {
        let (source, hits) = remote().await;
        let lib = library();
        let cache = MediaCache::new(config(source, 2));
        let (a, b) = tokio::join!(
            cache.ensure(&lib, "song-0", "slow.flac"),
            cache.ensure(&lib, "song-0", "slow.flac")
        );
        assert!(a.is_ok() && b.is_ok());
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn evicts_only_downloaded_files_and_keeps_metadata() {
        let (source, _) = remote().await;
        let lib = library();
        let cache = MediaCache::new(config(source, 2));
        for id in ["song-0", "song-1", "song-2"] {
            cache.ensure(&lib, id, "instrumental.flac").await.unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cache.age_all(PROTECT_RECENT_MS + 1000.0);
        cache.inner.evict(&lib, "song-2").await;
        assert!(!lib.join("song-0/instrumental.flac").exists());
        assert!(lib.join("song-1/instrumental.flac").exists());
        assert!(lib.join("song-2/instrumental.flac").exists());
        for name in ["song.json", "chart.json", "cover.jpg"] {
            assert!(lib.join("song-0").join(name).exists());
        }
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn never_evicts_local_only_songs_or_non_song_folders() {
        let (source, _) = remote().await;
        let lib = library();
        let local = lib.join("local-song");
        fs::create_dir_all(&local).unwrap();
        write_song(&local, "local-song", &["local.flac"]);
        fs::write(local.join("local.flac"), b"local").unwrap();
        let staging = lib.join(".import-1");
        fs::create_dir_all(&staging).unwrap();
        fs::write(staging.join("lead.flac"), b"staging").unwrap();
        fs::write(lib.join("song-0").join("chart.prev.json"), b"previous").unwrap();
        let cache = MediaCache::new(config(source, 1));
        cache.ensure(&lib, "song-0", "instrumental.flac").await.unwrap();
        cache.ensure(&lib, "song-1", "instrumental.flac").await.unwrap();
        cache.age_all(PROTECT_RECENT_MS + 1000.0);
        cache.inner.evict(&lib, "song-1").await;
        assert!(!lib.join("song-0/instrumental.flac").exists());
        assert!(lib.join("song-0/chart.prev.json").exists());
        assert!(local.join("local.flac").exists());
        assert!(staging.join("lead.flac").exists());
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn reports_remote_errors_and_rejects_unknown_names() {
        let (source, hits) = remote().await;
        let lib = library();
        let cache = MediaCache::new(config(source, 2));
        assert_eq!(
            cache.ensure(&lib, "song-0", "missing.flac").await.unwrap_err().status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            cache.ensure(&lib, "song-0", "fail.flac").await.unwrap_err().status(),
            StatusCode::BAD_GATEWAY
        );
        assert_eq!(
            cache.ensure(&lib, "song-0", "not-an-asset.flac").await.unwrap_err().status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn fetches_metadata_from_selected_source() {
        let (meta_source, meta_hits) = remote().await;
        let (media_source, media_hits) = remote().await;
        let lib = library();
        let cfg = Some(MediaCacheConfig {
            sources: HashMap::from([
                ("meta".to_owned(), MediaSourceConfig { url: meta_source, token: None }),
                ("media".to_owned(), MediaSourceConfig { url: media_source, token: None }),
            ]),
            default_source: None,
            songs: HashMap::from([(
                "song-0".to_owned(),
                crate::config::SongStorageConfig {
                    source: None,
                    metadata_source: Some("meta".to_owned()),
                    media_source: Some("media".to_owned()),
                },
            )]),
            cache_songs: 2,
        });
        let cache = MediaCache::new(cfg);
        fs::remove_file(lib.join("song-0/chart.json")).unwrap();
        let chart = cache.ensure(&lib, "song-0", "chart.json").await.unwrap();
        assert!(chart.is_file());
        assert!(!cache.inner.state.lock().unwrap().files.contains_key("song-0"));
        fs::write(&chart, b"edited chart").unwrap();
        cache.inner.evict(&lib, "song-0").await;
        assert_eq!(fs::read(&chart).unwrap(), b"edited chart");
        assert_eq!(meta_hits.load(Ordering::SeqCst), 1);
        assert_eq!(media_hits.load(Ordering::SeqCst), 0);
        let stem = cache.ensure(&lib, "song-0", "instrumental.flac").await.unwrap();
        assert!(stem.is_file());
        assert_eq!(meta_hits.load(Ordering::SeqCst), 1);
        assert_eq!(media_hits.load(Ordering::SeqCst), 1);
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn optional_metadata_ignores_missing_remote_file() {
        let (source, _) = remote().await;
        let lib = library();
        let cache = MediaCache::new(config(source, 2));
        fs::remove_file(lib.join("song-0/f0.json")).ok();
        assert!(cache.ensure_optional(&lib, "song-0", "f0.json").await.is_ok());
        assert!(!lib.join("song-0/f0.json").exists());
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn skips_metadata_that_readiness_says_is_absent() {
        let (source, hits) = remote().await;
        let lib = library();
        let p = lib.join("song-0/song.json");
        let mut v: serde_json::Value = serde_json::from_slice(&fs::read(&p).unwrap()).unwrap();
        v["readiness"]["lyrics"] = json!(false);
        v["readiness"]["timing"] = json!(false);
        v["readiness"]["melody"] = json!(false);
        fs::write(&p, serde_json::to_vec(&v).unwrap()).unwrap();
        fs::remove_file(lib.join("song-0/chart.json")).unwrap();
        let cache = MediaCache::new(config(source, 2));
        cache.ensure_optional(&lib, "song-0", "chart.json").await.unwrap();
        cache.ensure_optional(&lib, "song-0", "f0.json").await.unwrap();
        assert!(!lib.join("song-0/chart.json").exists());
        assert!(!lib.join("song-0/f0.json").exists());
        assert_eq!(hits.load(Ordering::SeqCst), 0);
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn disabled_mode_makes_no_requests() {
        let (_source, hits) = remote().await;
        let lib = library();
        let cache = MediaCache::new(None);
        cache.ensure(&lib, "song-0", "instrumental.flac").await.unwrap();
        assert!(!lib.join("song-0/instrumental.flac").exists());
        assert_eq!(hits.load(Ordering::SeqCst), 0);
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn replaces_config_at_runtime() {
        let (a, a_hits) = remote().await;
        let (b, b_hits) = remote().await;
        let lib = library();
        let cache = MediaCache::new(config(a.clone(), 2));
        assert!(cache.enabled());
        cache.ensure(&lib, "song-0", "instrumental.flac").await.unwrap();
        assert_eq!(a_hits.load(Ordering::SeqCst), 1);

        cache.set_config(config(format!("{b}/"), 5));
        assert!(cache.enabled());
        assert_eq!(cache.config().unwrap().cache_songs, 5);
        assert_eq!(cache.config().unwrap().sources["default"].url, b);
        fs::remove_file(lib.join("song-0/instrumental.flac")).unwrap();
        cache.ensure(&lib, "song-0", "instrumental.flac").await.unwrap();
        assert_eq!(a_hits.load(Ordering::SeqCst), 1);
        assert_eq!(b_hits.load(Ordering::SeqCst), 1);

        cache.set_config(None);
        assert!(!cache.enabled());
        assert!(cache.config().is_none());
        fs::remove_file(lib.join("song-0/instrumental.flac")).unwrap();
        cache.ensure(&lib, "song-0", "instrumental.flac").await.unwrap();
        assert!(!lib.join("song-0/instrumental.flac").exists());
        assert_eq!(b_hits.load(Ordering::SeqCst), 1);
        fs::remove_dir_all(lib).unwrap();
    }
}
