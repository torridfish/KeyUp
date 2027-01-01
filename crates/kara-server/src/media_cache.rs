//! On-demand media cache for metadata-only libraries.
//!
//! A song folder always keeps its metadata (`song.json`, `chart.json`, `f0.json`, cover, ...).
//! Large media files may be absent; when a client asks for one, it is fetched from the configured
//! remote store into the song folder and kept in a small LRU cache of songs. Only media files
//! recorded in `.media-cache.json` are ever evicted; metadata files and covers are never indexed
//! for eviction and are never removed.
use crate::{
    config::{MediaCacheConfig, MediaSourceConfig},
    error::{ApiResult, AppError},
    library,
};
use kara_core::{Chart, ErrorCode, F0Track, Song};
use serde::{Deserialize, Deserializer, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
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
/// Metadata JSON files are fetched without a size in `song.json`; refuse anything larger.
const MAX_METADATA_BYTES: u64 = 16 * 1024 * 1024;

/// The size and modification time of a downloaded file. An entry is only evicted when the file
/// still looks exactly like the copy this cache stored; a file replaced by the pipeline or by a
/// reimport is local data and must never be deleted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct FileStamp {
    bytes: u64,
    modified_ns: u64,
}
impl FileStamp {
    fn of(meta: &fs::Metadata) -> Option<Self> {
        let modified = meta.modified().ok()?;
        let since = modified.duration_since(UNIX_EPOCH).ok()?;
        Some(Self { bytes: meta.len(), modified_ns: since.as_nanos().min(u64::MAX as u128) as u64 })
    }
    fn matches(&self, meta: &fs::Metadata) -> bool {
        Self::of(meta).as_ref() == Some(self)
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
#[allow(dead_code)]
enum StoredEntries {
    Stamped(BTreeMap<String, FileStamp>),
    /// Old index format with only file names. Without a signature a file cannot be proven to be
    /// a cache download, so those entries are forgotten instead of risking a local file.
    Legacy(BTreeSet<String>),
}
fn deserialize_files<'de, D>(
    deserializer: D,
) -> Result<HashMap<String, BTreeMap<String, FileStamp>>, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = HashMap::<String, StoredEntries>::deserialize(deserializer)?;
    Ok(raw
        .into_iter()
        .filter_map(|(id, entries)| match entries {
            StoredEntries::Stamped(files) if !files.is_empty() => Some((id, files)),
            _ => None,
        })
        .collect())
}
#[derive(Default, Serialize, Deserialize)]
struct IndexFile {
    #[serde(default, deserialize_with = "deserialize_files")]
    files: HashMap<String, BTreeMap<String, FileStamp>>,
}
#[derive(Default)]
struct LibraryState {
    /// Files this cache downloaded, with the signature they had; only these may be evicted.
    files: HashMap<String, BTreeMap<String, FileStamp>>,
    /// Last time a song was used, in milliseconds since the Unix epoch.
    last_used: HashMap<String, f64>,
    /// Whether `.media-cache.json` for this library has been read.
    loaded: bool,
}
#[derive(Default)]
struct State {
    /// Cache state is kept per library, so a path change cannot leak entries between indexes.
    libraries: HashMap<PathBuf, LibraryState>,
}
impl State {
    fn library_mut(&mut self, path: &Path) -> &mut LibraryState {
        self.libraries.entry(path.to_path_buf()).or_default()
    }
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
    /// Serializes index writes so an older snapshot cannot overwrite a newer one.
    saving: tokio::sync::Mutex<()>,
    #[cfg(test)]
    hooks: Mutex<Hooks>,
}
#[cfg(test)]
#[derive(Default)]
struct Hooks {
    before_evict_delete: Option<Arc<dyn Fn(&str) + Send + Sync>>,
    before_install: Option<Arc<dyn Fn(&Path) + Send + Sync>>,
    hard_link: Option<Arc<dyn Fn(&Path, &Path) -> std::io::Result<()> + Send + Sync>>,
}
#[derive(Clone)]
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
                saving: tokio::sync::Mutex::new(()),
                #[cfg(test)]
                hooks: Mutex::new(Hooks::default()),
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
    /// Whether `name` of this song can be fetched from the configured remote store. Used to decide
    /// whether a missing file is only remote or gone for good.
    pub fn can_supply(&self, id: &str, name: &str) -> bool {
        self.config().is_some_and(|cfg| source_for(&cfg, id, name).is_some())
    }
    /// Record that a song was used, so it is not the first one evicted.
    pub fn touch(&self, id: &str) {
        self.inner.touch(None, id);
    }
    /// Keep a song's media until the returned value is dropped. The count is always incremented,
    /// even while the cache is disabled, so a later `Drop` cannot cancel another hold.
    pub fn hold(&self, id: &str) -> MediaCacheHold {
        let mut g = self.inner.holds.lock().unwrap_or_else(|e| e.into_inner());
        *g.entry(id.to_owned()).or_insert(0) += 1;
        MediaCacheHold { inner: self.inner.clone(), id: id.to_owned() }
    }
    /// Evict cached songs above the current `cache_songs` limit. Call after a configuration change
    /// lowers the limit and from the hourly maintenance task.
    pub async fn enforce_limit(&self, library_path: &Path) {
        if !self.enabled() || !library::available(library_path) {
            return;
        }
        self.inner.sync_index(library_path).await;
        self.inner.evict(library_path, "").await;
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
        for library in g.libraries.values_mut() {
            for v in library.last_used.values_mut() {
                *v -= ms;
            }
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
    fn touch(&self, library_path: Option<&Path>, id: &str) {
        if !self.enabled() {
            return;
        }
        let now = crate::util::now_ms();
        let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
        match library_path {
            Some(path) => {
                g.library_mut(path).last_used.insert(id.to_owned(), now);
            }
            None => {
                for library in g.libraries.values_mut() {
                    library.last_used.insert(id.to_owned(), now);
                }
            }
        }
    }
    async fn sync_index(&self, library_path: &Path) {
        let need = {
            let g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            !g.libraries.get(library_path).is_some_and(|library| library.loaded)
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
        let library = g.library_mut(library_path);
        if !library.loaded {
            library.files = data.files;
            library.loaded = true;
        }
    }
    async fn save_index(&self, library_path: &Path) {
        let _serial = self.saving.lock().await;
        let data = {
            let g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let Some(library) = g.libraries.get(library_path) else { return };
            serde_json::to_vec(&IndexFile { files: library.files.clone() })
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
            if is_cached_asset(name) {
                this.touch(Some(library_path), id);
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
            if is_cached_asset(name) {
                this.touch(Some(library_path), id);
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
        let is_meta = is_metadata(&name);
        let limit = if expected > 0.0 {
            Some(expected.round() as u64)
        } else if is_meta {
            Some(MAX_METADATA_BYTES)
        } else {
            None
        };
        if let Some(limit) = limit
            && resp.content_length().is_some_and(|n| n > limit)
        {
            tracing::warn!("media cache fetch {id}/{name}: larger than {limit} bytes");
            return Err(size_error(is_meta));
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
                if let Some(limit) = limit
                    && written > limit
                {
                    tracing::warn!("media cache fetch {id}/{name}: more than {limit} bytes");
                    return Err(size_error(is_meta));
                }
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
            return Err(size_error(false));
        }
        if is_meta {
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
        let target = dir.join(&name);
        #[cfg(test)]
        {
            let hook = self.hooks.lock().unwrap_or_else(|e| e.into_inner()).before_install.clone();
            if let Some(f) = hook {
                f(&target);
            }
        }
        // Install without replacing a file that the pipeline or a reimport created locally while
        // the download was running. `hard_link` is atomic and fails when the target exists.
        #[cfg(test)]
        let linked = {
            let hook = self.hooks.lock().unwrap_or_else(|e| e.into_inner()).hard_link.clone();
            match hook {
                Some(f) => f(&tmp, &target),
                None => tokio::fs::hard_link(&tmp, &target).await,
            }
        };
        #[cfg(not(test))]
        let linked = tokio::fs::hard_link(&tmp, &target).await;
        match linked {
            Ok(()) => {
                if tokio::fs::remove_file(&tmp).await.is_ok() {
                    part.disarm();
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                // Keep the local file; dropping `part` removes the temporary copy.
                return Ok(());
            }
            Err(_) => {
                // Some filesystems (exFAT, FAT, some network mounts) do not support hard links.
                // Copy to a new file instead; `create_new` still refuses to replace a local file.
                match copy_to_new(&tmp, &target).await {
                    Ok(true) => {
                        if tokio::fs::remove_file(&tmp).await.is_ok() {
                            part.disarm();
                        }
                    }
                    Ok(false) => return Ok(()),
                    Err(e) => return Err(AppError::internal(e)),
                }
            }
        }
        if !is_cached_asset(&name) {
            return Ok(());
        }
        let stamp = match tokio::fs::metadata(&target).await {
            Ok(m) => FileStamp::of(&m),
            Err(e) => {
                tracing::warn!("media cache fetch {id}/{name}: metadata: {e}");
                None
            }
        };
        if let Some(stamp) = stamp {
            let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            g.library_mut(&library_path)
                .files
                .entry(id.clone())
                .or_default()
                .insert(name.clone(), stamp);
        }
        self.touch(Some(&library_path), &id);
        self.save_index(&library_path).await;
        self.evict(&library_path, &id).await;
        self.save_index(&library_path).await;
        Ok(())
    }
    /// Remove media files from least-recently-used songs until at most `songs` songs have media.
    /// Metadata files, covers, local-only songs, recent songs, held songs and the song being
    /// fetched are never removed. A file is only removed when its size and modification time still
    /// match the copy this cache stored.
    async fn evict(self: &Arc<Self>, library_path: &Path, keep: &str) {
        let Some(cfg) = self.config() else { return };
        let _one = self.evicting.lock().await;
        let now = crate::util::now_ms();
        let holds: HashSet<String> = {
            let g = self.holds.lock().unwrap_or_else(|e| e.into_inner());
            g.iter().filter(|(_, n)| **n > 0).map(|(k, _)| k.clone()).collect()
        };
        let snapshot: Vec<(String, BTreeMap<String, FileStamp>, f64)> = {
            let g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let Some(library) = g.libraries.get(library_path) else { return };
            library
                .files
                .iter()
                .map(|(id, files)| {
                    (id.clone(), files.clone(), library.last_used.get(id).copied().unwrap_or(0.0))
                })
                .collect()
        };
        let lib = library_path.to_path_buf();
        let (info, stale): (
            Vec<(f64, String, Vec<(String, FileStamp)>)>,
            Vec<(String, String, FileStamp)>,
        ) = tokio::task::spawn_blocking(move || {
            let mut out: Vec<(f64, String, Vec<(String, FileStamp)>)> = Vec::new();
            let mut stale: Vec<(String, String, FileStamp)> = Vec::new();
            for (id, files, last) in snapshot {
                let dir = lib.join(&id);
                if !crate::util::is_id(&id) || !dir.join("song.json").is_file() {
                    for (name, stamp) in files {
                        stale.push((id.clone(), name, stamp));
                    }
                    continue;
                }
                let mut existing = Vec::new();
                let mut newest = 0.0f64;
                for (name, stamp) in files {
                    if !valid_name(&name) || !is_cached_asset(&name) {
                        stale.push((id.clone(), name, stamp));
                        continue;
                    }
                    let p = dir.join(&name);
                    let Ok(m) = fs::metadata(&p) else {
                        stale.push((id.clone(), name, stamp));
                        continue;
                    };
                    if !m.is_file() || !stamp.matches(&m) {
                        stale.push((id.clone(), name, stamp));
                        continue;
                    }
                    existing.push((name, stamp));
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
            (out, stale)
        })
        .await
        .unwrap_or_default();
        let had_stale = !stale.is_empty();
        if had_stale {
            let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(library) = g.libraries.get_mut(library_path) {
                for (id, name, stamp) in stale {
                    let mut empty = false;
                    if let Some(files) = library.files.get_mut(&id) {
                        if files.get(&name) == Some(&stamp) {
                            files.remove(&name);
                        }
                        empty = files.is_empty();
                    }
                    if empty {
                        library.files.remove(&id);
                        library.last_used.remove(&id);
                    }
                }
            }
        }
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
            if had_stale {
                self.save_index(library_path).await;
            }
            return;
        }
        let victim_files: Vec<(String, Vec<(String, FileStamp)>)> =
            victims.iter().map(|(_, id, files)| (id.clone(), files.clone())).collect();
        let lib = library_path.to_path_buf();
        let inner = self.clone();
        let cleared: bool = tokio::task::spawn_blocking(move || {
            let mut changed = false;
            for (id, files) in victim_files {
                #[cfg(test)]
                {
                    let hook = inner
                        .hooks
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .before_evict_delete
                        .clone();
                    if let Some(f) = hook {
                        f(&id);
                    }
                }
                // Recheck immediately before deleting, synchronized with `hold()`, `Drop` and
                // `touch()`, so a hold or use taken after the snapshot above still protects files.
                let holds = inner.holds.lock().unwrap_or_else(|e| e.into_inner());
                if holds.get(&id).is_some_and(|n| *n > 0) {
                    continue;
                }
                let mut g = inner.state.lock().unwrap_or_else(|e| e.into_inner());
                let now = crate::util::now_ms();
                let recent = g
                    .libraries
                    .get(&lib)
                    .and_then(|l| l.last_used.get(&id))
                    .is_some_and(|last| now - *last < PROTECT_RECENT_MS);
                if recent {
                    continue;
                }
                let dir = lib.join(&id);
                if !dir.join("song.json").is_file() {
                    continue;
                }
                let mut cleared = Vec::new();
                for (name, stamp) in files {
                    if !valid_name(&name) || !is_cached_asset(&name) {
                        continue;
                    }
                    let p = dir.join(&name);
                    let m = match fs::metadata(&p) {
                        Ok(m) => m,
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                            cleared.push((name, stamp));
                            continue;
                        }
                        Err(e) => {
                            tracing::warn!("media cache: could not inspect {}: {e}", p.display());
                            continue;
                        }
                    };
                    if !m.is_file() || !stamp.matches(&m) {
                        // Replaced by the pipeline or a reimport: keep the local file.
                        cleared.push((name, stamp));
                        continue;
                    }
                    match fs::remove_file(&p) {
                        Ok(()) => cleared.push((name, stamp)),
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                            cleared.push((name, stamp))
                        }
                        Err(e) => {
                            tracing::warn!("media cache: could not remove {}: {e}", p.display());
                        }
                    }
                }
                if cleared.is_empty() {
                    continue;
                }
                if let Some(library) = g.libraries.get_mut(&lib) {
                    for (name, stamp) in cleared {
                        let mut empty = false;
                        if let Some(files) = library.files.get_mut(&id) {
                            if files.get(&name) == Some(&stamp) {
                                files.remove(&name);
                            }
                            empty = files.is_empty();
                        }
                        if empty {
                            library.files.remove(&id);
                            library.last_used.remove(&id);
                        }
                    }
                }
                changed = true;
            }
            changed
        })
        .await
        .unwrap_or(false);
        if cleared || had_stale {
            self.save_index(library_path).await;
        }
    }
}

/// Copy `tmp` to `target` without replacing an existing file. Returns false when the target already
/// exists (a local file created during the download). If the copy fails, the partial target is
/// removed before the error is returned.
async fn copy_to_new(tmp: &Path, target: &Path) -> std::io::Result<bool> {
    let mut src = tokio::fs::File::open(tmp).await?;
    let mut dst =
        match tokio::fs::OpenOptions::new().write(true).create_new(true).open(target).await {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => return Ok(false),
            Err(e) => return Err(e),
        };
    let copied = async {
        tokio::io::copy(&mut src, &mut dst).await?;
        dst.sync_all().await?;
        Ok::<_, std::io::Error>(())
    }
    .await;
    if let Err(e) = copied {
        drop(dst);
        let _ = tokio::fs::remove_file(target).await;
        return Err(e);
    }
    Ok(true)
}

fn size_error(metadata: bool) -> AppError {
    AppError::new(
        ErrorCode::SourceUnavailable,
        if metadata {
            "media source returned too large metadata"
        } else {
            "media source returned a different size"
        },
    )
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
fn is_cover(name: &str) -> bool {
    matches!(name, "cover.jpg" | "cover.jpeg" | "cover.png" | "cover.webp" | "cover.avif")
}
/// Only these files are downloaded into the LRU cache and may be evicted later.
fn is_cached_asset(name: &str) -> bool {
    !is_metadata(name) && !is_cover(name)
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
                        tokio::time::sleep(Duration::from_millis(150)).await;
                    }
                    if id == "huge" && name == "chart.json" {
                        let huge = "x".repeat(MAX_METADATA_BYTES as usize + 1);
                        return (StatusCode::OK, huge).into_response();
                    }
                    if name == "big.flac" {
                        // No content-length: the streaming limit itself must stop the download.
                        let chunk = bytes::Bytes::from("x".repeat(64));
                        let stream = futures_util::stream::iter(
                            (0..64).map(move |_| Ok::<_, std::io::Error>(chunk.clone())),
                        );
                        return axum::response::Response::builder()
                            .status(StatusCode::OK)
                            .body(axum::body::Body::from_stream(stream))
                            .unwrap();
                    }
                    if name == "chart.json" {
                        let chart = json!({
                            "version": 1, "song_id": id, "lines": [], "notes": [],
                            "offset_ms": 0, "beats_ms": [], "downbeats_ms": []
                        });
                        return (StatusCode::OK, chart.to_string()).into_response();
                    }
                    if name == "cover.jpg" {
                        return (StatusCode::OK, b"coverart".to_vec()).into_response();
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
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join(crate::library::MARKER), crate::util::new_id()).unwrap();
        for id in ["song-0", "song-1", "song-2"] {
            let d = dir.join(&id);
            fs::create_dir_all(&d).unwrap();
            write_song(
                &d,
                id,
                &["instrumental.flac", "missing.flac", "fail.flac", "slow.flac", "big.flac"],
            );
        }
        dir
    }
    fn cached(cache: &MediaCache, lib: &Path) -> HashMap<String, BTreeMap<String, FileStamp>> {
        cache
            .inner
            .state
            .lock()
            .unwrap()
            .libraries
            .get(lib)
            .map(|l| l.files.clone())
            .unwrap_or_default()
    }
    fn no_part_files(dir: &Path) -> bool {
        !fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .any(|e| e.file_name().to_string_lossy().ends_with(".part"))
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
        assert!(!cached(&cache, &lib).contains_key("song-0"));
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

    #[tokio::test]
    async fn eviction_keeps_locally_replaced_cache_files() {
        let (source, hits) = remote().await;
        let lib = library();
        let cache = MediaCache::new(config(source, 2));
        for id in ["song-0", "song-1", "song-2"] {
            cache.ensure(&lib, id, "instrumental.flac").await.unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let p = lib.join("song-0/instrumental.flac");
        let original = fs::read(&p).unwrap();
        // Same size, newer modification time: exactly what a pipeline replacement looks like.
        let replacement: &[u8] = b"local-regenerated-stems!";
        assert_eq!(replacement.len(), original.len());
        tokio::time::sleep(Duration::from_millis(20)).await;
        fs::write(&p, replacement).unwrap();
        cache.age_all(PROTECT_RECENT_MS + 1000.0);
        cache.inner.evict(&lib, "song-2").await;
        assert_eq!(fs::read(&p).unwrap(), replacement);
        assert!(!cached(&cache, &lib).contains_key("song-0"));
        // A later fetch keeps the local file and does not download over it.
        let before = hits.load(Ordering::SeqCst);
        cache.ensure(&lib, "song-0", "instrumental.flac").await.unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), before);
        assert_eq!(fs::read(&p).unwrap(), replacement);
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn reimport_with_same_id_does_not_inherit_cache_entry() {
        let (source, _) = remote().await;
        let lib = library();
        let cache = MediaCache::new(config(source, 1));
        cache.ensure(&lib, "song-0", "instrumental.flac").await.unwrap();
        fs::remove_dir_all(lib.join("song-0")).unwrap();
        let dir = lib.join("song-0");
        fs::create_dir_all(&dir).unwrap();
        write_song(&dir, "song-0", &["instrumental.flac"]);
        let replacement: &[u8] = b"local-regenerated-stems!";
        tokio::time::sleep(Duration::from_millis(20)).await;
        fs::write(dir.join("instrumental.flac"), replacement).unwrap();
        cache.ensure(&lib, "song-1", "instrumental.flac").await.unwrap();
        cache.age_all(PROTECT_RECENT_MS + 1000.0);
        cache.inner.evict(&lib, "song-1").await;
        assert_eq!(fs::read(dir.join("instrumental.flac")).unwrap(), replacement);
        assert!(!cached(&cache, &lib).contains_key("song-0"));
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn legacy_index_entries_are_forgotten_not_evicted() {
        let (source, _) = remote().await;
        let lib = library();
        let legacy = json!({"files": {"song-0": ["instrumental.flac"]}});
        fs::write(lib.join(INDEX_FILE), legacy.to_string()).unwrap();
        let local = lib.join("song-0/instrumental.flac");
        fs::write(&local, b"important local file").unwrap();
        let cache = MediaCache::new(config(source, 1));
        cache.ensure(&lib, "song-1", "instrumental.flac").await.unwrap();
        cache.age_all(PROTECT_RECENT_MS + 1000.0);
        cache.inner.evict(&lib, "song-1").await;
        assert_eq!(fs::read(&local).unwrap(), b"important local file");
        assert!(!cached(&cache, &lib).contains_key("song-0"));
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn loads_index_after_touching_a_local_file() {
        let (source, _) = remote().await;
        let lib = library();
        let local = lib.join("song-0/instrumental.flac");
        fs::write(&local, b"local").unwrap();
        let stamp = FileStamp::of(&fs::metadata(&local).unwrap()).unwrap();
        let index = IndexFile {
            files: HashMap::from([(
                "song-0".to_owned(),
                BTreeMap::from([("instrumental.flac".to_owned(), stamp)]),
            )]),
        };
        fs::write(lib.join(INDEX_FILE), serde_json::to_vec(&index).unwrap()).unwrap();
        let cache = MediaCache::new(config(source, 2));
        // Touching an existing local file creates state before the index is read.
        cache.ensure(&lib, "song-0", "instrumental.flac").await.unwrap();
        cache.ensure(&lib, "song-1", "instrumental.flac").await.unwrap();
        assert!(cached(&cache, &lib).contains_key("song-0"));
        assert!(cached(&cache, &lib).contains_key("song-1"));
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn hold_counts_while_cache_is_disabled() {
        let (source, _) = remote().await;
        let lib = library();
        let cache = MediaCache::new(None);
        let early = cache.hold("song-0");
        cache.set_config(config(source, 1));
        let active = cache.hold("song-0");
        drop(early);
        cache.ensure(&lib, "song-0", "instrumental.flac").await.unwrap();
        cache.ensure(&lib, "song-1", "instrumental.flac").await.unwrap();
        cache.age_all(PROTECT_RECENT_MS + 1000.0);
        cache.inner.evict(&lib, "song-1").await;
        assert!(lib.join("song-0/instrumental.flac").exists());
        drop(active);
        cache.inner.evict(&lib, "song-1").await;
        assert!(!lib.join("song-0/instrumental.flac").exists());
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn lowering_cache_size_evicts_immediately() {
        let (source, _) = remote().await;
        let lib = library();
        let cache = MediaCache::new(config(source.clone(), 3));
        for id in ["song-0", "song-1", "song-2"] {
            cache.ensure(&lib, id, "instrumental.flac").await.unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cache.age_all(PROTECT_RECENT_MS + 1000.0);
        cache.set_config(config(source, 1));
        cache.enforce_limit(&lib).await;
        assert!(!lib.join("song-0/instrumental.flac").exists());
        assert!(!lib.join("song-1/instrumental.flac").exists());
        assert!(lib.join("song-2/instrumental.flac").exists());
        assert!(lib.join("song-0/song.json").exists());
        assert_eq!(cached(&cache, &lib).len(), 1);
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn enforcement_skips_a_missing_library_or_marker() {
        let (source, _) = remote().await;
        let lib = library();
        let cache = MediaCache::new(config(source.clone(), 2));
        for id in ["song-0", "song-1", "song-2"] {
            cache.ensure(&lib, id, "instrumental.flac").await.unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cache.age_all(PROTECT_RECENT_MS + 1000.0);
        let index_before = fs::read(lib.join(INDEX_FILE)).unwrap();
        // The drive is disconnected or its marker is missing: do not treat the index as empty or
        // evict files that are only temporarily unreachable.
        fs::remove_file(lib.join(crate::library::MARKER)).unwrap();
        cache.set_config(config(source.clone(), 1));
        cache.enforce_limit(&lib).await;
        for id in ["song-0", "song-1", "song-2"] {
            assert!(lib.join(id).join("instrumental.flac").exists(), "{id} was lost");
        }
        assert_eq!(cached(&cache, &lib).len(), 3);
        assert_eq!(fs::read(lib.join(INDEX_FILE)).unwrap(), index_before);

        // A missing library folder must also leave a fresh cache's index unloaded, not empty.
        let missing = lib.join("not-mounted");
        let fresh = MediaCache::new(config(source.clone(), 1));
        fresh.enforce_limit(&missing).await;
        assert!(!missing.exists());
        assert!(
            fresh.inner.state.lock().unwrap().libraries.get(&missing).is_none_or(|l| !l.loaded)
        );

        // Once the drive and marker are back, enforcement works again.
        fs::write(lib.join(crate::library::MARKER), crate::util::new_id()).unwrap();
        cache.enforce_limit(&lib).await;
        assert_eq!(cached(&cache, &lib).len(), 1);
        assert!(lib.join("song-2/instrumental.flac").exists());
        assert!(!lib.join("song-0/instrumental.flac").exists());
        fs::remove_dir_all(lib).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn failed_delete_keeps_index_entry() {
        use std::os::unix::fs::PermissionsExt;
        let (source, _) = remote().await;
        let lib = library();
        let cache = MediaCache::new(config(source, 2));
        for id in ["song-0", "song-1", "song-2"] {
            cache.ensure(&lib, id, "instrumental.flac").await.unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cache.age_all(PROTECT_RECENT_MS + 1000.0);
        let dir = lib.join("song-0");
        let probe = dir.join("probe");
        fs::write(&probe, b"probe").unwrap();
        let mode = fs::metadata(&dir).unwrap().permissions().mode();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o555)).unwrap();
        if fs::remove_file(&probe).is_ok() {
            // Privileged environments ignore directory permissions.
            fs::set_permissions(&dir, fs::Permissions::from_mode(mode)).unwrap();
            fs::remove_dir_all(lib).unwrap();
            return;
        }
        cache.inner.evict(&lib, "song-2").await;
        assert!(dir.join("instrumental.flac").exists());
        assert!(
            cached(&cache, &lib)
                .get("song-0")
                .is_some_and(|files| files.contains_key("instrumental.flac"))
        );
        let index: serde_json::Value =
            serde_json::from_slice(&fs::read(lib.join(INDEX_FILE)).unwrap()).unwrap();
        assert!(index["files"].get("song-0").is_some());
        fs::set_permissions(&dir, fs::Permissions::from_mode(mode)).unwrap();
        let _ = fs::remove_file(&probe);
        cache.inner.evict(&lib, "song-2").await;
        assert!(!dir.join("instrumental.flac").exists());
        assert!(!cached(&cache, &lib).contains_key("song-0"));
        let index: serde_json::Value =
            serde_json::from_slice(&fs::read(lib.join(INDEX_FILE)).unwrap()).unwrap();
        assert!(index["files"].get("song-0").is_none());
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn keeps_index_state_per_library_and_serializes_saves() {
        let (source, _) = remote().await;
        let lib_a = library();
        let lib_b = library();
        let cache = Arc::new(MediaCache::new(config(source, 2)));
        let ca = cache.clone();
        let la = lib_a.clone();
        let slow =
            tokio::spawn(async move { ca.ensure(&la, "song-0", "slow.flac").await.unwrap() });
        tokio::time::sleep(Duration::from_millis(30)).await;
        cache.ensure(&lib_b, "song-0", "instrumental.flac").await.unwrap();
        slow.await.unwrap();
        let index_a: serde_json::Value =
            serde_json::from_slice(&fs::read(lib_a.join(INDEX_FILE)).unwrap()).unwrap();
        let index_b: serde_json::Value =
            serde_json::from_slice(&fs::read(lib_b.join(INDEX_FILE)).unwrap()).unwrap();
        assert!(index_a["files"]["song-0"].get("slow.flac").is_some());
        assert!(index_a["files"]["song-0"].get("instrumental.flac").is_none());
        assert!(index_b["files"]["song-0"].get("instrumental.flac").is_some());
        assert!(index_b["files"]["song-0"].get("slow.flac").is_none());
        assert!(cached(&cache, &lib_a).contains_key("song-0"));
        assert!(cached(&cache, &lib_b).contains_key("song-0"));

        // Concurrent downloads in one library all end up in the saved index.
        let handles: Vec<_> = ["song-0", "song-1", "song-2"]
            .into_iter()
            .map(|id| {
                let c = cache.clone();
                let l = lib_a.clone();
                tokio::spawn(async move { c.ensure(&l, id, "instrumental.flac").await.unwrap() })
            })
            .collect();
        for h in handles {
            h.await.unwrap();
        }
        let index: serde_json::Value =
            serde_json::from_slice(&fs::read(lib_a.join(INDEX_FILE)).unwrap()).unwrap();
        for id in ["song-0", "song-1", "song-2"] {
            assert!(index["files"][id].get("instrumental.flac").is_some(), "{id}");
        }
        fs::remove_dir_all(lib_a).unwrap();
        fs::remove_dir_all(lib_b).unwrap();
    }

    #[tokio::test]
    async fn rejects_oversized_media_and_metadata() {
        let (source, _) = remote().await;
        let lib = library();
        let cache = MediaCache::new(config(source, 2));
        let err = cache.ensure(&lib, "song-0", "big.flac").await.unwrap_err();
        assert_eq!(err.status(), StatusCode::BAD_GATEWAY);
        assert!(!lib.join("song-0/big.flac").exists());
        assert!(no_part_files(&lib.join("song-0")));
        // Metadata has no size in song.json and is capped separately.
        let huge = lib.join("huge");
        fs::create_dir_all(&huge).unwrap();
        write_song(&huge, "huge", &["instrumental.flac"]);
        fs::remove_file(huge.join("chart.json")).unwrap();
        let err = cache.ensure(&lib, "huge", "chart.json").await.unwrap_err();
        assert_eq!(err.status(), StatusCode::BAD_GATEWAY);
        assert!(!huge.join("chart.json").exists());
        assert!(no_part_files(&huge));
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn covers_are_fetched_but_never_indexed_or_evicted() {
        let (source, hits) = remote().await;
        let lib = library();
        let cache = MediaCache::new(config(source, 1));
        fs::remove_file(lib.join("song-0/cover.jpg")).unwrap();
        let p = cache.ensure(&lib, "song-0", "cover.jpg").await.unwrap();
        assert_eq!(fs::read(&p).unwrap(), b"coverart");
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert!(!cached(&cache, &lib).contains_key("song-0"));
        {
            let g = cache.inner.state.lock().unwrap();
            assert!(!g.libraries.get(&lib).unwrap().last_used.contains_key("song-0"));
        }
        for id in ["song-0", "song-1"] {
            cache.ensure(&lib, id, "instrumental.flac").await.unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cache.age_all(PROTECT_RECENT_MS + 1000.0);
        cache.inner.evict(&lib, "song-1").await;
        assert!(!lib.join("song-0/instrumental.flac").exists());
        assert_eq!(fs::read(&p).unwrap(), b"coverart");
        assert!(!cached(&cache, &lib).contains_key("song-0"));
        // A later cover request finds the local file and does not touch the remote or the LRU.
        let before = hits.load(Ordering::SeqCst);
        cache.ensure(&lib, "song-0", "cover.jpg").await.unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), before);
        {
            let g = cache.inner.state.lock().unwrap();
            assert!(!g.libraries.get(&lib).unwrap().last_used.contains_key("song-0"));
        }
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn cover_entries_in_an_old_index_are_forgotten_not_evicted() {
        let (source, _) = remote().await;
        let lib = library();
        let cover = lib.join("song-0/cover.jpg");
        let stamp = FileStamp::of(&fs::metadata(&cover).unwrap()).unwrap();
        let index = IndexFile {
            files: HashMap::from([(
                "song-0".to_owned(),
                BTreeMap::from([("cover.jpg".to_owned(), stamp)]),
            )]),
        };
        fs::write(lib.join(INDEX_FILE), serde_json::to_vec(&index).unwrap()).unwrap();
        let cache = MediaCache::new(config(source, 1));
        cache.inner.sync_index(&lib).await;
        cache.inner.evict(&lib, "").await;
        assert_eq!(fs::read(&cover).unwrap(), b"metadata");
        assert!(!cached(&cache, &lib).contains_key("song-0"));
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn hold_taken_during_eviction_protects_the_song() {
        let (source, _) = remote().await;
        let lib = library();
        let cache = Arc::new(MediaCache::new(config(source, 1)));
        for id in ["song-0", "song-1", "song-2"] {
            cache.ensure(&lib, id, "instrumental.flac").await.unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cache.age_all(PROTECT_RECENT_MS + 1000.0);
        let held = Arc::new(Mutex::new(None::<MediaCacheHold>));
        {
            let (c, h) = (cache.clone(), held.clone());
            cache.inner.hooks.lock().unwrap().before_evict_delete =
                Some(Arc::new(move |id: &str| {
                    if id == "song-0" && h.lock().unwrap().is_none() {
                        *h.lock().unwrap() = Some(c.hold(id));
                    }
                }));
        }
        cache.inner.evict(&lib, "song-2").await;
        assert!(lib.join("song-0/instrumental.flac").exists());
        assert!(!lib.join("song-1/instrumental.flac").exists());
        assert!(cached(&cache, &lib).contains_key("song-0"));

        cache.inner.hooks.lock().unwrap().before_evict_delete = None;
        *held.lock().unwrap() = None;
        cache.inner.evict(&lib, "song-2").await;
        assert!(!lib.join("song-0/instrumental.flac").exists());
        assert!(!cached(&cache, &lib).contains_key("song-0"));
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn touch_during_eviction_keeps_the_song_recent() {
        let (source, _) = remote().await;
        let lib = library();
        let cache = Arc::new(MediaCache::new(config(source, 1)));
        for id in ["song-0", "song-1", "song-2"] {
            cache.ensure(&lib, id, "instrumental.flac").await.unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cache.age_all(PROTECT_RECENT_MS + 1000.0);
        {
            let c = cache.clone();
            cache.inner.hooks.lock().unwrap().before_evict_delete =
                Some(Arc::new(move |id: &str| {
                    if id == "song-0" {
                        c.touch(id);
                    }
                }));
        }
        cache.inner.evict(&lib, "song-2").await;
        assert!(lib.join("song-0/instrumental.flac").exists());
        assert!(!lib.join("song-1/instrumental.flac").exists());
        cache.inner.hooks.lock().unwrap().before_evict_delete = None;
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn download_does_not_replace_a_file_created_during_download() {
        let (source, hits) = remote().await;
        let lib = library();
        let cache = Arc::new(MediaCache::new(config(source, 2)));
        let written = Arc::new(Mutex::new(false));
        {
            let w = written.clone();
            cache.inner.hooks.lock().unwrap().before_install =
                Some(Arc::new(move |target: &Path| {
                    if target.file_name().and_then(|n| n.to_str()) == Some("slow.flac") {
                        fs::write(target, b"local-while-downloading").unwrap();
                        *w.lock().unwrap() = true;
                    }
                }));
        }
        let p = cache.ensure(&lib, "song-0", "slow.flac").await.unwrap();
        assert!(*written.lock().unwrap());
        assert_eq!(fs::read(&p).unwrap(), b"local-while-downloading");
        assert!(no_part_files(&lib.join("song-0")));
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        cache.inner.hooks.lock().unwrap().before_install = None;
        fs::remove_dir_all(lib).unwrap();
    }

    #[tokio::test]
    async fn installs_with_a_copy_when_hard_links_are_unavailable() {
        let (source, hits) = remote().await;
        let lib = library();
        let cache = Arc::new(MediaCache::new(config(source, 2)));
        cache.inner.hooks.lock().unwrap().hard_link = Some(Arc::new(|_, _| {
            Err(std::io::Error::new(std::io::ErrorKind::Unsupported, "no hard links"))
        }));
        let p = cache.ensure(&lib, "song-0", "instrumental.flac").await.unwrap();
        assert_eq!(fs::read(&p).unwrap(), b"song-0/instrumental.flac");
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert!(no_part_files(&lib.join("song-0")));
        assert!(cached(&cache, &lib).contains_key("song-0"));

        // The copy fallback must still refuse to replace a local file created while downloading.
        let written = Arc::new(Mutex::new(false));
        {
            let w = written.clone();
            cache.inner.hooks.lock().unwrap().before_install =
                Some(Arc::new(move |target: &Path| {
                    if target.file_name().and_then(|n| n.to_str()) == Some("slow.flac") {
                        fs::write(target, b"local-while-downloading").unwrap();
                        *w.lock().unwrap() = true;
                    }
                }));
        }
        let p = cache.ensure(&lib, "song-0", "slow.flac").await.unwrap();
        assert!(*written.lock().unwrap());
        assert_eq!(fs::read(&p).unwrap(), b"local-while-downloading");
        assert!(no_part_files(&lib.join("song-0")));
        cache.inner.hooks.lock().unwrap().before_install = None;
        cache.inner.hooks.lock().unwrap().hard_link = None;
        fs::remove_dir_all(lib).unwrap();
    }
}
