//! Metadata prefetch and two-way WebDAV sync.
//!
//! Metadata (`song.json`, `chart.json`, `f0.json`) is compared by content and timestamps and moved
//! in the appropriate direction. Local media referenced by `song.json` is uploaded when missing
//! from the remote. Everything that reads or writes files runs either on async I/O or on the
//! blocking pool, and songs are processed with bounded concurrency so a large library cannot
//! stall the event loop.
use crate::{
    error::{ApiResult, AppError},
    library,
    remote_storage::{
        MAX_METADATA_BYTES, RemoteEntry, RemoteStorageConfig, StorageAdapter, StorageCapabilities,
        active_config, adapter_with_client, client,
    },
    state::{App, AppState},
    util::{is_id, now_ms, write_atomic},
};
use futures_util::stream::{self, StreamExt};
use kara_core::{Chart, F0Track, RemoteStorageMode, Song};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::UNIX_EPOCH,
};

/// How many songs are synced at once.
const CONCURRENCY: usize = 4;
/// Files compared as metadata in both directions.
const METADATA_FILES: [&str; 3] = ["song.json", "chart.json", "f0.json"];
/// A small tolerance for comparing timestamps that may have second precision on the server.
const MTIME_TOLERANCE_MS: f64 = 2000.0;
/// With no saved baseline, a difference smaller than this is considered ambiguous.
const NEWER_TOLERANCE_MS: f64 = 100.0;
const MANIFEST_FILE: &str = ".remote-sync.json";

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
struct LocalStamp {
    bytes: u64,
    modified_ns: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
struct RemoteStamp {
    bytes: Option<u64>,
    modified_ms: Option<f64>,
    etag: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Baseline {
    local: LocalStamp,
    remote: RemoteStamp,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Manifest {
    #[serde(default)]
    files: BTreeMap<String, BTreeMap<String, Baseline>>,
}

impl Manifest {
    fn load(lib: &Path) -> Self {
        let path = lib.join(MANIFEST_FILE);
        match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_else(|e| {
                tracing::warn!("remote sync manifest is damaged, starting fresh: {e}");
                Manifest::default()
            }),
            Err(_) => Manifest::default(),
        }
    }
    fn save(&self, lib: &Path) -> ApiResult<()> {
        let bytes = serde_json::to_vec_pretty(self)?;
        write_atomic(&lib.join(MANIFEST_FILE), &bytes)?;
        Ok(())
    }
}

/// Per-song outcome included in reports.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct SongSyncResult {
    pub song_id: String,
    pub downloaded: Vec<String>,
    pub uploaded: Vec<String>,
    pub skipped: Vec<String>,
    pub conflicts: Vec<String>,
    pub errors: Vec<String>,
}

impl SongSyncResult {
    fn new(song_id: String) -> Self {
        Self { song_id, ..Default::default() }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FileConflict {
    pub song_id: String,
    pub file: String,
    pub reason: String,
    pub local_bytes: Option<u64>,
    pub remote_bytes: Option<u64>,
    pub local_modified_ms: Option<f64>,
    pub remote_modified_ms: Option<f64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FileError {
    pub song_id: Option<String>,
    pub file: Option<String>,
    pub message: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct SyncCounts {
    pub songs: u32,
    pub downloaded: u32,
    pub uploaded: u32,
    pub skipped: u32,
    pub conflicts: u32,
    pub errors: u32,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct SyncReport {
    /// `prefetch`, `sync` or `upload`.
    pub kind: String,
    pub started_at: f64,
    pub finished_at: f64,
    pub songs: Vec<SongSyncResult>,
    pub conflicts: Vec<FileConflict>,
    pub errors: Vec<FileError>,
    pub counts: SyncCounts,
}

/// Cached capability probe and last sync report, shown by the settings page.
#[derive(Default)]
pub struct SyncState {
    capabilities: Mutex<Option<StorageCapabilities>>,
    last: Mutex<Option<SyncReport>>,
    running: tokio::sync::Mutex<()>,
}
impl SyncState {
    pub fn capabilities(&self) -> Option<StorageCapabilities> {
        self.capabilities.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
    pub fn set_capabilities(&self, caps: StorageCapabilities) {
        *self.capabilities.lock().unwrap_or_else(|e| e.into_inner()) = Some(caps);
    }
    pub fn last(&self) -> Option<SyncReport> {
        self.last.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
    pub fn set_last(&self, report: SyncReport) {
        *self.last.lock().unwrap_or_else(|e| e.into_inner()) = Some(report);
    }
    pub fn reset(&self) {
        *self.capabilities.lock().unwrap_or_else(|e| e.into_inner()) = None;
        *self.last.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }
    async fn run_guard(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.running.lock().await
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StorageStatus {
    pub configured: bool,
    pub enabled: bool,
    pub mode: RemoteStorageMode,
    pub url: String,
    pub capabilities: Option<StorageCapabilities>,
    pub last_sync: Option<SyncReport>,
}

fn current_config(app: &App) -> Option<RemoteStorageConfig> {
    active_config(&app.settings().remote_storage, app.cfg.media_cache.clone())
}

pub fn status(app: &App) -> StorageStatus {
    let settings = app.settings();
    let cfg = active_config(&settings.remote_storage, app.cfg.media_cache.clone());
    StorageStatus {
        configured: cfg.is_some(),
        enabled: settings.remote_storage.enabled,
        mode: cfg.as_ref().map_or(settings.remote_storage.mode, |c| c.mode),
        url: cfg
            .as_ref()
            .map(|c| c.url.clone())
            .unwrap_or_else(|| settings.remote_storage.url.trim().trim_end_matches('/').to_owned()),
        capabilities: app.storage_sync.capabilities(),
        last_sync: app.storage_sync.last(),
    }
}

/// Probe the active storage and cache the capability result.
pub async fn probe(app: &App) -> ApiResult<StorageCapabilities> {
    let cfg =
        current_config(app).ok_or_else(|| AppError::invalid("remote storage is not configured"))?;
    let adapter = adapter_with_client(&cfg, client());
    let caps = adapter.probe().await;
    app.storage_sync.set_capabilities(caps.clone());
    Ok(caps)
}

fn require_readable(app: &App) -> ApiResult<(RemoteStorageConfig, Arc<dyn StorageAdapter>)> {
    let cfg =
        current_config(app).ok_or_else(|| AppError::invalid("remote storage is not configured"))?;
    let adapter = adapter_with_client(&cfg, client());
    Ok((cfg, adapter))
}

async fn require_writable(app: &App) -> ApiResult<Arc<dyn StorageAdapter>> {
    let (cfg, adapter) = require_readable(app)?;
    if cfg.mode != RemoteStorageMode::Webdav {
        return Err(AppError::forbidden("remote storage is read-only in HTTP mode"));
    }
    let caps = adapter.probe().await;
    app.storage_sync.set_capabilities(caps.clone());
    if !caps.writable {
        return Err(AppError::forbidden(
            caps.error.unwrap_or_else(|| "remote storage is not writable".into()),
        ));
    }
    Ok(adapter)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    Prefetch,
    Sync,
    UploadOnly,
}
impl Mode {
    fn uploads(self) -> bool {
        matches!(self, Mode::Sync | Mode::UploadOnly)
    }
    fn downloads(self) -> bool {
        matches!(self, Mode::Prefetch | Mode::Sync)
    }
}

#[derive(Default)]
struct SongOutcome {
    result: SongSyncResult,
    conflict_details: Vec<FileConflict>,
    errors: Vec<FileError>,
    updates: BTreeMap<String, Baseline>,
}
impl SongOutcome {
    fn new(song_id: String) -> Self {
        Self { result: SongSyncResult::new(song_id), ..Default::default() }
    }
    fn conflict(
        &mut self,
        file: &str,
        reason: impl Into<String>,
        local: Option<LocalStamp>,
        remote: Option<&RemoteEntry>,
    ) {
        let reason = reason.into();
        self.result.conflicts.push(file.to_owned());
        let detail = FileConflict {
            song_id: self.result.song_id.clone(),
            file: file.to_owned(),
            reason,
            local_bytes: local.as_ref().map(|s| s.bytes),
            remote_bytes: remote.and_then(|r| r.bytes),
            local_modified_ms: local.as_ref().map(|s| s.modified_ns as f64 / 1_000_000.0),
            remote_modified_ms: remote.and_then(|r| r.modified_ms),
        };
        self.conflict_details.push(detail);
    }
    fn error(&mut self, file: Option<&str>, message: impl Into<String>) {
        let message = message.into();
        let line = match file {
            Some(f) => format!("{f}: {message}"),
            None => message.clone(),
        };
        self.result.errors.push(line);
        self.errors.push(FileError {
            song_id: Some(self.result.song_id.clone()),
            file: file.map(str::to_owned),
            message,
        });
    }
}

fn local_stamp_from_meta(meta: &fs::Metadata) -> Option<LocalStamp> {
    if !meta.is_file() {
        return None;
    }
    let modified = meta.modified().ok()?.duration_since(UNIX_EPOCH).ok()?;
    Some(LocalStamp {
        bytes: meta.len(),
        modified_ns: modified.as_nanos().min(u64::MAX as u128) as u64,
    })
}

async fn local_stamp(path: &Path) -> Option<LocalStamp> {
    let meta = tokio::fs::metadata(path).await.ok()?;
    local_stamp_from_meta(&meta)
}

fn remote_stamp(entry: &RemoteEntry) -> RemoteStamp {
    RemoteStamp { bytes: entry.bytes, modified_ms: entry.modified_ms, etag: entry.etag.clone() }
}

fn remote_same(base: &RemoteStamp, cur: &RemoteStamp) -> bool {
    let bytes_same = match (base.bytes, cur.bytes) {
        (Some(a), Some(b)) => a == b,
        _ => true,
    };
    let etag_same = match (&base.etag, &cur.etag) {
        (Some(a), Some(b)) => a == b,
        _ => true,
    };
    let time_same = match (base.modified_ms, cur.modified_ms) {
        (Some(a), Some(b)) => (a - b).abs() <= MTIME_TOLERANCE_MS,
        _ => true,
    };
    bytes_same && etag_same && time_same
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 100
        && !name.starts_with('.')
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
}

fn validate_metadata(name: &str, bytes: &[u8], id: &str) -> bool {
    match name {
        "song.json" => serde_json::from_slice::<Song>(bytes).is_ok_and(|s| s.id == id),
        "chart.json" => serde_json::from_slice::<Chart>(bytes).is_ok(),
        "f0.json" => serde_json::from_slice::<F0Track>(bytes).is_ok(),
        _ => true,
    }
}

async fn local_song_ids(lib: &Path) -> Vec<String> {
    let lib = lib.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let mut ids: Vec<String> = fs::read_dir(&lib)
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                if !is_id(&name) || !e.file_type().is_ok_and(|t| t.is_dir()) {
                    return None;
                }
                e.path().join("song.json").is_file().then_some(name)
            })
            .collect();
        ids.sort();
        ids
    })
    .await
    .unwrap_or_default()
}

async fn remote_song_ids(adapter: &Arc<dyn StorageAdapter>) -> Vec<String> {
    match adapter.list("").await {
        Ok(entries) => {
            let mut ids: Vec<String> = entries
                .into_iter()
                .filter(|e| e.is_dir && is_id(&e.name))
                .map(|e| e.name)
                .collect();
            ids.sort();
            ids.dedup();
            ids
        }
        Err(e) => {
            tracing::debug!("remote storage listing is unavailable: {e}");
            vec![]
        }
    }
}

async fn remote_file(
    adapter: &Arc<dyn StorageAdapter>,
    listed: &BTreeMap<String, RemoteEntry>,
    id: &str,
    name: &str,
) -> ApiResult<Option<RemoteEntry>> {
    if let Some(e) = listed.get(name) {
        return Ok(Some(e.clone()));
    }
    adapter.stat(&format!("{id}/{name}")).await
}

async fn ensure_remote_dir(
    adapter: &Arc<dyn StorageAdapter>,
    id: &str,
    ready: &mut bool,
) -> ApiResult<()> {
    if !*ready {
        adapter.mkcol(id).await?;
        *ready = true;
    }
    Ok(())
}

async fn download_metadata(
    adapter: &Arc<dyn StorageAdapter>,
    lib: &Path,
    outcome: &mut SongOutcome,
    id: &str,
    name: &str,
    remote: &RemoteEntry,
) -> ApiResult<Option<LocalStamp>> {
    let path = format!("{id}/{name}");
    let Some(bytes) = adapter.get_bytes(&path, MAX_METADATA_BYTES).await? else {
        return Ok(None);
    };
    let dir = lib.join(id);
    let file = dir.join(name);
    let name_owned = name.to_owned();
    let id_owned = id.to_owned();
    let bytes_clone = bytes.clone();
    let file_for_write = file.clone();
    tokio::task::spawn_blocking(move || -> ApiResult<()> {
        if !validate_metadata(&name_owned, &bytes_clone, &id_owned) {
            return Err(AppError::new(
                kara_core::ErrorCode::SourceUnavailable,
                "remote storage returned invalid metadata",
            ));
        }
        fs::create_dir_all(&dir).map_err(AppError::internal)?;
        write_atomic(&file_for_write, &bytes_clone).map_err(AppError::internal)?;
        Ok(())
    })
    .await
    .map_err(AppError::internal)??;
    let stamp = local_stamp(&file).await;
    if let Some(local) = stamp.clone() {
        outcome.updates.insert(name.to_owned(), Baseline { local, remote: remote_stamp(remote) });
    }
    outcome.result.downloaded.push(name.to_owned());
    Ok(stamp)
}

async fn upload_metadata(
    adapter: &Arc<dyn StorageAdapter>,
    lib: &Path,
    outcome: &mut SongOutcome,
    id: &str,
    name: &str,
    dir_ready: &mut bool,
) -> ApiResult<()> {
    let file = lib.join(id).join(name);
    let local = local_stamp(&file).await.ok_or_else(|| AppError::not_found("file"))?;
    if local.bytes > MAX_METADATA_BYTES {
        return Err(AppError::new(
            kara_core::ErrorCode::SourceUnavailable,
            "local metadata is too large to upload",
        ));
    }
    let bytes = tokio::fs::read(&file).await.map_err(AppError::internal)?;
    ensure_remote_dir(adapter, id, dir_ready).await?;
    adapter.put_bytes(&format!("{id}/{name}"), bytes).await?;
    let remote = adapter.stat(&format!("{id}/{name}")).await?.unwrap_or_else(|| RemoteEntry {
        name: name.to_owned(),
        path: format!("{id}/{name}"),
        is_dir: false,
        bytes: Some(local.bytes),
        modified_ms: Some(local.modified_ns as f64 / 1_000_000.0),
        etag: None,
    });
    outcome.updates.insert(name.to_owned(), Baseline { local, remote: remote_stamp(&remote) });
    outcome.result.uploaded.push(name.to_owned());
    Ok(())
}

async fn process_song(
    app: Arc<App>,
    adapter: Arc<dyn StorageAdapter>,
    lib: PathBuf,
    id: String,
    mode: Mode,
    baseline: BTreeMap<String, Baseline>,
) -> SongOutcome {
    let mut outcome = SongOutcome::new(id.clone());
    let dir = lib.join(&id);
    let listed_map = match adapter.list(&id).await {
        Ok(entries) => entries
            .into_iter()
            .filter(|e| !e.is_dir && valid_name(&e.name))
            .map(|e| (e.name.clone(), e))
            .collect::<BTreeMap<_, _>>(),
        Err(e) => {
            tracing::debug!("remote listing for {id}: {e}");
            BTreeMap::new()
        }
    };
    let mut dir_ready = false;
    let mut downloaded_song = false;

    for name in METADATA_FILES {
        let local_path = dir.join(name);
        let local = local_stamp(&local_path).await;
        let remote = match remote_file(&adapter, &listed_map, &id, name).await {
            Ok(r) => r,
            Err(e) => {
                outcome.error(Some(name), format!("could not inspect the remote file: {e}"));
                continue;
            }
        };
        let path = format!("{id}/{name}");

        match (local, remote) {
            (Some(local), None) => {
                // Local file is missing remotely.
                if mode.uploads() {
                    if let Err(e) =
                        upload_metadata(&adapter, &lib, &mut outcome, &id, name, &mut dir_ready)
                            .await
                    {
                        outcome.error(Some(name), format!("upload failed: {e}"));
                    }
                } else {
                    outcome.result.skipped.push(name.to_owned());
                }
                let _ = local;
            }
            (None, Some(remote)) => {
                // Remote file is missing locally.
                if mode.downloads() {
                    match download_metadata(&adapter, &lib, &mut outcome, &id, name, &remote).await
                    {
                        Ok(Some(_)) => {
                            if name == "song.json" {
                                downloaded_song = true;
                            }
                        }
                        Ok(None) => outcome.result.skipped.push(name.to_owned()),
                        Err(e) => outcome.error(Some(name), format!("download failed: {e}")),
                    }
                } else {
                    outcome.result.skipped.push(name.to_owned());
                }
            }
            (Some(local), Some(remote)) => {
                if mode == Mode::UploadOnly {
                    outcome.result.skipped.push(name.to_owned());
                    continue;
                }
                let remote_cur = remote_stamp(&remote);
                let base = baseline.get(name).cloned();
                let (mut local_changed, mut remote_changed) = (false, false);
                if let Some(base) = &base {
                    local_changed = base.local != local;
                    remote_changed = !remote_same(&base.remote, &remote_cur);
                }
                if let Some(base) = &base
                    && !local_changed
                    && !remote_changed
                {
                    outcome.result.skipped.push(name.to_owned());
                    let _ = base;
                    continue;
                }

                // Verify content before deciding anything that could overwrite a file.
                let remote_bytes = match adapter.get_bytes(&path, MAX_METADATA_BYTES).await {
                    Ok(Some(b)) => Some(b),
                    Ok(None) => None,
                    Err(e) => {
                        outcome.error(Some(name), format!("could not read the remote file: {e}"));
                        continue;
                    }
                };
                if remote_bytes.is_none() {
                    // The file disappeared between listing and fetching.
                    if mode.uploads() {
                        if let Err(e) =
                            upload_metadata(&adapter, &lib, &mut outcome, &id, name, &mut dir_ready)
                                .await
                        {
                            outcome.error(Some(name), format!("upload failed: {e}"));
                        }
                    } else {
                        outcome.result.skipped.push(name.to_owned());
                    }
                    continue;
                }
                let remote_bytes = remote_bytes.unwrap();
                let local_bytes = match tokio::fs::read(&local_path).await {
                    Ok(b) => b,
                    Err(e) => {
                        outcome.error(Some(name), format!("could not read the local file: {e}"));
                        continue;
                    }
                };
                let same = local_bytes == remote_bytes;
                if same {
                    outcome.result.skipped.push(name.to_owned());
                    outcome.updates.insert(name.to_owned(), Baseline { local, remote: remote_cur });
                    continue;
                }

                let should_download;
                let should_upload;
                if base.is_some() {
                    if local_changed && remote_changed {
                        outcome.conflict(
                            name,
                            "both local and remote changed since the last sync",
                            Some(local),
                            Some(&remote),
                        );
                        continue;
                    } else if local_changed {
                        should_download = false;
                        should_upload = true;
                    } else if remote_changed {
                        should_download = true;
                        should_upload = false;
                    } else {
                        // Neither stamp changed but content differs: safe to report a conflict.
                        outcome.conflict(
                            name,
                            "local and remote content differ",
                            Some(local),
                            Some(&remote),
                        );
                        continue;
                    }
                } else {
                    // No saved baseline: determine direction from timestamps, using size and
                    // revision information already obtained above.
                    let local_ms = local.modified_ns as f64 / 1_000_000.0;
                    match remote.modified_ms {
                        Some(remote_ms) => {
                            if remote_ms > local_ms + NEWER_TOLERANCE_MS {
                                should_download = mode.downloads();
                                should_upload = !mode.downloads() && false;
                                if !mode.downloads() {
                                    outcome.result.skipped.push(name.to_owned());
                                    continue;
                                }
                            } else if local_ms > remote_ms + NEWER_TOLERANCE_MS {
                                if mode.uploads() {
                                    should_upload = true;
                                    should_download = false;
                                } else {
                                    outcome.result.skipped.push(name.to_owned());
                                    continue;
                                }
                            } else {
                                outcome.conflict(
                                    name,
                                    "local and remote metadata differ and timestamps are too close to decide which is newer",
                                    Some(local),
                                    Some(&remote),
                                );
                                continue;
                            }
                        }
                        None => {
                            outcome.conflict(
                                name,
                                "local and remote metadata differ and the remote timestamp is unknown",
                                Some(local),
                                Some(&remote),
                            );
                            continue;
                        }
                    }
                }

                if should_download {
                    match download_metadata(&adapter, &lib, &mut outcome, &id, name, &remote).await
                    {
                        Ok(Some(_)) => {
                            if name == "song.json" {
                                downloaded_song = true;
                            }
                        }
                        Ok(None) => outcome.result.skipped.push(name.to_owned()),
                        Err(e) => outcome.error(Some(name), format!("download failed: {e}")),
                    }
                } else if should_upload {
                    if let Err(e) =
                        upload_metadata(&adapter, &lib, &mut outcome, &id, name, &mut dir_ready)
                            .await
                    {
                        outcome.error(Some(name), format!("upload failed: {e}"));
                    }
                } else {
                    outcome.result.skipped.push(name.to_owned());
                }
            }
            (None, None) => {
                // Neither side has this metadata file.
            }
        }
    }

    if mode.uploads() {
        let song_path = dir.join("song.json");
        let song = {
            let song_path = song_path.clone();
            tokio::task::spawn_blocking(move || library::read_json::<Song>(&song_path))
                .await
                .map_err(AppError::internal)
                .and_then(|r| r)
        };
        let song = match song {
            Ok(v) => v,
            Err(e) => {
                if !downloaded_song {
                    outcome.error(Some("song.json"), format!("could not read song.json: {e}"));
                }
                None
            }
        };
        if let Some(song) = song {
            let mut names = BTreeSet::new();
            for a in song.stems.values().chain(song.video.iter()).chain(song.cover.iter()) {
                if valid_name(&a.path) {
                    names.insert(a.path.clone());
                }
            }
            for name in names {
                let local_path = dir.join(&name);
                if !tokio::fs::metadata(&local_path).await.is_ok_and(|m| m.is_file()) {
                    continue;
                }
                let remote = match remote_file(&adapter, &listed_map, &id, &name).await {
                    Ok(r) => r,
                    Err(e) => {
                        outcome
                            .error(Some(&name), format!("could not inspect the remote file: {e}"));
                        continue;
                    }
                };
                if remote.is_some() {
                    outcome.result.skipped.push(name);
                    continue;
                }
                if let Err(e) = ensure_remote_dir(&adapter, &id, &mut dir_ready).await {
                    outcome.error(Some(&name), format!("could not create the remote folder: {e}"));
                    continue;
                }
                match adapter.put_file(&format!("{id}/{name}"), &local_path).await {
                    Ok(()) => outcome.result.uploaded.push(name),
                    Err(e) => outcome.error(Some(&name), format!("upload failed: {e}")),
                }
            }
        }
    }

    if downloaded_song {
        if let Err(e) = library::reindex(&app.db, &lib, &id).await {
            outcome.error(Some("song.json"), format!("could not update the library index: {e}"));
        }
    }
    outcome
}

async fn run(
    app: &AppState,
    mode: Mode,
    kind: &str,
    extra_ids: Option<Vec<String>>,
) -> ApiResult<SyncReport> {
    let _guard = app.storage_sync.run_guard().await;
    let started = now_ms();
    let (cfg, adapter) = if mode == Mode::Prefetch {
        require_readable(app)?
    } else {
        let adapter = require_writable(app).await?;
        let cfg = current_config(app)
            .ok_or_else(|| AppError::invalid("remote storage is not configured"))?;
        (cfg, adapter)
    };
    let _ = cfg;
    let lib = app.library();
    if !lib.is_dir() {
        return Err(AppError::invalid("library folder is not available"));
    }

    let mut song_ids: BTreeSet<String> = local_song_ids(&lib).await.into_iter().collect();
    if let Some(extra) = extra_ids {
        song_ids.extend(extra.into_iter().filter(|id| is_id(id)));
    }
    if mode != Mode::UploadOnly {
        song_ids.extend(remote_song_ids(&adapter).await);
    }

    let mut manifest = {
        let lib = lib.clone();
        tokio::task::spawn_blocking(move || Manifest::load(&lib))
            .await
            .map_err(AppError::internal)?
    };

    let jobs: Vec<(String, BTreeMap<String, Baseline>)> = song_ids
        .into_iter()
        .map(|id| {
            let base = manifest.files.get(&id).cloned().unwrap_or_default();
            (id, base)
        })
        .collect();

    let outcomes: Vec<SongOutcome> = stream::iter(jobs.into_iter().map(|(id, base)| {
        let app = app.clone();
        let adapter = adapter.clone();
        let lib = lib.clone();
        async move { process_song(app, adapter, lib, id, mode, base).await }
    }))
    .buffer_unordered(CONCURRENCY)
    .collect()
    .await;

    let mut outcomes_sorted = outcomes;
    outcomes_sorted.sort_by(|a, b| a.result.song_id.cmp(&b.result.song_id));

    let mut report = SyncReport {
        kind: kind.to_owned(),
        started_at: started,
        finished_at: now_ms(),
        ..Default::default()
    };
    let mut manifest_changed = false;
    for outcome in outcomes_sorted {
        let id = outcome.result.song_id.clone();
        if !outcome.updates.is_empty() {
            manifest_changed = true;
        }
        if !outcome.updates.is_empty() {
            let entry = manifest.files.entry(id.clone()).or_default();
            for (name, base) in outcome.updates {
                entry.insert(name, base);
            }
        }
        report.conflicts.extend(outcome.conflict_details);
        report.errors.extend(outcome.errors);
        report.songs.push(outcome.result);
    }
    report.songs.sort_by(|a, b| a.song_id.cmp(&b.song_id));
    report.conflicts.sort_by(|a, b| a.song_id.cmp(&b.song_id).then_with(|| a.file.cmp(&b.file)));
    report.errors.sort_by(|a, b| {
        a.song_id
            .cmp(&b.song_id)
            .then_with(|| a.file.cmp(&b.file))
            .then_with(|| a.message.cmp(&b.message))
    });
    report.counts = SyncCounts {
        songs: report.songs.len() as u32,
        downloaded: report.songs.iter().map(|s| s.downloaded.len() as u32).sum(),
        uploaded: report.songs.iter().map(|s| s.uploaded.len() as u32).sum(),
        skipped: report.songs.iter().map(|s| s.skipped.len() as u32).sum(),
        conflicts: report.songs.iter().map(|s| s.conflicts.len() as u32).sum(),
        errors: report.songs.iter().map(|s| s.errors.len() as u32).sum(),
    };
    report.finished_at = now_ms();
    if manifest_changed {
        let manifest_clone = manifest.clone();
        let lib_clone = lib.clone();
        if let Err(e) = tokio::task::spawn_blocking(move || manifest_clone.save(&lib_clone))
            .await
            .map_err(AppError::internal)
            .and_then(|r| r)
        {
            tracing::warn!("save remote sync manifest: {e}");
        }
    }
    app.storage_sync.set_last(report.clone());
    Ok(report)
}

/// Download missing or newer metadata into the local library folder.
pub async fn prefetch(app: &AppState) -> ApiResult<SyncReport> {
    run(app, Mode::Prefetch, "prefetch", None).await
}

/// Two-way sync: metadata in both directions and upload local media missing on the remote.
pub async fn sync(app: &AppState) -> ApiResult<SyncReport> {
    run(app, Mode::Sync, "sync", None).await
}

/// Upload local metadata and media files that are missing on the remote, without downloading.
pub async fn upload_missing(app: &AppState) -> ApiResult<SyncReport> {
    run(app, Mode::UploadOnly, "upload", None).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(bytes: &[u8]) -> (LocalStamp, RemoteStamp) {
        (
            LocalStamp { bytes: bytes.len() as u64, modified_ns: 1_000_000_000 },
            RemoteStamp {
                bytes: Some(bytes.len() as u64),
                modified_ms: Some(1000.0),
                etag: Some("e".into()),
            },
        )
    }

    #[test]
    fn manifest_round_trips_and_detects_changes() {
        let lib = std::env::temp_dir().join(format!("kara-sync-{}", crate::util::new_id()));
        fs::create_dir_all(&lib).unwrap();
        let manifest = Manifest {
            files: BTreeMap::from([(
                "song-0".to_owned(),
                BTreeMap::from([(
                    "chart.json".to_owned(),
                    Baseline { local: meta(b"a").0, remote: meta(b"a").1 },
                )]),
            )]),
        };
        manifest.save(&lib).unwrap();
        let loaded = Manifest::load(&lib);
        assert_eq!(loaded.files["song-0"]["chart.json"].local.bytes, 1);
        let base = &loaded.files["song-0"]["chart.json"];
        let cur = remote_stamp(&RemoteEntry {
            name: "chart.json".into(),
            path: "song-0/chart.json".into(),
            is_dir: false,
            bytes: Some(1),
            modified_ms: Some(1000.0),
            etag: Some("e".into()),
        });
        assert!(remote_same(&base.remote, &cur));
        let changed = remote_stamp(&RemoteEntry {
            name: "chart.json".into(),
            path: "song-0/chart.json".into(),
            is_dir: false,
            bytes: Some(2),
            modified_ms: Some(1000.0),
            etag: Some("e".into()),
        });
        assert!(!remote_same(&base.remote, &changed));
        fs::remove_dir_all(lib).unwrap();
    }

    #[test]
    fn validates_song_chart_and_f0_metadata() {
        let song = serde_json::json!({
            "id": "song-0", "title": "t", "title_reading": null, "artist": "", "artist_reading": null,
            "album": null, "year": null, "lang": "ja", "duration_ms": 1000, "bpm": null,
            "musical_key": null, "tags": [], "source": {"platform": "youtube", "url": null, "external_id": "x", "uploader": null},
            "stems": {}, "video": null, "cover": null, "color": null, "preview_ms": 0, "sections": [],
            "range": {"low": 55.0, "high": 74.0, "p10": 58.0, "p90": 70.0}, "difficulty": 3.0,
            "parts": 1, "readiness": {"playable": true, "stems": true, "lyrics": true, "timing": true, "melody": true, "video": false},
            "quality": {"lyrics": 1.0, "timing": 1.0, "melody": 1.0, "origin": "user", "needs_review": false, "conflicts": 0},
            "added_at": 0.0, "added_by": null, "play_count": 0, "last_played_at": null
        });
        let song: Song = serde_json::from_value(song).unwrap();
        let bytes = serde_json::to_vec(&song).unwrap();
        assert!(validate_metadata("song.json", &bytes, "song-0"));
        assert!(!validate_metadata("song.json", &bytes, "song-1"));
        assert!(!validate_metadata("chart.json", b"{}", "song-0"));
    }
}
