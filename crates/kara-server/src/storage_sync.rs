//! Metadata prefetch and two-way WebDAV sync.
//!
//! Metadata (`song.json`, `chart.json`, `f0.json`) is compared by content and timestamps and moved
//! in the appropriate direction. Local media referenced by `song.json` is uploaded when missing
//! from the remote. Everything that reads or writes files runs either on async I/O or on the
//! blocking pool, and songs are processed with bounded concurrency so a large library cannot
//! stall the event loop.
use crate::{
    config::MediaCacheConfig,
    error::{ApiResult, AppError},
    library,
    remote_storage::{
        MAX_METADATA_BYTES, PutCondition, RemoteEntry, RemoteStorageConfig, StorageAdapter,
        StorageCapabilities, active_config, adapter_with_client, client, redact_url,
    },
    state::{App, AppState},
    util::{is_id, now_ms, write_atomic},
};
use futures_util::stream::{self, StreamExt};
use kara_core::{Chart, ErrorCode, F0Track, RemoteStorageMode, RemoteStorageSettings, Song};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::UNIX_EPOCH,
};
use tokio_util::sync::CancellationToken;

/// How many songs are synced at once.
const CONCURRENCY: usize = 4;
/// Files compared as metadata in both directions.
const METADATA_FILES: [&str; 3] = ["song.json", "chart.json", "f0.json"];
/// A small tolerance for comparing timestamps that may have second precision on the server.
const MTIME_TOLERANCE_MS: f64 = 2000.0;
pub(crate) const MANIFEST_FILE: &str = ".remote-sync.json";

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
    /// Normalized URL of the remote these baselines were recorded against. A manifest that
    /// belongs to another remote is discarded instead of being applied to the new one.
    #[serde(default)]
    remote: Option<String>,
    #[serde(default)]
    files: BTreeMap<String, BTreeMap<String, Baseline>>,
}

impl Manifest {
    fn load(lib: &Path, remote: &str) -> Self {
        let path = lib.join(MANIFEST_FILE);
        let mut manifest: Manifest = match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_else(|e| {
                tracing::warn!("remote sync manifest is damaged, starting fresh: {e}");
                Manifest::default()
            }),
            Err(_) => Manifest::default(),
        };
        if manifest.remote.as_deref() != Some(remote) {
            if manifest.remote.is_some() || !manifest.files.is_empty() {
                tracing::info!("remote storage changed, discarding sync baselines");
            }
            manifest = Manifest { remote: Some(remote.to_owned()), files: BTreeMap::new() };
            if let Err(e) = manifest.save(lib) {
                tracing::warn!("reset remote sync manifest: {e}");
            }
        }
        manifest
    }
    fn save(&self, lib: &Path) -> ApiResult<()> {
        let bytes = serde_json::to_vec_pretty(self)?;
        write_atomic(&lib.join(MANIFEST_FILE), &bytes)?;
        Ok(())
    }
}

/// Stable identity of a remote for baseline bookkeeping: normalized URL without the password,
/// query or fragment, with the scheme and host case-folded and default port dropped. The user
/// name is part of the identity because many WebDAV servers expose a different root per user.
fn remote_identity(cfg: &RemoteStorageConfig) -> String {
    let base = cfg.url.trim().trim_end_matches('/');
    match url::Url::parse(base) {
        Ok(u) => {
            let mut out = String::new();
            out.push_str(&u.scheme().to_ascii_lowercase());
            out.push_str("://");
            if let Some(user) = cfg.username.as_deref().map(str::trim).filter(|u| !u.is_empty()) {
                out.push_str(user);
                out.push('@');
            }
            if let Some(host) = u.host_str() {
                out.push_str(&host.to_ascii_lowercase());
            }
            if let Some(port) = u.port() {
                out.push_str(&format!(":{port}"));
            }
            out.push_str(u.path().trim_end_matches('/'));
            out
        }
        Err(_) => base.to_owned(),
    }
}

/// Identity of the active remote settings, if any. Used to drop stale baselines when the remote
/// changes.
pub(crate) fn active_identity(
    settings: &RemoteStorageSettings,
    fallback: Option<MediaCacheConfig>,
) -> Option<String> {
    active_config(settings, fallback).map(|cfg| remote_identity(&cfg))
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
    /// Remote entity tag of the version shown in this conflict, used as a precondition when
    /// resolving in favour of the local file.
    #[serde(default)]
    pub remote_etag: Option<String>,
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

/// Progress and state of the currently running background sync job.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct SyncJobStatus {
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub started_at: f64,
    #[serde(default)]
    pub finished_at: Option<f64>,
    #[serde(default)]
    pub running: bool,
    #[serde(default)]
    pub songs_total: u32,
    #[serde(default)]
    pub songs_done: u32,
    #[serde(default)]
    pub cancel_requested: bool,
}

struct JobSlot {
    id: u64,
    generation: u64,
    cancel: CancellationToken,
    status: SyncJobStatus,
}

pub(crate) struct JobTicket {
    pub id: u64,
    pub generation: u64,
    pub started_at: f64,
    pub cancel: CancellationToken,
}

/// Releases a claimed job slot when dropped. This covers an abandoned start request (the handler
/// future is dropped while awaiting the capability probe) and a panic in the background task.
struct JobGuard {
    app: Arc<App>,
    id: u64,
    active: bool,
}
impl JobGuard {
    fn new(app: Arc<App>, id: u64) -> Self {
        Self { app, id, active: true }
    }
}
impl Drop for JobGuard {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            self.app.storage_sync.release(self.id);
        }
    }
}

/// Cached capability probe, last sync report and background job state, shown by the settings page.
#[derive(Default)]
pub struct SyncState {
    capabilities: Mutex<Option<StorageCapabilities>>,
    last: Mutex<Option<SyncReport>>,
    job: Mutex<Option<JobSlot>>,
    /// Bumped whenever settings change or state is reset. Jobs from an older generation cannot
    /// publish their report or manifest back into the new state.
    epoch: AtomicU64,
    next_job: AtomicU64,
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
    pub fn job_status(&self) -> Option<SyncJobStatus> {
        self.job.lock().unwrap_or_else(|e| e.into_inner()).as_ref().map(|s| s.status.clone())
    }
    pub fn cancel(&self) -> bool {
        let mut g = self.job.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = g.as_mut() {
            slot.status.cancel_requested = true;
            slot.cancel.cancel();
            true
        } else {
            false
        }
    }
    pub fn reset(&self) {
        self.epoch.fetch_add(1, Ordering::SeqCst);
        if let Some(slot) = self.job.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
            slot.status.cancel_requested = true;
            slot.cancel.cancel();
        }
        *self.capabilities.lock().unwrap_or_else(|e| e.into_inner()) = None;
        *self.last.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }
    pub(crate) fn claim(&self, kind: &str) -> ApiResult<JobTicket> {
        let mut g = self.job.lock().unwrap_or_else(|e| e.into_inner());
        if g.as_ref().is_some_and(|s| s.status.running) {
            return Err(AppError::conflict("a storage sync job is already running"));
        }
        let id = self.next_job.fetch_add(1, Ordering::SeqCst) + 1;
        let generation = self.epoch.load(Ordering::SeqCst);
        let cancel = CancellationToken::new();
        let started_at = now_ms();
        let status = SyncJobStatus {
            kind: kind.to_owned(),
            started_at,
            finished_at: None,
            running: true,
            songs_total: 0,
            songs_done: 0,
            cancel_requested: false,
        };
        *g = Some(JobSlot { id, generation, cancel: cancel.clone(), status });
        Ok(JobTicket { id, generation, started_at, cancel })
    }
    pub(crate) fn release(&self, id: u64) {
        let mut g = self.job.lock().unwrap_or_else(|e| e.into_inner());
        if g.as_ref().is_some_and(|s| s.id == id) {
            *g = None;
        }
    }
    pub(crate) fn set_total(&self, id: u64, total: u32) {
        let mut g = self.job.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = g.as_mut().filter(|s| s.id == id) {
            slot.status.songs_total = total;
        }
    }
    pub(crate) fn song_done(&self, id: u64) {
        let mut g = self.job.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = g.as_mut().filter(|s| s.id == id) {
            slot.status.songs_done = slot.status.songs_done.saturating_add(1);
        }
    }
    pub(crate) fn is_current(&self, generation: u64) -> bool {
        self.epoch.load(Ordering::SeqCst) == generation
    }
    pub(crate) fn finish(&self, id: u64, report: Option<SyncReport>) {
        let mut g = self.job.lock().unwrap_or_else(|e| e.into_inner());
        let Some(slot) = g.as_ref().filter(|s| s.id == id) else {
            return;
        };
        let generation = slot.generation;
        // Publish the report before clearing the job slot so observers that see no job always
        // find its report in the same status snapshot.
        if self.is_current(generation)
            && let Some(report) = report
        {
            *self.last.lock().unwrap_or_else(|e| e.into_inner()) = Some(report);
        }
        *g = None;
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
    #[serde(default)]
    pub job: Option<SyncJobStatus>,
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
        url: cfg.as_ref().map(|c| redact_url(&c.url)).unwrap_or_else(|| {
            redact_url(settings.remote_storage.url.trim().trim_end_matches('/'))
        }),
        capabilities: app.storage_sync.capabilities(),
        last_sync: app.storage_sync.last(),
        job: app.storage_sync.job_status(),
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
            remote_etag: remote.and_then(|r| r.etag.clone()),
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
        "song.json" => serde_json::from_slice::<Song>(bytes).is_ok_and(|s| {
            s.id == id
                && s.stems
                    .values()
                    .chain(s.video.iter())
                    .chain(s.cover.iter())
                    .all(|a| valid_name(&a.path))
        }),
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

async fn remote_song_ids(adapter: &Arc<dyn StorageAdapter>) -> ApiResult<Vec<String>> {
    let entries = adapter.list("").await?;
    let mut ids: Vec<String> =
        entries.into_iter().filter(|e| e.is_dir && is_id(&e.name)).map(|e| e.name).collect();
    ids.sort();
    ids.dedup();
    Ok(ids)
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

fn usable_etag(etag: Option<&str>) -> Option<String> {
    let etag = etag?.trim().trim_matches('"');
    if etag.is_empty() || etag.starts_with("W/") || etag.starts_with("w/") {
        return None;
    }
    Some(etag.to_owned())
}

/// Precondition for an upload based on what the sync last saw on the remote.
fn put_condition(remote: Option<&RemoteEntry>) -> PutCondition {
    match remote {
        None => PutCondition::Create,
        Some(entry) => match usable_etag(entry.etag.as_deref()) {
            Some(etag) => PutCondition::IfMatch(etag),
            None => PutCondition::Any,
        },
    }
}

enum LocalMetadataWrite {
    Written(LocalStamp),
    Changed(Option<LocalStamp>),
    Invalid,
}

/// Replace a local metadata file only if it still has the expected stamp. Runs on the blocking
/// pool under `package_lock`, which serializes sync downloads with each other. Normal song edits
/// use the importer's per-song lock and may still race with a download; the stamp check narrows
/// that race to the short interval between inspecting the file and replacing it.
fn replace_metadata_file(
    file: &Path,
    dir: &Path,
    name: &str,
    id: &str,
    bytes: &[u8],
    expected_local: Option<LocalStamp>,
) -> std::io::Result<LocalMetadataWrite> {
    let current = match fs::metadata(file) {
        Ok(meta) => local_stamp_from_meta(&meta),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e),
    };
    if current != expected_local {
        return Ok(LocalMetadataWrite::Changed(current));
    }
    if !validate_metadata(name, bytes, id) {
        return Ok(LocalMetadataWrite::Invalid);
    }
    fs::create_dir_all(dir)?;
    write_atomic(file, bytes)?;
    let stamp = fs::metadata(file).ok().and_then(|m| local_stamp_from_meta(&m));
    match stamp {
        Some(stamp) => Ok(LocalMetadataWrite::Written(stamp)),
        None => Err(std::io::Error::new(
            std::io::ErrorKind::Other,
            "downloaded file disappeared after writing",
        )),
    }
}

enum MetadataDownload {
    Downloaded,
    Missing,
    LocalChanged,
}

async fn download_metadata(
    app: &App,
    adapter: &Arc<dyn StorageAdapter>,
    lib: &Path,
    outcome: &mut SongOutcome,
    id: &str,
    name: &str,
    remote: &RemoteEntry,
    expected_local: Option<LocalStamp>,
) -> ApiResult<MetadataDownload> {
    let path = format!("{id}/{name}");
    let Some(bytes) = adapter.get_bytes(&path, MAX_METADATA_BYTES).await? else {
        return Ok(MetadataDownload::Missing);
    };
    let dir = lib.join(id);
    let file = dir.join(name);
    let name_owned = name.to_owned();
    let id_owned = id.to_owned();
    let file_for_write = file.clone();
    let dir_owned = dir.clone();
    // Inspect the local file and replace it under the same lock that guards song edits, so an
    // edit made while the download was in flight is not overwritten.
    let _guard = app.package_lock.lock().await;
    let result = tokio::task::spawn_blocking(move || {
        replace_metadata_file(
            &file_for_write,
            &dir_owned,
            &name_owned,
            &id_owned,
            &bytes,
            expected_local,
        )
    })
    .await
    .map_err(AppError::internal)??;
    drop(_guard);
    match result {
        LocalMetadataWrite::Changed(current) => {
            outcome.conflict(name, "local file changed while downloading", current, Some(remote));
            Ok(MetadataDownload::LocalChanged)
        }
        LocalMetadataWrite::Invalid => Err(AppError::new(
            ErrorCode::SourceUnavailable,
            "remote storage returned invalid metadata",
        )),
        LocalMetadataWrite::Written(local) => {
            outcome.updates.insert(
                name.to_owned(),
                Baseline { local: local.clone(), remote: remote_stamp(remote) },
            );
            outcome.result.downloaded.push(name.to_owned());
            Ok(MetadataDownload::Downloaded)
        }
    }
}

async fn upload_metadata(
    adapter: &Arc<dyn StorageAdapter>,
    lib: &Path,
    outcome: &mut SongOutcome,
    id: &str,
    name: &str,
    dir_ready: &mut bool,
    condition: PutCondition,
) -> ApiResult<()> {
    let file = lib.join(id).join(name);
    let local = local_stamp(&file).await.ok_or_else(|| AppError::not_found("file"))?;
    if local.bytes > MAX_METADATA_BYTES {
        return Err(AppError::new(
            ErrorCode::SourceUnavailable,
            "local metadata is too large to upload",
        ));
    }
    let bytes = tokio::fs::read(&file).await.map_err(AppError::internal)?;
    ensure_remote_dir(adapter, id, dir_ready).await?;
    adapter.put_bytes(&format!("{id}/{name}"), bytes, condition).await?;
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

/// Removes a partially uploaded temporary remote file if the upload fails or its future is
/// dropped (cancellation). Normal failures clean up synchronously; Drop schedules a best-effort
/// delete in the background so a cancelled upload does not leave an orphan `.tmp` file.
struct TempUploadCleanup {
    adapter: Arc<dyn StorageAdapter>,
    path: String,
    armed: bool,
}
impl TempUploadCleanup {
    fn new(adapter: Arc<dyn StorageAdapter>, path: String) -> Self {
        Self { adapter, path, armed: true }
    }
    fn disarm(&mut self) {
        self.armed = false;
    }
    async fn cleanup(&mut self) {
        if !self.armed {
            return;
        }
        if let Err(e) = self.adapter.delete_file(&self.path).await {
            tracing::debug!("could not remove temporary remote file {}: {e}", self.path);
        }
        self.armed = false;
    }
}
impl Drop for TempUploadCleanup {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        let adapter = self.adapter.clone();
        let path = std::mem::take(&mut self.path);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let _ = adapter.delete_file(&path).await;
            });
        }
    }
}

async fn upload_media_file(
    adapter: &Arc<dyn StorageAdapter>,
    outcome: &mut SongOutcome,
    id: &str,
    name: &str,
    local_path: &Path,
    local: &LocalStamp,
    dir_ready: &mut bool,
    condition: PutCondition,
) -> ApiResult<()> {
    ensure_remote_dir(adapter, id, dir_ready).await?;
    let dest = format!("{id}/{name}");
    let tmp = format!("{id}/.{name}.{}.tmp", crate::util::hex(&crate::util::random_bytes::<6>()));
    let mut cleanup = TempUploadCleanup::new(adapter.clone(), tmp.clone());
    if let Err(e) = adapter.put_file(&tmp, local_path, PutCondition::Create).await {
        cleanup.cleanup().await;
        return Err(e);
    }
    match adapter.move_file(&tmp, &dest).await {
        Ok(()) => cleanup.disarm(),
        Err(move_err) => {
            cleanup.cleanup().await;
            tracing::warn!(
                "remote storage move {tmp} -> {dest} failed, falling back to a direct upload: {move_err}"
            );
            adapter.put_file(&dest, local_path, condition).await?;
        }
    }
    let remote = adapter.stat(&dest).await.ok().flatten().unwrap_or_else(|| RemoteEntry {
        name: name.to_owned(),
        path: dest.clone(),
        is_dir: false,
        bytes: Some(local.bytes),
        modified_ms: Some(local.modified_ns as f64 / 1_000_000.0),
        etag: None,
    });
    outcome
        .updates
        .insert(name.to_owned(), Baseline { local: local.clone(), remote: remote_stamp(&remote) });
    outcome.result.uploaded.push(name.to_owned());
    Ok(())
}

fn stopped(app: &App, cancel: &CancellationToken) -> bool {
    cancel.is_cancelled() || app.shutdown.is_cancelled()
}

async fn process_song(
    app: Arc<App>,
    adapter: Arc<dyn StorageAdapter>,
    lib: PathBuf,
    id: String,
    mode: Mode,
    baseline: BTreeMap<String, Baseline>,
    cancel: CancellationToken,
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
    let mut pending_song_upload: Option<PutCondition> = None;
    let mut remote_song_deleted = false;

    for name in METADATA_FILES {
        if stopped(&app, &cancel) {
            break;
        }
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

        match (local.clone(), remote.clone()) {
            (Some(local), None) => {
                if baseline.get(name).is_some() {
                    // The file existed on both sides at the last sync and is gone remotely now:
                    // do not silently recreate a deleted file or song in any mode.
                    if name == "song.json" {
                        remote_song_deleted = true;
                    }
                    outcome.conflict(
                        name,
                        "deleted on the remote since the last sync",
                        Some(local),
                        None,
                    );
                } else if mode.uploads() {
                    if name == "song.json" {
                        // Media must be in place before song.json advertises it.
                        pending_song_upload = Some(put_condition(None));
                    } else {
                        match upload_metadata(
                            &adapter,
                            &lib,
                            &mut outcome,
                            &id,
                            name,
                            &mut dir_ready,
                            put_condition(None),
                        )
                        .await
                        {
                            Ok(()) => {}
                            Err(e) if e.0.code == ErrorCode::Conflict => {
                                outcome.conflict(
                                    name,
                                    "remote file appeared while uploading",
                                    Some(local),
                                    None,
                                );
                            }
                            Err(e) => outcome.error(Some(name), format!("upload failed: {e}")),
                        }
                    }
                } else {
                    outcome.result.skipped.push(name.to_owned());
                }
            }
            (None, Some(remote)) => {
                if baseline.get(name).is_some() {
                    // Locally deleted after a previous sync: report instead of resurrecting it.
                    outcome.conflict(
                        name,
                        "deleted locally since the last sync",
                        None,
                        Some(&remote),
                    );
                } else if mode.downloads() {
                    match download_metadata(
                        &app,
                        &adapter,
                        &lib,
                        &mut outcome,
                        &id,
                        name,
                        &remote,
                        None,
                    )
                    .await
                    {
                        Ok(MetadataDownload::Downloaded) => {
                            if name == "song.json" {
                                downloaded_song = true;
                            }
                        }
                        Ok(MetadataDownload::Missing) => {
                            outcome.result.skipped.push(name.to_owned());
                        }
                        Ok(MetadataDownload::LocalChanged) => {}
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
                    if !local_changed && !remote_changed {
                        outcome.result.skipped.push(name.to_owned());
                        continue;
                    }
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
                let remote_bytes = match remote_bytes {
                    Some(b) => b,
                    None => {
                        // The file disappeared between listing and fetching.
                        if base.is_some() {
                            if name == "song.json" {
                                remote_song_deleted = true;
                            }
                            outcome.conflict(
                                name,
                                "deleted on the remote since the last sync",
                                Some(local),
                                None,
                            );
                        } else if mode.uploads() {
                            if name == "song.json" {
                                pending_song_upload = Some(PutCondition::Create);
                            } else {
                                match upload_metadata(
                                    &adapter,
                                    &lib,
                                    &mut outcome,
                                    &id,
                                    name,
                                    &mut dir_ready,
                                    PutCondition::Create,
                                )
                                .await
                                {
                                    Ok(()) => {}
                                    Err(e) if e.0.code == ErrorCode::Conflict => {
                                        outcome.conflict(
                                            name,
                                            "remote file appeared while uploading",
                                            Some(local),
                                            None,
                                        );
                                    }
                                    Err(e) => {
                                        outcome.error(Some(name), format!("upload failed: {e}"));
                                    }
                                }
                            }
                        } else {
                            outcome.result.skipped.push(name.to_owned());
                        }
                        continue;
                    }
                };
                let local_bytes = match tokio::fs::read(&local_path).await {
                    Ok(b) => b,
                    Err(e) => {
                        outcome.error(Some(name), format!("could not read the local file: {e}"));
                        continue;
                    }
                };
                if local_bytes == remote_bytes {
                    outcome.result.skipped.push(name.to_owned());
                    outcome.updates.insert(
                        name.to_owned(),
                        Baseline { local: local.clone(), remote: remote_cur },
                    );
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
                        // Never upload during prefetch, and never download during upload-only.
                        if !mode.uploads() {
                            outcome.result.skipped.push(name.to_owned());
                            continue;
                        }
                        should_download = false;
                        should_upload = true;
                    } else if remote_changed {
                        if !mode.downloads() {
                            outcome.result.skipped.push(name.to_owned());
                            continue;
                        }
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
                    // No saved baseline. A remote modification time often reflects upload time
                    // rather than edit time, so timestamps cannot safely choose a side. Report
                    // different content as a conflict instead of discarding either version.
                    outcome.conflict(
                        name,
                        "local and remote metadata differ and there is no sync baseline to decide which changed",
                        Some(local),
                        Some(&remote),
                    );
                    continue;
                }

                if should_download {
                    match download_metadata(
                        &app,
                        &adapter,
                        &lib,
                        &mut outcome,
                        &id,
                        name,
                        &remote,
                        Some(local),
                    )
                    .await
                    {
                        Ok(MetadataDownload::Downloaded) => {
                            if name == "song.json" {
                                downloaded_song = true;
                            }
                        }
                        Ok(MetadataDownload::Missing) => {
                            outcome.result.skipped.push(name.to_owned());
                        }
                        Ok(MetadataDownload::LocalChanged) => {}
                        Err(e) => outcome.error(Some(name), format!("download failed: {e}")),
                    }
                } else if should_upload {
                    if name == "song.json" {
                        pending_song_upload = Some(put_condition(Some(&remote)));
                    } else {
                        match upload_metadata(
                            &adapter,
                            &lib,
                            &mut outcome,
                            &id,
                            name,
                            &mut dir_ready,
                            put_condition(Some(&remote)),
                        )
                        .await
                        {
                            Ok(()) => {}
                            Err(e) if e.0.code == ErrorCode::Conflict => {
                                outcome.conflict(
                                    name,
                                    "remote file changed while uploading",
                                    Some(local),
                                    Some(&remote),
                                );
                            }
                            Err(e) => outcome.error(Some(name), format!("upload failed: {e}")),
                        }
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

    if mode.uploads() && !remote_song_deleted {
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
            let mut declared = BTreeMap::new();
            for a in song.stems.values().chain(song.video.iter()).chain(song.cover.iter()) {
                if valid_name(&a.path) {
                    names.insert(a.path.clone());
                    if a.bytes.is_finite() && a.bytes >= 0.0 && a.bytes <= u64::MAX as f64 {
                        declared.insert(a.path.clone(), a.bytes.round() as u64);
                    }
                }
            }
            let song_conflict = outcome.result.conflicts.iter().any(|f| f == "song.json");
            let authoritative = !downloaded_song && !song_conflict;
            for name in names {
                if stopped(&app, &cancel) {
                    break;
                }
                let local_path = dir.join(&name);
                let Some(local) = local_stamp(&local_path).await else {
                    continue;
                };
                let remote = match remote_file(&adapter, &listed_map, &id, &name).await {
                    Ok(r) => r,
                    Err(e) => {
                        outcome
                            .error(Some(&name), format!("could not inspect the remote file: {e}"));
                        continue;
                    }
                };
                let Some(entry) = remote else {
                    if baseline.get(&name).is_some() {
                        outcome.conflict(
                            &name,
                            "deleted on the remote since the last sync",
                            Some(local),
                            None,
                        );
                        continue;
                    }
                    match upload_media_file(
                        &adapter,
                        &mut outcome,
                        &id,
                        &name,
                        &local_path,
                        &local,
                        &mut dir_ready,
                        PutCondition::Create,
                    )
                    .await
                    {
                        Ok(()) => {}
                        Err(e) if e.0.code == ErrorCode::Conflict => {
                            outcome.conflict(
                                &name,
                                "remote file appeared while uploading",
                                Some(local),
                                None,
                            );
                        }
                        Err(e) => outcome.error(Some(&name), format!("upload failed: {e}")),
                    }
                    continue;
                };
                let remote_cur = remote_stamp(&entry);
                let upload;
                if let Some(base) = baseline.get(&name) {
                    let local_changed = base.local != local;
                    let remote_changed = !remote_same(&base.remote, &remote_cur);
                    if !local_changed && !remote_changed {
                        outcome.result.skipped.push(name.clone());
                        outcome.updates.insert(
                            name.clone(),
                            Baseline { local: local.clone(), remote: remote_cur },
                        );
                        continue;
                    }
                    if local_changed && remote_changed {
                        outcome.conflict(
                            &name,
                            "both local and remote media changed since the last sync",
                            Some(local),
                            Some(&entry),
                        );
                        continue;
                    }
                    if remote_changed {
                        outcome.conflict(
                            &name,
                            "remote media changed since the last sync",
                            Some(local),
                            Some(&entry),
                        );
                        continue;
                    }
                    if !authoritative {
                        outcome.conflict(
                            &name,
                            "local media changed but song.json was downloaded or is in conflict",
                            Some(local),
                            Some(&entry),
                        );
                        continue;
                    }
                    upload = true;
                } else if entry.bytes == Some(local.bytes) {
                    outcome.result.skipped.push(name.clone());
                    outcome.updates.insert(
                        name.clone(),
                        Baseline { local: local.clone(), remote: remote_cur },
                    );
                    continue;
                } else if entry.bytes.is_none() {
                    outcome.conflict(
                        &name,
                        "remote media size is unknown and there is no sync baseline",
                        Some(local),
                        Some(&entry),
                    );
                    continue;
                } else if authoritative && declared.get(&name) == Some(&local.bytes) {
                    upload = true;
                } else {
                    outcome.conflict(
                        &name,
                        "local and remote media differ and song.json does not confirm the local file",
                        Some(local),
                        Some(&entry),
                    );
                    continue;
                }
                if upload {
                    match upload_media_file(
                        &adapter,
                        &mut outcome,
                        &id,
                        &name,
                        &local_path,
                        &local,
                        &mut dir_ready,
                        put_condition(Some(&entry)),
                    )
                    .await
                    {
                        Ok(()) => {}
                        Err(e) if e.0.code == ErrorCode::Conflict => {
                            outcome.conflict(
                                &name,
                                "remote file changed while uploading",
                                Some(local),
                                Some(&entry),
                            );
                        }
                        Err(e) => outcome.error(Some(&name), format!("upload failed: {e}")),
                    }
                }
            }
        }
    }

    if let Some(condition) = pending_song_upload
        && mode.uploads()
        && !stopped(&app, &cancel)
    {
        match upload_metadata(
            &adapter,
            &lib,
            &mut outcome,
            &id,
            "song.json",
            &mut dir_ready,
            condition,
        )
        .await
        {
            Ok(()) => {}
            Err(e) if e.0.code == ErrorCode::Conflict => {
                let local = local_stamp(&lib.join(&id).join("song.json")).await;
                outcome.conflict("song.json", "remote file changed while uploading", local, None);
            }
            Err(e) => outcome.error(Some("song.json"), format!("upload failed: {e}")),
        }
    }

    if downloaded_song {
        if let Err(e) = library::reindex(&app.db, &lib, &id).await {
            outcome.error(Some("song.json"), format!("could not update the library index: {e}"));
        }
    }
    outcome
}

async fn save_manifest(manifest: &Manifest, lib: &Path) -> ApiResult<()> {
    let manifest = manifest.clone();
    let lib = lib.to_path_buf();
    tokio::task::spawn_blocking(move || manifest.save(&lib)).await.map_err(AppError::internal)?
}

async fn run_background(
    app: Arc<App>,
    mode: Mode,
    kind: String,
    cfg: RemoteStorageConfig,
    adapter: Arc<dyn StorageAdapter>,
    lib: PathBuf,
    ticket: JobTicket,
) {
    let started = ticket.started_at;
    let generation = ticket.generation;
    let job_id = ticket.id;
    let cancel = ticket.cancel.clone();
    if cancel.is_cancelled() || !app.storage_sync.is_current(generation) {
        app.storage_sync.finish(job_id, None);
        return;
    }

    let remote_id = remote_identity(&cfg);
    let mut manifest = {
        let lib = lib.clone();
        let remote_id = remote_id.clone();
        match tokio::task::spawn_blocking(move || Manifest::load(&lib, &remote_id)).await {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!("remote sync manifest: {e}");
                Manifest::default()
            }
        }
    };
    let mut song_ids: BTreeSet<String> = local_song_ids(&lib).await.into_iter().collect();
    let mut root_error = None;
    if mode != Mode::UploadOnly {
        match remote_song_ids(&adapter).await {
            Ok(ids) => song_ids.extend(ids),
            Err(e) => {
                root_error = Some(FileError {
                    song_id: None,
                    file: None,
                    message: format!("could not list the remote folder: {e}"),
                });
            }
        }
    }
    app.storage_sync.set_total(job_id, song_ids.len() as u32);

    let jobs: Vec<(String, BTreeMap<String, Baseline>)> = song_ids
        .into_iter()
        .map(|id| {
            let base = manifest.files.get(&id).cloned().unwrap_or_default();
            (id, base)
        })
        .collect();

    let mut stream = stream::iter(jobs.into_iter().map(|(id, base)| {
        let app = app.clone();
        let adapter = adapter.clone();
        let lib = lib.clone();
        let cancel = cancel.clone();
        async move {
            if stopped(&app, &cancel) || !app.storage_sync.is_current(generation) {
                return None;
            }
            // Let the current song finish its file at a cooperative cancel point so a metadata
            // download that already wrote song.json still reaches reindex.
            Some(process_song(app, adapter, lib, id, mode, base, cancel).await)
        }
    }))
    .buffer_unordered(CONCURRENCY);

    let mut report =
        SyncReport { kind, started_at: started, finished_at: now_ms(), ..Default::default() };
    if let Some(e) = root_error {
        report.errors.push(e);
    }
    let mut stale_generation = false;
    while let Some(next) = stream.next().await {
        if !app.storage_sync.is_current(generation) {
            stale_generation = true;
        }
        let Some(outcome) = next else {
            continue;
        };
        if stale_generation {
            continue;
        }
        let id = outcome.result.song_id.clone();
        if !outcome.updates.is_empty() {
            let entry = manifest.files.entry(id).or_default();
            for (name, base) in outcome.updates {
                entry.insert(name, base);
            }
            // Save after every song so a disconnect, cancellation, or crash keeps the work and
            // baseline that already completed.
            if let Err(e) = save_manifest(&manifest, &lib).await {
                tracing::warn!("save remote sync manifest: {e}");
            }
        }
        report.conflicts.extend(outcome.conflict_details);
        report.errors.extend(outcome.errors);
        report.songs.push(outcome.result);
        app.storage_sync.song_done(job_id);
    }
    drop(stream);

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
        errors: report.errors.len() as u32,
    };
    report.finished_at = now_ms();
    let published = if stale_generation { None } else { Some(report) };
    app.storage_sync.finish(job_id, published);
}

async fn start_job(app: &AppState, mode: Mode, kind: &str) -> ApiResult<SyncJobStatus> {
    let ticket = app.storage_sync.claim(kind)?;
    // If this handler future is dropped while awaiting the probe (client disconnect), the guard
    // releases the job slot so later starts are not blocked until restart.
    let guard = JobGuard::new(app.clone(), ticket.id);
    let prepared = async {
        let (cfg, adapter) = if mode == Mode::Prefetch {
            require_readable(app)?
        } else {
            let adapter = require_writable(app).await?;
            let cfg = current_config(app)
                .ok_or_else(|| AppError::invalid("remote storage is not configured"))?;
            (cfg, adapter)
        };
        let lib = app.library();
        if !library::available(&lib) {
            return Err(AppError::invalid("library folder is not available"));
        }
        Ok((cfg, adapter, lib))
    }
    .await;
    match prepared {
        Ok((cfg, adapter, lib)) => {
            let status = app.storage_sync.job_status().unwrap_or_else(|| SyncJobStatus {
                kind: kind.to_owned(),
                started_at: now_ms(),
                running: true,
                ..Default::default()
            });
            let app_bg = app.clone();
            let kind_owned = kind.to_owned();
            app.tasks.clone().spawn(async move {
                // Moving the guard into the task also releases the slot if run_background panics.
                let _guard = guard;
                run_background(app_bg, mode, kind_owned, cfg, adapter, lib, ticket).await;
            });
            Ok(status)
        }
        Err(e) => {
            drop(guard);
            Err(e)
        }
    }
}

/// Download missing or newer metadata into the local library folder in the background.
pub async fn prefetch(app: &AppState) -> ApiResult<SyncJobStatus> {
    start_job(app, Mode::Prefetch, "prefetch").await
}

/// Two-way sync: metadata in both directions and upload local media missing on the remote.
pub async fn sync(app: &AppState) -> ApiResult<SyncJobStatus> {
    start_job(app, Mode::Sync, "sync").await
}

/// Upload local metadata and media files that are missing on the remote, without downloading.
pub async fn upload_missing(app: &AppState) -> ApiResult<SyncJobStatus> {
    start_job(app, Mode::UploadOnly, "upload").await
}

fn is_song_media(lib: &Path, song_id: &str, file: &str) -> bool {
    library::read_json::<Song>(&lib.join(song_id).join("song.json")).ok().flatten().is_some_and(
        |s| s.stems.values().chain(s.video.iter()).chain(s.cover.iter()).any(|a| a.path == file),
    )
}

fn local_matches_conflict(local: Option<&LocalStamp>, conflict: &FileConflict) -> bool {
    match (local, conflict.local_modified_ms, conflict.local_bytes) {
        (None, None, None) => true,
        (Some(local), Some(meta_ms), Some(bytes)) => {
            bytes == local.bytes
                && ((local.modified_ns as f64 / 1_000_000.0) - meta_ms).abs() <= 1.0
        }
        _ => false,
    }
}

fn conflict_put_condition(conflict: &FileConflict) -> PutCondition {
    if conflict.remote_bytes.is_none()
        && conflict.remote_modified_ms.is_none()
        && conflict.remote_etag.is_none()
    {
        PutCondition::Create
    } else if let Some(etag) = usable_etag(conflict.remote_etag.as_deref()) {
        PutCondition::IfMatch(etag)
    } else {
        PutCondition::Any
    }
}

fn remote_matches_conflict(remote: Option<&RemoteEntry>, conflict: &FileConflict) -> bool {
    let shown_remote = conflict.remote_bytes.is_some()
        || conflict.remote_modified_ms.is_some()
        || conflict.remote_etag.is_some();
    match (remote, shown_remote) {
        (None, false) => true,
        (None, true) | (Some(_), false) => false,
        (Some(entry), true) => {
            if let (Some(a), Some(b)) = (conflict.remote_bytes, entry.bytes)
                && a != b
            {
                return false;
            }
            if let (Some(a), Some(b)) =
                (usable_etag(conflict.remote_etag.as_deref()), usable_etag(entry.etag.as_deref()))
                && a != b
            {
                return false;
            }
            if let (Some(a), Some(b)) = (conflict.remote_modified_ms, entry.modified_ms)
                && (a - b).abs() > MTIME_TOLERANCE_MS
            {
                return false;
            }
            true
        }
    }
}

struct LocalTempCleanup {
    path: PathBuf,
    armed: bool,
}
impl LocalTempCleanup {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }
    fn disarm(&mut self) {
        self.armed = false;
    }
}
impl Drop for LocalTempCleanup {
    fn drop(&mut self) {
        if self.armed {
            self.armed = false;
            let path = std::mem::take(&mut self.path);
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = tokio::fs::remove_file(path).await;
                });
            }
        }
    }
}

async fn download_media_file(
    adapter: &Arc<dyn StorageAdapter>,
    lib: &Path,
    id: &str,
    name: &str,
    remote: &RemoteEntry,
) -> ApiResult<()> {
    let path = format!("{id}/{name}");
    let Some(mut resp) = adapter.get(&path).await? else {
        return Err(AppError::not_found("remote file"));
    };
    let dir = lib.join(id);
    tokio::fs::create_dir_all(&dir).await.map_err(AppError::internal)?;
    let dest = dir.join(name);
    let tmp =
        dir.join(format!(".{name}.{}.tmp", crate::util::hex(&crate::util::random_bytes::<6>())));
    let mut cleanup = LocalTempCleanup::new(tmp.clone());
    let result = async {
        use tokio::io::AsyncWriteExt;
        let mut file = tokio::fs::File::create(&tmp).await.map_err(AppError::internal)?;
        if let Some(expected) = remote.bytes
            && resp.content_length().is_some_and(|n| n != expected)
        {
            return Err(AppError::conflict("remote media size changed while downloading"));
        }
        let mut written = 0u64;
        while let Some(chunk) = resp.chunk().await.map_err(|e| {
            AppError::new(ErrorCode::SourceUnavailable, format!("could not read remote media: {e}"))
        })? {
            written += chunk.len() as u64;
            if remote.bytes.is_some_and(|expected| written > expected) {
                return Err(AppError::conflict("remote media size changed while downloading"));
            }
            file.write_all(&chunk).await.map_err(AppError::internal)?;
        }
        if let Some(expected) = remote.bytes
            && written != expected
        {
            return Err(AppError::conflict("remote media size changed while downloading"));
        }
        file.flush().await.map_err(AppError::internal)?;
        drop(file);
        tokio::fs::rename(&tmp, &dest).await.map_err(AppError::internal)?;
        Ok(())
    }
    .await;
    match result {
        Ok(()) => {
            cleanup.disarm();
            Ok(())
        }
        Err(e) => Err(e),
    }
}

/// Resolve one conflict by keeping the local copy (uploading it or deleting the remote file) or the
/// remote copy (downloading it or deleting the local file). The manifest and cached report are
/// updated so the conflict does not recur.
pub async fn resolve_conflict(
    app: &AppState,
    song_id: &str,
    file: &str,
    keep_local: bool,
) -> ApiResult<()> {
    if !is_id(song_id) || !valid_name(file) {
        return Err(AppError::invalid("unknown metadata file"));
    }
    let lib = app.library();
    if !library::available(&lib) {
        return Err(AppError::invalid("library folder is not available"));
    }
    let is_metadata = METADATA_FILES.contains(&file);
    if !is_metadata && !is_song_media(&lib, song_id, &file) {
        return Err(AppError::invalid("unknown metadata file"));
    }
    // A resolution edits the manifest and library files; do not race a running sync job.
    let ticket = app.storage_sync.claim("resolve")?;
    let guard = JobGuard::new(app.clone(), ticket.id);
    let adapter = if keep_local { require_writable(app).await? } else { require_readable(app)?.1 };
    let conflict = app
        .storage_sync
        .last()
        .and_then(|r| r.conflicts.into_iter().find(|c| c.song_id == song_id && c.file == file));
    let mut outcome = SongOutcome::new(song_id.to_owned());
    let mut dir_ready = false;
    let local_path = lib.join(song_id).join(file);
    let path = format!("{song_id}/{file}");
    let mut removed = false;
    let mut reindex_needed = false;
    if keep_local {
        let local = local_stamp(&local_path).await;
        if let Some(conflict) = &conflict
            && !local_matches_conflict(local.as_ref(), conflict)
        {
            return Err(AppError::conflict("local file changed since the conflict was reported"));
        }
        let remote = adapter.stat(&path).await?;
        if let Some(conflict) = &conflict
            && !remote_matches_conflict(remote.as_ref(), conflict)
        {
            return Err(AppError::conflict("remote file changed since the conflict was reported"));
        }
        match local {
            None => {
                // Keep the deletion: remove the remote copy as well.
                adapter.delete_file(&path).await?;
                removed = true;
            }
            Some(local) => {
                let condition = conflict
                    .as_ref()
                    .map(conflict_put_condition)
                    .unwrap_or_else(|| put_condition(remote.as_ref()));
                if is_metadata {
                    upload_metadata(
                        &adapter,
                        &lib,
                        &mut outcome,
                        song_id,
                        file,
                        &mut dir_ready,
                        condition,
                    )
                    .await?;
                } else {
                    upload_media_file(
                        &adapter,
                        &mut outcome,
                        song_id,
                        file,
                        &local_path,
                        &local,
                        &mut dir_ready,
                        condition,
                    )
                    .await?;
                }
            }
        }
    } else {
        let remote = adapter.stat(&path).await?;
        if let Some(conflict) = &conflict
            && !remote_matches_conflict(remote.as_ref(), conflict)
        {
            return Err(AppError::conflict("remote file changed since the conflict was reported"));
        }
        if let Some(remote) = remote {
            let current_local = local_stamp(&local_path).await;
            if let Some(conflict) = &conflict
                && !local_matches_conflict(current_local.as_ref(), conflict)
            {
                return Err(AppError::conflict(
                    "local file changed since the conflict was reported",
                ));
            }
            if is_metadata {
                let downloaded = download_metadata(
                    &app,
                    &adapter,
                    &lib,
                    &mut outcome,
                    song_id,
                    file,
                    &remote,
                    current_local,
                )
                .await?;
                match downloaded {
                    MetadataDownload::Downloaded => {}
                    MetadataDownload::Missing => return Err(AppError::not_found("remote file")),
                    MetadataDownload::LocalChanged => {
                        return Err(AppError::conflict("local file changed while downloading"));
                    }
                }
                if file == "song.json" {
                    reindex_needed = true;
                }
            } else {
                download_media_file(&adapter, &lib, song_id, file, &remote).await?;
                let local = local_stamp(&local_path)
                    .await
                    .ok_or_else(|| AppError::internal("downloaded media disappeared"))?;
                outcome
                    .updates
                    .insert(file.to_owned(), Baseline { local, remote: remote_stamp(&remote) });
            }
        } else {
            // Keep the remote deletion: remove the local copy as well.
            let current_local = local_stamp(&local_path).await;
            if let Some(conflict) = &conflict
                && !local_matches_conflict(current_local.as_ref(), conflict)
            {
                return Err(AppError::conflict(
                    "local file changed since the conflict was reported",
                ));
            }
            match tokio::fs::remove_file(&local_path).await {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(AppError::internal(e)),
            }
            removed = true;
            if is_metadata && file == "song.json" {
                reindex_needed = true;
            }
        }
    }
    if reindex_needed && let Err(e) = library::reindex(&app.db, &lib, song_id).await {
        return Err(AppError::internal(e));
    }
    if !outcome.updates.is_empty() || removed {
        let remote_id = current_config(app)
            .map(|cfg| remote_identity(&cfg))
            .ok_or_else(|| AppError::invalid("remote storage is not configured"))?;
        let mut manifest = {
            let lib = lib.clone();
            tokio::task::spawn_blocking(move || Manifest::load(&lib, &remote_id))
                .await
                .map_err(AppError::internal)?
        };
        if removed {
            if let Some(entry) = manifest.files.get_mut(song_id) {
                entry.remove(file);
                if entry.is_empty() {
                    manifest.files.remove(song_id);
                }
            }
        }
        if !outcome.updates.is_empty() {
            let entry = manifest.files.entry(song_id.to_owned()).or_default();
            for (name, base) in outcome.updates {
                entry.insert(name, base);
            }
        }
        save_manifest(&manifest, &lib).await?;
    }
    if let Some(mut report) = app.storage_sync.last() {
        let before = report.conflicts.len();
        report.conflicts.retain(|c| !(c.song_id == song_id && c.file == file));
        if report.conflicts.len() != before {
            for song in &mut report.songs {
                if song.song_id == song_id {
                    song.conflicts.retain(|f| f != file);
                }
            }
            report.counts.conflicts = report.songs.iter().map(|s| s.conflicts.len() as u32).sum();
            app.storage_sync.set_last(report);
        }
    }
    drop(guard);
    Ok(())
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
            remote: Some("https://dav.example/base".into()),
            files: BTreeMap::from([(
                "song-0".to_owned(),
                BTreeMap::from([(
                    "chart.json".to_owned(),
                    Baseline { local: meta(b"a").0, remote: meta(b"a").1 },
                )]),
            )]),
        };
        manifest.save(&lib).unwrap();
        let loaded = Manifest::load(&lib, "https://dav.example/base");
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

        // A manifest from another remote is discarded instead of applied to the new one.
        let other = Manifest::load(&lib, "https://other.example/dav");
        assert_eq!(other.remote.as_deref(), Some("https://other.example/dav"));
        assert!(other.files.is_empty());
        let persisted: Manifest =
            serde_json::from_slice(&fs::read(lib.join(MANIFEST_FILE)).unwrap()).unwrap();
        assert_eq!(persisted.remote.as_deref(), Some("https://other.example/dav"));
        assert!(persisted.files.is_empty());

        // Trailing slashes and host case do not create a different remote identity.
        let cfg = RemoteStorageConfig {
            mode: RemoteStorageMode::Webdav,
            url: "https://DAV.Example/base/".into(),
            token: Some("tok".into()),
            username: Some("u".into()),
            password: Some("p".into()),
        };
        assert_eq!(remote_identity(&cfg), "https://u@dav.example/base");
        // Changing only the user name changes the identity (servers may expose a root per user).
        let other_user = RemoteStorageConfig { username: Some("v".into()), ..cfg };
        assert_ne!(remote_identity(&other_user), "https://u@dav.example/base");

        fs::remove_dir_all(lib).unwrap();
    }

    #[test]
    fn replace_metadata_file_requires_the_expected_local_state() {
        let lib = std::env::temp_dir().join(format!("kara-sync-{}", crate::util::new_id()));
        let dir = lib.join("song-0");
        fs::create_dir_all(&dir).unwrap();
        let file = dir.join("chart.json");
        fs::write(&file, b"local-original").unwrap();
        let original = local_stamp_from_meta(&fs::metadata(&file).unwrap()).unwrap();

        // The remote side must never replace a file that is not what the sync inspected.
        let changed =
            replace_metadata_file(&file, &dir, "chart.json", "song-0", b"remote", None).unwrap();
        assert!(matches!(changed, LocalMetadataWrite::Changed(Some(_))));
        assert_eq!(fs::read(&file).unwrap(), b"local-original");

        let mut stale = original.clone();
        stale.bytes += 1;
        let changed =
            replace_metadata_file(&file, &dir, "chart.json", "song-0", b"remote", Some(stale))
                .unwrap();
        assert!(matches!(changed, LocalMetadataWrite::Changed(Some(_))));
        assert_eq!(fs::read(&file).unwrap(), b"local-original");

        // Matching state is replaced and returns the new stamp.
        let before = local_stamp_from_meta(&fs::metadata(&file).unwrap()).unwrap();
        let written =
            replace_metadata_file(&file, &dir, "other.bin", "song-0", b"remote", Some(before))
                .unwrap();
        assert!(matches!(written, LocalMetadataWrite::Written(_)));
        assert_eq!(fs::read(&file).unwrap(), b"remote");

        // Invalid metadata is refused and leaves the existing file alone.
        let before = local_stamp_from_meta(&fs::metadata(&file).unwrap()).unwrap();
        let invalid =
            replace_metadata_file(&file, &dir, "chart.json", "song-0", b"{}", Some(before))
                .unwrap();
        assert!(matches!(invalid, LocalMetadataWrite::Invalid));
        assert_eq!(fs::read(&file).unwrap(), b"remote");

        // Missing local file is created only when it was expected to be missing.
        let missing = dir.join("f0.json");
        let written =
            replace_metadata_file(&missing, &dir, "other.bin", "song-0", b"x", None).unwrap();
        assert!(matches!(written, LocalMetadataWrite::Written(_)));
        assert_eq!(fs::read(&missing).unwrap(), b"x");

        // A file that appeared where none was expected is not replaced.
        let unexpected = dir.join("appeared.bin");
        fs::write(&unexpected, b"local").unwrap();
        let changed =
            replace_metadata_file(&unexpected, &dir, "other.bin", "song-0", b"remote", None)
                .unwrap();
        assert!(matches!(changed, LocalMetadataWrite::Changed(Some(_))));
        assert_eq!(fs::read(&unexpected).unwrap(), b"local");

        let _ = fs::remove_dir_all(lib);
    }

    #[test]
    fn upload_conditions_guard_remote_versions() {
        let entry = |etag: Option<&str>| RemoteEntry {
            name: "chart.json".into(),
            path: "song-0/chart.json".into(),
            is_dir: false,
            bytes: Some(1),
            modified_ms: None,
            etag: etag.map(str::to_owned),
        };
        assert_eq!(put_condition(None), PutCondition::Create);
        assert_eq!(
            put_condition(Some(&entry(Some("\"abc\"")))),
            PutCondition::IfMatch("abc".into())
        );
        // Weak entity tags cannot be used with If-Match (strong comparison).
        assert_eq!(put_condition(Some(&entry(Some("W/\"abc\"")))), PutCondition::Any);
        assert_eq!(put_condition(Some(&entry(None))), PutCondition::Any);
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
        let mut bad = serde_json::to_value(&song).unwrap();
        bad["stems"] = serde_json::json!({
            "instrumental": {"path": "../escape.flac", "mime": "audio/flac", "bytes": 1.0, "gain_db": 0.0}
        });
        let bad: Song = serde_json::from_value(bad).unwrap();
        let bad = serde_json::to_vec(&bad).unwrap();
        assert!(!validate_metadata("song.json", &bad, "song-0"));
    }

    struct DeleteFake {
        deleted: Arc<Mutex<Vec<String>>>,
    }
    #[async_trait::async_trait]
    impl StorageAdapter for DeleteFake {
        fn mode(&self) -> RemoteStorageMode {
            RemoteStorageMode::Webdav
        }
        fn base(&self) -> &str {
            "http://example.test"
        }
        async fn probe(&self) -> StorageCapabilities {
            unimplemented!()
        }
        async fn get(&self, _path: &str) -> ApiResult<Option<reqwest::Response>> {
            Err(AppError::internal("fake"))
        }
        async fn stat(&self, _path: &str) -> ApiResult<Option<RemoteEntry>> {
            Err(AppError::internal("fake"))
        }
        async fn list(&self, _dir: &str) -> ApiResult<Vec<RemoteEntry>> {
            Err(AppError::internal("fake"))
        }
        async fn put_bytes(
            &self,
            _path: &str,
            _bytes: Vec<u8>,
            _condition: PutCondition,
        ) -> ApiResult<()> {
            Err(AppError::internal("fake"))
        }
        async fn put_file(
            &self,
            _path: &str,
            _file: &Path,
            _condition: PutCondition,
        ) -> ApiResult<()> {
            Err(AppError::internal("fake"))
        }
        async fn move_file(&self, _from: &str, _to: &str) -> ApiResult<()> {
            Err(AppError::internal("fake"))
        }
        async fn delete_file(&self, path: &str) -> ApiResult<()> {
            self.deleted.lock().unwrap().push(path.to_owned());
            Ok(())
        }
        async fn mkcol(&self, _dir: &str) -> ApiResult<()> {
            Err(AppError::internal("fake"))
        }
    }

    #[tokio::test]
    async fn cancelled_upload_cleanup_deletes_temporary_remote_file() {
        let deleted = Arc::new(Mutex::new(Vec::new()));
        let adapter: Arc<dyn StorageAdapter> = Arc::new(DeleteFake { deleted: deleted.clone() });
        {
            let _cleanup = TempUploadCleanup::new(adapter, "song-0/.tmp-file.tmp".into());
        }
        for _ in 0..20 {
            if !deleted.lock().unwrap().is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(*deleted.lock().unwrap(), vec!["song-0/.tmp-file.tmp".to_owned()]);
    }
}
