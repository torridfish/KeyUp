import { del, get, post, upload } from './client';
import type {
  ApiError,
  ConnectMusicServer,
  DownloadPlan,
  MonitorMode,
  MusicServer,
  PlexPin,
  PlexSignIn,
  RemoteStorageMode,
} from './types';

/**
 * Maintenance endpoints for the settings page (docs/CONTRACTS.md "Maintenance endpoints for the
 * settings page"). Only the server defines these types, so they are mirrored here by hand.
 */
export type ToolId = 'yt-dlp' | 'ffmpeg' | 'js-runtime' | 'uv';
export type ToolInfo = {
  id: ToolId;
  state: 'ready' | 'outdated' | 'missing' | 'broken';
  version: string | null;
  origin: 'managed' | 'system' | 'custom' | null;
  path: string | null;
  /** Versions that can be restored */
  previous: string | null;
  /** New version found */
  latest: string | null;
  updating: {
    phase: 'resolving' | 'downloading' | 'checking' | 'installing';
    bytes_done: number;
    bytes_total: number | null;
  } | null;
  error: ApiError | null;
};
export type StorageUse = {
  categories: { id: string; bytes: number }[];
  /** Local bytes in each song folder. Missing on older servers. */
  songs?: { id: string; bytes: number }[];
  total: number;
  library_free: number | null;
  data_free: number | null;
};
export type ModelFolder = {
  path: string;
  default_path: string;
  /** Set by an argument or environment variable */
  fixed: boolean;
  /** Such as when the external disk is not connected */
  missing: boolean;
  free_bytes: number | null;
  /** `cleaning`: everything is there already, and the old files are being deleted. */
  moving: { path: string; progress: number; cleaning: boolean } | null;
  /** Why the last move did not work */
  error: ApiError | null;
};
export type FolderCheck = {
  /** The folder that will be used, which may be a new one inside the given one */
  path: string;
  bytes: number;
  free_bytes: number | null;
  fits: boolean;
};
export type StorageCapabilities = {
  configured: boolean;
  mode: RemoteStorageMode;
  url: string;
  reachable: boolean;
  readable: boolean;
  webdav: boolean;
  writable: boolean;
  error: string | null;
};
export type SongSyncResult = {
  song_id: string;
  downloaded: string[];
  uploaded: string[];
  skipped: string[];
  conflicts: string[];
  errors: string[];
};
export type FileConflict = {
  song_id: string;
  file: string;
  reason: string;
  local_bytes: number | null;
  remote_bytes: number | null;
  local_modified_ms: number | null;
  remote_modified_ms: number | null;
};
export type FileError = {
  song_id: string | null;
  file: string | null;
  message: string;
};
export type SyncCounts = {
  songs: number;
  downloaded: number;
  uploaded: number;
  skipped: number;
  conflicts: number;
  errors: number;
};
export type SyncReport = {
  /** prefetch, sync or upload */
  kind: string;
  started_at: number;
  finished_at: number;
  songs: SongSyncResult[];
  conflicts: FileConflict[];
  errors: FileError[];
  counts: SyncCounts;
};
export type SyncJobStatus = {
  kind: string;
  started_at: number;
  finished_at: number | null;
  running: boolean;
  songs_total: number;
  songs_done: number;
  cancel_requested: boolean;
};
export type RemoteStorageStatus = {
  configured: boolean;
  enabled: boolean;
  mode: RemoteStorageMode;
  url: string;
  capabilities: StorageCapabilities | null;
  last_sync: SyncReport | null;
  job?: SyncJobStatus | null;
};
export type TokenScope = 'read' | 'control';
export type ApiToken = {
  id: string;
  name: string;
  scope: TokenScope;
  created_at: number;
  last_used_at: number | null;
  expires_at: number | null;
};
/** `monitor` may be absent: older servers have only `voice_change_audible`. */
export type AudioStatus = {
  voice_change_audible: boolean;
  monitor?: MonitorMode;
  /** Current level of each microphone */
  levels?: { mic_id: string; rms_db: number }[];
};

export type CookieSite = 'youtube' | 'bilibili';
/** Status only, not the contents. `signed_in` false means the file holds no sign-in data. */
export type Cookies = {
  platform: CookieSite;
  added_at: number | null;
  signed_in: boolean;
  expires_at: number | null;
};

export const upkeep = {
  cookies: () => get<Cookies[]>('/import/cookies'),
  putCookies: (p: CookieSite, file: Blob) =>
    upload<Cookies[]>('PUT', `/import/cookies/${p}`, file, 'text/plain'),
  deleteCookies: (p: CookieSite) => del<Cookies[]>(`/import/cookies/${p}`),
  connectServer: (b: ConnectMusicServer) => post<MusicServer>('/import/servers', b),
  checkServer: (id: string) => post<void>(`/import/servers/${id}/check`),
  removeServer: (id: string) => del(`/import/servers/${id}`),
  /** The code to enter at plex.tv/link. */
  plexCode: () => post<PlexPin>('/import/plex'),
  /** `machines` is null until the code has been entered. */
  plexSignIn: (id: string) => get<PlexSignIn>(`/import/plex/${id}`),
  tools: (check = false) => get<ToolInfo[]>('/tools', check ? { check: true } : undefined),
  updateTool: (id: ToolId) => post<ToolInfo[]>(`/tools/${id}/update`),
  rollbackTool: (id: ToolId) => post<ToolInfo[]>(`/tools/${id}/rollback`),
  storage: () => get<StorageUse>('/storage'),
  remoteStatus: () => get<RemoteStorageStatus>('/storage/status'),
  remoteProbe: () => post<StorageCapabilities>('/storage/probe'),
  remotePrefetch: () => post<SyncJobStatus>('/storage/prefetch'),
  remoteSync: () => post<SyncJobStatus>('/storage/sync'),
  remoteUpload: () => post<SyncJobStatus>('/storage/upload'),
  remoteJob: () => get<SyncJobStatus | null>('/storage/job'),
  remoteCancel: () => del('/storage/job'),
  remoteResolve: (b: { song_id: string; file: string; keep: 'local' | 'remote' }) =>
    post<void>('/storage/resolve', b),
  rescan: () => post<{ songs: number }>('/library/rescan'),
  tokens: () => get<ApiToken[]>('/tokens'),
  /** `token` can be seen only this once. */
  createToken: (b: { name: string; scope: TokenScope; expires_days?: number }) =>
    post<ApiToken & { token: string }>('/tokens', b),
  deleteToken: (id: string) => del(`/tokens/${id}`),
  /** Delete and reinstall the Python environment. Progress is under `python-env` in `modelPlan`. */
  repairPython: () => post<DownloadPlan>('/models/python-env/repair'),
  /** null when the host is not using the native audio engine. */
  audioStatus: () => get<AudioStatus | null>('/audio/status'),
};
