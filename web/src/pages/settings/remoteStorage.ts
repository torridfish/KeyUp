import type { RemoteStorageMode, RemoteStorageSettings, StorageCapabilities } from '@/lib/api';

export const REMOTE_CACHE_MIN = 1;
export const REMOTE_CACHE_MAX = 1000;
export type UrlProblem = 'bad';

/**
 * Check a remote storage URL the same way as the server: an empty URL is allowed and falls back
 * to the environment configuration; otherwise only an http(s) address with a host and without a
 * username, password, query or fragment is accepted.
 */
export function urlProblem(url: string): UrlProblem | null {
  const v = url.trim();
  if (!v) return null;
  if (/[?#]/.test(v)) return 'bad';
  try {
    const u = new URL(v);
    if (!['http:', 'https:'].includes(u.protocol) || !u.hostname) return 'bad';
    if (u.username || u.password) return 'bad';
    return null;
  } catch {
    return 'bad';
  }
}

export const clampCacheSongs = (n: number) =>
  Math.min(REMOTE_CACHE_MAX, Math.max(REMOTE_CACHE_MIN, Math.trunc(n) || REMOTE_CACHE_MIN));

export type RemoteStorageChange = Partial<Omit<RemoteStorageSettings, 'token' | 'password'>> & {
  token?: string | null;
  password?: string | null;
};

/** Patch for the settings store; fields not given keep their current value. */
export const patch = (change: RemoteStorageChange): { remote_storage: RemoteStorageChange } => ({
  remote_storage: change,
});

export type CapabilityState = 'unknown' | 'unreachable' | 'read_only' | 'writable';

/** Probe result, or the mode alone when it has not been probed yet. */
export function capabilityState(caps: StorageCapabilities | null | undefined): CapabilityState {
  if (!caps) return 'unknown';
  if (!caps.reachable) return 'unreachable';
  return caps.writable ? 'writable' : 'read_only';
}

/** Writes are only allowed for WebDAV and a writable gateway; HTTP stays read-only. */
export function canWrite(
  mode: RemoteStorageMode,
  caps: StorageCapabilities | null | undefined,
): boolean {
  return mode === 'webdav' && (!caps || caps.writable);
}
