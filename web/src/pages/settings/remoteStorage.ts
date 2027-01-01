import type { RemoteStorageSettings } from '@/lib/api';

export const REMOTE_CACHE_MIN = 1;
export const REMOTE_CACHE_MAX = 100;
export type UrlProblem = 'required' | 'bad';

/** Check a remote storage URL the same way as the server: only http(s) addresses are accepted. */
export function urlProblem(url: string): UrlProblem | null {
  const v = url.trim();
  if (!v) return 'required';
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

export type RemoteStorageChange = Partial<RemoteStorageSettings>;

/** Patch for the settings store; fields not given keep their current value. */
export const patch = (change: RemoteStorageChange): { remote_storage: RemoteStorageChange } => ({
  remote_storage: change,
});
