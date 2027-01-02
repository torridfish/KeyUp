import { describe, expect, it } from 'vitest';
import {
  canWrite,
  capabilityState,
  clampCacheSongs,
  patch,
  REMOTE_CACHE_MAX,
  REMOTE_CACHE_MIN,
  urlProblem,
} from './remoteStorage';
import type { StorageCapabilities } from '@/lib/api';
import { find } from './sections';

describe('remote storage settings', () => {
  it('accepts only http(s) storage URLs', () => {
    expect(urlProblem('')).toBeNull();
    expect(urlProblem('   ')).toBeNull();
    expect(urlProblem('https://storage.example.com/base')).toBeNull();
    expect(urlProblem('http://127.0.0.1:9999')).toBeNull();
    for (const bad of [
      'storage.example.com',
      'ftp://storage.example.com',
      'https://',
      'https://user@storage.example.com',
      'https://:password@storage.example.com',
      'https://user:password@storage.example.com',
      'https://storage.example.com?x=1',
      'https://storage.example.com/#top',
    ])
      expect(urlProblem(bad), bad).toBe('bad');
  });

  it('keeps the cache song count in range', () => {
    expect(clampCacheSongs(0)).toBe(REMOTE_CACHE_MIN);
    expect(clampCacheSongs(-3)).toBe(REMOTE_CACHE_MIN);
    expect(clampCacheSongs(5)).toBe(5);
    expect(clampCacheSongs(1000)).toBe(REMOTE_CACHE_MAX);
    expect(clampCacheSongs(5000)).toBe(REMOTE_CACHE_MAX);
  });

  it('builds a settings patch that can be passed to the store', () => {
    expect(patch({ enabled: true, url: 'https://storage.example.com' })).toEqual({
      remote_storage: { enabled: true, url: 'https://storage.example.com' },
    });
    expect(patch({ mode: 'webdav', username: 'alice', password: 'pw' })).toEqual({
      remote_storage: { mode: 'webdav', username: 'alice', password: 'pw' },
    });
    expect(patch({ password: null })).toEqual({
      remote_storage: { password: null },
    });
    expect(patch({ token: '' })).toEqual({ remote_storage: { token: '' } });
    expect(patch({ token: null })).toEqual({ remote_storage: { token: null } });
  });

  it('detects WebDAV writability and read-only HTTP storage', () => {
    const caps = (
      mode: StorageCapabilities['mode'],
      writable: boolean,
      reachable = true,
    ): StorageCapabilities => ({
      configured: true,
      mode,
      url: 'https://storage.example.com',
      reachable,
      readable: reachable,
      webdav: mode === 'webdav',
      writable,
      error: null,
    });
    expect(capabilityState(null)).toBe('unknown');
    expect(capabilityState(caps('http', false))).toBe('read_only');
    expect(capabilityState(caps('webdav', false))).toBe('read_only');
    expect(capabilityState(caps('webdav', true))).toBe('writable');
    expect(capabilityState(caps('webdav', false, false))).toBe('unreachable');
    expect(canWrite('http', null)).toBe(false);
    expect(canWrite('http', caps('http', false))).toBe(false);
    expect(canWrite('webdav', null)).toBe(true);
    expect(canWrite('webdav', caps('webdav', true))).toBe(true);
    expect(canWrite('webdav', caps('webdav', false))).toBe(false);
  });

  it('is searchable from the settings page', () => {
    const found = find('remote storage', true);
    expect(found.map((x) => x.section)).toContain('library');
    const ids = found
      .filter((x) => x.section === 'library')
      .map((x) => x.id)
      .sort();
    expect(ids).toEqual(
      expect.arrayContaining([
        'remote_actions',
        'remote_cache_songs',
        'remote_enabled',
        'remote_mode',
        'remote_password',
        'remote_status',
        'remote_token',
        'remote_url',
        'remote_username',
      ]),
    );
    expect(find('webdav sync', true).map((x) => x.section)).toContain('library');
  });
});
