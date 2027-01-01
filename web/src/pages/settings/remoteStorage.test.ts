import { describe, expect, it } from 'vitest';
import {
  clampCacheSongs,
  patch,
  REMOTE_CACHE_MAX,
  REMOTE_CACHE_MIN,
  urlProblem,
} from './remoteStorage';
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
    expect(patch({ token: '' })).toEqual({ remote_storage: { token: '' } });
    expect(patch({ token: null })).toEqual({ remote_storage: { token: null } });
  });

  it('is searchable from the settings page', () => {
    const found = find('remote storage', true);
    expect(found.map((x) => x.section)).toContain('remote_storage');
    expect(
      found
        .filter((x) => x.section === 'remote_storage')
        .map((x) => x.id)
        .sort(),
    ).toEqual(['remote_cache_songs', 'remote_enabled', 'remote_token', 'remote_url']);
  });
});
