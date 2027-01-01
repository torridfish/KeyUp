import { describe, expect, it } from 'vitest';
import type { Song } from '@/lib/api';
import { find, SECTIONS, canOpen } from './sections';
import { limited, proxyOk } from './proxy';
import { biggestSongs, groups, part, sameDisk } from './storage';

const use = {
  categories: [
    { id: 'video', bytes: 5 },
    { id: 'stems', bytes: 3 },
    { id: 'models', bytes: 7 },
    { id: 'tools', bytes: 1 },
    { id: 'recordings', bytes: 0 },
    { id: 'uploads', bytes: 2 },
    { id: 'database', bytes: 1 },
    { id: 'something-new', bytes: 4 },
  ],
  total: 23,
  library_free: 1e11,
  data_free: 1e11 + 1e6,
};
describe('storage', () => {
  it('merges the categories, keeps unknown ones and leaves out empty ones', () => {
    const g = groups(use);
    expect(g).toEqual([
      { id: 'songs', bytes: 8 },
      { id: 'models', bytes: 8 },
      { id: 'cache', bytes: 2 },
      { id: 'other', bytes: 5 },
    ]);
    expect(g.reduce((n, x) => n + x.bytes, 0)).toBe(use.total);
    expect(part(use, 'video')).toBe(5);
    expect(part(use, 'original')).toBe(0);
  });
  it('knows when both folders are on one disk', () => {
    expect(sameDisk(use)).toBe(true);
    expect(sameDisk({ ...use, data_free: 4e10 })).toBe(false);
    expect(sameDisk({ ...use, data_free: null })).toBe(true);
  });
  const song = (
    id: string,
    stems: number,
    video = 0,
    cover = 0,
  ): Pick<Song, 'id' | 'stems' | 'video' | 'cover'> => ({
    id,
    stems: stems
      ? {
          instrumental: { path: 'instrumental.flac', mime: 'audio/flac', bytes: stems, gain_db: 0 },
        }
      : {},
    video: video ? { path: 'video.mp4', mime: 'video/mp4', bytes: video, gain_db: 0 } : null,
    cover: cover ? { path: 'cover.jpg', mime: 'image/jpeg', bytes: cover, gain_db: 0 } : null,
  });
  it('takes the largest songs from the local sizes the server counted', () => {
    const local = {
      ...use,
      songs: [
        { id: 'a', bytes: 10 },
        { id: 'b', bytes: 50 },
        { id: 'c', bytes: 30 },
      ],
    };
    const songs = [song('a', 999, 999, 999), song('b', 1), song('c', 5)];
    expect(biggestSongs(local, songs).map((x) => [x.song.id, x.bytes])).toEqual([
      ['b', 50],
      ['c', 30],
      ['a', 10],
    ]);
    expect(biggestSongs(local, songs, 2).map((x) => x.song.id)).toEqual(['b', 'c']);
  });
  it('falls back to the sizes in the song list for older servers', () => {
    const songs = [song('a', 1, 2, 3), song('b', 10, 0, 0), song('c', 0, 8, 1)];
    expect(biggestSongs(use, songs).map((x) => [x.song.id, x.bytes])).toEqual([
      ['b', 10],
      ['c', 9],
      ['a', 6],
    ]);
  });
  it('does not use the metadata sizes when the server reports local sizes', () => {
    const local = {
      ...use,
      songs: [
        { id: 'a', bytes: 0 },
        { id: 'b', bytes: 3 },
      ],
    };
    const songs = [song('a', 999, 999, 999), song('b', 1), song('c', 5)];
    expect(biggestSongs(local, songs).map((x) => x.bytes)).toEqual([3, 0, 0]);
  });
});
describe('proxy', () => {
  it('needs a scheme that the server knows', () => {
    for (const v of [
      '',
      'http://127.0.0.1:8080',
      'https://a.example',
      'socks5://127.0.0.1:1080',
      'socks5h://u:p@h:1',
    ])
      expect(proxyOk(v), v).toBe(true);
    for (const v of ['127.0.0.1:8080', 'localhost:8080', 'ftp://a', 'http://'])
      expect(proxyOk(v), v).toBe(false);
  });
  it('only http reaches every site', () => {
    expect(limited('http://a:1')).toBe(false);
    expect(limited('HTTP://a:1')).toBe(false);
    expect(limited('https://a:1')).toBe(true);
    expect(limited('socks5://a:1')).toBe(true);
    expect(limited('')).toBe(false);
  });
});
describe('who sees the API settings', () => {
  const api = SECTIONS.find((s) => s.id === 'api')!,
    models = SECTIONS.find((s) => s.id === 'models')!;
  it('members only see their own part', () => {
    expect([
      canOpen(api, true, false),
      canOpen(api, false, true),
      canOpen(api, false, false),
      canOpen(models, false, true),
    ]).toEqual([true, true, false, false]);
    expect(find('憑證', false, true).map((x) => x.id)).toContain('tokens');
    expect(find('憑證', false, false).map((x) => x.id)).not.toContain('tokens');
    expect(find('公開', false, true).map((x) => x.id)).not.toContain('f_public_api');
  });
});
