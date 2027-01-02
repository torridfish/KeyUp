import type { Song, StorageUse } from '@/lib/api';

export type Group = 'songs' | 'models' | 'recordings' | 'backgrounds' | 'cache' | 'other';
const GROUP: Record<string, Group> = {
  video: 'songs',
  stems: 'songs',
  original: 'songs',
  song_data: 'songs',
  models: 'models',
  worker: 'models',
  tools: 'models',
  recordings: 'recordings',
  backgrounds: 'backgrounds',
  cache: 'cache',
  uploads: 'cache',
};
export const PARTS = ['video', 'stems', 'original', 'song_data'] as const;
/**
 * Merge the server's categories into a few that users understand; those using no space are not
 * listed.
 */
export function groups(use: StorageUse): { id: Group; bytes: number }[] {
  const sum = new Map<Group, number>();
  for (const c of use.categories) {
    const g = GROUP[c.id] ?? 'other';
    sum.set(g, (sum.get(g) ?? 0) + c.bytes);
  }
  return (['songs', 'models', 'recordings', 'backgrounds', 'cache', 'other'] as const).flatMap(
    (id) => {
      const bytes = sum.get(id) ?? 0;
      return bytes > 0 ? [{ id, bytes }] : [];
    },
  );
}
export const part = (use: StorageUse, id: string) =>
  use.categories.find((c) => c.id === id)?.bytes ?? 0;
/**
 * Other programs and the system also change the free space, so a very small difference means the
 * same disk.
 */
export const sameDisk = (use: StorageUse) =>
  use.library_free === null ||
  use.data_free === null ||
  Math.abs(use.library_free - use.data_free) < 5e7;
type SongFiles = Pick<Song, 'id' | 'stems' | 'video' | 'cover'>;
/**
 * Songs taking the most space. New servers report the local size of each song folder; older
 * servers have no `songs` field, so fall back to the sizes recorded in the song list.
 */
export function biggestSongs<T extends SongFiles>(
  use: StorageUse,
  songs: T[],
  limit = 5,
): { song: T; bytes: number }[] {
  const local = use.songs ? new Map(use.songs.map((s) => [s.id, s.bytes])) : null;
  return songs
    .map((song) => ({
      song,
      bytes: local
        ? (local.get(song.id) ?? 0)
        : Object.values(song.stems).reduce((x, f) => x + (f?.bytes ?? 0), 0) +
          (song.video?.bytes ?? 0) +
          (song.cover?.bytes ?? 0),
    }))
    .sort((x, y) => y.bytes - x.bytes)
    .slice(0, limit);
}
