import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { AppSettings } from '@/lib/api';
import { t } from '@/lib/i18n';
import { toast } from '@/lib/state/toast.svelte';
import { patch } from './remoteStorage';
import { store } from './store.svelte';

const net = vi.hoisted(() => ({
  patchSettings: vi.fn(),
}));
vi.mock('@/lib/api', async (real) => ({
  ...(await real<object>()),
  api: { patchSettings: net.patchSettings },
}));
vi.mock('@/lib/state/session.svelte', () => ({ session: { reload: vi.fn() } }));
vi.mock('@/lib/state/toast.svelte', () => ({ toast: vi.fn() }));

const settings = (remote: Partial<AppSettings['remote_storage']> = {}) =>
  ({
    remote_storage: {
      enabled: false,
      url: '',
      mode: 'http' as const,
      token: '',
      has_token: false,
      token_dropped: false,
      username: '',
      password: '',
      has_password: false,
      password_dropped: false,
      cache_songs: 3,
      ...remote,
    },
  }) as unknown as AppSettings;

describe('settings store', () => {
  beforeEach(() => {
    store.s = settings();
    vi.mocked(toast).mockClear();
    net.patchSettings.mockReset();
  });

  it('shows a notice when the storage host change dropped the saved token', async () => {
    net.patchSettings.mockResolvedValueOnce(settings({ token_dropped: true }));
    expect(await store.save(patch({ url: 'https://other.example' }))).toBe(true);
    expect(vi.mocked(toast)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(toast).mock.calls[0][0]).toBe(t('settings.remote.token_dropped'));
  });

  it('does not show the notice when no token was dropped', async () => {
    net.patchSettings.mockResolvedValueOnce(settings({ has_token: true }));
    expect(await store.save(patch({ token: 'secret' }))).toBe(true);
    expect(vi.mocked(toast)).not.toHaveBeenCalled();
  });

  it('shows a notice when the storage host change dropped the saved WebDAV password', async () => {
    net.patchSettings.mockResolvedValueOnce(settings({ password_dropped: true }));
    expect(await store.save(patch({ url: 'https://other.example' }))).toBe(true);
    expect(vi.mocked(toast)).toHaveBeenCalledTimes(1);
    expect(vi.mocked(toast).mock.calls[0][0]).toBe(t('settings.remote.password_dropped'));
  });

  it('shows both notices when both stored secrets were dropped', async () => {
    net.patchSettings.mockResolvedValueOnce(
      settings({ token_dropped: true, password_dropped: true }),
    );
    expect(await store.save(patch({ url: 'https://other.example' }))).toBe(true);
    expect(vi.mocked(toast)).toHaveBeenCalledTimes(2);
  });
});
