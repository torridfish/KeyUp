<script lang="ts">
  import { onMount } from 'svelte';
  import {
    upkeep,
    type FileConflict,
    type FileError,
    type RemoteStorageMode,
    type RemoteStorageStatus,
    type StorageCapabilities,
    type SyncJobStatus,
    type SyncReport,
  } from '@/lib/api';
  import { t, type Key } from '@/lib/i18n';
  import Button from '@/lib/ui/Button.svelte';
  import Segmented from '@/lib/ui/Segmented.svelte';
  import Stepper from '@/lib/ui/Stepper.svelte';
  import Row from './Row.svelte';
  import {
    canWrite,
    capabilityState,
    clampCacheSongs,
    patch,
    REMOTE_CACHE_MAX,
    REMOTE_CACHE_MIN,
    urlProblem,
  } from './remoteStorage';
  import { label } from './sections';
  import { errorText, store } from './store.svelte';
  import Switch from './Switch.svelte';
  import TextRow from './TextRow.svelte';

  const r = $derived(store.s!.remote_storage);
  const check = (v: string) => (urlProblem(v) === null ? null : t('settings.remote.url_bad'));
  let status = $state<RemoteStorageStatus | null>(null);
  const configured = $derived(
    !!status?.configured || (!!r.enabled && !!r.url.trim()),
  );
  const shownUrl = $derived(
    !!r.enabled && !!r.url.trim() ? r.url.trim() : (status?.url ?? ''),
  );
  const shownMode = $derived(
    !!r.enabled && !!r.url.trim() ? r.mode : (status?.mode ?? r.mode),
  );
  let caps = $state<StorageCapabilities | null>(null);
  let report = $state<SyncReport | null>(null);
  let job = $state<SyncJobStatus | null>(null);
  let busy = $state<'' | 'probe' | 'prefetch' | 'sync' | 'upload' | 'resolve'>('');
  let failure = $state<string | null>(null);
  const cap = $derived(caps ? capabilityState(caps) : shownMode === 'http' ? 'read_only' : 'unknown');
  const write = $derived(canWrite(shownMode, caps));

  async function refreshStatus() {
    const st = await upkeep.remoteStatus();
    status = st;
    caps = st.capabilities;
    report = st.last_sync;
    job = st.job ?? null;
  }

  onMount(() => {
    void (async () => {
      try {
        await refreshStatus();
      } catch {
        /* The status row stays empty until the first probe. */
      }
    })();
  });

  async function waitForJob() {
    while (job?.running) {
      await new Promise((resolve) => setTimeout(resolve, 400));
      await refreshStatus();
    }
    await refreshStatus();
  }

  async function run(kind: 'probe' | 'prefetch' | 'sync' | 'upload') {
    if (busy || job?.running) return;
    busy = kind;
    failure = null;
    try {
      // Wait for pending settings saves so syncing uses the URL or mode just typed.
      const saved = await store.settled();
      if (saved === false) return;
      if (kind === 'probe') {
        caps = await upkeep.remoteProbe();
      } else {
        const started =
          kind === 'prefetch'
            ? await upkeep.remotePrefetch()
            : kind === 'sync'
              ? await upkeep.remoteSync()
              : await upkeep.remoteUpload();
        job = started;
        await waitForJob();
      }
    } catch (e) {
      failure = errorText(e);
    } finally {
      busy = '';
    }
  }

  async function cancel() {
    if (!job?.running) return;
    try {
      await upkeep.remoteCancel();
      await refreshStatus();
    } catch (e) {
      failure = errorText(e);
    }
  }

  async function resolve(c: FileConflict, keep: 'local' | 'remote') {
    if (busy || job?.running) return;
    busy = 'resolve';
    failure = null;
    try {
      const saved = await store.settled();
      if (saved === false) return;
      await upkeep.remoteResolve({ song_id: c.song_id, file: c.file, keep });
      await refreshStatus();
    } catch (e) {
      failure = errorText(e);
    } finally {
      busy = '';
    }
  }

  async function save(
    p: Parameters<typeof store.save>[0],
    opts?: Parameters<typeof store.save>[1],
  ): Promise<boolean> {
    if (p.remote_storage && ('url' in p.remote_storage || 'mode' in p.remote_storage)) {
      report = null;
    }
    if (p.remote_storage) {
      caps = null;
      failure = null;
    }
    const ok = await store.save(p, opts);
    if (ok && p.remote_storage) {
      try {
        await refreshStatus();
      } catch {
        /* Keep the optimistic state until the next refresh. */
      }
    }
    return ok;
  }

  const kindLabel = (kind: string) =>
    t(
      (kind === 'prefetch'
        ? 'settings.remote.kind_prefetch'
        : kind === 'upload'
          ? 'settings.remote.kind_upload'
          : 'settings.remote.kind_sync') as Key,
    );
  const conflictLine = (c: FileConflict) =>
    t('settings.remote.conflict_line', { song: c.song_id, file: c.file, reason: c.reason });
  const errorLine = (e: FileError) =>
    e.song_id
      ? t('settings.remote.song_error_line', {
          song: e.song_id,
          file: e.file ?? '',
          message: e.message,
        })
      : t('settings.remote.error_line', { file: e.file ?? '', message: e.message });
</script>

<Switch id="remote_enabled" checked={r.enabled} onchange={(v) => save(patch({ enabled: v }))} />
<Row id="remote_mode">
  <Segmented
    label={label('remote_mode')}
    value={r.mode}
    options={(['http', 'webdav'] as RemoteStorageMode[]).map((v) => ({
      value: v,
      label: t(`settings.remote.mode_${v}` as Key),
    }))}
    onchange={(v) => save(patch({ mode: v }))}
  />
</Row>
<TextRow
  id="remote_url"
  value={r.url}
  placeholder={t('settings.remote.url_placeholder')}
  inputmode="url"
  {check}
  onsave={(v) =>
    save(patch({ url: v }), {
      errors: { invalid_input: t('settings.remote.url_bad') },
    })}
/>
{#if r.mode === 'webdav'}
  <TextRow
    id="remote_username"
    value={r.username}
    placeholder={t('settings.remote.username_placeholder')}
    onsave={(v) => save(patch({ username: v }))}
  />
  <TextRow
    id="remote_password"
    value=""
    type="password"
    placeholder={r.has_password
      ? t('settings.remote.password_placeholder')
      : t('settings.remote.password_new_placeholder')}
    clear
    onsave={(v) => save(patch({ password: v }))}
  >
    {#if r.has_password}
      <Button variant="soft" onclick={() => save(patch({ password: null }))}>
        {t('settings.remote.remove_password')}
      </Button>
    {/if}
  </TextRow>
{/if}
<TextRow
  id="remote_token"
  value=""
  type="password"
  placeholder={r.has_token
    ? t('settings.remote.token_placeholder')
    : t('settings.remote.token_new_placeholder')}
  clear
  onsave={(v) => save(patch({ token: v }))}
>
  {#if r.has_token}
    <Button variant="soft" onclick={() => save(patch({ token: null }))}>
      {t('settings.remote.remove')}
    </Button>
  {/if}
</TextRow>
<Row id="remote_cache_songs">
  <Stepper
    label={label('remote_cache_songs')}
    min={REMOTE_CACHE_MIN}
    max={REMOTE_CACHE_MAX}
    value={clampCacheSongs(r.cache_songs)}
    format={(v) => t('settings.remote.cache_songs', { n: v })}
    onchange={(v) => save(patch({ cache_songs: clampCacheSongs(v) }))}
  />
</Row>

<Row id="remote_status" stack>
  <div class="remote-status">
    <p class="summary" data-configured={configured}>
      {configured
        ? t('settings.remote.configured_summary', {
            url: shownUrl,
            mode: t(`settings.remote.mode_${shownMode}` as Key),
          })
        : t('settings.remote.not_configured')}
    </p>
    <p class="auth-summary">
      {#if r.username.trim()}
        {t('settings.remote.auth_basic', { username: r.username.trim() })}
        {r.has_password ? t('settings.remote.password_stored') : t('settings.remote.no_password')}
      {:else if r.has_token}
        {t('settings.remote.auth_token')}
      {:else}
        {t('settings.remote.auth_none')}
      {/if}
    </p>
    <div class="badges">
      <span class="badge" data-state={cap}>
        {t(`settings.remote.mode_${shownMode}` as Key)} · {t(`settings.remote.cap_${cap}` as Key)}
      </span>
      {#if caps?.error}
        <span class="badge bad">{caps.error}</span>
      {/if}
    </div>
    {#if job?.running}
      <p class="job" role="status">
        {t('settings.remote.running', { done: job.songs_done, total: job.songs_total })}
      </p>
    {/if}
    {#if failure}
      <p class="failure" role="alert">{failure}</p>
    {/if}
    {#if report}
      <div class="report">
        <b>{t('settings.remote.last_report', { kind: kindLabel(report.kind) })}</b>
        <ul class="counts">
          <li>{t('settings.remote.count_downloaded', { n: report.counts.downloaded })}</li>
          <li>{t('settings.remote.count_uploaded', { n: report.counts.uploaded })}</li>
          <li>{t('settings.remote.count_skipped', { n: report.counts.skipped })}</li>
          <li>{t('settings.remote.count_conflicts', { n: report.counts.conflicts })}</li>
          <li>{t('settings.remote.count_errors', { n: report.counts.errors })}</li>
        </ul>
        {#if report.conflicts.length}
          <div class="issues">
            <b>{t('settings.remote.conflicts')}</b>
            <ul>
              {#each report.conflicts as c (c.song_id + '/' + c.file)}
                <li class="conflict">
                  <span>{conflictLine(c)}</span>
                  <span class="conflict-actions">
                    <Button
                      variant="soft"
                      disabled={!!busy || !!job?.running || !write}
                      onclick={() => resolve(c, 'local')}
                    >
                      {t('settings.remote.keep_local')}
                    </Button>
                    <Button
                      variant="soft"
                      disabled={!!busy || !!job?.running}
                      onclick={() => resolve(c, 'remote')}
                    >
                      {t('settings.remote.keep_remote')}
                    </Button>
                  </span>
                </li>
              {/each}
            </ul>
          </div>
        {/if}
        {#if report.errors.length}
          <div class="issues bad">
            <b>{t('settings.remote.errors')}</b>
            <ul>
              {#each report.errors as e, i (e.song_id + '/' + (e.file ?? '') + '/' + i)}
                <li>{errorLine(e)}</li>
              {/each}
            </ul>
          </div>
        {/if}
        {#if report.songs.length}
          <details>
            <summary>{t('settings.remote.songs_detail', { n: report.songs.length })}</summary>
            <ul class="songs">
              {#each report.songs as song (song.song_id)}
                <li>
                  <b>{song.song_id}</b>
                  {#if song.downloaded.length}
                    <span class="dl">
                      {t('settings.remote.song_downloaded', { files: song.downloaded.join(', ') })}
                    </span>
                  {/if}
                  {#if song.uploaded.length}
                    <span class="ul">
                      {t('settings.remote.song_uploaded', { files: song.uploaded.join(', ') })}
                    </span>
                  {/if}
                  {#if song.conflicts.length}
                    <span class="cf">
                      {t('settings.remote.song_conflicts', { files: song.conflicts.join(', ') })}
                    </span>
                  {/if}
                  {#if song.errors.length}
                    <span class="er">
                      {t('settings.remote.song_errors', { files: song.errors.join('; ') })}
                    </span>
                  {/if}
                </li>
              {/each}
            </ul>
          </details>
        {/if}
      </div>
    {/if}
  </div>
</Row>

<Row id="remote_actions" stack>
  <div class="actions">
    <Button busy={busy === 'probe'} disabled={!!busy || !!job?.running} onclick={() => run('probe')}>
      {t('settings.remote.probe')}
    </Button>
    <Button busy={busy === 'prefetch'} disabled={!!busy || !!job?.running} onclick={() => run('prefetch')}>
      {t('settings.remote.prefetch')}
    </Button>
    <Button
      variant="primary"
      busy={busy === 'sync'}
      disabled={!!busy || !!job?.running || !write}
      onclick={() => run('sync')}
    >
      {t('settings.remote.sync')}
    </Button>
    <Button busy={busy === 'upload'} disabled={!!busy || !!job?.running || !write} onclick={() => run('upload')}>
      {t('settings.remote.upload')}
    </Button>
    {#if job?.running}
      <Button variant="soft" disabled={job.cancel_requested} onclick={cancel}>
        {t('settings.remote.cancel')}
      </Button>
    {/if}
  </div>
  {#if shownMode === 'http'}
    <small>{t('settings.remote.http_readonly_hint')}</small>
  {:else if caps && !write}
    <small>{t('settings.remote.not_writable_hint')}</small>
  {/if}
</Row>

<style>
  .remote-status {
    display: flex;
    flex-direction: column;
    gap: 6px;
    font-size: var(--t-sm);
  }
  p {
    margin: 0;
  }
  .summary {
    font-weight: 700;
  }
  .auth-summary,
  .counts,
  .issues li,
  .songs li {
    color: var(--ink-2);
  }
  .badges {
    display: flex;
    flex-wrap: wrap;
    gap: 8px;
  }
  .badge {
    display: inline-flex;
    align-items: center;
    padding: 2px 10px;
    border-radius: 999px;
    background: var(--fill-2);
    font-weight: 700;
    font-size: var(--t-xs);
  }
  .badge[data-state='writable'] {
    background: color-mix(in srgb, var(--ok, #3ba55d) 25%, transparent);
  }
  .badge[data-state='unreachable'],
  .badge.bad {
    background: color-mix(in srgb, var(--bad) 22%, transparent);
  }
  .failure {
    color: var(--bad);
  }
  .job {
    color: var(--accent);
    font-weight: 700;
  }
  .conflict {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 6px 10px;
  }
  .conflict-actions {
    display: inline-flex;
    gap: 6px;
  }
  .report {
    margin-top: 4px;
    display: flex;
    flex-direction: column;
    gap: 4px;
  }
  ul {
    margin: 4px 0 0;
    padding-left: 18px;
  }
  .counts {
    display: flex;
    flex-wrap: wrap;
    gap: 4px 14px;
    list-style: none;
    padding: 0;
  }
  .issues.bad b {
    color: var(--bad);
  }
  .songs li span + span {
    margin-left: 10px;
  }
  .dl {
    color: var(--ok, #3ba55d);
  }
  .ul {
    color: var(--accent);
  }
  .cf {
    color: var(--warn);
  }
  .er {
    color: var(--bad);
  }
  .actions {
    display: flex;
    flex-wrap: wrap;
    gap: 10px;
  }
  .actions + small {
    display: block;
    margin-top: 8px;
    color: var(--ink-2);
    font-size: var(--t-xs);
  }
</style>
