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
  import Row from './Row.svelte';
  import { canWrite, patch, urlProblem } from './remoteStorage';
  import { label } from './sections';
  import { errorText, store } from './store.svelte';
  import Switch from './Switch.svelte';
  import TextRow from './TextRow.svelte';

  const r = $derived(store.s!.remote_storage);
  const check = (v: string) => (urlProblem(v) === null ? null : t('settings.remote.url_bad'));
  let status = $state<RemoteStorageStatus | null>(null);
  const configured = $derived(!!status?.configured || (!!r.enabled && !!r.url.trim()));
  const shownUrl = $derived(!!r.enabled && !!r.url.trim() ? r.url.trim() : (status?.url ?? ''));
  const shownMode = $derived(!!r.enabled && !!r.url.trim() ? r.mode : (status?.mode ?? r.mode));
  let caps = $state<StorageCapabilities | null>(null);
  let report = $state<SyncReport | null>(null);
  let job = $state<SyncJobStatus | null>(null);
  let busy = $state<'' | 'probe' | 'prefetch' | 'sync' | 'upload' | 'resolve'>('');
  let failure = $state<string | null>(null);
  let probe = $state<'ok' | 'fail' | null>(null);
  const write = $derived(canWrite(shownMode, caps));
  let authOpen = $state(false);
  let webdavAuth = $state<'basic' | 'bearer' | null>(null);
  const hasBasic = $derived(!!r.username.trim());
  const hasStored = $derived(hasBasic || r.has_password || r.has_token);
  const modeHasAuth = $derived(r.mode === 'http' ? r.has_token : hasStored);
  const authMethod = $derived(
    webdavAuth ?? (hasBasic ? 'basic' : r.has_token ? 'bearer' : 'basic'),
  );
  const showAuth = $derived(authOpen || modeHasAuth);
  const savedAuthMethod = $derived(hasBasic ? 'basic' : r.has_token ? 'bearer' : 'basic');
  const pendingAuth = $derived(
    r.mode === 'webdav' && webdavAuth !== null && webdavAuth !== savedAuthMethod,
  );

  async function chooseMode(v: RemoteStorageMode) {
    webdavAuth = null;
    authOpen = false;
    await save(patch({ mode: v }));
  }
  function chooseWebdavAuth(v: string) {
    webdavAuth = v === 'bearer' ? 'bearer' : 'basic';
  }
  async function removeSignIn() {
    authOpen = false;
    webdavAuth = null;
    await save(patch({ username: '', token: null, password: null }));
  }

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
    probe = null;
    try {
      // Wait for pending settings saves so syncing uses the URL or mode just typed.
      const saved = await store.settled();
      if (saved === false) {
        failure = t('settings.remote.save_failed');
        return;
      }
      if (kind === 'probe') {
        caps = await upkeep.remoteProbe();
        probe = caps.error || !caps.reachable ? 'fail' : 'ok';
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
      probe = null;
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
<p class="mode-hint">{t('settings.remote.overview')}</p>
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
<Row id="remote_mode">
  <Segmented
    label={label('remote_mode')}
    value={r.mode}
    options={(['http', 'webdav'] as RemoteStorageMode[]).map((v) => ({
      value: v,
      label: t(`settings.remote.mode_${v}` as Key),
    }))}
    onchange={(v) => chooseMode(v)}
  />
</Row>
{#if r.url.trim()}
  {#if showAuth}
    {#if r.mode === 'webdav'}
      <div class="auth-method">
        <p class="field-label">{t('settings.remote.auth_method')}</p>
        <Segmented
          label={t('settings.remote.auth_method')}
          value={authMethod}
          options={[
            { value: 'basic', label: t('settings.remote.method_basic') },
            { value: 'bearer', label: t('settings.remote.method_bearer') },
          ]}
          onchange={(v) => chooseWebdavAuth(v)}
        />
        {#if pendingAuth}
          <p class="pending">{t('settings.remote.auth_not_saved')}</p>
        {/if}
      </div>
      {#if authMethod === 'basic'}
        <TextRow
          id="remote_username"
          value={r.username}
          placeholder={t('settings.remote.username_placeholder')}
          onsave={(v) => save(patch(v.trim() ? { username: v, token: null } : { username: v }))}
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
        />
      {:else}
        <TextRow
          id="remote_token"
          value=""
          type="password"
          placeholder={r.has_token
            ? t('settings.remote.token_placeholder')
            : t('settings.remote.token_new_placeholder')}
          clear
          onsave={(v) =>
            save(
              patch({
                ...(hasBasic ? { username: '', password: null } : {}),
                token: v,
              }),
            )}
        />
      {/if}
    {:else}
      <TextRow
        id="remote_token"
        value=""
        type="password"
        placeholder={r.has_token
          ? t('settings.remote.token_placeholder')
          : t('settings.remote.token_new_placeholder')}
        clear
        onsave={(v) => save(patch({ token: v }))}
      />
    {/if}
    {#if modeHasAuth}
      <div class="signin">
        <Button variant="soft" onclick={removeSignIn}>{t('settings.remote.remove_sign_in')}</Button>
      </div>
    {/if}
  {:else}
    <div class="signin">
      <Button variant="soft" onclick={() => (authOpen = true)}>
        {t('settings.remote.sign_in')}
      </Button>
    </div>
  {/if}
{/if}
{#if configured || r.url.trim()}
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
      {#if job?.running}
        <p class="job" role="status">
          {t('settings.remote.running', { done: job.songs_done, total: job.songs_total })}
        </p>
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
                        {t('settings.remote.song_downloaded', {
                          files: song.downloaded.join(', '),
                        })}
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
      <Button
        busy={busy === 'probe'}
        disabled={!configured || !!busy || !!job?.running}
        onclick={() => run('probe')}
      >
        {t('settings.remote.probe')}
      </Button>
      <Button
        busy={busy === 'prefetch'}
        disabled={!configured || !!busy || !!job?.running}
        onclick={() => run('prefetch')}
      >
        {t('settings.remote.prefetch')}
      </Button>
      {#if shownMode === 'webdav'}
        <Button
          variant="primary"
          busy={busy === 'sync'}
          disabled={!configured || !!busy || !!job?.running || !write}
          onclick={() => run('sync')}
        >
          {t('settings.remote.sync')}
        </Button>
        <Button
          busy={busy === 'upload'}
          disabled={!configured || !!busy || !!job?.running || !write}
          onclick={() => run('upload')}
        >
          {t('settings.remote.upload')}
        </Button>
      {/if}
      {#if job?.running}
        <Button variant="soft" disabled={job.cancel_requested} onclick={cancel}>
          {t('settings.remote.cancel')}
        </Button>
      {/if}
    </div>
    {#if failure}
      <p class="failure" role="alert">{failure}</p>
    {/if}
    {#if probe === 'ok'}
      <p class="probe ok" role="status">{t('settings.remote.probe_ok')}</p>
    {:else if probe === 'fail'}
      <p class="probe bad" role="alert">
        {t('settings.remote.probe_fail')}{#if caps?.error}<span>：{caps.error}</span>{/if}
      </p>
    {/if}
    {#if shownMode === 'webdav' && caps && caps.reachable && !caps.error && !caps.writable}
      <p class="failure" role="alert">{t('settings.remote.not_writable_hint')}</p>
    {/if}
    {#if !r.enabled && !configured}
      <p class="failure">{t('settings.remote.turn_on_hint')}</p>
    {/if}
  </Row>
{/if}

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
  .summary,
  .field-label {
    font-weight: 700;
  }
  .mode-hint {
    color: var(--ink-2);
    font-size: var(--t-xs);
    margin: 4px 0 8px;
  }
  .field-label {
    margin: 0 0 4px;
  }
  .pending {
    color: var(--ink-2);
    font-size: var(--t-xs);
    margin-top: 4px;
  }
  .counts,
  .issues li,
  .songs li {
    color: var(--ink-2);
  }
  .failure,
  .probe.bad {
    color: var(--bad);
  }
  .probe.ok {
    color: var(--ok, #3ba55d);
    font-weight: 700;
  }
  .probe.bad {
    font-weight: 700;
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
  .signin,
  .auth-method {
    margin-top: 8px;
  }
</style>
