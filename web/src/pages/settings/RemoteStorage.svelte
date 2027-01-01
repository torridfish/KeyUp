<script lang="ts">
  import { t } from '@/lib/i18n';
  import Stepper from '@/lib/ui/Stepper.svelte';
  import Row from './Row.svelte';
  import { patch, REMOTE_CACHE_MAX, REMOTE_CACHE_MIN, urlProblem } from './remoteStorage';
  import { label } from './sections';
  import { store } from './store.svelte';
  import Switch from './Switch.svelte';
  import TextRow from './TextRow.svelte';

  const r = $derived(store.s!.remote_storage);
  const check = (v: string) => {
    const p = urlProblem(v);
    return p === null
      ? null
      : t(p === 'required' ? 'settings.remote.url_required' : 'settings.remote.url_bad');
  };
</script>

<Switch
  id="remote_enabled"
  checked={r.enabled}
  onchange={(v) => store.save(patch({ enabled: v }))}
/>
<TextRow
  id="remote_url"
  value={r.url}
  placeholder={t('settings.remote.url_placeholder')}
  inputmode="url"
  {check}
  onsave={(v) =>
    store.save(patch({ url: v }), {
      errors: { invalid_input: t('settings.remote.url_bad') },
    })}
/>
<TextRow
  id="remote_token"
  value=""
  type="password"
  placeholder={t('settings.remote.token_placeholder')}
  clear
  onsave={(v) => store.save(patch({ token: v }))}
/>
<Row id="remote_cache_songs">
  <Stepper
    label={label('remote_cache_songs')}
    min={REMOTE_CACHE_MIN}
    max={REMOTE_CACHE_MAX}
    value={r.cache_songs}
    format={(v) => t('settings.remote.cache_songs', { n: v })}
    onchange={(v) => store.save(patch({ cache_songs: v }))}
  />
</Row>
