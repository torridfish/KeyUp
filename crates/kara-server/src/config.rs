use crate::services::Services;
use kara_core::{RemoteStorageSettings, Scenario};
use std::{
    net::IpAddr,
    path::{Path, PathBuf},
    str::FromStr,
};

/// An address or a network range, e.g. `172.30.78.2`, `172.30.78.0/24`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Range {
    ip: IpAddr,
    bits: u32,
}
impl FromStr for Range {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        let (ip, bits) = s.trim().split_once('/').map_or((s.trim(), None), |(a, b)| (a, Some(b)));
        let ip =
            ip.parse::<IpAddr>().map_err(|_| format!("{s} is not an IP address"))?.to_canonical();
        let max = if ip.is_ipv4() { 32 } else { 128 };
        let bits = match bits {
            None => max,
            Some(b) => b
                .parse()
                .ok()
                .filter(|b| *b <= max)
                .ok_or_else(|| format!("{s} has a wrong prefix length"))?,
        };
        Ok(Self { ip, bits })
    }
}
impl Range {
    pub fn contains(&self, ip: IpAddr) -> bool {
        let (a, b, size) = match (self.ip, ip.to_canonical()) {
            (IpAddr::V4(a), IpAddr::V4(b)) => (u32::from(a) as u128, u32::from(b) as u128, 32),
            (IpAddr::V6(a), IpAddr::V6(b)) => (u128::from(a), u128::from(b), 128),
            _ => return false,
        };
        self.bits == 0 || (a ^ b) >> (size - self.bits) == 0
    }
}

/// One remote storage: a base URL, its mode and optional credentials.
#[derive(Debug, Clone, PartialEq, serde::Deserialize)]
pub struct MediaSourceConfig {
    pub url: String,
    #[serde(default)]
    pub token: Option<String>,
    /// HTTP (read-only) or WebDAV. Environment catalogs without a mode keep the old HTTP
    /// behaviour.
    #[serde(default)]
    pub mode: kara_core::RemoteStorageMode,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
}
impl MediaSourceConfig {
    pub fn http(url: impl Into<String>, token: Option<String>) -> Self {
        Self {
            url: url.into(),
            token,
            mode: kara_core::RemoteStorageMode::Http,
            username: None,
            password: None,
        }
    }
}
/// Optional per-song overrides selecting a storage source for metadata or media.
#[derive(Debug, Clone, Default, PartialEq, serde::Deserialize)]
pub struct SongStorageConfig {
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub metadata_source: Option<String>,
    #[serde(default)]
    pub media_source: Option<String>,
}
/// A local JSON catalog describing several generic HTTP storage sources.
#[derive(Debug, Clone, Default, serde::Deserialize)]
pub struct StorageCatalog {
    #[serde(default)]
    pub default_source: Option<String>,
    #[serde(default)]
    pub sources: std::collections::HashMap<String, MediaSourceConfig>,
    #[serde(default)]
    pub songs: std::collections::HashMap<String, SongStorageConfig>,
}
/// Select the source used for global storage operations (probe, status, sync) without choosing
/// an arbitrary `HashMap` entry. Per-song catalog overrides are considered when they all point at
/// one source; ambiguous catalogs return `None` instead of guessing.
pub fn default_source_name(cfg: &MediaCacheConfig) -> Option<&str> {
    if let Some(name) = cfg.default_source.as_deref()
        && cfg.sources.contains_key(name)
    {
        return Some(name);
    }
    let mut referenced = std::collections::BTreeSet::new();
    for song in cfg.songs.values() {
        for name in
            [song.source.as_deref(), song.metadata_source.as_deref(), song.media_source.as_deref()]
                .into_iter()
                .flatten()
        {
            if cfg.sources.contains_key(name) {
                referenced.insert(name);
            }
        }
    }
    if referenced.len() == 1 {
        return referenced.into_iter().next();
    }
    if cfg.sources.len() == 1 {
        return cfg.sources.keys().next().map(String::as_str);
    }
    None
}

/// Options for remote media: metadata stays in the library folder, while large media files are
/// downloaded on demand and cached locally.
#[derive(Debug, Clone, PartialEq)]
pub struct MediaCacheConfig {
    /// Named HTTP storage sources. Files are requested as `<url>/<song id>/<name>`.
    pub sources: std::collections::HashMap<String, MediaSourceConfig>,
    /// Source used when a song has no override.
    pub default_source: Option<String>,
    /// Per-song source overrides.
    pub songs: std::collections::HashMap<String, SongStorageConfig>,
    /// Maximum number of songs whose media files may stay in the local cache.
    pub cache_songs: usize,
}
/// Build the media cache configuration from the settings page. When remote storage is disabled or
/// has no URL, the environment/catalog configuration is used instead.
pub fn media_cache_config(
    settings: &RemoteStorageSettings,
    fallback: Option<MediaCacheConfig>,
) -> Option<MediaCacheConfig> {
    let url = settings.url.trim().trim_end_matches('/');
    if !settings.enabled || url.is_empty() {
        return fallback;
    }
    let token = Some(settings.token.trim().to_owned()).filter(|t| !t.is_empty());
    let username = Some(settings.username.trim().to_owned()).filter(|u| !u.is_empty());
    let password = Some(settings.password.trim().to_owned()).filter(|p| !p.is_empty());
    Some(MediaCacheConfig {
        sources: std::collections::HashMap::from([(
            "settings".to_owned(),
            MediaSourceConfig {
                url: url.to_owned(),
                token,
                mode: settings.mode,
                username,
                password: password,
            },
        )]),
        default_source: Some("settings".to_owned()),
        songs: std::collections::HashMap::new(),
        cache_songs: settings.cache_songs.max(1) as usize,
    })
}
/// Options for demo data.
#[derive(Debug, Clone, Default)]
pub struct DemoOptions {
    /// Stop at the first-time setup screen, for developing the setup flow.
    pub setup: bool,
    /// Drive the stage with fake native audio, which sends pitch and scores automatically.
    pub native_audio: bool,
}
#[derive(Clone)]
pub struct ServerConfig {
    pub data_dir: PathBuf,
    pub models_dir: PathBuf,
    /// Overrides the port in the config file; 0 picks one automatically (for tests).
    pub port: Option<u16>,
    pub https_port: Option<u16>,
    /// Overrides the bind address; by default decided by the "local network" setting.
    pub bind: Option<IpAddr>,
    /// The scenario defaults used when not set up yet.
    pub scenario: Option<Scenario>,
    /// No screen: print the one-time setup code on the console.
    pub headless: bool,
    /// Running embedded in the desktop app.
    pub embedded: bool,
    pub demo: Option<DemoOptions>,
    /// Remote media source + local LRU cache settings.
    pub media_cache: Option<MediaCacheConfig>,
    /// The frontend is served by the Vite development server instead, e.g. http://localhost:5173.
    pub dev_proxy: Option<String>,
    pub allow_hosts: Vec<String>,
    /// Additional allowed web origins (cross-origin API calls).
    pub allow_origins: Vec<String>,
    pub mdns: bool,
    /// Trust connections from 127.0.0.1 as "operating in front of the host". Turn this off when
    /// exposing publicly through a plain TCP tunnel.
    pub trust_local: bool,
    /// Reverse proxies that are not on this machine. Only source addresses forwarded by them are
    /// used.
    pub trusted_proxies: Vec<Range>,
    /// A forwarded address among these stands for many people (e.g. a Docker gateway) and is always
    /// treated as outside.
    pub shared_addresses: Vec<Range>,
    /// Queries free disk space; replaced in tests.
    pub disk_free: fn(&Path) -> Option<u64>,
    /// In place of `https://plex.tv`, for tests.
    pub plex_tv: Option<String>,
    /// Inject custom implementations for tests or when embedded.
    pub services: Option<Services>,
}
impl ServerConfig {
    pub fn peer(&self, parts: &axum::http::request::Parts) -> crate::security::Peer {
        crate::security::Peer::of(
            parts,
            self.trust_local,
            &self.trusted_proxies,
            &self.shared_addresses,
        )
    }
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        let data_dir = data_dir.into();
        Self {
            models_dir: data_dir.join("models"),
            data_dir,
            port: None,
            https_port: None,
            bind: None,
            scenario: None,
            headless: false,
            embedded: false,
            demo: None,
            media_cache: None,
            dev_proxy: None,
            allow_hosts: vec![],
            allow_origins: vec![],
            mdns: true,
            trust_local: true,
            trusted_proxies: vec![],
            shared_addresses: vec![],
            disk_free: kara_ml::disk_free_bytes,
            plex_tv: None,
            services: None,
        }
    }
    /// `KARAOKE_DATA` and `KARAOKE_MODELS`, otherwise the system folders.
    pub fn from_env() -> Self {
        let var = |k: &str| std::env::var_os(k).filter(|v| !v.is_empty()).map(PathBuf::from);
        let home = || var("HOME").unwrap_or_else(|| PathBuf::from("."));
        let data = var("KARAOKE_DATA").unwrap_or_else(|| {
            if cfg!(windows) {
                var("LOCALAPPDATA").unwrap_or_else(home).join(kara_core::PRODUCT_SLUG)
            } else if cfg!(target_os = "macos") {
                home().join("Library/Application Support").join(kara_core::PRODUCT_SLUG)
            } else {
                var("XDG_DATA_HOME")
                    .unwrap_or_else(|| home().join(".local/share"))
                    .join(kara_core::PRODUCT_SLUG)
            }
        });
        let mut c = Self::new(data);
        if let Some(m) = var("KARAOKE_MODELS") {
            c.models_dir = m;
        }
        let limit = std::env::var("KARAOKE_MEDIA_CACHE_SONGS")
            .ok()
            .and_then(|s| s.trim().parse::<usize>().ok())
            .filter(|n| *n > 0)
            .unwrap_or(3);
        if let Some(path) =
            std::env::var("KARAOKE_STORAGE_CATALOG").ok().filter(|s| !s.trim().is_empty())
        {
            match std::fs::read(&path)
                .ok()
                .and_then(|b| serde_json::from_slice::<StorageCatalog>(&b).ok())
            {
                Some(mut cat) => {
                    let names: Vec<String> = cat.sources.keys().cloned().collect();
                    for name in names {
                        let Some(url) = cat
                            .sources
                            .get(&name)
                            .map(|s| s.url.trim().trim_end_matches('/').to_owned())
                        else {
                            continue;
                        };
                        if crate::remote_storage::valid_url(&url) {
                            if let Some(source) = cat.sources.get_mut(&name) {
                                source.url = url;
                            }
                        } else {
                            tracing::error!(
                                "storage catalog source {name} has an invalid URL; ignoring it"
                            );
                            cat.sources.remove(&name);
                            if cat.default_source.as_deref() == Some(name.as_str()) {
                                cat.default_source = None;
                            }
                        }
                    }
                    c.media_cache = Some(MediaCacheConfig {
                        sources: cat.sources,
                        default_source: cat.default_source,
                        songs: cat.songs,
                        cache_songs: limit,
                    });
                }
                None => tracing::error!("cannot read storage catalog at {path}"),
            }
        } else if let Some(source) = std::env::var("KARAOKE_MEDIA_SOURCE")
            .ok()
            .map(|s| s.trim().trim_end_matches('/').to_owned())
            .filter(|s| !s.is_empty())
        {
            if !crate::remote_storage::valid_url(&source) {
                tracing::error!(
                    "KARAOKE_MEDIA_SOURCE must be an http(s) URL without credentials, query or fragment"
                );
                return c;
            }
            let token = std::env::var("KARAOKE_MEDIA_TOKEN").ok().filter(|s| !s.is_empty());
            c.media_cache = Some(MediaCacheConfig {
                sources: std::collections::HashMap::from([(
                    "default".to_owned(),
                    MediaSourceConfig::http(source, token),
                )]),
                default_source: Some("default".to_owned()),
                songs: std::collections::HashMap::new(),
                cache_songs: limit,
            });
        }
        c
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fallback() -> MediaCacheConfig {
        MediaCacheConfig {
            sources: std::collections::HashMap::from([(
                "env".to_owned(),
                MediaSourceConfig::http("https://env.example", None),
            )]),
            default_source: Some("env".to_owned()),
            songs: std::collections::HashMap::new(),
            cache_songs: 3,
        }
    }

    #[test]
    fn remote_settings_override_the_env_catalog() {
        let s = RemoteStorageSettings {
            enabled: true,
            url: " https://storage.example/base/ ".into(),
            token: " secret ".into(),
            has_token: false,
            token_dropped: false,
            cache_songs: 5,
            ..Default::default()
        };
        let cfg = media_cache_config(&s, Some(fallback())).unwrap();
        assert_eq!(cfg.default_source.as_deref(), Some("settings"));
        assert_eq!(cfg.cache_songs, 5);
        let source = cfg.sources.get("settings").unwrap();
        assert_eq!(source.url, "https://storage.example/base");
        assert_eq!(source.token.as_deref(), Some("secret"));
    }

    #[test]
    fn unset_remote_settings_fall_back_to_the_env_catalog() {
        let mut s = RemoteStorageSettings::default();
        assert_eq!(media_cache_config(&s, None), None);
        assert_eq!(media_cache_config(&s, Some(fallback())).unwrap().cache_songs, 3);
        s.enabled = true;
        assert_eq!(media_cache_config(&s, None), None);
        s.enabled = false;
        s.url = "https://ignored.example".into();
        assert!(media_cache_config(&s, Some(fallback())).unwrap().sources.contains_key("env"));
        s.enabled = true;
        s.token = "   ".into();
        let cfg = media_cache_config(&s, Some(fallback())).unwrap();
        assert_eq!(cfg.sources["settings"].token, None);
        assert_eq!(cfg.cache_songs, 3);
        s.cache_songs = 0;
        assert_eq!(media_cache_config(&s, None).unwrap().cache_songs, 1);
        s.url = "   ".into();
        assert_eq!(media_cache_config(&s, None), None);
    }

    #[test]
    fn catalog_source_selection_uses_overrides_not_arbitrary_hashmap_order() {
        let source = |url: &str| MediaSourceConfig::http(url, None);
        let song =
            |name: &str| SongStorageConfig { source: Some(name.to_owned()), ..Default::default() };
        let cfg =
            |names: &[&str], default: Option<&str>, songs: Vec<(&str, &str)>| MediaCacheConfig {
                sources: names
                    .iter()
                    .map(|n| ((*n).to_owned(), source(&format!("https://{n}.example"))))
                    .collect(),
                default_source: default.map(str::to_owned),
                songs: songs.into_iter().map(|(id, src)| (id.to_owned(), song(src))).collect(),
                cache_songs: 3,
            };
        assert_eq!(default_source_name(&cfg(&["a", "b"], Some("b"), vec![])), Some("b"));
        assert_eq!(default_source_name(&cfg(&["a", "b"], None, vec![("song-0", "a")])), Some("a"));
        assert_eq!(
            default_source_name(&cfg(&["a", "b"], None, vec![("song-0", "a"), ("song-1", "b")])),
            None
        );
        assert_eq!(default_source_name(&cfg(&["only"], None, vec![])), Some("only"));
    }
}
