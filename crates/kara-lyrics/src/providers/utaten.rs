//! UtaTen – a lyric site whose pages also carry the reading of each word (ruby).
//!
//! Personal use only: this provider is for our own local builds and is not meant for the upstream
//! project.

use super::{LyricProvider, candidate, http::Http};
use crate::{
    error::{LyricsError, Result},
    text::to_hiragana,
    types::{RawLine, RawLyrics, RubySpan, SongQuery},
};
use async_trait::async_trait;
use kara_core::{Lang, LyricCandidate, LyricOrigin};
use regex::Regex;
use std::{collections::HashSet, sync::LazyLock};

const BASE: &str = "https://utaten.com";

static ID: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[a-z]{2}\d{8}$").expect("utaten id"));
static ROW: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?s)<p class="searchResult__title">\s*<a href="/lyric/([a-z]{2}\d{8})/">\s*(.*?)\s*</a>.*?<td class="searchResult__artist">\s*<p>\s*<a[^>]*>\s*(.*?)\s*</a>"#,
    )
    .expect("utaten row")
});
static TAG: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"<[^>]+>").expect("tags"));
static BR: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)<br\s*/?>").expect("br"));
static RUBY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?s)<span class="ruby"><span class="rb">(.*?)</span><span class="rt"[^>]*>(.*?)</span></span>"#,
    )
    .expect("utaten ruby")
});
static TITLE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?s)<h2 class="newLyricTitle__main"[^>]*>\s*(.*?)\s*(?:<span|</h2>)"#)
        .expect("utaten title")
});
static ARTIST: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?s)<dt class="newLyricWork__name">.*?<a[^>]*>\s*(.*?)\s*</a>"#)
        .expect("utaten artist")
});

pub struct Utaten {
    http: Http,
}

impl Utaten {
    pub fn new(http: Http) -> Self {
        Self { http }
    }

    async fn query(&self, params: &[(&str, &str)]) -> Result<Vec<LyricCandidate>> {
        let html = self
            .http
            .text(
                self.http
                    .client()
                    .get(format!("{BASE}/search"))
                    .query(params)
                    .header(reqwest::header::REFERER, format!("{BASE}/search")),
            )
            .await?;
        Ok(parse_search(&html))
    }

    async fn search_one(&self, title: &str, artist: Option<&str>) -> Result<Vec<LyricCandidate>> {
        let mut params =
            vec![("sort", "popular_sort_asc"), ("title", title), ("show_artists", "1")];
        if let Some(a) = artist.filter(|a| !a.trim().is_empty()) {
            params.push(("artist_name", a));
        }
        let found = self.query(&params).await?;
        if !found.is_empty() || artist.is_none() {
            return Ok(found);
        }
        // The artist may be written differently here; the title alone is still worth asking.
        self.query(&[("sort", "popular_sort_asc"), ("title", title), ("show_artists", "1")]).await
    }
}

#[async_trait]
impl LyricProvider for Utaten {
    fn origin(&self) -> LyricOrigin {
        LyricOrigin::Utaten
    }

    async fn search(&self, q: &SongQuery) -> Result<Vec<LyricCandidate>> {
        let mut titles = vec![q.title.as_str()];
        titles.extend(q.title_aliases.iter().map(String::as_str).take(2));
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for title in titles {
            let found = self.search_one(title, q.artist.as_deref()).await?;
            for c in found {
                if seen.insert(c.external_id.clone()) {
                    out.push(c);
                }
            }
            if !out.is_empty() {
                break;
            }
        }
        Ok(out)
    }

    async fn fetch(&self, id: &str) -> Result<RawLyrics> {
        if !ID.is_match(id) {
            return Err(LyricsError::NotFound);
        }
        let url = format!("{BASE}/lyric/{id}/");
        let html = self.http.text(self.http.client().get(url)).await?;
        parse_lyrics(&html, id)
    }
}

fn clean(s: &str) -> String {
    let s = TAG.replace_all(s, "");
    let s = s
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#039;", "'")
        .replace("&#39;", "'")
        .replace("&rarr;", "→")
        .replace("&hellip;", "…")
        .replace("&nbsp;", " ")
        .replace("&amp;", "&");
    s.trim().to_string()
}

fn parse_search(html: &str) -> Vec<LyricCandidate> {
    ROW.captures_iter(html)
        .filter_map(|c| {
            let id = c.get(1)?.as_str().to_string();
            let title = clean(c.get(2)?.as_str());
            let artist = clean(c.get(3)?.as_str());
            if title.is_empty() {
                return None;
            }
            Some(candidate(LyricOrigin::Utaten, id, title, artist, None))
        })
        .collect()
}

/// The inside of the `<div>` whose opening tag contains `marker`, counting nested `<div>`s.
fn inner_div<'a>(html: &'a str, marker: &str) -> Option<&'a str> {
    let found = html.find(marker)?;
    let start = html[found..].find('>')? + found + 1;
    let mut depth = 1usize;
    let mut at = start;
    loop {
        let open = html[at..].find("<div").map(|k| at + k);
        let close = html[at..].find("</div>").map(|k| at + k);
        match (open, close) {
            (Some(o), Some(c)) if o < c => {
                depth += 1;
                at = o + 4;
            }
            (_, Some(c)) => {
                depth -= 1;
                if depth == 0 {
                    return Some(&html[start..c]);
                }
                at = c + 6;
            }
            (Some(o), None) => {
                depth += 1;
                at = o + 4;
            }
            (None, None) => return None,
        }
    }
}

fn parse_line(html: &str) -> Option<RawLine> {
    let mut text = String::new();
    let mut rubies = Vec::new();
    let mut at = 0;
    for m in RUBY.captures_iter(html) {
        let whole = m.get(0)?;
        text.push_str(&clean(&html[at..whole.start()]));
        let base = clean(m.get(1)?.as_str());
        let reading = clean(m.get(2)?.as_str());
        if base.is_empty() || reading.is_empty() {
            at = whole.end();
            continue;
        }
        let start = text.chars().count();
        let len = base.chars().count();
        text.push_str(&base);
        rubies.push(RubySpan { start, len, reading: to_hiragana(&reading) });
        at = whole.end();
    }
    text.push_str(&clean(&html[at..]));
    let mut line = RawLine { text, rubies, ..Default::default() };
    line.trim();
    (!line.text.is_empty()).then_some(line)
}

fn parse_lyrics(html: &str, id: &str) -> Result<RawLyrics> {
    let Some(body) = inner_div(html, r#"<div class="hiragana""#) else {
        return Err(LyricsError::Protocol("UtaTen page has no lyric body".into()));
    };
    let lines: Vec<RawLine> = BR.split(body).filter_map(parse_line).collect();
    if lines.is_empty() {
        return Err(LyricsError::NotFound);
    }
    let title = TITLE.captures(html).map(|c| clean(&c[1])).filter(|s| !s.is_empty());
    let artist = ARTIST.captures(html).map(|c| clean(&c[1])).filter(|s| !s.is_empty());
    let mut raw = RawLyrics {
        origin: LyricOrigin::Utaten,
        external_id: Some(id.to_string()),
        title,
        artist,
        lang: Some(Lang::Ja),
        lines,
        ..Default::default()
    };
    raw.update_sync();
    Ok(raw)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEARCH: &str = r#"
    <tr>
      <td>
        <p class="searchResult__title">
          <a href="/lyric/ab12345678/">
            Example Song
          </a>
        </p>
      </td>
      <td class="searchResult__artist">
        <p><a href="/artist/1/">Example Artist</a></p>
      </td>
    </tr>"#;

    const PAGE: &str = r#"
    <h2 class="newLyricTitle__main"> Example Song <span class="newLyricTitle_afterTxt">歌詞</span></h2>
    <dl class="newLyricWork"><dt class="newLyricWork__name"><h3><a href="/artist/1/"> Example Artist </a></h3></dt></dl>
    <div class="lyricBody"><div class="medium"><div class="hiragana" >
      <span class="ruby"><span class="rb">夜空</span><span class="rt" data-nosnippet>よぞら</span></span>を
      <span class="ruby"><span class="rb">見上</span><span class="rt" data-nosnippet>みあ</span></span>げる<br />
      <br />
      こんにちは<br />
    </div></div></div>"#;

    #[test]
    fn reads_search_rows() {
        let found = parse_search(SEARCH);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].external_id, "ab12345678");
        assert_eq!(found[0].title, "Example Song");
        assert_eq!(found[0].artist, "Example Artist");
        assert_eq!(found[0].origin, LyricOrigin::Utaten);
    }

    #[test]
    fn reads_lines_and_rubies() {
        let raw = parse_lyrics(PAGE, "ab12345678").unwrap();
        assert_eq!(raw.title.as_deref(), Some("Example Song"));
        assert_eq!(raw.artist.as_deref(), Some("Example Artist"));
        assert_eq!(raw.lines.len(), 2);
        assert_eq!(raw.lines[0].text, "夜空を見上げる");
        assert_eq!(
            raw.lines[0].rubies,
            vec![
                RubySpan { start: 0, len: 2, reading: "よぞら".into() },
                RubySpan { start: 3, len: 2, reading: "みあ".into() },
            ]
        );
        assert_eq!(raw.lines[1].text, "こんにちは");
        assert!(raw.lines[1].rubies.is_empty());
    }
}
