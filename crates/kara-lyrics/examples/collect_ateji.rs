//! Collects words whose ruby on UtaTen differs from the dictionary reading, and adds them to
//! `data/ja.ateji.tsv`.
//!
//! ```text
//! cargo run -p kara-lyrics --example collect_ateji -- <title> <artist>
//! cargo run -p kara-lyrics --example collect_ateji -- --id sa15102704
//! cargo run -p kara-lyrics --example collect_ateji -- <title> <artist> --dry-run
//! ```
//!
//! Personal use only.

use kara_lyrics::{
    LyricProvider, SongQuery,
    providers::{http::Http, utaten::Utaten},
    readings::ja,
};
use std::{fs, path::PathBuf, time::Duration};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut id: Option<String> = None;
    let mut title: Option<String> = None;
    let mut artist = String::new();
    let mut list = PathBuf::from("crates/kara-lyrics/data/ja.ateji.tsv");
    let mut dry = false;
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--id" => id = args.next(),
            "--list" => list = PathBuf::from(args.next().ok_or("--list needs a path")?),
            "--dry-run" => dry = true,
            s if title.is_none() => title = Some(s.to_string()),
            s => artist = s.to_string(),
        }
    }

    let http = Http::new(Duration::from_secs(20))?;
    let utaten = Utaten::new(http);
    let raw = match id {
        Some(id) => utaten.fetch(&id).await?,
        None => {
            let title = title.ok_or("usage: collect_ateji <title> <artist> | --id <id>")?;
            let found = utaten.search(&SongQuery::new(title, artist)).await?;
            let first = found.first().ok_or("no song found")?;
            println!("{} / {} ({})", first.title, first.artist, first.external_id);
            utaten.fetch(&first.external_id).await?
        }
    };
    println!(
        "{} / {:?} ({} lines)",
        raw.title.as_deref().unwrap_or("?"),
        raw.artist,
        raw.lines.len()
    );

    let candidates = ja::ateji_in(&raw);
    let old = fs::read_to_string(&list).unwrap_or_default();
    let mut rows: Vec<(String, String)> = old
        .lines()
        .filter_map(|l| {
            let l = l.trim();
            if l.is_empty() || l.starts_with('#') {
                return None;
            }
            let (s, r) = l.split_once('\t')?;
            Some((s.trim().to_string(), r.trim().to_string()))
        })
        .collect();
    let mut added = Vec::new();
    for (surface, reading) in candidates {
        if !rows.contains(&(surface.clone(), reading.clone())) {
            rows.push((surface.clone(), reading.clone()));
            added.push((surface, reading));
        }
    }
    println!("candidates: {} new: {}", rows.len(), added.len());
    for (s, r) in &added {
        println!("  {s}\t{r}");
    }
    if dry {
        return Ok(());
    }
    rows.sort();
    rows.dedup();
    if let Some(parent) = list.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut out = String::from(
        "# Japanese words with the readings singers give them: surface<TAB>reading\n\
         # One pair per line; a surface may appear more than once.\n",
    );
    for (s, r) in rows {
        out.push_str(&format!("{s}\t{r}\n"));
    }
    fs::write(&list, out)?;
    println!("wrote {}", list.display());
    Ok(())
}
