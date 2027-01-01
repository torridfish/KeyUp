//! Traverses a folder of `song.json` files (our 202-song library), asks UtaTen for each song, and
//! writes the special-reading candidates it finds to JSONL. Resumable: lines already in the output
//! are skipped. Personal use only.

use kara_core::LyricOrigin;
use kara_lyrics::{LyricsConfig, LyricsService, SongQuery, readings::ja};
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    fs::{self, OpenOptions},
    io::Write,
    path::PathBuf,
    time::Duration,
};
use tokio::time::sleep;

fn arg(args: &[String], name: &str) -> Option<String> {
    args.windows(2).find(|w| w[0] == name).map(|w| w[1].clone())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let raw: Vec<String> = std::env::args().skip(1).collect();
    let dir = PathBuf::from(
        arg(&raw, "--songs").unwrap_or("/home/ubuntu/workspaces/keyup/final_charts".into()),
    );
    let out = PathBuf::from(
        arg(&raw, "--out")
            .unwrap_or("/home/ubuntu/.hermes/cache/scratch/ateji_traverse.jsonl".into()),
    );
    let delay_ms: u64 = arg(&raw, "--delay-ms").and_then(|s| s.parse().ok()).unwrap_or(2000);
    let from: usize = arg(&raw, "--from").and_then(|s| s.parse().ok()).unwrap_or(0);
    let to: usize = arg(&raw, "--to").and_then(|s| s.parse().ok()).unwrap_or(usize::MAX);
    let delay = Duration::from_millis(delay_ms);

    let mut songs: Vec<(usize, PathBuf)> = fs::read_dir(&dir)?
        .filter_map(|e| Some(e.ok()?.path()))
        .filter(|p| p.join("song.json").is_file())
        .filter_map(|p| Some((p.file_name()?.to_string_lossy().parse().ok()?, p)))
        .collect();
    songs.sort();
    let total = songs.len();

    let mut done: HashSet<usize> = HashSet::new();
    if let Ok(text) = fs::read_to_string(&out) {
        for line in text.lines() {
            if let Ok(v) = serde_json::from_str::<Value>(line)
                && let Some(i) = v["index"].as_u64()
            {
                done.insert(i as usize);
            }
        }
    }
    println!("songs {} ({} already done), range {}..{}", total, done.len(), from, to);

    let lyrics = LyricsService::new(LyricsConfig {
        sources: vec![LyricOrigin::Utaten],
        timeout: Duration::from_secs(20),
        ..Default::default()
    })?;
    let mut f = OpenOptions::new().create(true).append(true).open(&out)?;

    for (i, (index, path)) in songs.iter().enumerate() {
        if *index < from || *index >= to || done.contains(index) {
            continue;
        }
        let song: Value = serde_json::from_str(&fs::read_to_string(path.join("song.json"))?)?;
        let title = song["title"].as_str().unwrap_or("").to_string();
        let artist = song["artist"].as_str().unwrap_or("").to_string();
        let mut row = json!({"index": index, "title": title, "artist": artist});
        if !title.is_empty() {
            sleep(delay).await;
            let report = lyrics.search_all(&SongQuery::new(title.clone(), artist.clone())).await;
            if let Some(hit) = report.hits.first() {
                row["matched_title"] = json!(hit.candidate.title);
                row["matched_artist"] = json!(hit.candidate.artist);
                row["utaten_id"] = json!(hit.candidate.external_id);
                sleep(delay).await;
                match lyrics.fetch(&hit.candidate).await {
                    Ok(raw) => {
                        let pairs = ja::ateji_in(&raw);
                        row["lines"] = json!(raw.lines.len());
                        row["rubies"] =
                            json!(raw.lines.iter().map(|l| l.rubies.len()).sum::<usize>());
                        row["pairs"] = json!(pairs);
                    }
                    Err(e) => row["fetch_error"] = json!(e.to_string()),
                }
            } else if let Some(p) = report.providers.first() {
                row["search_error"] = json!(p.error);
            } else {
                row["search_error"] = json!("no hit");
            }
        }
        writeln!(f, "{}", serde_json::to_string(&row)?)?;
        f.flush()?;
        println!(
            "[{}/{}] index {} {} / {} -> {} pairs",
            i + 1,
            total,
            index,
            title,
            artist,
            row.get("pairs").and_then(|p| p.as_array()).map_or(0, Vec::len)
        );
    }
    println!("done -> {}", out.display());
    Ok(())
}
