//! Manage the Japanese special-reading list (`data/ja.ateji.tsv`).
//!
//! ```text
//! cargo run -p kara-lyrics --example ateji_list -- show
//! cargo run -p kara-lyrics --example ateji_list -- export /tmp/ateji.tsv
//! cargo run -p kara-lyrics --example ateji_list -- import /tmp/candidates.tsv
//! cargo run -p kara-lyrics --example ateji_list -- add 破片 かけら
//! cargo run -p kara-lyrics --example ateji_list -- --path /tmp/list.tsv add 試 ため
//! ```
//!
//! `import` ignores extra columns (for exports with `count` and `songs` columns), skips a
//! `surface<TAB>reading` header, and leaves duplicates out.

use std::{
    collections::BTreeSet,
    env, fs,
    path::{Path, PathBuf},
};

const HEADER: &str = "\
# Japanese words with the readings singers give them: surface<TAB>reading
# One pair per line; a surface may appear more than once.
";

fn default_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("data/ja.ateji.tsv")
}

fn read_pairs(path: &Path) -> BTreeSet<(String, String)> {
    let Ok(text) = fs::read_to_string(path) else { return BTreeSet::new() };
    let mut out = BTreeSet::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((surface, reading)) = line.split_once('\t') else { continue };
        let (surface, reading) = (surface.trim(), reading.trim());
        if !surface.is_empty() && !reading.is_empty() {
            out.insert((surface.to_string(), reading.to_string()));
        }
    }
    out
}

fn write_pairs(
    path: &Path,
    pairs: &BTreeSet<(String, String)>,
) -> Result<(), Box<dyn std::error::Error>> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut out = String::from(HEADER);
    for (surface, reading) in pairs {
        out.push_str(surface);
        out.push('\t');
        out.push_str(reading);
        out.push('\n');
    }
    fs::write(path, out)?;
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut path = default_path();
    let mut words = Vec::new();
    let mut args = env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--path" => path = PathBuf::from(args.next().ok_or("--path needs a file")?),
            _ => words.push(a),
        }
    }
    let Some(cmd) = words.first().map(String::as_str) else {
        return Err(
            "usage: ateji_list [--path FILE] <show|export PATH|import PATH|add SURFACE READING>"
                .into(),
        );
    };
    match cmd {
        "show" => {
            for (surface, reading) in read_pairs(&path) {
                println!("{surface}\t{reading}");
            }
        }
        "export" => {
            let out = PathBuf::from(words.get(1).ok_or("export needs an output path")?);
            let pairs = read_pairs(&path);
            write_pairs(&out, &pairs)?;
            println!("wrote {} ({} pairs)", out.display(), pairs.len());
        }
        "import" => {
            let source = PathBuf::from(words.get(1).ok_or("import needs a source path")?);
            let mut pairs = read_pairs(&path);
            let before = pairs.len();
            for line in fs::read_to_string(&source)?.lines() {
                let line = line.trim();
                if line.is_empty() || line.starts_with('#') {
                    continue;
                }
                let mut cols = line.split('\t').map(str::trim);
                let (Some(surface), Some(reading)) = (cols.next(), cols.next()) else { continue };
                if surface.eq_ignore_ascii_case("surface")
                    && reading.eq_ignore_ascii_case("reading")
                {
                    continue;
                }
                if !surface.is_empty() && !reading.is_empty() {
                    pairs.insert((surface.to_string(), reading.to_string()));
                }
            }
            write_pairs(&path, &pairs)?;
            println!(
                "added {} pairs -> {} ({} total)",
                pairs.len() - before,
                path.display(),
                pairs.len()
            );
        }
        "add" => {
            let (Some(surface), Some(reading)) = (words.get(1), words.get(2)) else {
                return Err("usage: ateji_list add SURFACE READING".into());
            };
            let mut pairs = read_pairs(&path);
            let changed = pairs.insert((surface.clone(), reading.clone()));
            write_pairs(&path, &pairs)?;
            println!(
                "{}: {surface}\t{reading} -> {}",
                if changed { "added" } else { "already present" },
                path.display()
            );
        }
        other => return Err(format!("unknown command: {other}").into()),
    }
    Ok(())
}
