#!/usr/bin/env python3
"""Manage the Japanese special-reading list (TSV).

The list lives at crates/kara-lyrics/data/ja.ateji.tsv (embedded by the Rust crate at build
time). Each row is ``surface<TAB>reading``; ``#`` starts a comment.

Examples:

    python3 scripts/ateji_list.py show
    python3 scripts/ateji_list.py export /tmp/ateji.tsv
    python3 scripts/ateji_list.py import /tmp/candidates.tsv
    python3 scripts/ateji_list.py add 破片 かけら

`import` accepts files with extra columns (e.g. surface, reading, count, songs): only the first
two columns are used, a ``surface<TAB>reading`` header is skipped, and duplicates are ignored.
Rebuild the server after changing the list because kara-lyrics embeds it.
"""
from __future__ import annotations

import argparse
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT = ROOT / "crates" / "kara-lyrics" / "data" / "ja.ateji.tsv"
HEADER = (
    "# Japanese words with the readings singers give them: surface<TAB>reading",
    "# One pair per line; a surface may appear more than once.",
)


def default_path() -> Path:
    return Path(os.environ.get("KARAOKE_JA_ATEJI") or DEFAULT)


def read_pairs(path=None) -> set[tuple[str, str]]:
    p = Path(path) if path else default_path()
    try:
        text = p.read_text(encoding="utf-8")
    except OSError:
        return set()
    pairs: set[tuple[str, str]] = set()
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "\t" not in line:
            continue
        surface, reading = (x.strip() for x in line.split("\t", 1))
        if surface and reading:
            pairs.add((surface, reading))
    return pairs


def write_pairs(pairs, path=None) -> None:
    p = Path(path) if path else default_path()
    p.parent.mkdir(parents=True, exist_ok=True)
    lines = list(HEADER) + [f"{s}\t{r}" for s, r in sorted(set(pairs))]
    p.write_text("\n".join(lines) + "\n", encoding="utf-8")


def import_file(source, path=None) -> int:
    pairs = read_pairs(path)
    before = len(pairs)
    for line in Path(source).read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "\t" not in line:
            continue
        cols = [x.strip() for x in line.split("\t")]
        if len(cols) < 2 or (cols[0].lower() == "surface" and cols[1].lower() == "reading"):
            continue
        if cols[0] and cols[1]:
            pairs.add((cols[0], cols[1]))
    write_pairs(pairs, path)
    return len(pairs) - before


def add(surface: str, reading: str, path=None) -> bool:
    pairs = read_pairs(path)
    changed = (surface, reading) not in pairs
    pairs.add((surface, reading))
    write_pairs(pairs, path)
    return changed


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--path", help="TSV to use (default: crates/kara-lyrics/data/ja.ateji.tsv or $KARAOKE_JA_ATEJI)")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("show", help="print the list")
    cmd = sub.add_parser("export", help="write a normalised copy")
    cmd.add_argument("out")
    cmd = sub.add_parser("import", help="merge another TSV into the list")
    cmd.add_argument("source")
    cmd = sub.add_parser("add", help="add one surface/reading pair")
    cmd.add_argument("surface")
    cmd.add_argument("reading")
    args = parser.parse_args(argv)
    path = Path(args.path) if args.path else None

    if args.cmd == "show":
        for surface, reading in sorted(read_pairs(path)):
            print(f"{surface}\t{reading}")
    elif args.cmd == "export":
        out = Path(args.out)
        lines = list(HEADER) + [f"{s}\t{r}" for s, r in sorted(read_pairs(path))]
        out.write_text("\n".join(lines) + "\n", encoding="utf-8")
        print(f"wrote {out} ({len(read_pairs(path))} pairs)")
    elif args.cmd == "import":
        added = import_file(args.source, path)
        print(f"added {added} pairs -> {path or default_path()} ({len(read_pairs(path))} total)")
    elif args.cmd == "add":
        changed = add(args.surface, args.reading, path)
        print(("added" if changed else "already present") + f": {args.surface}\t{args.reading} -> {path or default_path()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
