"""Hash every article PDF, rename it to {sha256}.pdf, and keep a
{sha256: original_name} manifest so the name is never lost.

Run this AFTER compress_articles.ps1 and before ingest: compression rewrites a
PDF's bytes, so only a post-compression hash matches file_info.content_sha256
(src/modules/extract_text.py hashes the same bytes the same way). The pipeline
runs it as its first stage; standalone:

    python src/hash_articles.py [articles_dir] [--dry-run] [--no-rename] [--rehash]

Names are carried forward run to run, because once a file is called
{sha256}.pdf its filename no longer says what it is:
  - a file not yet hash-named is renamed, and its filename becomes its name;
  - a file already called {sha256}.pdf keeps the manifest's name for that hash;
  - a hash-named file whose bytes changed (re-compressed) is renamed to its new
    hash and keeps the name recorded under its old one.

Every rename is appended to data/article_renames.csv (old name, new name), the
record for undoing a rename or for re-keying anything else that tracked files
by name. Byte-identical copies cannot share one name, so the extra copies move
to <articles>/_duplicates/ -- outside the *.pdf glob, never deleted.

query.py reads the manifest to decode the hashes it prints back into names.
"""

import argparse
import csv
import hashlib
import json
import os
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

from config import ARTICLE_HASHES_PATH, ARTICLES_DIR

# hashlib releases the GIL while digesting, so threads hash files in parallel
# without the start-up cost of processes; the limit is mostly the disk.
HASH_THREADS = max(1, min(8, os.cpu_count() or 1))
STAT_CACHE_NAME = "article_hashes_stat_cache.json"
RENAME_LOG_NAME = "article_renames.csv"
# compress_articles.ps1's ledger ($PSScriptRoot\data\...), keyed by file name.
COMPRESSION_LOG_NAME = "article_compression_log.csv"
DUPLICATES_DIR_NAME = "_duplicates"
RENAME_LOG_FIELDS = ["timestamp", "old_name", "new_name", "sha256", "reason"]
_HASH_STEM_RE = re.compile(r"^[0-9a-f]{64}$")


def hash_file(path: Path) -> str:
    """SHA-256 of the file's bytes, streamed so a large PDF is never held in memory.
    Same digest as modules.extract_text.hash_bytes(path.read_bytes())."""
    with open(path, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def hashed_name(sha: str) -> str:
    return f"{sha}.pdf"


def stat_cache_path_for(manifest_path: Path) -> Path:
    return manifest_path.with_name(STAT_CACHE_NAME)


def rename_log_path_for(manifest_path: Path) -> Path:
    return manifest_path.with_name(RENAME_LOG_NAME)


def compression_log_path_for(manifest_path: Path) -> Path:
    return manifest_path.with_name(COMPRESSION_LOG_NAME)


def forward_renames(log_path: Path) -> dict[str, str]:
    """{name: current name} for every rename in the log, following chains
    (A.pdf -> h1.pdf -> h2.pdf gives A.pdf: h2.pdf and h1.pdf: h2.pdf)."""
    if not log_path.exists():
        return {}
    nxt: dict[str, str] = {}
    with open(log_path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row.get("reason") == "rename":
                nxt[row["old_name"]] = row["new_name"]
    final = {}
    for old in nxt:
        name, seen = old, set()
        while name in nxt and name not in seen:
            seen.add(name)
            name = nxt[name]
        final[old] = name
    return final


def rekey_compression_log(log_path: Path, renames: dict[str, str]) -> int:
    """Rewrite the `file` column of compress_articles.ps1's ledger through
    `renames`, so a renamed file is still recognised as already compressed.

    The ledger skips a file whose name AND size match its last entry; a rename
    keeps the size, so swapping the name is all it takes. Without this, every
    file the pipeline renames would be compressed again -- a lossy second pass.
    Returns how many rows changed; writes atomically and only if any did."""
    if not renames or not log_path.exists():
        return 0
    with open(log_path, newline="", encoding="utf-8") as f:
        rows = list(csv.reader(f))
    if not rows or "file" not in rows[0]:
        return 0
    col = rows[0].index("file")
    changed = 0
    for row in rows[1:]:
        if len(row) > col and row[col] in renames:
            row[col] = renames[row[col]]
            changed += 1
    if changed:
        tmp = log_path.with_suffix(log_path.suffix + ".tmp")
        with open(tmp, "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerows(rows)  # \r\n rows, as the PowerShell writer emits
        try:
            os.replace(tmp, log_path)
        except OSError as exc:  # compress_articles.ps1 is running and holds it open
            tmp.unlink(missing_ok=True)
            print(f"  [warning] could not update {log_path.name}: {exc.strerror or exc};"
                  f" run `python src/hash_articles.py --rekey-compression-log` once it is free", flush=True)
            return 0
    return changed


def hash_folder(folder: Path, cache_path: Path | None = None, rehash: bool = False) -> dict[str, str]:
    """{file_name: sha256} for every *.pdf in `folder`, in name order.

    With `cache_path`, a file whose size and modification time match the last
    run reuses its recorded hash instead of being read again -- the same
    shortcut make and rsync take. Compression and re-downloads both change the
    size and the mtime, so they are always re-hashed. `rehash` ignores the cache."""
    pdf_paths = sorted(folder.glob("*.pdf"))
    cache = {} if rehash or cache_path is None else _load_json(cache_path)

    hashes: dict[str, str] = {}
    new_cache: dict[str, list] = {}
    stale: list[tuple[Path, list[int]]] = []
    for path in pdf_paths:
        st = path.stat()
        key = [st.st_size, st.st_mtime_ns]
        hit = cache.get(path.name)
        if hit and hit[:2] == key:
            hashes[path.name] = hit[2]
            new_cache[path.name] = hit
        else:
            stale.append((path, key))

    print(f"  {len(pdf_paths)} PDFs: {len(pdf_paths) - len(stale)} unchanged since last hash, {len(stale)} to hash", flush=True)
    if stale:
        with ThreadPoolExecutor(max_workers=HASH_THREADS) as pool:
            digests = pool.map(hash_file, [path for path, _ in stale])
            for i, ((path, key), sha) in enumerate(zip(stale, digests), start=1):
                hashes[path.name] = sha
                new_cache[path.name] = [*key, sha]
                if i % 500 == 0 or i == len(stale):
                    print(f"  ({i}/{len(stale)}) hashed", flush=True)

    if cache_path is not None:
        _write_json_atomic(new_cache, cache_path)
    return dict(sorted(hashes.items()))


def display_name(file_name: str, old_manifest: dict[str, str]) -> str:
    """The human name of a file: the manifest's name if the file is already
    hash-named (under its current or a previous hash), else its filename."""
    stem = file_name[:-4] if file_name.lower().endswith(".pdf") else file_name
    if _HASH_STEM_RE.match(stem) and stem in old_manifest:
        return old_manifest[stem]
    return file_name


def names_from_rename_log(log_path: Path) -> dict[str, str]:
    """{sha256: original name} recovered from the rename log, following chains
    (A.pdf -> h1.pdf -> h2.pdf gives h2: A.pdf). The fallback for hash-named
    files the manifest does not cover, e.g. if the manifest was deleted."""
    if not log_path.exists():
        return {}
    previous: dict[str, str] = {}
    with open(log_path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row.get("reason") == "rename":
                previous[row["new_name"]] = row["old_name"]
    names = {}
    for new_name in previous:
        name, seen = new_name, set()
        while name in previous and name not in seen:
            seen.add(name)
            name = previous[name]
        names[new_name[:-4]] = name
    return names


def build_manifest(
    hashes: dict[str, str], old_manifest: dict[str, str] | None = None
) -> tuple[dict[str, str], dict[str, str], dict[str, list[str]]]:
    """From {file_name: sha256}, decide each hash's name and which file keeps it.

    Returns (manifest, keepers, duplicates):
      manifest   {sha256: display name}
      keepers    {sha256: file_name of the copy that stays in the folder}
      duplicates {sha256: [file_names of byte-identical extra copies]}
    The copy already called {sha256}.pdf is kept if there is one, else the
    first by display name."""
    old_manifest = old_manifest or {}
    by_sha: dict[str, list[str]] = {}
    for name in sorted(hashes, key=lambda n: (display_name(n, old_manifest), n)):
        by_sha.setdefault(hashes[name], []).append(name)

    manifest: dict[str, str] = {}
    keepers: dict[str, str] = {}
    duplicates: dict[str, list[str]] = {}
    for sha, names in by_sha.items():
        keeper = hashed_name(sha) if hashed_name(sha) in names else names[0]
        keepers[sha] = keeper
        manifest[sha] = display_name(keeper, old_manifest)
        if len(names) > 1:
            duplicates[sha] = [n for n in names if n != keeper]
    return dict(sorted(manifest.items(), key=lambda kv: kv[1])), keepers, duplicates


class _RenameLog:
    """Append-only CSV of renames, flushed per row so a crash loses nothing."""

    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        is_new = not path.exists() or path.stat().st_size == 0
        self._file = open(path, "a", newline="", encoding="utf-8")
        self._writer = csv.writer(self._file)
        if is_new:
            self._writer.writerow(RENAME_LOG_FIELDS)

    def write(self, old_name: str, new_name: str, sha: str, reason: str) -> None:
        self._writer.writerow([datetime.now().isoformat(timespec="seconds"), old_name, new_name, sha, reason])
        self._file.flush()

    def close(self) -> None:
        self._file.close()


def _rename_files(
    folder: Path, keepers: dict[str, str], duplicates: dict[str, list[str]], log: _RenameLog
) -> tuple[dict[str, str], int, list[str]]:
    """Rename each keeper to {sha256}.pdf and move extra copies to _duplicates/.
    Never overwrites: os.rename refuses an existing target on Windows, and on
    POSIX the target is checked first. Returns ({old: new name}, moved, skipped)."""
    pending = [(name, sha) for sha, name in keepers.items() if name != hashed_name(sha)]
    renamed, skipped = 0, []
    done: dict[str, str] = {}

    # A target can be taken by another file waiting to move off a stale hash
    # name (its bytes changed since). Retry until no rename makes progress.
    while pending:
        deferred = []
        for name, sha in pending:
            target = folder / hashed_name(sha)
            if target.exists():
                deferred.append((name, sha))
                continue
            try:
                os.rename(folder / name, target)
            except OSError as exc:  # typically the PDF is open in a reader
                print(f"  [skipped] {name}: {exc.strerror or exc}", flush=True)
                skipped.append(name)
                continue
            log.write(name, target.name, sha, "rename")
            done[name] = target.name
            renamed += 1
            if renamed % 1000 == 0:
                print(f"  ({renamed}/{len(keepers)}) renamed", flush=True)
        if len(deferred) == len(pending):
            for name, _ in deferred:
                print(f"  [skipped] {name}: its target name is taken by another file", flush=True)
                skipped.append(name)
            break
        pending = deferred

    moved = 0
    if duplicates:
        dup_dir = folder / DUPLICATES_DIR_NAME
        dup_dir.mkdir(exist_ok=True)
        for sha, names in duplicates.items():
            for name in names:
                target = dup_dir / name
                n = 1
                while target.exists():
                    target = dup_dir / f"{Path(name).stem} (dup {n}){Path(name).suffix}"
                    n += 1
                try:
                    os.rename(folder / name, target)
                except OSError as exc:
                    print(f"  [skipped] {name}: {exc.strerror or exc}", flush=True)
                    skipped.append(name)
                    continue
                log.write(name, f"{DUPLICATES_DIR_NAME}/{target.name}", sha, "duplicate")
                moved += 1
    return done, moved, skipped


def _write_json_atomic(data: dict, out_path: Path) -> None:
    """Write atomically: a crash mid-write leaves the previous file intact."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_suffix(out_path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, out_path)


def _load_json(path: Path) -> dict:
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def write_manifest(manifest: dict[str, str], out_path: Path) -> None:
    _write_json_atomic(manifest, out_path)


def load_manifest(path: Path) -> dict[str, str]:
    """{sha256: original file name}, or {} if the manifest has not been built yet."""
    return _load_json(path)


_name_index: dict[Path, dict[str, str]] = {}


def article_path(name: str, folder: Path = ARTICLES_DIR, manifest_path: Path = ARTICLE_HASHES_PATH) -> Path:
    """Where the article originally called `name` lives now: {sha256}.pdf if
    the manifest knows the name, else folder/name (not renamed yet)."""
    if manifest_path not in _name_index:
        _name_index[manifest_path] = {n: sha for sha, n in load_manifest(manifest_path).items()}
    sha = _name_index[manifest_path].get(name)
    return folder / hashed_name(sha) if sha else folder / name


def hash_articles(
    folder: Path = ARTICLES_DIR,
    out_path: Path = ARTICLE_HASHES_PATH,
    rehash: bool = False,
    rename: bool = True,
    dry_run: bool = False,
) -> dict[str, str]:
    """Hash `folder`, rename its PDFs to {sha256}.pdf (unless `rename` is False),
    write the manifest to `out_path`, and return {file_name: sha256} for the
    files now in the folder, so ingest can reuse the digests. `dry_run` reports
    what would change and writes nothing but the hash cache."""
    old_manifest = load_manifest(out_path)
    hashes = hash_folder(folder, stat_cache_path_for(out_path), rehash=rehash)
    if any(_HASH_STEM_RE.match(n[:-4]) and n[:-4] not in old_manifest for n in hashes):
        old_manifest = {**names_from_rename_log(rename_log_path_for(out_path)), **old_manifest}
    manifest, keepers, duplicates = build_manifest(hashes, old_manifest)

    to_rename = sum(1 for sha, name in keepers.items() if name != hashed_name(sha)) if rename else 0
    for sha, names in duplicates.items():
        where = f"moving to {DUPLICATES_DIR_NAME}/" if rename else "not indexed separately"
        print(f"  [duplicate] {', '.join(names)} identical to {manifest[sha]}; {where}", flush=True)

    if dry_run:
        print(f"  dry run: would rename {to_rename} file(s) and write {len(manifest)} names to {out_path}", flush=True)
        for sha, name in list((s, n) for s, n in keepers.items() if n != hashed_name(s))[:5]:
            print(f"    {name}  ->  {hashed_name(sha)}", flush=True)
        return hashes

    if not rename or (to_rename == 0 and not duplicates):
        write_manifest(manifest, out_path)
        print(f"  {len(manifest)} unique hashes -> {out_path}", flush=True)
        return hashes

    # Record every name, old hashes included, BEFORE touching a file: a crash
    # part-way through then leaves each file findable under its old or new name.
    write_manifest({**old_manifest, **manifest}, out_path)
    log = _RenameLog(rename_log_path_for(out_path))
    try:
        done, moved, skipped = _rename_files(folder, keepers, duplicates, log)
    finally:
        log.close()
    rekeyed = rekey_compression_log(compression_log_path_for(out_path), done)

    hashes = _rekey_cache(folder, keepers, set(skipped), out_path)
    write_manifest(manifest, out_path)
    print(
        f"  renamed {len(done)}, moved {moved} duplicate(s), skipped {len(skipped)};"
        f" {len(manifest)} names -> {out_path}"
        + (f"; {rekeyed} compression-log row(s) re-keyed" if rekeyed else ""),
        flush=True,
    )
    return hashes


def _rekey_cache(folder: Path, keepers: dict[str, str], skipped: set[str], out_path: Path) -> dict[str, str]:
    """Rebuild the stat cache under the files' current names -- {sha}.pdf, or
    the old name for a skipped file -- and return {file_name: sha256}. A rename
    keeps size and mtime, so nothing is re-hashed."""
    cache: dict[str, list] = {}
    for sha, keeper in keepers.items():
        name = keeper if keeper in skipped else hashed_name(sha)
        st = (folder / name).stat()
        cache[name] = [st.st_size, st.st_mtime_ns, sha]
    _write_json_atomic(cache, stat_cache_path_for(out_path))
    return dict(sorted((name, entry[2]) for name, entry in cache.items()))


def main() -> int:
    parser = argparse.ArgumentParser(description="Hash the article PDFs, rename them to {sha256}.pdf, and record their names.")
    parser.add_argument("folder", nargs="?", default=str(ARTICLES_DIR), help="Folder of PDFs (default: ../articles).")
    parser.add_argument("--out", default=str(ARTICLE_HASHES_PATH), help="Manifest path (default: data/article_hashes.json).")
    parser.add_argument("--rehash", action="store_true", help="Re-hash every file, ignoring the size/mtime cache.")
    parser.add_argument("--no-rename", action="store_true", help="Only hash and write the manifest; leave filenames alone.")
    parser.add_argument("--dry-run", action="store_true", help="Show what would be renamed; change nothing.")
    parser.add_argument(
        "--rekey-compression-log", action="store_true",
        help="Replay every rename in data/article_renames.csv onto the compression log, then exit.",
    )
    args = parser.parse_args()

    if args.rekey_compression_log:
        out = Path(args.out)
        n = rekey_compression_log(compression_log_path_for(out), forward_renames(rename_log_path_for(out)))
        print(f"  {n} compression-log row(s) re-keyed", flush=True)
        return 0

    folder = Path(args.folder)
    if not folder.is_dir():
        print(f"error: articles folder {folder} not found.", file=sys.stderr)
        return 1
    hash_articles(folder, Path(args.out), rehash=args.rehash, rename=not args.no_rename, dry_run=args.dry_run)
    return 0


if __name__ == "__main__":
    sys.exit(main())
