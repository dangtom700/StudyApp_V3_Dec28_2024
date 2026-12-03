import json
import os
import sqlite3
from collections import deque
from concurrent.futures import ProcessPoolExecutor
from dataclasses import replace
from datetime import datetime, timezone
from itertools import islice
from pathlib import Path
from typing import Callable, Iterable, Iterator, TypeVar

from config import ARTICLES_DIR, TOKEN_FREQ_DIR
from db import get_connection
from hash_articles import hash_file
from modules.extract_text import ExtractedArticle, extract_article, is_article_doi, sha_file_id
from modules.word_freq import tokenize

T = TypeVar("T")
R = TypeVar("R")

# Extraction + tokenizing is CPU-bound (~0.3-1 s per article), so it runs in
# worker processes. One core stays free for the main process, which does all
# the SQLite writes, and for the rest of the machine.
DEFAULT_JOBS = max(1, min(8, (os.cpu_count() or 2) - 1))
# Each worker imports PyMuPDF and NLTK on start-up (~1-2 s on Windows, where
# processes are spawned, not forked), so a handful of files is faster inline.
PARALLEL_MIN_FILES = 4
# Results are consumed in order; this bounds how many finished-but-unconsumed
# articles (full text included) can pile up in memory on a full rebuild.
WINDOW_PER_JOB = 4


def _purge_file(conn: sqlite3.Connection, file_id: str) -> None:
    conn.execute("DELETE FROM article_tags WHERE file_id = ?", (file_id,))
    conn.execute("DELETE FROM relation_distance_filtered WHERE file_id = ?", (file_id,))
    conn.execute("DELETE FROM comparison WHERE source_id = ? OR target_id = ?", (file_id, file_id))
    conn.execute("DELETE FROM comparison_seen WHERE file_id = ?", (file_id,))
    conn.execute("DELETE FROM tagging_seen WHERE file_id = ?", (file_id,))
    conn.execute("DELETE FROM article_text WHERE file_id = ?", (file_id,))
    row = conn.execute("SELECT token_freq_path FROM file_info WHERE file_id = ?", (file_id,)).fetchone()
    conn.execute("DELETE FROM file_info WHERE file_id = ?", (file_id,))
    # The token-freq JSON goes with the row, or every re-key and prune leaves an
    # orphan in data/token_freq. Kept if another row still points at the file.
    if row and row[0] and conn.execute(
        "SELECT 1 FROM file_info WHERE token_freq_path = ?", (row[0],)
    ).fetchone() is None:
        Path(row[0]).unlink(missing_ok=True)


def ingest_pdf(
    pdf_path: Path, conn: sqlite3.Connection, token_freq_dir: Path = TOKEN_FREQ_DIR
) -> str:
    article, freq = _extract_job(Path(pdf_path))
    file_id, _ = _store_article(Path(pdf_path), article, freq, conn, token_freq_dir)
    return file_id


def _known_hashes(conn: sqlite3.Connection) -> dict[str, str]:
    """content_sha256 -> file_id for every ingested article."""
    return dict(conn.execute("SELECT content_sha256, file_id FROM file_info"))


def _extract_job(pdf_path: Path) -> tuple[ExtractedArticle, dict[str, int]]:
    """The CPU-heavy, database-free half of ingesting a PDF. Module-level so a
    worker process can unpickle it."""
    article = extract_article(pdf_path)
    return article, tokenize(article.full_text)


def _repair_invalid_ids(conn: sqlite3.Connection) -> int:
    """Purge rows keyed by a DOI that is_article_doi now rejects (a funder or
    dataset DOI, or one with a stray bracket), so this run re-ingests those
    articles under a proper id. Returns how many rows were purged."""
    bad = [
        file_id
        for (file_id,) in conn.execute("SELECT file_id FROM file_info")
        if not file_id.startswith("sha256:") and not is_article_doi(file_id)
    ]
    for file_id in bad:
        _purge_file(conn, file_id)
    if bad:
        conn.commit()
    return len(bad)


def _held_by_other_file(
    existing_sha: str,
    existing_path: str,
    pdf_path: Path,
    live_shas: set[str] | None,
) -> bool:
    """Whether the row already holding this file_id belongs to a different PDF
    that is still in the corpus -- a DOI collision, not a new version.

    With `live_shas` (the hash of every PDF in the folder being ingested) the
    answer is exact: the holder is live iff its content is still on disk, under
    any name. Without it (single-file ingest), a holder at another path that
    still exists is taken as live."""
    if live_shas is not None:
        return existing_sha in live_shas
    return existing_path != str(pdf_path) and Path(existing_path).exists()


def _store_article(
    pdf_path: Path,
    article: ExtractedArticle,
    freq: dict[str, int],
    conn: sqlite3.Connection,
    token_freq_dir: Path,
    live_shas: set[str] | None = None,
) -> tuple[str, str]:
    """Write an extracted article to the token-freq dir and the database.
    Returns (file_id, status) where status is "new", "updated" or "unchanged".

    If the article's DOI already belongs to another PDF still in the corpus,
    the article is keyed by its SHA-256 instead, so the two stop overwriting
    each other on every run."""
    query = "SELECT content_sha256, source_path, file_name FROM file_info WHERE file_id = ?"
    existing = conn.execute(query, (article.file_id,)).fetchone()
    if existing is not None and existing[0] == article.content_sha256:
        return article.file_id, "unchanged"
    if existing is not None and _held_by_other_file(existing[0], existing[1], pdf_path, live_shas):
        print(
            f"      DOI {article.file_id} is already used by {existing[2]}; keying {pdf_path.name} by SHA-256",
            flush=True,
        )
        article = replace(article, file_id=sha_file_id(article.content_sha256))
        existing = conn.execute(query, (article.file_id,)).fetchone()
        if existing is not None and existing[0] == article.content_sha256:
            return article.file_id, "unchanged"
    if existing is not None:
        _purge_file(conn, article.file_id)

    orphan = conn.execute(
        "SELECT file_id FROM file_info WHERE source_path = ? AND file_id != ?",
        (str(pdf_path), article.file_id),
    ).fetchone()
    if orphan is not None:
        _purge_file(conn, orphan[0])

    token_freq_dir.mkdir(parents=True, exist_ok=True)
    safe_name = article.file_id.replace("/", "_").replace(":", "_")
    token_freq_path = token_freq_dir / f"{safe_name}.json"
    token_freq_path.write_text(json.dumps(freq, ensure_ascii=False, indent=2), encoding="utf-8")

    conn.execute(
        """
        INSERT INTO file_info
            (file_id, source_path, file_name, content_sha256, page_count, ingested_at, token_freq_path)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        (
            article.file_id,
            str(pdf_path),
            pdf_path.name,
            article.content_sha256,
            article.page_count,
            datetime.now(timezone.utc).isoformat(),
            str(token_freq_path),
        ),
    )
    conn.execute(
        "INSERT INTO article_text (file_id, full_text) VALUES (?, ?)",
        (article.file_id, article.full_text),
    )
    conn.commit()
    return article.file_id, "updated" if existing is not None else "new"


def _ordered_parallel(fn: Callable[[T], R], items: list[T], workers: int) -> Iterator[R]:
    """fn over items in `workers` processes, yielding results in input order,
    with at most workers * WINDOW_PER_JOB tasks in flight at once."""
    with ProcessPoolExecutor(max_workers=workers) as pool:
        pending = iter(items)
        window = deque(pool.submit(fn, item) for item in islice(pending, workers * WINDOW_PER_JOB))
        while window:
            result = window.popleft().result()
            for item in islice(pending, 1):
                window.append(pool.submit(fn, item))
            yield result


def _extract_all(paths: list[Path], jobs: int) -> Iterable[tuple[ExtractedArticle, dict[str, int]]]:
    workers = min(jobs, len(paths))
    if workers <= 1 or len(paths) < PARALLEL_MIN_FILES:
        return map(_extract_job, paths)
    return _ordered_parallel(_extract_job, paths, workers)


def ingest_folder(
    folder: Path,
    conn: sqlite3.Connection,
    token_freq_dir: Path = TOKEN_FREQ_DIR,
    hashes: dict[str, str] | None = None,
    jobs: int = DEFAULT_JOBS,
) -> list[str]:
    """Ingest every *.pdf in `folder`; returns their file_ids in name order.

    `hashes` is {file_name: sha256} from hash_articles; files missing from it
    are hashed here. A file whose hash is already in the database is skipped
    without being opened; the rest are extracted on `jobs` worker processes
    and written to the database, in name order, by this process alone.

    `folder` is taken to be the whole corpus: rows for content no longer in it
    are removed, and rows for renamed files get their new path."""
    hashes = hashes or {}
    pdf_paths = sorted(folder.glob("*.pdf"))
    repaired = _repair_invalid_ids(conn)
    if repaired:
        print(f"  Re-keying {repaired} article(s) whose id was a funder/dataset DOI or malformed", flush=True)
    known = _known_hashes(conn)

    file_ids: dict[Path, str] = {}
    shas: dict[Path, str] = {}
    todo: list[Path] = []
    scheduled: set[str] = set()
    for path in pdf_paths:
        sha = hashes.get(path.name) or hash_file(path)
        shas[path] = sha
        if sha in known:
            # file_id is derived purely from content, so an identical hash
            # means an identical file_id: skip the expensive extraction.
            file_ids[path] = known[sha]
        elif sha not in scheduled:
            # A byte-identical copy of a file already queued would only come
            # back "unchanged"; it gets that file's id after the run instead.
            scheduled.add(sha)
            todo.append(path)

    counts = {"new": 0, "updated": 0, "unchanged": len(pdf_paths) - len(todo)}
    workers = min(jobs, len(todo)) if len(todo) >= PARALLEL_MIN_FILES else 1
    print(
        f"  Found {len(pdf_paths)} PDFs: {counts['unchanged']} unchanged, {len(todo)} to ingest"
        + (f" on {workers} workers" if todo and workers > 1 else ""),
        flush=True,
    )

    live_shas = set(shas.values())
    for i, (path, (article, freq)) in enumerate(zip(todo, _extract_all(todo, jobs)), start=1):
        file_id, status = _store_article(path, article, freq, conn, token_freq_dir, live_shas)
        print(f"  ({i}/{len(todo)}) {path.name} ... {status}", flush=True)
        counts[status] += 1
        file_ids[path] = file_id

    if len(file_ids) < len(pdf_paths):
        known = _known_hashes(conn)
        for path in pdf_paths:
            file_ids.setdefault(path, known.get(shas[path], ""))

    moved = _sync_paths(conn, pdf_paths, shas)
    removed = _prune_missing(conn, live_shas)
    print(
        f"  new: {counts['new']}, updated: {counts['updated']}, unchanged: {counts['unchanged']}"
        + (f", path updated: {moved}" if moved else "")
        + (f", removed: {removed}" if removed else ""),
        flush=True,
    )
    return [file_ids[path] for path in pdf_paths]


def _sync_paths(conn: sqlite3.Connection, pdf_paths: list[Path], shas: dict[Path, str]) -> int:
    """Point each row at where its content now lives. hash_articles renames
    files to {sha256}.pdf, which leaves an unchanged article's stored
    source_path/file_name pointing at a name that no longer exists."""
    rows = {sha: (file_id, source_path) for file_id, source_path, sha in
            conn.execute("SELECT file_id, source_path, content_sha256 FROM file_info")}
    updates, seen = [], set()
    for path in pdf_paths:
        sha = shas[path]
        if sha in seen or sha not in rows:
            continue
        seen.add(sha)  # byte-identical copies: the first one is the row's file
        file_id, source_path = rows[sha]
        if source_path != str(path):
            updates.append((str(path), path.name, file_id))
    if updates:
        conn.executemany("UPDATE file_info SET source_path = ?, file_name = ? WHERE file_id = ?", updates)
        conn.commit()
    return len(updates)


def _prune_missing(conn: sqlite3.Connection, live_shas: set[str]) -> int:
    """Purge rows whose content is no longer anywhere in the folder: deleted
    articles, and the old version of one that was replaced. The folder passed to
    ingest_folder is therefore the whole corpus for that database."""
    gone = [file_id for file_id, sha in conn.execute("SELECT file_id, content_sha256 FROM file_info")
            if sha not in live_shas]
    for file_id in gone:
        _purge_file(conn, file_id)
    if gone:
        conn.commit()
    return len(gone)


if __name__ == "__main__":
    db_conn = get_connection()
    try:
        ids = ingest_folder(ARTICLES_DIR, db_conn)
        print(f"Ingested {len(ids)} articles from {ARTICLES_DIR}")
    finally:
        db_conn.close()
