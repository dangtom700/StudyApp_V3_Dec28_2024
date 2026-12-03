import argparse
import hashlib
import os
import sqlite3
import subprocess
import time
from pathlib import Path

from config import ARTICLES_DIR, DATAMUSE_CACHE_PATH, DB_PATH, REPO_ROOT, manifest_path_for
from db import get_connection
from hash_articles import hash_articles
from ingest import DEFAULT_JOBS, ingest_folder
from tag_topics import tag_all_articles

ENGINE_BINARY = REPO_ROOT / "build" / "retrieval_engine.exe"
UCRT64_BIN = r"C:\msys64\ucrt64\bin"

TOTAL_STAGES = 6


def _run_engine(args: list[str]) -> None:
    env = dict(os.environ)
    env["PATH"] = UCRT64_BIN + os.pathsep + env.get("PATH", "")
    result = subprocess.run([str(ENGINE_BINARY), *args], env=env)
    if result.returncode != 0:
        raise RuntimeError(f"retrieval_engine {args[0]} failed with exit code {result.returncode}")


def _inputs_fingerprint(db_path: Path) -> str:
    """What TF-IDF and comparison are computed from: the set of articles and
    their content (file_info), which relational distance turns into
    relation_distance_filtered, plus the engine binary that computes them.
    Tags play no part. Any new, changed, removed or re-keyed article, or a
    rebuilt engine, changes it."""
    digest = hashlib.sha256()
    st = ENGINE_BINARY.stat()
    digest.update(f"engine:{st.st_size}:{st.st_mtime_ns}\n".encode())
    conn = sqlite3.connect(db_path)
    try:
        for file_id, sha in conn.execute("SELECT file_id, content_sha256 FROM file_info ORDER BY file_id"):
            digest.update(f"{file_id}\t{sha}\n".encode())
    finally:
        conn.close()
    return digest.hexdigest()


def _is_current(db_path: Path, stage: str, fingerprint: str) -> bool:
    conn = sqlite3.connect(db_path)
    try:
        row = conn.execute("SELECT fingerprint FROM build_state WHERE stage = ?", (stage,)).fetchone()
    finally:
        conn.close()
    return row is not None and row[0] == fingerprint


def _mark_current(db_path: Path, stage: str, fingerprint: str) -> None:
    """Recorded only after the stage succeeded: a crash leaves the old
    fingerprint, so the next build redoes the stage."""
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("INSERT OR REPLACE INTO build_state (stage, fingerprint) VALUES (?, ?)", (stage, fingerprint))
        conn.commit()
    finally:
        conn.close()


def _stage(n: int, title: str) -> float:
    print(f"\n[{n}/{TOTAL_STAGES}] {title}...", flush=True)
    return time.perf_counter()


def _done(started: float) -> None:
    print(f"      done in {time.perf_counter() - started:.1f}s", flush=True)


def build(
    folder: Path = ARTICLES_DIR,
    db_path: Path = DB_PATH,
    full: bool = False,
    cache_path: Path = DATAMUSE_CACHE_PATH,
    jobs: int = DEFAULT_JOBS,
) -> None:
    if not ENGINE_BINARY.exists():
        raise FileNotFoundError(f"{ENGINE_BINARY} not found -- build it first (see run.bat/run.sh)")

    print("StudyApp V3 build pipeline", flush=True)
    print(f"  Mode:     {'full rebuild' if full else 'incremental'}", flush=True)
    print(f"  Articles: {folder}", flush=True)
    print(f"  Database: {db_path}", flush=True)

    # Hash after compression and before ingest: the manifest must describe the
    # bytes ingest is about to see, and ingest reuses these digests.
    started = _stage(1, "Hashing articles")
    hashes = hash_articles(folder, manifest_path_for(db_path), rehash=full)
    _done(started)

    conn = get_connection(db_path)
    try:
        started = _stage(2, f"Ingesting PDFs from {folder}")
        file_ids = ingest_folder(folder, conn, hashes=hashes, jobs=jobs)
        print(f"  {len(file_ids)} articles in corpus", flush=True)
        _done(started)

        started = _stage(3, "Tagging topics (Datamuse expansion)")
        tagged = tag_all_articles(conn, cache_path=cache_path)
        print(f"  {tagged} newly tagged", flush=True)
        _done(started)
    finally:
        conn.close()

    distance_args = ["--compute-relational-distance", str(db_path)]
    comparison_args = ["--compute-comparison", str(db_path)]
    if not full:
        distance_args.append("--incremental")
        comparison_args.append("--incremental")

    started = _stage(4, "Computing relational distance")
    _run_engine(distance_args)
    _done(started)

    # TF-IDF is always a whole-corpus recompute and comparison has to load
    # every article before it can tell nothing is new, so both are skipped
    # outright when their inputs match the last build they completed.
    fingerprint = _inputs_fingerprint(db_path)

    started = _stage(5, "Computing TF-IDF")
    if not full and _is_current(db_path, "tfidf", fingerprint):
        print("  skipped: no article changed since the last build", flush=True)
    else:
        _run_engine(["--compute-tfidf", str(db_path)])
        _mark_current(db_path, "tfidf", fingerprint)
    _done(started)

    started = _stage(6, "Computing article comparisons")
    if not full and _is_current(db_path, "comparison", fingerprint):
        print("  skipped: no article changed since the last build", flush=True)
    else:
        _run_engine(comparison_args)
        _mark_current(db_path, "comparison", fingerprint)
    _done(started)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the StudyApp V3 ingest + retrieval build pipeline.")
    parser.add_argument("--full", action="store_true", help="Force a full rebuild instead of an incremental one.")
    parser.add_argument(
        "--jobs", type=int, default=DEFAULT_JOBS,
        help=f"Worker processes for PDF extraction (default: {DEFAULT_JOBS}; 1 = no parallelism).",
    )
    args = parser.parse_args()
    build_started = time.perf_counter()
    build(full=args.full, jobs=max(1, args.jobs))
    print(f"\nBuild complete in {time.perf_counter() - build_started:.1f}s -> {DB_PATH}")
