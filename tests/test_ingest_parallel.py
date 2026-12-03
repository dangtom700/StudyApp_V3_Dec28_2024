import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

import hash_articles as hash_module
import ingest as ingest_module
from config import ARTICLES_DIR
from hash_articles import article_path
from db import get_connection
from hash_articles import hash_articles, hash_folder

FIXTURE_FILES = [
    "Bifurcation-analysis-for-a-COVID-19-cell-model-with-pa_2026_Alexandria-Engin.pdf",
    "Reduced-order-echo-state-networks-for-model-predictive_2026_European-Journal.pdf",
    "A-closed-loop-control-strategy-for-automotive-EHB-base_2026_Control-Engineer.pdf",
    "A-dual-coupled-hysteresis-model-and-hybrid-control-strategy-for-_2026_Measur.pdf",
]


def _corpus(tmp_path, names=FIXTURE_FILES):
    folder = tmp_path / "corpus"
    folder.mkdir(exist_ok=True)
    for name in names:
        (folder / name).write_bytes((article_path(name)).read_bytes())
    return folder


def _rows(db_path):
    conn = sqlite3.connect(db_path)
    try:
        return sorted(conn.execute(
            "SELECT f.file_id, f.file_name, f.content_sha256, f.page_count, t.full_text"
            " FROM file_info f JOIN article_text t USING (file_id)"
        ))
    finally:
        conn.close()


def test_parallel_ingest_matches_serial(tmp_path):
    folder = _corpus(tmp_path)
    results = {}
    for jobs in (1, 2):
        db_path = tmp_path / f"jobs{jobs}.db"
        conn = get_connection(db_path)
        try:
            ids = ingest_module.ingest_folder(folder, conn, token_freq_dir=tmp_path / f"tf{jobs}", jobs=jobs)
        finally:
            conn.close()
        results[jobs] = (ids, _rows(db_path))
    assert len(results[2][1]) == len(FIXTURE_FILES)
    assert results[1] == results[2]


def test_unchanged_files_are_not_extracted(tmp_path, monkeypatch, capsys):
    folder = _corpus(tmp_path, FIXTURE_FILES[:2])
    conn = get_connection(tmp_path / "test.db")
    try:
        first = ingest_module.ingest_folder(folder, conn, token_freq_dir=tmp_path / "tf", jobs=1)

        def boom(path):
            raise AssertionError(f"re-extracted {path}")

        monkeypatch.setattr(ingest_module, "_extract_job", boom)
        capsys.readouterr()
        second = ingest_module.ingest_folder(folder, conn, token_freq_dir=tmp_path / "tf", jobs=1)
    finally:
        conn.close()
    assert second == first
    out = capsys.readouterr().out
    assert "2 unchanged, 0 to ingest" in out
    assert "..." not in out  # no per-file lines for unchanged files


def test_byte_identical_copies_are_extracted_once(tmp_path, monkeypatch):
    folder = _corpus(tmp_path, FIXTURE_FILES[:1])
    (folder / "zz-copy.pdf").write_bytes((folder / FIXTURE_FILES[0]).read_bytes())
    calls = []
    real = ingest_module._extract_job
    monkeypatch.setattr(ingest_module, "_extract_job", lambda p: calls.append(p) or real(p))

    conn = get_connection(tmp_path / "test.db")
    try:
        ids = ingest_module.ingest_folder(folder, conn, token_freq_dir=tmp_path / "tf", jobs=1)
    finally:
        conn.close()
    assert len(calls) == 1
    assert ids[0] == ids[1] != ""


def test_hash_cache_skips_unchanged_and_rehashes_changed(tmp_path, monkeypatch):
    folder = tmp_path / "corpus"
    folder.mkdir()
    (folder / "a.pdf").write_bytes(b"one")
    (folder / "b.pdf").write_bytes(b"two")
    out = tmp_path / "article_hashes.json"
    first = hash_articles(folder, out, rename=False)

    hashed = []
    real = hash_module.hash_file
    monkeypatch.setattr(hash_module, "hash_file", lambda p: hashed.append(p.name) or real(p))

    assert hash_articles(folder, out, rename=False) == first
    assert hashed == []

    (folder / "b.pdf").write_bytes(b"two, compressed")  # size changes, as compression does
    second = hash_articles(folder, out, rename=False)
    assert hashed == ["b.pdf"]
    assert second["a.pdf"] == first["a.pdf"] and second["b.pdf"] != first["b.pdf"]

    hashed.clear()
    hash_articles(folder, out, rehash=True, rename=False)
    assert sorted(hashed) == ["a.pdf", "b.pdf"]


def test_hash_folder_without_cache_hashes_everything(tmp_path):
    folder = tmp_path / "corpus"
    folder.mkdir()
    (folder / "a.pdf").write_bytes(b"one")
    assert list(hash_folder(folder)) == ["a.pdf"]


def test_renamed_files_keep_their_rows_with_updated_paths(tmp_path, monkeypatch):
    folder = _corpus(tmp_path, FIXTURE_FILES[:2])
    manifest = tmp_path / "article_hashes.json"
    conn = get_connection(tmp_path / "test.db")
    try:
        before = ingest_module.ingest_folder(folder, conn, token_freq_dir=tmp_path / "tf", jobs=1)
        hashes = hash_articles(folder, manifest)  # renames both to {sha}.pdf

        monkeypatch.setattr(ingest_module, "_extract_job", lambda p: (_ for _ in ()).throw(AssertionError(p)))
        after = ingest_module.ingest_folder(folder, conn, token_freq_dir=tmp_path / "tf", hashes=hashes, jobs=1)

        assert sorted(after) == sorted(before)  # same articles, nothing re-extracted
        rows = conn.execute("SELECT file_name, content_sha256 FROM file_info").fetchall()
        assert sorted(rows) == sorted((f"{h}.pdf", h) for h in hashes.values())
    finally:
        conn.close()


def test_rows_for_files_gone_from_folder_are_removed(tmp_path):
    folder = _corpus(tmp_path, FIXTURE_FILES[:2])
    conn = get_connection(tmp_path / "test.db")
    try:
        ids = ingest_module.ingest_folder(folder, conn, token_freq_dir=tmp_path / "tf", jobs=1)
        conn.execute("INSERT INTO article_tags VALUES (?, 'x', 'intrinsic')", (ids[1],))
        conn.commit()
        (folder / FIXTURE_FILES[1]).unlink()

        ingest_module.ingest_folder(folder, conn, token_freq_dir=tmp_path / "tf", jobs=1)

        assert [r[0] for r in conn.execute("SELECT file_id FROM file_info")] == [ids[0]]
        assert conn.execute("SELECT COUNT(*) FROM article_tags").fetchone()[0] == 0
    finally:
        conn.close()


def test_purged_article_takes_its_token_freq_file_with_it(tmp_path):
    folder = _corpus(tmp_path, FIXTURE_FILES[:2])
    tf = tmp_path / "tf"
    conn = get_connection(tmp_path / "test.db")
    try:
        ingest_module.ingest_folder(folder, conn, token_freq_dir=tf, jobs=1)
        assert len(list(tf.glob("*.json"))) == 2
        (folder / FIXTURE_FILES[1]).unlink()

        ingest_module.ingest_folder(folder, conn, token_freq_dir=tf, jobs=1)

        (kept,) = conn.execute("SELECT token_freq_path FROM file_info").fetchone()
        assert [p.name for p in tf.glob("*.json")] == [Path(kept).name]
    finally:
        conn.close()
