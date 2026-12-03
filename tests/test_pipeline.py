import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from config import ARTICLES_DIR
from hash_articles import article_path

import pipeline as pipeline_module

FIXTURE_FILES = [
    "Bifurcation-analysis-for-a-COVID-19-cell-model-with-pa_2026_Alexandria-Engin.pdf",
    "Reduced-order-echo-state-networks-for-model-predictive_2026_European-Journal.pdf",
]
EXTRA_FILE = "A-closed-loop-control-strategy-for-automotive-EHB-base_2026_Control-Engineer.pdf"


def _fixture_folder(tmp_path, filenames):
    folder = tmp_path / "corpus"
    folder.mkdir(exist_ok=True)
    for filename in filenames:
        (folder / filename).write_bytes((article_path(filename)).read_bytes())
    return folder


def test_pipeline_populates_all_tables(tmp_path, retrieval_engine_binary, monkeypatch):
    monkeypatch.setattr(pipeline_module, "ENGINE_BINARY", retrieval_engine_binary)
    folder = _fixture_folder(tmp_path, FIXTURE_FILES)
    db_path = tmp_path / "studyapp.db"

    pipeline_module.build(folder=folder, db_path=db_path, full=True, cache_path=tmp_path / "cache.json")

    conn = sqlite3.connect(db_path)
    assert conn.execute("SELECT COUNT(*) FROM file_info").fetchone()[0] == 2
    assert conn.execute("SELECT COUNT(*) FROM article_tags").fetchone()[0] > 0
    assert conn.execute("SELECT COUNT(*) FROM relation_distance_filtered").fetchone()[0] > 0
    assert conn.execute("SELECT COUNT(*) FROM tf_idf").fetchone()[0] > 0
    assert conn.execute("SELECT COUNT(*) FROM comparison").fetchone()[0] > 0


def test_pipeline_incremental_adds_new_file_without_touching_old_pairs(tmp_path, retrieval_engine_binary, monkeypatch):
    monkeypatch.setattr(pipeline_module, "ENGINE_BINARY", retrieval_engine_binary)
    folder = _fixture_folder(tmp_path, FIXTURE_FILES)
    db_path = tmp_path / "studyapp.db"

    pipeline_module.build(folder=folder, db_path=db_path, full=True, cache_path=tmp_path / "cache.json")
    conn = sqlite3.connect(db_path)
    before = conn.execute(
        "SELECT distance FROM comparison WHERE source_id='10.1016/j.aej.2026.04.048' "
        "AND target_id='10.1016/j.ejcon.2026.101527'"
    ).fetchone()[0]
    conn.close()

    (folder / EXTRA_FILE).write_bytes((article_path(EXTRA_FILE)).read_bytes())
    pipeline_module.build(folder=folder, db_path=db_path, full=False, cache_path=tmp_path / "cache.json")

    conn = sqlite3.connect(db_path)
    after = conn.execute(
        "SELECT distance FROM comparison WHERE source_id='10.1016/j.aej.2026.04.048' "
        "AND target_id='10.1016/j.ejcon.2026.101527'"
    ).fetchone()[0]
    assert after == before
    assert conn.execute("SELECT COUNT(*) FROM file_info").fetchone()[0] == 3
    assert conn.execute(
        "SELECT COUNT(*) FROM comparison WHERE source_id = '10.1016/j.conengprac.2026.106951'"
    ).fetchone()[0] > 0


def test_unchanged_build_skips_tfidf_and_comparison(tmp_path, retrieval_engine_binary, monkeypatch, capsys):
    import os
    import shutil

    # A private copy of the engine, so touching it below leaves the real build alone.
    engine = tmp_path / "engine" / retrieval_engine_binary.name
    engine.parent.mkdir()
    shutil.copy2(retrieval_engine_binary, engine)
    monkeypatch.setattr(pipeline_module, "ENGINE_BINARY", engine)
    folder = _fixture_folder(tmp_path, FIXTURE_FILES)
    db_path = tmp_path / "studyapp.db"
    build = lambda: pipeline_module.build(folder=folder, db_path=db_path, cache_path=tmp_path / "cache.json")

    build()
    first = capsys.readouterr().out
    assert "skipped: no article changed" not in first

    build()  # nothing changed
    assert capsys.readouterr().out.count("skipped: no article changed") == 2
    conn = sqlite3.connect(db_path)
    assert conn.execute("SELECT COUNT(*) FROM tf_idf").fetchone()[0] > 0  # untouched, not emptied
    conn.close()

    (folder / EXTRA_FILE).write_bytes(article_path(EXTRA_FILE).read_bytes())
    build()  # a new article: both stages run
    assert "skipped: no article changed" not in capsys.readouterr().out

    st = engine.stat()
    os.utime(engine, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))
    build()  # a rebuilt engine: both stages run
    assert "skipped: no article changed" not in capsys.readouterr().out
