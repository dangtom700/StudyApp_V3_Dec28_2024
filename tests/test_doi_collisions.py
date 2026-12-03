import sqlite3
import sys
from pathlib import Path

import fitz
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

import ingest as ingest_module
from db import get_connection
from hash_articles import hash_file
from modules.extract_text import clean_doi, extract_article, find_article_doi, is_article_doi


def _pdf(path: Path, text: str) -> Path:
    doc = fitz.open()
    page = doc.new_page()
    page.insert_textbox(fitz.Rect(36, 36, 560, 800), text, fontsize=9)
    doc.save(path)
    doc.close()
    return path


@pytest.mark.parametrize("raw, clean", [
    ("10.1016/j.apenergy.2026.1.", "10.1016/j.apenergy.2026.1"),
    ("10.5281/zenodo.19202953)", "10.5281/zenodo.19202953"),
    ("10.13039/501100001809]", "10.13039/501100001809"),
    ("10.1016/S0013-4686(24)00377-3", "10.1016/S0013-4686(24)00377-3"),
    ("10.1016/S0013-4686(24)00377-3).", "10.1016/S0013-4686(24)00377-3"),
    ("10.1109/ECCE-Asia49820.2021.9479098⟩", "10.1109/ECCE-Asia49820.2021.9479098"),
])
def test_clean_doi(raw, clean):
    assert clean_doi(raw) == clean


@pytest.mark.parametrize("doi, ok", [
    ("10.1016/j.apenergy.2026.1", True),
    ("10.48550/arXiv.2601.00001", True),
    ("10.13039/501100011033", False),   # funder
    ("10.5281/zenodo.1", False),        # dataset
    ("10.17632/jh9phwc3n9.1", False),   # dataset
    ("10.54499/UID/PRR/00048/2025", False),  # grant
    ("10.5281/zenodo.19202953)", False),     # unclean
])
def test_is_article_doi(doi, ok):
    assert is_article_doi(doi) is ok


def test_find_article_doi_skips_funder_and_dataset_dois():
    text = (
        "Funded by MCIN/AEI/10.13039/501100011033. Data: https://doi.org/10.5281/zenodo.1\n"
        "https://doi.org/10.1016/j.oceaneng.2026.123456"
    )
    assert find_article_doi(text) == "10.1016/j.oceaneng.2026.123456"
    assert find_article_doi("Funded by 10.13039/501100011033 only") is None


def test_funder_only_pdf_falls_back_to_sha256(tmp_path):
    path = _pdf(tmp_path / "a.pdf", "Funded by MCIN/AEI/10.13039/501100011033. Body text.")
    assert extract_article(path).file_id == f"sha256:{hash_file(path)}"


def test_shared_doi_keys_second_file_by_sha_and_stops_flip_flopping(tmp_path, capsys):
    folder = tmp_path / "corpus"
    folder.mkdir()
    # Two different articles whose first page carries the same DOI.
    _pdf(folder / "a.pdf", "https://doi.org/10.9999/shared.1 Article A about turbines.")
    b = _pdf(folder / "b.pdf", "https://doi.org/10.9999/shared.1 Article B about hydrogels.")
    conn = get_connection(tmp_path / "test.db")
    try:
        ids = ingest_module.ingest_folder(folder, conn, token_freq_dir=tmp_path / "tf", jobs=1)
        assert ids == ["10.9999/shared.1", f"sha256:{hash_file(b)}"]
        assert "already used by a.pdf; keying b.pdf by SHA-256" in capsys.readouterr().out

        # The old code re-ingested one of the pair on every run; now both stay put.
        again = ingest_module.ingest_folder(folder, conn, token_freq_dir=tmp_path / "tf", jobs=1)
        assert again == ids
        assert "2 unchanged, 0 to ingest" in capsys.readouterr().out
        assert conn.execute("SELECT COUNT(*) FROM file_info").fetchone()[0] == 2
    finally:
        conn.close()


def test_new_version_of_same_file_still_updates(tmp_path):
    folder = tmp_path / "corpus"
    folder.mkdir()
    path = _pdf(folder / "a.pdf", "https://doi.org/10.9999/paper.1 Version one.")
    conn = get_connection(tmp_path / "test.db")
    try:
        ingest_module.ingest_folder(folder, conn, token_freq_dir=tmp_path / "tf", jobs=1)
        _pdf(path, "https://doi.org/10.9999/paper.1 Version two, recompressed.")
        ids = ingest_module.ingest_folder(folder, conn, token_freq_dir=tmp_path / "tf", jobs=1)
        assert ids == ["10.9999/paper.1"]
        assert conn.execute("SELECT content_sha256 FROM file_info").fetchall() == [(hash_file(path),)]
    finally:
        conn.close()


def test_single_file_ingest_also_guards_collisions(tmp_path):
    a = _pdf(tmp_path / "a.pdf", "https://doi.org/10.9999/shared.1 Article A.")
    b = _pdf(tmp_path / "b.pdf", "https://doi.org/10.9999/shared.1 Article B.")
    conn = get_connection(tmp_path / "test.db")
    try:
        assert ingest_module.ingest_pdf(a, conn, token_freq_dir=tmp_path / "tf") == "10.9999/shared.1"
        assert ingest_module.ingest_pdf(b, conn, token_freq_dir=tmp_path / "tf") == f"sha256:{hash_file(b)}"
    finally:
        conn.close()


def test_rows_keyed_by_bad_dois_are_rekeyed(tmp_path, capsys):
    folder = tmp_path / "corpus"
    folder.mkdir()
    path = _pdf(folder / "a.pdf", "Funded by 10.13039/501100011033. https://doi.org/10.1016/j.real.2026.7")
    conn = get_connection(tmp_path / "test.db")
    try:
        # A row as the old extractor wrote it: keyed by the funder DOI.
        conn.execute(
            "INSERT INTO file_info (file_id, source_path, file_name, content_sha256, page_count, ingested_at)"
            " VALUES ('10.13039/501100011033', ?, 'a.pdf', ?, 1, '2026-01-01')",
            (str(path), hash_file(path)),
        )
        conn.execute("INSERT INTO article_tags VALUES ('10.13039/501100011033', 'old', 'intrinsic')")
        conn.commit()

        ids = ingest_module.ingest_folder(folder, conn, token_freq_dir=tmp_path / "tf", jobs=1)

        assert ids == ["10.1016/j.real.2026.7"]
        assert "Re-keying 1 article(s)" in capsys.readouterr().out
        assert conn.execute("SELECT file_id FROM file_info").fetchall() == [("10.1016/j.real.2026.7",)]
        assert conn.execute("SELECT COUNT(*) FROM article_tags").fetchone()[0] == 0
    finally:
        conn.close()
