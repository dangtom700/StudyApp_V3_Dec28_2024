import csv
import hashlib
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from config import manifest_path_for
from hash_articles import (
    DUPLICATES_DIR_NAME,
    build_manifest,
    hash_articles,
    hash_file,
    load_manifest,
    rename_log_path_for,
)
from modules.extract_text import hash_bytes
from query import print_results


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _write(folder: Path, name: str, data: bytes) -> Path:
    path = folder / name
    path.write_bytes(data)
    return path


def _corpus(tmp_path, files: dict[str, bytes]) -> tuple[Path, Path]:
    folder = tmp_path / "corpus"
    folder.mkdir()
    for name, data in files.items():
        _write(folder, name, data)
    return folder, tmp_path / "article_hashes.json"


def _pdf_names(folder: Path) -> list[str]:
    return sorted(p.name for p in folder.glob("*.pdf"))


def test_hash_file_matches_ingest_hash(tmp_path):
    # The manifest is only useful if its keys equal file_info.content_sha256.
    data = b"%PDF-1.7 fake body" * 1000
    path = _write(tmp_path, "a.pdf", data)
    assert hash_file(path) == hash_bytes(data) == sha(data)


def test_renames_to_hash_and_records_original_names(tmp_path):
    folder, out = _corpus(tmp_path, {"A-Comprehensive-Study.pdf": b"one", "B-Other.pdf": b"two", "notes.txt": b"x"})

    by_name = hash_articles(folder, out)

    assert _pdf_names(folder) == sorted([f"{sha(b'one')}.pdf", f"{sha(b'two')}.pdf"])
    assert (folder / "notes.txt").exists()
    assert load_manifest(out) == {sha(b"one"): "A-Comprehensive-Study.pdf", sha(b"two"): "B-Other.pdf"}
    assert by_name == {f"{sha(b'one')}.pdf": sha(b"one"), f"{sha(b'two')}.pdf": sha(b"two")}

    with open(rename_log_path_for(out), newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert {(r["old_name"], r["new_name"], r["reason"]) for r in rows} == {
        ("A-Comprehensive-Study.pdf", f"{sha(b'one')}.pdf", "rename"),
        ("B-Other.pdf", f"{sha(b'two')}.pdf", "rename"),
    }


def test_second_run_keeps_names_and_renames_nothing(tmp_path):
    folder, out = _corpus(tmp_path, {"A.pdf": b"one"})
    hash_articles(folder, out)
    log_size = rename_log_path_for(out).stat().st_size

    hash_articles(folder, out)

    assert load_manifest(out) == {sha(b"one"): "A.pdf"}
    assert rename_log_path_for(out).stat().st_size == log_size


def test_new_download_joins_hash_named_corpus(tmp_path):
    folder, out = _corpus(tmp_path, {"A.pdf": b"one"})
    hash_articles(folder, out)
    _write(folder, "New-Paper.pdf", b"two")

    hash_articles(folder, out)

    assert load_manifest(out) == {sha(b"one"): "A.pdf", sha(b"two"): "New-Paper.pdf"}
    assert _pdf_names(folder) == sorted([f"{sha(b'one')}.pdf", f"{sha(b'two')}.pdf"])


def test_recompressed_file_moves_to_new_hash_and_keeps_its_name(tmp_path):
    folder, out = _corpus(tmp_path, {"A.pdf": b"original bytes"})
    hash_articles(folder, out)
    # compress_articles.ps1 rewrites the file in place under its hash name.
    _write(folder, f"{sha(b'original bytes')}.pdf", b"smaller")

    hash_articles(folder, out)

    assert _pdf_names(folder) == [f"{sha(b'smaller')}.pdf"]
    assert load_manifest(out) == {sha(b"smaller"): "A.pdf"}


def test_target_taken_by_stale_file_is_renamed_after_it_moves(tmp_path):
    # h1.pdf now holds other bytes (re-compressed), and a fresh download has
    # the bytes h1 names: h1.pdf must move away before the download can take it.
    folder, out = _corpus(tmp_path, {"A.pdf": b"v1"})
    hash_articles(folder, out)
    _write(folder, f"{sha(b'v1')}.pdf", b"v2")
    _write(folder, "A-again.pdf", b"v1")

    hash_articles(folder, out)

    assert _pdf_names(folder) == sorted([f"{sha(b'v1')}.pdf", f"{sha(b'v2')}.pdf"])
    assert load_manifest(out) == {sha(b"v2"): "A.pdf", sha(b"v1"): "A-again.pdf"}


def test_byte_identical_copies_move_to_duplicates(tmp_path):
    folder, out = _corpus(tmp_path, {"b-copy.pdf": b"same", "a.pdf": b"same", "c.pdf": b"x"})

    hash_articles(folder, out)

    assert _pdf_names(folder) == sorted([f"{sha(b'same')}.pdf", f"{sha(b'x')}.pdf"])
    assert load_manifest(out)[sha(b"same")] == "a.pdf"
    assert (folder / DUPLICATES_DIR_NAME / "b-copy.pdf").read_bytes() == b"same"


def test_build_manifest_prefers_the_copy_already_hash_named():
    h = "a" * 64
    manifest, keepers, duplicates = build_manifest({"zz.pdf": h, f"{h}.pdf": h}, {h: "Original.pdf"})
    assert manifest == {h: "Original.pdf"}
    assert keepers == {h: f"{h}.pdf"}
    assert duplicates == {h: ["zz.pdf"]}


def test_dry_run_changes_nothing(tmp_path):
    folder, out = _corpus(tmp_path, {"A.pdf": b"one"})
    hash_articles(folder, out, dry_run=True)
    assert _pdf_names(folder) == ["A.pdf"]
    assert not out.exists()
    assert not rename_log_path_for(out).exists()


def test_no_rename_only_writes_manifest(tmp_path):
    folder, out = _corpus(tmp_path, {"A.pdf": b"one"})
    assert hash_articles(folder, out, rename=False) == {"A.pdf": sha(b"one")}
    assert _pdf_names(folder) == ["A.pdf"]
    assert load_manifest(out) == {sha(b"one"): "A.pdf"}


def test_names_recovered_from_rename_log_if_manifest_is_lost(tmp_path):
    folder, out = _corpus(tmp_path, {"A.pdf": b"v1"})
    hash_articles(folder, out)
    _write(folder, f"{sha(b'v1')}.pdf", b"v2")  # recompressed: a second rename
    hash_articles(folder, out)
    os.remove(out)

    hash_articles(folder, out)

    assert load_manifest(out) == {sha(b"v2"): "A.pdf"}


def test_locked_file_keeps_its_name_and_is_reported(tmp_path, monkeypatch, capsys):
    folder, out = _corpus(tmp_path, {"A.pdf": b"one", "B.pdf": b"two"})
    real_rename = os.rename

    def flaky(src, dst):
        if Path(src).name == "B.pdf":
            raise PermissionError(13, "The process cannot access the file")
        real_rename(src, dst)

    monkeypatch.setattr(os, "rename", flaky)
    by_name = hash_articles(folder, out)

    assert by_name == {f"{sha(b'one')}.pdf": sha(b"one"), "B.pdf": sha(b"two")}
    assert "[skipped] B.pdf" in capsys.readouterr().out
    assert load_manifest(out) == {sha(b"one"): "A.pdf", sha(b"two"): "B.pdf"}


def test_load_manifest_missing_is_empty(tmp_path):
    assert load_manifest(tmp_path / "nope.json") == {}


def test_manifest_lives_beside_its_database(tmp_path):
    assert manifest_path_for(tmp_path / "studyapp.db") == tmp_path / "article_hashes.json"


def test_print_results_alternates_article_and_name_lines(capsys):
    h, stale = "a" * 64, "b" * 64
    results = [
        (1, "10.1/x", 0.9, "db-name.pdf", h),
        (2, "10.1/y", 0.5, "stale.pdf", stale),
    ]
    print_results(results, {h: "A-Comprehensive-Study-of-Things.pdf"})
    lines = capsys.readouterr().out.splitlines()
    assert lines[0] == "Rank    Score  Article / Name"
    assert lines[2:6] == [
        f"   1   0.9000  {h}.pdf",
        "               A-Comprehensive-Study-of-Things.pdf",  # aligned under the file
        f"   2   0.5000  {stale}.pdf",
        "               stale.pdf *",
    ]
    assert lines[-1].startswith("* not in article_hashes.json")
    assert len(lines[2]) == len(lines[4]) == 83  # 15-char gutter + 68-char "{sha256}.pdf"


def test_print_results_has_no_footnote_when_all_names_decode(capsys):
    h = "a" * 64
    print_results([(1, "10.1/x", 0.9, "x.pdf", h)], {h: "Name.pdf"})
    assert "not in article_hashes.json" not in capsys.readouterr().out


LEDGER_HEADER = "timestamp,file,status,in_bytes,out_bytes,pct_saved,preset,pages\r\n"


def _ledger_files(path: Path) -> list[str]:
    with open(path, newline="", encoding="utf-8") as f:
        return [row["file"] for row in csv.DictReader(f)]


def test_rename_rekeys_compression_log(tmp_path):
    from hash_articles import compression_log_path_for
    folder, out = _corpus(tmp_path, {"A.pdf": b"one", "B, with comma.pdf": b"two"})
    ledger = compression_log_path_for(out)
    ledger.write_text(
        LEDGER_HEADER
        + '2026-10-11T11:00:00,A.pdf,compressed,10,3,70.0,ebook,1\r\n'
        + '2026-10-11T11:00:01,"B, with comma.pdf",kept-original,3,3,0.0,ebook,\r\n'
        + '2026-10-11T11:00:02,gone.pdf,compressed,9,2,77.8,ebook,1\r\n',
        encoding="utf-8",
    )

    hash_articles(folder, out)

    assert _ledger_files(ledger) == [f"{sha(b'one')}.pdf", f"{sha(b'two')}.pdf", "gone.pdf"]
    assert ledger.read_bytes().startswith(LEDGER_HEADER.encode())  # header and \r\n kept


def test_compress_then_rename_keeps_ledger_in_step(tmp_path):
    # compress_articles.ps1 compresses h1.pdf in place and logs it under h1.pdf;
    # the next pipeline run renames it h2.pdf -- the ledger must follow.
    from hash_articles import compression_log_path_for
    folder, out = _corpus(tmp_path, {"A.pdf": b"original"})
    hash_articles(folder, out)
    ledger = compression_log_path_for(out)
    _write(folder, f"{sha(b'original')}.pdf", b"small")
    ledger.write_text(LEDGER_HEADER + f"2026-12-03T10:00:00,{sha(b'original')}.pdf,compressed,8,5,37.5,ebook,1\r\n",
                      encoding="utf-8")

    hash_articles(folder, out)

    assert _ledger_files(ledger) == [f"{sha(b'small')}.pdf"]


def test_rekey_from_full_rename_history(tmp_path):
    from hash_articles import compression_log_path_for, forward_renames, rekey_compression_log
    folder, out = _corpus(tmp_path, {"A.pdf": b"v1"})
    hash_articles(folder, out)                       # A.pdf -> h(v1).pdf
    _write(folder, f"{sha(b'v1')}.pdf", b"v2")
    hash_articles(folder, out)                       # h(v1).pdf -> h(v2).pdf
    ledger = compression_log_path_for(out)           # a ledger nobody re-keyed
    ledger.write_text(LEDGER_HEADER + "t,A.pdf,compressed,9,2,77.8,ebook,1\r\n", encoding="utf-8")

    assert forward_renames(rename_log_path_for(out))["A.pdf"] == f"{sha(b'v2')}.pdf"
    assert rekey_compression_log(ledger, forward_renames(rename_log_path_for(out))) == 1
    assert _ledger_files(ledger) == [f"{sha(b'v2')}.pdf"]
    assert rekey_compression_log(ledger, forward_renames(rename_log_path_for(out))) == 0  # idempotent
