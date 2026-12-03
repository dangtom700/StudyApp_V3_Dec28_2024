import fitz
import pytest

from config import ARTICLES_DIR
from hash_articles import article_path
from modules.extract_text import extract_article


@pytest.mark.parametrize(
    "filename,expected_page_count,expected_file_id,expected_sha256,expected_text_len",
    [
        (
            "Bifurcation-analysis-for-a-COVID-19-cell-model-with-pa_2026_Alexandria-Engin.pdf",
            18,
            "10.1016/j.aej.2026.04.048",
            "7346b9d295625631cc4051d98862a58508102de7e72e02062b6953ff08300e1d",
            61901,
        ),
        (
            "Reduced-order-echo-state-networks-for-model-predictive_2026_European-Journal.pdf",
            20,
            "10.1016/j.ejcon.2026.101527",
            "8495117b8a41e4da9ba39fced5bf19621e178d73bc06f00a6012e0291d0575b8",
            95302,
        ),
    ],
)
def test_extract_article_real_fixture(
    filename, expected_page_count, expected_file_id, expected_sha256, expected_text_len
):
    article = extract_article(article_path(filename))
    assert article.page_count == expected_page_count
    assert article.file_id == expected_file_id
    assert article.content_sha256 == expected_sha256
    assert len(article.full_text) == expected_text_len
    assert "Keywords:" in article.full_text


def test_extract_article_falls_back_to_sha256_when_no_doi(tmp_path):
    pdf_path = tmp_path / "no_doi.pdf"
    doc = fitz.open()
    page = doc.new_page()
    page.insert_text((72, 72), "This page has no DOI anywhere on it.")
    doc.save(pdf_path)
    doc.close()

    article = extract_article(pdf_path)

    assert article.file_id == f"sha256:{article.content_sha256}"
    assert article.page_count == 1
    assert "no DOI" in article.full_text
