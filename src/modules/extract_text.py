import hashlib
import re
import unicodedata
from dataclasses import dataclass
from pathlib import Path

import fitz

DOI_RE = re.compile(r'10\.\d{4,9}/[^\s"<>,;]+')

# Registrant prefixes whose DOIs name a funder, a dataset or a code archive:
# things an article cites on its first page (funding acknowledgements, data
# availability statements), never the article itself. Keying an article by one
# of these makes unrelated articles share an id and overwrite each other.
NON_ARTICLE_DOI_PREFIXES = frozenset({
    "10.13039",  # Crossref Funder Registry
    "10.54499",  # FCT (Portugal) grant DOIs
    "10.5281",   # Zenodo
    "10.6084",   # figshare
    "10.5061",   # Dryad
    "10.17632",  # Mendeley Data
    "10.17605",  # OSF
    "10.24433",  # Code Ocean
    "10.7910",   # Harvard Dataverse
})
# "⟩" comes from HAL cover pages, which print DOIs as ⟨10.xxx/yyy⟩.
_CLOSERS = {")": "(", "]": "[", "}": "{", "⟩": "⟨"}


def clean_doi(raw: str) -> str:
    """Strip what the regex drags in after a DOI: a sentence-ending period, or
    a closing bracket from the surrounding prose. A balanced bracket stays --
    Elsevier DOIs such as 10.1016/S0013-4686(24)00377-3 contain them."""
    doi = raw
    while doi:
        last = doi[-1]
        if last == "." or (last in _CLOSERS and doi.count(last) > doi.count(_CLOSERS[last])):
            doi = doi[:-1]
        else:
            break
    return doi


def is_article_doi(doi: str) -> bool:
    """True for a clean DOI that can name an article (see NON_ARTICLE_DOI_PREFIXES)."""
    return doi.split("/", 1)[0] not in NON_ARTICLE_DOI_PREFIXES and clean_doi(doi) == doi


def find_article_doi(text: str) -> str | None:
    """The first DOI in `text` that can name an article, or None."""
    for match in DOI_RE.finditer(text):
        doi = clean_doi(match.group(0))
        if is_article_doi(doi):
            return doi
    return None


def sha_file_id(content_sha256: str) -> str:
    """The id of an article with no usable DOI."""
    return f"sha256:{content_sha256}"


@dataclass
class ExtractedArticle:
    file_id: str
    content_sha256: str
    page_count: int
    full_text: str


def hash_bytes(pdf_bytes: bytes) -> str:
    return hashlib.sha256(pdf_bytes).hexdigest()


def extract_article(pdf_path: Path, pdf_bytes: bytes | None = None) -> ExtractedArticle:
    if pdf_bytes is None:
        pdf_bytes = Path(pdf_path).read_bytes()
    content_sha256 = hash_bytes(pdf_bytes)

    doc = fitz.open(stream=pdf_bytes, filetype="pdf")
    try:
        page_count = len(doc)
        pages_text = [page.get_text() for page in doc]
    finally:
        doc.close()

    page1_text = pages_text[0] if pages_text else ""
    file_id = find_article_doi(page1_text) or sha_file_id(content_sha256)

    full_text = unicodedata.normalize("NFKC", "".join(pages_text))

    return ExtractedArticle(
        file_id=file_id,
        content_sha256=content_sha256,
        page_count=page_count,
        full_text=full_text,
    )
