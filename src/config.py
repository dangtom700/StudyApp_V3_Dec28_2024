from pathlib import Path

SRC_DIR = Path(__file__).resolve().parent
REPO_ROOT = SRC_DIR.parent
PROJECT_ROOT = REPO_ROOT.parent

ARTICLES_DIR = PROJECT_ROOT / "articles"
DATA_DIR = REPO_ROOT / "data"
DB_PATH = DATA_DIR / "studyapp.db"
TOKEN_FREQ_DIR = DATA_DIR / "token_freq"
DATAMUSE_CACHE_PATH = DATA_DIR / "datamuse_cache.json"
# {sha256: file_name} for every article PDF; written by src/hash_articles.py.
# Kept next to the database it describes (see manifest_path_for).
ARTICLE_HASHES_PATH = DATA_DIR / "article_hashes.json"


def manifest_path_for(db_path: Path) -> Path:
    """The hash manifest that belongs with `db_path`: the default database gets
    ARTICLE_HASHES_PATH, and a test's temporary database gets one beside it."""
    return db_path.parent / ARTICLE_HASHES_PATH.name
