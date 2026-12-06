"""1회차 수집기의 PostgreSQL 저장을 담당합니다.

테이블은 collector 스키마에 있습니다. 2회차 Flink가 쓰는 public.news_article과 이름은 같지만
컬럼 구조가 달라서 스키마로 분리했습니다. 연결할 때 search_path를 collector로 지정하므로
아래 SQL은 스키마 이름 없이 씁니다.
"""

from pathlib import Path

import psycopg2

from collector.models import RunResult
from producer import config
from producer.models import Article

SCHEMA = "collector"
SCHEMA_SQL = Path(__file__).with_name("schema.sql")

UPSERT_ARTICLE = """
INSERT INTO news_article (
    source, url, title, summary, author, category, tags,
    title_keywords, summary_keywords, published_at,
    first_collected_at, last_collected_at, content_hash
) VALUES (
    %(source)s, %(url)s, %(title)s, %(summary)s, %(author)s, %(category)s, %(tags)s::text[],
    %(title_keywords)s::text[], %(summary_keywords)s::text[], %(published_at)s,
    %(collected_at)s, %(collected_at)s, %(content_hash)s
)
ON CONFLICT (url) DO UPDATE SET
    title = EXCLUDED.title,
    summary = EXCLUDED.summary,
    author = EXCLUDED.author,
    category = EXCLUDED.category,
    tags = EXCLUDED.tags,
    title_keywords = EXCLUDED.title_keywords,
    summary_keywords = EXCLUDED.summary_keywords,
    published_at = COALESCE(EXCLUDED.published_at, news_article.published_at),
    last_collected_at = EXCLUDED.last_collected_at,
    content_hash = EXCLUDED.content_hash,
    updated_at = CASE
        WHEN news_article.content_hash <> EXCLUDED.content_hash
        THEN EXCLUDED.last_collected_at
        ELSE news_article.updated_at
    END
RETURNING first_collected_at = last_collected_at AS inserted,
          updated_at IS NOT NULL AND updated_at = last_collected_at AS changed
"""

INSERT_RUN = """
INSERT INTO collection_run (
    source, started_at, finished_at, status,
    fetched, inserted, updated, unchanged, failed, matched, error_message
) VALUES (
    %(source)s, %(started_at)s, %(finished_at)s, %(status)s,
    %(fetched)s, %(inserted)s, %(updated)s, %(unchanged)s, %(failed)s, %(matched)s,
    %(error_message)s
)
"""


def connect():
    conn = psycopg2.connect(**config.db_params(), options=f"-c search_path={SCHEMA}")
    # 기사마다 커밋해서 한 건의 오류가 나머지 저장을 되돌리지 않게 합니다.
    conn.autocommit = True
    return conn


def ensure_schema(conn) -> None:
    """collector 스키마와 테이블이 없으면 만듭니다(모두 IF NOT EXISTS라 여러 번 실행해도 됩니다).

    postgres/init.sql은 새 볼륨에서만 적용되므로, 기존 DB에서도 바로 실행되도록 수집기가 직접 만듭니다.
    """
    with conn.cursor() as cur:
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
        cur.execute(SCHEMA_SQL.read_text(encoding="utf-8"))


def upsert_article(conn, article: Article) -> str:
    """저장 결과를 inserted, updated, unchanged 중 하나로 돌려줍니다."""
    params = {
        "source": article.source,
        "url": article.url,
        "title": article.title,
        "summary": article.summary,
        "author": article.author,
        "category": article.category,
        "tags": list(article.tags),
        "title_keywords": list(article.title_keywords),
        "summary_keywords": list(article.summary_keywords),
        "published_at": article.published_at,
        "collected_at": article.collected_at,
        "content_hash": article.content_hash,
    }
    with conn.cursor() as cur:
        cur.execute(UPSERT_ARTICLE, params)
        inserted, changed = cur.fetchone()
    if inserted:
        return "inserted"
    return "updated" if changed else "unchanged"


def save_run(conn, result: RunResult) -> None:
    with conn.cursor() as cur:
        cur.execute(INSERT_RUN, {
            "source": result.source,
            "started_at": result.started_at,
            "finished_at": result.finished_at,
            "status": result.status,
            "fetched": result.fetched,
            "inserted": result.inserted,
            "updated": result.updated,
            "unchanged": result.unchanged,
            "failed": result.failed,
            "matched": result.matched,
            "error_message": result.error_message,
        })
