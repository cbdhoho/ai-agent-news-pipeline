"""실제 PostgreSQL로 저장 정책을 확인합니다.

임시 스키마를 만들어 쓰고 지우므로 기존 데이터에 영향을 주지 않습니다.
DB에 연결할 수 없으면 건너뜁니다.
"""

from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg2
import pytest

from collector import main, repository
from collector.models import RunResult
from producer.cleaner import content_hash
from producer.config import Source
from producer.fetcher import FetchError
from producer.models import Article

T0 = datetime(2026, 11, 6, 3, 0, tzinfo=timezone.utc)
SOURCE = Source("테스트", "https://example.com/rss", "AI")
INIT_SQL = Path(__file__).resolve().parents[1] / "collector" / "schema.sql"


@pytest.fixture
def conn():
    try:
        connection = repository.connect()
    except (psycopg2.OperationalError, KeyError) as exc:
        pytest.skip(f"PostgreSQL 없음: {exc}")
    with connection.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS pytest_tmp CASCADE; CREATE SCHEMA pytest_tmp;"
                    "SET search_path TO pytest_tmp;")
        cur.execute(INIT_SQL.read_text(encoding="utf-8"))
    yield connection
    with connection.cursor() as cur:
        cur.execute("DROP SCHEMA pytest_tmp CASCADE")
    connection.close()


def article(**overrides) -> Article:
    values = dict(source="테스트", url="https://example.com/1", title="제목", summary="요약",
                  author=None, category="AI", tags=("a",), published_at=T0, collected_at=T0)
    values.update(overrides)
    values["content_hash"] = content_hash(values["title"], values["summary"])
    return Article(**values)


def row(conn, url="https://example.com/1"):
    with conn.cursor() as cur:
        cur.execute("""SELECT title, summary, first_collected_at, last_collected_at, updated_at
                       FROM news_article WHERE url = %s""", (url,))
        return cur.fetchone()


def article_count(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM news_article")
        return cur.fetchone()[0]


def test_reinsert_same_article_keeps_one_row(conn):
    t1 = T0 + timedelta(minutes=10)
    assert repository.upsert_article(conn, article()) == "inserted"
    assert repository.upsert_article(conn, article(collected_at=t1)) == "unchanged"
    assert article_count(conn) == 1
    assert row(conn)[2:] == (T0, t1, None)


def test_changed_article_updates_row(conn):
    t1, t2 = T0 + timedelta(minutes=10), T0 + timedelta(minutes=20)
    repository.upsert_article(conn, article())
    assert repository.upsert_article(conn, article(title="수정", collected_at=t1)) == "updated"
    assert repository.upsert_article(conn, article(title="수정", collected_at=t2)) == "unchanged"
    assert article_count(conn) == 1
    assert row(conn) == ("수정", "요약", T0, t2, t1)


def test_missing_date_keeps_existing_date(conn):
    repository.upsert_article(conn, article())
    repository.upsert_article(
        conn, article(published_at=None, collected_at=T0 + timedelta(minutes=10)))
    with conn.cursor() as cur:
        cur.execute("SELECT published_at FROM news_article")
        assert cur.fetchone()[0] == T0


def test_empty_tags_are_saved(conn):
    assert repository.upsert_article(conn, article(tags=())) == "inserted"


def test_bad_entries_do_not_stop_the_rest(conn):
    entries = [
        {"title": "정상1", "link": "https://example.com/a"},
        {"title": "", "link": "https://example.com/b"},
        {"title": "URL 없음"},
        {"title": "정상2", "link": "https://example.com/c?utm_source=x"},
        {"title": "정상2", "link": "https://example.com/c?utm_source=y"},
    ]
    result = RunResult(SOURCE.name, T0)
    main.process_entries(conn, entries, SOURCE, result)
    assert (result.inserted, result.unchanged, result.failed) == (2, 1, 2)
    assert result.status == "partial"
    assert article_count(conn) == 2


def test_fetch_failure_is_recorded(conn, monkeypatch):
    def fail(_):
        raise FetchError("HTTP 503 (3회 시도)")
    monkeypatch.setattr(main, "fetch_entries", fail)
    result = main.collect_source(conn, SOURCE)
    assert result.status == "failed"
    with conn.cursor() as cur:
        cur.execute("SELECT status, error_message FROM collection_run")
        assert cur.fetchone() == ("failed", "HTTP 503 (3회 시도)")
