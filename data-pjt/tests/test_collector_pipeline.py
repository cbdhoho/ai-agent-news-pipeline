"""DB 없이 실행되는 정제·변환 테스트입니다."""

from datetime import datetime, timezone

import pytest

from collector.models import RunResult
from collector.topic_filter import find_keywords
from producer.cleaner import (InvalidArticle, clean_article, clean_author, clean_text,
                              normalize_url)
from producer.config import KST, Source
from producer.normalizer import normalize, parse_published

NOW = datetime(2026, 11, 6, 3, 0, tzinfo=timezone.utc)
SOURCE = Source("테스트", "https://example.com/rss", "AI")


@pytest.mark.parametrize("raw, expected", [
    ("2026-11-06 11:47:30", datetime(2026, 11, 6, 2, 47, 30, tzinfo=timezone.utc)),
    ("2026-11-06T11:20:02+09:00", datetime(2026, 11, 6, 2, 20, 2, tzinfo=timezone.utc)),
    ("Fri, 06 Nov 2026 11:28:04 +0900", datetime(2026, 11, 6, 2, 28, 4, tzinfo=timezone.utc)),
    ("Thu, 05 Nov 2026 21:29:58 +0000", datetime(2026, 11, 5, 21, 29, 58, tzinfo=timezone.utc)),
    ("날짜 아님", None),
    (None, None),
])
def test_parse_published(raw, expected):
    assert parse_published(raw, KST) == expected


def test_normalize_url_removes_tracking_only():
    url = "HTTPS://News.Hada.io/topic?id=36687&utm_source=geeknews&utm_medium=rss#c1"
    assert normalize_url(url) == "https://news.hada.io/topic?id=36687"


@pytest.mark.parametrize("url", ["javascript:alert(1)", "/relative/path", "ftp://a.com/x"])
def test_normalize_url_rejects_invalid(url):
    with pytest.raises(InvalidArticle):
        normalize_url(url)


def test_clean_text():
    assert clean_text("<div><ul><li>첫째 &amp; 둘째</li></ul><script>x()</script></div>") == "첫째 & 둘째"
    assert clean_text("a < b 그리고  c") == "a < b 그리고 c"
    assert clean_text("널\x00문자") == "널문자"
    assert clean_text("   ") is None


def test_clean_author():
    assert clean_author("임대준 기자") == "임대준"
    assert clean_author("") is None


def _article(**overrides):
    entry = {"title": "제목", "link": "https://example.com/1", "summary": "<p>요약</p>",
             "published": "2026-11-06 11:47:30", **overrides}
    return normalize(entry, SOURCE, NOW)


def test_missing_required_fields():
    with pytest.raises(InvalidArticle, match="missing_title"):
        clean_article(_article(title="<p> </p>"))
    with pytest.raises(InvalidArticle, match="missing_url"):
        clean_article(_article(link=""))


def test_optional_fields_become_none():
    article = clean_article(_article(summary="", published="", author=""))
    assert (article.summary, article.published_at, article.author) == (None, None, None)


def test_hash_changes_only_with_content():
    base = clean_article(_article())
    assert clean_article(_article(author="다른 사람")).content_hash == base.content_hash
    assert clean_article(_article(summary="수정")).content_hash != base.content_hash


@pytest.mark.parametrize("text, expected", [
    ("MCP를 지원하는 AI 에이전트", ("에이전트", "MCP")),
    ("Agentic AI 시대", ("agentic",)),
    ("AI agents are here", ("agent",)),
    ("reagent 시약과 XMCPY", ()),
    (None, ()),
])
def test_find_keywords(text, expected):
    assert find_keywords(text) == expected


def test_run_status():
    result = RunResult("s", NOW)
    assert result.status == "success" and result.error_message is None
    result.record_failure("missing_title")
    assert result.status == "partial" and result.error_message == "missing_title x1"
    result.fetch_error = "HTTP 500"
    assert result.status == "failed"
