"""Kafka news 토픽의 공통 JSON 계약입니다.

Producer와 Flink Consumer가 이 필드 목록을 함께 따릅니다.
수집원을 바꿔도 이 형식으로만 보내면 Consumer는 수정하지 않아도 됩니다.
"""

from producer.cleaner import InvalidArticle
from producer.models import Article

SCHEMA_VERSION = 1

# 모두 필수입니다. 시각은 시간대가 포함된 ISO 8601 문자열(UTC)입니다.
NEWS_FIELDS = ("title", "url", "published_at", "writer", "content", "source", "collected_at")

UNKNOWN_WRITER = "Unknown"


def to_message(article: Article) -> dict:
    """정제된 Article을 Kafka에 보낼 dict로 바꿉니다."""
    if article.published_at is None:
        raise InvalidArticle("missing_published_at")
    if not article.summary:
        # RSS의 description은 본문이 아니라 요약일 수 있지만, 이 프로젝트는 요약을 content로 씁니다.
        raise InvalidArticle("missing_content")
    return {
        "schema_version": SCHEMA_VERSION,
        "title": article.title,
        "url": article.url,
        "published_at": article.published_at.isoformat(),
        "writer": article.author or UNKNOWN_WRITER,
        "content": article.summary,
        "source": article.source,
        "collected_at": article.collected_at.isoformat(),
    }
