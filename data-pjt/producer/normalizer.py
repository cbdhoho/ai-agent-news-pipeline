"""수집원마다 다른 항목 형식을 공통 Article 구조로 바꿉니다."""

import logging
from datetime import datetime, timezone, tzinfo
from email.utils import parsedate_to_datetime

from producer.config import Source
from producer.models import Article

logger = logging.getLogger(__name__)


def parse_published(raw: str | None, naive_timezone: tzinfo) -> datetime | None:
    """ISO 8601과 RFC 822 날짜를 UTC로 변환합니다.

    feedparser의 published_parsed는 시간대 없는 날짜를 UTC로 간주하므로
    원본 문자열을 직접 해석합니다.
    """
    if not raw:
        return None
    raw = raw.strip()
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        try:
            parsed = parsedate_to_datetime(raw)
        except (TypeError, ValueError):
            return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=naive_timezone)
    return parsed.astimezone(timezone.utc)


def _summary(entry) -> str | None:
    if entry.get("summary"):
        return entry["summary"]
    content = entry.get("content") or []
    return content[0].get("value") if content else None


def normalize(entry, source: Source, collected_at: datetime) -> Article:
    raw_date = entry.get("published") or entry.get("updated")
    published_at = parse_published(raw_date, source.naive_timezone)
    if raw_date and published_at is None:
        logger.warning("[%s] 날짜 해석 실패: %r (%s)", source.name, raw_date, entry.get("link"))

    return Article(
        source=source.name,
        url=entry.get("link") or "",
        title=entry.get("title") or "",
        summary=_summary(entry),
        author=entry.get("author"),
        category=source.default_category,
        tags=tuple(t["term"] for t in entry.get("tags", []) if t.get("term")),
        published_at=published_at,
        collected_at=collected_at,
    )
