"""Kafka 메시지 파싱과 공통 기사 필드 검증입니다. Flink 없이도 테스트할 수 있습니다.

검증 결과는 (기사, None) 또는 (None, (단계, 사유)) 입니다.
- 단계 parse: JSON이 아니거나 객체가 아님 → 메시지 구조 오류
- 단계 validate: 필수 필드 누락, URL·시각 형식 오류
"""

import json
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit

# Producer와 약속한 공통 기사 필드입니다. producer/schema.py의 NEWS_FIELDS와 같아야 합니다.
INPUT_FIELDS = ("title", "url", "published_at", "writer", "content", "source", "collected_at")
REQUIRED_TEXT = ("title", "url", "source", "content")
TIME_FIELDS = ("published_at", "collected_at")
UNKNOWN_WRITER = "Unknown"

# 수집 시각보다 이만큼 늦은 발행 시각은 시간대 오류로 봅니다.
FUTURE_TOLERANCE = timedelta(hours=1)

# 넘으면 잘라서 저장합니다. URL은 식별값이라 자르지 않고 오류로 처리합니다.
MAX_LENGTH = {"title": 1000, "writer": 255, "source": 255}
MAX_URL_LENGTH = 2048


class InvalidMessage(Exception):
    def __init__(self, stage: str, reason: str):
        super().__init__(reason)
        self.stage = stage
        self.reason = reason


def parse_time(value: str, field: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise InvalidMessage("validate", f"invalid_{field}") from None
    if parsed.tzinfo is None:
        raise InvalidMessage("validate", f"naive_{field}")
    return parsed.astimezone(timezone.utc)


def load_json_object(raw) -> dict:
    try:
        data = json.loads(raw)
    except (TypeError, ValueError):
        raise InvalidMessage("parse", "invalid_json") from None
    if not isinstance(data, dict):
        raise InvalidMessage("parse", "not_object")
    return data


def _text(data: dict, field: str) -> str:
    value = data.get(field)
    if value is None:
        return ""
    if not isinstance(value, (str, int, float)):
        raise InvalidMessage("validate", f"invalid_{field}")
    return str(value).strip()


def validate_article(raw) -> dict:
    data = load_json_object(raw)
    article = {field: _text(data, field) for field in INPUT_FIELDS}

    for field in REQUIRED_TEXT + TIME_FIELDS:
        if not article[field]:
            raise InvalidMessage("validate", f"missing_{field}")

    parts = urlsplit(article["url"])
    if parts.scheme.lower() not in ("http", "https") or not parts.netloc:
        raise InvalidMessage("validate", "invalid_url")
    if len(article["url"]) > MAX_URL_LENGTH:
        raise InvalidMessage("validate", "url_too_long")

    times = {field: parse_time(article[field], field) for field in TIME_FIELDS}
    if times["published_at"] > times["collected_at"] + FUTURE_TOLERANCE:
        raise InvalidMessage("validate", "future_published_at")
    article.update({field: value.isoformat() for field, value in times.items()})

    article["writer"] = article["writer"] or UNKNOWN_WRITER
    for field, limit in MAX_LENGTH.items():
        article[field] = article[field][:limit]
    return article


def parse_message(raw):
    """(기사, None) 또는 (None, (단계, 사유))를 돌려줍니다."""
    try:
        return validate_article(raw), None
    except InvalidMessage as exc:
        return None, (exc.stage, exc.reason)
