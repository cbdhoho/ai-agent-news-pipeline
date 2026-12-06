"""user_event 토픽(F706) 메시지 계약과 검증입니다.

필수 필드: event_id, user_id, article_url, event_type, occurred_at
선택 필드: dwell_seconds (0 이상의 정수, view에서 머문 시간)
식별 기준: event_id. 같은 event_id가 다시 오면 저장하지 않습니다.
"""

from urllib.parse import urlsplit

from validation import InvalidMessage, load_json_object, parse_time

EVENT_TYPES = ("view", "click", "like", "share", "bookmark")
REQUIRED = ("event_id", "user_id", "article_url", "event_type", "occurred_at")
OUTPUT_FIELDS = ("event_id", "user_id", "article_url", "event_type", "dwell_seconds", "occurred_at")
MAX_DWELL_SECONDS = 24 * 60 * 60


def validate_event(raw) -> dict:
    data = load_json_object(raw)
    event = {}
    for field in REQUIRED:
        value = data.get(field)
        if not isinstance(value, str) or not value.strip():
            raise InvalidMessage("validate", f"missing_{field}")
        event[field] = value.strip()

    if event["event_type"] not in EVENT_TYPES:
        raise InvalidMessage("validate", "invalid_event_type")
    parts = urlsplit(event["article_url"])
    if parts.scheme not in ("http", "https") or not parts.netloc:
        raise InvalidMessage("validate", "invalid_article_url")
    event["occurred_at"] = parse_time(event["occurred_at"], "occurred_at").isoformat()

    dwell = data.get("dwell_seconds")
    if dwell is not None:
        if isinstance(dwell, bool) or not isinstance(dwell, int) or not 0 <= dwell <= MAX_DWELL_SECONDS:
            raise InvalidMessage("validate", "invalid_dwell_seconds")
        dwell = str(dwell)
    event["dwell_seconds"] = dwell
    return event


def parse_event(raw):
    try:
        return validate_event(raw), None
    except InvalidMessage as exc:
        return None, (exc.stage, exc.reason)
