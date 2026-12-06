"""Flink 없이 실행되는 Consumer 검증·가공 테스트입니다. GMS 호출은 가짜 함수로 대신합니다."""

import json

import pytest

import preprocessing
from preprocessing import clean_content, find_topic_keywords, prepare_article, rule_category
from user_event import parse_event
from validation import parse_message

T0 = "2026-11-13T01:00:00+00:00"
T1 = "2026-11-13T02:00:00+00:00"
T2 = "2026-11-13T03:00:00+00:00"


def raw(**overrides):
    data = {"title": "AI 에이전트 출시", "url": "https://example.com/a", "published_at": T0,
            "writer": "기자", "content": "<p>MCP 지원 &amp; 에이전트</p>", "source": "테스트",
            "collected_at": T1, **overrides}
    return json.dumps(data, ensure_ascii=False)


def article(**overrides):
    parsed, error = parse_message(raw(**overrides))
    assert error is None
    return parsed


# ---------- 검증 (F702, F703) ----------

@pytest.mark.parametrize("message, expected", [
    ('{"title": ', ("parse", "invalid_json")),
    ("[1, 2]", ("parse", "not_object")),
    ("null", ("parse", "not_object")),
    (raw(url=""), ("validate", "missing_url")),
    (raw(title="   "), ("validate", "missing_title")),
    (raw(content=None), ("validate", "missing_content")),
    (raw(url="ftp://x.com/a"), ("validate", "invalid_url")),
    (raw(published_at="어제"), ("validate", "invalid_published_at")),
    (raw(published_at="2026-11-13T10:00:00"), ("validate", "naive_published_at")),
    (raw(collected_at=""), ("validate", "missing_collected_at")),
    (raw(published_at="2026-11-14T09:00:00+00:00"), ("validate", "future_published_at")),
    (raw(title={"a": 1}), ("validate", "invalid_title")),
])
def test_invalid_messages(message, expected):
    assert parse_message(message) == (None, expected)


def test_valid_message_normalizes_time_and_writer():
    parsed = article(published_at="2026-11-13T10:00:00+09:00", writer="", collected_at="2026-11-13T02:00:00Z")
    assert parsed["published_at"] == T0
    assert parsed["collected_at"] == T1
    assert parsed["writer"] == "Unknown"


# ---------- 가공 ----------

def test_clean_content():
    assert clean_content("<p>a &amp; b</p><script>x()</script>\x00  c") == "a & b c"
    assert clean_content("<p> </p>") == ""


def test_rule_category_and_topic_keywords():
    assert rule_category("MCP를 쓰는 에이전트") == "AI_에이전트"
    assert rule_category("랜섬웨어 피해 확산") == "보안"
    assert rule_category("날씨가 맑다") == "미분류"
    assert find_topic_keywords("AI agents와 MCP를") == ["agent", "MCP"]


class FakeGms:
    def __init__(self, fail=False):
        self.fail, self.enrich_calls, self.embed_calls = fail, 0, 0

    def enrich(self, title, content):
        self.enrich_calls += 1
        if self.fail:
            raise TimeoutError("GMS timeout")
        return "AI_서비스·제품", ["에이전트", "출시"]

    def embed(self, title, content):
        self.embed_calls += 1
        if self.fail:
            raise TimeoutError("GMS timeout")
        return json.dumps([0.0] * 1536)


@pytest.fixture
def gms_key(monkeypatch):
    monkeypatch.setenv("GMS_KEY", "test")


def run(article_, stored, gms, use_embedding=True):
    return prepare_article(article_, stored, enrich=gms.enrich, embed=gms.embed,
                           use_embedding=use_embedding)


def to_stored(result):
    return {k: result[k] for k in ("title", "writer", "source", "published_at", "collected_at",
                                   "content_hash", "category", "keywords", "category_source",
                                   "embedding", "processing_attempts")}


def test_new_article_with_gms(gms_key):
    gms = FakeGms()
    result, code = run(article(), None, gms)
    assert code == "new"
    assert result["content"] == "MCP 지원 & 에이전트"
    assert result["category"] == "AI_서비스·제품" and result["category_source"] == "gms"
    assert result["keywords"] == ["에이전트", "출시"]
    assert result["topic_keywords"] == ["에이전트", "MCP"]
    assert result["processing_status"] == "complete" and result["processing_attempts"] == 1


def test_repeat_is_skipped_without_gms_call(gms_key):
    gms = FakeGms()
    first, _ = run(article(), None, gms)
    result, code = run(article(collected_at=T2), to_stored(first), gms)
    assert (result, code) == (None, "unchanged")
    assert gms.enrich_calls == 1


def test_changed_content_is_reprocessed(gms_key):
    gms = FakeGms()
    first, _ = run(article(), None, gms)
    result, code = run(article(content="수정된 본문", collected_at=T2), to_stored(first), gms)
    assert code == "changed" and result["processing_attempts"] == 1
    assert gms.enrich_calls == 2


def test_metadata_change_keeps_gms_result(gms_key):
    gms = FakeGms()
    first, _ = run(article(), None, gms)
    result, code = run(article(writer="다른 기자", collected_at=T2), to_stored(first), gms)
    assert code == "metadata_changed" and result["writer"] == "다른 기자"
    assert gms.enrich_calls == 1


def test_same_time_different_iso_format_is_unchanged(gms_key):
    gms = FakeGms()
    first, _ = run(article(), None, gms)
    stored = {**to_stored(first), "published_at": "2026-11-13T01:00:00.000000+00:00"}
    assert run(article(collected_at=T2), stored, gms) == (None, "unchanged")


def test_stale_message_is_skipped(gms_key):
    gms = FakeGms()
    first, _ = run(article(collected_at=T2), None, gms)
    assert run(article(content="옛 내용", collected_at=T1), to_stored(first), gms) == (None, "stale")


def test_gms_failure_falls_back_and_retries_up_to_limit(gms_key):
    gms = FakeGms(fail=True)
    result, code = run(article(), None, gms)
    assert code == "new" and result["processing_status"] == "fallback"
    assert result["category"] == "AI_에이전트" and result["category_source"] == "rule"
    assert result["keywords"] == ["에이전트", "MCP"] and result["embedding"] is None

    collected = ["2026-11-13T04:00:00+00:00", "2026-11-13T05:00:00+00:00", "2026-11-13T06:00:00+00:00"]
    stored = to_stored(result)
    codes = []
    for ts in collected:
        result, code = run(article(collected_at=ts), stored, gms)
        codes.append(code)
        if result:
            stored = to_stored(result)
    assert codes == ["retried", "retried", "unchanged"]
    assert stored["processing_attempts"] == preprocessing.MAX_GMS_ATTEMPTS

    # GMS가 회복되면 내용이 바뀐 다음 입력에서 정상 가공됩니다.
    recovered, code = run(article(content="새 본문", collected_at=T2.replace("03", "07")), stored, FakeGms())
    assert code == "changed" and recovered["processing_status"] == "complete"


def test_no_gms_key_does_not_count_attempts(monkeypatch):
    monkeypatch.delenv("GMS_KEY", raising=False)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    gms = FakeGms()
    result, _ = run(article(), None, gms)
    assert result["processing_status"] == "fallback" and result["processing_attempts"] == 0
    assert gms.enrich_calls == 0
    assert run(article(collected_at=T2), to_stored(result), gms) == (None, "unchanged")


def test_embedding_disabled_is_complete_without_vector(gms_key):
    gms = FakeGms()
    result, _ = run(article(), None, gms, use_embedding=False)
    assert result["processing_status"] == "complete" and result["embedding"] is None
    assert gms.embed_calls == 0


def test_empty_content_after_cleaning(gms_key):
    assert run(article(content="<p> </p>"), None, FakeGms()) == (None, "empty_content")


# ---------- user_event (F706) ----------

def event(**overrides):
    data = {"event_id": "e1", "user_id": "user_001", "article_url": "https://example.com/a",
            "event_type": "view", "occurred_at": T1, "dwell_seconds": 30, **overrides}
    return json.dumps(data)


def test_valid_event():
    parsed, error = parse_event(event(occurred_at="2026-11-13T11:00:00+09:00"))
    assert error is None
    assert parsed["occurred_at"] == T1 and parsed["dwell_seconds"] == "30"
    assert parse_event(event(dwell_seconds=None))[0]["dwell_seconds"] is None


@pytest.mark.parametrize("message, reason", [
    ("{", "invalid_json"),
    (event(event_type="purchase"), "invalid_event_type"),
    (event(user_id=""), "missing_user_id"),
    (event(dwell_seconds=-1), "invalid_dwell_seconds"),
    (event(dwell_seconds=True), "invalid_dwell_seconds"),
    (event(article_url="not-a-url"), "invalid_article_url"),
    (event(occurred_at="2026-11-13 10:00"), "naive_occurred_at"),
])
def test_invalid_events(message, reason):
    assert parse_event(message)[1][1] == reason
