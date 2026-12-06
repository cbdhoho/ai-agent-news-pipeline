"""검증용 메시지를 news 토픽에 보냅니다. 정상·중복·변경·오류 입력을 한 번에 재현합니다.

    python -m producer.send_test_messages

각 시나리오의 기대 결과는 README의 '검증 방법'과 verify/verify.sql에 있습니다.
"""

import json
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

from producer import config

TEST_URL = "https://example.com/de-pjt/test-article"
# 반복 메시지가 '같은 기사'가 되도록 발행 시각은 한 번만 정합니다. 수집 시각만 매번 바뀝니다.
PUBLISHED_AT = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()


def article(**overrides) -> dict:
    return {
        "schema_version": 1,
        "title": "테스트 기사: 사내 업무를 돕는 AI 에이전트와 MCP 연동",
        "url": TEST_URL,
        "published_at": PUBLISHED_AT,
        "writer": "테스트",
        "content": "<p>기업들이 MCP 기반 <b>AI 에이전트</b>를 업무 시스템에 붙이고 있다.</p>",
        "source": "테스트",
        "collected_at": datetime.now(timezone.utc).isoformat(),
        **overrides,
    }


def scenarios():
    old = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
    yield "1 정상 신규 기사", json.dumps(article(), ensure_ascii=False)
    yield "2 같은 기사 반복 (저장 생략)", json.dumps(article(), ensure_ascii=False)
    yield "3 본문 변경 (같은 id로 갱신)", json.dumps(
        article(content="<p>본문이 수정되었다. AI 에이전트 보안 가이드라인 발표.</p>"), ensure_ascii=False)
    yield "4 오래된 수집 시각 (덮어쓰지 않음)", json.dumps(
        article(content="오래된 내용", collected_at=old, published_at=old), ensure_ascii=False)
    yield "5 잘못된 JSON", '{"title": "깨진 JSON", "url": '
    yield "6 JSON 배열", "[1, 2, 3]"
    yield "7 URL 누락", json.dumps(article(url=""), ensure_ascii=False)
    yield "8 시간대 없는 발행 시각", json.dumps(
        article(url=TEST_URL + "-naive", published_at="2026-11-13T10:00:00"), ensure_ascii=False)
    yield "9 HTML만 있는 본문", json.dumps(
        article(url=TEST_URL + "-empty", content="<p> </p><br/>"), ensure_ascii=False)


def main() -> None:
    # 오류 메시지도 그대로 보내야 하므로 직렬화 없이 bytes로 보냅니다.
    producer = KafkaProducer(bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS, acks="all")
    try:
        for name, value in scenarios():
            producer.send(config.NEWS_TOPIC, key=TEST_URL.encode(), value=value.encode()).get(timeout=30)
            print(f"보냄: {name}")
            time.sleep(1)  # 순서와 로그를 구분하기 쉽게 간격을 둡니다.
    finally:
        producer.close()


if __name__ == "__main__":
    main()
