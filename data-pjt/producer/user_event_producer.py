"""가상 사용자의 기사 행동 이벤트를 user_event 토픽에 보냅니다(F706 심화).

실제 서비스의 웹 로그 대신 쓰는 시뮬레이터입니다. 기사 URL은 DB에 저장된 최근 기사에서 고릅니다.

    python -m producer.user_event_producer --count 50
    python -m producer.user_event_producer --count 20 --with-invalid   # 오류·중복 이벤트 포함
"""

import argparse
import json
import random
import uuid
from datetime import datetime, timezone

import psycopg2
from kafka import KafkaProducer

from producer import config

USERS = [f"user_{i:03d}" for i in range(1, 11)]
EVENT_WEIGHTS = {"view": 60, "click": 25, "like": 8, "bookmark": 4, "share": 3}
FALLBACK_URLS = ["https://example.com/de-pjt/test-article"]


def recent_article_urls(limit: int = 50) -> list[str]:
    try:
        with psycopg2.connect(**config.db_params()) as conn, conn.cursor() as cur:
            cur.execute("SELECT url FROM news_article ORDER BY published_at DESC LIMIT %s", (limit,))
            urls = [row[0] for row in cur.fetchall()]
    except psycopg2.Error as exc:
        print(f"DB 조회 실패, 예시 URL 사용: {exc}".strip())
        return FALLBACK_URLS
    return urls or FALLBACK_URLS


def make_event(urls: list[str]) -> dict:
    event_type = random.choices(list(EVENT_WEIGHTS), weights=EVENT_WEIGHTS.values())[0]
    event = {
        "event_id": str(uuid.uuid4()),
        "user_id": random.choice(USERS),
        "article_url": random.choice(urls),
        "event_type": event_type,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
    }
    if event_type == "view":
        event["dwell_seconds"] = random.randint(3, 300)
    return event


def invalid_events(sample: dict) -> list[tuple[str, str]]:
    return [
        ("잘못된 JSON", '{"event_id": '),
        ("event_type 오류", json.dumps({**sample, "event_id": str(uuid.uuid4()), "event_type": "purchase"})),
        ("user_id 누락", json.dumps({**sample, "event_id": str(uuid.uuid4()), "user_id": ""})),
        ("dwell_seconds 음수", json.dumps({**sample, "event_id": str(uuid.uuid4()), "dwell_seconds": -5})),
        ("중복 event_id (저장 안 됨)", json.dumps(sample)),
    ]


def main() -> None:
    parser = argparse.ArgumentParser(description="사용자 행동 이벤트 시뮬레이터")
    parser.add_argument("--count", type=int, default=30)
    parser.add_argument("--with-invalid", action="store_true")
    args = parser.parse_args()

    urls = recent_article_urls()
    producer = KafkaProducer(bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS, acks="all")
    try:
        events = [make_event(urls) for _ in range(args.count)]
        messages = [(e["event_type"], json.dumps(e, ensure_ascii=False)) for e in events]
        if args.with_invalid and events:
            messages += invalid_events(events[0])
        for name, value in messages:
            # user_id를 키로 써서 한 사용자의 이벤트 순서가 유지되게 합니다.
            key = (json.loads(value).get("user_id") or "unknown") if value.endswith("}") else "unknown"
            producer.send(config.USER_EVENT_TOPIC, key=str(key).encode(), value=value.encode()).get(timeout=30)
        print(f"{config.USER_EVENT_TOPIC} 토픽에 {len(messages)}건 전송 (정상 {len(events)}건)")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
