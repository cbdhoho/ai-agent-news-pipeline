"""RSS 수집 → 정제 → 공통 JSON → Kafka news 토픽 전송을 주기적으로 실행합니다.

    python -m producer.main          # 주기 실행
    python -m producer.main --once   # 1회 실행

같은 URL도 매 회차 다시 보냅니다. 변경 여부는 Flink와 DB가 판단합니다.
"""

import argparse
import json
import logging
import time
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler

from kafka import KafkaProducer
from kafka.errors import KafkaError

from producer import config
from producer.cleaner import InvalidArticle, clean_article
from producer.config import Source
from producer.fetcher import FetchError, fetch_entries
from producer.models import RunResult
from producer.normalizer import normalize
from producer.schema import to_message

logger = logging.getLogger("producer")


def now() -> datetime:
    return datetime.now(timezone.utc)


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=3,
        linger_ms=50,
    )


def build_messages(entries, source: Source, result: RunResult) -> list[dict]:
    """RSS 항목을 공통 JSON으로 바꿉니다. 저장할 수 없는 항목은 사유별로 셉니다."""
    messages, seen = [], set()
    for entry in entries:
        try:
            article = clean_article(normalize(entry, source, result.started_at))
            message = to_message(article)
        except InvalidArticle as exc:
            result.record_failure(str(exc))
            logger.warning("[%s] 항목 건너뜀 (%s): %s", source.name, exc, entry.get("link"))
            continue
        # 같은 피드 안에서 URL이 겹치면 한 번만 보냅니다.
        if message["url"] in seen:
            result.duplicate += 1
            continue
        seen.add(message["url"])
        messages.append(message)
    return messages


def collect_source(producer, source: Source) -> RunResult:
    result = RunResult(source=source.name, started_at=now())
    try:
        entries = fetch_entries(source)
        result.fetched = len(entries)
        messages = build_messages(entries, source, result)
        # 전송을 모두 시작한 뒤 결과를 기다립니다. URL을 키로 써서 같은 기사는 같은 파티션에 갑니다.
        futures = [(m, producer.send(config.NEWS_TOPIC, key=m["url"], value=m)) for m in messages]
        for message, future in futures:
            try:
                future.get(timeout=30)
                result.sent += 1
            except KafkaError as exc:
                result.record_failure(f"kafka_{type(exc).__name__}")
                logger.error("[%s] 전송 실패: %s (%s)", source.name, message["url"], exc)
    except FetchError as exc:
        result.fetch_error = str(exc)
        logger.error("[%s] 수집 실패: %s", source.name, exc)
    result.finished_at = now()
    logger.info("[%s] %s 읽음=%d 전송=%d 중복=%d 실패=%d %s",
                source.name, result.status, result.fetched, result.sent,
                result.duplicate, result.failed, result.error_message or "")
    return result


def run_cycle(producer, sources=config.SOURCES) -> list[RunResult]:
    results = [collect_source(producer, source) for source in sources]
    producer.flush()
    return results


def run_forever(producer) -> None:
    logger.info("수집 시작: 주기 %d초, 수집원 %d개, 토픽 %s",
                config.COLLECT_INTERVAL_SECONDS, len(config.SOURCES), config.NEWS_TOPIC)
    while True:
        started = time.monotonic()
        try:
            run_cycle(producer)
        except Exception:
            logger.exception("회차 실행 중 예상하지 못한 오류")
        time.sleep(max(0, config.COLLECT_INTERVAL_SECONDS - (time.monotonic() - started)))


def setup_logging() -> None:
    config.LOG_DIR.mkdir(exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        handlers=[
            logging.StreamHandler(),
            RotatingFileHandler(config.LOG_DIR / "producer.log", maxBytes=5_000_000,
                                backupCount=3, encoding="utf-8"),
        ],
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="뉴스 Kafka Producer")
    parser.add_argument("--once", action="store_true", help="1회만 실행하고 종료")
    args = parser.parse_args()
    setup_logging()
    producer = create_producer()
    try:
        if args.once:
            run_cycle(producer)
        else:
            run_forever(producer)
    except KeyboardInterrupt:
        logger.info("사용자 요청으로 종료")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
