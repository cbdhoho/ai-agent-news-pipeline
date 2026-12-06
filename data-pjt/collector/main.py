"""1회차 수집기: RSS 수집 → 정제 → PostgreSQL(collector 스키마) 직접 저장을 주기적으로 실행합니다.

    python -m collector.main          # 주기 실행
    python -m collector.main --once   # 1회 실행

2회차 Kafka 파이프라인(producer.main)과 수집·정제 코드(fetcher, normalizer, cleaner)를 함께 씁니다.
"""

import argparse
import logging
import time
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler

import psycopg2

from collector import repository
from collector.models import RunResult
from collector.topic_filter import tag_keywords
from producer import config
from producer.cleaner import InvalidArticle, clean_article
from producer.config import Source
from producer.fetcher import FetchError, fetch_entries
from producer.normalizer import normalize

logger = logging.getLogger("collector")

# 연결 자체가 끊긴 경우입니다. 기사 한 건의 문제가 아니므로 이번 회차를 중단합니다.
CONNECTION_ERRORS = (psycopg2.OperationalError, psycopg2.InterfaceError)


def now() -> datetime:
    return datetime.now(timezone.utc)


def process_entries(conn, entries, source: Source, result: RunResult) -> None:
    seen_urls = set()
    for entry in entries:
        link = entry.get("link")
        try:
            article = tag_keywords(clean_article(normalize(entry, source, result.started_at)))
            # 같은 피드 안의 중복 항목은 한 번만 저장합니다.
            if article.url in seen_urls:
                result.unchanged += 1
                continue
            seen_urls.add(article.url)
            if article.title_keywords or article.summary_keywords:
                result.matched += 1

            outcome = repository.upsert_article(conn, article)
            setattr(result, outcome, getattr(result, outcome) + 1)
        except InvalidArticle as exc:
            result.record_failure(str(exc))
            logger.warning("[%s] 항목 건너뜀 (%s): %s", source.name, exc, link)
        except CONNECTION_ERRORS:
            raise
        except Exception as exc:
            result.record_failure(type(exc).__name__)
            logger.exception("[%s] 항목 처리 실패: %s", source.name, link)


def collect_source(conn, source: Source) -> RunResult:
    result = RunResult(source=source.name, started_at=now())
    try:
        entries = fetch_entries(source)
        result.fetched = len(entries)
        process_entries(conn, entries, source, result)
    except FetchError as exc:
        result.fetch_error = str(exc)
        logger.error("[%s] 수집 실패: %s", source.name, exc)
    result.finished_at = now()
    repository.save_run(conn, result)
    logger.info(
        "[%s] %s 읽음=%d 신규=%d 변경=%d 유지=%d 실패=%d 주제일치=%d",
        source.name, result.status, result.fetched, result.inserted, result.updated,
        result.unchanged, result.failed, result.matched,
    )
    return result


def connect_with_retry():
    for attempt in range(1, config.MAX_ATTEMPTS + 1):
        try:
            conn = repository.connect()
            repository.ensure_schema(conn)
            return conn
        except psycopg2.OperationalError as exc:
            if attempt == config.MAX_ATTEMPTS:
                raise
            delay = config.RETRY_BACKOFF_SECONDS * 2 ** (attempt - 1)
            logger.warning("DB 연결 재시도 %d/%d (%d초 대기): %s",
                           attempt, config.MAX_ATTEMPTS, delay, str(exc).strip())
            time.sleep(delay)
    raise AssertionError("unreachable")


def run_cycle(sources=config.SOURCES) -> list[RunResult]:
    """모든 수집원을 한 번씩 처리합니다.

    DB를 쓸 수 없으면 이번 회차를 건너뜁니다. 피드에는 몇 시간 분량의 기사가
    남아 있으므로 다음 회차에 다시 가져올 수 있습니다.
    """
    results = []
    try:
        conn = connect_with_retry()
    except psycopg2.OperationalError as exc:
        logger.error("DB 연결 실패, 이번 회차 건너뜀: %s", str(exc).strip())
        return results
    try:
        for source in sources:
            results.append(collect_source(conn, source))
    except CONNECTION_ERRORS as exc:
        logger.error("DB 연결 끊김, 이번 회차 중단: %s", str(exc).strip())
    finally:
        conn.close()
    return results


def run_forever() -> None:
    logger.info("수집 시작: 주기 %d초, 수집원 %d개",
                config.COLLECT_INTERVAL_SECONDS, len(config.SOURCES))
    while True:
        started = time.monotonic()
        try:
            run_cycle()
        except Exception:
            logger.exception("회차 실행 중 예상하지 못한 오류")
        elapsed = time.monotonic() - started
        time.sleep(max(0, config.COLLECT_INTERVAL_SECONDS - elapsed))


def setup_logging() -> None:
    config.LOG_DIR.mkdir(exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        handlers=[
            logging.StreamHandler(),
            RotatingFileHandler(config.LOG_DIR / "collector.log", maxBytes=5_000_000,
                                backupCount=3, encoding="utf-8"),
        ],
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="AI 에이전트 뉴스 수집기")
    parser.add_argument("--once", action="store_true", help="1회만 실행하고 종료")
    args = parser.parse_args()
    setup_logging()
    try:
        if args.once:
            run_cycle()
        else:
            run_forever()
    except KeyboardInterrupt:
        logger.info("사용자 요청으로 종료")


if __name__ == "__main__":
    main()
