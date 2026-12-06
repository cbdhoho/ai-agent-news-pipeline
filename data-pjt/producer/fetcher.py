"""피드를 내려받습니다. 일시적 오류는 재시도하고, 끝내 실패하면 FetchError를 냅니다."""

import logging
import time

import feedparser
import requests

from producer import config
from producer.config import Source

logger = logging.getLogger(__name__)

RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class FetchError(Exception):
    pass


def _download(url: str) -> bytes:
    for attempt in range(1, config.MAX_ATTEMPTS + 1):
        try:
            response = requests.get(
                url,
                timeout=config.HTTP_TIMEOUT_SECONDS,
                headers={"User-Agent": config.USER_AGENT},
            )
            if response.status_code not in RETRYABLE_STATUS:
                if not response.ok:
                    raise FetchError(f"HTTP {response.status_code}")
                return response.content
            reason = f"HTTP {response.status_code}"
        except requests.RequestException as exc:
            reason = type(exc).__name__

        if attempt == config.MAX_ATTEMPTS:
            raise FetchError(f"{reason} ({attempt}회 시도)")
        delay = config.RETRY_BACKOFF_SECONDS * 2 ** (attempt - 1)
        logger.warning("수집 재시도 %d/%d: %s (%s), %d초 대기",
                       attempt, config.MAX_ATTEMPTS, url, reason, delay)
        time.sleep(delay)
    raise AssertionError("unreachable")


def fetch_entries(source: Source) -> list:
    feed = feedparser.parse(_download(source.url))
    # HTTP 200이어도 HTML 페이지 등 피드가 아닌 응답일 수 있습니다.
    if not feed.entries:
        detail = feed.get("bozo_exception") if feed.bozo else "항목 없음"
        raise FetchError(f"피드 파싱 실패: {detail}"[:300])
    if feed.bozo:
        logger.warning("[%s] 피드 형식 경고: %s", source.name, feed.get("bozo_exception"))
    return feed.entries
