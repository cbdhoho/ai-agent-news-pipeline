"""수집원과 실행 설정을 모아둡니다.

도메인을 바꿀 때 수정하는 곳: SOURCES(수집원). 주제 키워드·카테고리는 consumer/domain.py에 있습니다.
"""

import os
from dataclasses import dataclass
from datetime import timedelta, timezone
from pathlib import Path

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parents[1]
load_dotenv(BASE_DIR / ".env")

KST = timezone(timedelta(hours=9))


@dataclass(frozen=True)
class Source:
    name: str
    url: str
    default_category: str
    # 날짜에 시간대 표기가 없을 때 적용할 시간대입니다.
    naive_timezone: timezone = KST


SOURCES = (
    Source("AI타임스", "https://www.aitimes.com/rss/allArticle.xml", "AI"),
    Source("GeekNews", "https://news.hada.io/rss/news", "개발"),
    Source("ZDNet Korea", "https://feeds.feedburner.com/zdkorea", "IT"),
)

COLLECT_INTERVAL_SECONDS = int(os.getenv("COLLECT_INTERVAL_SECONDS", "600"))

# Producer는 호스트에서 실행하므로 Kafka의 호스트 공개 주소를 씁니다.
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
NEWS_TOPIC = os.getenv("KAFKA_TOPIC", "news")
USER_EVENT_TOPIC = os.getenv("KAFKA_USER_EVENT_TOPIC", "user_event")

USER_AGENT = "de-pjt-news-collector/1.0"
HTTP_TIMEOUT_SECONDS = (5, 15)  # (연결, 응답)
MAX_ATTEMPTS = 3
RETRY_BACKOFF_SECONDS = 2  # 2초, 4초 순서로 대기

LOG_DIR = BASE_DIR / "logs"


def db_params() -> dict:
    return {
        "host": os.environ["POSTGRES_HOST"],
        "port": os.environ["POSTGRES_PORT"],
        "dbname": os.environ["POSTGRES_DB"],
        "user": os.environ["POSTGRES_USER"],
        "password": os.environ["POSTGRES_PASSWORD"],
        "connect_timeout": 5,
    }
