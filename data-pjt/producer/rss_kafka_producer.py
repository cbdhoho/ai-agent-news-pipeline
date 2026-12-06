"""RSS 기사를 수집해 공통 JSON 형식으로 Kafka news 토픽에 전송한다."""

import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import feedparser
import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv
from kafka import KafkaProducer


load_dotenv(Path(__file__).resolve().parents[1] / ".env")

RSS_FEED_URL = "https://www.khan.co.kr/rss/rssdata/total_news.xml"
RSS_SOURCE = "경향신문"

# Producer는 호스트에서 실행하므로 Kafka의 호스트 공개 주소를 사용한다.
KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "news")
POLL_INTERVAL_SECONDS = 60


def get_entry_value(entry, key, default="none"):
    """RSS 값이 없거나 빈 문자열이면 기본값을 돌려준다."""
    value = entry.get(key)
    if value is None:
        return default
    return str(value).strip() or default


def fetch_rss_feed():
    """RSS 항목을 Kafka에 보낼 기본 기사 정보로 바꾼다."""
    feed = feedparser.parse(RSS_FEED_URL)

    # 발행 시각과 별개로 이번 RSS 확인 시각을 모든 항목에 기록한다.
    collected_at = datetime.now(timezone.utc).isoformat()

    for entry in feed.entries:
        published = entry.get("published_parsed") or entry.get("updated_parsed")
        title = get_entry_value(entry, "title")
        url = get_entry_value(entry, "link")
        if not published or title == "none" or url == "none":
            print("[기사 건너뜀] 제목, URL 또는 발행/수정 시각 누락")
            continue

        # RSS의 날짜 구조체는 UTC로 해석해 시간대가 포함된 문자열로 보낸다.
        yield {
            "title": title,
            "url": url,
            "source": RSS_SOURCE,
            "category": get_entry_value(entry, "category", "Unknown"),
            "collected_at": collected_at,
            "summary": get_entry_value(entry, "summary"),
            "published_at": datetime(*published[:6], tzinfo=timezone.utc).isoformat(),
            "writer": get_entry_value(entry, "author", "Unknown"),
        }


def crawl_article(url):
    """기사 본문을 가져온다. 수집에 실패하면 RSS 요약을 쓰도록 none을 반환한다."""
    if not url or url == "none":
        return "none"

    try:
        response = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=10)
        response.raise_for_status()
        soup = BeautifulSoup(response.text, "html.parser")

        # 수집원 페이지의 본문 문단만 골라 메뉴·광고 문구를 제외한다.
        paragraphs = soup.find_all("p", class_="content_text text-l")
        content = "\n\n".join(p.text.strip() for p in paragraphs if p.text.strip())
        return content or "none"
    except requests.exceptions.RequestException as exc:
        print(f"[본문 수집 오류] {exc}")
        return "none"


def add_content(news_item):
    """기사 본문을 우선 사용하고, 없으면 RSS 요약의 HTML을 제거해 사용한다."""
    article = dict(news_item)

    # summary는 Kafka 공통 기사 필드가 아니므로 content를 만든 뒤 제거한다.
    summary = article.pop("summary", "")
    content = crawl_article(article["url"])
    if content == "none":
        content = BeautifulSoup(summary, "html.parser").get_text(" ", strip=True)
    article["content"] = content
    return article


def send_feed_once(producer):
    """현재 RSS 목록을 전송한다. 반복 기사도 보내 DB의 변경 처리 정책을 확인한다."""
    for news_item in fetch_rss_feed():
        article = add_content(news_item)

        # URL을 Kafka 키로 사용하면 같은 기사가 같은 파티션으로 전달된다.
        # get()으로 전송 완료를 확인한 뒤 성공 로그를 출력한다.
        producer.send(
            TOPIC,
            key=article["url"].encode("utf-8"),
            value=article,
        ).get(timeout=30)
        print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] Sent: {article['title']}")


def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
    )
    try:
        while True:
            try:
                send_feed_once(producer)
            except Exception as exc:
                print(f"[수집·전송 오류] {exc}")

            # 다음 주기에도 같은 URL을 보내 변경된 본문을 다시 확인한다.
            time.sleep(POLL_INTERVAL_SECONDS)
    finally:
        producer.close()


if __name__ == "__main__":
    main()
