"""AI 에이전트 주제 키워드를 찾아 기록합니다. 기사를 걸러내지는 않습니다."""

from dataclasses import replace

from consumer.domain import TOPIC_KEYWORDS
from producer.models import Article


def find_keywords(text: str | None) -> tuple[str, ...]:
    if not text:
        return ()
    return tuple(name for name, pattern in TOPIC_KEYWORDS.items() if pattern.search(text))


def tag_keywords(article: Article) -> Article:
    return replace(
        article,
        title_keywords=find_keywords(article.title),
        summary_keywords=find_keywords(article.summary),
    )
