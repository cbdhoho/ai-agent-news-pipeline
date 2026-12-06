"""값을 정제하고 필수 항목을 검증합니다."""

import hashlib
import html
import re
from dataclasses import replace
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from bs4 import BeautifulSoup

from producer.models import Article

TRACKING_PARAM = re.compile(r"^(utm_.+|gclid|fbclid)$", re.IGNORECASE)
HTML_TAG = re.compile(r"</?[a-zA-Z][^>]*>")
CONTROL_CHARS = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")


class InvalidArticle(Exception):
    """저장할 수 없는 항목입니다. 메시지는 집계에 쓰는 사유 코드입니다."""


def clean_text(value: str | None) -> str | None:
    if not value:
        return None
    text = html.unescape(value)
    if HTML_TAG.search(text):
        soup = BeautifulSoup(text, "html.parser")
        for tag in soup(["script", "style"]):
            tag.decompose()
        text = soup.get_text(" ")
    text = CONTROL_CHARS.sub("", text)
    return re.sub(r"\s+", " ", text).strip() or None


def normalize_url(url: str) -> str:
    parts = urlsplit(url.strip())
    if parts.scheme.lower() not in ("http", "https") or not parts.netloc:
        raise InvalidArticle("invalid_url")
    query = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True)
             if not TRACKING_PARAM.match(k)]
    return urlunsplit((parts.scheme.lower(), parts.netloc.lower(), parts.path,
                       urlencode(query), ""))


def clean_author(value: str | None) -> str | None:
    text = clean_text(value)
    if not text:
        return None
    return re.sub(r"\s*기자$", "", text) or None


def content_hash(title: str, summary: str | None) -> str:
    return hashlib.sha256(f"{title}\n{summary or ''}".encode("utf-8")).hexdigest()


def clean_article(article: Article) -> Article:
    if not article.url.strip():
        raise InvalidArticle("missing_url")
    url = normalize_url(article.url)
    title = clean_text(article.title)
    if not title:
        raise InvalidArticle("missing_title")
    summary = clean_text(article.summary)
    return replace(
        article,
        url=url,
        title=title,
        summary=summary,
        author=clean_author(article.author),
        tags=tuple(dict.fromkeys(t for t in map(clean_text, article.tags) if t)),
        content_hash=content_hash(title, summary),
    )
