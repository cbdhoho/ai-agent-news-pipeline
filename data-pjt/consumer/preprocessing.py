"""본문 정제, 카테고리·키워드 생성, 임베딩을 담당합니다.

가공 정책
- 본문은 HTML·제어문자를 지우고 공백을 정리한 뒤 저장합니다.
- 카테고리·키워드는 GMS(gpt-4o-mini) 한 번 호출로 만들고, 임베딩은 text-embedding-3-small로 만듭니다.
- GMS 호출이 실패하면 domain.py의 규칙으로 카테고리·키워드를 채우고 processing_status를
  'fallback'으로 저장합니다. 같은 URL이 다시 들어오면 GMS를 다시 시도합니다.
- 재시도는 같은 내용 기준 최대 MAX_GMS_ATTEMPTS회입니다. 내용이 바뀌면 횟수를 0부터 셉니다.
  GMS_KEY가 비어 있으면 호출하지 않으므로 횟수도 늘지 않습니다. 키를 넣으면 다음 입력부터 시도합니다.
- 한 번의 호출 안에서는 OpenAI 클라이언트가 네트워크 오류·429·5xx를 2회까지 재시도합니다.
"""

import hashlib
import html
import json
import os
import re
from datetime import datetime

from domain import CATEGORIES, CATEGORY_RULES, DEFAULT_CATEGORY, TOPIC_KEYWORDS

GMS_BASE_URL = "https://api.openai.com/v1"
CHAT_MODEL = "gpt-4o-mini"
EMBEDDING_MODEL = "text-embedding-3-small"
EMBEDDING_DIMS = 1536
MAX_GMS_ATTEMPTS = 3
MAX_KEYWORDS = 5
MAX_PROMPT_TOKENS = 3000
MAX_EMBEDDING_TOKENS = 8000

HTML_TAG = re.compile(r"<(script|style)\b.*?</\1>|</?[a-zA-Z][^>]*>", re.S | re.I)
CONTROL_CHARS = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")

_client = None
_encoding = None


class GmsUnavailable(Exception):
    """GMS_KEY가 없어 호출하지 않았습니다. 재시도 횟수에 넣지 않습니다."""


def log(message: str) -> None:
    # Flink Python worker의 stdout은 TaskManager 로그로 모입니다.
    # PyFlink가 print를 자체 함수로 바꿔 두어 flush 같은 인자는 쓸 수 없습니다.
    print(message)


# ---------- 정제 ----------

def clean_content(text: str) -> str:
    text = html.unescape(text or "")
    text = HTML_TAG.sub(" ", text)
    text = CONTROL_CHARS.sub("", text)
    return re.sub(r"\s+", " ", text).strip()


def content_hash(title: str, content: str) -> str:
    return hashlib.sha256(f"{title}\n{content}".encode("utf-8")).hexdigest()


def find_topic_keywords(text: str) -> list[str]:
    return [name for name, pattern in TOPIC_KEYWORDS.items() if pattern.search(text)]


def rule_category(text: str) -> str:
    for category, pattern in CATEGORY_RULES:
        if pattern.search(text):
            return category
    return DEFAULT_CATEGORY


def truncate_tokens(text: str, limit: int) -> str:
    global _encoding
    try:
        import tiktoken
    except ImportError:  # 호스트 테스트 환경
        return text[: limit * 2]
    if _encoding is None:
        _encoding = tiktoken.get_encoding("cl100k_base")
    tokens = _encoding.encode(text)
    return text if len(tokens) <= limit else _encoding.decode(tokens[:limit])


# ---------- GMS ----------

def gms_enabled() -> bool:
    return bool(os.getenv("GMS_KEY") or os.getenv("OPENAI_API_KEY"))


def embedding_enabled() -> bool:
    return os.getenv("ENABLE_EMBEDDING", "true").lower() == "true"


def get_client():
    global _client
    key = os.getenv("GMS_KEY") or os.getenv("OPENAI_API_KEY")
    if not key:
        raise GmsUnavailable("GMS_KEY 없음")
    if _client is None:
        from openai import OpenAI
        _client = OpenAI(api_key=key, base_url=GMS_BASE_URL, timeout=30, max_retries=2)
    return _client


def gms_enrich(title: str, content: str) -> tuple[str, list[str]]:
    """카테고리와 키워드를 한 번의 호출로 만듭니다."""
    response = get_client().chat.completions.create(
        model=CHAT_MODEL,
        response_format={"type": "json_object"},
        temperature=0,
        max_tokens=200,
        messages=[
            {"role": "system", "content": (
                "뉴스 기사를 분류하고 핵심 키워드를 뽑습니다. "
                f"category는 {list(CATEGORIES)} 중 정확히 하나입니다. "
                f"keywords는 기사 내용을 대표하는 명사 {MAX_KEYWORDS}개입니다. "
                '다음 JSON으로만 답하세요: {"category": "...", "keywords": ["...", ...]}'
            )},
            {"role": "user", "content": truncate_tokens(f"제목: {title}\n본문: {content}", MAX_PROMPT_TOKENS)},
        ],
    )
    data = json.loads(response.choices[0].message.content)
    category = str(data.get("category", "")).strip()
    if category not in CATEGORIES:
        log(f"[GMS 분류 범위 밖] {category!r} → 규칙 분류 사용")
        category = rule_category(f"{title} {content}")
    keywords = normalize_keywords(data.get("keywords"))
    if not keywords:
        raise ValueError("GMS 키워드가 비어 있음")
    return category, keywords


def normalize_keywords(values) -> list[str]:
    if not isinstance(values, list):
        return []
    cleaned = (str(v).strip()[:50] for v in values)
    return list(dict.fromkeys(v for v in cleaned if v))[:MAX_KEYWORDS]


def gms_embedding(title: str, content: str) -> str:
    """임베딩을 pgvector 입력 형식("[0.1, ...]")으로 돌려줍니다."""
    response = get_client().embeddings.create(
        model=EMBEDDING_MODEL,
        input=truncate_tokens(f"{title}\n{content}", MAX_EMBEDDING_TOKENS),
    )
    values = response.data[0].embedding
    if len(values) != EMBEDDING_DIMS:
        raise ValueError(f"임베딩 차원 {len(values)} != {EMBEDDING_DIMS}")
    return json.dumps(values)


# ---------- 기사 한 건 가공 ----------

METADATA_FIELDS = ("writer", "source")


def _time(value: str) -> datetime:
    # 메시지와 DB 조회 결과의 ISO 표기(소수점 자리 등)가 달라 시각으로 바꿔 비교합니다.
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def prepare_article(article: dict, stored: dict | None, *, enrich=gms_enrich,
                    embed=gms_embedding, use_embedding=None):
    """저장할 행(dict)과 처리 결과 코드를 돌려줍니다. 저장할 필요가 없으면 행은 None입니다.

    stored는 같은 URL의 직전 결과입니다(Flink 상태 또는 DB). 결과 코드는 로그에 씁니다.
    """
    if use_embedding is None:
        use_embedding = embedding_enabled()

    content = clean_content(article["content"])
    if not content:
        return None, "empty_content"
    result = {**article, "content": content, "content_hash": content_hash(article["title"], content)}

    if stored and _time(stored["collected_at"]) > _time(result["collected_at"]):
        return None, "stale"

    same_content = stored is not None and stored["content_hash"] == result["content_hash"]
    if same_content:
        category, keywords = stored["category"], stored["keywords"]
        category_source, embedding = stored["category_source"], stored["embedding"]
        attempts = stored["processing_attempts"]
    else:
        category, keywords, category_source, embedding, attempts = None, [], "rule", None, 0

    need_enrich = category_source != "gms"
    need_embedding = use_embedding and embedding is None
    can_retry = attempts < MAX_GMS_ATTEMPTS and gms_enabled()
    same_metadata = (
        same_content
        and all(stored[f] == result[f] for f in METADATA_FIELDS)
        and _time(stored["published_at"]) == _time(result["published_at"])
    )
    if same_metadata and not ((need_enrich or need_embedding) and can_retry):
        return None, "unchanged"

    called = False
    if need_enrich and can_retry:
        try:
            called = True
            category, keywords = enrich(result["title"], content)
            category_source = "gms"
        except GmsUnavailable:
            called = False
        except Exception as exc:
            log(f"[분류·키워드 실패, 다음 입력 때 재시도] {result['url']}: {type(exc).__name__}: {exc}")
    if need_embedding and can_retry:
        try:
            embedding = embed(result["title"], content)
            called = True
        except GmsUnavailable:
            pass
        except Exception as exc:
            called = True
            log(f"[임베딩 실패, 다음 입력 때 재시도] {result['url']}: {type(exc).__name__}: {exc}")

    # GMS 결과가 없으면 규칙으로 채웁니다.
    text = f"{result['title']} {content}"
    if category_source != "gms":
        category = rule_category(text)
        keywords = keywords or find_topic_keywords(text)

    complete = category_source == "gms" and (embedding is not None or not use_embedding)
    result.update(
        category=category[:50],
        keywords=keywords,
        category_source=category_source,
        topic_keywords=find_topic_keywords(text),
        embedding=embedding,
        processing_status="complete" if complete else "fallback",
        processing_attempts=attempts + (1 if called else 0),
    )
    if stored is None:
        code = "new"
    elif not same_content:
        code = "changed"
    elif not same_metadata:
        code = "metadata_changed"
    else:
        code = "retried"
    return result, code
