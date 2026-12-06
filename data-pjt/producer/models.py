"""수집 단계 사이에서 주고받는 공통 구조입니다."""

from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime


@dataclass(frozen=True)
class Article:
    source: str
    url: str
    title: str
    summary: str | None
    author: str | None
    category: str | None
    tags: tuple[str, ...]
    published_at: datetime | None
    collected_at: datetime
    title_keywords: tuple[str, ...] = ()
    summary_keywords: tuple[str, ...] = ()
    content_hash: str = ""


@dataclass
class RunResult:
    """수집원 하나를 한 번 처리한 결과입니다. 로그로 남깁니다."""

    source: str
    started_at: datetime
    finished_at: datetime | None = None
    fetched: int = 0
    sent: int = 0
    duplicate: int = 0
    failed: int = 0
    matched: int = 0
    fetch_error: str | None = None
    failure_reasons: Counter = field(default_factory=Counter)

    @property
    def status(self) -> str:
        if self.fetch_error:
            return "failed"
        return "partial" if self.failed else "success"

    @property
    def error_message(self) -> str | None:
        parts = [self.fetch_error] if self.fetch_error else []
        parts += [f"{reason} x{count}" for reason, count in self.failure_reasons.most_common()]
        return "; ".join(parts)[:1000] or None

    def record_failure(self, reason: str) -> None:
        self.failed += 1
        self.failure_reasons[reason] += 1
