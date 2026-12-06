"""1회차 수집기의 실행 결과 구조입니다. 기사 구조(Article)는 producer.models를 함께 씁니다."""

from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime


@dataclass
class RunResult:
    """수집원 하나를 한 번 처리한 결과입니다. collection_run 테이블에 1행으로 저장합니다."""

    source: str
    started_at: datetime
    finished_at: datetime | None = None
    fetched: int = 0
    inserted: int = 0
    updated: int = 0
    unchanged: int = 0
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
