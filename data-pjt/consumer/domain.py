"""도메인 의존 설정입니다. 주제를 바꿀 때는 이 파일만 고치면 됩니다.

- CATEGORIES: GMS가 고를 수 있는 카테고리 목록
- CATEGORY_RULES: GMS를 쓸 수 없을 때 적용하는 규칙 기반 분류 (위에서부터 먼저 맞는 것)
- TOPIC_KEYWORDS: 서비스 주제(AI 에이전트) 일치 여부를 표시하는 키워드
"""

import re

DEFAULT_CATEGORY = "미분류"

CATEGORIES = (
    "AI_에이전트",
    "AI_모델·연구",
    "AI_서비스·제품",
    "반도체·인프라",
    "개발·오픈소스",
    "보안",
    "정책·규제",
    "산업·투자",
    "IT_일반",
)

# 한글 조사가 바로 붙는 경우("MCP를")가 많아 \b 대신 영문·숫자 경계를 직접 지정합니다.
_ASCII_WORD = r"(?<![A-Za-z0-9]){}(?![A-Za-z0-9])"


def _ascii(word: str, flags: int = re.IGNORECASE) -> re.Pattern:
    return re.compile(_ASCII_WORD.format(word), flags)


TOPIC_KEYWORDS = {
    "에이전트": re.compile("에이전트"),
    "에이전틱": re.compile("에이전틱|에이젠틱"),  # 매체마다 표기가 다릅니다.
    "agent": _ascii("agents?"),
    "agentic": _ascii("agentic"),
    "MCP": _ascii("MCP", 0),
    "A2A": _ascii("A2A", 0),
}

CATEGORY_RULES = (
    ("AI_에이전트", re.compile(r"에이전트|에이전틱|에이젠틱|(?<![A-Za-z])(agents?|agentic|MCP|A2A)(?![A-Za-z])", re.I)),
    ("보안", re.compile(r"보안|해킹|취약점|랜섬웨어|침해|피싱|security|vulnerab", re.I)),
    ("반도체·인프라", re.compile(r"반도체|GPU|HBM|데이터센터|엔비디아|NVIDIA|클라우드|칩", re.I)),
    ("정책·규제", re.compile(r"규제|법안|정부|정책|과기정통부|국회|가이드라인|기본법")),
    ("산업·투자", re.compile(r"투자|인수|매출|실적|상장|IPO|펀딩|유치", re.I)),
    ("개발·오픈소스", re.compile(r"오픈소스|GitHub|개발자|프로그래밍|Rust|Python|라이브러리|프레임워크", re.I)),
    ("AI_모델·연구", re.compile(r"LLM|언어모델|모델|논문|GPT|Claude|Gemini|벤치마크|추론", re.I)),
    ("AI_서비스·제품", re.compile(r"(?<![A-Za-z])AI(?![A-Za-z])|인공지능|챗봇|생성형", re.I)),
)
