-- 1회차 수집기 테이블입니다. collector.repository.ensure_schema()가 collector 스키마에 만듭니다.
-- 스키마 이름을 붙이지 않고 search_path(collector)를 따르므로 테스트는 임시 스키마에 같은 구조를 만들 수 있습니다.
-- 모두 IF NOT EXISTS이므로 이미 있는 테이블의 구조는 바뀌지 않습니다. 구조를 바꾸면 변경 SQL을 직접 실행하세요.
-- 테이블 소유자는 POSTGRES_USER이므로 별도 GRANT는 필요하지 않습니다.

-- 기사 1건 = 1행. 주제와 무관한 기사도 저장하고 키워드 컬럼으로 구분합니다.
CREATE TABLE IF NOT EXISTS news_article (
    id                 BIGSERIAL PRIMARY KEY,
    source             TEXT        NOT NULL,
    url                TEXT        NOT NULL UNIQUE,    -- 추적 파라미터를 제거한 URL
    title              TEXT        NOT NULL,
    summary            TEXT,
    author             TEXT,
    category           TEXT,
    tags               TEXT[]      NOT NULL DEFAULT '{}',
    title_keywords     TEXT[]      NOT NULL DEFAULT '{}',  -- 제목에서 찾은 주제 키워드
    summary_keywords   TEXT[]      NOT NULL DEFAULT '{}',  -- 요약에서 찾은 주제 키워드
    published_at       TIMESTAMPTZ,
    first_collected_at TIMESTAMPTZ NOT NULL,
    last_collected_at  TIMESTAMPTZ NOT NULL,
    updated_at         TIMESTAMPTZ,                    -- 내용이 실제로 바뀐 시각
    content_hash       TEXT        NOT NULL            -- 제목+요약의 SHA-256
);

CREATE INDEX IF NOT EXISTS idx_news_article_published_at ON news_article (published_at DESC);
CREATE INDEX IF NOT EXISTS idx_news_article_source ON news_article (source);

-- 수집원별 실행 1회 = 1행.
CREATE TABLE IF NOT EXISTS collection_run (
    id            BIGSERIAL PRIMARY KEY,
    source        TEXT        NOT NULL,
    started_at    TIMESTAMPTZ NOT NULL,
    finished_at   TIMESTAMPTZ NOT NULL,
    status        TEXT        NOT NULL CHECK (status IN ('success', 'partial', 'failed')),
    fetched       INTEGER     NOT NULL DEFAULT 0,  -- 피드에서 읽은 항목 수
    inserted      INTEGER     NOT NULL DEFAULT 0,
    updated       INTEGER     NOT NULL DEFAULT 0,
    unchanged     INTEGER     NOT NULL DEFAULT 0,
    failed        INTEGER     NOT NULL DEFAULT 0,
    matched       INTEGER     NOT NULL DEFAULT 0,  -- 주제 키워드가 잡힌 항목 수
    error_message TEXT
);

CREATE INDEX IF NOT EXISTS idx_collection_run_started_at ON collection_run (started_at DESC);
