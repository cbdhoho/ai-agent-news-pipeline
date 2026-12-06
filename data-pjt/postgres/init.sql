-- 새 DB 볼륨을 처음 만들 때 한 번 적용됩니다.
-- 기존 볼륨에는 자동 반영되지 않으므로 구조를 바꾸면 변경 SQL을 직접 실행하거나 볼륨을 지우고 다시 만드세요.

-- 1. pgvector 확장 (embedding VECTOR(1536))
CREATE EXTENSION IF NOT EXISTS vector;

-- 2. 권한
GRANT USAGE ON SCHEMA public TO newsuser;
GRANT CREATE ON SCHEMA public TO newsuser;
ALTER DEFAULT PRIVILEGES FOR ROLE newsuser IN SCHEMA public GRANT ALL PRIVILEGES ON TABLES TO newsuser;
ALTER DEFAULT PRIVILEGES FOR ROLE newsuser IN SCHEMA public GRANT ALL PRIVILEGES ON SEQUENCES TO newsuser;
ALTER DEFAULT PRIVILEGES FOR ROLE newsuser IN SCHEMA public GRANT ALL PRIVILEGES ON FUNCTIONS TO newsuser;

-- 3. 뉴스 기사 (news 토픽). URL 1개 = 1행.
CREATE TABLE IF NOT EXISTS news_article (
    id                  SERIAL PRIMARY KEY,
    title               TEXT         NOT NULL,
    writer              VARCHAR(255) NOT NULL,
    published_at        TIMESTAMPTZ  NOT NULL,
    collected_at        TIMESTAMPTZ  NOT NULL,           -- 이 행에 반영된 마지막 메시지의 수집 시각
    source              TEXT         NOT NULL,
    category            VARCHAR(50)  NOT NULL,
    content             TEXT         NOT NULL,           -- 정제된 본문(또는 RSS 요약)
    url                 TEXT         UNIQUE NOT NULL,    -- 기사 식별 기준
    keywords            JSON         NOT NULL DEFAULT '[]'::json,   -- GMS 키워드(실패 시 주제 키워드)
    embedding           VECTOR(1536) NULL,
    -- 2회차 추가 컬럼
    topic_keywords      JSON         NOT NULL DEFAULT '[]'::json,   -- 서비스 주제(AI 에이전트) 일치 키워드
    content_hash        TEXT         NOT NULL,           -- 제목+정제 본문의 SHA-256
    category_source     VARCHAR(10)  NOT NULL,           -- gms | rule
    processing_status   VARCHAR(10)  NOT NULL CHECK (processing_status IN ('complete', 'fallback')),
    processing_attempts INTEGER      NOT NULL DEFAULT 0, -- 현재 내용 기준 GMS 호출 횟수
    first_collected_at  TIMESTAMPTZ  NOT NULL,
    updated_at          TIMESTAMPTZ  NULL,               -- 제목·본문이 실제로 바뀐 시각
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_news_article_published_at ON news_article (published_at DESC);
CREATE INDEX IF NOT EXISTS idx_news_article_category ON news_article (category);

-- 4. news 토픽에서 파싱·검증·가공에 실패한 메시지
CREATE TABLE IF NOT EXISTS news_dead_letter (
    id          BIGSERIAL PRIMARY KEY,
    stage       TEXT        NOT NULL,   -- parse | validate | process
    reason      TEXT        NOT NULL,
    raw         TEXT,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 5. 사용자 행동 이벤트 (user_event 토픽, 심화 F706). event_id 1개 = 1행.
CREATE TABLE IF NOT EXISTS user_event (
    id            BIGSERIAL PRIMARY KEY,
    event_id      TEXT        UNIQUE NOT NULL,
    user_id       TEXT        NOT NULL,
    article_url   TEXT        NOT NULL,  -- 기사보다 이벤트가 먼저 올 수 있어 FK는 두지 않습니다.
    event_type    TEXT        NOT NULL CHECK (event_type IN ('view', 'click', 'like', 'share', 'bookmark')),
    dwell_seconds INTEGER     NULL CHECK (dwell_seconds >= 0),
    occurred_at   TIMESTAMPTZ NOT NULL,
    received_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_user_event_user ON user_event (user_id, occurred_at DESC);
CREATE INDEX IF NOT EXISTS idx_user_event_article ON user_event (article_url);

CREATE TABLE IF NOT EXISTS user_event_dead_letter (
    id          BIGSERIAL PRIMARY KEY,
    stage       TEXT        NOT NULL,
    reason      TEXT        NOT NULL,
    raw         TEXT,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 6. 이미 만든 객체 권한
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO newsuser;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO newsuser;
GRANT ALL PRIVILEGES ON ALL FUNCTIONS IN SCHEMA public TO newsuser;
