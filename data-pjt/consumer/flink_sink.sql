-- Flink JDBC sink는 모든 값을 STRING으로 보내므로 문자열 컬럼을 가진 입력용 view를 둡니다.
-- view에 들어온 INSERT는 INSTEAD OF 트리거가 가로채 실제 테이블에 upsert합니다.
-- news Job을 제출할 때마다 적용되므로 모든 문장은 다시 실행해도 안전해야 합니다.
-- 실행 중인 다른 Job의 view를 건드리지 않도록 토픽마다 파일을 나눴습니다(user_event_sink.sql).

-- ============ news_article ============
CREATE OR REPLACE VIEW news_article_flink_sink AS
SELECT
    title::text, writer::text, published_at::text, collected_at::text, source::text,
    category::text, content::text, url::text, keywords::text, embedding::text,
    topic_keywords::text, content_hash::text, category_source::text,
    processing_status::text, processing_attempts::text
FROM news_article;

CREATE OR REPLACE FUNCTION upsert_news_article_from_flink_sink()
RETURNS trigger AS $$
BEGIN
    -- 새 URL은 INSERT, 기존 URL은 UPDATE합니다. 기존 행의 id와 first_collected_at은 유지됩니다.
    INSERT INTO news_article AS cur (
        title, writer, published_at, collected_at, source, category, content, url,
        keywords, embedding, topic_keywords, content_hash, category_source,
        processing_status, processing_attempts, first_collected_at
    ) VALUES (
        NEW.title, NEW.writer, NEW.published_at::timestamptz, NEW.collected_at::timestamptz,
        NEW.source, NEW.category, NEW.content, NEW.url,
        COALESCE(NULLIF(NEW.keywords, ''), '[]')::json,
        NULLIF(NEW.embedding, '')::vector,
        COALESCE(NULLIF(NEW.topic_keywords, ''), '[]')::json,
        NEW.content_hash, NEW.category_source, NEW.processing_status,
        NEW.processing_attempts::int, NEW.collected_at::timestamptz
    )
    ON CONFLICT (url) DO UPDATE SET
        title = EXCLUDED.title,
        writer = EXCLUDED.writer,
        published_at = EXCLUDED.published_at,
        collected_at = EXCLUDED.collected_at,
        source = EXCLUDED.source,
        category = EXCLUDED.category,
        content = EXCLUDED.content,
        keywords = EXCLUDED.keywords,
        embedding = EXCLUDED.embedding,
        topic_keywords = EXCLUDED.topic_keywords,
        content_hash = EXCLUDED.content_hash,
        category_source = EXCLUDED.category_source,
        processing_status = EXCLUDED.processing_status,
        processing_attempts = EXCLUDED.processing_attempts,
        updated_at = CASE WHEN cur.content_hash <> EXCLUDED.content_hash
                          THEN EXCLUDED.collected_at ELSE cur.updated_at END
    -- 재처리 등으로 더 오래된 메시지가 늦게 도착하면 덮어쓰지 않습니다.
    WHERE cur.collected_at <= EXCLUDED.collected_at;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE TRIGGER trg_upsert_news_article_from_flink_sink
INSTEAD OF INSERT ON news_article_flink_sink
FOR EACH ROW EXECUTE FUNCTION upsert_news_article_from_flink_sink();
