-- 저장 결과 확인용 쿼리입니다.
-- docker exec -i postgres psql -U newsuser -d news < verify/verify.sql

\echo '1. 수집원별 저장 건수, 주제 일치, 가공 상태'
SELECT source,
       count(*) AS total,
       count(*) FILTER (WHERE json_array_length(topic_keywords) > 0) AS topic_match,
       count(*) FILTER (WHERE processing_status = 'complete') AS complete,
       count(*) FILTER (WHERE processing_status = 'fallback') AS fallback,
       count(embedding) AS with_embedding
FROM news_article GROUP BY source ORDER BY source;

\echo '2. 중복 URL (0행이어야 정상)'
SELECT url, count(*) FROM news_article GROUP BY url HAVING count(*) > 1;

\echo '3. 카테고리 분포'
SELECT category, category_source, count(*) FROM news_article GROUP BY 1, 2 ORDER BY 3 DESC;

\echo '4. 필수 값·형식 점검 (모두 0이어야 정상)'
SELECT count(*) FILTER (WHERE content ~ '</?[a-zA-Z][^>]*>') AS html_left,
       count(*) FILTER (WHERE published_at > collected_at + interval '1 hour') AS future_published,
       count(*) FILTER (WHERE title = '' OR content = '' OR source = '') AS empty_required,
       count(*) FILTER (WHERE embedding IS NOT NULL AND vector_dims(embedding) <> 1536) AS wrong_dims
FROM news_article;

\echo '5. 내용이 바뀌어 갱신된 기사 (id 유지, updated_at 기록)'
SELECT id, source, left(title, 40) AS title, first_collected_at, updated_at
FROM news_article WHERE updated_at IS NOT NULL ORDER BY updated_at DESC LIMIT 10;

\echo '6. news 오류 메시지 (dead letter)'
SELECT stage, reason, count(*) FROM news_dead_letter GROUP BY 1, 2 ORDER BY 1, 2;

\echo '7. 최근 AI 에이전트 기사'
SELECT source, published_at, left(title, 45) AS title, category, topic_keywords::text, keywords::text
FROM news_article WHERE json_array_length(topic_keywords) > 0
ORDER BY published_at DESC LIMIT 5;

\echo '8. [F706] user_event 저장 결과 (total = unique_event 이어야 정상)'
SELECT count(*) AS total, count(DISTINCT event_id) AS unique_event,
       count(DISTINCT user_id) AS users, count(DISTINCT article_url) AS articles
FROM user_event;
SELECT event_type, count(*), round(avg(dwell_seconds)) AS avg_dwell FROM user_event GROUP BY 1 ORDER BY 2 DESC;

\echo '9. [F706] user_event 오류 메시지'
SELECT stage, reason, count(*) FROM user_event_dead_letter GROUP BY 1, 2 ORDER BY 1, 2;
