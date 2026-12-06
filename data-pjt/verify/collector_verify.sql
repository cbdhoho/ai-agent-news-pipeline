-- 1회차 수집기(collector) 저장 결과 확인용 쿼리입니다.
-- docker exec -i postgres psql -U newsuser -d news < verify/collector_verify.sql

SET search_path TO collector;

\echo '1. 수집원별 저장 건수와 주제 일치 건수'
SELECT source,
       count(*) AS total,
       count(*) FILTER (WHERE cardinality(title_keywords) > 0) AS title_match,
       count(*) FILTER (WHERE cardinality(title_keywords) > 0
                           OR cardinality(summary_keywords) > 0) AS any_match
FROM news_article GROUP BY source ORDER BY source;

\echo '2. 중복 URL (0행이어야 정상)'
SELECT url, count(*) FROM news_article GROUP BY url HAVING count(*) > 1;

\echo '3. 추적 파라미터가 남은 URL (0이어야 정상)'
SELECT count(*) AS utm_left FROM news_article WHERE url LIKE '%utm_%';

\echo '4. HTML 태그가 남은 요약 (0이어야 정상)'
SELECT count(*) AS html_left FROM news_article WHERE summary ~ '</?[a-zA-Z][^>]*>';

\echo '5. 수집 시각보다 미래인 발행 시각 (시간대 오류 검사, 0이어야 정상)'
SELECT count(*) AS future_published FROM news_article WHERE published_at > first_collected_at;

\echo '6. 누락 값 현황'
SELECT count(*) AS total,
       count(*) FILTER (WHERE summary IS NULL) AS no_summary,
       count(*) FILTER (WHERE author IS NULL) AS no_author,
       count(*) FILTER (WHERE published_at IS NULL) AS no_published_at
FROM news_article;

\echo '7. 내용이 변경되어 갱신된 기사'
SELECT source, left(title, 40) AS title, first_collected_at, updated_at
FROM news_article WHERE updated_at IS NOT NULL ORDER BY updated_at DESC LIMIT 10;

\echo '8. 최근 실행 기록'
SELECT started_at, source, status, fetched, inserted, updated, unchanged, failed, matched,
       error_message
FROM collection_run ORDER BY id DESC LIMIT 12;

\echo '9. 최신 에이전트 기사'
SELECT source, published_at, left(title, 50) AS title, title_keywords
FROM news_article WHERE cardinality(title_keywords) > 0
ORDER BY published_at DESC NULLS LAST LIMIT 10;
