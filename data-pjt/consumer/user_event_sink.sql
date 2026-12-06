-- user_event Job(F706)의 JDBC 입력용 view와 저장 트리거입니다. Job 제출 시 적용됩니다.

CREATE OR REPLACE VIEW user_event_flink_sink AS
SELECT event_id::text, user_id::text, article_url::text, event_type::text,
       dwell_seconds::text, occurred_at::text
FROM user_event;

CREATE OR REPLACE FUNCTION insert_user_event_from_flink_sink()
RETURNS trigger AS $$
BEGIN
    -- 이벤트는 바뀌지 않으므로 같은 event_id가 다시 오면 무시합니다.
    INSERT INTO user_event (event_id, user_id, article_url, event_type, dwell_seconds, occurred_at)
    VALUES (NEW.event_id, NEW.user_id, NEW.article_url, NEW.event_type,
            NULLIF(NEW.dwell_seconds, '')::int, NEW.occurred_at::timestamptz)
    ON CONFLICT (event_id) DO NOTHING;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE TRIGGER trg_insert_user_event_from_flink_sink
INSTEAD OF INSERT ON user_event_flink_sink
FOR EACH ROW EXECUTE FUNCTION insert_user_event_from_flink_sink();
