"""news 토픽 Job: Kafka 수신 → 파싱·검증 → URL별 상태 비교·가공 → PostgreSQL 저장.

오류 메시지는 Job을 멈추지 않고 news_dead_letter 테이블로 분리합니다.

    flink run -d -py /opt/flink/consumer/flink_state.py
"""

import json
import os

import psycopg2
import psycopg2.extras
from pyflink.common import Row, WatermarkStrategy
from pyflink.common.typeinfo import Types
from pyflink.datastream import OutputTag
from pyflink.datastream.functions import KeyedProcessFunction, ProcessFunction
from pyflink.datastream.state import ValueStateDescriptor

from flink_common import (
    DEAD_LETTER_FIELDS,
    DEAD_LETTER_TYPE,
    apply_sql_file,
    build_kafka_source,
    create_environments,
    db_params,
    dead_letter_row,
    register_jdbc_sink,
)
from preprocessing import log, prepare_article
from validation import parse_message

JOB_NAME = "news-article-pipeline"
TOPIC = os.getenv("KAFKA_TOPIC", "news")
GROUP_ID = "flink_state_group"

# Row 값, JDBC 테이블 컬럼, DB view 컬럼이 모두 이 순서를 따릅니다.
OUTPUT_FIELDS = (
    "title", "writer", "published_at", "collected_at", "source",
    "category", "content", "url", "keywords", "embedding",
    "topic_keywords", "content_hash", "category_source",
    "processing_status", "processing_attempts",
)
OUTPUT_TYPE = Types.ROW_NAMED(list(OUTPUT_FIELDS), [Types.STRING()] * len(OUTPUT_FIELDS))

# 상태(직전 결과)에 보관하는 필드입니다. DB 조회 결과도 같은 모양으로 맞춥니다.
STATE_FIELDS = (
    "title", "writer", "source", "published_at", "collected_at", "content_hash",
    "category", "keywords", "category_source", "embedding", "processing_attempts",
)

DEAD_LETTER = OutputTag("dead_letter", DEAD_LETTER_TYPE)

SELECT_STORED = """
SELECT title, writer, source,
       to_char(published_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"+00:00"') AS published_at,
       to_char(collected_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"+00:00"') AS collected_at,
       content_hash, category, keywords, category_source,
       embedding::text AS embedding, processing_attempts
FROM news_article WHERE url = %s
"""


class ValidateMessage(ProcessFunction):
    """정상 기사는 다음 단계로, 파싱·검증 오류는 dead letter로 보냅니다."""

    def process_element(self, raw, ctx):
        article, error = parse_message(raw)
        if error:
            stage, reason = error
            log(f"[{stage} 오류] {reason}: {str(raw)[:200]}")
            yield DEAD_LETTER, Row(*dead_letter_row(stage, reason, raw))
            return
        yield article


class PrepareArticle(KeyedProcessFunction):
    """URL별 직전 결과를 ValueState에 기억하고, 바뀐 기사만 가공해 저장 행으로 내보냅니다.

    상태가 비어 있으면(새 Job 등) DB에서 기존 행을 읽어 GMS를 다시 부르지 않게 합니다.
    """

    def open(self, runtime_context):
        self.recent = runtime_context.get_state(
            ValueStateDescriptor("prepared_article", Types.STRING())
        )
        self.conn = None

    def close(self):
        if self.conn is not None:
            self.conn.close()

    def _load_from_db(self, url):
        for attempt in (1, 2):
            try:
                if self.conn is None or self.conn.closed:
                    self.conn = psycopg2.connect(**db_params())
                    self.conn.autocommit = True
                with self.conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                    cur.execute(SELECT_STORED, (url,))
                    row = cur.fetchone()
                return dict(row) if row else None
            except psycopg2.Error as exc:
                self.conn = None
                if attempt == 2:
                    # DB를 못 읽어도 처리는 계속합니다. 이 경우 GMS를 다시 호출할 수 있습니다.
                    log(f"[DB 조회 실패, 새 기사로 처리] {url}: {exc}".strip())
        return None

    def process_element(self, article, ctx):
        url = article["url"]
        try:
            previous = self.recent.value()
            stored = json.loads(previous) if previous else self._load_from_db(url)
            prepared, code = prepare_article(article, stored)
        except Exception as exc:
            log(f"[가공 오류] {url}: {type(exc).__name__}: {exc}")
            yield DEAD_LETTER, Row(*dead_letter_row(
                "process", type(exc).__name__, json.dumps(article, ensure_ascii=False)))
            return

        if prepared is None:
            log(f"[저장 생략:{code}] {url}")
            if code == "empty_content":
                yield DEAD_LETTER, Row(*dead_letter_row(
                    "validate", "empty_content", json.dumps(article, ensure_ascii=False)))
            elif stored is not None and not previous and code != "stale":
                # DB에서 읽은 결과도 상태에 넣어 다음부터는 조회하지 않습니다.
                self.recent.update(json.dumps(stored, ensure_ascii=False))
            return

        # 상태는 JDBC 저장보다 먼저 갱신됩니다. 저장이 실패해도 DB가 기준이므로
        # Job을 새로 띄우면 DB 조회로 다시 맞춰집니다.
        self.recent.update(json.dumps({f: prepared[f] for f in STATE_FIELDS}, ensure_ascii=False))
        log(f"[저장:{code}] {prepared['category']} / {prepared['processing_status']} / {url}")

        values = {
            **prepared,
            "keywords": json.dumps(prepared["keywords"], ensure_ascii=False),
            "topic_keywords": json.dumps(prepared["topic_keywords"], ensure_ascii=False),
            "processing_attempts": str(prepared["processing_attempts"]),
        }
        yield Row(*(values[field] for field in OUTPUT_FIELDS))


def main():
    env, table_env = create_environments(JOB_NAME)
    apply_sql_file("flink_sink.sql")

    messages = env.from_source(
        build_kafka_source(TOPIC, GROUP_ID), WatermarkStrategy.no_watermarks(), f"Kafka {TOPIC}"
    )
    valid = messages.process(ValidateMessage())
    prepared = valid.key_by(lambda a: a["url"], key_type=Types.STRING()).process(
        PrepareArticle(), output_type=OUTPUT_TYPE
    )
    dead_letters = valid.get_side_output(DEAD_LETTER).union(prepared.get_side_output(DEAD_LETTER))

    register_jdbc_sink(table_env, "pg_news_sink", "news_article_flink_sink", OUTPUT_FIELDS)
    register_jdbc_sink(table_env, "pg_news_dead_letter", "news_dead_letter", DEAD_LETTER_FIELDS, 1)
    table_env.create_temporary_view("v_news", table_env.from_data_stream(prepared))
    table_env.create_temporary_view("v_news_dead_letter", table_env.from_data_stream(dead_letters))

    statements = table_env.create_statement_set()
    statements.add_insert_sql("INSERT INTO pg_news_sink SELECT * FROM v_news")
    statements.add_insert_sql("INSERT INTO pg_news_dead_letter SELECT * FROM v_news_dead_letter")
    statements.execute()
    log(f"[{JOB_NAME}] 제출 완료: topic={TOPIC}, group={GROUP_ID}")


if __name__ == "__main__":
    main()
