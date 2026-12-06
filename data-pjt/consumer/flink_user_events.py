"""user_event 토픽 Job(F706): 사용자 행동 이벤트를 검증해 user_event 테이블에 저장합니다.

news Job과 Kafka 토픽·Consumer Group·테이블·dead letter 테이블이 모두 분리된 별도 Job입니다.

    flink run -d -py /opt/flink/consumer/flink_user_events.py
"""

import os

from pyflink.common import Row, WatermarkStrategy
from pyflink.common.typeinfo import Types
from pyflink.datastream import OutputTag
from pyflink.datastream.functions import ProcessFunction

from flink_common import (
    DEAD_LETTER_FIELDS,
    DEAD_LETTER_TYPE,
    apply_sql_file,
    build_kafka_source,
    create_environments,
    dead_letter_row,
    register_jdbc_sink,
)
from preprocessing import log
from user_event import OUTPUT_FIELDS, parse_event

JOB_NAME = "user-event-pipeline"
TOPIC = os.getenv("KAFKA_USER_EVENT_TOPIC", "user_event")
GROUP_ID = "flink_user_event_group"

OUTPUT_TYPE = Types.ROW_NAMED(list(OUTPUT_FIELDS), [Types.STRING()] * len(OUTPUT_FIELDS))
DEAD_LETTER = OutputTag("user_event_dead_letter", DEAD_LETTER_TYPE)


class ValidateEvent(ProcessFunction):
    def process_element(self, raw, ctx):
        event, error = parse_event(raw)
        if error:
            stage, reason = error
            log(f"[user_event {stage} 오류] {reason}: {str(raw)[:200]}")
            yield DEAD_LETTER, Row(*dead_letter_row(stage, reason, raw))
            return
        log(f"[user_event 저장] {event['event_type']} {event['user_id']} {event['event_id']}")
        yield Row(*(event[field] for field in OUTPUT_FIELDS))


def main():
    env, table_env = create_environments(JOB_NAME)
    apply_sql_file("user_event_sink.sql")

    messages = env.from_source(
        build_kafka_source(TOPIC, GROUP_ID), WatermarkStrategy.no_watermarks(), f"Kafka {TOPIC}"
    )
    events = messages.process(ValidateEvent(), output_type=OUTPUT_TYPE)

    register_jdbc_sink(table_env, "pg_user_event_sink", "user_event_flink_sink", OUTPUT_FIELDS)
    register_jdbc_sink(table_env, "pg_user_event_dead_letter", "user_event_dead_letter",
                       DEAD_LETTER_FIELDS, 1)
    table_env.create_temporary_view("v_user_event", table_env.from_data_stream(events))
    table_env.create_temporary_view(
        "v_user_event_dead_letter", table_env.from_data_stream(events.get_side_output(DEAD_LETTER))
    )

    statements = table_env.create_statement_set()
    statements.add_insert_sql("INSERT INTO pg_user_event_sink SELECT * FROM v_user_event")
    statements.add_insert_sql(
        "INSERT INTO pg_user_event_dead_letter SELECT * FROM v_user_event_dead_letter")
    statements.execute()
    log(f"[{JOB_NAME}] 제출 완료: topic={TOPIC}, group={GROUP_ID}")


if __name__ == "__main__":
    main()
