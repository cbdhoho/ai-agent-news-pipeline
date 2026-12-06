"""두 Flink Job(news, user_event)이 함께 쓰는 Kafka source·JDBC sink·DB 설정입니다."""

import os
from pathlib import Path

import psycopg2
from dotenv import load_dotenv
from pyflink.common import Configuration
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetResetStrategy,
    KafkaOffsetsInitializer,
    KafkaSource,
)
from pyflink.table import StreamTableEnvironment

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

CONSUMER_DIR = Path(__file__).resolve().parent
LIB_DIR = Path("/opt/flink/lib")
JARS = (
    "flink-sql-connector-kafka-5.0.0-2.2.jar",
    "flink-connector-jdbc-core-4.1.0-2.2.jar",
    "flink-connector-jdbc-postgres-4.1.0-2.2.jar",
    "postgresql-42.7.3.jar",
    "openlineage-java-1.32.0.jar",
    "openlineage-sql-java-1.32.0.jar",
)

# 체크포인트가 완료될 때 Kafka offset이 커밋됩니다. 새 Job은 커밋된 위치부터 읽습니다.
CHECKPOINT_INTERVAL_MS = int(os.getenv("FLINK_CHECKPOINT_INTERVAL_MS", "30000"))

DEAD_LETTER_FIELDS = ("stage", "reason", "raw")
DEAD_LETTER_TYPE = Types.ROW_NAMED(list(DEAD_LETTER_FIELDS), [Types.STRING()] * 3)
MAX_RAW_LENGTH = 10_000


def db_params() -> dict:
    return {
        "host": os.getenv("POSTGRES_HOST", "postgres"),
        "port": os.getenv("POSTGRES_PORT", "5432"),
        "dbname": os.getenv("POSTGRES_DB", "news"),
        "user": os.environ["POSTGRES_USER"],
        "password": os.environ["POSTGRES_PASSWORD"],
        "connect_timeout": 5,
    }


def apply_sql_file(name: str) -> None:
    """Job 제출 전에 JDBC 입력용 view와 트리거를 만듭니다."""
    with psycopg2.connect(**db_params()) as conn, conn.cursor() as cursor:
        cursor.execute((CONSUMER_DIR / name).read_text(encoding="utf-8"))


def create_environments(job_name: str):
    config = Configuration()
    config.set_string("pipeline.jars", ";".join(f"file://{LIB_DIR / jar}" for jar in JARS))
    config.set_string("pipeline.name", job_name)
    env = StreamExecutionEnvironment.get_execution_environment(configuration=config)
    env.set_parallelism(1)
    env.enable_checkpointing(CHECKPOINT_INTERVAL_MS)
    table_env = StreamTableEnvironment.create(env)
    table_env.get_config().set("pipeline.name", job_name)
    return env, table_env


def build_kafka_source(topic: str, group_id: str) -> KafkaSource:
    """커밋된 offset부터 읽고, 없으면 보관된 메시지의 처음부터 읽습니다."""
    return (
        KafkaSource.builder()
        .set_bootstrap_servers(os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"))
        .set_topics(topic)
        .set_group_id(group_id)
        .set_starting_offsets(
            KafkaOffsetsInitializer.committed_offsets(KafkaOffsetResetStrategy.EARLIEST)
        )
        .set_property("enable.auto.commit", "false")
        .set_property("commit.offsets.on.checkpoint", "true")
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )


def register_jdbc_sink(table_env, name: str, table: str, fields, flush_rows: int = 50) -> None:
    """문자열 컬럼만 가진 JDBC 테이블을 등록합니다."""
    params = db_params()
    jdbc_url = f"jdbc:postgresql://{params['host']}:{params['port']}/{params['dbname']}"
    # raw 같은 Flink SQL 예약어와 겹치지 않도록 컬럼명을 백틱으로 감쌉니다.
    columns = ",\n            ".join(f"`{field}` STRING" for field in fields)
    table_env.execute_sql(f"""
        CREATE TABLE {name} (
            {columns}
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{jdbc_url}',
            'table-name' = '{table}',
            'username' = '{params["user"]}',
            'password' = '{params["password"]}',
            'sink.buffer-flush.max-rows' = '{flush_rows}',
            'sink.buffer-flush.interval' = '500ms',
            'sink.max-retries' = '3'
        )
    """)


def dead_letter_row(stage: str, reason: str, raw) -> tuple:
    text = raw if isinstance(raw, str) else repr(raw)
    return stage, reason, text[:MAX_RAW_LENGTH]
