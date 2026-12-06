# 1회차 환경 구성 가이드

이번 회차에는 뉴스 수집 코드를 PostgreSQL과 연결합니다. 제공 예시는 **RSS에서 기사를 가져와 Python으로 필요한 값을 추출하고 DB에 저장한 뒤 SQL로 확인하는 흐름**을 보여줍니다. RSS 주소, 수집 주기, 테이블 구조는 팀이 설계한 뉴스 데이터에 맞게 조정할 수 있습니다.

```text
뉴스 RSS → Python 수집·정제 → PostgreSQL 저장 → SQL 조회
```

## 제공된 파일의 역할

| 파일 | 의미 |
| --- | --- |
| `.env.example` | DB 이름·계정·접속 주소·포트의 설정 예시입니다. `.env`로 복사한 값은 Docker와 Python 코드가 DB에 연결할 때 사용합니다. |
| `docker-compose-postgres.yml` | PostgreSQL 컨테이너의 실행 조건을 정합니다. DB 데이터는 Docker 볼륨에 보관하므로 컨테이너를 다시 실행해도 유지됩니다. |
| `postgres/init.sql` | 새 DB 볼륨을 처음 만들 때 예시 테이블을 생성합니다. 팀이 설계한 저장 구조에 맞게 수정할 수 있습니다. |
| `producer/rss_db_test.py` | RSS를 주기적으로 읽고 기사 정보를 `news_article` 테이블에 저장하는 간단한 예시입니다. |

`news_article`에는 제목, 내용 또는 요약, 출처, URL, 발행 시각, 수집 시각 등이 들어갑니다. URL은 동일 기사를 구분하는 예시 기준입니다. `keywords`와 `embedding`은 이후 기능을 고려한 예시 컬럼이며 이번 회차의 필수 구현 항목은 아닙니다. 실제 RSS의 `description`은 기사 원문이 아니라 요약일 수 있으므로, 저장할 값의 의미를 확인하세요.

## PostgreSQL 연결 환경

`.env`의 DB 이름·사용자·비밀번호는 PostgreSQL을 만들 때 사용하고, 호스트·포트는 Python 코드가 DB에 접속할 때 사용합니다. 제공된 값은 로컬 실습용 예시입니다. 실제 비밀번호나 API 키는 저장소에 올리지 마세요.

```bash
docker network create de_net
docker compose -f docker-compose-postgres.yml up -d
```

`de_net`은 이번 DB 컨테이너와 이후 다른 컨테이너가 같은 네트워크에서 통신할 수 있도록 준비하는 이름입니다. 이미 만들어져 있다면 첫 명령은 생략합니다. Compose는 `.env`의 값으로 PostgreSQL 컨테이너를 시작하고, DB 파일을 `postgres_data` 볼륨에 저장합니다.

```bash
docker compose -f docker-compose-postgres.yml ps
```

이 명령으로 DB 컨테이너가 실행 중인지 확인합니다. 컨테이너를 처음 시작할 때 `postgres/init.sql`이 적용됩니다. **기존 볼륨이 있는 상태에서 이 파일만 수정해도 테이블은 자동으로 바뀌지 않습니다.** 기존 DB의 구조를 변경하려면 변경 SQL을 직접 실행하거나 팀의 초기화 절차를 정해야 합니다.

## 저장 흐름 확인

```bash
python producer/rss_db_test.py
```

예시 코드는 RSS를 60초마다 확인하고, 같은 URL이 이미 있으면 중복 삽입을 건너뜁니다. 이 코드로 수집부터 DB 저장까지 연결되는 기본 흐름을 확인한 뒤, 팀이 정한 데이터 항목과 수집 주기에 맞게 수정하세요. HTML 정제, 누락 값·오류 처리, 변경 기사 갱신, 실행 결과 집계는 요구사항에 맞게 구현해야 합니다.

---

# 2회차 스트리밍 데이터 파이프라인 구성 가이드

이번 회차에는 1회차의 기사 필드와 URL 식별 기준을 Kafka와 Flink로 연결합니다. 

**Producer가 RSS 기사를 공통 JSON으로 Kafka에 보내고, Flink가 필드를 검증·가공해 PostgreSQL에 저장**합니다. 임베딩은 선택 기능이며 기본 설정에서는 생성하지 않습니다.

```text
뉴스 RSS → Python Producer → Kafka news 토픽 → Flink Consumer → PostgreSQL
                                            검증·분류·키워드     URL 기준 갱신
```

## 제공된 파일의 역할

| 파일 | 의미 |
| --- | --- |
| `producer/rss_kafka_producer.py` | 60초마다 RSS를 확인하고 본문 또는 요약을 기사 JSON으로 만들어 Kafka에 전송합니다. |
| `docker-compose-kafka.yml` | Kafka 브로커와 Zookeeper를 `de_net`에서 실행합니다. |
| `docker-compose-flink.yml` | JobManager·TaskManager를 띄우고 `flink_consumer` 서비스가 Job을 자동 제출합니다. |
| `Dockerfile`, `lib/` | PyFlink와 Kafka·JDBC 커넥터를 포함한 실행 이미지를 구성합니다. |
| `consumer/flink_state.py` | KafkaSource 수신, 필수 필드·시각 검증, URL별 상태 처리, JDBC sink를 담당합니다. |
| `consumer/start_flink.sh` | JobManager가 준비되면 Consumer Job을 시작합니다. |
| `consumer/preprocessing.py` | 본문에서 카테고리와 키워드를 만들고, 설정에 따라 임베딩을 생성합니다. |
| `consumer/flink_sink.sql` | JDBC sink 입력용 view와 URL 기준 갱신 트리거를 정의합니다. Job 시작 시 적용됩니다. |
| `postgres/init.sql` | `news_article` 테이블, URL 고유 제약, JSON·vector 컬럼을 정의합니다. 새 DB 볼륨에서만 자동 적용됩니다. |

Kafka 입력 계약은 `title`, `url`, `published_at`, `writer`, `content`, `source`, `collected_at`입니다. 발행·수집 시각은 시간대가 포함된 ISO 8601 문자열입니다. 제목·URL·출처·본문이 없거나 시각이 잘못된 메시지는 Flink에서 건너뜁니다. URL이 같은 기사는 DB에서 한 행으로 유지하고, 내용이나 제목이 바뀌면 기존 행을 갱신합니다.

## Kafka·Flink 연결 환경

PostgreSQL 접속 정보와 `GMS_KEY`를 설정합니다. 기존 `.env`가 있으면 덮어쓰지 않습니다. 키가 없거나 가공 호출이 실패하면 기본 분류와 빈 키워드를 저장하고 다음 입력에서 다시 시도합니다.

```bash
docker compose -f docker-compose-postgres.yml up -d
docker compose -f docker-compose-kafka.yml up -d

# 기존 토픽이 없는 경우 생성
docker compose -f docker-compose-kafka.yml exec kafka kafka-topics --bootstrap-server kafka:29092 \
  --create --if-not-exists --topic news --partitions 1 --replication-factor 1
docker compose -f docker-compose-flink.yml up -d
```

호스트의 Producer는 `localhost:9092`, Docker 네트워크 안의 Flink는 `kafka:29092`, PostgreSQL은 `postgres:5432`로 접속합니다. Kafka를 먼저 실행한 뒤 Flink Compose를 시작합니다. `flink_consumer`는 JobManager가 준비될 때까지 기다린 뒤 Flink Job을 실행합니다. 이미 실행 중인 Job이 있으면 중복 제출을 건너뜁니다.

```bash
docker compose -f docker-compose-flink.yml logs flink_consumer
docker compose -f docker-compose-flink.yml exec jobmanager flink list
```

처음 Job을 제출한 `flink_consumer`는 실행 중인 Job에 연결된 상태로 유지됩니다. 이미 Job이 실행 중이면 제출하지 않고 종료됩니다. Kafka와 PostgreSQL은 별도 Compose 파일에서 먼저 시작해야 합니다.

## 메시지 전송과 저장 흐름 확인

다른 터미널에서 Producer를 실행합니다. 같은 URL도 다음 주기에 다시 보내므로 변경된 기사를 처리할 수 있습니다.

```bash
python producer/rss_kafka_producer.py
```

토픽 메시지, Flink Job 상태, 저장된 기사 순서로 확인합니다. 첫 명령은 계속 메시지를 기다리므로 확인 후 Ctrl+C로 종료합니다.

```bash
docker compose -f docker-compose-flink.yml exec jobmanager flink list
```

`ENABLE_EMBEDDING=true`라면 첫 조회의 `embedding_dims`가 1536인지 확인합니다. 두 번째 조회가 비어 있으면 URL별 중복 행이 없습니다. 같은 URL을 다시 보내고 본문이나 제목을 바꿔서 기존 `id`와 저장 값이 어떻게 변하는지도 확인합니다. 잘못된 JSON·누락 URL·GMS 실패·DB 오류·Job 재시작은 각각 로그와 SQL 결과를 함께 기록합니다.

## 재처리 기준

Consumer Group은 `flink_state_group`이고, 시작 offset은 커밋된 위치가 있으면 이를 사용하며 없으면 Kafka에 남아 있는 메시지의 처음부터 읽습니다. 현재 Job에는 체크포인트가 설정되지 않았습니다. 

따라서 새 Job을 제출하면 URL별 `ValueState`를 복원하지 못하고, 재수신한 기사에 대한 GMS 호출이 반복될 수 있습니다. 