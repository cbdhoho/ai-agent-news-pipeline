# AI 에이전트 뉴스 큐레이션

AI 에이전트 관련 뉴스를 모아 검색·추천하는 서비스의 데이터 프로젝트입니다. 회차별 결과물을 `data-pjt/` 한 폴더에서 이어서 개발합니다.

| 회차 | 내용 | 실행 |
| --- | --- | --- |
| 1회차 | RSS 수집·정제 → PostgreSQL 직접 저장 | `python -m collector.main` |
| 2회차 | RSS → Kafka → Flink 검증·가공(GMS 분류·키워드·임베딩) → PostgreSQL | `python -m producer.main` + Flink Job |

```text
[1회차]  RSS 3곳 ─▶ collector ─────────────────────────────────────────────▶ collector.news_article
                     수집·정제·주제 키워드·UPSERT                              └▶ collector.collection_run

[2회차]  RSS 3곳 ─▶ Producer ─▶ Kafka [news] ─▶ Flink news-article-pipeline ─▶ public.news_article
                    공통 JSON     URL을 키로     파싱·검증 → URL별 상태 → 가공     └▶ news_dead_letter (오류)

         시뮬레이터 ─▶ Kafka [user_event] ─▶ Flink user-event-pipeline ─▶ user_event       (F706 심화)
                                                                       └▶ user_event_dead_letter
```

두 회차는 수집·정제 코드(`fetcher`, `normalizer`, `cleaner`)와 주제 키워드를 함께 쓰고, 같은 DB에서 서로 다른 스키마의 테이블에 저장하므로 함께 실행해도 됩니다.

**목차**

1. [서비스 기획](#1-서비스-기획)
2. [수집원과 주기](#2-수집원과-주기)
3. [폴더 구조](#3-폴더-구조)
4. [설치와 실행](#4-설치와-실행)
5. [1회차: 수집·저장](#5-1회차-수집저장)
6. [2회차: 스트리밍 파이프라인](#6-2회차-스트리밍-파이프라인)
7. [검증](#7-검증)
8. [최종 프로젝트 활용 아이디어](#8-최종-프로젝트-활용-아이디어)
9. [도메인을 바꿀 때 수정할 곳](#9-도메인을-바꿀-때-수정할-곳)
10. [알려진 한계](#10-알려진-한계)

## 1. 서비스 기획

**주제를 AI 에이전트로 정한 이유**

IT 뉴스 피드 10곳의 기사 320건을 주제별 키워드로 세어 비교했습니다. AI 에이전트는 제목 기준 13건이 8개 매체에 고르게 나타났습니다. 데이터 엔지니어링은 1건뿐이라 일반 RSS로 수집하기 어려웠습니다. 코딩 에이전트, MCP, 기업 도입처럼 하위 주제가 나뉘어 연관 기사 추천에도 적합합니다.

**이후 단계에서 쓰는 데이터**

| 이후 기능 | 사용하는 값 |
|---|---|
| 스트리밍 (Kafka, Flink) | **2회차에서 구현.** 수집·정제 코드를 Producer로 재사용 ([6장](#6-2회차-스트리밍-파이프라인)) |
| 검색 (Elasticsearch) | `title`, `content`, `keywords` |
| 추천 | `embedding`(1536차원), `keywords`, `topic_keywords`, `user_event` |
| 배치 분석 (Airflow, Spark) | `published_at`, `source`, `category`, 키워드 컬럼, `user_event` |

## 2. 수집원과 주기

| 수집원 | 선정 이유 | 날짜 형식 | 특징 |
|---|---|---|---|
| AI타임스 | AI 전문 매체 | `2026-11-06 11:47:30` (시간대 없음) | 요약 300자 |
| GeekNews | 개발자 관점의 기사 | `2026-11-06T11:20:02+09:00` | 요약에 HTML 포함, URL에 `utm_*` 포함 |
| ZDNet Korea | 기사량이 많고 태그 제공 | `Fri, 06 Nov 2026 11:28:04 +0900` | 다른 산업 기사도 섞임 |

**수집 주기는 10분입니다.** 측정 시점의 기사 간격은 2~12분이고, 피드 하나에 담긴 기간은 가장 짧은 ZDNet Korea가 약 2시간이었습니다. 10분이면 피드에서 밀려나기 전에 기사를 가져올 수 있고, 상대 서버에도 부담이 적습니다.

수집원은 `data-pjt/producer/config.py`, 주제 키워드는 `data-pjt/consumer/domain.py`, 주기는 `.env`의 `COLLECT_INTERVAL_SECONDS`, DB 접속 정보는 `.env`의 `POSTGRES_*`에서 설정합니다. 두 회차가 같은 설정을 씁니다.

## 3. 폴더 구조

경로는 `data-pjt/` 기준입니다.

**공용 (1·2회차)**

| 경로 | 역할 |
| --- | --- |
| `producer/config.py` | 수집원, 주기, DB·Kafka 설정 |
| `producer/fetcher.py` | 피드 요청, 타임아웃, 재시도, 응답 검증 |
| `producer/normalizer.py` | 수집원별 형식을 공통 `Article`로 변환, 날짜를 UTC로 변환 |
| `producer/cleaner.py` | HTML 제거, URL 정규화, 필수값 검증, 내용 해시 생성 |
| `producer/models.py` | 공통 기사 구조 `Article` |
| `consumer/domain.py` | **도메인 의존 설정**: 카테고리 목록, 규칙 기반 분류, 주제 키워드 |
| `tests/` | 단위 테스트 78개 (1회차 27개 + 2회차 51개). DB 테스트는 PostgreSQL이 없으면 건너뜀 |

**1회차 수집기 (`collector/`)**

| 경로 | 역할 |
| --- | --- |
| `collector/main.py` | 주기 실행, 건수 집계, 로그 |
| `collector/topic_filter.py` | 제목과 요약에서 주제 키워드 표시 |
| `collector/repository.py` | 스키마 생성, UPSERT, 실행 기록 저장 |
| `collector/models.py` | 실행 결과 `RunResult` |
| `collector/schema.sql` | `collector` 스키마의 테이블 정의 |
| `verify/collector_verify.sql`, `collector_verify_result.txt` | 검증 쿼리와 실제 실행 결과 |

**2회차 스트리밍 (`producer/`, `consumer/`)**

| 경로 | 역할 |
| --- | --- |
| `producer/main.py` | RSS 수집 → 정제 → 공통 JSON → `news` 토픽 전송 (기본 10분 주기, `--once`는 1회) |
| `producer/schema.py` | **news 토픽 입력 계약**(필드 목록과 변환) |
| `producer/send_test_messages.py` | 반복·변경·오류 메시지 시나리오 9개를 전송 (검증용) |
| `producer/user_event_producer.py` | 가상 사용자 행동 이벤트를 `user_event` 토픽으로 전송 (F706) |
| `consumer/flink_state.py` | news Job: Kafka 수신, dead letter 분리, URL별 상태 비교, JDBC 저장 |
| `consumer/validation.py` | 메시지 파싱·필수 필드·URL·시각 검증 |
| `consumer/preprocessing.py` | 본문 정제, 카테고리·키워드(GMS), 임베딩, 실패 시 기본값과 재시도 |
| `consumer/flink_user_events.py`, `user_event.py` | user_event Job과 이벤트 계약·검증 (F706) |
| `consumer/flink_common.py` | 두 Job이 함께 쓰는 Kafka source, JDBC sink, 체크포인트 설정 |
| `consumer/flink_sink.sql`, `user_event_sink.sql` | JDBC 입력용 view와 upsert 트리거 (Job 제출 시 적용) |
| `consumer/start_flink.sh` | JobManager 준비 후 실행 중이 아닌 Job만 제출 |
| `postgres/init.sql` | 2회차 테이블 4개 정의 (새 볼륨에서만 자동 적용) |
| `verify/verify.sql`, `verify_result.txt` | 검증 쿼리와 실제 실행 결과 |

`producer/rss_kafka_producer.py`, `producer/rss_db_test.py`는 처음 제공된 예시이며 사용하지 않습니다. `rss_db_test.py`는 이전 테이블 구조를 기준으로 작성되어 있어서 현재 스키마에서는 동작하지 않습니다.

## 4. 설치와 실행

사전 준비: Docker Desktop, Python 3.11 이상. 아래 명령은 Git Bash 기준이며 `data-pjt` 폴더에서 실행합니다.

### 4.1 공통 준비

```bash
cd data-pjt
cp .env.example .env                 # GMS_KEY를 입력합니다 (비워 두면 2회차는 규칙 기반으로만 가공)
python -m venv .venv
.venv/Scripts/pip install -r requirements-producer.txt   # macOS/Linux: .venv/bin/pip
                                                          # 1회차만 실행할 때는 requirements-collector.txt로 충분

docker network create de_net         # 이미 있으면 생략
docker compose -f docker-compose-postgres.yml up -d
```

### 4.2 1회차 수집기

```bash
.venv/Scripts/python -m collector.main --once   # 1회 실행
.venv/Scripts/python -m collector.main          # 주기 실행 (Ctrl+C로 종료)
```

`collector` 스키마와 테이블은 수집기가 처음 연결할 때 만들므로 기존 DB 볼륨에서도 따로 SQL을 실행할 필요가 없습니다.

### 4.3 2회차 스트리밍 파이프라인

```bash
# 1) Kafka
docker compose -f docker-compose-kafka.yml up -d

# 2) 토픽 생성
docker compose -f docker-compose-kafka.yml exec kafka kafka-topics --bootstrap-server kafka:29092 \
  --create --if-not-exists --topic news --partitions 1 --replication-factor 1
docker compose -f docker-compose-kafka.yml exec kafka kafka-topics --bootstrap-server kafka:29092 \
  --create --if-not-exists --topic user_event --partitions 1 --replication-factor 1

# 3) Flink (처음에는 이미지 빌드에 몇 분 걸립니다). flink_consumer가 Job 2개를 제출하고 종료됩니다.
docker compose -f docker-compose-flink.yml up -d --build
docker compose -f docker-compose-flink.yml logs flink_consumer
docker exec jobmanager flink list -r     # news-article-pipeline, user-event-pipeline 이 RUNNING

# 4) Producer
.venv/Scripts/python -m producer.main --once     # 1회. 주기 실행은 --once 없이
.venv/Scripts/python -m producer.user_event_producer --count 30 --with-invalid
```

Flink 웹 UI는 http://localhost:8081 입니다. `.env`를 바꾼 뒤에는 `docker compose -f docker-compose-flink.yml up -d --force-recreate`로 Flink 컨테이너를 다시 띄워야 반영됩니다.

### 4.4 접속 주소

| 실행 위치 | Kafka | PostgreSQL |
| --- | --- | --- |
| 호스트(Producer, collector) | `127.0.0.1:9092` | `127.0.0.1:5432` |
| Docker 네트워크(Flink) | `kafka:29092` | `postgres:5432` |

Windows에서는 `localhost`가 IPv6(`::1`)로 먼저 해석되는데, Kafka 포트는 `127.0.0.1`에만 열려 있습니다. 그래서 `.env`와 Kafka의 advertised listener를 `127.0.0.1`로 맞췄습니다.

Docker Compose는 폴더 이름으로 볼륨 이름을 정합니다(`data-pjt_postgres_data`). 폴더 이름을 바꾸면 빈 DB가 새로 만들어지므로 주의합니다.

## 5. 1회차: 수집·저장

```text
RSS 3곳 → fetcher → normalizer → cleaner → topic_filter → repository → PostgreSQL(collector 스키마)
```

### 5.1 저장 구조

정의는 [`data-pjt/collector/schema.sql`](data-pjt/collector/schema.sql)에 있습니다. 2회차의 `public.news_article`과 이름이 같지만 컬럼 구조가 달라서 **`collector` 스키마**에 둡니다. 조회할 때는 `collector.news_article`처럼 스키마를 붙이거나 `SET search_path TO collector;`를 먼저 실행합니다.

```mermaid
erDiagram
    news_article {
        bigserial id PK
        text source
        text url UK
        text title
        text summary
        text author
        text category
        text_array tags
        text_array title_keywords
        text_array summary_keywords
        timestamptz published_at
        timestamptz first_collected_at
        timestamptz last_collected_at
        timestamptz updated_at
        text content_hash
    }
    collection_run {
        bigserial id PK
        text source
        timestamptz started_at
        timestamptz finished_at
        text status
        int fetched
        int inserted
        int updated
        int unchanged
        int failed
        int matched
        text error_message
    }
```

두 테이블은 `source` 값으로 연결해서 조회합니다. 외래 키는 두지 않았습니다.

**시간대:** 모든 시각은 `TIMESTAMPTZ`로 저장합니다. 시간대 표기가 없는 날짜는 KST로 해석합니다. `feedparser`의 `published_parsed`는 이런 날짜를 UTC로 간주해 9시간 어긋나므로 원본 문자열을 직접 해석합니다. 2회차 Producer도 같은 코드로 변환합니다.

**누락 값 기준**

| 항목 | 없을 때 처리 |
|---|---|
| `url`, `title` | 저장하지 않고 실패로 기록 |
| `summary`, `author` | NULL로 저장 |
| `published_at` | NULL로 저장. 기존 기사에 값이 있으면 유지 |
| `category` | 수집원별 기본값 사용 |

**주제 처리:** 주제와 무관한 기사도 저장합니다. RSS에서 밀려난 기사는 다시 가져올 수 없어서, 키워드를 바꿨을 때 재분류할 수 있도록 남겨둡니다. 제목 일치와 요약 일치는 컬럼을 나눠 기록합니다. 요약에만 나온 기사는 지나가듯 언급한 경우가 많으므로 서비스에서는 제목 일치를 우선합니다.

### 5.2 중복과 변경 (F604)

- 추적 파라미터(`utm_*`, `gclid`, `fbclid`)와 `#` 뒤를 제거한 URL을 기사 식별 기준으로 씁니다. `url`에 UNIQUE 제약을 걸고 UPSERT로 저장합니다.
- 같은 기사를 다시 수집하면 행이 늘지 않고 `last_collected_at`만 갱신됩니다.
- 제목이나 요약이 바뀌면 `content_hash`가 달라져 최신 값으로 덮어쓰고 `updated_at`을 기록합니다. 이전 내용은 보관하지 않습니다.

### 5.3 오류 (F605)

| 상황 | 처리 |
|---|---|
| 잘못된 항목 (제목·URL 누락 등) | 해당 항목만 건너뛰고 사유별로 집계 |
| 기사 1건의 DB 저장 오류 | 기사마다 커밋하므로 해당 건만 실패 처리 |
| 타임아웃, 연결 오류, 429, 5xx | 2초, 4초 간격으로 최대 3회 시도 후 해당 수집원 실패 처리 |
| 그 외 4xx | 재시도 없이 실패 처리 |
| HTTP 200이지만 피드가 아닌 응답 | 항목이 없으면 파싱 실패로 처리 |
| 수집원 1곳 실패 | 나머지 수집원은 계속 진행 |
| DB 연결 실패 | 3회 시도 후 이번 회차를 건너뛰고 다음 주기에 재수집 |

실행 결과는 `collection_run` 테이블에, 항목별 상세 내용은 `data-pjt/logs/collector.log`에 남습니다. DB가 끊긴 동안의 실행은 `collection_run`에 저장할 수 없어 로그에만 남습니다.

## 6. 2회차: 스트리밍 파이프라인

### 6.1 news 토픽 입력 계약 (F701)

메시지 키는 URL, 값은 UTF-8 JSON입니다.

| 필드 | 필수 | 형식 | 비고 |
| --- | --- | --- | --- |
| `title` | O | 문자열 | 1000자를 넘으면 잘라서 저장 |
| `url` | O | http(s) URL | **기사 식별 기준**. 추적 파라미터를 제거한 값 |
| `source` | O | 문자열 | 수집원 이름 |
| `content` | O | 문자열 | 본문 또는 RSS 요약. HTML이 남아 있어도 Consumer에서 한 번 더 정제 |
| `published_at` | O | ISO 8601, **시간대 포함** | Producer가 UTC로 변환해서 보냄 |
| `collected_at` | O | ISO 8601, **시간대 포함** | 이번 수집 회차 시작 시각 |
| `writer` | - | 문자열 | 없으면 `Unknown` |
| `schema_version` | - | 정수 | 현재 1. Consumer는 읽지 않음 |

```json
{"schema_version": 1, "title": "DSRV, 쿠콘과 AI 에이전트 결제 사업 추진",
 "url": "https://zdnet.co.kr/view/?no=20261106105310", "published_at": "2026-11-06T01:53:08+00:00",
 "writer": "김기자", "content": "블록체인 인프라 기업 DSRV가 ...", "source": "ZDNet Korea",
 "collected_at": "2026-11-06T04:23:51.305781+00:00"}
```

토픽 메시지 확인:

```bash
docker compose -f docker-compose-kafka.yml exec kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 --topic news --from-beginning --max-messages 3
```

### 6.2 news_article 테이블 (출력)

정의는 [`data-pjt/postgres/init.sql`](data-pjt/postgres/init.sql)에 있습니다. 시작 코드의 컬럼(`title`, `writer`, `published_at`, `collected_at`, `source`, `category`, `content`, `url`, `keywords`, `embedding`)은 그대로 두고, 아래 컬럼을 추가했습니다.

| 컬럼 | 의미 |
| --- | --- |
| `keywords` | GMS가 뽑은 키워드 5개. GMS 실패 시 주제 키워드로 채움 |
| `topic_keywords` | 서비스 주제(AI 에이전트) 일치 키워드. 정규식으로 항상 계산 |
| `embedding` | `text-embedding-3-small` 1536차원 (제목+본문) |
| `content_hash` | 제목+정제 본문의 SHA-256. 변경 판단 기준 |
| `category_source` | `gms` 또는 `rule` |
| `processing_status` | `complete`(GMS 분류·키워드·임베딩 완료) 또는 `fallback`(기본값으로 저장, 재시도 대상) |
| `processing_attempts` | 현재 내용 기준 GMS 호출 횟수 |
| `first_collected_at` / `updated_at` | 처음 저장된 시각 / 제목·본문이 실제로 바뀐 시각 |

### 6.3 파싱 오류 분리 (F702)

Job은 오류가 있어도 멈추지 않습니다. 정상 메시지는 다음 단계로 보내고, 오류 메시지는 Flink side output으로 분리해 `news_dead_letter`에 원문과 함께 저장합니다. 이때 TaskManager 로그에도 기록합니다.

| stage | reason 예시 |
| --- | --- |
| `parse` | `invalid_json`, `not_object` |
| `validate` | `missing_url`, `missing_title`, `missing_content`, `invalid_url`, `invalid_published_at`, `naive_published_at`(시간대 없음), `future_published_at`(수집 시각보다 1시간 넘게 미래), `empty_content`(HTML을 지우고 나니 본문이 빔) |
| `process` | 가공 중 예상하지 못한 예외 (예외 클래스 이름) |

### 6.4 가공, 기본값, 재시도 (F703)

1. 본문의 HTML 태그·엔티티·제어문자를 지우고 공백을 정리합니다.
2. GMS `gpt-4o-mini`를 한 번 호출해 카테고리(`domain.CATEGORIES` 중 하나)와 키워드 5개를 JSON으로 받습니다. 목록에 없는 카테고리가 오면 규칙 기반 분류로 바꿉니다.
3. GMS `text-embedding-3-small`로 1536차원 임베딩을 만듭니다(`ENABLE_EMBEDDING=true`).
4. 실패하면 이렇게 처리합니다.
   - 호출 1번 안에서는 OpenAI 클라이언트가 네트워크 오류·429·5xx에 대해 2회까지 재시도합니다(timeout 30초).
   - 그래도 실패하면 `domain.CATEGORY_RULES`로 카테고리를, 주제 키워드로 `keywords`를 채우고 `embedding=NULL`, `processing_status='fallback'`으로 저장합니다.
   - 같은 URL이 다시 들어오면(Producer가 매 주기 다시 보냄) GMS를 다시 시도합니다. **같은 내용 기준 최대 3회**까지 시도하고, 내용이 바뀌면 횟수를 0부터 다시 셉니다.
   - `GMS_KEY`가 비어 있으면 아예 호출하지 않습니다. 이 경우 횟수도 늘지 않으므로, 키를 넣고 Flink 컨테이너를 다시 띄우면 다음 입력부터 GMS로 가공합니다.

GMS는 기사 1건당 chat 1회, 임베딩 1회만 호출합니다. 내용이 같은 기사가 다시 들어오면 호출하지 않습니다.

### 6.5 저장과 중복 처리 (F704)

- 식별 기준은 `url`(UNIQUE)입니다. 저장은 view `news_article_flink_sink`의 INSTEAD OF 트리거가 `INSERT ... ON CONFLICT (url) DO UPDATE`로 처리합니다.
- Flink는 URL로 `key_by`해서 직전 결과를 `ValueState`에 기억합니다.

| 입력 | 결과 |
| --- | --- |
| 새 URL | INSERT (`[저장:new]`) |
| 같은 URL, 같은 제목·본문·메타데이터 | **DB에 보내지 않음** (`[저장 생략:unchanged]`). GMS도 호출하지 않음 |
| 같은 URL, `fallback` 상태이고 재시도 횟수가 남음 | GMS 재시도 후 UPDATE (`[저장:retried]`) |
| 같은 URL, 제목 또는 본문 변경 | 같은 `id`로 UPDATE, GMS 재가공, `updated_at` 기록 (`[저장:changed]`) |
| 같은 URL, 작성자·출처·발행 시각만 변경 | UPDATE, GMS 결과는 재사용 (`[저장:metadata_changed]`) |
| 같은 URL, 이미 저장된 것보다 오래된 `collected_at` | 무시 (`[저장 생략:stale]`). 트리거에서도 한 번 더 막음 |

### 6.6 재실행할 때의 동작

- Consumer Group은 `flink_state_group`과 `flink_user_event_group`입니다. **체크포인트(30초)가 완료될 때 offset을 커밋**하고, 새 Job은 커밋된 위치부터 읽습니다. 커밋된 위치가 없으면 토픽의 처음부터 읽습니다.
- 마지막 체크포인트 이후의 메시지는 새 Job이 다시 읽습니다. 새 Job은 `ValueState`가 비어 있으므로 **상태가 없는 URL은 DB에서 기존 행을 조회**해 비교합니다. 그래서 다시 읽은 메시지는 `unchanged`로 처리되고 GMS를 다시 호출하지 않습니다.
- `start_flink.sh`는 이미 RUNNING인 Job을 다시 제출하지 않습니다. `flink_consumer`를 다시 띄워도 Job이 중복되지 않습니다.
- `postgres/init.sql`은 새 볼륨에서만 적용됩니다. 스키마를 바꿨다면 `docker compose -f docker-compose-postgres.yml down -v`로 볼륨을 지운 뒤 다시 시작합니다(**데이터가 삭제됩니다**).

### 6.7 다중 토픽 (F706 심화)

| | news | user_event |
| --- | --- | --- |
| Flink Job | `news-article-pipeline` | `user-event-pipeline` (별도 Job) |
| Consumer Group | `flink_state_group` | `flink_user_event_group` |
| 필수 필드 | 6.1 표 | `event_id`, `user_id`, `article_url`, `event_type`(view/click/like/share/bookmark), `occurred_at`(시간대 포함) |
| 선택 필드 | `writer` | `dwell_seconds` (0~86400 정수) |
| 식별 기준 | `url`, 변경 시 갱신 | `event_id`, 이벤트는 바뀌지 않으므로 중복은 무시 |
| 저장 위치 | `news_article` | `user_event` |
| 오류 저장 | `news_dead_letter` | `user_event_dead_letter` |

두 Job은 따로 제출하고 따로 취소할 수 있습니다. 한 Job을 취소해도 다른 Job은 계속 처리합니다. user_event Job만 끄려면 `.env`에 `ENABLE_USER_EVENT_JOB=false`를 설정합니다. `article_url`에는 FK를 두지 않았습니다. 이벤트가 기사보다 먼저 도착할 수 있기 때문입니다.

## 7. 검증

### 7.1 실행 명령

```bash
.venv/Scripts/python -m pytest -q                         # 단위 테스트 78개 (1회차 27 + 2회차 51)

# 1회차
.venv/Scripts/python -m collector.main --once             # 신규 100
.venv/Scripts/python -m collector.main --once             # 한 번 더 → 모두 유지
docker exec -i postgres psql -U newsuser -d news < verify/collector_verify.sql

# 2회차
.venv/Scripts/python -m producer.main --once              # 실제 RSS 100건
.venv/Scripts/python -m producer.main --once              # 한 번 더 → 모두 unchanged
.venv/Scripts/python -m producer.send_test_messages       # 반복·변경·오류 시나리오
.venv/Scripts/python -m producer.user_event_producer --count 30 --with-invalid
docker logs taskmanager 2>&1 | grep -oE "\[저장( 생략)?:[a-z_]+\]" | sort | uniq -c
docker exec -i postgres psql -U newsuser -d news < verify/verify.sql
```

`tests/test_collector_repository.py`는 임시 스키마를 만들어 쓰고 지우므로 기존 데이터에 영향을 주지 않습니다. DB에 연결할 수 없으면 해당 테스트는 건너뜁니다.

### 7.2 1회차 검증 결과 (2026-11-06)

Docker Compose로 띄운 PostgreSQL 16.15 컨테이너(`pgvector/pgvector:pg16`)와 실제 RSS 3곳으로 확인했습니다. 조회 결과 원본은 [`data-pjt/verify/collector_verify_result.txt`](data-pjt/verify/collector_verify_result.txt)에 있습니다. 실행 기록의 `실패-*` 수집원은 오류 처리를 확인하려고 일부러 넣은 항목입니다. 2026-11-13 2회차와 한 폴더로 합친 뒤에도 `--once` 2회 실행으로 신규 100 → 유지 100을 다시 확인했습니다.

| 확인 항목 | 방법 | 결과 |
|---|---|---|
| 자동 테스트 | `pytest` | 27개 통과 |
| 첫 수집 | `--once` 실행 | 100건 저장 (AI타임스 50, GeekNews 20, ZDNet Korea 30) |
| 반복 실행 | `--once` 재실행 | 신규 0, 유지 100, 행 수 100 유지 |
| 변경 기사 | DB의 GeekNews 기사 2건을 옛 값으로 바꾼 뒤 재수집 | 변경 2, 유지 18, 제목 복구, 행 수 100 유지 |
| 저장값 정확성 | 피드 원본과 DB 대조 | 피드 100건 모두 DB에 존재 |
| 없는 도메인 | 잘못된 주소로 실행 | `failed`, `ConnectionError (3회 시도)` 기록 |
| 404 응답 | 없는 경로로 실행 | `failed`, `HTTP 404` 기록 |
| HTML 응답 | RSS가 아닌 주소로 실행 | `failed`, 피드 파싱 실패 기록 |
| 수집원 격리 | 위 실패 3곳과 정상 1곳을 함께 실행 | 정상 수집원은 `success` |
| DB 중단 | 컨테이너를 멈추고 `--once` 실행 | 3회 시도 후 회차를 건너뛰고 정상 종료 |
| 데이터 유지 | 컨테이너 재시작 후 재수집 | 행 수 100 유지, 신규 0 |
| 주기 실행 중 DB 끊김 | 로컬 PostgreSQL 16.2에서 실행 중 서버를 재시작 | 회차만 중단되고 다음 주기에 복구 |
| 필드 대조 | 로컬 PostgreSQL 16.2에서 수집원별 표본 1건 비교 | 제목, 기자, 발행 시각 일치 |

**SQL 품질 검사 (`verify/collector_verify.sql`)**

| 검사 | 결과 |
|---|---|
| 중복 URL | 0건 |
| `utm_` 남은 URL | 0건 |
| HTML 태그 남은 요약 | 0건 |
| 수집 시각보다 미래인 발행 시각 | 0건 |
| 요약, 기자, 발행 시각 누락 | 각 0건 |

**주제 일치 현황**

| 수집원 | 저장 | 제목 일치 | 제목 또는 요약 일치 |
|---|---|---|---|
| AI타임스 | 50 | 3 | 6 |
| GeekNews | 20 | 1 | 4 |
| ZDNet Korea | 30 | 1 | 3 |
| 합계 | 100 | 5 | 13 |

### 7.3 2회차 검증 결과 (2026-11-13)

`send_test_messages`의 기대 결과:

| # | 입력 | 기대 결과 |
| --- | --- | --- |
| 1 | 정상 기사 | `news_article` 1행 |
| 2 | 같은 기사 반복 | 저장 생략, 행 수 그대로 |
| 3 | 본문 변경 | 같은 `id`, `content`와 `updated_at` 바뀜 |
| 4 | 오래된 수집 시각 | `stale`, 3번 내용 유지 |
| 5, 6 | 깨진 JSON, JSON 배열 | `news_dead_letter` stage=parse |
| 7, 8 | URL 누락, 시간대 없는 시각 | `news_dead_letter` stage=validate |
| 9 | HTML만 있는 본문 | `news_dead_letter` reason=empty_content |

실행 결과 원본은 [`data-pjt/verify/verify_result.txt`](data-pjt/verify/verify_result.txt)에 있습니다.

- RSS 100건 저장, 같은 피드를 다시 보낸 100건은 모두 `unchanged`. 중복 URL 0, HTML 잔여 0, 미래 발행 시각 0
- 테스트 기사는 변경 후에도 `id=101`이 유지되고 `updated_at`이 기록됨. 오래된 메시지(`stale`)는 덮어쓰지 않음
- 오류 메시지 5종이 `news_dead_letter`에 분리되고 Job은 계속 RUNNING
- news Job을 취소하고 다시 제출해도 재수신한 102건은 DB 조회로 `unchanged` 처리. 행 수 101 그대로
- user_event: 정상 30건 저장, 오류 4건은 `user_event_dead_letter`로 분리, 중복 `event_id` 1건은 무시됨
- 처음 실행은 `GMS_KEY` 없이 해서 모든 기사가 `fallback`(규칙 분류, 임베딩 없음) 상태였습니다. `GMS_KEY`를 넣고 Flink 컨테이너를 다시 띄운 뒤 같은 URL을 다시 보내자 기존 행이 같은 `id`로 재가공되었습니다(`[저장:retried]`). 피드에서 이미 내려간 기사는 DB의 내용을 `news` 토픽으로 다시 보내서 처리했습니다
- 1회차와 한 폴더로 합친 뒤 컨테이너를 새로 띄우고 다시 수집했을 때, 기존 96건은 DB 조회로 `unchanged`(GMS 재호출 없음), 새 기사 4건만 GMS로 가공되어 **108건 모두 `complete`**(GMS 분류·키워드 5개·1536차원 임베딩)입니다. GMS 호출은 chat 104회·임베딩 104회(재가공 시점), 실패 0회였습니다

## 8. 최종 프로젝트 활용 아이디어

- **연관 기사 추천**: `embedding` 코사인 유사도(pgvector `<=>`)로 기사별 연관 기사를 찾습니다.
- **개인화 추천**: `user_event`의 view·like·dwell을 가중치로 사용자 벡터를 만들고(최근 본 기사 임베딩의 가중 평균), 가까운 기사를 추천합니다.
- **주제 큐레이션**: `topic_keywords`가 있는 기사만 모아 "AI 에이전트 브리핑"을 만들고, `category`로 섹션을 나눕니다.
- **배치 분석(3회차)**: 일자별 카테고리·키워드 추이, 인기 기사(이벤트 수)를 Airflow·Spark로 집계합니다. 1회차 `collection_run`으로 수집원별 수집 성공률도 볼 수 있습니다.
- **검색(5회차)**: `title`, `content`, `keywords`를 Elasticsearch에 색인합니다. `updated_at`이 있는 행만 다시 색인하면 됩니다.

## 9. 도메인을 바꿀 때 수정할 곳

| 바꿀 것 | 파일 |
| --- | --- |
| 수집원 RSS 주소·기본 시간대 | `producer/config.py`의 `SOURCES` (1·2회차 공용) |
| 주제 일치 키워드 | `consumer/domain.py`의 `TOPIC_KEYWORDS` (1·2회차 공용) |
| 카테고리 목록 | `consumer/domain.py`의 `CATEGORIES` (`category`는 VARCHAR(50)) |
| GMS 실패 시 분류 규칙 | `consumer/domain.py`의 `CATEGORY_RULES` |
| GMS 프롬프트·모델·키워드 수 | `consumer/preprocessing.py` 상단 상수와 `gms_enrich` |
| 이벤트 종류 | `consumer/user_event.py`의 `EVENT_TYPES` + `postgres/init.sql`의 CHECK 제약 |

공통 JSON 계약(`producer/schema.py` ↔ `consumer/validation.py`)을 지키면 수집원을 바꿔도 Consumer는 고치지 않아도 됩니다.

## 10. 알려진 한계

- RSS의 `description`은 기사 원문이 아니라 요약입니다. 본문 크롤링은 매체마다 HTML 구조가 달라서 하지 않았습니다.
- 같은 보도자료를 다룬 서로 다른 매체의 기사는 URL이 달라 별도 기사로 저장됩니다. 추천 단계에서 임베딩 유사도로 묶을 수 있습니다.
- GMS 호출은 Flink 연산자 안에서 동기로 실행됩니다(병렬도 1). 처음 100건을 가공하는 데 수 분이 걸릴 수 있습니다.
- `ValueState`는 기사 수만큼 커집니다(임베딩 포함 1건당 약 30KB). 기사가 많아지면 State TTL을 설정해야 합니다.
- 규칙 기반 분류는 대략적인 수준입니다. 예를 들어 요약에 "에이전트"가 한 번만 나와도 `AI_에이전트`로 분류됩니다. GMS를 쓸 수 없을 때의 임시값으로만 씁니다.
- Kafka 컨테이너에는 볼륨이 없어서 컨테이너를 지우면 토픽과 offset이 사라집니다. 이때는 토픽을 다시 만들면 되고, 이미 저장된 기사는 DB 조회로 `unchanged` 처리됩니다.
