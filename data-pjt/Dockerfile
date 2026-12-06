# 1. Flink 2.2.1과 Java 17 공식 이미지 사용
FROM flink:2.2.1-java17

# 2. 패키지 설치를 위해 root 권한으로 전환
USER root

# 3. Python, pip, venv 설치 및 패키지 목록 캐시 삭제
RUN apt-get update && apt-get install -y --no-install-recommends python3 python3-pip python3-venv \
    && rm -rf /var/lib/apt/lists/*

# 4. 가상환경 생성 및 PyFlink·실습 패키지 설치
RUN python3 -m venv /opt/pyflink-venv \
    && /opt/pyflink-venv/bin/pip install --no-cache-dir apache-flink==2.2.1 pandas==2.2.3 kafka-python==2.0.4 \
       psycopg2-binary python-dotenv openai tiktoken

# 5. 가상환경의 Python과 pip를 우선 사용하도록 PATH 설정
ENV PATH="/opt/pyflink-venv/bin:${PATH}"

# 6. Flink 클라이언트·worker의 Python 및 로컬 모듈 경로 지정
ENV PYFLINK_CLIENT_EXECUTABLE=/opt/pyflink-venv/bin/python
ENV PYFLINK_PYTHON=/opt/pyflink-venv/bin/python
ENV PYTHONPATH=/opt/flink/consumer

# 7. 기본 Consumer: Kafka 커넥터 (호스트 lib/ → 컨테이너 lib/)
COPY lib/flink-sql-connector-kafka-5.0.0-2.2.jar /opt/flink/lib/
# Table/JDBC Consumer에서 추가로 사용하는 JAR
COPY lib/flink-connector-jdbc-core-4.1.0-2.2.jar \
     lib/flink-connector-jdbc-postgres-4.1.0-2.2.jar \
     lib/postgresql-42.7.3.jar \
     lib/openlineage-java-1.32.0.jar \
     lib/openlineage-sql-java-1.32.0.jar /opt/flink/lib/
# 배포본에 포함된 Python 실행용 JAR도 runtime classpath에 배치
RUN cp /opt/flink/opt/flink-python-*.jar /opt/flink/lib/

# 8. Flink 실행을 위해 일반 flink 사용자로 전환
USER flink

# 9. 컨테이너 기본 작업 디렉터리 지정
WORKDIR /opt/flink
