#!/bin/sh
# JobManager가 준비되면 실행 중이 아닌 Job만 제출합니다(이미 실행 중이면 건너뜀).
set -e
JM=jobmanager:8081

until flink list -m "$JM" >/dev/null 2>&1; do
  echo "JobManager 대기 중..."
  sleep 2
done

submit() {
  name="$1"; script="$2"
  if flink list -r -m "$JM" 2>/dev/null | grep -q ": $name (RUNNING)"; then
    echo "[$name] 이미 실행 중이므로 제출하지 않습니다."
  else
    echo "[$name] 제출합니다: $script"
    flink run -d -m "$JM" -py "$script"
  fi
}

submit news-article-pipeline /opt/flink/consumer/flink_state.py
if [ "${ENABLE_USER_EVENT_JOB:-true}" = "true" ]; then
  submit user-event-pipeline /opt/flink/consumer/flink_user_events.py
fi
