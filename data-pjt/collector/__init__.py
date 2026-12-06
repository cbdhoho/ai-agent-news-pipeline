"""1회차 수집기: RSS를 수집·정제해 PostgreSQL에 직접 저장합니다(Kafka·Flink 없이 단독 실행).

테이블은 2회차 news_article과 이름이 겹치지 않도록 collector 스키마에 둡니다.
"""
