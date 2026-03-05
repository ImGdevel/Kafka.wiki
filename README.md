# Kafka 학습 문서 인덱스

전체 흐름은 [ROADMAP](ROADMAP) 기준으로 진행한다.

## 기초
- [Kafka 개요](overview)
- [핵심 개념](core-concepts)
- [Producer](producer)
- [Consumer](consumer)
- [로컬 실행](local-dev-docker-kraft)
- [프로젝트 코드 읽기](spring-kafka-in-this-project)

## 전달 보장/운영
- [키/파티션/순서](key-partition-ordering)
- [에러 처리 + DLT](error-handling-ack-dlt)
- [오프셋 커밋 전략](offset-commit-strategies)
- [컨슈머 리밸런싱](consumer-rebalancing)
- [멱등/트랜잭션](idempotent-producer-exactly-once)

## 저장/성능/확장
- [로그 컴팩션](log-compaction)
- [직렬화/역직렬화](serialization)
- [성능 튜닝](performance-tuning)
- [복제/ISR](replication-isr)
- [Kafka Streams 입문](kafka-streams-intro)
- [Kafka Connect 입문](kafka-connect-intro)

## 관측/비교
- [Consumer Lag 모니터링](monitoring-consumer-lag)
- [Redis Streams vs Kafka](redis-streams-vs-kafka)

## 트러블슈팅
- [docker compose 기동 실패](kafka-docker-compose)
