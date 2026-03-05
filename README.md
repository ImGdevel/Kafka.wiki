# Kafka 공부 노트 (이 프로젝트 기준)

현재 저장소 코드 기준으로 정리한 위키 문서 모음이다.
실행 기록과 설정 변경 이력을 기준으로, 나중에 바로 이어가기 쉬운 형태로 관리한다.

<br>
## 학습 순서

- [ROADMAP](ROADMAP)
- [Kafka 개요](overview)
- [핵심 개념: 토픽/파티션/복제/오프셋](core-concepts)
- [Producer 기초](producer)
- [Consumer 기초](consumer)
- [로컬 실행: Docker Compose(KRaft)](local-dev-docker-kraft)
- [이 프로젝트의 Spring Kafka 코드 읽기](spring-kafka-in-this-project)

<br>
## 핵심 학습

- [키 기반 파티셔닝과 순서 보장](key-partition-ordering)
- [오프셋 커밋/재처리 + 에러 핸들링(DLT)](error-handling-ack-dlt)
- [Idempotent Producer와 Exactly-once](idempotent-producer-exactly-once)
- [컨슈머 리밸런싱](consumer-rebalancing)
- [오프셋 커밋 전략](offset-commit-strategies)
- [직렬화/역직렬화](serialization)
- [로그 컴팩션](log-compaction)

<br>
## 운영/장애 대응

- [Consumer Lag 모니터링](monitoring-consumer-lag)
- [복제와 ISR](replication-isr)
- [성능 튜닝](performance-tuning)
- [Kafka Streams 입문](kafka-streams-intro)
- [Kafka Connect 입문](kafka-connect-intro)
- [Redis Streams vs Kafka 비교](redis-streams-vs-kafka)
- [Docker Compose 운영 가이드](kafka-docker-compose)

<br>
## 바로 실행해 보는 명령

- `docker compose up -d`
- `./gradlew :kafka-study:bootRun`
- `curl -X POST http://localhost:8080/api/messages -H "Content-Type: application/json" -d '{"message":"hello kafka"}'`
- `curl -X POST http://localhost:8080/api/messages -H "Content-Type: application/json" -d '{"message":"fail"}'`
- 로그에서 `메시지 소비 완료`와 `DLT 레코드 소비` 문구 확인
