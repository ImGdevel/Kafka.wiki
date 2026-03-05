# Kafka 문서 로드맵

문서의 진입점과 적용 확인 순서를 정리한다.  
코드 변경과 함께 바로 대응할 항목이 보이도록 구성한다.

<br>
## 기초

- [Kafka 개요](overview)
- [핵심 개념: 토픽/파티션/복제/오프셋](core-concepts)
- [Producer 기초](producer)
- [Consumer 기초](consumer)
- [로컬 KRaft 실행](local-dev-docker-kraft)
- [이 프로젝트의 Spring Kafka 코드](spring-kafka-in-this-project)
- [키 기반 파티셔닝과 순서 보장](key-partition-ordering)
- [직렬화/역직렬화](serialization)
- [오프셋 커밋/재처리 + 에러 핸들링(DLT)](error-handling-ack-dlt)

<br>
## 중급

- [Idempotent Producer와 Exactly-once](idempotent-producer-exactly-once)
- [컨슈머 리밸런싱](consumer-rebalancing)
- [오프셋 커밋 전략](offset-commit-strategies)
- [로그 컴팩션](log-compaction)

<br>
## 심화

- [복제와 ISR](replication-isr)
- [성능 튜닝](performance-tuning)
- [Kafka Streams 입문](kafka-streams-intro)
- [Kafka Connect 입문](kafka-connect-intro)
- [Consumer Lag 모니터링](monitoring-consumer-lag)
- [Redis Streams vs Kafka 비교](redis-streams-vs-kafka)
- [Docker Compose 운영 가이드](kafka-docker-compose)

<br>
## 최근 반영 사항

- Consumer: `partition-assignment-strategy`를 `CooperativeStickyAssignor`로 고정
- Producer: `enable.idempotence=true`와 `acks=all` 중심으로 운영 확인
- Listener: `ack-mode: MANUAL_IMMEDIATE` + 예외 시 `DefaultErrorHandler` + DLT
- Serialization: `JsonSerializer` / `JsonDeserializer`로 `MessagePayload` 수신/발행
- Transaction: `transaction-id-prefix=study-tx-`에서 트랜잭션 경로 수동 확인

<br>
## 빠른 실습 명령

```bash
docker compose up -d
./gradlew :kafka-study:bootRun
curl -X POST http://localhost:8080/api/messages -H "Content-Type: application/json" -d '{"message":"hello kafka","key":"user-1"}'
curl -X POST http://localhost:8080/api/messages -H "Content-Type: application/json" -d '{"message":"fail"}'
curl -X POST http://localhost:8080/api/messages/transaction -H "Content-Type: application/json" -d '{"messages":["tx-1","tx-2"],"rollback":false}'
curl -X POST http://localhost:8080/api/messages/transaction -H "Content-Type: application/json" -d '{"messages":["bad"],"rollback":true}'
```
