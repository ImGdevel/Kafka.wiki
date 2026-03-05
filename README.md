# Kafka 공부 노트 (이 프로젝트 기준)

이 폴더는 `Spring Boot + Kafka`를 처음 공부할 때 “무엇을, 왜, 어떻게”를 순서대로 이해할 수 있게 정리한 문서 모음이다.
코드는 현재 레포를 기준으로 설명한다.

전체 학습 경로: **[ROADMAP.md](ROADMAP)**

## 기초
- [Kafka 한 장 요약](overview)
- [핵심 개념: 토픽/파티션/복제/오프셋](core-concepts)
- [Producer 기초](producer)
- [Consumer 기초](consumer)
- [로컬 실행: docker-compose(KRaft)](local-dev-docker-kraft)
- [이 프로젝트의 Spring Kafka 코드 읽기](spring-kafka-in-this-project)
- [키 기반 파티셔닝과 순서 보장](key-partition-ordering)
- [오프셋 커밋/재처리 + 에러 핸들링(DLT)](error-handling-ack-dlt)

## 중급
- [멱등 프로듀서 & EOS 트랜잭션](idempotent-producer-exactly-once)
- [컨슈머 리밸런싱](consumer-rebalancing)
- [오프셋 커밋 전략](offset-commit-strategies)
- [로그 컴팩션](log-compaction)
- [직렬화/역직렬화](serialization)

## 심화
- [성능 튜닝](performance-tuning)
- [복제와 ISR](replication-isr)
- [Kafka Streams 입문](kafka-streams-intro)
- [Kafka Connect 입문](kafka-connect-intro)

## 실습 시나리오
- [Consumer Lag 모니터링](monitoring-consumer-lag)
- [Redis Streams vs Kafka 비교](redis-streams-vs-kafka)

## 이 프로젝트에서 바로 해볼 것
- Kafka 기동: `docker compose up -d`
- 앱 실행: `./gradlew bootRun`
- 메시지 발행:
  - `curl -X POST http://localhost:8080/api/messages -H “Content-Type: application/json” -d '{“message”:”hello kafka”}'`
- 로그 확인: `Consumed message: hello kafka (key=null, partition=..., offset=...)`
