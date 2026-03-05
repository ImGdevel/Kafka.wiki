# Kafka 공부 노트 (이 프로젝트 기준)

이 폴더는 `Spring Boot + Kafka`를 처음 공부할 때 “무엇을, 왜, 어떻게”를 순서대로 이해할 수 있게 정리한 문서 모음이다.
코드는 현재 레포를 기준으로 설명한다.

전체 학습 경로: **[ROADMAP.md](ROADMAP.md)**

## 기초
- [Kafka 한 장 요약](overview.md)
- [핵심 개념: 토픽/파티션/복제/오프셋](core-concepts.md)
- [Producer 기초](producer.md)
- [Consumer 기초](consumer.md)
- [로컬 실행: docker-compose(KRaft)](local-dev-docker-kraft.md)
- [이 프로젝트의 Spring Kafka 코드 읽기](spring-kafka-in-this-project.md)
- [키 기반 파티셔닝과 순서 보장](key-partition-ordering.md)
- [오프셋 커밋/재처리 + 에러 핸들링(DLT)](error-handling-ack-dlt.md)

## 중급
- [멱등 프로듀서 & EOS 트랜잭션](idempotent-producer-exactly-once.md)
- [컨슈머 리밸런싱](consumer-rebalancing.md)
- [오프셋 커밋 전략](offset-commit-strategies.md)
- [로그 컴팩션](log-compaction.md)
- [직렬화/역직렬화](serialization.md)

## 심화
- [성능 튜닝](performance-tuning.md)
- [복제와 ISR](replication-isr.md)
- [Kafka Streams 입문](kafka-streams-intro.md)
- [Kafka Connect 입문](kafka-connect-intro.md)

## 실습 시나리오
- [Consumer Lag 모니터링](monitoring-consumer-lag.md)
- [Redis Streams vs Kafka 비교](redis-streams-vs-kafka.md)

## 이 프로젝트에서 바로 해볼 것
- Kafka 기동: `docker compose up -d`
- 앱 실행: `./gradlew bootRun`
- 메시지 발행:
  - `curl -X POST http://localhost:8080/api/messages -H “Content-Type: application/json” -d '{“message”:”hello kafka”}'`
- 로그 확인: `Consumed message: hello kafka (key=null, partition=..., offset=...)`
