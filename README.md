# Kafka 문서 인덱스

이 저장소 실습 기준으로 정리한 문서 모음이다.

학습 메모를 다시 볼 때 바로 열 수 있도록, 주제별 링크만 남긴다.

<br />

## 시작 지점

- [이 프로젝트의 Spring Kafka 코드 읽기](spring-kafka-in-this-project)
- [로컬 실행 가이드](local-dev-docker-kraft)
- [Kafka 개요](overview)

<br />

## 기본 개념

- [핵심 개념: 토픽/파티션/복제/오프셋](core-concepts)
- [Producer 기초](producer)
- [Consumer 기초](consumer)
- [키 기반 파티셔닝과 순서 보장](key-partition-ordering)
- [직렬화/역직렬화](serialization)

<br />

## 처리 보장과 장애 대응

- [Kafka Operations](kafka-operations)
- [Kafka 트랜잭션](kafka-transactions)
- [오프셋 커밋 전략](offset-commit-strategies)
- [컨슈머 리밸런싱](consumer-rebalancing)
- [오프셋 커밋/재처리 + 에러 핸들링(DLT)](error-handling-ack-dlt)
- [멱등 프로듀서 & EOS 트랜잭션](idempotent-producer-exactly-once)
- [Consumer Lag 모니터링](monitoring-consumer-lag)

<br />

## SPRING KAFKA DOCS

- [Spring Kafka 공식 문서 인덱스](spring-kafka-docs)
- [Spring Kafka 문서 작성 가이드](spring-kafka-doc-writing-guide)
- [Using Spring for Apache Kafka](spring-kafka-using-spring)
- [Receiving Messages](spring-kafka-receiving-messages)
- [Non-Blocking Retries](spring-kafka-non-blocking-retries)
  - [등록과 컨테이너 생성](spring-kafka-retrytopic-registration)
  - [실패 라우팅과 DLT](spring-kafka-retrytopic-routing)
  - [지연과 파티션 pause](spring-kafka-retrytopic-backoff)
  - [ErrorHandler와 blocking retry](spring-kafka-retrytopic-errorhandler)
  - [트랜잭션과 AfterRollbackProcessor](spring-kafka-retrytopic-transactions)
  - [커스터마이징 표면](spring-kafka-retrytopic-customization)

### 연구 기록

- [CommonErrorHandler DLT 트랜잭션 실험](spring-kafka-common-error-handler-dlt-transaction-experiment)

<br />

## 운영/설계 주제

- [Kafka CloudEvents](kafka-cloudevents)
- [Kafka 설정 옵션 레퍼런스](kafka-configurations)
- [성능 튜닝](performance-tuning)
- [복제와 ISR](replication-isr)
- [로그 컴팩션](log-compaction)
- [Kafka Streams 입문](kafka-streams-intro)
- [Kafka Connect 입문](kafka-connect-intro)
- [Redis Streams vs Kafka](redis-streams-vs-kafka)

<br />

## 문서 계획과 변경 기록

- [ROADMAP](ROADMAP)
- [Home](Home)
- [Kafka docker-compose 기동 실패](kafka-docker-compose)
