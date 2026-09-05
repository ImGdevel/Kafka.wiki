# Spring Kafka Wiki

이 위키는 현재 저장소 실습 내용 기준 메모다.

코드 확인이 먼저 필요하면 [이 프로젝트의 Spring Kafka 코드 읽기](spring-kafka-in-this-project)부터 본다.

<br />

## 빠른 시작

- [로컬 실행 가이드](local-dev-docker-kraft)
- [Kafka 개요](overview)
- [핵심 개념: 토픽/파티션/복제/오프셋](core-concepts)
- [카프카 옵션 리스트](kafka-configurations)

<br />

## 핵심 학습 문서

- [Producer 기초](producer)
- [Consumer 기초](consumer)
- [오프셋 커밋 전략](offset-commit-strategies)
- [컨슈머 리밸런싱](consumer-rebalancing)
- [오프셋 커밋/재처리 + 에러 핸들링(DLT)](error-handling-ack-dlt)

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

## 운영/설계 문서

- [성능 튜닝](performance-tuning)
- [복제와 ISR](replication-isr)
- [로그 컴팩션](log-compaction)
- [Consumer Lag 모니터링](monitoring-consumer-lag)
- [ZooKeeper vs KRaft](kafka-zookeeper-vs-kraft)

<br />

## 확장 주제

- [Kafka Operations](kafka-operations)
- [Kafka 트랜잭션](kafka-transactions)
- [Kafka CloudEvents](kafka-cloudevents)
- [멱등 프로듀서 & EOS 트랜잭션](idempotent-producer-exactly-once)
- [Kafka Streams 입문](kafka-streams-intro)
- [Kafka Connect 입문](kafka-connect-intro)
- [Redis Streams vs Kafka](redis-streams-vs-kafka)

<br />

## 문서 묶음

- [문서 인덱스](README)
- [문서 로드맵](ROADMAP)
- [장애/실패 기록](kafka-docker-compose)

<br />

## 책 메모

- [카프카 핵심 가이드 인덱스](books/kafka-core-guide/README)
- [04장 컨슈머 심화](books/kafka-core-guide/04/README) — 커밋, 리밸런스 리스너, 명시적 위치 제어, 폴링 루프 종료
- [06장 카프카 내부 메커니즘](books/kafka-core-guide/06/README) — 클러스터 멤버십, 컨트롤러, 복제, 요청 처리, 물리 저장소

6장은 지금 위키에서 가장 깊게 확장한 책 메모다. 단순 요약보다 실제 운영에서 어디를 봐야 하는지까지 연결해 두었다.

- [6.1 클러스터 멤버십](books/kafka-core-guide/06/6.1-클러스터-멤버십)
- [6.2 컨트롤러](books/kafka-core-guide/06/6.2-컨트롤러)
- [6.3 복제](books/kafka-core-guide/06/6.3-복제)
- [6.4 요청 처리](books/kafka-core-guide/06/6.4-요청-처리)
- [6.5 물리적 저장소](books/kafka-core-guide/06/6.5-물리적-저장소)
- [6.6 요약](books/kafka-core-guide/06/6.6-요약)

<br />

## kafka-notification 단계 문서

- [1단계 설계](notification-phase-1-design), [1단계 아키텍처](notification-phase-1-architecture)
- [2단계 설계](notification-phase-2-design), [2단계 아키텍처](notification-phase-2-architecture)
- [3단계 설계](notification-phase-3-design), [3단계 아키텍처](notification-phase-3-architecture)

<br />

## kafka-notification 클러스터링 (4단계)

- [클러스터링 설계](notification-clustering) — 3-브로커 KRaft 구성, ISR, 리더 선출, 순서 보장
- [클러스터 시나리오 테스트 결과](notification-clustering-test-results) — 5개 시나리오 실측 결과
- [DLT 파티션 라우팅 문제](notification-clustering-dlt)
- [컨슈머 리밸런싱 문제](notification-clustering-rebalancing)
- [프로듀서 Epoch 충돌 문제](notification-clustering-producer-epoch)
- [컨슈머 Lag 모니터링 문제](notification-clustering-consumer-lag)

<br />

GitHub Wiki: [https://github.com/ImGdevel/spring_kafka/wiki](https://github.com/ImGdevel/spring_kafka/wiki)
