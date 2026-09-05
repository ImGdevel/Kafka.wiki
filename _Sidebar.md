# Spring Kafka Wiki

- [Home](Home)
- [문서 인덱스](README)
- [문서 로드맵](ROADMAP)

## 책 메모

- **03장 카프카 프로듀서**
  - [3.1 프로듀서 개요](3.1-프로듀서-개요)
  - [3.2 카프카 프로듀서 생성하기](3.2-카프카-프로듀서-생성하기)
  - [3.3 카프카로 메시지 전달하기](3.3-카프카로-메시지-전달하기)
  - [3.4 프로듀서 설정하기](3.4-프로듀서-설정하기)
  - [3.6 파티셔너](3.6-파티셔너)
  - [3장 실습](lab)
- **04장 컨슈머 심화**
  - [4.5 컨슈머 설정](4.5-컨슈머-설정)
  - [4.6 오프셋 커밋](4.6-오프셋-커밋)
  - [4.7 리밸런스 리스너](4.7-리밸런스-리스너)
  - [4.8 명시적 위치 제어](4.8-명시적-위치-제어)
  - [4.9 폴링 루프 종료](4.9-폴링-루프-종료)
  - [4.10 디시리얼라이저](4.10-디시리얼라이저)
- **06장 카프카 내부 메커니즘**
  - [6.1 클러스터 멤버십](6.1-클러스터-멤버십)
  - [6.2 컨트롤러](6.2-컨트롤러)
  - [6.3 복제](6.3-복제)
  - [6.4 요청 처리](6.4-요청-처리)
  - [6.5 물리적 저장소](6.5-물리적-저장소)
  - [6.6 요약](6.6-요약)
- **07장 신뢰성 있는 데이터 전달**
  - [7.1 신뢰성 보장](7.1-신뢰성-보장)
  - [7.2 복제](7.2-복제)
  - [7.3 브로커 설정](7.3-브로커-설정)
  - [7.4 신뢰성 있는 프로듀서](7.4-신뢰성-있는-프로듀서)

## 시작

- [이 프로젝트의 Spring Kafka 코드 읽기](spring-kafka-in-this-project)
- [로컬 실행 가이드](local-dev-docker-kraft)
- [Kafka 개요](overview)

## 기본 개념

- [핵심 개념: 토픽/파티션/복제/오프셋](core-concepts)
- [Producer 기초](producer)
- [Consumer 기초](consumer)
- [키 기반 파티셔닝과 순서 보장](key-partition-ordering)
- [직렬화/역직렬화](serialization)

## 처리 보장/장애 대응

- [Kafka Operations](kafka-operations)
- [Kafka 트랜잭션](kafka-transactions)
- [오프셋 커밋 전략](offset-commit-strategies)
- [컨슈머 리밸런싱](consumer-rebalancing)
- [오프셋 커밋/재처리 + 에러 핸들링(DLT)](error-handling-ack-dlt)
- [멱등 프로듀서 & EOS 트랜잭션](idempotent-producer-exactly-once)
- [Consumer Lag 모니터링](monitoring-consumer-lag)

## SPRING KAFKA DOCS

- [공식 문서 인덱스](spring-kafka-docs)
- [문서 작성 가이드](spring-kafka-doc-writing-guide)
- [Using Spring for Apache Kafka](spring-kafka-using-spring)
- [Receiving Messages](spring-kafka-receiving-messages)
- [Non-Blocking Retries](spring-kafka-non-blocking-retries)
  - [등록과 컨테이너 생성](spring-kafka-retrytopic-registration)
  - [실패 라우팅과 DLT](spring-kafka-retrytopic-routing)
  - [지연과 파티션 pause](spring-kafka-retrytopic-backoff)
  - [ErrorHandler와 blocking retry](spring-kafka-retrytopic-errorhandler)
  - [트랜잭션과 AfterRollbackProcessor](spring-kafka-retrytopic-transactions)
  - [커스터마이징 표면](spring-kafka-retrytopic-customization)

## Spring Kafka 연구 기록

- [CommonErrorHandler DLT 트랜잭션 실험](spring-kafka-common-error-handler-dlt-transaction-experiment)

## 운영/설계

- [Kafka CloudEvents](kafka-cloudevents)
- [Kafka 설정 옵션 레퍼런스](kafka-configurations)
- [성능 튜닝](performance-tuning)
- [복제와 ISR](replication-isr)
- [로그 컴팩션](log-compaction)
- [ZooKeeper vs KRaft](kafka-zookeeper-vs-kraft)
- [Kafka Streams 입문](kafka-streams-intro)
- [Kafka Connect 입문](kafka-connect-intro)
- [Redis Streams vs Kafka](redis-streams-vs-kafka)

## kafka-notification 실습

- [비동기 아키텍처 개요](notification-architecture)
- [Outbox Pattern 구현](notification-outbox-pattern)
- [EOS 구현 검토 및 개선 기록](notification-eos-analysis)

## kafka-notification 클러스터링

- [클러스터링 설계](notification-clustering)
- [클러스터 시나리오 테스트 결과](notification-clustering-test-results)
- [DLT 파티션 라우팅 문제](notification-clustering-dlt)
- [컨슈머 리밸런싱 문제](notification-clustering-rebalancing)
- [프로듀서 Epoch 충돌 문제](notification-clustering-producer-epoch)
- [컨슈머 Lag 모니터링 문제](notification-clustering-consumer-lag)

## 기록

- [Kafka docker-compose 기동 실패](kafka-docker-compose)
