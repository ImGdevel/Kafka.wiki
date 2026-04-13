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

## 운영/설계 문서

- [성능 튜닝](performance-tuning)
- [복제와 ISR](replication-isr)
- [로그 컴팩션](log-compaction)
- [Consumer Lag 모니터링](monitoring-consumer-lag)
- [ZooKeeper vs KRaft](kafka-zookeeper-vs-kraft)

<br />

## 확장 주제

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
