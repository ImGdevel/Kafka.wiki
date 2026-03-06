# Kafka 문서 로드맵

현재 저장소 실습 문서를 어떤 축으로 관리할지 정리한 메모다.

<br />

## 문서 축

기초 축:
- [Kafka 개요](overview)
- [핵심 개념: 토픽/파티션/복제/오프셋](core-concepts)
- [Producer 기초](producer)
- [Consumer 기초](consumer)
- [직렬화/역직렬화](serialization)

처리 보장 축:
- [오프셋 커밋 전략](offset-commit-strategies)
- [컨슈머 리밸런싱](consumer-rebalancing)
- [오프셋 커밋/재처리 + 에러 핸들링(DLT)](error-handling-ack-dlt)
- [멱등 프로듀서 & EOS 트랜잭션](idempotent-producer-exactly-once)

운영 축:
- [Consumer Lag 모니터링](monitoring-consumer-lag)
- [성능 튜닝](performance-tuning)
- [복제와 ISR](replication-isr)
- [로그 컴팩션](log-compaction)

확장/비교 축:
- [Kafka Streams 입문](kafka-streams-intro)
- [Kafka Connect 입문](kafka-connect-intro)
- [Redis Streams vs Kafka](redis-streams-vs-kafka)

프로젝트 맥락 축:
- [이 프로젝트의 Spring Kafka 코드 읽기](spring-kafka-in-this-project)
- [로컬 실행 가이드](local-dev-docker-kraft)

<br />

## 우선 보강 대상

1. Consumer Lag 문서에 운영 임계치 예시를 환경별로 추가
2. Connect 문서에 실패 복구 기준(FAILED 상태 처리)을 추가
3. Redis Streams 비교 문서에 PEL 점검 명령 실습을 추가

<br />

## 문서 업데이트 기준

1. 코드 변경이 생기면 관련 위키 문서 링크를 먼저 수정한다.
2. 설정값 설명은 설정명 그대로 두고, 괄호로 의미를 보완한다.
3. 외부 근거를 사용한 문장은 문서 마지막 Reference에 실제 확인한 링크만 남긴다.
4. 다이어그램이 필요할 때만 Mermaid를 사용한다.

<br />

## 빠른 진입 링크

- [Home](Home)
- [README](README)
- [GitHub Wiki](https://github.com/ImGdevel/spring_kafka/wiki)
