# Spring Kafka Wiki

필기용으로 만든 개인 실습 메모다.  
코드 변경 이력과 함께 읽으면 흐름을 잃지 않는다.

<br>
## 시작 문서

- [이 프로젝트의 Spring Kafka 코드](spring-kafka-in-this-project)
- [로컬 실행 가이드](local-dev-docker-kraft)
- [ROADMAP](ROADMAP)

<br>
## 핵심 문서

- [Kafka 개요](overview)
- [핵심 개념: 토픽/파티션/복제/오프셋](core-concepts)
- [Producer 기초](producer)
- [Consumer 기초](consumer)
- [키 기반 파티셔닝과 순서 보장](key-partition-ordering)
- [오프셋 커밋 전략](offset-commit-strategies)
- [컨슈머 리밸런싱](consumer-rebalancing)
- [에러 처리, ACK, DLT](error-handling-ack-dlt)

<br>
## 운영/장애 대응 문서

- [성능 튜닝](performance-tuning)
- [복제와 ISR](replication-isr)
- [Consumer Lag 모니터링](monitoring-consumer-lag)
- [로그 컴팩션](log-compaction)
- [Kafka Streams 입문](kafka-streams-intro)
- [Kafka Connect 입문](kafka-connect-intro)
- [Redis Streams vs Kafka 비교](redis-streams-vs-kafka)

<br>
## 운영 노트

- [Docker Compose 가이드](kafka-docker-compose)
- [직렬화/역직렬화](serialization)
- [Idempotent Producer와 Exactly-once](idempotent-producer-exactly-once)

GitHub 위키: https://github.com/ImGdevel/spring_kafka/wiki
