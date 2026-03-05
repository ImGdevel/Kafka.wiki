# Spring Kafka Wiki

이 문서는 이 레포지토리 기준으로 Kafka를 학습하고 실습한 기록을 정리한 위키입니다. 
완성된 이론 정리문보다, 실제로 실행하면서 생긴 판단 포인트와 실패 경험을 남기는 방식으로 유지했습니다.

## 먼저 읽으면 좋은 순서

Kafka를 처음 접한 상태에서는 전체를 한 번에 보지 않고 아래 순서로 확인하는 것이 가장 효율적입니다.

1. [이 프로젝트 코드 읽기](Study/06-spring-kafka-in-this-project.md)
   - Producer/Consumer가 실제로 어디에서 동작하는지 먼저 확인해두면 이후 실습 흐름이 빨라집니다.
2. [로컬 실행 가이드](Study/05-local-dev-docker-kraft.md)
   - Kafka 컨테이너 기동은 대부분의 학습이 지연되는 지점이라, 먼저 환경을 안정화합니다.
3. [Producer 기초](Study/03-producer.md), [Consumer 기초](Study/04-consumer.md)
   - 요청/로그를 함께 보면서 메시지 전달 경로를 확인합니다.
4. [ROADMAP](Study/ROADMAP.md)
   - 다음 단계에서 어떤 내용을 다룰지 계획을 정리합니다.

## 바로 들어가서 보는 핵심 문서

- [01. Kafka 한 장 요약](Study/01-overview.md)
- [02. 핵심 개념: 토픽/파티션/복제/오프셋](Study/02-core-concepts.md)
- [07. 키 기반 파티셔닝과 순서 보장](Study/07-key-partition-ordering.md)
- [10. 컨슈머 리밸런싱](Study/10-consumer-rebalancing.md)
- [11. 오프셋 커밋 전략](Study/11-offset-commit-strategies.md)

현재 범위에서는 12~19번 문서를 필요에 따라 뒤이어 확장하면 됩니다.

## 운영/장애 대응에서 자주 참고할 문서

- [08. 오프셋 커밋/재처리 + 에러 핸들링(DLT)](Study/08-error-handling-ack-dlt.md)
- [14. 성능 튜닝](Study/14-performance-tuning.md)
- [15. 복제와 ISR](Study/15-replication-isr.md)
- [16. Kafka Streams 입문](Study/16-kafka-streams-intro.md)
- [17. Kafka Connect 입문](Study/17-kafka-connect-intro.md)
- [18. Consumer Lag 모니터링](Study/18-monitoring-consumer-lag.md)
- [19. Redis Streams vs Kafka 비교](Study/19-redis-streams-vs-kafka.md)

## 문제 발생 시 우선 보는 페이지

- [Kafka docker-compose 기동 실패](Solved/kafka-docker-compose.md)
- [학습 노트 인덱스](Study/README.md)
- [학습 로드맵](Study/ROADMAP.md)

Wiki 전체는 GitHub에서도 동일한 구조로 접근할 수 있습니다.
https://github.com/ImGdevel/spring_kafka/wiki
