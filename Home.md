# Spring Kafka Wiki

이 위키는 개인이 학습하면서 메모한 내용이 기준입니다.  
정형식으로 완성된 가이드보다, 내가 바로 실행했을 때 필요한 순서와 실패 포인트를 남겨두는 쪽에 맞췄습니다.

## 시작 전에 읽는 순서(보통 이 순서로 봄)

1. [이 프로젝트 코드 읽기](Study/06-spring-kafka-in-this-project.md)  
   - 먼저 Producer/Consumer가 어디서 움직이는지 감을 잡음.
2. [로컬 실행 가이드](Study/05-local-dev-docker-kraft.md)  
   - 컨테이너가 안 뜨는 게 제일 자주 걸리는 포인트라 여기서 먼저 확실히 통과.
3. [Producer 기초](Study/03-producer.md) + [Consumer 기초](Study/04-consumer.md)  
   - 실제 요청/로그를 같이 보고 흐름을 맞춰 봄.
4. [ROADMAP](Study/ROADMAP.md)로 남은 범위 체크.

## 지금 바로 들어가면 좋은 문서

- [01. Kafka 한 장 요약](Study/01-overview.md)
- [02. 핵심 개념: 토픽/파티션/복제/오프셋](Study/02-core-concepts.md)
- [07. 키 기반 파티셔닝과 순서 보장](Study/07-key-partition-ordering.md)
- [10. 컨슈머 리밸런싱](Study/10-consumer-rebalancing.md)
- [11. 오프셋 커밋 전략](Study/11-offset-commit-strategies.md)

필요한 만큼만 펼쳐 보는 구조로 두었고, 공부가 깊어지면 12~19를 순차적으로 올려가면 됩니다.

## 운영하면서 자주 쓰는 항목

- [08. 오프셋 커밋/재처리 + 에러 핸들링(DLT)](Study/08-error-handling-ack-dlt.md)
- [14. 성능 튜닝](Study/14-performance-tuning.md)
- [15. 복제와 ISR](Study/15-replication-isr.md)
- [16. Kafka Streams 입문](Study/16-kafka-streams-intro.md)
- [17. Kafka Connect 입문](Study/17-kafka-connect-intro.md)
- [18. Consumer Lag 모니터링](Study/18-monitoring-consumer-lag.md)
- [19. Redis Streams vs Kafka 비교](Study/19-redis-streams-vs-kafka.md)

## 문제 생겼을 때

- [Kafka docker-compose 기동 실패](Solved/kafka-docker-compose.md)
- [학습 노트 인덱스](Study/README.md)
- [학습 로드맵](Study/ROADMAP.md)

GitHub 링크로 보면 바로 동일한 구조가 보입니다.  
[https://github.com/ImGdevel/spring_kafka/wiki](https://github.com/ImGdevel/spring_kafka/wiki)
