# Spring Kafka Wiki

안녕하세요 👋  
이 위키는 Kafka의 핵심 개념부터 운영·장애 대응까지, `이 레포지토리 기준`으로 정리한 학습 센터입니다.

---

## ⭐ 이 레포지토리로 달성할 수 있는 것

- Kafka 메시지 흐름(Producer/Consumer) 핵심 메커니즘 이해  
- 오프셋/커밋/리밸런싱을 통한 **전달 보장 설계** 실습  
- KRaft Kafka 환경에서 로컬 인프라 구성 및 튜닝  
- Streams, Connect, Monitoring, Redis Streams 비교까지 확장 학습  

---

## 🎯 먼저 시작하기

1. [로컬 실행 가이드](Study/05-local-dev-docker-kraft.md)로 Kafka를 기동한다  
2. [이 프로젝트 코드 읽기](Study/06-spring-kafka-in-this-project.md)로 앱의 동작 위치를 확인한다  
3. [Producer 기초](Study/03-producer.md)와 [Consumer 기초](Study/04-consumer.md)를 함께 읽고 테스트 API를 실행한다  
4. [ROADMAP](Study/ROADMAP.md)로 단계별 목표를 정리한다

---

## 📚 학습 콘텐츠 (추천 순서)

### 1) 기초

- [01. Kafka 한 장 요약](Study/01-overview.md)
- [02. 핵심 개념: 토픽/파티션/복제/오프셋](Study/02-core-concepts.md)
- [03. Producer 기초](Study/03-producer.md)
- [04. Consumer 기초](Study/04-consumer.md)
- [05. 로컬 실행: docker-compose(KRaft)](Study/05-local-dev-docker-kraft.md)

### 2) 코드 이해 + 고급 처리

- [06. 이 프로젝트의 Spring Kafka 코드 읽기](Study/06-spring-kafka-in-this-project.md)
- [07. 키 기반 파티셔닝과 순서 보장](Study/07-key-partition-ordering.md)
- [08. 오프셋 커밋/재처리 + 에러 핸들링(DLT)](Study/08-error-handling-ack-dlt.md)
- [09. 멱등 프로듀서 & EOS 트랜잭션](Study/09-idempotent-producer-exactly-once.md)
- [10. 컨슈머 리밸런싱](Study/10-consumer-rebalancing.md)
- [11. 오프셋 커밋 전략](Study/11-offset-commit-strategies.md)

### 3) 심화

- [12. 로그 컴팩션](Study/12-log-compaction.md)
- [13. 직렬화/역직렬화](Study/13-serialization.md)
- [14. 성능 튜닝](Study/14-performance-tuning.md)
- [15. 복제와 ISR](Study/15-replication-isr.md)
- [16. Kafka Streams 입문](Study/16-kafka-streams-intro.md)
- [17. Kafka Connect 입문](Study/17-kafka-connect-intro.md)

### 4) 운영/비교 실습

- [18. Consumer Lag 모니터링](Study/18-monitoring-consumer-lag.md)
- [19. Redis Streams vs Kafka 비교](Study/19-redis-streams-vs-kafka.md)

---

## 🧰 트러블슈팅

- [Kafka docker-compose 기동 실패](Solved/kafka-docker-compose.md)

---

## 🧭 지금 당장 볼 것

- [학습 노트 인덱스](Study/README.md)
- [학습 로드맵](Study/ROADMAP.md)
- [GitHub Wiki 메인](https://github.com/ImGdevel/spring_kafka/wiki)
- [로컬 위키 루트](Home.md)

---

## ✍️ 이 Wiki 업데이트 원칙

- 실습 가능한 내용 위주로 작성  
- 개념 설명은 **한 번에 하나의 핵심 문장**으로 요약  
- 변경/실패 케이스는 반드시 재현/복구 항목을 함께 기록
