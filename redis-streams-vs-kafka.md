# Redis Streams vs Kafka

같은 API를 유지한 채 메시지 인프라만 바꾸는 관점에서 두 방식을 비교한 메모다.

이 저장소에서는 MessagePublisher 인터페이스를 기준으로 Kafka/Redis 구현을 교체할 수 있다.

<br />

## 【이 프로젝트에서 실제로 바뀌는 지점】

공통 인터페이스:
- [MessagePublisher.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/messaging/MessagePublisher.java)

Kafka 발행 구현:
- [KafkaMessagePublisher.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/infra/kafka/KafkaMessagePublisher.java)

Redis Streams 발행 구현:
- [RedisStreamMessagePublisher.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/redis/RedisStreamMessagePublisher.java)

전환 조건:
- 설정값 app.mq.type 이 kafka 면 Kafka 구현 활성화
- 설정값 app.mq.type 이 redis 면 Redis 구현 활성화

핵심은 서비스 API를 바꾸는 게 아니라, 발행/소비 보장 모델을 바꾸는 일이라는 점이다.

<br />

## 【소비와 확인(ACK) 방식 차이】

Kafka 소비 경로:
- [MessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/MessageListener.java)
- 수동 커밋으로 offset을 반영

Redis Streams 소비 경로:
- [RedisStreamConfig.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-redis-compare/src/main/java/com/study/rediscompare/config/RedisStreamConfig.java)
- 스케줄링 poll 후 acknowledge 호출로 PEL 제거

```mermaid
flowchart LR
  K1["Kafka Producer"] --> K2["Kafka Topic"]
  K2 --> K3["Kafka Consumer"]
  K3 --> K4["Offset Commit"]

  R1["Redis XADD"] --> R2["Redis Stream"]
  R2 --> R3["XREADGROUP"]
  R3 --> R4["XACK"]

  classDef primary fill:#e5e7eb,stroke:#1f2937,color:#1f2937,stroke-width:1px
  classDef accent fill:#9ca3af,stroke:#1f2937,color:#1f2937,stroke-width:1px
  class K1,K2,K3,R1,R2,R3 primary
  class K4,R4 accent
```

Kafka는 파티션 기준 offset 커밋이 상태 기준점이고,
Redis Streams는 소비자 그룹의 Pending Entries List 관리가 상태 기준점이다.

<br />

## 【장애 복구 관점에서 보는 차이】

Kafka:
- 커밋 이전 레코드는 재처리 후보
- 커밋 이후 레코드는 완료로 간주
- DLT 경로를 붙이면 실패 메시지 격리가 쉬움
- 관련 설정/코드: [KafkaErrorHandlerConfig.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/config/KafkaErrorHandlerConfig.java)

Redis Streams:
- XREADGROUP 후 XACK 전까지는 PEL에 남음
- XPENDING, XCLAIM, XAUTOCLAIM으로 미처리 메시지 복구 가능
- poll 주기와 consumer 운영 정책에 따라 체감 지연이 달라짐

둘 다 재처리 설계가 필요하지만, 관측 지점이 다르다.
Kafka는 consumer group offset,
Redis는 stream + group별 pending 상태를 먼저 본다.

<br />

## 【선택 기준을 이 프로젝트에 맞춰 정리】

Kafka를 우선 선택하는 경우:
- 파티션 단위 처리량 확장과 consumer group 분리가 필요한 경우
- 토픽 보존 정책 기반 재처리 구간 관리가 필요한 경우
- 현재 프로젝트의 DLT/트랜잭션 패턴을 그대로 유지하고 싶은 경우

Redis Streams를 우선 선택하는 경우:
- Redis 인프라를 이미 운영 중이고, 단순 큐 파이프라인을 빠르게 붙여야 하는 경우
- 서비스 단에서 짧은 경로의 메시지 전달이 우선이고, 토픽 생태계 기능이 필수는 아닌 경우

결론은 기능 우열이 아니라 운영 모델 선택이다.

<br />

## 【로컬에서 빠르게 비교하는 순서】

Kafka 앱:
- [kafka-study MessageController.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/web/MessageController.java)

Redis 비교 앱:
- [kafka-redis-compare MessageController.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-redis-compare/src/main/java/com/study/rediscompare/web/MessageController.java)
- [kafka-redis-compare application.yaml](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-redis-compare/src/main/resources/application.yaml)

실행 예시:

```bash
./gradlew :kafka-study:bootRun
./gradlew :kafka-redis-compare:bootRun

curl -X POST http://localhost:8080/api/messages -H "Content-Type: application/json" -d '{"message":"kafka-test"}'
curl -X POST http://localhost:8081/api/messages -H "Content-Type: application/json" -d '{"message":"redis-test"}'
```

동일 API 호출에서, Kafka 로그는 consumer offset 흐름을 보면 되고,
Redis 로그는 stream id + pending 정리를 보면 된다.

<br />

## Reference
- https://kafka.apache.org/documentation/
- https://kafka.apache.org/41/generated/consumer_config.html
- https://redis.io/docs/latest/commands/xreadgroup/
- https://redis.io/docs/latest/commands/xack/
- https://redis.io/docs/latest/commands/xpending/
