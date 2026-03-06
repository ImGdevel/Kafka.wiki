# Producer 기초

Producer는 메시지를 브로커에 기록하는 시작점이다.

현재 프로젝트 기준으로는 JSON payload + 트랜잭션 발행 경로를 사용한다.

<br />

## 【이 프로젝트 발행 경로】

- HTTP 요청 수신: [MessageController.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/web/MessageController.java)
- 발행 인터페이스: [MessagePublisher.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/messaging/MessagePublisher.java)
- Kafka 구현체: [KafkaMessagePublisher.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/infra/kafka/KafkaMessagePublisher.java)

실제 발행은 `KafkaTemplate.executeInTransaction` 안에서 수행한다.

<br />

## 【Producer 레코드에서 실무에 중요한 필드】

- topic: 어떤 스트림에 쓸지 결정
- key: 파티션 결정과 순서 보장 범위 결정
- value: 실제 payload

이 프로젝트 value는 MessagePayload DTO(JSON 직렬화)이고, key는 요청값이 없으면 null로 전송된다.

<br />

## 【현재 설정에서 먼저 보는 항목】

application.yaml 기준:

- 키 직렬화 설정(key.serializer): StringSerializer
- 값 직렬화 설정(value.serializer): JsonSerializer
- 멱등 설정(enable.idempotence): true
- 트랜잭션 ID prefix 설정(transaction-id-prefix): study-tx-

설정 위치:
- [application.yaml](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/resources/application.yaml)

<br />

## 【실패 시 Producer 관점에서 보는 지점】

### 확인 응답 설정(acks)

acks가 올라갈수록 내구성은 좋아지고 지연은 늘 수 있다.
단일 브로커 로컬에서는 체감 차이가 작아 보일 수 있다.

### 재시도와 멱등

네트워크 문제로 재시도가 생기면 중복 가능성이 생긴다.
멱등 설정(enable.idempotence)은 이 구간 중복을 줄이는 기본 장치다.

### 트랜잭션 경계

현재 구현은 send를 트랜잭션으로 감싼다.
예외가 발생하면 해당 경계는 abort 경로로 빠진다.

<br />

## 【키 사용이 실제로 바꾸는 것】

- 같은 key: 같은 파티션으로 가서 상대적 순서 유지
- key 없음: 파티션 분산은 되지만 개별 엔티티 순서 추적이 어렵다

그래서 주문/사용자 단위 처리에서는 key 전략을 먼저 정하는 편이 안정적이다.

관련 문서:
[키 기반 파티셔닝과 순서 보장](key-partition-ordering)

<br />

## 【로컬에서 바로 해보는 발행 확인】

```bash
docker compose up -d
./gradlew bootRun
```

```bash
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"message":"producer-check","key":"user-42"}'
```

로그에서 확인할 값:

- key
- partition
- offset

<br />

## 【Producer 문서에서 자주 놓치는 부분】

- 발행 성공만 확인하고 소비쪽 역직렬화 실패를 놓치는 경우
- 트랜잭션 설정을 켜고도 트랜잭션 밖 send를 호출하는 경우
- key 전략 없이 파티션 수만 늘리는 경우

Producer 문서는 소비/커밋 문서와 같이 봐야 실제 장애 대응이 된다.
[오프셋 커밋 전략](offset-commit-strategies)

## Reference
- https://kafka.apache.org/41/generated/producer_config.html
- https://docs.spring.io/spring-kafka/reference/kafka/transactions.html
