# Consumer 기초

Consumer는 Kafka에서 메시지를 읽어서 처리하는 쪽이다.

## 처음 보는 사람 기준으로 보면
- Producer가 보낸 메시지를 실제 업무 처리 로직에서 읽는 쪽이 Consumer다.
- 읽은 뒤 “어디까지 처리 완료했는지”를 offset으로 기록한다.
- 장애가 나도 offset 기준으로 다시 읽을 수 있다.

## 이 문서에서 먼저 잡는 포인트
1. Consumer Group이 왜 필요한지
2. offset 커밋 타이밍이 왜 중요한지
3. 리밸런싱이 발생하면 무엇이 달라지는지

## Consumer Group과 병렬 처리
- 토픽 파티션 수 ≥ 컨슈머 수일 때 병렬 처리가 잘 된다.
- 같은 그룹에서는 한 파티션을 동시에 두 컨슈머가 읽지 않는다.

## 오프셋 커밋이 중요한 이유
“언제 오프셋을 커밋하느냐”가 곧 처리 보장(중복/유실)과 연결된다.

### 대표적인 전달 보장(Delivery Semantics)
- **At-most-once**: 커밋을 먼저 하고 처리하면 → 처리 전에 죽으면 유실 가능
- **At-least-once**: 처리 후 커밋하면 → 커밋 전에 죽으면 재처리되어 중복 가능
- **Exactly-once**: 가능한 범위가 제한적이고(특히 외부 DB 연동), 트랜잭션 설계가 필요

실무에서 가장 흔한 기본은 **at-least-once + 멱등 처리**(중복을 받아들이되 안전하게 처리)다.

## 리밸런싱(Rebalancing)
그룹에 컨슈머가 추가/제거되거나 파티션 수가 바뀌면 파티션 배정이 다시 이뤄진다.
- 처리 중인 메시지가 있으면 “중간에 끊긴 것처럼” 보일 수 있다.
- 커밋 타이밍/처리 설계가 중요해진다.

### 리밸런싱 트리거 조건

| 설정 | 기본값 | 트리거 조건 |
|---|---|---|
| `session.timeout.ms` | 45000 (45s) | 이 시간 내 heartbeat가 없으면 브로커가 컨슈머를 죽은 것으로 판단 |
| `heartbeat.interval.ms` | 3000 (3s) | 컨슈머가 브로커에 “살아있어요” 신호를 보내는 주기 |
| `max.poll.interval.ms` | 300000 (5min) | `poll()` 호출 간격이 이 시간을 넘으면 그룹에서 제외됨 |

**주의**: `heartbeat.interval.ms`는 `session.timeout.ms`의 1/3 이하로 유지하는 것이 권장된다.

**`max.poll.interval.ms` 초과**는 처리 시간이 너무 긴 경우 발생한다.
- 예: `poll()`로 100개를 받아 DB 처리하는 데 6분이 걸리면 → 리밸런싱 트리거
- 대책: `max.poll.records`를 줄이거나, `max.poll.interval.ms`를 늘리거나, 처리를 비동기화

> 리밸런싱 알고리즘(Eager vs Cooperative) 비교는 [컨슈머 리밸런싱](consumer-rebalancing)에서 다룬다.

## 이 프로젝트에서 Consumer는 어디인가?
- 메시지를 받아 로그로 찍는 부분: [kafka-study/src/main/java/com/study/kafka/messaging/MessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/MessageListener.java)
  - `@KafkaListener(topics = "${app.kafka.topic}", groupId = "${spring.kafka.consumer.group-id}")`

## 빠른 확인 순서
1. 앱 실행: `./gradlew :kafka-study:bootRun`
2. 메시지 발행: `POST /api/messages`
3. 로그에서 `Consumed message` 확인
4. 에러 케이스는 [오프셋 커밋/재처리 + 에러 핸들링(DLT)](error-handling-ack-dlt)로 이어서 확인

## 연습 아이디어
- 컨슈머에서 일부러 예외를 던져보고(처리 실패), 재처리가 어떻게 되는지 관찰하기
- `auto-offset-reset`을 `earliest`/`latest`로 바꿔서 차이를 체감해보기
