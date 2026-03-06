# Consumer 기초

Consumer는 토픽에 쌓인 레코드를 읽고 처리한다.

핵심은 읽기 자체보다 “어디까지 처리 완료로 볼지”를 커밋으로 정확히 남기는 것이다.

<br />

## 【현재 프로젝트 Consumer 구성】

설정 기준:

- 그룹 ID 설정(group.id): study-group
- 오프셋 초기 위치 설정(auto.offset.reset): earliest
- 리스너 커밋 모드 설정(spring.kafka.listener.ack-mode): MANUAL_IMMEDIATE

코드 기준:

- 메인 소비: [MessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/MessageListener.java)
- DLT 소비: [DltMessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/DltMessageListener.java)
- 설정: [application.yaml](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/resources/application.yaml)

<br />

## 【커밋 타이밍이 중요한 이유】

커밋은 “메시지를 읽었다”가 아니라 “처리를 완료했다”는 기준이어야 한다.

- 처리 전에 커밋하면 유실 위험
- 처리 후 커밋하면 중복 가능

현재 프로젝트는 성공 경로에서만 `ack.acknowledge()`를 호출한다.
실패 경로는 예외를 던지고 에러 핸들러 재시도/ DLT 경로로 넘긴다.

<br />

## 【Consumer Group과 병렬 처리】

- 파티션 수가 컨슈머 수보다 적으면 일부 컨슈머는 유휴 상태가 된다.
- 같은 그룹 내에서는 한 파티션을 동시에 두 컨슈머가 처리하지 않는다.
- key 전략은 파티션 결정과 순서 보장 범위를 직접 바꾼다.

파티션/순서 설계는 아래 문서와 같이 본다.
[키 기반 파티셔닝과 순서 보장](key-partition-ordering)

<br />

## 【리밸런싱과 처리 지연의 연결】

컨슈머 멤버가 변하거나 poll 간격이 늦어지면 리밸런싱이 발생한다.
이때 처리 중이던 메시지 구간에서 재처리/지연 체감이 생긴다.

설정으로 직접 연결되는 항목:

- 세션 타임아웃 설정(session.timeout.ms)
- 하트비트 간격 설정(heartbeat.interval.ms)
- poll 간격 한도 설정(max.poll.interval.ms)

리밸런싱 상세는 별도 문서로 관리한다.
[컨슈머 리밸런싱](consumer-rebalancing)

<br />

## 【실습으로 바로 확인하는 흐름】

```bash
docker compose up -d
./gradlew bootRun
```

```bash
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"message":"consumer-check","key":"user-1"}'

curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"message":"please fail","key":"user-1"}'
```

로그에서 확인할 값:

- 메인 리스너 partition/offset
- 실패 후 재시도/ DLT 전송 여부
- DLT 리스너에서 원본 파티션/원본 오프셋 헤더

<br />

## 【정리】

Consumer 문서에서 먼저 잡아야 할 건 3가지다.

- 커밋 기준
- 리밸런싱 조건
- 실패 레코드 처리 경로

이 세 가지가 맞아야 중복/유실/지연을 같은 언어로 설명할 수 있다.

관련 문서:
- [오프셋 커밋 전략](offset-commit-strategies)
- [오프셋 커밋/재처리 + 에러 핸들링(DLT)](error-handling-ack-dlt)

## Reference
- https://kafka.apache.org/41/generated/consumer_config.html
- https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/message-listener-container.html
