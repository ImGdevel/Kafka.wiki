# Consumer

Consumer는 토픽의 레코드를 읽어서 비즈니스 로직으로 넘기고, 처리 경계에서 오프셋을 결정한다.

<br>
## 동작 모델

Kafka는 내부적으로 `poll()` 중심으로 동작한다.  
`poll()`에서 배치를 받아 처리하고, 커밋 지점에서 다음 시작 위치를 갱신한다.

```mermaid
flowchart LR
  A["poll()"] --> B["records"]
  B --> C["business logic"]
  C --> D["acknowledge or commit"]
  D --> A
```

<br>
## Consumer Group 규칙

- 같은 `group-id`의 컨슈머가 파티션을 분담한다.
- 하나의 파티션은 한 그룹에서 동시에 두 컨슈머가 읽지 않는다.
- 파티션 수보다 컨슈머 수가 많으면 일부 인스턴스는 대기 상태가 된다.

<br>
## 커밋과 전달 보장

처리 완료 전후 커밋 시점은 유실/중복에 직접 연결된다.

| 방식 | 처리 순서 | 동작 |
|---|---|---|
| 자동 커밋 | 브로커 기준 주기 커밋 | 처리 실패 구간을 정확히 잘라내기 어려움 |
| 수동 커밋 | 사용자 코드에서 커밋 제어 | 성공 경계 구간을 명확히 관리 가능 |
| Spring 수동 ACK | `ack.acknowledge()` | 컨슈머 측 제어를 명시적으로 유지 |

<br>
## 주요 설정

- `spring.kafka.consumer.auto-offset-reset`: 첫 시작 오프셋 정책
- `spring.kafka.consumer.max-poll-records`: 한 번에 가져올 레코드 수
- `spring.kafka.consumer.max-poll-interval-ms`: 처리 지연 허용 한계
- `spring.kafka.consumer.session-timeout-ms`: heartbeat 미수신 허용 시간
- `spring.kafka.consumer.heartbeat-interval-ms`: heartbeat 주기
- `spring.kafka.listener.ack-mode`: MANUAL, MANUAL_IMMEDIATE 등

<br>
## 프로젝트에서 확인한 포인트

`kafka-study`에서는 다음 조합을 사용한다.

- `group-id: study-group`
- `isolation-level: read_committed`
- `listener.ack-mode: MANUAL_IMMEDIATE`
- `auto-offset-reset: earliest`

```java
@KafkaListener(topics = "${app.kafka.topic}", groupId = "${spring.kafka.consumer.group-id}")
public void listen(ConsumerRecord<String, MessagePayload> record, Acknowledgment ack) {
    try {
        // 처리
        ack.acknowledge();
    } catch (Exception e) {
        // 예외 시 커밋 없이 예외 전파
    }
}
```

<br>
## 장애 점검 포인트

- lag 증가: 처리 지연인지 `poll` 지연인지 먼저 분리
- `max.poll.interval.ms` 경고: 배치 크기 축소 또는 처리 시간 단축 고려
- `session.timeout.ms` 경고: 컨슈머 로그의 heartbeat/재조인 상태 점검

<br>
## 참고(공식 문서)

- https://kafka.apache.org/42/configuration/consumer-configs/
- https://kafka.apache.org/42/design/
- https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/ooo-commits.html
- https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/message-listener-container.html
