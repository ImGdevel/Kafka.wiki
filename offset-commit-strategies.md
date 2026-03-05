# 오프셋 커밋 전략

오프셋 커밋 위치는 중복 처리와 유실 범위를 결정한다.

<br>
## 커밋 동작

`poll()`에서 읽은 범위를 언제 “완료”로 남길지 설정한다.

```mermaid
flowchart LR
  A["poll"] --> B["비즈니스 처리"]
  B --> C["오프셋 커밋"]
  D["장애/리밸런싱"] --> E["커밋 이전 위치 재조회"]
  E --> F["재처리"]
```

<br>
## 방식별 차이

| 방식 | 장점 | 보완점 |
|---|---|---|
| 자동 커밋 | 설정이 단순 | 실패 처리 구간 제어가 약함 |
| commitSync | 처리 경계 분리 | 동기 호출 비용 존재 |
| commitAsync | 처리량 측면 유리 | 실패 처리 로직 필요 |
| MANUAL/MANUAL_IMMEDIATE | 사용자 제어 | 운영 규칙 없으면 혼선 가능 |

<br>
## 프로젝트 적용 패턴

현재 프로젝트는 다음을 기본으로 둔다.

- `listener.ack-mode: MANUAL_IMMEDIATE`
- 메시지 처리 성공 후 `ack.acknowledge()`
- 실패 시 예외 전파로 DLT 흐름을 유도

```java
@KafkaListener(topics = "${app.kafka.topic}", groupId = "${spring.kafka.consumer.group-id}")
public void listen(ConsumerRecord<String, MessagePayload> record, Acknowledgment ack) {
    if (record.value().message().contains("fail")) {
        throw new IllegalStateException("실패 시뮬레이션");
    }
    log.info("메시지 처리 완료: {}", record.value().message());
    ack.acknowledge();
}
```

<br>
## 같이 조정할 값

- `max.poll.interval.ms`
- `max.poll.records`
- `session.timeout.ms`
- `heartbeat.interval.ms`
- `auto.offset.reset`

<br>
## 점검

- commit 실패 패턴이 반복되면 브로커 연결/ACL/트랜잭션 상태를 함께 확인
- 리밸런싱 직전 미커밋 레코드가 계속 쌓이면 소비 로직/배치 크기 조정 필요
- DLT로 이동한 기록은 커밋 경계가 맞는지 함께 확인

<br>
## 참고(공식 문서)

- https://kafka.apache.org/42/configuration/consumer-configs/
- https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/ooo-commits.html
- https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/message-listener-container.html
