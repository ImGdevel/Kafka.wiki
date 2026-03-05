# Consumer

Consumer는 Kafka에서 레코드를 읽어 실행 코드로 넘기는 역할을 한다.

<br />
## Poll 기반 처리 흐름

```mermaid
flowchart LR
  P1["poll()"] --> P2["record 배치 수신"]
  P2 --> P3["비즈니스 처리"]
  P3 --> P4["오프셋 커밋"]
  P4 --> P1
```

<br />
## 동작 포인트

- 그룹 단위로 파티션이 할당된다.
- 같은 그룹의 컨슈머는 같은 파티션을 동시에 읽지 않는다.
- 파티션 수보다 컨슈머 수가 많으면 유휴 인스턴스가 생긴다.

<br />
## 관련 설정

| 설정 | 기본값 | 역할 |
|---|---|---|
| enable.auto.commit | true | 자동 커밋 동작 |
| max.poll.records | 500 | 배치 크기 |
| max.poll.interval.ms | 300000 | poll 호출 간격 허용치 |
| session.timeout.ms | 45000 | heartbeat 미수신 허용 시간 |
| heartbeat.interval.ms | 3000 | 생존 신호 주기 |

<br />
## 오프셋 관리 방식

- 수동 커밋은 처리 보장 정책에 맞춰 커밋 타이밍을 직접 제어한다.
- 자동 커밋은 구현은 간단하지만 실패 구간의 중복/유실 제어가 약하다.
- `Acknowledgment` 기반 수동 커밋은 실무에서 가장 많이 쓰인다.

<br />
## 커밋 예시

```java
@KafkaListener(topics = "${app.kafka.topic}", groupId = "study-group")
public void handle(String payload, Acknowledgment ack, @Header(KafkaHeaders.RECEIVED_PARTITION) int partition) {
    try {
        process(payload);
        ack.acknowledge();
    } catch (Exception e) {
        log.error("consumer process failed partition={} payload={}", partition, payload);
        throw e;
    }
}
```

<br />
## 운영 체크

- lag이 증가하면 처리 루프 병목 여부를 먼저 본다.
- `max.poll.interval.ms` 로그 위반이 반복되면 배치 크기 조정이 필요하다.
- commit 실패가 반복되면 컨슈머 로그와 토픽 파티션 상태를 함께 본다.
