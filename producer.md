# Producer

Producer는 application 이벤트를 `ProducerRecord`로 만들고 토픽에 기록한다.

<br>
## 메시지 생성과 라우팅

- `topic`: 전달 대상 토픽
- `key`: 파티션 배정 규칙의 입력 값
- `value`: 실제 payload 직렬화 대상
- `headers`: 추적 및 정책 정보를 넣는 선택 요소

```mermaid
flowchart LR
  A["Controller"] --> B["MessagePayload"]
  B --> C["Serializer"]
  C --> D["ProducerRequest"]
  D --> E["Leader 기록"]
  E --> F["Replica 동기화"]
```

<br>
## 전달 보장과 acks

`acks`는 프로듀서가 “성공”으로 판단하는 기준을 바꾼다.

| acks | 확인 범위 | 운영 성격 |
|---|---|---|
| 0 | 확인 없음 | 가장 빠르지만 손실 허용 폭이 큼 |
| 1 | leader만 확인 | 일반적으로 성능/안정성 균형 |
| all | ISR 동의 | 유실 억제 우선, 지연이 늘어남 |

<br>
## 재시도와 멱등성

- `retries`는 일시적 네트워크/브로커 실패를 흡수한다.
- 재시도만으로는 중복을 완전히 차단하지 못한다.
- `enable.idempotence=true`는 중복 append를 줄여준다.
- `max.in.flight.requests.per.connection`이 크면 재시도 순서 뒤집힘이 발생할 수 있다.

<br>
## 배치와 성능 설정

- `linger.ms`: 배치 대기 시간
- `batch.size`: 배치 최대 크기
- `compression.type`: 네트워크 사용량과 CPU 비용의 트레이드오프
- `buffer.memory`: 전송 버퍼 한도

<br>
## 프로젝트 기준 설정

`kafka-study` 설정 기준은 아래처럼 맞춰 둔다.

- `acks: all`
- `enable.idempotence: true`
- `transaction-id-prefix: study-tx-`
- `max.in.flight.requests.per.connection` (기본값 동작 유지)
- `JsonSerializer`로 `MessagePayload` 전송

```java
@RestController
@RequestMapping("/api/messages")
public class MessageController {

    @PostMapping
    public ResponseEntity<String> send(@RequestBody MessageRequest request) {
        messagePublisher.publish(request.message(), request.key());
        return ResponseEntity.accepted().body("sent");
    }
}
```

<br>
## 운영에서 먼저 보는 항목

- `TimeoutException` 반복 시 `delivery.timeout.ms`, 브로커 RTT, ISR 상태 확인
- 재시도 급증 시 메시지 패턴(동일 key 반복, 특정 파티션 집중)과 네트워크 상태 구분
- 토픽 확장 후 순서 영향은 `key` 분배와 `linger.ms` 변경 여부까지 같이 확인

<br>
## 참고(공식 문서)

- https://kafka.apache.org/42/configuration/producer-configs/
- https://kafka.apache.org/42/design/
- https://docs.spring.io/spring-kafka/reference/
