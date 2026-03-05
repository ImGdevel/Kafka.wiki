# Producer

Producer는 메시지를 Topic으로 쓰는 경로의 시작점이다.

<br />
## 처리 흐름

```mermaid
flowchart LR
  A["애플리케이션"] --> B["Serializer"]
  B --> C["ProducerRequest"]
  C --> D["리더 파티션"]
  D --> E["복제/커밋"]
```

<br />
## 성능과 안전성 분기

- 전송은 ProducerRequest 단위로 묶인다.
- 배치 크기와 linger 값으로 처리량과 지연을 조정한다.
- acks는 유실 허용 범위를 결정한다.

<br />
## 관련 설정

| 설정 | 기본값 | 영향 |
|---|---|---|
| acks | 1 | 복제 동기화 범위 |
| retries | 2147483647 | 재시도 허용 횟수 |
| retry.backoff.ms | 100 | 재시도 간 간격 |
| linger.ms | 0 | 배치 대기 시간 |
| batch.size | 16384 | 배치 메모리 상한 |
| compression.type | none | 네트워크/CPU 사용량 균형 |

<br />
## 기본 사용 예시

```java
kafkaTemplate.send("study-topic", "order-1", payload)
    .addCallback(
        result -> log.info("send ok topic={} offset={}", result.getRecordMetadata().topic(), result.getRecordMetadata().offset()),
        ex -> log.error("send failed", ex)
    );
```

<br />
## 운영 체크

- `acks=all`은 처리 안정성이 높다.
- `max.in.flight.requests.per.connection`을 높게 두면 순서 보장이 깨질 수 있다.
- 오류 토픽 분리 시키면 원인 분석이 빨라진다.
