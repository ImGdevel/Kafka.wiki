# 에러 처리, ACK, DLT

실패를 어디서 처리했는지가 중복과 누락 여부를 만든다.

<br />
## ACK와 커밋 동기화

```mermaid
flowchart LR
  P["수신"] --> H["비즈니스 처리"]
  H --> A["Ack/커밋"]
  H --> R["오류"]
  R --> T["재시도"]
  T --> D["DLT"]
```

<br />
## 처리 분기

- 성공 시점에서만 오프셋 커밋을 완료한다.
- 처리 예외는 즉시 DLT로 가지 않고, 재시도 루프를 먼저 둔다.
- 재시도 후 실패가 계속되면 DLQ/DLT로 분기한다.

<br />
## 재시도 정책

- 즉시 재시도는 transient 에러에 사용한다.
- 지연 재시도는 외부 서비스 이슈에서 효과적이다.
- 동일 메시지의 최대 재시도 횟수를 둔다.

<br />
## DLT 운용

| 항목 | 예시 |
|---|---|
| 토픽 규칙 | `study-topic.dlt` |
| 전달 값 | 원본 payload + stack trace + 헤더 |
| 처리 | 별도 컨슈머로 분기 후 수동 처리 |

<br />
## 예시 스니펫

```java
try {
    process(payload);
    acknowledgment.acknowledge();
} catch (BizRetryableException ex) {
    throw ex; // retry
} catch (Exception ex) {
    template.send("study-topic.dlt", payload);
    acknowledgment.acknowledge();
}
```

<br />
## 운영 체크

- DLT 적재량 급증 시 원본 에러 유형을 먼저 집계한다.
- 재처리 파이프라인은 원본 offset을 기준으로 idempotent 하게 설계한다.
