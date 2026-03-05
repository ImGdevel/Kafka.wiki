# Idempotent Producer와 Exactly-once

중복 요청에서 같은 파티션의 중복 기록을 줄이는 장치가 idempotence다.

<br />
## 동작 형태

```mermaid
flowchart LR
  S["Producer"] --> P["PID + sequence"]
  P --> B["Broker dedupe"]
  B --> L["최종 append"]
```

<br />
## Idempotent Producer

- `enable.idempotence=true`에서 동작한다.
- 동일 Producer PID 기준 요청 중복을 거른다.
- `acks=all`과 함께 쓰면 안전성이 올라간다.

<br />
## Exactly-once 범위

- Producer 전송 자체는 EOS가 아니다.
- 컨슈머 커밋과 외부 저장소 조합이 있어야 논리적 EOS가 완성된다.
- 트랜잭션은 처리 경로가 명확한 서비스에서만 적용한다.

<br />
## EOS 구성 요소

| 요소 | 역할 |
|---|---|
| Idempotence | 전송 중복 억제 |
| Transaction | 프로듀서-소비자 원자성 연동 |
| 중복 처리 방지 | DB/Mongo 기준 upsert 또는 키 멱등 처리 |

<br />
## 운영 체크

- EOS는 성능 비용이 크다.
- 우선 중복 처리 가능성만 제거하고, 필요 시 점진적으로 EOS로 확장한다.
