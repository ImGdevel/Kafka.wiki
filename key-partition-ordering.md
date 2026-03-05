# Key, Partition, Ordering

같은 키는 파티션 라우팅의 기준이 된다.  
순서는 토픽 전체가 아니라 파티션 단위로 보장된다는 점이 기본이다.

<br>
## key 라우팅

Kafka 기본 partitioner는 key의 해시 기반으로 파티션을 정한다.  
파티션 수가 바뀌면 같은 key도 다른 파티션으로 이동할 수 있다.

```mermaid
flowchart LR
  K["record key"] --> H["partitioner"]
  H --> P["partition"]
  P --> O["in-partition order"]
```

<br>
## 순서 보장 범위

- 토픽 전체 순서 보장은 보장되지 않는다.
- 파티션 내에서는 메시지 오프셋 순서가 유지된다.
- 같은 key가 동일 파티션에 지속적으로 할당되어야만 같은 key 기준 순서가 완성된다.

<br>
## 왜 중요한가

- 사용자별 최신 상태 계산 로직은 key 단위 순서가 깨지면 상태 역전이 생긴다.
- 집계/카운팅은 파티션 수와 key 설계가 성능과 정확성에 동시 영향.
- 재처리 중에도 key 기준 추적이 용이해진다.

<br>
## 프로젝트 반영

- `MessageListener` 통합 테스트에서 같은 key를 연속 전송하면 동일 partition으로 들어가는지 확인한다.
- 운영에서 순서 의존 로직은 key 분산 정책을 먼저 문서화한다.

```bash
# 테스트 의도 예시(테스트 코드 기반)
# - 동일 key("user-1") 전송 2건이 동일 partition/offset 순서를 갖는지 검증
```

<br>
## 참고(공식 문서)

- https://kafka.apache.org/42/design/
- https://kafka.apache.org/42/configuration/producer-configs/
