# Key, Partition, Ordering

파티션은 순서 보장의 최소 단위다.

<br />
## 키와 파티션

```mermaid
flowchart LR
  K["Key"] --> H["partitioner.hash"]
  H --> P["Partition"]
  P --> O["in-partition ordering"]
```

<br />
## 핵심 규칙

- 같은 key는 같은 파티션으로 갈 가능성이 높다.
- 파티션 수 변경, 파티셔너 변경 시 매핑이 바뀔 수 있다.
- 파티션 단위만 순서 보장이 되고 토픽 전체는 보장되지 않는다.

<br />
## 운영 규칙

- `partitioner.class` 변경은 부하 시험 후 적용한다.
- 키 분포 편차는 파티션 간 skew를 만든다.
- 핫 키가 생기면 key 정책을 재정의한다.

<br />
## 확인 항목

- 동일 key 동일 파티션 동작
- 파티션 수 변경 후 재배치 영향
- 순서 의존 로직은 파티션 경계를 전제로 설계
