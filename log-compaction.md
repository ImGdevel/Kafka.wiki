# Log Compaction

주요 키의 최신 상태만 유지하고 과거 변경분은 정리하는 정책이다.

<br>
## 동작 방식

```mermaid
flowchart LR
  A["append log"] --> B["같은 key 병합"]
  B --> C["최신 레코드 보존"]
  C --> D["과거 값 정리"]
```

<br>
## 설정 포인트

- `cleanup.policy=compact`
- key가 없는 메시지는 tombstone 처리로 삭제 의도 전달
- `min.cleanable.dirty.ratio` 조정은 정리 주기에 영향

<br>
## 사용 시점

- 현재 상태를 키 기준으로 조회해야 하는 토픽
- 변경 이력보다 “현재 상태”가 중요할 때
- 대량 이벤트에서 중복 갱신이 자주 발생할 때

<br>
## 운영 체크

- stateful 토픽은 key 설계가 잘못되면 오히려 폭증한다.
- compaction이 느리면 segment 크기와 디스크 I/O를 함께 본다.
- tombstone 보존시간(`delete.retention.ms`)을 함께 관리한다.

<br>
## 참고(공식 문서)

- https://kafka.apache.org/42/design/
