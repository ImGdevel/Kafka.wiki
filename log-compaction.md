# Log Compaction

키 기준 최신 상태를 남기고 오래된 갱신분을 정리한다.

<br />
## 동작 원리

```mermaid
flowchart LR
  R["모든 레코드"] --> C["동일 key 정합성"]
  C --> K["키 최신값만 유지"]
```

<br />
## 설정

- `cleanup.policy=compact`로 토픽 정책을 지정한다.
- tombstone 메시지는 삭제 의도를 가진 key/value 조합이다.
- `min.cleanable.dirty.ratio`로 compaction 시작 임계치를 조정한다.

<br />
## 영향

- 최신 상태 조회 성능이 좋아진다.
- 과거 전체 이력은 별도 보존 수단이 필요하다.
- 삭제 반영은 일정 시간 지연이 있다.

<br />
## 운영 체크

- 업데이트가 많은 토픽은 세그먼트 크기와 정리 주기를 조정한다.
- key 스키마 변경은 compaction 동작 테스트와 함께 진행한다.
- 모니터링에서 compact 전후 용량 변화를 같이 본다.
