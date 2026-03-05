# 핵심 개념: 토픽/파티션/복제/오프셋

운영에서 자주 쓰이는 단위를 기능적으로 나누어 보면, 설정 충돌의 원인을 빠르게 줄일 수 있다.

<br>
## Topic

Topic은 메시지를 한 곳에 모으는 이름 단위다.  
정책은 topic에서 보존 기간, 파티션 수, 복제 수로 적용된다.

<br>
## Partition

Partition은 append-only 로그이다.  
병렬 소비와 파티션 단위 순서 보장의 경계를 만든다.

```mermaid
flowchart LR
  T["Topic"] --> P1["partition-0"]
  T --> P2["partition-1"]
  T --> P3["partition-2"]
```

<br>
## Replica와 ISR

- Leader는 읽기/쓰기의 기준점이다.
- Follower는 리더 로그를 복제한다.
- ISR(in-sync replica)은 leader와 충분히 동기화된 replica 집합이다.

<br>
## Offset

Offset은 파티션 내부 인덱스다.  
컨슈머는 오프셋을 기준으로 “어디까지 처리했는지”를 복원한다.

<br>
## Consumer Group

- 동일 group은 파티션을 분배해 컨슈머를 확장한다.
- 다른 group은 같은 데이터를 독립적으로 소비한다.
- key별 순서 보장은 파티션 단위다.

<br>
## 프로젝트 기준 확인

- topic: `study-topic`
- partitions: `3`
- replicas: `1` (로컬)
- dlt-topic도 동일한 파티션 수로 운영한다.

<br>
## 참고(공식 문서)

- https://kafka.apache.org/42/design/
- https://kafka.apache.org/42/configuration/consumer-configs/
