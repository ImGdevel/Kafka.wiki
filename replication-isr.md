# 복제와 ISR

Kafka에서 내구성은 복제와 ISR 조합으로 결정된다.

이 문서는 쓰기 성공 조건과 장애 시 동작을 실습 기준으로 정리한다.

<br />

## 【복제와 ISR이 실제로 하는 일】

- 리더 파티션: 쓰기/읽기 요청의 기준점
- 팔로워 파티션: 리더 데이터를 따라가며 복제
- ISR: 리더와 동기 상태를 유지하는 복제본 집합

프로듀서 확인 응답 설정(acks)에서 all을 쓰면, ISR 기준으로 쓰기 성공 여부가 결정된다.

<br />

## 【쓰기 성공 조건: acks + min.insync.replicas】

핵심은 두 설정을 같이 봐야 한다.

- 프로듀서 확인 응답 설정(acks)
- 최소 ISR 설정(min.insync.replicas)

```mermaid
flowchart TD
  A["프로듀서 전송"]
  B["리더에 쓰기"]
  C{"acks=all 인가"}
  D["리더 ack"]
  E["ISR 복제 대기"]
  F{"ISR 수가 min.insync.replicas 이상인가"}
  G["쓰기 성공 응답"]
  H["쓰기 실패 <br /> NotEnoughReplicas 계열"]
  N1["프로듀서 설정 <br /> acks"]
  N2["토픽/브로커 설정 <br /> min.insync.replicas"]

  A --> B
  B --> C
  C --> D
  C --> E
  E --> F
  F --> G
  F --> H
  C --> N1
  F --> N2

  classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
  classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
  classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
  class A,B,D,E,G,H primary
  class C,F accent
  class N1,N2 note
```

<br />

## 【단일 브로커 실습 환경에서의 의미】

현재 프로젝트 토픽 생성 코드는 복제본 수를 1로 만든다.

- 메인 토픽: replicas(1)
- DLT 토픽: replicas(1)

코드 위치:
- [KafkaConfig.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/config/KafkaConfig.java)

이 상태에서는 다음을 같이 기억해야 한다.

- ISR에는 사실상 리더만 있다.
- acks=all이어도 리더 1개 확인으로 끝난다.
- 브로커 장애 시 복구 가능한 복제본이 없어서 데이터 손실 가능성이 높다.

즉, 로컬에서 acks=all을 써도 클러스터 내구성과 같은 의미가 되지 않는다.

<br />

## 【Leader 교체와 Unclean Leader Election】

리더 장애가 나면 ISR 안에서 새 리더를 뽑는다.
ISR 후보가 없을 때 Out-of-Sync Replica를 리더로 뽑는 동작이 unclean leader election이다.

설정(unclean.leader.election.enable)을 켜면 가용성은 올릴 수 있지만, 동기화가 덜 된 복제본이 리더가 되어 유실 위험이 커진다.

운영에서 중요한 건 이 판단의 우선순위다.

- 유실 최소화 우선: unclean leader election 비활성화
- 가용성 우선: 유실 위험을 감수하고 활성화 검토

<br />

## 【운영에서 바로 확인하는 지표】

아래 3개는 복제 상태를 볼 때 먼저 확인한다.

- UnderReplicatedPartitions: 복제 지연 파티션 수
- OfflinePartitionsCount: 리더 없는 파티션 수
- ActiveControllerCount: 활성 컨트롤러 수

이 값이 흔들릴 때는 컨슈머 랙만 보는 것보다 복제 상태를 같이 봐야 원인을 찾기 쉽다.

<br />

## 【실전 판단 기준 정리】

- 처리량보다 내구성이 먼저면 acks=all + min.insync.replicas 상향을 검토
- 고가용성 우선이면 ISR 감소 시 쓰기 실패 정책을 서비스 레벨에서 처리
- 로컬 단일 브로커 수치는 추세 확인용으로만 사용

복제 정책을 올린 뒤에는 성능 문서와 같이 확인해야 한다.
[성능 튜닝](performance-tuning)

## Reference
- https://kafka.apache.org/documentation/#replication
- https://kafka.apache.org/41/generated/producer_config.html
- https://kafka.apache.org/41/generated/topic_config.html
- https://kafka.apache.org/41/generated/kafka_config.html
