# 복제와 ISR

안정적인 쓰기/읽기를 위해 리더와 ISR 동작을 관리한다.

<br />
## 기본 구성

```mermaid
flowchart LR
  L["Leader"] --> F1["Follower 1"]
  L --> F2["Follower 2"]
  F1 --> A["ISR 상태"]
  F2 --> A
```

<br />
## 핵심 설정

| 설정 | 기본값 | 역할 |
|---|---|---|
| min.insync.replicas | 1 | 쓰기 시 동기 ISR 최소 수 |
| replica.lag.time.max.ms | 10000 | follower lag 허용 시간 |
| offsets.topic.replication.factor | 3 | 오프셋 토픽 복제 수준 |

<br />
## 장애 동작

- 리더 장애 시 ISR에서 새 리더가 선출된다.
- 동기 복제 조건을 못 맞추면 쓰기 오류가 발생한다.
- follower 지연이 누적되면 ISR 축소가 관측된다.

<br />
## 운영 체크

- 브로커 간 RTT와 디스크 I/O 변동을 함께 본다.
- ISR 변동이 잦으면 리더/네트워크 동선을 먼저 분리한다.
- 토픽별 복제수는 처리량과 가용성의 절충으로 고정한다.
