# 컨슈머 리밸런싱

컨슈머 그룹이 파티션 소유권을 다시 분배하는 과정이다.  
리밸런싱은 운영 관점에서 “어느 시점에 중단이 생겼는지”를 해석하는 포인트가 된다.

<br>
## 발생 조건 정리

- 새 컨슈머 join/leave
- 컨슈머 프로세스 종료
- `session.timeout.ms` 초과
- `max.poll.interval.ms` 초과
- 토픽 파티션 수 변경

<br>
## 관련 설정

| 설정 | 기본 동작 | 관찰 포인트 |
|---|---|---|
| `session.timeout.ms` | heartbeat 미수신 허용 시간 | 너무 짧으면 불필요한 탈락 발생 |
| `heartbeat.interval.ms` | heartbeat 주기 | `session.timeout.ms`의 적정 배율로 설정 |
| `max.poll.interval.ms` | poll 간 대기 허용 | 배치 처리시간보다 크게 유지 |
| `group.initial.rebalance.delay.ms` | 초기 리밸런스 지연 | 대규모 워밍업 시 조정 |

<br>
## 할당 방식

### Eager

- 리밸런스 시 대상 파티션을 한 번에 반납
- 전체 파티션이 다시 배정되며 처리 정지가 뚜렷함

### Cooperative

- 이동이 필요한 파티션만 단계적으로 이동
- 이동 대상이 아닌 파티션은 처리 지속

```mermaid
flowchart LR
  A["리밸런싱 발생"] --> B["현재 배치 상태 체크"]
  B --> C1["Eager: 전량 반납"]
  B --> C2["Cooperative: 이동 대상만 반납"]
  C1 --> D["stop/start 구간 길어짐"]
  C2 --> E["비이동 파티션 처리 유지"]
```

<br>
## Eager vs Cooperative 운영 차이

| 항목 | Eager | Cooperative |
|---|---|---|
| 이동 방식 | 전체 재할당 | 부분 이동 |
| 처리 정지 | 큼 | 이동 구간만 |
| 구현 제약 | 혼합 운영 리스크 | 점진적 전환 필요 |

<br>
## 로그 체크 포인트

```bash
# 컨슈머 2개 동시 실행 예시
./gradlew :kafka-study:bootRun
SERVER_PORT=8081 ./gradlew :kafka-study:bootRun
```

```text
INFO  Partitions revoked: [study-topic-0, study-topic-2]
INFO  Partitions assigned: [study-topic-1, study-topic-3]
```

- `revoked`가 잦으면 heartbeat/`max.poll.interval.ms`를 우선 점검한다.
- 이동 패턴이 커지면 파티션 수/컨슈머 수 재설정을 먼저 확인한다.

<br>
## 프로젝트 적용

- 설정값: `org.apache.kafka.clients.consumer.CooperativeStickyAssignor`
- DLT 처리와 연동 시 리밸런스 중복 처리는 커밋 경계에서 해소
- 동시 운영에서 Eager와 Cooperative를 뒤섞어 두는 구간은 최소화

<br>
## 참고(공식 문서)

- https://kafka.apache.org/42/configuration/consumer-configs/
- https://kafka.apache.org/42/design/
- https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/message-listener-container.html
