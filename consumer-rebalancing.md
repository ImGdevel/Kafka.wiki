# 컨슈머 리밸런싱

Consumer Group 내 파티션 소유권이 바뀌는 순간을 정리한 기록이다.

브로커가 파티션 배정도를 다시 정하는 동안에는 동일 토픽의 메시지 처리 흐름이 순간적으로 끊기거나 재처리 구간이 생긴다.

<br />

## 【리밸런싱이 시작되는 시점】

리밸런싱은 대개 아래 조건에서 시작된다.

세션 타임아웃 설정(session.timeout.ms) 내에 하트비트를 못 받으면 브로커가 멤버를 죽은 것으로 보고 제외한다.
하트비트 간격 설정(heartbeat.interval.ms)은 이 사이클을 유지하기 위한 신호 주기다.  
폴링 간격 한도 설정(max.poll.interval.ms)을 넘겨 poll 주기가 늦어지면 멤버가 반납 대상이 된다.

이 셋이 핵심 트리거다.

- 컨슈머가 추가되거나 제거될 때
- 같은 그룹의 멤버가 장애로 종료되었을 때
- 토픽 파티션 수가 바뀔 때
- 긴 작업 때문에 poll 주기가 길어질 때

```mermaid
flowchart TD
  C1["컨슈머 처리"]
  C2{"변경 이벤트 감지"}
  C9["멤버 변경 또는 파티션 변경"]
  C10["poll 지연 초과"]
  C3["리밸런싱 시작"]
  C4{"할당 전략"}
  C11["Eager 분기"]
  C12["Cooperative 분기"]
  C5["Eager <br /> 전체 반납"]
  C6["Cooperative <br /> 필요분 반납"]
  C7["전체 재할당 후 재개"]
  C8["부분 이동 후 계속 처리"]

  C1 --> C2
  C2 --> C9
  C2 --> C10
  C9 --> C3
  C10 --> C3
  C3 --> C4
  C4 --> C11
  C4 --> C12
  C11 --> C5
  C12 --> C6
  C5 --> C7
  C6 --> C8

  classDef primary fill:#e5e7eb,stroke:#1f2937,color:#1f2937,stroke-width:1px
  classDef accent fill:#9ca3af,stroke:#1f2937,color:#1f2937,stroke-width:1px
  classDef note fill:#e5e7eb,stroke:#1f2937,color:#1f2937,stroke-dasharray: 3 2
  class C1,C3,C7,C8 primary
  class C2,C4,C5,C6 accent
  class C9,C10,C11,C12 note
```

<br />

## 【트리거별 핵심 설정】

| 설정 | 기본 동작 |
|---|---|
| 세션 타임아웃 설정(session.timeout.ms) | 하트비트를 받지 못한 기간이 지나면 멤버 제거 대상이 된다 |
| 하트비트 간격 설정(heartbeat.interval.ms) | 하트비트 전송 간격 |
| 폴링 간격 한도 설정(max.poll.interval.ms) | poll 호출 간격이 이 값을 넘으면 리밸런싱 대상이 된다 |
| 폴링 배치 개수(max.poll.records) | 한 번에 꺼내는 레코드 수, poll 처리 시간을 조정할 때 사용 |
| 할당 전략(partition.assignment.strategy) | 기본 Eager 방식 외에 CooperativeStickyAssignor로 교체 가능 |

공식 권장으로 하트비트 간격 설정(heartbeat.interval.ms)은 세션 타임아웃 설정(session.timeout.ms)의 1/3보다 작게 두는 편이 안전하다.

그룹 고정 멤버 설정(group.instance.id)을 고정하면 불필요한 멤버 이탈을 줄일 수 있지만, 브로커/클라이언트 버전에 따라 동작 범위가 다르다.
프로젝트에서 지금은 동적 멤버 방식이라 테스트 단에서 재할당 타이밍을 먼저 본다.

<br />

## 【Eager와 Cooperative 동작 차이】

Eager는 리밸런스 시 기존 할당을 크게 반납하고 다시 배정한다.  
Cooperative는 이동이 필요한 파티션만 정리하면서 단계적으로 반납한다.

```mermaid
flowchart LR
  subgraph Eager
    E1["컨슈머 A: P0, P1"]
    E2["컨슈머 B: P2"]
    E3["전체 철회"]
    E4["재배정 후 처리 재개"]
    E1 --> E3
    E2 --> E3
    E3 --> E4
  end
  subgraph Cooperative
    C1["컨슈머 A: P0, P1"]
    C2["컨슈머 B: P2"]
    C3["변경 필요분만 철회"]
    C4["가능한 파티션은 계속 소비"]
    C1 --> C3
    C2 --> C3
    C3 --> C4
  end

  classDef primary fill:#e5e7eb,stroke:#1f2937,color:#1f2937,stroke-width:1px
  classDef accent fill:#9ca3af,stroke:#1f2937,color:#1f2937,stroke-width:1px
  class E1,E2,E4,C1,C2,C4 primary
  class E3,C3 accent
```

운영 기준은 단순함보다 안정성이 먼저다. 파티션 수가 많은 구조일수록 Cooperative 쪽에서 재처리 구간이 덜 흔들린다.

<br />

## 【이 프로젝트에서의 리밸런싱 설정】

현재 설정은 CooperativeStickyAssignor를 사용한다.  
적용 위치:
- [application.yaml](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/resources/application.yaml)

현재 코드의 리스너는 수동 커밋으로 처리한다.  
적용 위치:
- [MessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/MessageListener.java)

에러 처리 설정은 DLT 경로와 연결되어 있어, 리밸런싱 중 실패 메시지 정리와 함께 재처리를 확인할 수 있다.  
적용 위치:
- [KafkaErrorHandlerConfig.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/config/KafkaErrorHandlerConfig.java)

<br />

## 【리밸런싱 직전/직후가 흔들리는 포인트】

- 리밸런스 콜백(onPartitionsRevoked, onPartitionsLost)에서 처리중인 작업 정리, 캐시 정리
- 커밋 시점을 끝쪽으로 밀어두면 동일 메시지 재처리가 발생할 수 있다
- 커밋이 먼저면 메시지 유실이 생길 수 있다

이 동작은 다음 두 지점에서 확인이 명확하다.

- 리스너 어노테이션 계열의 리밸런스 콜백 지원(ConsumerAwareRebalanceListener, onPartitionsRevoked, onPartitionsAssigned)
- Spring Kafka 에러 처리 체인에서 Acknowledgment 기반 manual commit와 DLT 핸들러의 역할 분리

<br />

## 【운영 점검 명령 정리】

리밸런싱 시점과 파티션 상태를 바로 확인한다.

```bash
kafka-consumer-groups --bootstrap-server localhost:9092 --group study-group --describe
kafka-consumer-groups --bootstrap-server localhost:9092 --group study-group --members
```

필요하면 --state 옵션으로 그룹 상태를 함께 본다.

로그는 아래를 함께 본다.

- Partitions revoked 또는 Partitions assigned 메시지
- 리스너에서 Consumed message 로그와 offset 이동 추적 로그
- DLT 전송 로그가 있으면 실패 분기의 분기점 확인

<br />

## 【오프셋 커밋과 장애 처리의 연결】

리밸런싱 자체는 오류가 아니고, “커밋 이전에 어느 시점까지 처리했는지”를 추적하기 어렵게 만드는 구간이다.

- 처리 전에 커밋: 중복은 줄지만 유실 가능성이 생긴다
- 처리 후 커밋: 재처리 가능성이 생기지만 유실을 덜 만든다
- 중복은 로그, 트랜잭션, Idempotent 경로로 흡수한다

재시도/DLT까지 함께 쓰는 이유도 이 구간 때문이다.
관련 정리 문서는 [오프셋 커밋/재처리 + 에러 핸들링(DLT)](error-handling-ack-dlt)에서 이어진다.

## Refrence
- https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/rebalance-listeners.html
- https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/listener-annotation-support.html
- https://kafka.apache.org/41/generated/consumer_config.html
- https://cwiki.apache.org/confluence/display/KAFKA/KIP-429%3A+Kafka+Consumer+Incremental+Rebalance+Protocol
- https://assu10.github.io/2023/03/12/kafka-consumer-rebalance/
