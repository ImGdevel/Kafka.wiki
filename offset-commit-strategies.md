# 오프셋 커밋 전략

컨슈머에서 오프셋을 언제 커밋하느냐에 따라 중복과 유실의 모양이 달라진다.

이 문서는 자동 커밋 설정(enable.auto.commit)과 Spring 리스너 커밋 모드(AckMode)를 현재 프로젝트 코드 기준으로 정리한다.

<br />

## 【자동 커밋이 만드는 위험 구간】

자동 커밋 설정(enable.auto.commit)을 켜면, 처리 완료 여부와 독립적으로 주기 커밋 간격 설정(auto.commit.interval.ms) 기준으로 커밋이 진행될 수 있다.

```mermaid
flowchart TD
  A["poll로 레코드 수신"]
  B["레코드 처리 진행"]
  C["자동 커밋 타이머 동작"]
  D["오프셋 커밋 완료"]
  E{"그 직후 처리 실패"}
  F["이미 커밋된 구간 유실 위험"]
  N1["자동 커밋 설정 <br /> enable.auto.commit=true"]
  N2["주기 커밋 간격 설정 <br /> auto.commit.interval.ms"]

  A --> B
  B --> C
  C --> D
  D --> E
  E --> F
  C --> N1
  C --> N2

  classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
  classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
  classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
  class A,B,C,D,F primary
  class E accent
  class N1,N2 note
```

<br />

## 【Spring 리스너 AckMode가 바꾸는 것】

Spring Kafka는 리스너 컨테이너에서 AckMode로 커밋 시점을 제어한다.

| 커밋 모드 | 커밋 시점 | 쓰는 상황 |
|---|---|---|
| BATCH | poll 배치 전체 처리 후 | 기본 처리량 위주 |
| RECORD | 레코드마다 처리 후 | 재처리 범위를 더 작게 가져갈 때 |
| MANUAL | acknowledge 호출 후 배치 경계에서 커밋 | 배치 단위 제어 |
| MANUAL_IMMEDIATE | acknowledge 호출 즉시 커밋 | 성공건 즉시 확정이 필요할 때 |

프로젝트 현재 설정은 리스너 커밋 모드 설정(spring.kafka.listener.ack-mode) `MANUAL_IMMEDIATE`다.

<br />

## 【현재 프로젝트에서 실제 커밋이 일어나는 위치】

설정/코드 기준으로 보면 커밋 타이밍은 아래처럼 나뉜다.

- 성공 경로: `MessageListener`에서 `ack.acknowledge()` 호출 즉시 커밋
- 실패 경로: 예외를 던지고 `DefaultErrorHandler`가 재시도/복구 처리
- DLT 경로: `DltMessageListener`에서 로그 확인 후 `ack.acknowledge()` 호출

관련 코드:
- [application.yaml](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/resources/application.yaml)
- [MessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/MessageListener.java)
- [KafkaErrorHandlerConfig.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/config/KafkaErrorHandlerConfig.java)
- [DltMessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/DltMessageListener.java)

<br />

## 【운영에서 보는 판단 기준】

### 1) 유실을 더 피하고 싶은가
- 자동 커밋보다 리스너 제어 커밋이 안전하다.
- 처리 완료 기준으로 커밋을 해야 복구 시점이 명확하다.

### 2) 중복 허용 범위는 어느 정도인가
- 즉시 커밋을 쓰더라도 장애 타이밍에 따라 재처리는 생길 수 있다.
- 중복은 비즈니스 로직에서 멱등 처리로 흡수하는 전제를 둔다.

### 3) 실패 레코드를 버릴 것인가 분리할 것인가
- 실패를 스킵 커밋하면 운영상 편하지만 분석 가능성이 줄어든다.
- DLT로 분리하면 원본 헤더 기반 추적과 재처리 경로를 남길 수 있다.

<br />

## 【실습으로 확인하는 최소 절차】

```bash
docker compose up -d
./gradlew bootRun
```

```bash
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"message":"ok"}'

curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"message":"please fail"}'
```

확인할 로그:

- 메시지 소비 완료 로그의 partition/offset
- 실패 후 재시도 로그와 DLT 전송 여부
- DLT 리스너의 원본 파티션/원본 오프셋 헤더

<br />

## 【정리】

커밋 전략은 기능 토글이 아니라 장애 모델 선택에 가깝다.

- 자동 커밋 설정(enable.auto.commit): 단순하지만 실패 타이밍에 취약
- 리스너 제어 커밋(AckMode): 코드 복잡도는 늘지만 복구 지점이 명확
- 현재 프로젝트 선택: MANUAL_IMMEDIATE + 에러 핸들러 재시도 + DLT 분리

에러 핸들링과 함께 보면 판단이 더 명확해진다.
[오프셋 커밋/재처리 + 에러 핸들링(DLT)](error-handling-ack-dlt)

## Reference
- https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/message-listener-container.html
- https://docs.spring.io/spring-kafka/docs/current/api/org/springframework/kafka/listener/ContainerProperties.AckMode.html
- https://kafka.apache.org/41/generated/consumer_config.html
