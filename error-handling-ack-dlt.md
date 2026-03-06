# 오프셋 커밋/재처리 + 에러 핸들링(DLT)

메시지 처리 실패가 났을 때, 이 프로젝트에서 재시도와 커밋과 DLT 전송이 어디서 일어나는지 정리한 문서다.

핵심 조합은 리스너 커밋 모드 설정(spring.kafka.listener.ack-mode) MANUAL_IMMEDIATE + DefaultErrorHandler + DeadLetterPublishingRecoverer다.

<br />

## 【현재 프로젝트 실패 처리 흐름】

```mermaid
flowchart TD
  A["메시지 수신"]
  B["비즈니스 처리"]
  C{"예외 발생"}
  D["ack.acknowledge 호출"]
  E["오프셋 즉시 커밋"]
  F["CommonErrorHandler 진입"]
  G["DefaultErrorHandler 재시도"]
  H{"재시도 한도 초과"}
  I["DeadLetterPublishingRecoverer 전송"]
  J["DLT 리스너 소비"]
  K["DLT 리스너 ack 후 커밋"]
  N1["재시도 설정 <br /> FixedBackOff(0L, 1)"]
  N2["DLT 라우팅 <br /> 원본 파티션 유지"]

  A --> B
  B --> C
  C --> D
  D --> E
  C --> F
  F --> G
  G --> H
  H --> I
  I --> J
  J --> K
  G --> N1
  I --> N2

  classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
  classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
  classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
  class A,B,D,E,F,G,I,J,K primary
  class C,H accent
  class N1,N2 note
```

<br />

## 【설정과 코드 연결】

| 항목 | 현재 값 | 위치 |
|---|---|---|
| 리스너 커밋 모드 설정(spring.kafka.listener.ack-mode) | MANUAL_IMMEDIATE | [application.yaml](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/resources/application.yaml) |
| DLT 토픽 설정(app.kafka.dlt-topic) | study-topic-dlt | [application.yaml](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/resources/application.yaml) |
| 메인 토픽/ DLT 토픽 파티션 수 | 둘 다 3 | [KafkaConfig.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/config/KafkaConfig.java) |
| 실패 시 재시도 후 DLT 전송 | DefaultErrorHandler + DeadLetterPublishingRecoverer | [KafkaErrorHandlerConfig.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/config/KafkaErrorHandlerConfig.java) |
| 실패 시뮬레이션 조건 | 메시지에 fail 포함 시 예외 발생 | [MessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/MessageListener.java) |
| DLT 소비 확인 | 별도 그룹 study-dlt-group로 소비 후 ack | [DltMessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/DltMessageListener.java) |

<br />

## 【재시도 횟수와 전송 시점】

현재 구현은 FixedBackOff(0L, 1)이다.

- 첫 처리 1회 + 재시도 1회까지 시도
- 재시도 후에도 실패하면 DLT로 전송
- DLT 전송 대상은 설정값 `app.kafka.dlt-topic` + 원본 파티션 번호

즉, 재시도 정책 기준으로는 처리 시도 최대 2회 구조다.

<br />

## 【커밋 타이밍과 중복/유실 포인트】

현재 리스너는 성공한 레코드만 `ack.acknowledge()`를 호출한다.

- 성공 경로: 처리 완료 후 즉시 커밋
- 실패 경로: 리스너에서 ack를 호출하지 않고 예외를 던짐
- 실패 예외는 DefaultErrorHandler가 재시도/복구 경로를 처리

이 구조는 유실을 줄이는 대신, 장애 타이밍에 따라 일부 레코드는 재처리될 수 있다.
운영에서는 재처리를 허용하고 처리 로직을 멱등하게 만드는 쪽이 안전하다.

<br />

## 【운영에서 바로 확인하는 포인트】

실패 흐름 확인은 아래 두 단계면 충분하다.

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

로그에서 확인할 값:

- 메인 리스너 성공 로그의 파티션/오프셋
- 재시도 후 DLT 전송 여부
- DLT 리스너 로그의 원본 파티션/원본 오프셋 헤더 값

DLT 토픽은 `kafka-console-consumer`로 직접 확인할 수 있다.

```bash
kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic study-topic-dlt \
  --from-beginning
```

<br />

## 【@RetryableTopic을 고려하는 시점】

현재 프로젝트는 DefaultErrorHandler 기반이다.

@RetryableTopic은 논블로킹 재시도를 제공하고, 재시도 토픽/ DLT 토픽 운영을 프레임워크가 도와준다.
다만 배치 리스너에는 제약이 있고, 컨테이너 트랜잭션과 함께 쓰는 경우 제약을 먼저 확인해야 한다.

지금 구조에서 @RetryableTopic을 검토할 시점은 아래 두 가지다.

- 실패가 자주 발생해 메인 컨슈머 지연이 커질 때
- 재시도 지연(backoff)을 길게 가져가야 할 때

<br />

## 【정리】

이 프로젝트의 실패 처리 핵심은 단순하다.

- 성공 메시지는 리스너에서 즉시 커밋
- 실패 메시지는 에러 핸들러에서 재시도 후 DLT로 분리
- DLT는 별도 리스너로 관찰하고 재처리 경로를 따로 설계

재처리 전략과 커밋 정책은 [오프셋 커밋 전략](offset-commit-strategies)과 같이 봐야 실전 판단이 된다.

## Reference
- https://docs.spring.io/spring-kafka/reference/kafka/annotation-error-handling.html
- https://docs.spring.io/spring-kafka/docs/current/api/org/springframework/kafka/listener/ContainerProperties.AckMode.html
- https://docs.spring.io/spring-kafka/reference/retrytopic.html
- https://kafka.apache.org/documentation/#design_deliverysemantics
