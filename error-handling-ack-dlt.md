# 오프셋 커밋/재처리 + 에러 핸들링(DLT)

오프셋 커밋 시점과 재시도 정책으로 중복/유실을 제어하고, 최종 실패 레코드는 DLT로 분리한다.

<br>

## 처리 보장
- At-most-once: 커밋 후 처리. 장애 시 유실 가능.
- At-least-once: 처리 후 커밋. 장애 시 중복 가능.
- Exactly-once: 멱등 프로듀서 + 트랜잭션 + 컨슈머 커밋 설계가 함께 필요.

<br>

## AckMode와 커밋 시점

| AckMode | 커밋 시점 | 영향 |
|---|---|---|
| BATCH | poll 배치 처리 후 | 기본 동작, 배치 단위 커밋 |
| MANUAL | acknowledge() 호출 후 다음 poll/배치 시점 | 수동 제어, 즉시성 낮음 |
| MANUAL_IMMEDIATE | acknowledge() 호출 즉시 | 수동 제어, 즉시 커밋 |

설정 위치: [kafka-study/src/main/resources/application.yaml](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/resources/application.yaml)

<br>

## 에러 처리 흐름

```mermaid
flowchart LR
  MT["Main Topic"] --> ML["MessageListener"]
  ML -->|"정상 처리"| AC["ack commit"]
  ML -->|"예외"| EH["DefaultErrorHandler"]
  EH -->|"재시도"| RT["Retry"]
  RT -->|"성공"| AC
  RT -->|"최종 실패"| DT["DLT Topic"]
  DT --> DL["DltMessageListener"]

  classDef primary fill:#1f2937,stroke:#1f2937,color:#e5e7eb;
  classDef surface fill:#e5e7eb,stroke:#1f2937,color:#1f2937;
  classDef accent fill:#9ca3af,stroke:#1f2937,color:#1f2937;
  class MT,ML,EH,RT surface;
  class DT,DL accent;
  class AC primary;
```

<br>

## 현재 프로젝트 구성
- 토픽 정의: [infra-message-queue/src/main/java/com/study/kafka/config/KafkaConfig.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/config/KafkaConfig.java)
  - 메인 토픽과 DLT 토픽 생성
- 에러 핸들러: [infra-message-queue/src/main/java/com/study/kafka/config/KafkaErrorHandlerConfig.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/config/KafkaErrorHandlerConfig.java)
  - DefaultErrorHandler + DeadLetterPublishingRecoverer
- 메인 리스너: [kafka-study/src/main/java/com/study/kafka/messaging/MessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/MessageListener.java)
  - 실패 문자열 포함 메시지에서 예외 발생
- DLT 리스너: [kafka-study/src/main/java/com/study/kafka/messaging/DltMessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/DltMessageListener.java)
  - DLT 적재 레코드 로그 확인

<br>

## 로컬 확인 시나리오

```bash
docker compose up -d
./gradlew bootRun
```

정상 메시지:

```bash
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"message":"ok"}'
```

실패 메시지:

```bash
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"message":"please fail"}'
```

로그 확인 포인트:
- 메인 리스너 예외 발생
- ErrorHandler 재시도 수행
- 최종 실패 시 DLT 리스너 수신 로그 출력

<br>

## MANUAL_IMMEDIATE 설정 예시

```yaml
spring:
  kafka:
    listener:
      ack-mode: MANUAL_IMMEDIATE
```

```java
@KafkaListener(topics = "${app.kafka.topic}", groupId = "${spring.kafka.consumer.group-id}")
public void listen(String message, Acknowledgment acknowledgment) {
    try {
        process(message);
        acknowledgment.acknowledge();
    } catch (RecoverableException e) {
        log.warn("재시도 대상 메시지: {}", message);
    } catch (Exception e) {
        log.error("처리 불가 메시지: {}", message);
        acknowledgment.acknowledge();
    }
}
```

<br>

## RetryableTopic 메모

| 항목 | DefaultErrorHandler | RetryableTopic |
|---|---|---|
| 재시도 처리 | 메인 리스너 중심 | 재시도 토픽 기반 |
| 메인 소비 영향 | 재시도 구간 영향 가능 | 메인 소비 유지에 유리 |
| DLT 연결 | Recoverer로 구성 | 어노테이션 기반 구성 |

<br>

## 운영 체크 포인트
- DLT 적재량, 급증 시점, 원인 메시지 유형 모니터링
- 재시도 횟수/백오프 변경 시 처리량 영향 확인
- DLT 재처리 경로(수동/배치/별도 컨슈머) 분리 운영

관련 문서: [오프셋 커밋 전략](offset-commit-strategies)
