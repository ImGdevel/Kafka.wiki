# 이 프로젝트의 Spring Kafka 코드

코드의 진입점을 바로 찾기 위한 링크 정리다.

<br>
## 핵심 코드

- https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/config/KafkaConfig.java
- https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/config/KafkaErrorHandlerConfig.java
- https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/infra/kafka/KafkaMessagePublisher.java
- https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/messaging/MessagePublisher.java
- https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/messaging/dto/MessagePayload.java
- https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/web/MessageController.java
- https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/web/MessageRequest.java
- https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/web/TransactionRequest.java
- https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/MessageListener.java
- https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/DltMessageListener.java
- https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/resources/application.yaml
- https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/test/java/com/study/kafka/KafkaMessagingIntegrationTest.java
- https://github.com/ImGdevel/spring_kafka/blob/main/docker-compose.yml

<br>
## 처리 경로

```mermaid
flowchart LR
  A["POST /api/messages"] --> B["MessageController"]
  B --> C["KafkaMessagePublisher"]
  C --> D["Kafka Producer"]
  D --> E["study-topic"]
  E --> F["MessageListener"]
  F --> G["비즈니스 처리"]
  G --> H["ACK"]
  H --> I["Offset commit"]

  J["fail 메시지"] --> K["DefaultErrorHandler"]
  K --> L["retry"]
  L --> M["DLT publish"]
  M --> N["study-topic-dlt"]
  N --> O["DltMessageListener"]
```

<br>
## 실행 정리

- 설정 확인: `./gradlew :kafka-study:bootRun` 후 `application.yaml`의 `group-id`, `ack-mode`, `dlt-topic` 확인
- API 테스트: `/api/messages`, `/api/messages/transaction` 경로에서 성공/실패 케이스 분리
- 트랜잭션 테스트: rollback 요청 시 메시지 소비 로그가 남는지 확인
- 통합 테스트: `KafkaMessagingIntegrationTest`에서 메시지 수신/재처리/ DLT 이동을 점검

<br>
## 참고(공식 문서)

- https://docs.spring.io/spring-kafka/reference/
- https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/message-listener-container.html
