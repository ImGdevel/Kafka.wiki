# 이 프로젝트의 Spring Kafka 코드 읽기

## 구성 파일
- [kafka-study/src/main/resources/application.yaml](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/resources/application.yaml)

## Producer 경로
- API 진입점: [kafka-study/src/main/java/com/study/kafka/web/MessageController.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/web/MessageController.java)
- 퍼블리셔 인터페이스: [infra-message-queue/src/main/java/com/study/messaging/MessagePublisher.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/messaging/MessagePublisher.java)
- Kafka 구현: [infra-message-queue/src/main/java/com/study/kafka/infra/kafka/KafkaMessagePublisher.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/infra/kafka/KafkaMessagePublisher.java)

## Consumer 경로
- 메인 리스너: [kafka-study/src/main/java/com/study/kafka/messaging/MessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/MessageListener.java)
- DLT 리스너: [kafka-study/src/main/java/com/study/kafka/messaging/DltMessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/DltMessageListener.java)

## 설정/토픽 생성 경로
- 토픽 설정: [infra-message-queue/src/main/java/com/study/kafka/config/KafkaConfig.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/config/KafkaConfig.java)
- 에러 핸들러: [infra-message-queue/src/main/java/com/study/kafka/config/KafkaErrorHandlerConfig.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/config/KafkaErrorHandlerConfig.java)

## 테스트
- 통합 테스트: [kafka-study/src/test/java/com/study/kafka/KafkaMessagingIntegrationTest.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/test/java/com/study/kafka/KafkaMessagingIntegrationTest.java)
