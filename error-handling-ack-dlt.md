# 에러 처리 + DLT

## 목표
- 실패 메시지 유실 방지
- 재시도 후 실패 건을 DLT로 분리

## 적용 코드
- 설정 파일: [kafka-study/src/main/resources/application.yaml](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/resources/application.yaml)
- 토픽 생성: [infra-message-queue/src/main/java/com/study/kafka/config/KafkaConfig.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/config/KafkaConfig.java)
- 에러 핸들러: [infra-message-queue/src/main/java/com/study/kafka/config/KafkaErrorHandlerConfig.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/config/KafkaErrorHandlerConfig.java)
- 리스너: [kafka-study/src/main/java/com/study/kafka/messaging/MessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/MessageListener.java)
- DLT 리스너: [kafka-study/src/main/java/com/study/kafka/messaging/DltMessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/DltMessageListener.java)

## 실습
```bash
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"message":"please fail"}'
```

확인 포인트:
- 메인 리스너 예외 로그
- 재시도 횟수
- DLT 리스너 수신 로그

관련 문서: [오프셋 커밋 전략](offset-commit-strategies)
