# Producer

## 핵심 설정
- `acks`: 0 / 1 / all
- `retries`: 재시도 횟수
- `enable.idempotence`: 중복 방지
- `batch.size`, `linger.ms`: 처리량/지연 조절
- `compression.type`: 전송량 감소

## 이 프로젝트 코드
- 컨트롤러: [kafka-study/src/main/java/com/study/kafka/web/MessageController.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/web/MessageController.java)
- 인터페이스: [infra-message-queue/src/main/java/com/study/messaging/MessagePublisher.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/messaging/MessagePublisher.java)
- Kafka 구현: [infra-message-queue/src/main/java/com/study/kafka/infra/kafka/KafkaMessagePublisher.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/infra/kafka/KafkaMessagePublisher.java)

## 확인 포인트
- key 유무에 따른 partition 변화
- 재시도 시 중복 발생 여부

관련 문서:
- [키/파티션/순서](key-partition-ordering)
- [성능 튜닝](performance-tuning)
- [멱등/트랜잭션](idempotent-producer-exactly-once)
