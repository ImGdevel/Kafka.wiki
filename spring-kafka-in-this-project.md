# 이 프로젝트의 Spring Kafka 코드

코드 기준 진입점을 문서에 고정해 둔다.

<br />
## 코드 위치

- KafkaConfig: https://github.com/ImGdevel/spring_kafka/blob/main/kafka-infra/src/main/java/com/study/kafka/config/KafkaConfig.java
- ConsumerConfig: https://github.com/ImGdevel/spring_kafka/blob/main/kafka-infra/src/main/java/com/study/kafka/config/KafkaConsumerConfig.java
- ProducerService: https://github.com/ImGdevel/spring_kafka/blob/main/kafka-infra/src/main/java/com/study/kafka/publisher/KafkaProducerService.java
- Listener: https://github.com/ImGdevel/spring_kafka/blob/main/kafka-infra/src/main/java/com/study/kafka/listener/KafkaMessageListener.java

<br />
## 처리 경로

```mermaid
flowchart LR
  API["Controller"] --> Svc["Service"]
  Svc --> Prod["Producer"]
  Prod --> Topic["Kafka Topic"]
  Topic --> Cons["Listener"]
  Cons --> Repo["Repository"]
```

<br />
## 운영 체크

- 프로듀서/컨슈머 설정은 환경별 프로필로 분리한다.
- 테스트 토픽과 운영 토픽을 분리해 운영 실수를 줄인다.
- 예외 경로(DLT)는 별도 consumer로 분리한다.
