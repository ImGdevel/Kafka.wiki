# Kafka Queues (Share Consumer)

공식 문서: [Kafka Queues (Share Consumer)](https://docs.spring.io/spring-kafka/reference/kafka/kafka-queues.html)

> **한 줄 요약:** Share Consumer는 같은 share group의 소비자가 레코드를 나누어 처리하도록 Kafka queue 기능(KIP-932)을 Spring Kafka 리스너로 연결한다.

## 사용 시점

- 동일한 작업을 여러 인스턴스가 분산 처리해야 하고, consumer group의 파티션 소유 방식과 다른 Kafka queue 모델을 사용한다.
- Apache Kafka 4.2 기반의 share consumer를 사용할 수 있다. Spring Kafka 4.1에서 production 지원 대상이다.
- 일반 `@KafkaListener` 컨테이너와 별도의 `ShareKafkaListenerContainerFactory`를 선택해 사용한다.

## 구성

`DefaultShareConsumerFactory`가 Kafka의 `ShareConsumer`를 만들고, `ShareKafkaListenerContainerFactory`가 그것을 사용하는 리스너 컨테이너를 생성한다.

```java
@Bean
ShareConsumerFactory<String, String> shareConsumerFactory() {
    return new DefaultShareConsumerFactory<>(consumerProperties());
}

@Bean
ShareKafkaListenerContainerFactory<String, String> shareKafkaListenerContainerFactory(
        ShareConsumerFactory<String, String> consumerFactory) {
    return new ShareKafkaListenerContainerFactory<>(consumerFactory);
}

@KafkaListener(topics = "orders", groupId = "order-workers",
        containerFactory = "shareKafkaListenerContainerFactory")
void consume(String value) {
    // 처리
}
```

`groupId`는 share group을 나타낸다. 컨테이너에 concurrency를 지정하면 하나의 컨테이너에서 여러 share consumer 스레드가 동작한다.

## 호출 관계

```mermaid
flowchart LR
    A["@KafkaListener"] --> B["ShareKafkaListenerContainerFactory"]
    B --> C["ShareKafkaMessageListenerContainer"]
    C --> D["DefaultShareConsumerFactory"]
    D --> E["Kafka ShareConsumer"]
    E --> F["share group에<br />분배된 레코드"]
    F --> G["리스너 메서드"]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,G accent
    class B,C,D,E primary
    class F note
```

`ShareKafkaMessageListenerContainer`는 `MessageListener`를 설정받아 레코드를 애플리케이션 리스너에 전달하는 구현체다. 일반 컨테이너용 factory가 share consumer를 만들지 않으므로, share consumer에서는 전용 factory를 지정해야 한다.

## 제약

- `TopicPartitionOffset`를 이용한 명시적 파티션 할당을 지원하지 않는다.
- 토픽 패턴 구독을 지원하지 않는다.
- 수동 오프셋 관리를 지원하지 않는다.

따라서 특정 파티션을 직접 제어하거나 `Acknowledgment`로 커밋 시점을 제어해야 하면 일반 consumer와 일반 리스너 컨테이너를 사용한다.

## 출처

- [Spring Kafka 4.1.1 Reference - Kafka Queues](https://docs.spring.io/spring-kafka/reference/kafka/kafka-queues.html)
- [ShareKafkaListenerContainerFactory (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/ShareKafkaListenerContainerFactory.java)
- [ShareKafkaMessageListenerContainer (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ShareKafkaMessageListenerContainer.java)
