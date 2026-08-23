# Message Listeners

상위 문서: [Receiving Messages](spring-kafka-receiving-messages)

공식 문서: [Message Listeners](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/message-listeners.html)

**문서 기준: Spring for Apache Kafka 4.1.1**

> **한 줄: 메시지 리스너는 리스너 컨테이너가 전달한 Kafka 메시지를 처리하는 애플리케이션 코드다.**

## 사용 시점

- 메시지 리스너 컨테이너로 Kafka 메시지를 소비할 때, 전달받은 record 또는 batch를 처리할 코드를 정의한다.
- `@KafkaListener`로 애너테이션 기반 리스너 메서드를 선언할 수 있다.
- 리스너 컨테이너를 직접 구성할 때는 리스너 인터페이스를 컨테이너에 연결한다.

## 공식 동작

메시지 리스너 컨테이너는 Kafka에서 가져온 레코드를 리스너에 전달한다. 리스너 계약은 처리 단위(record 또는 batch), 수동 ack 필요 여부, Kafka `Consumer` 노출 여부로 나뉜다.

| 처리 단위 | 기본 | 수동 ack | Consumer 접근 | ack + Consumer |
| --- | --- | --- | --- | --- |
| record | `MessageListener` | `AcknowledgingMessageListener` | `ConsumerAwareMessageListener` | `AcknowledgingConsumerAwareMessageListener` |
| batch | `BatchMessageListener` | `BatchAcknowledgingMessageListener` | `BatchConsumerAwareMessageListener` | `BatchAcknowledgingConsumerAwareMessageListener` |

**batch 리스너에는 `AckMode.RECORD`를 사용할 수 없다.** 한 번의 호출이 poll 결과 전체를 처리하기 때문이다. `Consumer`를 받는 리스너는 리스너를 호출한 스레드 안에서만 그 객체를 사용해야 한다. Kafka `Consumer`는 thread-safe하지 않다.

## 리스너 계약

- 기본 리스너: record 또는 batch만 받는다.
- acknowledging 리스너: `Acknowledgment`를 함께 받는다.
- consumer-aware 리스너: Kafka `Consumer`를 함께 받는다.
- batch 리스너: `poll()` 결과의 레코드 목록을 받는다.

`@KafkaListener` 메서드는 위 리스너 계약에 맞는 메서드 매개변수를 선언하는 방식이다. 애너테이션을 사용해도 실제 소비와 호출은 리스너 컨테이너가 담당한다.

## 처리 흐름

```mermaid
flowchart LR
    broker[Kafka 토픽] --> consumer[Kafka Consumer]
    consumer --> container[KafkaMessageListenerContainer]
    container --> adapter[RecordMessagingMessageListenerAdapter]
    adapter --> listener[@KafkaListener 메서드]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    class broker,consumer,container primary
    class adapter,listener accent
```

컨테이너는 Kafka Consumer로 레코드를 받고, 애너테이션 기반 리스너에서는 어댑터가 리스너 메서드를 호출한다.

## 라이브러리 소스 확인

공식 문서와 같은 Spring Kafka 4.1.1의 [MessageListener](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/MessageListener.java)는 `ConsumerRecord<K, V>`를 처리하는 `GenericMessageListener`를 확장한다.

```java
@FunctionalInterface
public interface MessageListener<K, V>
        extends GenericMessageListener<ConsumerRecord<K, V>> {
}
```

이 인터페이스는 구현을 제공하는 클래스가 아니라 “record 하나를 처리한다”는 계약이다. `GenericMessageListener`의 일반 타입을 `ConsumerRecord<K, V>`로 고정하며, 함수형 인터페이스이므로 컨테이너에 람다 또는 익명 구현을 직접 등록할 수 있다.

[BatchMessageListener](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/BatchMessageListener.java)는 `poll()` 결과에서 만든 레코드 목록을 받는다.

## Spring Kafka 내부 호출

Spring Kafka는 Kafka Consumer의 레코드를 리스너 메서드까지 전달한다.

1. [KafkaMessageListenerContainer](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java)가 Kafka Consumer로부터 레코드를 받는다.
2. `@KafkaListener` 방식에서는 [RecordMessagingMessageListenerAdapter](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/RecordMessagingMessageListenerAdapter.java)가 `AcknowledgingConsumerAwareMessageListener`를 구현한다. 이 인터페이스는 `MessageListener` 계열의 구체 계약이다.
3. 어댑터가 리스너 메서드를 호출한다.

```java
public class RecordMessagingMessageListenerAdapter<K, V>
        extends MessagingMessageListenerAdapter<K, V>
        implements AcknowledgingConsumerAwareMessageListener<K, V> {

    @Override
    public void onMessage(ConsumerRecord<K, V> record,
            Acknowledgment acknowledgment, Consumer<?, ?> consumer) {
        invoke(record, acknowledgment, consumer, message);
    }
}
```

**정리하면 구현체는 존재한다.** 직접 컨테이너를 구성하면 개발자가 `MessageListener`를 구현하거나 람다를 등록한다. `@KafkaListener`를 사용하면 Spring Kafka가 `RecordMessagingMessageListenerAdapter`를 만들어 구현체 역할을 맡는다.

## 참고

- [Spring Kafka Reference: Message Listeners](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/message-listeners.html)
- [Spring Kafka 4.1.1 MessageListener source](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/MessageListener.java)
