# Null Payloads and Log Compaction of Tombstone Records

**한 줄 요약: 키의 최신 값을 없애려는 Kafka 레코드의 `null` 값은 Spring Kafka에서 tombstone으로 전달되며, 리스너는 삭제할 키를 함께 받아 처리한다.**

공식 문서: [Null Payloads and Log Compaction of Tombstone Records](https://docs.spring.io/spring-kafka/reference/kafka/tombstones.html)
소스 기준: Spring Kafka [v4.1.1](https://github.com/spring-projects/spring-kafka/tree/v4.1.1)

## 개념

로그 컴팩션 토픽에서는 같은 키의 이전 값을 정리할 수 있다. 이때 `key`와 `null` value를 보낸 레코드가 **tombstone**이며, 삭제 대상은 값이 아니라 키다.

`null` value는 tombstone 외에도 역직렬화기가 값을 만들지 못해 반환할 수 있다. 따라서 **`null` 자체만으로 삭제를 단정하지 말고, 토픽의 컴팩션 사용 여부와 키를 함께 판단**한다.

## 사용 시점

- 컴팩션 토픽에서 키 단위 상태를 유지하고, 해당 상태의 삭제를 소비해야 할 때
- `KafkaTemplate`으로 tombstone을 발행해 다른 소비자에게 삭제를 알릴 때
- 하나의 클래스에서 여러 payload 타입을 `@KafkaHandler`로 분기하면서 삭제 레코드도 받아야 할 때

## 발행

`KafkaTemplate.send(...)`의 value 인수에는 `null`을 직접 전달할 수 있다.

```java
kafkaTemplate.send("myTopic", "customer-42", null);
```

`Message<?>`는 `null` payload를 허용하지 않는다. `send(Message<?>)`를 사용한다면 `KafkaNull.INSTANCE`를 payload로 사용한다. Spring Kafka의 [MessagingMessageConverter](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/converter/MessagingMessageConverter.java)는 `KafkaNull`을 Kafka `ProducerRecord`의 `null` value로 바꾼다.

```java
Message<KafkaNull> message = MessageBuilder
        .withPayload(KafkaNull.INSTANCE)
        .setHeader(KafkaHeaders.TOPIC, "myTopic")
        .setHeader(KafkaHeaders.KEY, "customer-42")
        .build();

kafkaTemplate.send(message);
```

## 수신

컨테이너가 받은 `ConsumerRecord`에서는 `record.value()`가 `null`이다. 애너테이션 리스너의 payload 파라미터는 `@Payload(required = false)`로 선언한다. tombstone을 처리하려면 어떤 키가 삭제되었는지도 필요하므로 `KafkaHeaders.RECEIVED_KEY`를 함께 받는다.

```java
@KafkaListener(id = "deletableListener", topics = "myTopic")
public void listen(
        @Payload(required = false) String value,
        @Header(KafkaHeaders.RECEIVED_KEY) String key) {

    if (value == null) {
        // key에 해당하는 상태를 삭제한다.
    }
}
```

### 클래스 수준 다중 핸들러

클래스 수준 `@KafkaListener`에서 여러 `@KafkaHandler`로 payload 타입을 분기한다면, `KafkaNull` payload를 받는 전용 핸들러가 하나 필요하다. **파라미터의 선언 타입은 `KafkaNull`이지만, 실제 전달 인수는 `null`이다.**

```java
@KafkaListener(id = "multi", topics = "myTopic")
static class MultiListenerBean {

    @KafkaHandler
    public void listen(String value) {
        // String 처리
    }

    @KafkaHandler
    public void listen(Integer value) {
        // Integer 처리
    }

    @KafkaHandler
    public void delete(
            @Payload(required = false) KafkaNull ignored,
            @Header(KafkaHeaders.RECEIVED_KEY) String key) {
        // key에 해당하는 상태를 삭제한다.
    }
}
```

## 전달 흐름과 구현체

```mermaid
flowchart LR
    A[KafkaTemplate<br />null value 또는 KafkaNull] --> B[Kafka ProducerRecord<br />key + null value]
    B --> C[컴팩션 토픽의<br />tombstone 레코드]
    C --> D[KafkaMessageListenerContainer<br />ConsumerRecord value = null]
    D --> E[RecordMessagingMessageListenerAdapter]
    E --> F[MessagingMessageConverter<br />KafkaNull.INSTANCE 메시지 payload]
    F --> G[KafkaNullAwarePayloadArgumentResolver]
    G --> H[@KafkaListener 또는<br />@KafkaHandler 메서드]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,H accent
    class B,C,D,E primary
    class F,G note
```

`RecordMessagingMessageListenerAdapter`는 애너테이션 기반 record 리스너의 구체 구현체다. 이 어댑터는 `ConsumerRecord`를 `MessagingMessageConverter`로 Spring `Message`로 바꾼 뒤 대상 메서드를 호출한다.

- [RecordMessagingMessageListenerAdapter.onMessage](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/RecordMessagingMessageListenerAdapter.java#L72-L94): `ConsumerRecord`를 메시지로 변환하고 호출을 위임한다.
- [MessagingMessageConverter.extractAndConvertValue](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/converter/MessagingMessageConverter.java): 수신 value가 `null`이면 `KafkaNull.INSTANCE`를 메시지 payload로 사용한다.
- [KafkaNullAwarePayloadArgumentResolver](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/KafkaNullAwarePayloadArgumentResolver.java): `KafkaNull`을 `null` 인수로 해석한다.

기본 `MessageHandlerMethodFactory`를 사용할 때 Spring Kafka가 이 resolver를 구성한다. 사용자 정의 `MessageHandlerMethodFactory`를 사용하면 이 resolver도 직접 추가해야 한다.

## 확인 사항

- `send(Message<?>)`에서는 `null` 대신 `KafkaNull.INSTANCE`를 사용한다.
- `@KafkaListener` payload에는 `@Payload(required = false)`를 붙인다.
- 삭제 처리에는 수신 키(`KafkaHeaders.RECEIVED_KEY`)를 함께 받는다.
- 다중 `@KafkaHandler` 구성에는 `KafkaNull` 전용 핸들러를 추가한다.

## 공식 근거

- [Reference: Tombstone Records](https://docs.spring.io/spring-kafka/reference/kafka/tombstones.html)
- [Reference source v4.1.1](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka-docs/src/main/antora/modules/ROOT/pages/kafka/tombstones.adoc)
