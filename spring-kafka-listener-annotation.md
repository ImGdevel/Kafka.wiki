# `@KafkaListener` Annotation

상위 문서: [Receiving Messages](spring-kafka-receiving-messages)
공식 문서: [`@KafkaListener` Annotation](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/listener-annotation.html)
기준 버전: Spring Kafka **4.1.1**

> **`@KafkaListener`는 Spring이 지정한 Kafka 토픽의 레코드를 가져와, 애너테이션이 붙은 메서드로 전달하도록 등록하는 선언이다.**

## 사용 시점

Kafka에서 받은 메시지를 일반 Spring Bean의 메서드에서 처리하고 싶을 때 사용한다. `KafkaConsumer.poll()` 반복문과 컨테이너 생성·수명 관리를 직접 작성하지 않고, **어느 토픽을 어떤 소비자 그룹으로 처리할지**와 처리 메서드만 선언한다.

레코드 하나씩 처리하려면 record listener를, 한 번의 `poll()` 결과를 함께 처리하려면 batch listener를 선택한다. **batch listener는 Non-Blocking Retries를 지원하지 않는다.**

## 최소 선언과 준비물

`@EnableKafka`는 애너테이션 기반 리스너 등록을 활성화한다. 각 `@KafkaListener`에는 리스너 컨테이너를 만들 `KafkaListenerContainerFactory`가 필요하며, `containerFactory`를 생략하면 이름이 <u>`kafkaListenerContainerFactory`</u>인 Bean을 찾는다.

```java
@Configuration
@EnableKafka
class KafkaConfig {

    @Bean
    ConcurrentKafkaListenerContainerFactory<Integer, String> kafkaListenerContainerFactory(
            ConsumerFactory<Integer, String> consumerFactory) {

        var factory = new ConcurrentKafkaListenerContainerFactory<Integer, String>();
        factory.setConsumerFactory(consumerFactory);
        factory.setConcurrency(3);
        return factory;
    }
}

class Listener {

    @KafkaListener(id = "orders", topics = "orders")
    void receive(String payload) {
        // payload 처리
    }
}
```

`id`는 리스너 컨테이너 식별자다. 또한 기본값 `idIsGroup = true`에서는 이 값이 consumer의 `group.id`가 되어 consumer factory의 값을 덮어쓴다. 다른 그룹 ID가 필요하면 `groupId`를 지정하거나 `idIsGroup = false`를 사용한다.

## 구성 요소와 흐름

```mermaid
flowchart LR
    A[Kafka topic] --> B[ConcurrentMessageListenerContainer]
    B --> C[RecordMessagingMessageListenerAdapter]
    C --> D[@KafkaListener method]
    D --> E[method return or exception]
```

`@KafkaListener` 자체가 `MessageListener` 구현체는 아니다. Spring이 시작 중에 애너테이션을 발견해 endpoint를 등록하고, container factory가 컨테이너를 만든다. record listener의 대표 어댑터인 `RecordMessagingMessageListenerAdapter`는 `AcknowledgingConsumerAwareMessageListener`를 구현하며, `ConsumerRecord`, `Acknowledgment`, `Consumer`를 메서드 인수로 전달할 수 있게 변환한 후 대상 메서드를 호출한다.

관련 구현:

- [`KafkaListenerAnnotationBeanPostProcessor`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java): `@EnableKafka`가 등록하는 Bean post-processor. `@KafkaListener` 메서드를 발견하고 endpoint 등록을 준비한다.
- [`MethodKafkaListenerEndpoint`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/MethodKafkaListenerEndpoint.java): 대상 Bean과 메서드로 메시지 리스너를 생성하는 endpoint 구현체다.
- [`RecordMessagingMessageListenerAdapter`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/RecordMessagingMessageListenerAdapter.java): record를 Spring `Message`로 필요 시 변환하고 `invoke(...)`로 리스너 메서드를 호출한다.

## 토픽과 파티션 지정

아래 셋 중 **하나**로 수신 대상을 지정한다.

| 속성 | 사용 방식 | 파티션 배정 |
| --- | --- | --- |
| `topics` | 이름으로 하나 이상 토픽 구독 | Kafka가 consumer group에 따라 배정 |
| `topicPattern` | 정규식에 일치하는 토픽 구독 | Kafka가 consumer group에 따라 배정 |
| `topicPartitions` | `@TopicPartition`으로 토픽·파티션을 명시 | 애플리케이션이 지정한 파티션을 사용 |

```java
@KafkaListener(id = "by-name", topics = { "orders", "payments" })
void byName(String value) { }

@KafkaListener(id = "by-pattern", topicPattern = "orders\\..*")
void byPattern(String value) { }

@KafkaListener(id = "fixed", topicPartitions =
        @TopicPartition(topic = "orders", partitions = { "0", "1" }))
void byPartition(ConsumerRecord<?, ?> record) { }
```

명시 배정에서는 `@PartitionOffset`으로 초기 offset도 지정할 수 있다. `partitions`와 `partitionOffsets`에는 같은 파티션을 동시에 지정할 수 없으며, 범위(`"0-5"`)와 쉼표 목록도 지원한다. `seekPosition`이 `BEGINNING` 또는 `END`이면 `initialOffset`과 `relativeToCurrent`은 무시되고, `TIMESTAMP`이면 `initialOffset`은 timestamp다.

## 메서드 인수와 메타데이터

가장 간단한 인수는 변환된 payload다. 원본 레코드가 필요하면 `ConsumerRecord<?, ?>`를, 레코드 메타데이터만 필요하면 `ConsumerRecordMetadata`를 받을 수 있다. topic·partition·offset·timestamp 등은 `KafkaHeaders` 헤더에서도 받을 수 있다.

```java
@KafkaListener(id = "metadata", topics = "orders")
void receive(
        @Payload String payload,
        @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String key,
        ConsumerRecordMetadata metadata) {
    // payload, key, topic/partition/offset 등의 metadata 사용
}
```

수신 record의 key가 `null`이면 `KafkaHeaders.RECEIVED_KEY` 헤더는 존재하지 않는다. 따라서 header로 key를 받으면 위와 같이 `required = false`를 지정한다. 또한 `@Payload`·`@Header` 같은 매개변수 애너테이션은 **구현 메서드에 직접** 선언해야 하며, 인터페이스에만 선언한 것은 감지하지 않는다.

## 수동 acknowledgment

수동 ack mode일 때만 `Acknowledgment`를 메서드 인수로 받을 수 있다. 컨테이너가 수동 mode로 구성되지 않으면 `Acknowledgment`는 `null`이다. 4.1부터는 별도 factory 없이도 `ackMode`로 factory 기본값을 덮어쓸 수 있다.

```java
@KafkaListener(id = "manual", topics = "orders", ackMode = "MANUAL")
void receive(String payload, Acknowledgment acknowledgment) {
    // payload 처리 성공 뒤
    acknowledgment.acknowledge();
}
```

`acknowledge()`의 구체적인 commit 시점은 ack mode 및 컨테이너 설정에 따른다. offset 처리 의미와 mode별 차이는 [Manually Committing Offsets](spring-kafka-manually-committing-offsets)에서 다룬다.

## Batch listener

factory의 `setBatchListener(true)` 또는 애너테이션의 `batch` 속성으로 batch listener를 선택한다. `List<Payload>`, `List<ConsumerRecord<?, ?>>`, `ConsumerRecords<?, ?>` 중 한 형식으로 poll 결과를 받는다.

```java
@KafkaListener(id = "batch", topics = "orders", batch = "true")
void receive(List<String> payloads) {
    // 한 poll 결과의 payload 목록 처리
}
```

`List<Message<?>>`, `List<ConsumerRecord<?, ?>>`, `ConsumerRecords<?, ?>` 형식은 optional `Acknowledgment`와 `Consumer<?, ?>` 외에는 다른 인수를 둘 수 없다. `ConsumerRecords<?, ?>`를 받는 리스너에는 `RecordFilterStrategy`가 적용되지 않는다. **Non-Blocking Retries는 batch listener와 함께 사용할 수 없다.**

## 속성 값의 해석과 우선순위

대부분의 애너테이션 속성에는 `${...}` property placeholder와 `#{...}` SpEL을 사용할 수 있다. `concurrency`, `autoStartup`, `ackMode`는 factory의 기본 설정을 애너테이션에서 덮어쓸 수 있다.

`properties`는 consumer factory에 설정된 같은 이름의 consumer 속성을 덮어쓴다. 단, `group.id`와 `client.id`는 이 속성으로 설정할 수 없고 무시된다. 각각 `groupId`, `clientIdPrefix`를 사용한다. `clientIdPrefix`에는 concurrency를 쓸 때 컨테이너 번호가 `-n` 형태로 뒤에 붙는다.

## 참고

- [공식 `@KafkaListener` Annotation 문서](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/listener-annotation.html)
- [`@KafkaListener` Javadoc](https://docs.spring.io/spring-kafka/api/org/springframework/kafka/annotation/KafkaListener.html)
- [Message Listener Containers](spring-kafka-message-listener-containers)
- [Manually Committing Offsets](spring-kafka-manually-committing-offsets)
