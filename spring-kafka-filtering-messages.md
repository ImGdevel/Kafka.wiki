# Filtering Messages

상위 문서: [Receiving Messages](spring-kafka-receiving-messages)
공식 문서: [Filtering Messages](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/filtering.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄: 필터는 컨테이너가 리스너를 호출하기 전에, 중복으로 판단한 메시지를 리스너에 전달하지 않게 한다.**

## 사용 시점

리밸런싱 등으로 이미 처리한 메시지가 다시 전달될 수 있고, 애플리케이션이 그 메시지를 중복이라고 판단할 수 있을 때 사용한다. Spring Kafka는 메시지가 이미 처리됐는지 알 수 없으므로, **중복 판단 자체는 애플리케이션의 책임**이다.

모든 재전달을 무조건 버리는 기능은 아니다. `RecordFilterStrategy`가 각 레코드를 보고 버릴지 결정하며, 중복을 판단할 기준이 없다면 필터로 문제를 해결할 수 없다.

## 공식 동작

`RecordFilterStrategy#filter(ConsumerRecord)`는 `true`를 반환하면 그 레코드를 **discard(폐기)** 한다. `false`이면 리스너에 전달한다.

```java
public interface RecordFilterStrategy<K, V> {

    boolean filter(ConsumerRecord<K, V> consumerRecord);
}
```

[`RecordFilterStrategy` 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/RecordFilterStrategy.java)에서 이 반환값의 의미를 확인할 수 있다.

`@KafkaListener`를 사용할 때는 컨테이너 팩토리에 `RecordFilterStrategy`를 설정한다. 특정 리스너만 다른 전략을 사용하려면, `@KafkaListener`의 `filter` 속성에 필터 빈 이름을 지정해 팩토리 기본 전략을 덮어쓴다.

```java
@KafkaListener(id = "filtered", topics = "topic", filter = "differentFilter")
public void listen(Thing thing) {
    // 필터를 통과한 메시지만 이 메서드에 전달된다.
}
```

## 구성 요소와 흐름

```mermaid
flowchart LR
    A[Kafka Consumer가 레코드를 가져옴] --> B[리스너 컨테이너]
    B --> C[FilteringMessageListenerAdapter]
    C --> D[RecordFilterStrategy.filter]
    D -->|false: 전달| E[MessageListener]
    D -->|true: 폐기| F[ackDiscarded 설정 확인]
    F -->|true이며 manual ack 리스너| G[discarded record acknowledge]
    F -->|그 외| H[리스너를 호출하지 않음]
```

record 리스너용 대표 구현체는 [`FilteringMessageListenerAdapter`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/FilteringMessageListenerAdapter.java)다. 이 어댑터는 `MessageListener`를 감싸며, 내부 `onMessage()`에서 먼저 `filter(record)`를 검사한다. 필터 결과가 `false`일 때만 감싼 리스너의 `onMessage()`를 호출한다.

```java
if (!filter(consumerRecord)) {
    this.delegate.onMessage(consumerRecord);
}
else {
    ackFilteredIfNecessary(acknowledgment);
}
```

위 코드는 [구현체의 `onMessage()` (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/FilteringMessageListenerAdapter.java) 흐름을 축약한 것이다. 실제 구현은 리스너의 `Acknowledgment`·`Consumer` 수신 여부에 맞는 `onMessage` 오버로드를 선택한다.

## 버린 레코드의 acknowledge

`ackDiscarded`는 폐기한 레코드를 어댑터가 acknowledge할지를 정한다. 기본값은 `false`다. `true`이고 리스너가 수동 acknowledge 형식이면, 어댑터가 `Acknowledgment#acknowledge()`를 호출한다.

<u>`ackDiscarded`는 폐기한 레코드를 이후에 다시 받을지에 영향을 줄 수 있으므로, 중복 판단이 맞을 때만 `true`로 설정한다.</u>

## Batch 리스너

batch 리스너에는 [`FilteringBatchMessageListenerAdapter`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/FilteringBatchMessageListenerAdapter.java)가 사용된다. `RecordFilterStrategy#filterBatch(List<ConsumerRecord<K, V>>)`가 전달할 목록을 반환하며, 모든 레코드를 제거할 때는 `null`이 아니라 빈 목록을 반환해야 한다.

`ignoreEmptyBatch()`의 기본값은 `false`다. 따라서 필터 결과가 빈 목록이어도 batch 리스너를 호출한다. `true`를 반환하면 필터 결과가 빈 목록일 때 리스너를 호출하지 않지만, 공식 문서에 따라 **브로커로의 commit은 계속 수행된다.**

```java
public class IgnoreEmptyBatchRecordFilterStrategy
        implements RecordFilterStrategy<String, String> {

    @Override
    public List<ConsumerRecord<String, String>> filterBatch(
            List<ConsumerRecord<String, String>> records) {
        return List.of();
    }

    @Override
    public boolean ignoreEmptyBatch() {
        return true;
    }
}
```

`@KafkaListener`의 파라미터가 `List<ConsumerRecord<?, ?>>`일 때만 batch filtering adapter가 적용된다. **`ConsumerRecords<?, ?>`를 받는 batch 리스너에서는 적용되지 않는다.** `ConsumerRecords`가 불변 객체이기 때문이다.

## 참고

- [Spring Kafka Reference: Filtering Messages](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/filtering.html)
- [RecordFilterStrategy 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/RecordFilterStrategy.java)
- [FilteringMessageListenerAdapter 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/FilteringMessageListenerAdapter.java)
- [FilteringBatchMessageListenerAdapter 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/FilteringBatchMessageListenerAdapter.java)
