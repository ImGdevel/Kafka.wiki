# Using `KafkaTemplate` to Receive

상위 문서: [Receiving Messages](spring-kafka-receiving-messages)
공식 문서: [Using `KafkaTemplate` to Receive](https://docs.spring.io/spring-kafka/reference/4.1/kafka/receiving-messages/template-receive.html)
기준 버전: Spring Kafka **4.1.1**

> **`KafkaTemplate`은 알고 있는 토픽·파티션·offset의 레코드를 필요할 때 한 건씩 직접 조회한다.**

## 사용 시점

메시지를 계속 구독하고 처리하는 용도는 [메시지 리스너 컨테이너](spring-kafka-message-listener-containers)와 `@KafkaListener`가 맡는다. 반면 이 기능은 **이미 알아낸 특정 partition과 offset의 레코드를 조회**할 때 사용한다.

예를 들어 저장해 둔 Kafka 위치의 원본 레코드를 확인하거나, 사용자가 지정한 위치의 레코드를 조회하는 경우에 맞는다. 매 호출마다 Consumer를 만들고 닫으므로, <u>연속적인 메시지 소비에는 리스너 컨테이너를 사용한다.</u>

## 공식 동작

Spring Kafka 2.8부터 `KafkaTemplate`은 다음 네 `receive()` 메서드를 제공한다.

```java
ConsumerRecord<K, V> receive(String topic, int partition, long offset);

ConsumerRecord<K, V> receive(String topic, int partition, long offset,
        Duration pollTimeout);

ConsumerRecords<K, V> receive(Collection<TopicPartitionOffset> requested);

ConsumerRecords<K, V> receive(Collection<TopicPartitionOffset> requested,
        Duration pollTimeout);
```

- 단건 조회는 `ConsumerRecord` 또는 레코드가 없을 때 `null`을 반환한다.
- `pollTimeout`을 생략하면 기본값은 **5초**다.
- 여러 위치를 요청하는 메서드는 요청한 위치를 각각 조회한 뒤 `ConsumerRecords`로 모은다. 한 번의 `poll()`로 여러 위치를 가져오는 API가 아니다.
- 여러 위치 요청에 쓰는 `TopicPartitionOffset`은 **0 이상인 절대 offset만** 지원한다. `null` 또는 음수 offset은 허용되지 않는다.

## 구성 요소와 흐름

`KafkaTemplate`에 receive 전용 `ConsumerFactory`를 설정하면, 템플릿이 짧게 사용할 Consumer를 생성한다. 그 Consumer는 지정된 파티션만 직접 할당하고, 지정된 offset으로 이동한 후 `poll()`한다.

```mermaid
flowchart LR
    A[호출자]:::primary --> T[KafkaTemplate receive]:::accent
    F[ConsumerFactory]:::note --> T
    T --> C[새 Kafka Consumer]:::accent
    C --> P[지정 파티션 assign]:::note
    P --> S[지정 offset seek]:::note
    S --> R[poll 결과]:::primary
    R --> X[ConsumerRecord 또는 ConsumerRecords]:::primary
    X --> Z[Consumer close]:::note

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
```

이 방식은 consumer group의 파티션 배정을 기다리는 `subscribe()` 방식이 아니다. 템플릿이 `assign()`으로 요청한 파티션을 직접 지정하고 `seek()`으로 읽을 위치를 정한다. 따라서 호출 전에 토픽뿐 아니라 파티션과 offset도 알아야 한다.

## 설정과 제약

`KafkaTemplate`의 생성자에는 기본적으로 `ProducerFactory`를 넘긴다. `receive()`를 사용하려면 별도로 `ConsumerFactory`를 설정해야 한다.

```java
KafkaTemplate<String, String> template = new KafkaTemplate<>(producerFactory);
template.setConsumerFactory(consumerFactory);

ConsumerRecord<String, String> record =
        template.receive("orders", 0, 42L);
```

여러 위치를 조회할 때는 `TopicPartitionOffset`을 사용한다.

```java
ConsumerRecords<String, String> records = template.receive(List.of(
        new TopicPartitionOffset("orders", 0, 42L),
        new TopicPartitionOffset("orders", 1, 7L)));
```

**이 API는 offset을 커밋하거나 처리 상태를 관리하지 않는다.** 레코드를 특정 위치에서 읽어 반환할 뿐이다. 리스너 기반 수신의 offset 처리와 ack 방식은 [Manually Committing Offsets](spring-kafka-manually-committing-offsets)에서 다룬다.

## 라이브러리 소스 확인

공개 계약은 [`KafkaOperations`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaOperations.java#L216-L260)에 있고, 대표 구현체는 [`KafkaTemplate`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaTemplate.java#L751-L796)이다.

`KafkaTemplate.receive()`는 `ConsumerFactory`로 Consumer를 만들고 `try-with-resources`로 닫는다. 내부에서 `max.poll.records`를 `1`로 제한한 뒤, `assign()`, `seek()`, `poll()` 순서로 단일 레코드를 조회한다.

```java
consumer.assign(Collections.singletonList(topicPartition));
consumer.seek(topicPartition, offset);
ConsumerRecords<K, V> records = consumer.poll(pollTimeout);
if (records.count() == 1) {
    return records.iterator().next();
}
return null;
```

여러 위치 요청도 이 단건 조회 로직을 요청 수만큼 호출해 결과를 조립한다. 이 구현 때문에 다건 API여도 <u>각 요청 위치는 독립적으로 조회</u>된다.

## 참고

- [공식 Reference: Using `KafkaTemplate` to Receive](https://docs.spring.io/spring-kafka/reference/4.1/kafka/receiving-messages/template-receive.html)
- [`KafkaOperations` 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaOperations.java)
- [`KafkaTemplate` 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaTemplate.java)
