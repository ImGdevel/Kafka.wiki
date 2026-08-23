# Rebalancing Listeners

상위 문서: [Receiving Messages](spring-kafka-receiving-messages)
공식 문서: [Rebalancing Listeners](https://docs.spring.io/spring-kafka/reference/4.1/kafka/receiving-messages/rebalance-listeners.html)
기준 버전: Spring Kafka **4.1.1**

> **리밸런싱 리스너는 Consumer Group의 파티션 소유권이 바뀌는 순간에 호출되어, 이전 소유자의 상태를 정리하고 새 소유자의 시작 위치를 조정한다.**

## 사용 시점

Consumer Group의 구성원이 추가·제거되거나 구독 토픽의 파티션 구성이 바뀌면 Kafka는 파티션을 다시 배정한다. 이때 다음처럼 <u>파티션 소유권 변경 시점에 해야 할 작업</u>이 있을 때 리밸런싱 리스너를 등록한다.

- 커밋할 대기 ack를 먼저 반영해야 한다.
- offset을 Kafka 외부 저장소에도 보관해야 한다.
- 새로 받은 파티션을 외부에 보관한 위치부터 읽도록 `seek()`해야 한다.

단순히 Kafka에 offset만 커밋하고 기본 위치에서 계속 소비한다면 별도 리스너가 필요하지 않다. 등록하지 않으면 컨테이너는 리밸런스 이벤트를 `INFO` 레벨로 기록하는 기본 리스너를 사용한다.

## 구성과 흐름

`ContainerProperties.consumerRebalanceListener`에 Kafka client의 `ConsumerRebalanceListener` 구현을 설정한다. Spring Kafka는 Consumer 접근이 필요한 경우를 위해 이를 확장한 `ConsumerAwareRebalanceListener`를 제공한다.

```mermaid
flowchart LR
    G[Consumer Group 변경]:::primary --> R[Kafka 리밸런스]:::accent
    R --> V[기존 파티션 회수]:::primary
    V --> B[회수 전 콜백]:::note
    B --> C[대기 offset 커밋]:::accent
    C --> A[회수 후 콜백]:::note
    R --> N[새 파티션 할당]:::primary
    N --> S[할당 콜백 <br /> 위치 조정 가능]:::note

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
```

`ConsumerAwareRebalanceListener`은 Consumer와 파티션 목록을 함께 전달한다. 기본 구현은 모든 콜백이 no-op이므로 필요한 메서드만 재정의할 수 있다.

| 콜백 | 컨테이너가 호출하는 시점 | 용도 |
| --- | --- | --- |
| `onPartitionsRevokedBeforeCommit` | 파티션 회수 직후, 대기 offset 커밋 전 | 수동 ack를 추가한다. |
| `onPartitionsRevokedAfterCommit` | 컨테이너가 대기 offset을 커밋한 뒤 | 외부 저장소에 Consumer 위치를 기록한다. |
| `onPartitionsAssigned` | 새 파티션이 할당된 뒤 | 외부에 보관한 offset으로 `seek()`한다. |
| `onPartitionsLost` | Consumer가 파티션 유실을 통보한 경우 | 보유 상태를 정리한다. |

## 등록 예시

아래는 외부 offset 저장소를 쓰는 경우의 형태다. 회수 후 콜백에서 Consumer 위치를 저장하고, 할당 콜백에서 저장소의 offset으로 위치를 정한다. 외부 저장소가 보관하는 값이 **처리한 마지막 offset인지, 다음에 읽을 offset인지**에 따라 `seek()`에 전달할 값을 맞춰야 한다.

```java
ContainerProperties properties = new ContainerProperties("orders");

properties.setConsumerRebalanceListener(new ConsumerAwareRebalanceListener() {

    @Override
    public void onPartitionsRevokedBeforeCommit(
            Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        // 수동 ack 사용 시, 아직 반영하지 않은 ack를 처리한다.
    }

    @Override
    public void onPartitionsRevokedAfterCommit(
            Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        for (TopicPartition partition : partitions) {
            offsetStore.save(partition, consumer.position(partition));
        }
    }

    @Override
    public void onPartitionsAssigned(
            Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        for (TopicPartition partition : partitions) {
            consumer.seek(partition, offsetStore.load(partition));
        }
    }
});
```

`ConsumerRebalanceListener`만 구현해도 등록할 수 있다. 그러나 Consumer를 받아 `position()`이나 `seek()`를 호출해야 한다면 `ConsumerAwareRebalanceListener`를 사용한다.

## Lost 파티션 제약

`onPartitionsLost()`에서는 **`onPartitionsRevoked()`를 호출하면 안 된다.** 컨테이너는 사용자 리스너의 `onPartitionsLost()`를 호출한 후, 자체 `onPartitionsRevoked()` 처리도 수행한다. `ConsumerRebalanceListener`의 기본 `onPartitionsLost()`는 `onPartitionsRevoked()`를 호출하므로, 이 인터페이스를 직접 구현하면 `onPartitionsLost()`를 재정의해야 한다. 그렇지 않으면 회수 처리와 offset 커밋이 두 번 실행될 수 있다.

`ConsumerAwareRebalanceListener`의 Consumer 인자 버전 `onPartitionsLost(consumer, partitions)`은 기본적으로 인자 없는 `onPartitionsLost(partitions)`에 위임하며, 그 기본 구현은 아무 작업도 하지 않는다.

## Kafka 4.0 Consumer Rebalance Protocol

Spring Kafka 4.1.1은 Kafka 4.0의 server-driven incremental assignment를 지원한다. Spring Boot에서는 아래 속성으로 활성화한다.

```properties
spring.kafka.consumer.properties.group.protocol=consumer
```

Spring Boot를 쓰지 않으면 Consumer 설정의 `group.protocol`에 `consumer`를 넣는다.

```java
Map<String, Object> props = new HashMap<>();
props.put("group.protocol", "consumer");
ConsumerFactory<String, String> factory = new DefaultKafkaConsumerFactory<>(props);
```

이 프로토콜에서는 파티션을 조금씩 배정하므로 `onPartitionsAssigned()`가 여러 번 호출될 수 있다. <u>한 번만 전체 파티션이 전달된다고 가정하면 안 된다.</u> 또한 server-side assignment를 사용하므로 client-side custom assignor인 `partition.assignment.strategy`는 무시되고, 설정되어 있으면 경고가 기록된다. custom assignor가 필요하면 기본값인 `group.protocol=classic`을 사용한다.

## 라이브러리 소스 확인

공개 계약인 [`ConsumerAwareRebalanceListener`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ConsumerAwareRebalanceListener.java)는 `ConsumerRebalanceListener`를 확장한다. 컨테이너의 실제 호출 구현체는 [`KafkaMessageListenerContainer.ListenerConsumerRebalanceListener`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L4626-L4803)다.

파티션 회수에서는 사용자 콜백, commit, 회수 후 콜백 순서로 실행한다.

```java
this.consumerAwareListener.onPartitionsRevokedBeforeCommit(
        ListenerConsumer.this.consumer, partitions);
checkRebalanceCommits();
commitPendingAcks();
this.consumerAwareListener.onPartitionsRevokedAfterCommit(
        ListenerConsumer.this.consumer, partitions);
```

파티션 유실에서는 사용자 `onPartitionsLost()`를 실행한 뒤 컨테이너의 회수 처리를 재사용한다.

```java
this.consumerAwareListener.onPartitionsLost(ListenerConsumer.this.consumer, partitions);
onPartitionsRevoked(partitions);
```

## 참고

- [공식 Reference: Rebalancing Listeners](https://docs.spring.io/spring-kafka/reference/4.1/kafka/receiving-messages/rebalance-listeners.html)
- [ConsumerAwareRebalanceListener 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ConsumerAwareRebalanceListener.java)
- [KafkaMessageListenerContainer 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java)
