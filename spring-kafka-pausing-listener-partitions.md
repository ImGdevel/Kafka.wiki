# Pausing and Resuming Partitions on Listener Containers

상위 문서: [Using Spring for Apache Kafka](spring-kafka-using-spring)
공식 문서: [Pausing and Resuming Partitions on Listener Containers](https://docs.spring.io/spring-kafka/reference/kafka/pause-resume-partitions.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄: 리스너 컨테이너는 자신에게 할당된 특정 Kafka 파티션만 잠시 읽지 않게 하고, 나머지 파티션의 메시지 처리는 계속한다.**

## 사용 시점

하나의 컨테이너가 여러 파티션을 소비하는데, 그중 **특정 파티션의 소비만** 잠시 멈춰야 할 때 사용한다. 예를 들어 파티션별로 순서가 중요한 후속 처리가 준비될 때까지 해당 파티션만 멈추고, 다른 파티션의 처리량은 유지할 수 있다.

컨테이너 전체를 멈추려면 [Pausing and Resuming Listener Containers](spring-kafka-pausing-listener-containers)의 `pause()`/`resume()`을 사용한다. 이 기능은 컨테이너를 중지하거나 파티션 할당을 반납하는 기능이 아니라, <u>현재 Consumer에 할당된 파티션 하나의 소비를 제어하는 기능</u>이다.

## 공식 동작

Spring Kafka 2.7부터 `MessageListenerContainer`에서 다음 API를 제공한다.

```java
void pausePartition(TopicPartition topicPartition);

void resumePartition(TopicPartition topicPartition);

boolean isPartitionPauseRequested(TopicPartition topicPartition);

boolean isPartitionPaused(TopicPartition topicPartition);
```

- `pausePartition(topicPartition)`: 지정 파티션의 pause를 요청한다. 실제 pause는 Consumer thread가 **다음 `poll()` 전에** 적용한다.
- `resumePartition(topicPartition)`: 지정 파티션의 resume을 요청한다. 실제 resume은 Consumer thread가 **`poll()` 뒤** 적용한다.
- `isPartitionPauseRequested(...)`: pause 요청이 기록됐는지를 나타낸다. 요청 직후에는 아직 Consumer가 실제 pause하지 않았을 수 있다.
- `isPartitionPaused(...)`: 지정 파티션이 실제로 pause됐을 때만 `true`다.

따라서 두 상태를 구분해야 한다. `pausePartition()`의 반환 직후에는 “요청됨”일 뿐이고, **실제 Consumer pause 여부는 `isPartitionPaused()` 또는 pause 이벤트로 확인**한다.

## 구성 요소와 흐름

```mermaid
flowchart LR
    A[관리 코드] --> B[pausePartition TopicPartition]
    B --> C[pause 요청 집합]
    C --> D[Consumer thread의 poll 직전]
    D --> E[할당된 대상 파티션 확인]
    E --> F[Kafka Consumer가 대상 파티션 pause]
    F --> G[ConsumerPartitionPausedEvent]
    F --> H[다른 파티션은 계속 poll 및 전달]
    A --> I[resumePartition TopicPartition]
    I --> J[pause 요청 제거]
    J --> K[poll 뒤 대상 파티션 resume]
    K --> L[ConsumerPartitionResumedEvent]
    L --> M[대상 파티션의 전달 재개]
```

`TopicPartition`은 토픽 이름과 파티션 번호의 쌍이다. 컨테이너에 실제로 할당된 대상만 Consumer API로 전달되므로, 이 API는 **파티션의 소유권을 바꾸지 않는다.**

## 이벤트

실제 pause와 resume이 적용되면 각각 `ConsumerPartitionPausedEvent`, `ConsumerPartitionResumedEvent`가 발행된다. 두 이벤트의 `source`는 컨테이너이며, 이벤트에는 원인이 된 `TopicPartition` 하나가 담긴다.

이벤트는 요청을 보냈다는 알림이 아니라 실제 Consumer 동작 뒤에 발행된다. 따라서 특정 파티션이 멈췄거나 재개됐음을 관찰할 때 적합하다.

## 라이브러리 소스 확인

[`MessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/MessageListenerContainer.java)는 네 API를 **thread-safe 요청**으로 정의한다. 대표 구현체는 [`KafkaMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java)이며, 요청 상태는 부모 [`AbstractMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/AbstractMessageListenerContainer.java)의 `pauseRequestedPartitions` 집합에 저장된다.

```java
@Override
public void pausePartition(TopicPartition topicPartition) {
    this.pauseRequestedPartitions.add(topicPartition);
}

@Override
public void resumePartition(TopicPartition topicPartition) {
    this.pauseRequestedPartitions.remove(topicPartition);
}
```

실제 구현체인 `KafkaMessageListenerContainer.ListenerConsumer`가 poll loop에서 `pausePartitionsIfNecessary()`를 호출한다. 이 메서드는 **할당된 파티션** 중 요청됐고 아직 Consumer에 pause되지 않은 파티션만 골라 `consumer.pause(...)`를 호출한 뒤 이벤트를 발행한다.

```java
List<TopicPartition> partitionsToPause = partitions.stream()
        .filter(tp -> isPartitionPauseRequested(tp)
                && !pausedConsumerPartitions.contains(tp))
        .toList();
this.consumer.pause(partitionsToPause);
this.pausedPartitions.addAll(partitionsToPause);
```

resume은 같은 `ListenerConsumer`가 pause 요청이 사라진, 실제로 pause된 할당 파티션을 골라 `consumer.resume(...)`으로 처리한다. 호출 관계는 `MessageListenerContainer` → `KafkaMessageListenerContainer` → `ListenerConsumer` → Kafka `Consumer`다. 즉 관리 코드가 Kafka Consumer를 직접 만지는 것이 아니라, **Consumer thread가 요청을 반영한다.**

동시성 컨테이너의 대표 구현체인 [`ConcurrentMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ConcurrentMessageListenerContainer.java)는 자식 `KafkaMessageListenerContainer` 중 해당 파티션을 할당받은 컨테이너에만 `pausePartition()` 또는 `resumePartition()`을 위임한다.

## 참고

- [Spring Kafka Reference — Pausing and Resuming Partitions on Listener Containers](https://docs.spring.io/spring-kafka/reference/kafka/pause-resume-partitions.html)
- [MessageListenerContainer 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/MessageListenerContainer.java)
- [AbstractMessageListenerContainer 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/AbstractMessageListenerContainer.java)
- [KafkaMessageListenerContainer 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java)
- [ConcurrentMessageListenerContainer 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ConcurrentMessageListenerContainer.java)
