# Seeking to a Specific Offset

상위 문서: [Using Spring for Apache Kafka](spring-kafka-using-spring)
공식 문서: [Seeking to a Specific Offset](https://docs.spring.io/spring-kafka/reference/kafka/seek.html)
기준 버전: Spring Kafka **4.1.1**

> **리스너가 담당 중인 파티션의 다음 읽기 위치를 지정한 offset으로 옮겨, 그 위치부터 메시지를 다시 읽거나 건너뛴다.**

## 사용 시점

이미 소비를 시작한 뒤, 특정 파티션을 다시 처리하거나 특정 시점 이후의 레코드부터 처리해야 할 때 사용한다. 예를 들어 compacted topic을 애플리케이션 시작마다 처음부터 다시 읽거나, idle 상태에서 마지막 처리 레코드를 한 건 되감는 경우다.

이는 컨테이너를 만들 때 최초 위치를 정하는 [Topic/Partition Initial Offset](spring-kafka-topic-partition-initial-offset)과 다르다. **이 기능은 할당된 파티션의 소비 위치를 실행 중에 바꾼다.** 따라서 seek는 offset을 커밋하는 기능이 아니며, 이후 어느 레코드부터 읽을지를 정한다.

## 공식 동작

리스너가 `ConsumerSeekAware`를 구현하면 컨테이너가 seek를 요청할 `ConsumerSeekCallback`을 제공한다.

```java
public interface ConsumerSeekAware {

    void registerSeekCallback(ConsumerSeekCallback callback);

    void onPartitionsAssigned(Map<TopicPartition, Long> assignments,
            ConsumerSeekCallback callback);

    void onPartitionsRevoked(Collection<TopicPartition> partitions);

    void onIdleContainer(Map<TopicPartition, Long> assignments,
            ConsumerSeekCallback callback);
}
```

인터페이스의 전체 선언과 기본 메서드는 [ConsumerSeekAware.java](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ConsumerSeekAware.java)에서 확인할 수 있다.

- `registerSeekCallback`: 컨테이너 시작 시와 파티션 재할당 시 호출된다. 초기화 이후 임의 시점에 seek하려면 이 callback을 보관한다.
- `onPartitionsAssigned`: group management에서 파티션이 할당될 때 호출된다. 할당 직후의 초기 위치를 바꾸는 데 사용한다. 이 메서드에서는 **매개변수로 받은 callback**을 사용해야 한다.
- `onPartitionsRevoked`: 컨테이너가 멈추거나 Kafka가 파티션을 회수할 때 호출된다. 해당 스레드 callback과 회수된 파티션의 연결을 제거한다.
- `onIdleContainer`: idle event가 켜져 있고 컨테이너가 idle 상태가 될 때 호출된다. idle 감지는 별도 설정이 필요하다.

`ConsumerSeekCallback`은 절대 offset, 시작·끝, 상대 위치, timestamp 기반 seek를 제공한다.

| 목적 | API | 의미 |
| --- | --- | --- |
| 정확한 위치로 이동 | `seek(topic, partition, offset)` | 지정한 절대 offset을 다음 fetch 위치로 삼는다. |
| 현재 위치로 계산 | `seek(topic, partition, offsetComputeFunction)` | Consumer의 현재 position(다음 fetch offset)을 입력으로 목표 offset을 계산한다. |
| 처음·끝으로 이동 | `seekToBeginning`, `seekToEnd` | 파티션의 시작 또는 끝으로 이동한다. |
| 기준 위치에서 이동 | `seekRelative(topic, partition, offset, toCurrent)` | `toCurrent=true`이면 현재 위치 기준, 아니면 양수는 시작·음수는 끝 기준이다. |
| 시간으로 이동 | `seekToTimestamp` | timestamp 이상인 첫 레코드의 offset으로 이동한다. |

여러 파티션을 같은 timestamp로 이동할 때는 `seekToTimestamp(Collection, timestamp)`을 사용한다. 컨테이너가 `offsetsForTimes`를 한 번 호출할 수 있어 더 효율적이다.

## 구성 요소와 흐름

```mermaid
flowchart LR
    A[Kafka가 파티션 할당] --> B[KafkaMessageListenerContainer]
    B --> C[ConsumerSeekAware.onPartitionsAssigned]
    C --> D[ConsumerSeekCallback]
    D --> E{호출 위치}
    E -->|할당 또는 idle callback 안| F[Kafka Consumer에 즉시 seek]
    E -->|그 밖의 시점| G[컨테이너 seek 큐]
    G --> H[대기 중인 offset commit 처리]
    H --> I[다음 poll 전 Consumer seek]
    F --> J[지정 위치부터 다음 fetch]
    I --> J
```

`onPartitionsAssigned`와 `onIdleContainer` 안에서 호출한 seek는 Consumer에 즉시 적용된다. 그 밖의 시점에 callback을 호출하면 컨테이너가 요청을 큐에 넣고, **대기 중인 offset commit을 처리한 후 다음 `poll()` 전에** Consumer에 적용한다. 어느 경우든 대상 파티션은 현재 해당 Consumer에 할당되어 있어야 한다.

## 예제: 할당될 때 처음부터 읽기

compacted topic의 현재 상태를 매번 처음부터 재구성하려면 할당된 모든 파티션을 시작 위치로 이동시킬 수 있다.

```java
class CompactedTopicListener implements ConsumerSeekAware {

    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> assignments,
            ConsumerSeekCallback callback) {

        callback.seekToBeginning(assignments.keySet());
    }

    @KafkaListener(id = "state-reader", topics = "account-state")
    void listen(String value) {
        // 현재 상태를 재구성한다.
    }
}
```

이 예제의 핵심은 `assignments.keySet()`처럼 **현재 할당된 파티션만** 대상으로 삼는 것이다. 재할당 뒤에는 이전 Consumer가 더 이상 그 파티션을 seek할 수 없다.

## 라이브러리 소스 확인

`ConsumerSeekAware`는 구현해야 할 계약이고, 컨테이너 내부의 실제 callback 구현체는 `KafkaMessageListenerContainer.ListenerConsumer`다. 이 내부 클래스는 `ConsumerSeekCallback`을 구현하며, 일반 시점의 `seek(...)` 요청을 `seeks` 큐에 `TopicPartitionOffset`으로 저장한다. [구현 코드](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L579-L648)

```java
@Override
public void seek(String topic, int partition, long offset) {
    this.seeks.add(new TopicPartitionOffset(topic, partition, offset));
}
```

컨테이너의 poll loop는 먼저 commit을 처리하고, seek 큐가 비어 있지 않으면 `processSeeks()`를 호출한 뒤 `poll()`을 수행한다. `processSeeks()`는 현재 할당 여부를 확인하고 최종적으로 Kafka Consumer의 `seek`, `seekToBeginning`, `seekToEnd` 또는 `offsetsForTimes`를 호출한다. [큐 처리 코드](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L1383-L1399) · [Consumer 호출 코드](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L3189-L3273)

할당·idle callback에서 즉시 Consumer를 조작하는 대표 구현체는 같은 컨테이너의 `InitialOrIdleSeekCallback`이다. 반대로 외부 호출이나 리스너 코드에서 재사용할 callback 추적이 필요하면 [AbstractConsumerSeekAware](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/AbstractConsumerSeekAware.java)가 `Thread`·`TopicPartition`별 callback 연결을 관리하고 `seekToBeginning()`, `seekToEnd()`, `seekToTimestamp()` 편의 메서드를 제공한다.

## 설정과 제약

- 같은 리스너 인스턴스를 여러 컨테이너에서 사용하거나 `ConcurrentMessageListenerContainer`를 쓰면 callback 하나를 공유하면 안 된다. `ThreadLocal` 또는 listener thread를 key로 하는 구조로 보관한다.
- `onPartitionsAssigned`에서 runtime callback을 사용하지 말고, 그 메서드 인자로 전달받은 callback을 사용한다.
- `onPartitionsRevoked`와 `unregisterSeekCallback`에서 저장한 상태를 정리한다. <u>회수된 파티션의 callback으로 seek를 요청하면 적용 대상이 아니다.</u>
- `seekRelative`에서 `toCurrent=false`이면 음수 offset은 끝에서, 양수 offset은 시작에서 계산한다. `toCurrent=true`이면 현재 Consumer position을 기준으로 되감기 또는 앞당기기한다.
- `seekToTimestamp`의 timestamp 탐색은 offset lookup을 수행한다. 여러 파티션에는 collection API가 적합하다.
- `AbstractConsumerSeekAware`를 상속한 동일 클래스의 여러 리스너는 seek 영향을 함께 받을 수 있다. consumer group을 골라야 하면 callback의 `getGroupId()`로 대상을 구분한다.

## 참고

- [공식 Reference: Seeking to a Specific Offset](https://docs.spring.io/spring-kafka/reference/kafka/seek.html)
- [ConsumerSeekAware 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ConsumerSeekAware.java)
- [KafkaMessageListenerContainer 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java)
