# Topic/Partition Initial Offset

상위 문서: [Using Spring for Apache Kafka](spring-kafka-using-spring)
공식 문서: [Topic/Partition Initial Offset](https://docs.spring.io/spring-kafka/reference/4.1/kafka/topic/partition-initial-offset.html)
기준 버전: Spring Kafka **4.1.1**

> **초기 offset은 컨테이너가 수신을 시작할 때, 각 파티션에서 첫 번째로 읽을 위치를 정한다.**

## 사용 시점

특정 파티션을 애플리케이션이 직접 맡고, 시작할 때 정해진 위치부터 읽어야 할 때 사용한다. 예를 들어 과거 데이터부터 다시 읽는 전용 컨테이너, 파티션 끝에서 최근 N개를 읽는 처리처럼 **시작 위치를 명시적으로 정해야 하는** 경우다.

Consumer group이 파티션을 배정하는 일반 구독에서는 `TopicPartitionOffset`으로 초기 위치를 정하지 않는다. 새 `group.id`는 `auto.offset.reset`(`earliest` 또는 `latest`)을 따르고, 기존 `group.id`는 그 그룹이 커밋한 현재 offset부터 시작한다. 이 경우 시작 직후나 그 뒤에 위치를 바꾸려면 [Seeking to a Specific Offset](spring-kafka-seeking-specific-offset)을 사용한다.

## 공식 동작

공식 문서는 초기 위치를 정하는 경우를 다음처럼 구분한다.

| 파티션을 얻는 방식 | 시작 위치의 기준 |
| --- | --- |
| 직접 할당 | `TopicPartitionOffset`에 지정한 offset 또는 seek 위치 |
| group 관리 + 새 `group.id` | Consumer의 `auto.offset.reset` |
| group 관리 + 기존 `group.id` | 해당 group이 보관한 현재 offset |

직접 할당은 `ContainerProperties`에 `TopicPartitionOffset`을 넣어 구성한다. 이 방식은 Kafka Consumer의 `assign()`을 사용한다. 반대로 토픽 이름이나 패턴을 넣으면 `subscribe()`를 사용하고 Kafka가 group에 파티션을 배정한다.

```java
ContainerProperties properties = new ContainerProperties(
        new TopicPartitionOffset("orders", 0, 100L),
        new TopicPartitionOffset("orders", 1, -10L));
```

위 설정에서 기본 의미는 다음과 같다.

| `offset` 값 | 기본 의미 |
| --- | --- |
| `null` | 초기 위치를 변경하지 않는다. |
| `0` 이상 | 파티션 안의 절대 offset으로 seek한다. |
| 음수 | 파티션의 현재 끝 offset에 더한 위치로 seek한다. `-10`이면 끝에서 10만큼 앞이다. |

`new TopicPartitionOffset(topic, partition, offset, true)`의 네 번째 인자가 `true`이면, 양수와 음수 모두 **현재 Consumer 위치를 기준으로** 계산한다. 이 계산과 seek는 <u>컨테이너를 시작할 때</u> 적용된다.

`SeekPosition`도 지정할 수 있다. `BEGINNING`은 처음으로, `END`는 끝으로, `TIMESTAMP`는 주어진 timestamp 이상인 첫 레코드 위치로 이동한다. timestamp에 해당하는 레코드가 없으면 끝으로 이동한다.

```java
ContainerProperties properties = new ContainerProperties(
        new TopicPartitionOffset("orders", 0, TopicPartitionOffset.SeekPosition.BEGINNING),
        new TopicPartitionOffset("orders", 1, TopicPartitionOffset.SeekPosition.END),
        new TopicPartitionOffset("orders", 2, 1_700_000_000_000L,
                TopicPartitionOffset.SeekPosition.TIMESTAMP));
```

## 구성 요소와 흐름

```mermaid
flowchart LR
    P[ContainerProperties<br/>TopicPartitionOffset]:::primary --> C[KafkaMessageListenerContainer]:::accent
    C --> A[Consumer assign<br/>명시한 파티션]:::accent
    A --> S[초기 seek 적용<br/>container start]:::primary
    S --> R[Consumer poll]:::accent
    R --> L[MessageListener 호출]:::primary

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
```

**초기 offset은 커밋된 offset을 변경하는 설정이 아니라, 해당 컨테이너가 시작할 때 Consumer 위치를 seek하는 설정이다.** 이후 커밋 시점과 방식은 컨테이너의 ack mode 및 Consumer 설정이 결정한다.

## 라이브러리 소스 확인

[`TopicPartitionOffset`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/TopicPartitionOffset.java)는 topic, partition, 선택적 offset, `relativeToCurrent`, `SeekPosition`을 담는 설정 객체다. 구현체가 따로 없는 값 객체이며, 컨테이너가 이를 읽어 초기 seek를 수행한다.

[`KafkaMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L1459-L1472)의 `ListenerConsumer.initialize()`는 Consumer를 설정한 뒤 `initPartitionsIfNeeded()`를 호출한다. 직접 할당의 경우 컨테이너 생성 중 다음처럼 `TopicPartitionOffset`을 `OffsetMetadata`로 바꾸고 Consumer에 파티션을 할당한다.

```java
this.definedPartitions.put(topicPartition.getTopicPartition(),
        new OffsetMetadata(topicPartition.getOffset(), topicPartition.isRelativeToCurrent(),
                topicPartition.getPosition()));
subscribingConsumer.assign(new ArrayList<>(this.definedPartitions.keySet()));
```

그 다음 [`initPartitionsIfNeeded()`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L3483-L3523)가 `BEGINNING`, `END`, `TIMESTAMP`, 숫자 offset을 분류한다. [`doInitialSeeks()`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L3525-L3559)가 각각 `seekToBeginning()`, `seekToEnd()`, `offsetsForTimes()` 또는 `seek()`를 호출한다.

```mermaid
flowchart TD
    T[TopicPartitionOffset]:::primary --> M[OffsetMetadata]:::note
    M --> I[initPartitionsIfNeeded]:::accent
    I --> B[BEGINNING: seekToBeginning]:::primary
    I --> E[END: seekToEnd]:::primary
    I --> TS[TIMESTAMP: offsetsForTimes]:::primary
    I --> O[숫자 offset: seek]:::primary

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
```

## 제약과 구분

- `TopicPartitionOffset`의 초기 위치는 **명시적 파티션 할당에서만** 지원된다. 토픽 구독으로 파티션을 자동 할당받는 경우에는 초기화 시점에 `ConsumerRebalanceListener` 또는 `ConsumerSeekAware`를 사용해 위치를 바꿀 수 있다.
- 직접 할당은 consumer group의 동적 파티션 분배를 받지 않는다. 지정한 파티션 집합을 이 컨테이너가 계속 담당해야 할 때 선택한다.
- offset이 잘못된 범위이거나 토픽의 보존 정책으로 과거 레코드가 사라졌다면, 읽을 수 있는 데이터 범위는 Kafka broker 상태에 의해 제한된다.

## 참고

- [공식 Reference: Topic/Partition Initial Offset](https://docs.spring.io/spring-kafka/reference/4.1/kafka/topic/partition-initial-offset.html)
- [공식 Reference: Message Listener Containers](https://docs.spring.io/spring-kafka/reference/4.1/kafka/receiving-messages/message-listener-container.html)
- [TopicPartitionOffset 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/TopicPartitionOffset.java)
