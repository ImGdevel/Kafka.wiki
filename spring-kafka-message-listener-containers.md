# Message Listener Containers

상위 문서: [Receiving Messages](spring-kafka-receiving-messages)
공식 문서: [Message Listener Containers](https://docs.spring.io/spring-kafka/reference/4.1/kafka/receiving-messages/message-listener-container.html)
기준 버전: Spring Kafka **4.1.1**

> **메시지 리스너 컨테이너는 Kafka Consumer로 레코드를 가져와, 등록된 메시지 리스너에 전달하고 수신 실행을 관리한다.**

## 사용 시점

`@KafkaListener` 또는 직접 등록한 `MessageListener`가 Kafka 레코드를 처리해야 할 때 사용한다. 컨테이너가 Consumer 생성, `poll()`, 파티션 할당, 리스너 호출, 시작·중지를 맡는다.

- 파티션 하나 이상을 한 소비 스레드에서 처리하면 `KafkaMessageListenerContainer`를 사용한다.
- 여러 Consumer를 만들어 병렬 수신해야 하면 `ConcurrentMessageListenerContainer`를 사용한다.
- <u>같은 파티션의 레코드는 순차 처리된다.</u> 따라서 `concurrency`는 파티션 내부 처리의 병렬성을 만들지 않는다.

## 구성 요소

Spring Kafka가 제공하는 `MessageListenerContainer` 구현체는 두 가지다.

| 구현체 | 역할 |
| --- | --- |
| [`KafkaMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java) | 단일 스레드에서 Consumer를 실행하고, 할당된 토픽 또는 파티션의 레코드를 리스너에 전달한다. |
| [`ConcurrentMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ConcurrentMessageListenerContainer.java) | 여러 `KafkaMessageListenerContainer`를 자식 컨테이너로 만들고, 다중 스레드 수신을 구성한다. |
| [`ContainerProperties`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ContainerProperties.java) | 구독 대상, 리스너, `pollTimeout`, 커밋 방식 등 컨테이너 동작을 전달한다. |

```mermaid
flowchart LR
    B[Kafka broker]:::primary --> C[Kafka Consumer]:::accent
    C --> K[KafkaMessageListenerContainer]:::accent
    K --> L[MessageListener]:::primary
    P[ContainerProperties]:::note --> K
    M[ConcurrentMessageListenerContainer]:::note --> K

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
```

`@KafkaListener` 방식에서는 리스너 컨테이너 팩토리가 컨테이너를 만들고, 리스너 메서드를 어댑터로 등록한다. 컨테이너가 호출하는 것은 `MessageListener` 계열의 계약이며, 애너테이션 메서드를 직접 호출하는 구조가 아니다. 리스너 계약과 어댑터는 [Message Listeners](spring-kafka-message-listeners)에서 다룬다.

## 단일 컨테이너

`KafkaMessageListenerContainer`는 `ConsumerFactory`와 `ContainerProperties`로 생성한다.

```java
ContainerProperties properties = new ContainerProperties("orders");
properties.setMessageListener((MessageListener<String, String>) record -> {
    // record 처리
});

KafkaMessageListenerContainer<String, String> container =
        new KafkaMessageListenerContainer<>(consumerFactory, properties);
```

`ContainerProperties`로 수신 대상을 세 가지 방식 중 하나로 지정한다.

| 생성 방식 | Consumer 동작 | 초기 위치 |
| --- | --- | --- |
| `new ContainerProperties("orders")` | `subscribe()`로 토픽을 구독하고, `group.id`에 따라 Kafka가 파티션을 배정한다. | Consumer 설정을 따른다. |
| `new ContainerProperties(Pattern.compile("orders-.*"))` | 정규식과 일치하는 토픽을 구독한다. | Consumer 설정을 따른다. |
| `new ContainerProperties(topicPartitionOffsets)` | `assign()`으로 특정 파티션을 직접 할당한다. | `TopicPartitionOffset`의 초기 offset을 적용할 수 있다. |

직접 할당에서 양수 offset은 기본적으로 절대 위치이고, 음수 offset은 파티션 마지막 offset을 기준으로 한 상대 위치다. `TopicPartitionOffset`의 상대 위치 옵션을 사용하면 두 값 모두 현재 Consumer 위치를 기준으로 계산한다. 이 초기 위치는 컨테이너 시작 시 적용된다.

## 동시성·파티션 배정

`ConcurrentMessageListenerContainer`의 `setConcurrency(n)`은 자식 `KafkaMessageListenerContainer`를 `n`개 만든다. 각 자식 컨테이너는 별도 Consumer와 스레드에서 실행된다.

```java
ConcurrentMessageListenerContainer<String, String> container =
        new ConcurrentMessageListenerContainer<>(consumerFactory, properties);
container.setConcurrency(3);
```

```mermaid
flowchart LR
    T[토픽 파티션]:::primary --> C[ConcurrentMessageListenerContainer]:::accent
    C --> K0[자식 컨테이너 0<br />Consumer 0]:::primary
    C --> K1[자식 컨테이너 1<br />Consumer 1]:::primary
    C --> K2[자식 컨테이너 2<br />Consumer 2]:::primary
    K0 --> L0[리스너 호출]:::note
    K1 --> L1[리스너 호출]:::note
    K2 --> L2[리스너 호출]:::note

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
```

- 토픽 또는 패턴 구독이면 Kafka consumer group의 파티션 할당기가 자식 Consumer에 파티션을 배정한다.
- 여러 토픽을 구독할 때 기본 `RangeAssignor`는 기대보다 적은 Consumer만 활성화할 수 있다. 예를 들어 5개 파티션인 토픽 3개와 `concurrency=15` 조합에서는 5개 Consumer만 각 토픽의 같은 번호 파티션을 받아 나머지가 idle일 수 있다. 이 분포가 필요하지 않다면 `partition.assignment.strategy`에 `RoundRobinAssignor`를 설정한다.
- `TopicPartitionOffset`으로 직접 할당하면 Spring Kafka가 자식 컨테이너에 파티션을 나눠 준다. 파티션 수보다 큰 동시성은 파티션 수로 낮춰진다.
- `client.id`를 설정하면 자식 Consumer의 ID에 `-n` 접미사가 붙어 JMX MBean 이름을 구분한다.
- 동시성이 2 이상이고 static membership을 사용하면 `group.instance.id`에도 `-n` 접미사가 붙는다. `session.timeout.ms`를 함께 조정하면 애플리케이션 재시작 때의 리밸런스를 줄이는 데 사용할 수 있다.
- `metrics()`는 자식 Consumer의 metrics를 `client-id`별로 모아 반환한다.

## 인터셉터

`RecordInterceptor`는 리스너 호출 전에 레코드를 검사하거나 변경한다. `null`을 반환하면 해당 레코드의 리스너는 호출되지 않는다. Batch 리스너에는 `BatchInterceptor`를 사용한다.

**인터셉터에서 Consumer의 위치나 커밋된 offset에 영향을 주는 메서드를 호출하면 안 된다.** 컨테이너가 이 상태를 관리한다. 레코드를 새 객체로 바꾸더라도 topic, partition, offset은 유지해야 한다. 바꾸면 레코드 유실처럼 예상하지 못한 결과가 생길 수 있다.

여러 인터셉터는 `CompositeRecordInterceptor` 또는 `CompositeBatchInterceptor`로 묶는다. 트랜잭션을 사용할 때 인터셉터는 기본적으로 트랜잭션 시작 전 호출된다. `interceptBeforeTx=false`로 설정하면 트랜잭션 시작 후 호출된다.

## 시작·중지와 오류

컨테이너는 `SmartLifecycle`을 구현한다. `autoStartup`의 기본값은 `true`이고, 기본 시작 phase는 `Integer.MAX_VALUE - 100`이다. 리스너가 전달한 데이터를 받는 다른 `SmartLifecycle` 컴포넌트는 컨테이너보다 이른 phase에서 시작해야 한다.

- `missingTopicsFatal=true`: 지정한 토픽이 브로커에 없으면 컨테이너가 시작하지 않는다. 정규식 토픽 구독에는 적용되지 않는다. 기본값은 `false`다.
- `authExceptionRetryInterval` 미설정: `AuthenticationException` 또는 `AuthorizationException`은 치명적 오류로 취급되어 컨테이너가 중지된다.
- `authExceptionRetryInterval` 설정: 인증·인가 오류 뒤에 수신을 재시도하므로, 권한이나 자격 증명이 수정된 뒤 회복할 수 있다.

## 라이브러리 소스 확인

`ConcurrentMessageListenerContainer`은 시작할 때 `concurrency` 횟수만큼 자식 컨테이너를 생성하고 시작한다. 직접 파티션이 설정된 경우에는 자식별 파티션 부분 집합을 만들어 전달한다. [구현 코드](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ConcurrentMessageListenerContainer.java#L227-L319)에서 이 생성·분배 흐름을 확인할 수 있다.

```java
for (int i = 0; i < this.concurrency; i++) {
    KafkaMessageListenerContainer<K, V> container =
            constructContainer(containerProperties, topicPartitions, i);
    configureChildContainer(i, container);
    container.start();
    this.containers.add(container);
}
```

자식인 `KafkaMessageListenerContainer`는 `ListenerConsumer` 내부에서 등록된 `GenericMessageListener`를 `MessageListener` 또는 `BatchMessageListener`로 판별해 보관한다. 이후 poll 결과를 이 리스너에 전달한다. [리스너 판별 코드](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L857-L896)와 [컨테이너 선언](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L176-L242)을 함께 본다.

## 참고

- [공식 Reference: Message Listener Containers](https://docs.spring.io/spring-kafka/reference/4.1/kafka/receiving-messages/message-listener-container.html)
- [ContainerProperties Javadoc](https://docs.spring.io/spring-kafka/docs/4.1.1/api/org/springframework/kafka/listener/ContainerProperties.html)
- [ConcurrentMessageListenerContainer 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ConcurrentMessageListenerContainer.java)
