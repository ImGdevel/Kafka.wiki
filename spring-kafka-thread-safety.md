# Thread Safety

상위 문서: [Using Spring for Apache Kafka](spring-kafka-using-spring)
공식 문서: [Thread Safety](https://docs.spring.io/spring-kafka/reference/kafka/thread-safety.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄: 동시 리스너 컨테이너는 여러 consumer 스레드에서 같은 리스너 인스턴스를 호출하므로, 리스너는 상태를 공유하지 않거나 스레드 안전해야 한다.**

## 사용 시점

`concurrency`를 2 이상으로 설정해 하나의 리스너가 여러 Kafka consumer 스레드에서 동시에 호출될 수 있을 때 확인한다. 리스너가 외부 상태를 갖지 않는다면 별도 대책이 필요 없지만, 인스턴스 필드처럼 호출 사이에 공유되는 상태가 있다면 **경쟁 상태와 데이터 오염 위험**이 생긴다.

상태를 보호하려고 큰 범위의 동기화를 넣어야 한다면 concurrency로 얻으려던 병렬 처리 이점이 줄어든다. 이 경우 공식 문서는 상태를 없애거나, 아래의 스레드별 상태 분리 방법을 제시한다.

## 왜 같은 리스너가 여러 스레드에서 호출되는가

`ConcurrentMessageListenerContainer`는 `concurrency` 값만큼 `KafkaMessageListenerContainer`를 만든다. 각 자식 컨테이너에는 consumer 스레드가 있고, **하나의 리스너 인스턴스**를 모든 consumer 스레드가 호출한다. 다만 동일 partition 안의 메시지는 순서대로 처리된다.

```mermaid
flowchart LR
    C[ConcurrentMessageListenerContainer] --> K1[KafkaMessageListenerContainer 1]
    C --> K2[KafkaMessageListenerContainer 2]
    K1 --> T1[Consumer thread 1]
    K2 --> T2[Consumer thread 2]
    T1 --> L[같은 listener instance]
    T2 --> L
    L --> S[stateless 처리 또는 thread별 state]
```

이 다이어그램의 핵심은 consumer가 하나라는 뜻이 아니라, 여러 자식 컨테이너가 생성되어도 리스너 객체는 분리되지 않는다는 점이다.

## 공식 문서의 선택지

가장 권장되는 형태는 **stateless listener**다. 리스너가 인스턴스 필드에 메시지별 처리 상태를 저장하지 않으면, 여러 스레드가 같은 인스턴스를 호출해도 공유할 가변 상태가 없다.

리스너를 stateless로 만들 수 없을 때 공식 문서는 다음 세 방법을 제시한다.

| 방법 | 적용 방식 | 경계·주의점 |
| --- | --- | --- |
| prototype 리스너 | `concurrency=1`인 컨테이너를 `n`개 만들고, 각 컨테이너에 별도 prototype-scoped `MessageListener` 인스턴스를 제공 | **`@KafkaListener`에는 사용할 수 없다.** |
| `ThreadLocal<?>` | listener 인스턴스는 공유하되, 상태를 consumer 스레드마다 분리 | consumer 스레드가 종료될 때 `ThreadLocal.remove()`가 필요하다. |
| `SimpleThreadScope` 위임 | singleton listener가 thread-scoped bean에 처리를 위임 | 종료 시 scope의 bean을 직접 `remove()`하고 필요하면 `destroy()`해야 한다. |

`SimpleThreadScope`는 `DisposableBean` 같은 destruction interface를 가진 bean을 자동으로 파괴하지 않는다. 따라서 정리 과정에서 <u>`destroy()`를 직접 호출</u>해야 한다.

## 스레드 종료 시 상태 정리

Spring Kafka는 consumer 스레드가 끝날 때마다 `ConsumerStoppedEvent`를 발행한다. `ApplicationListener` 또는 `@EventListener`로 이 이벤트를 받으면 `ThreadLocal<?>`을 제거하거나 thread-scoped bean을 scope에서 제거할 수 있다.

```mermaid
flowchart LR
    CT[consumer thread 종료] --> E[ConsumerStoppedEvent 발행]
    E --> H[ApplicationListener 또는 @EventListener]
    H --> TL[ThreadLocal.remove]
    H --> SB[thread-scoped bean remove / destroy]
```

<u>애플리케이션 이벤트 multicaster가 호출 스레드를 유지해야 한다.</u> multicaster를 비동기 executor로 바꾸면 이벤트 핸들러가 consumer 스레드에서 실행되지 않아, 그 스레드의 `ThreadLocal` 및 thread scope 상태를 정리할 수 없다.

## 라이브러리 소스 확인

대표 구현체인 [`ConcurrentMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ConcurrentMessageListenerContainer.java)는 `concurrency`의 기본값을 `1`로 두고, 시작 시 반복문으로 자식 [`KafkaMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java)를 생성·시작한다.

```java
for (int i = 0; i < this.concurrency; i++) {
    KafkaMessageListenerContainer<K, V> container =
            constructContainer(containerProperties, topicPartitions, i);
    configureChildContainer(i, container);
    container.start();
    this.containers.add(container);
}
```

동일 구현체의 `setConcurrency(int)` Javadoc은 같은 partition의 메시지가 순차 처리된다고 명시한다. 따라서 이 문서의 thread-safety 문제는 **같은 partition 내부 순서의 문제가 아니라, 서로 다른 partition을 담당한 consumer 스레드가 하나의 리스너 상태를 공유하는 문제**다.

이벤트의 실제 타입은 [`ConsumerStoppedEvent`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/event/ConsumerStoppedEvent.java)이며, `KafkaMessageListenerContainer`는 consumer 종료 시 `ApplicationEventPublisher`로 이 이벤트를 발행한다. 이 구현이 스레드별 상태 정리 훅의 호출 주체다.

## Virtual Threads 주의사항

Virtual Threads와 concurrent message listener container를 함께 쓸 수는 있지만, 사용 중인 기반 라이브러리의 `synchronized` 기반 스레드 조정 때문에 주의가 필요하다. concurrency가 사용 가능한 platform thread 수보다 크면 virtual thread가 platform thread에 pinning되고 race condition이 발생할 가능성이 있다.

따라서 공식 문서는 관련 third-party 라이브러리가 virtual thread를 완전히 지원할 때까지 <u>컨테이너 `concurrency`를 platform thread 수 이하로 유지</u>하라고 권장한다.

## 참고

- [Thread Safety 공식 문서](https://docs.spring.io/spring-kafka/reference/kafka/thread-safety.html)
- [ConcurrentMessageListenerContainer 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ConcurrentMessageListenerContainer.java)
- [ConsumerStoppedEvent 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/event/ConsumerStoppedEvent.java)
