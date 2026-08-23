# Pausing and Resuming Listener Containers

상위 문서: [Using Spring for Apache Kafka](spring-kafka-using-spring)
공식 문서: [Pausing and Resuming Listener Containers](https://docs.spring.io/spring-kafka/reference/kafka/pause-resume.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄: 리스너 컨테이너를 pause하면 Consumer는 group membership을 유지하기 위해 계속 poll하지만 레코드를 리스너로 전달하지 않고, resume하면 다시 전달한다.**

## 사용 시점

일시적으로 메시지 처리를 멈추되 Consumer group에서 빠지거나 rebalance가 일어나는 것은 피하고 싶을 때 사용한다. 예를 들어 외부 의존 서비스의 계획된 작업 동안 소비만 잠시 멈춘 뒤, 같은 컨테이너가 다시 처리를 이어가게 할 수 있다.

이는 컨테이너를 `stop()`하는 기능과 다르다. `stop()`은 Consumer를 닫고 group 참여를 끝내지만, `pause()`는 Consumer가 계속 `poll()`하여 group membership을 유지한다. <u>특정 파티션만 멈춰야 한다면 다음 주제인 `pausePartition()`/`resumePartition()`을 사용한다.</u>

## 공식 동작

`MessageListenerContainer`는 컨테이너 전체에 적용되는 다음 API를 제공한다.

```java
void pause();

void resume();

boolean isPauseRequested();

boolean isContainerPaused();
```

- `pause()` 요청은 **다음 `poll()` 직전** 적용된다.
- `resume()` 요청은 **현재 `poll()`이 반환한 뒤** 적용된다.
- pause 상태에서도 Consumer는 계속 `poll()`한다. 따라서 group management를 쓸 때 rebalance를 피하면서도 새 레코드는 가져오지 않는다.
- `isPauseRequested()`는 pause가 요청됐는지만 나타낸다. 실제 Consumer가 아직 pause되지 않았을 수 있다.
- `isContainerPaused()`는 컨테이너의 모든 Consumer가 실제로 pause된 경우에만 `true`다.

공식 Reference에는 마지막 상태 확인을 `isConsumerPaused()`라고 표현한 부분이 있다. 4.1.1의 외부 컨테이너 API는 `isContainerPaused()`이며, 실제 단일 Consumer의 pause 상태 확인은 `KafkaMessageListenerContainer` 내부 `ListenerConsumer.isConsumerPaused()`가 담당한다.

```mermaid
flowchart LR
    R[관리 코드] --> P[container.pause 요청]
    P --> F[paused 요청 상태]
    F --> N[Consumer thread의 다음 poll 직전]
    N --> K[KafkaConsumer.pause 할당 파티션]
    K --> E[ConsumerPausedEvent]
    K --> Q[poll 계속 수행]
    Q --> X[레코드 미전달]
    R --> U[container.resume 요청]
    U --> A[현재 poll 반환 뒤]
    A --> S[KafkaConsumer.resume]
    S --> RE[ConsumerResumedEvent]
    RE --> L[리스너로 레코드 전달 재개]
```

## `pauseImmediate`의 처리 경계

기본값인 `pauseImmediate=false`에서는 **이전 `poll()`이 반환한 레코드를 모두 리스너가 처리한 뒤** pause한다. `ContainerProperties.pauseImmediate=true`로 설정하면 현재 레코드 처리가 끝난 직후 pause하며, 아직 처리하지 않은 같은 poll의 레코드는 보관했다가 resume 뒤 전달한다.

따라서 `pauseImmediate`는 실행 중인 리스너 메서드를 중단시키지 않는다. 둘 다 현재 처리 중인 record는 끝까지 처리한다는 점을 기준으로 선택해야 한다.

## 컨테이너 조회와 제어

`@KafkaListener`가 만든 컨테이너는 `KafkaListenerEndpointRegistry`에서 listener id로 찾을 수 있다. 아래는 공식 문서의 제어 방식이다.

```java
@KafkaListener(id = "pause.resume", topics = "pause.resume.topic")
void listen(String value) {
    // 레코드 처리
}

// 다른 Spring 관리 코드에서 수행
MessageListenerContainer container = registry.getListenerContainer("pause.resume");
container.pause();
// ...
container.resume();
```

여기서 `@KafkaListener` 메서드는 메시지를 처리할 뿐 pause를 직접 수행하지 않는다. registry가 id에 해당하는 **리스너 컨테이너**를 찾아주고, 그 컨테이너가 Consumer thread에 pause/resume을 요청한다.

## 이벤트

실제 pause와 resume이 적용되면 컨테이너는 각각 `ConsumerPausedEvent`, `ConsumerResumedEvent`를 발행한다. 이벤트의 `source`는 컨테이너이고, `partitions`에는 영향받은 `TopicPartition`들이 들어 있다. 요청 직후가 아니라 실제 적용 여부를 관찰해야 한다면 이 이벤트 또는 `isContainerPaused()`를 사용한다.

## 라이브러리 소스 확인

[`MessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/MessageListenerContainer.java)는 `pause()`/`resume()`을 **thread-safe 요청**으로 정의한다. 이 인터페이스의 대표 구현체는 [`KafkaMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java)이고, 공통 상태 구현은 부모 [`AbstractMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/AbstractMessageListenerContainer.java)에 있다.

공통 구현은 `paused` 플래그만 바꾼다.

```java
@Override
public void pause() {
    this.paused = true;
}

@Override
public void resume() {
    this.paused = false;
}
```

`KafkaMessageListenerContainer`는 이 호출 뒤 `consumerWakeIfNecessary()`로 Consumer thread를 깨운다. 그 thread의 내부 구현체 `ListenerConsumer`가 요청 상태를 확인하고, 실제로 할당된 파티션에 Kafka Consumer API를 호출한다.

```java
if (!this.consumerPaused && (isPauseRequested() || this.pausedForAsyncAcks)
        || this.pauseForPending) {
    Collection<TopicPartition> assigned = getAssignedPartitions();
    this.consumer.pause(assigned);
    this.consumerPaused = true;
    publishConsumerPausedEvent(assigned, this.pausedForAsyncAcks
            ? "Incomplete out of order acks"
            : "User requested");
}
```

코드의 다른 두 조건은 수동 비동기 ack 또는 pending 처리 때문에 컨테이너가 멈춰야 하는 경우다. 사용자가 `pause()`한 경우에는 `isPauseRequested()`가 그 조건을 만족시킨다. resume 때는 같은 `ListenerConsumer`가 pause 요청이 사라진 것을 확인한 뒤 `consumer.resume(paused)`와 `publishConsumerResumedEvent(paused)`를 호출한다. 즉 외부 호출 흐름은 `MessageListenerContainer` → `KafkaMessageListenerContainer` → `ListenerConsumer` → `KafkaConsumer`이며, **실제 Kafka Consumer 접근은 Consumer thread가 수행한다.**

## 참고

- [Spring Kafka Reference — Pausing and Resuming Listener Containers](https://docs.spring.io/spring-kafka/reference/kafka/pause-resume.html)
- [MessageListenerContainer 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/MessageListenerContainer.java)
- [AbstractMessageListenerContainer 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/AbstractMessageListenerContainer.java)
- [KafkaMessageListenerContainer 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java)
