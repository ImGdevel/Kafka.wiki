# Application Events

상위 문서: [Using Spring for Apache Kafka](spring-kafka-using-spring)
공식 문서: [Application Events](https://docs.spring.io/spring-kafka/reference/kafka/events.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄: 리스너 컨테이너가 시작·유휴·중단 같은 자신의 상태 변화를 Spring 이벤트로 발행하면, 애플리케이션이 `@EventListener` 또는 `ApplicationListener`로 그 변화를 관찰한다.**

## 사용 시점

메시지 본문을 처리하는 `@KafkaListener`와 별개로, 컨테이너가 **오랫동안 메시지를 받지 못했는지**, consumer가 `poll()`에서 돌아오지 않는지, 또는 시작·중지가 정상적으로 끝났는지를 알아야 할 때 사용한다.

이 기능은 메시지 처리 재시도나 오류 처리기를 대체하지 않는다. 이벤트는 컨테이너의 **상태 알림**이며, 특히 idle 이벤트는 “새 레코드가 전달되지 않았다”는 뜻이지 토픽에 레코드가 절대 없다는 보장은 아니다.

## 구성 요소와 흐름

```mermaid
flowchart LR
    C[KafkaMessageListenerContainer의 consumer thread] --> S{컨테이너 상태 변화}
    S -->|시작| CS[ConsumerStartingEvent / ConsumerStartedEvent]
    S -->|idle interval 경과| I[ListenerContainerIdleEvent]
    S -->|poll 장시간 미반환| N[NonResponsiveConsumerEvent]
    S -->|pause · resume · stop| P[상태별 Spring Kafka Event]
    CS --> E[Spring ApplicationEventPublisher]
    I --> E
    N --> E
    P --> E
    E --> L[@EventListener 또는 ApplicationListener]
```

컨테이너는 Spring의 `ApplicationEventPublisher`를 통해 이벤트를 발행하고, 애플리케이션 이벤트 리스너는 해당 이벤트를 받는다. 이벤트 리스너는 **모든 리스너 컨테이너의 이벤트를 받으므로**, 특정 컨테이너에만 반응하려면 listener id로 필터링해야 한다.

## 공식 이벤트 목록

| 상태 | 이벤트 구현체 | 발행 시점 |
| --- | --- | --- |
| 시작 | `ConsumerStartingEvent`, `ConsumerStartedEvent` | consumer thread가 처음 시작될 때 / polling 직전 |
| 시작 실패 | `ConsumerFailedToStartEvent` | `consumerStartTimeout` 안에 시작 이벤트가 발행되지 않을 때. task executor의 스레드 부족을 의심할 수 있다. |
| 컨테이너 유휴 | `ListenerContainerIdleEvent`, `ListenerContainerNoLongerIdleEvent` | `idleEventInterval` 동안 메시지 미수신 / idle 이후 레코드 수신 |
| 파티션 유휴 | `ListenerContainerPartitionIdleEvent`, `ListenerContainerPartitionNoLongerIdleEvent` | `idlePartitionEventInterval` 동안 해당 파티션 미수신 / idle 이후 해당 파티션에서 레코드 수신 |
| poll 비응답 | `NonResponsiveConsumerEvent` | consumer가 `poll()`에서 막힌 것으로 보일 때 |
| pause / resume | `ConsumerPartitionPausedEvent`, `ConsumerPartitionResumedEvent`, `ConsumerPausedEvent`, `ConsumerResumedEvent` | 파티션 또는 컨테이너가 pause / resume될 때 |
| 종료 | `ConsumerStoppingEvent`, `ConsumerStoppedEvent` | 각 consumer 종료 직전 / consumer가 닫힌 뒤 |
| 인증·인가 재시도 | `ConsumerRetryAuthEvent`, `ConsumerRetryAuthSuccessfulEvent` | 인증·인가 실패를 재시도할 때 / 그 재시도가 성공했을 때 |
| 컨테이너 종료 완료 | `ContainerStoppedEvent`, `ConcurrentContainerStoppedEvent` | 모든 consumer가 중지됐을 때 / `ConcurrentMessageListenerContainer`가 중지됐을 때 |

각 이벤트의 공통 정보는 보통 event source(이벤트를 발행한 컨테이너)와 `container`(자식이면 부모 컨테이너)를 포함한다. idle·비응답 이벤트에는 listener id, 할당된 `TopicPartition`, `Consumer` 참조 등이 추가된다. `ConsumerStoppedEvent`에는 정상 종료, 비정상 종료, `Error`, fenced, 인증·인가, offset 부재를 구분하는 `reason`도 있다.

## 유휴와 poll 비응답 감지

### Idle event

`idleEventInterval`을 설정하면 레코드 전달이 없는 동안 `ListenerContainerIdleEvent`가 해당 간격마다 발행된다. `@KafkaListener` 컨테이너 팩터리에서는 다음처럼 설정한다.

```java
@Bean
ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory() {
    var factory = new ConcurrentKafkaListenerContainerFactory<String, String>();
    // consumer factory 등의 필수 구성 생략
    factory.getContainerProperties().setIdleEventInterval(60_000L);
    return factory;
}
```

파티션별 상태가 필요하면 `idlePartitionEventInterval`을 사용한다. idle 상태였던 컨테이너 또는 파티션이 다시 레코드를 받으면 각각 `ListenerContainerNoLongerIdleEvent`, `ListenerContainerPartitionNoLongerIdleEvent`가 발행된다.

### Non-responsive consumer event

`poll()` 자체가 반환하지 않으면 idle 이벤트는 만들어질 수 없다. 이때 컨테이너는 마지막 poll 이후 경과 시간이 `pollTimeout × noPollThreshold`보다 크면 `NonResponsiveConsumerEvent`를 발행한다. 기본 확인 주기는 `monitorInterval` **30초**, 기본 `noPollThreshold`는 **3.0**이며, 공식 문서는 경쟁 조건에 따른 오탐을 피하려고 <u>`noPollThreshold`를 1.0보다 크게 설정</u>하라고 안내한다.

## 이벤트 소비

`ApplicationListener`를 구현하거나 `@EventListener`를 사용한다. 아래 예제는 `qux` 리스너에서 파생된 컨테이너의 idle 이벤트만 처리한다. 동시성 컨테이너의 실제 id는 `qux-n` 형태이므로 `startsWith` 조건을 사용한다.

```java
@KafkaListener(id = "qux", topics = "annotated")
void listen(String value) {
    // 메시지 처리
}

@EventListener(condition = "event.listenerId.startsWith('qux-')")
void onIdle(ListenerContainerIdleEvent event) {
    // idle 상태 관찰
}
```

기본 Spring application event multicaster는 이벤트 리스너를 **발행한 consumer thread에서 동기 호출**한다. 따라서 이벤트 안의 `Consumer` 참조를 그 thread에서 다루는 것은 가능하다. 반대로 multicaster를 비동기 executor로 바꾼 경우에는 <u>이벤트가 가진 `Consumer` 메서드를 호출하면 안 된다</u>.

idle 이벤트를 받아 컨테이너를 중지하려면, 리스너를 호출한 thread에서 바로 `stop()`하지 말고 다른 thread에 작업을 넘긴다. 또한 자식 컨테이너가 이벤트를 발행한 경우 자식을 중지하지 말고 부모 concurrent 컨테이너를 중지한다.

## 라이브러리 소스 확인

[`AbstractMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/AbstractMessageListenerContainer.java)는 `ApplicationEventPublisherAware`를 구현하여 Spring이 전달한 publisher를 보관한다. 이 추상 컨테이너를 실제로 사용하는 대표 구현체는 [`KafkaMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java)다.

`KafkaMessageListenerContainer` 내부의 consumer 실행 로직은 조건을 만족하면 구체 이벤트 객체를 만들어 publisher에 넘긴다. idle 이벤트는 다음 호출로 발행된다.

```java
publisher.publishEvent(new ListenerContainerIdleEvent(this,
        this.thisOrParentContainer, idleTime, getBeanName(),
        getAssignedPartitions(), consumer, paused));
```

즉 `ListenerContainerIdleEvent`는 단순한 이름이 아니라, 컨테이너·idle 시간·listener id·할당 파티션·현재 `Consumer`를 담는 **구체 이벤트 구현체**다. [`ListenerContainerIdleEvent`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/event/ListenerContainerIdleEvent.java)는 이벤트 데이터의 형태를 정의하고, `KafkaMessageListenerContainer`가 이를 생성·발행한다.

동시성 컨테이너의 종료 완료 이벤트는 [`ConcurrentMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ConcurrentMessageListenerContainer.java)가 자식 컨테이너가 모두 멈춘 것을 확인한 뒤 [`ConcurrentContainerStoppedEvent`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/event/ConcurrentContainerStoppedEvent.java)를 발행한다.

## 참고

- [Spring Kafka Reference — Application Events](https://docs.spring.io/spring-kafka/reference/kafka/events.html)
- [Spring Kafka 4.1.1 이벤트 패키지](https://github.com/spring-projects/spring-kafka/tree/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/event)
