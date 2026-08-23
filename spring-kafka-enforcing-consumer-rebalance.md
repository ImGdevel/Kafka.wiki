# Enforcing Consumer Rebalance

상위 문서: [Receiving Messages](spring-kafka-receiving-messages)
공식 문서: [Enforcing Consumer Rebalance](https://docs.spring.io/spring-kafka/reference/4.1/kafka/receiving-messages/enforced-rebalance.html)
기준 버전: Spring Kafka **4.1.1**

> **애플리케이션은 실행 중인 리스너 컨테이너에 요청해, Consumer가 다음 `poll()` 때 Consumer Group 리밸런싱을 시작하도록 할 수 있다.**

## 사용 시점

Consumer Group의 파티션 할당을 <u>다음 `poll()` 시점에 다시 조정하도록 명시적으로 요청</u>해야 할 때 `enforceRebalance()`를 사용한다. 이 기능은 메시지를 처리하거나 offset을 커밋하는 API가 아니라, Consumer에게 리밸런스를 시작하라고 알리는 API다.

Consumer의 가입·탈퇴처럼 Kafka가 일반적으로 리밸런스를 시작하는 상황에는 별도의 강제 요청이 필요하지 않다. 또한 이 호출은 즉시 할당을 바꾸지 않는다. **현재 리밸런스가 진행 중이면 호출은 no-op**이므로, 현재 리밸런스가 끝난 뒤에 다음 요청을 해야 한다.

## 구성과 흐름

`@KafkaListener`에 `id`를 지정하면 `KafkaListenerEndpointRegistry`에서 그 리스너 컨테이너를 찾을 수 있다. 애플리케이션은 찾은 컨테이너의 `enforceRebalance()`를 호출한다.

```mermaid
flowchart LR
    A[애플리케이션] --> R[KafkaListenerEndpointRegistry]
    R --> C[MessageListenerContainer]
    C --> Q[리밸런스 요청 표시]
    Q --> P[다음 Consumer poll]
    P --> K[Kafka Consumer enforceRebalance]
    K --> G[Consumer Group 리밸런스]
```

`enforceRebalance()`는 “지금 바로 리밸런스 완료”를 보장하지 않는다. 컨테이너가 Consumer 스레드에서 다음 poll 루프를 실행할 때 underlying Kafka Consumer에 요청을 전달하고, 그 `poll()` 과정에서 리밸런스가 일어난다.

## 호출 예시

공식 문서의 핵심 흐름은 다음과 같다. 컨테이너 ID는 `@KafkaListener`의 `id`와 일치해야 한다.

```java
@KafkaListener(id = "my.id", topics = "my-topic")
void listen(ConsumerRecord<String, String> record) {
    // 메시지 처리
}

MessageListenerContainer container = registry.getListenerContainer("my.id");
container.enforceRebalance();
```

`getListenerContainer("my.id")`가 대상 컨테이너를 반환한 뒤에만 호출한다. **리밸런스 중의 추가 호출은 효과가 없으므로**, 반복 호출로 완료를 기다리면 안 된다.

## 라이브러리 소스 확인

공개 계약은 [`MessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/MessageListenerContainer.java#L95-L105)의 `enforceRebalance()`다. 기본 구현은 지원하지 않는 컨테이너에서 예외를 내므로, 실제 동작은 컨테이너 구현체가 제공한다.

```java
default void enforceRebalance() {
    throw new UnsupportedOperationException("This container doesn't support enforced rebalance");
}
```

대표 구현체인 [`KafkaMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L327-L331)는 리밸런스 요청 플래그를 켜고 Consumer 스레드를 깨운다. 호출자는 Consumer를 직접 조작하지 않는다.

```java
public void enforceRebalance() {
    this.thisOrParentContainer.enforceRebalanceRequested.set(true);
    consumerWakeIfNecessary();
}
```

그 뒤 내부 `ListenerConsumer`의 `pollAndInvoke()`는 `poll()` 직전에 이 플래그를 확인한다. 요청이 있으면 [`KafkaConsumer.enforceRebalance(String)`](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html#enforceRebalance(java.lang.String))를 호출하고 플래그를 해제한다.

```java
if (KafkaMessageListenerContainer.this.thisOrParentContainer
        .enforceRebalanceRequested.get()) {
    this.consumer.enforceRebalance(enforcedRebalanceReason);
}
```

따라서 호출 흐름은 `KafkaListenerEndpointRegistry → KafkaMessageListenerContainer → ListenerConsumer → KafkaConsumer`이며, 리스너 메서드는 리밸런스가 끝나고 파티션이 다시 배정된 후 해당 할당으로 메시지를 받는다.

## 참고

- [공식 Reference: Enforcing Consumer Rebalance](https://docs.spring.io/spring-kafka/reference/4.1/kafka/receiving-messages/enforced-rebalance.html)
- [MessageListenerContainer 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/MessageListenerContainer.java)
- [KafkaMessageListenerContainer 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java)
