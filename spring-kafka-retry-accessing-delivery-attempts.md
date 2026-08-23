# Accessing Delivery Attempts

공식 문서: [Accessing Delivery Attempts](https://docs.spring.io/spring-kafka/reference/retrytopic/accessing-delivery-attempts.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄 요약:** listener 메서드는 헤더 또는 `KafkaMessageHeaderAccessor`로 현재 blocking·non-blocking 전달 횟수를 확인할 수 있다.

## 사용 시점

- 재시도 회차를 로그·메트릭·처리 분기에 기록해야 할 때
- 최초 수신과 retry topic에서 다시 수신한 레코드를 구분해야 할 때
- blocking retry도 함께 쓰며 각 단계의 시도 횟수를 확인해야 할 때

## 헤더 방식

```java
@KafkaListener(topics = "orders")
void listen(
        Order order,
        @Header(KafkaHeaders.DELIVERY_ATTEMPT) int blockingAttempts,
        @Header(name = RetryTopicHeaders.DEFAULT_HEADER_ATTEMPTS,
                required = false) Integer nonBlockingAttempts) {
    // 최초 전달이면 nonBlockingAttempts는 null
}
```

- `KafkaHeaders.DELIVERY_ATTEMPT`: blocking 전달 횟수. container의 `deliveryAttemptHeader`가 `true`여야 제공된다.
- `RetryTopicHeaders.DEFAULT_HEADER_ATTEMPTS`: non-blocking 전달 횟수. **최초 전달에서는 `null`**이다.

## Accessor 방식

```java
@RetryableTopic(backOff = @BackOff(delay = 1_000))
@KafkaListener(id = "orders", topics = "orders")
void listen(Order order, KafkaMessageHeaderAccessor accessor) {
    int blocking = accessor.getBlockingRetryDeliveryAttempt();
    int nonBlocking = accessor.getNonBlockingRetryDeliveryAttempt();
}
```

accessor는 non-blocking 최초 전달을 `1`로 반환한다. blocking retry가 켜지지 않았는데 blocking 횟수를 읽으면 `IllegalStateException`을 던진다.

```mermaid
flowchart LR
    A["container가 delivery<br />attempt header 추가"] --> B["listener record 수신"]
    C["retry topic header"] --> B
    B --> D["@Header 매개변수"]
    B --> E["KafkaMessageHeaderAccessor"]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,B primary
    class C accent
    class D,E note
```

## 구현 연결

[KafkaMessageHeaderAccessor](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/KafkaMessageHeaderAccessor.java)는 `KafkaHeaders.DELIVERY_ATTEMPT`와 retry header를 읽어 accessor API로 제공한다. annotation listener는 [MessagingMessageListenerAdapter](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/MessagingMessageListenerAdapter.java)가 message header를 listener 메서드 매개변수에 연결한다.

## 출처

- [Spring Kafka 4.1.1 Reference - Accessing Delivery Attempts](https://docs.spring.io/spring-kafka/reference/retrytopic/accessing-delivery-attempts.html)
- [KafkaMessageHeaderAccessor (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/KafkaMessageHeaderAccessor.java)
