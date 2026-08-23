# Asynchronous `@KafkaListener` Return Types

상위 문서: [Receiving Messages](spring-kafka-receiving-messages)
공식 문서: [Asynchronous `@KafkaListener` Return Types](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/async-returns.html)
기준 버전: Spring for Apache Kafka 4.1.1

> **비동기 반환 리스너는 처리 완료 신호를 `Future`·`Mono` 등으로 돌려주고, Spring Kafka는 그 신호가 성공적으로 끝난 뒤 해당 메시지를 ack 한다.**

## 사용 시점

리스너 메서드가 외부 비동기 작업의 완료를 기다려야 하지만, 컨테이너 스레드를 그 작업 동안 점유하고 싶지 않을 때 사용한다. 예를 들어 비동기 API 호출이나 reactive 처리의 완료를 메시지 처리 완료로 삼는 경우다.

같은 파티션의 **처리 순서가 반드시 보존되어야 하면 사용하지 않는다.** 비동기 작업은 동시에 끝날 수 있어, 후속 offset의 부수 효과가 선행 offset보다 먼저 발생할 수 있다. 이 경우 blocking 리스너가 맞다.

## 지원 반환형

Spring Kafka 3.2부터 `@KafkaListener`와 `@KafkaHandler`는 다음 비동기 반환형을 지원한다.

- `CompletableFuture<?>`
- `Mono<?>`
- Kotlin `suspend` 함수

`@SendTo` 또는 request/reply 설정이 있다면, 완료값은 응답 메시지로 전송된다. 응답 대상이 없으면 완료값 자체는 전송되지 않지만, 성공 완료는 ack 처리의 기준이 된다.

```java
@KafkaListener(id = "myListener", topics = "myTopic")
public CompletableFuture<String> listen(String data) {
    CompletableFuture<String> future = new CompletableFuture<>();
    future.complete("done");
    return future;
}
```

```java
@KafkaListener(id = "myListener", topics = "myTopic")
public Mono<Void> listen(String data) {
    return Mono.empty();
}
```

## 완료와 ack

비동기 반환형을 감지하면 Spring Kafka는 `AckMode`를 **`MANUAL`**로 바꾸고, <u>out-of-order commit</u>을 활성화한다. 메서드가 반환하는 시점은 처리 완료가 아니다. 반환한 비동기 결과가 성공 완료되는 시점에 ack 한다.

```mermaid
flowchart LR
    A[Kafka 레코드] --> B[리스너 메서드 호출]
    B --> C[Future 또는 Mono 반환]
    C --> D[비동기 작업 완료]
    D --> E[응답 전송 가능]
    E --> F[ack]
    C --> G[비동기 작업 실패]
    G --> H[오류 처리]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,B,C primary
    class D,E,F accent
    class G,H note
```

서로 다른 offset의 작업 완료 순서가 바뀌어도 컨테이너는 ack 가능한 offset을 관리한다. 그러나 **Kafka가 레코드를 순서대로 전달한다는 사실은, 비동기 작업의 부수 효과까지 순서대로 끝난다는 뜻이 아니다.**

## 실패 처리

- 비동기 결과가 예외로 완료되면 복구 여부는 컨테이너 오류 처리기에 달려 있다.
- 비동기 반환 객체를 만들기 전에 리스너 본문에서 예외가 나면, 그 예외를 직접 잡아 ack 또는 복구로 이어질 적절한 반환 객체를 돌려줘야 한다.
- 비동기 반환형 리스너에 `KafkaListenerErrorHandler`가 구성되어 있으면 실패 뒤 호출된다.

`DefaultErrorHandler`처럼 seek-after-handling 방식의 오류 처리기를 쓰면, 한 파티션에서 실패한 레코드는 blocking 리스너보다 dispatch loop에서 한 번 더 호출될 수 있다. 첫 `poll()`의 모든 레코드는 비동기 실패 callback이 실행되기 전에 리스너로 전달되기 때문이다.

따라서 전달마다 외부 호출 또는 offset commit과 원자적으로 묶이지 않은 DB 쓰기처럼 **중복에 취약한 부수 효과**가 있다면 다음 중 하나가 필요하다.

- `@RetryableTopic`으로 실패 레코드를 별도 retry topic으로 보낸다.
- 리스너 처리를 멱등하게 만든다.

## 내부 호출

`@KafkaListener` 메서드 자체가 `Future`나 `Mono`의 완료를 감시하지는 않는다. record 리스너 기준으로 `MethodKafkaListenerEndpoint`가 [RecordMessagingMessageListenerAdapter](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/RecordMessagingMessageListenerAdapter.java)를 만들고, 이 어댑터가 컨테이너의 메시지 리스너가 된다.

```mermaid
flowchart LR
    A[리스너 컨테이너] --> B[RecordMessagingMessageListenerAdapter]
    B --> C[HandlerAdapter]
    C --> D[@KafkaListener 메서드]
    D --> E[CompletableFuture 또는 Mono]
    E --> F[MessagingMessageListenerAdapter 완료 callback]
    F --> G[응답 처리와 ack 또는 오류 처리]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,B,C,D primary
    class E,F accent
    class G note
```

- [MethodKafkaListenerEndpoint](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/MethodKafkaListenerEndpoint.java)는 record listener일 때 이 어댑터를 생성하고, 대상 메서드를 호출할 `HandlerAdapter`를 연결한다.
- [HandlerAdapter](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/HandlerAdapter.java)는 반환형이 비동기형인지 또는 Kotlin suspend 함수인지를 판별한다.
- [RecordMessagingMessageListenerAdapter](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/RecordMessagingMessageListenerAdapter.java)는 record와 acknowledgment를 받아 상위 어댑터의 호출 로직으로 전달하는 대표 구현체다.
- [MessagingMessageListenerAdapter](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/MessagingMessageListenerAdapter.java)는 `Mono`를 `Future`로 바꾼 뒤 `whenComplete` callback에서 성공 시 응답 처리와 ack, 실패 시 오류 처리를 수행한다.

```java
completableFutureResult.whenComplete((result, throwable) -> {
    if (throwable == null) {
        asyncSuccess(result, replyTopic, source, messageReturnType);
        acknowledge(acknowledgment);
    }
    else {
        asyncFailure(request, acknowledgment, consumer, throwable, source);
    }
});
```

위 코드는 [MessagingMessageListenerAdapter](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/MessagingMessageListenerAdapter.java)의 완료 callback 흐름을 축약한 것이다.

## 제약

- **파티션 내 처리 완료 순서는 보장되지 않는다.** 성공 레코드가 앞선 실패 레코드보다 먼저 완료될 수 있다.
- seek 기반 오류 처리에서는 실패 레코드마다 추가 dispatch-loop 전달이 발생할 수 있다.
- 비동기 결과 객체 생성 전 예외는 반환 객체의 실패와 다르게 처리되므로, 리스너가 직접 잡아 반환 경로로 바꿔야 한다.
- `@RetryableTopic`의 비동기 재시도는 single-record 리스너에서만 지원된다.

## 참고

- [공식 Reference](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/async-returns.html)
- [Handling Exceptions](https://docs.spring.io/spring-kafka/reference/kafka/annotation-error-handling.html)
- [Forwarding Listener Results using `@SendTo`](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/annotation-send-to.html)
