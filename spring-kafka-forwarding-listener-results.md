# Forwarding Listener Results using `@SendTo`

상위 문서: [Receiving Messages](spring-kafka-receiving-messages)
공식 문서: [Forwarding Listener Results using `@SendTo`](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/annotation-send-to.html)
기준 버전: Spring for Apache Kafka 4.1.1

> **`@SendTo`는 `@KafkaListener` 메서드가 반환한 값을 지정한 Kafka 토픽으로 자동 발행하게 한다.**

## 사용 시점

요청 메시지를 소비한 뒤 그 처리 결과를 다른 Kafka 토픽으로 돌려줘야 할 때 사용한다. 대표적으로 요청 발신자가 `KafkaHeaders.REPLY_TOPIC`과 상관관계 ID를 넣고, 수신 리스너가 결과를 reply topic으로 보내는 request/reply 흐름에 맞는다.

단순히 다른 토픽에 이벤트를 발행하는 목적이라면, 반환값의 의미와 발행을 한곳에 묶는 `@SendTo`보다 리스너 안에서 `KafkaTemplate`을 직접 호출하는 편이 의도를 더 분명히 표현할 수 있다. `@SendTo`는 **“이 리스너의 반환값이 곧 응답”**인 경우에 알맞다.

## 기본 흐름

```mermaid
flowchart LR
    A[요청 레코드] --> B[리스너 컨테이너]
    B --> C[@KafkaListener 메서드]
    C --> D[반환 결과]
    D --> E[MessagingMessageListenerAdapter]
    E --> F[replyTemplate KafkaTemplate]
    F --> G[응답 토픽 레코드]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    class A,B,C,D primary
    class E,F,G accent
```

컨테이너가 메시지를 리스너 메서드로 전달하고, 메서드가 결과를 반환한다. 그 결과는 Spring Kafka의 어댑터가 `@SendTo`에서 결정한 토픽에 `KafkaTemplate`으로 보낸다. 리스너 메서드가 Kafka Producer API를 직접 호출하는 구조는 아니다.

## 응답 대상 선택

`@SendTo`의 값은 다음 네 가지 방식으로 응답 토픽을 결정한다.

| 선언 | 토픽을 정하는 시점 | 결과 |
| --- | --- | --- |
| `@SendTo("replies")` | 고정 | 항상 `replies` 토픽 |
| `@SendTo("#{myBean.replyTopic}")` | 애플리케이션 컨텍스트 초기화 시 1회 | SpEL 평가 결과 |
| `@SendTo("!{request.value()}")` | 메시지마다 | runtime SpEL 평가 결과 |
| 값 없는 `@SendTo` | 메시지마다 | inbound `kafka_replyTopic` 헤더 |

runtime SpEL의 `#root`에는 다음 값이 있다.

- `request`: record 리스너에서는 `ConsumerRecord`, batch 리스너에서는 `ConsumerRecords`
- `source`: 요청을 변환한 `Message<?>`
- `result`: 리스너 메서드의 반환값

표현식의 결과는 <u>토픽 이름을 나타내는 `String`이어야 한다.</u> `@SendTo` 값 안의 property placeholder도 해석된다.

```java
@KafkaListener(topics = "orders")
@SendTo("!{request.value()}")
public String reply(String request) {
    return "accepted";
}
```

위 예제에서 메시지 value는 응답 토픽 이름을 고르고, 메서드의 반환값 `accepted`가 그 토픽에 발행된다. 입력 value를 토픽 이름으로 쓰는 것이 항상 안전하다는 뜻은 아니며, <u>허용된 토픽 이름으로만 평가되도록 표현식을 설계해야 한다.</u>

## 필수 설정과 반환 형태

`@SendTo`를 사용하려면 listener container factory의 `replyTemplate`에 **`KafkaTemplate`**이 있어야 한다. Spring Boot는 자동 구성된 `KafkaTemplate`이 하나라면 이를 factory에 연결한다. factory를 직접 구성한다면 명시적으로 설정한다.

```java
@Bean
ConcurrentKafkaListenerContainerFactory<Integer, String> kafkaListenerContainerFactory() {
    var factory = new ConcurrentKafkaListenerContainerFactory<Integer, String>();
    factory.setConsumerFactory(consumerFactory());
    factory.setReplyTemplate(kafkaTemplate());
    return factory;
}
```

`replyTemplate`에는 서버 쪽 응답 발행용 `KafkaTemplate`을 사용한다. **`ReplyingKafkaTemplate`은 클라이언트 쪽에서 요청·응답을 기다리는 용도이므로 이 설정에 적합하지 않다.**

보통의 반환값은 `send(topic, value)` 형태로 보내진다. 따라서 request/reply 동작이 아닌 경우 key나 partition을 정해야 한다면, 해당 `send` 메서드를 재정의한 `KafkaTemplate`을 reply template으로 제공할 수 있다.

`Message<?>` 또는 `Collection<Message<?>>`를 반환하면 각 메시지가 응답 레코드가 된다. 이 경우 리스너가 응답 메시지 헤더를 구성할 책임을 가진다. Spring Kafka는 빠진 토픽·상관관계 ID·partition 헤더를 요청 메시지와 `@SendTo` 설정을 바탕으로 보완할 수 있다.

```java
@KafkaListener(id = "server", topics = "requests")
public Message<?> reply(String input,
        @Header(KafkaHeaders.REPLY_TOPIC) byte[] replyTopic,
        @Header(KafkaHeaders.CORRELATION_ID) byte[] correlationId) {

    return MessageBuilder.withPayload(input.toUpperCase())
            .setHeader(KafkaHeaders.TOPIC, replyTopic)
            .setHeader(KafkaHeaders.CORRELATION_ID, correlationId)
            .build();
}
```

`Iterable` 반환값은 기본적으로 원소마다 별도 레코드로 발행된다. `@KafkaListener(splitIterables = false)`로 설정하면 전체 Iterable을 하나의 `ProducerRecord` value로 보낼 수 있으며, reply template producer에는 그 타입을 직렬화할 serializer가 필요하다. 단, `Iterable<Message<?>>`는 이 설정과 관계없이 메시지마다 보낸다.

## 헤더와 오류 응답

container factory의 `ReplyHeadersConfigurer`는 reply에 복사할 요청 헤더를 선택하거나 추가 헤더를 넣는다.

```java
factory.setReplyHeadersConfigurer((headerName, headerValue) -> headerName.equals("tenant"));
```

반환값이 없는 `void` 리스너에도 `@SendTo`를 붙일 수 있다. 이 경우 정상 처리 결과를 보내지는 않지만, `KafkaListenerErrorHandler`가 예외 정보를 반환하면 그 결과를 지정한 토픽으로 보낼 수 있다.

## 라이브러리 소스 확인

`@KafkaListener`를 실행하는 대표 구현체는 [RecordMessagingMessageListenerAdapter](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/RecordMessagingMessageListenerAdapter.java)다. 이 구현체는 상위 클래스인 [MessagingMessageListenerAdapter](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/MessagingMessageListenerAdapter.java)의 호출 로직을 이용해 리스너 메서드의 반환값을 처리한다.

`MessagingMessageListenerAdapter`는 `setReplyTopic()`으로 `@SendTo` 표현식을 보관하고, `setReplyTemplate()`으로 발행할 `KafkaTemplate`을 받는다. 리스너 호출 뒤에는 `handleResult()`가 토픽을 계산하고 `sendResponse()`로 결과를 발행한다.

```java
String replyTopic = evaluateReplyTopic(request, source, resultArg);
Assert.state(replyTopic == null || this.replyTemplate != null,
        "a KafkaTemplate is required to support replies");
// ...
sendResponse(result, replyTopic, source, messageReturnType);
```

호출 관계는 다음과 같다.

```text
KafkaMessageListenerContainer
  → RecordMessagingMessageListenerAdapter
  → @KafkaListener 메서드 호출
  → MessagingMessageListenerAdapter.handleResult()
  → KafkaTemplate.send(...)
```

## 참고

- [공식 Reference](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/annotation-send-to.html)
- [MessagingMessageListenerAdapter 4.1.1 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/MessagingMessageListenerAdapter.java)
- [ReplyHeadersConfigurer 4.1.1 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/ReplyHeadersConfigurer.java)
