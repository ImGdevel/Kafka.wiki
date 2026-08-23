# `@KafkaListener` on a Class

상위 문서: [Receiving Messages](spring-kafka-receiving-messages)
공식 문서: [`@KafkaListener` on a Class](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/class-level-kafkalistener.html)
기준 버전: Spring for Apache Kafka 4.1.1

> **하나의 토픽에서 여러 유형의 메시지를 받으면, 클래스에 선언한 `@KafkaListener`가 변환된 payload 유형에 따라 알맞은 `@KafkaHandler` 메서드로 전달한다.**

## 사용 시점

같은 구독 설정(`id`, `topics`, consumer group 등)을 공유하면서, **payload 유형마다 처리 메서드를 분리**하고 싶을 때 사용한다. 예를 들어 하나의 토픽에 `OrderCreated`와 `OrderCancelled`처럼 서로 다른 도메인 객체가 전달되고, 각각의 처리 코드를 한 리스너 클래스에 모으려는 경우다.

메시지 유형이 하나뿐이면 메서드에 직접 `@KafkaListener`를 선언하는 편이 더 단순하다. 클래스 수준 방식은 수신한 레코드의 원래 byte 값이 아니라, **메시지 변환이 끝난 payload의 Java 유형**으로 메서드를 고른다.

## 선언과 선택 규칙

클래스에 `@KafkaListener`를 선언했다면 처리 대상 메서드에는 반드시 `@KafkaHandler`를 붙여야 한다. 클래스 또는 하위 클래스에 `@KafkaHandler`가 하나도 없으면 Spring Kafka는 구성을 거부한다.

```java
@KafkaListener(id = "multi", topics = "myTopic")
class MultiListenerBean {

    @KafkaHandler
    void handle(String value) {
        // String payload 처리
    }

    @KafkaHandler
    void handle(Integer value) {
        // Integer payload 처리
    }

    @KafkaHandler(isDefault = true)
    void handleDefault(Object value) {
        // 어떤 handler도 일치하지 않을 때 처리
    }

}
```

Spring Kafka는 변환된 payload의 유형을 각 `@KafkaHandler`의 payload 매개변수와 비교한다. payload 매개변수는 **애너테이션이 없는 매개변수 하나** 또는 `@Payload`가 붙은 매개변수다. 하나의 payload 유형에 둘 이상의 handler가 일치하면 어떤 메서드를 호출할지 결정할 수 없으므로 예외가 발생한다.

`@KafkaHandler(isDefault = true)`는 다른 handler가 일치하지 않을 때 쓰는 fallback이다. <u>기본 handler는 최대 하나만 지정할 수 있다.</u>

## 변환과 호출 흐름

handler 선택은 Java 유형을 기준으로 하므로, 선택 전에 payload가 도메인 객체로 변환되어 있어야 한다. 공식 문서는 custom deserializer, `JacksonJsonDeserializer`, 또는 `TypePrecedence.TYPE_ID`를 설정한 `JacksonJsonMessageConverter`를 그 방법으로 제시한다.

```mermaid
flowchart LR
    A[Kafka 레코드] --> B[RecordMessagingMessageListenerAdapter]
    B --> C[메시지 변환]
    C --> D[변환된 payload]
    D --> E[DelegatingInvocableHandler]
    E --> F[String handler]
    E --> G[Integer handler]
    E --> H[기본 handler]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,B,C,D primary
    class E accent
    class F,G,H note
```

기본 handler는 “변환 실패”를 처리하는 기능이 아니다. 변환이 성공해 payload 객체가 만들어진 뒤, 그 객체 유형과 일치하는 일반 handler가 없을 때 선택된다.

## 기본 handler의 header 제약

기본 handler는 개별 header를 `@Header` 매개변수로 받으면 안 된다. Spring의 메서드 인자 해석 제약 때문에, payload가 `String`인 경우 아래의 `topic`에도 payload가 들어갈 수 있다.

```java
@KafkaHandler(isDefault = true)
void handleDefault(String payload,
        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
    // payload.equals(topic)가 true가 될 수 있다.
}
```

레코드 메타데이터가 필요하면 `KafkaHeaders.RECORD_METADATA` header의 `ConsumerRecordMetadata`를 사용한다. 개별 custom header가 필요하면 `@Headers Map<String, Object>`로 전체 header map을 받는다.

```java
@KafkaHandler(isDefault = true)
void handleDefault(Object payload,
        @Header(KafkaHeaders.RECORD_METADATA) ConsumerRecordMetadata metadata) {
    String topic = metadata.topic();
}
```

## 라이브러리 소스 확인

클래스 수준 애너테이션을 발견하는 주체는 [KafkaListenerAnnotationBeanPostProcessor](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java)다. 이 post-processor는 `@KafkaHandler` 메서드를 모아 [MultiMethodKafkaListenerEndpoint](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/MultiMethodKafkaListenerEndpoint.java)를 만들고, 해당 endpoint를 listener container에 등록한다.

`MultiMethodKafkaListenerEndpoint`는 각 handler 메서드를 `InvocableHandlerMethod`로 만들고, 대표 dispatch 구현체인 [DelegatingInvocableHandler](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/DelegatingInvocableHandler.java)에 전달한다. 이 객체가 payload 유형으로 호출 대상을 선택한다.

```java
Class<?> payloadClass = message.getPayload().getClass();
InvocableHandlerMethod handler = getHandlerForPayload(payloadClass);
return handler.invoke(message, providedArgs);
```

위 코드는 `DelegatingInvocableHandler.invoke()`의 핵심 흐름을 축약한 것이다. 일치하는 handler가 없으면 기본 handler를 선택하고, 기본 handler도 없으면 `KafkaException`을 던진다.

record listener일 때 [MethodKafkaListenerEndpoint](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/MethodKafkaListenerEndpoint.java)는 실제 컨테이너 리스너 구현체인 [RecordMessagingMessageListenerAdapter](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/RecordMessagingMessageListenerAdapter.java)를 생성한다. 호출 관계는 다음과 같다.

```text
KafkaListenerAnnotationBeanPostProcessor
→ MultiMethodKafkaListenerEndpoint
→ RecordMessagingMessageListenerAdapter
→ DelegatingInvocableHandler
→ 선택된 @KafkaHandler 메서드
```

## 제약 요약

- 클래스 수준 `@KafkaListener`에는 하나 이상의 `@KafkaHandler`가 필요하다.
- handler 선택을 위해 payload는 먼저 도메인 객체로 변환되어야 한다.
- 하나의 payload 유형은 **정확히 하나의 일반 handler**에만 일치해야 한다.
- 기본 handler는 하나만 둘 수 있으며, 개별 `@Header` 대신 `ConsumerRecordMetadata` 또는 `@Headers Map`을 사용한다.

## 참고

- [공식 Reference](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/class-level-kafkalistener.html)
- [Spring Kafka 4.1.1 `@KafkaHandler` source](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaHandler.java)
