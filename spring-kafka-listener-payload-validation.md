# `@KafkaListener` `@Payload` Validation

상위 문서: [Receiving Messages](spring-kafka-receiving-messages)
공식 문서: [`@KafkaListener` `@Payload` Validation](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/validation.html)
기준 버전: Spring Kafka 4.1.1

> **한 줄: `@KafkaListener` 메서드가 실행되기 전에, 전달받은 payload가 선언한 제약 조건을 만족하는지 검사한다.**

## 사용 시점

Kafka 메시지를 역직렬화한 뒤 비즈니스 로직에 전달하기 전에, 필수값·범위처럼 **메시지 본문의 형식 규칙**을 검사할 때 사용한다. `@Valid`만 붙여서는 검사기가 연결되지 않으므로, `KafkaListenerEndpointRegistrar`에 `Validator`를 등록해야 한다.

이 기능은 listener 메서드가 받을 객체를 검증한다. 역직렬화 과정에서 검증해야 한다면 Spring Kafka 3.1부터 지원하는 `ErrorHandlingDeserializer`의 검증 기능을 사용한다. 두 방식은 검증 시점이 다르다.

## 공식 동작

1. `KafkaListenerConfigurer`에서 registrar에 `Validator`를 등록한다.
2. listener 메서드의 payload 매개변수에 `@Payload @Valid`를 선언한다.
3. Spring Kafka가 payload를 메서드 인수로 만들 때 validator가 제약 조건을 검사한다.
4. 검증에 실패하면 listener 메서드는 정상 실행되지 않고 예외가 발생한다. 공식 예제처럼 `KafkaListenerErrorHandler`를 지정해 이 예외를 처리할 수 있다.

```java
@Configuration
@EnableKafka
class KafkaConfig implements KafkaListenerConfigurer {

    private final LocalValidatorFactoryBean validator;

    KafkaConfig(LocalValidatorFactoryBean validator) {
        this.validator = validator;
    }

    @Override
    public void configureKafkaListeners(KafkaListenerEndpointRegistrar registrar) {
        registrar.setValidator(this.validator);
    }
}

class OrderMessage {

    @Max(10)
    private int quantity;

    public int getQuantity() {
        return this.quantity;
    }

    public void setQuantity(int quantity) {
        this.quantity = quantity;
    }
}

@KafkaListener(id = "validated", topics = "orders", errorHandler = "validationErrorHandler")
void receive(@Payload @Valid OrderMessage order) {
    // quantity가 10 이하일 때만 여기까지 도달한다.
}
```

Spring Boot에서 validation starter를 사용하면 `LocalValidatorFactoryBean`이 자동 구성되며, 이를 주입해 등록할 수 있다. 사용자 정의 `Validator`를 직접 등록하는 것도 가능하다.

## 구성 요소와 흐름

```mermaid
flowchart LR
    A[Kafka ConsumerRecord] --> B[리스너 어댑터]
    B --> C[메서드 인수 생성]
    C --> D[Validator로 @Payload 검사]
    D -->|성공| E[@KafkaListener 메서드 실행]
    D -->|실패| F[예외와 KafkaListenerErrorHandler]
```

`@Payload`는 어느 매개변수가 메시지 본문을 받는지 표시하고, `@Valid`는 그 매개변수에 Bean Validation을 적용한다. `@Max` 같은 제약 애너테이션은 payload 클래스의 필드에 선언한다.

**검증은 역직렬화 이후, listener 메서드 호출 이전에 수행된다.** 따라서 이 기능은 이미 만들어진 Java 객체의 제약을 검사하는 용도이며, 역직렬화 실패 자체를 처리하는 기능은 아니다.

## 설정과 제약

- `registrar.setValidator(...)`와 `registrar.setMessageHandlerMethodFactory(...)`는 함께 설정할 수 없다. Spring Kafka는 custom `MessageHandlerMethodFactory`가 있을 때 validator 제공을 거부한다.
- Spring Kafka 2.2부터 registrar에 validator를 직접 등록할 수 있다. 이전에는 `DefaultMessageHandlerMethodFactory`를 별도로 구성해 registrar에 설정해야 했다.
- Spring Kafka 2.5.11부터 클래스 수준 `@KafkaListener` 안의 `@KafkaHandler` 메서드 payload도 검증할 수 있다.
- `ErrorHandlingDeserializer`를 이용한 검증은 Spring Kafka 3.1부터 지원한다. 이는 listener 인수 검증과 달리 역직렬화 단계의 대안이다.

## 라이브러리 소스 확인

대표 설정 지점은 [`KafkaListenerEndpointRegistrar#setValidator`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistrar.java)다. `Validator`는 Spring Framework의 `org.springframework.validation.Validator` 계약을 구현한다. Spring Boot의 `LocalValidatorFactoryBean`은 이 계약의 대표 구현체다.

`@KafkaListener`를 발견·등록하는 대표 구현체는 [`KafkaListenerAnnotationBeanPostProcessor`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java)다. custom factory가 없으면 이 구현체가 `KafkaMessageHandlerMethodFactory`를 만들고 registrar의 validator를 연결한다.

```java
DefaultMessageHandlerMethodFactory defaultFactory = new KafkaMessageHandlerMethodFactory();
Validator validator = this.registrar.getValidator();
if (validator != null) {
    defaultFactory.setValidator(validator);
}
```

그 factory로 만든 `InvocableHandlerMethod`는 [`MethodKafkaListenerEndpoint`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/MethodKafkaListenerEndpoint.java)가 [`RecordMessagingMessageListenerAdapter`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/RecordMessagingMessageListenerAdapter.java)에 연결한다. 즉 validator의 등록 지점은 registrar이고, 실제 listener 메서드 호출을 준비하는 구현체는 message handler method factory와 listener adapter다.

## 참고

- [Spring Kafka 공식 문서: `@KafkaListener` `@Payload` Validation](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/validation.html)
- [Spring Kafka 4.1.1 `validation.adoc`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka-docs/src/main/antora/modules/ROOT/pages/kafka/receiving-messages/validation.adoc)
