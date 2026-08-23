# Programmatic Construction

공식 문서: [Programmatic Construction](https://docs.spring.io/spring-kafka/reference/retrytopic/programmatic-construction.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄 요약:** annotation 없이 listener endpoint를 만들었다면, `RetryTopicConfigurer`에 원본 endpoint와 retry 설정을 넘겨 retry·DLT endpoint까지 함께 등록한다.

## 두 수준의 코드 구성

`RetryTopicConfiguration` bean은 `@KafkaListener`에 적용할 retry 규칙을 코드로 만든다. 다음 예시는 4번의 총 시도와 retry/DLT topic 자동 생성을 설정한다.

```java
@Bean
RetryTopicConfiguration retryConfig(KafkaTemplate<String, String> template) {
    return RetryTopicConfigurationBuilder.newInstance()
            .maxAttempts(4)
            .autoCreateTopicsWith(2, (short) 1)
            .create(template);
}
```

listener 자체를 런타임에 만드는 경우에는 `MethodKafkaListenerEndpoint`를 만든 뒤 `RetryTopicConfigurer.processMainAndRetryListeners(...)`를 호출한다. 이 호출이 원본 endpoint와 같은 handler를 사용하는 retry·DLT endpoint를 등록한다.

```java
configurer.processMainAndRetryListeners(
        endpointProcessor, mainEndpoint, retryConfig, registrar, factory,
        "kafkaListenerContainerFactory");
```

## 사용 시점

- `@KafkaListener`를 사용하면서 규칙만 코드로 조립하고 싶을 때는 `RetryTopicConfiguration` bean을 사용한다.
- endpoint의 topic·group·concurrency·handler를 런타임에 조립해야 할 때는 `processMainAndRetryListeners`를 사용한다.
- 일반적인 정적 listener에는 annotation 구성이 더 간결하다.

```mermaid
flowchart LR
    A["RetryTopicConfigurationBuilder"] --> B["RetryTopicConfiguration"]
    C["MethodKafkaListenerEndpoint"] --> D["RetryTopicConfigurer<br />processMainAndRetryListeners"]
    B --> D
    D --> E["main endpoint 등록"]
    D --> F["retry endpoint 등록"]
    D --> G["DLT endpoint 등록"]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,C primary
    class B,D accent
    class E,F,G note
```

## 등록 시점 제약

공식 예시는 `SmartInitializingSingleton`에서 endpoint 등록을 수행한다. retry topic 자동 생성은 application context refresh **전에** 이 구성이 처리될 때만 동작한다. container를 런타임에 만들면 topic은 다른 방법으로 미리 생성해야 한다.

## 구현 연결

[RetryTopicConfigurationBuilder](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurationBuilder.java)의 `create(KafkaOperations)`가 `RetryTopicConfiguration`을 만든다. [RetryTopicConfigurer](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurer.java)의 `processMainAndRetryListeners`는 destination별 endpoint를 만들고 `KafkaListenerEndpointRegistrar.registerEndpoint`를 호출한다.

이 경로에서 topic 자동 생성이 켜져 있으면 구성기는 destination topic마다 `TopicForRetryable` bean을 등록한다. container와 endpoint를 직접 등록하는 것이지, application code가 retry topic consumer를 하나씩 구현하는 방식은 아니다.

## 출처

- [Spring Kafka 4.1.1 Reference - Programmatic Construction](https://docs.spring.io/spring-kafka/reference/retrytopic/programmatic-construction.html)
- [RetryTopicConfigurationBuilder (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurationBuilder.java)
- [RetryTopicConfigurer (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurer.java)
