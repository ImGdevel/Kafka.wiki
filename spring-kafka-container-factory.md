# Container Factory

상위 문서: [Using Spring for Apache Kafka](spring-kafka-using-spring)
공식 문서: [Container factory](https://docs.spring.io/spring-kafka/reference/4.1/kafka/container-factory.html)
기준 버전: Spring Kafka **4.1.1**

> **컨테이너 팩토리는 공통 수신 설정을 복사해 리스너 컨테이너를 만들고, 그 컨테이너가 Kafka 메시지를 리스너로 전달하게 한다.**

## 사용 시점

여러 `@KafkaListener`가 같은 Consumer·ack·오류 처리·동시성 같은 수신 정책을 공유해야 할 때 `ConcurrentKafkaListenerContainerFactory`를 사용한다. 애너테이션 방식에서는 이 팩토리가 각 리스너 메서드용 컨테이너를 생성한다.

또한 애너테이션 없이도 같은 설정을 바탕으로 컨테이너를 직접 만들 수 있다. <u>직접 만든 컨테이너는 endpoint registry에 등록되지 않는다.</u> 애플리케이션 수명 주기에 맞춰 관리하려면 공식 문서처럼 `@Bean`으로 선언한다.

## 어떤 컨테이너를 만드는가

대표 구현체인 [`ConcurrentKafkaListenerContainerFactory`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/ConcurrentKafkaListenerContainerFactory.java)는 [`KafkaListenerContainerFactory`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerContainerFactory.java)를 구현하며, [`ConcurrentMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ConcurrentMessageListenerContainer.java)를 생성한다.

`ConcurrentMessageListenerContainer`는 설정한 동시성만큼 자식 `KafkaMessageListenerContainer`를 만들 수 있는 컨테이너다. 즉 factory는 Consumer 자체나 메시지 처리 메서드가 아니라, **메시지를 받는 컨테이너를 만드는 설정 템플릿**이다.

| factory에 두는 공통 설정 | 생성된 컨테이너에서의 역할 |
| --- | --- |
| `ConsumerFactory` | 각 컨테이너가 Kafka Consumer를 만들 때 사용한다. |
| `getContainerProperties()` | ack mode, poll timeout 등 컨테이너 속성의 템플릿이다. 생성 시 새 `ContainerProperties`로 복사된다. |
| `setConcurrency()` | `ConcurrentMessageListenerContainer`가 만들 자식 Consumer/컨테이너 수의 기본값이다. |
| `setCommonErrorHandler()` | record와 batch 리스너의 오류 처리를 위한 공통 handler를 컨테이너에 설정한다. |
| `setContainerCustomizer()` | 생성·초기화가 끝난 **모든** 컨테이너에 적용할 후처리 함수다. |

## `@KafkaListener`와 직접 생성의 흐름

```mermaid
flowchart LR
    A[@KafkaListener method]:::primary --> B[KafkaListenerAnnotationBeanPostProcessor]:::accent
    B --> C[KafkaListenerEndpointRegistry]:::accent
    C --> D[ConcurrentKafkaListenerContainerFactory]:::primary
    D --> E[ConcurrentMessageListenerContainer]:::accent
    E --> F[KafkaMessageListenerContainer and Kafka Consumer]:::note
    F --> G[Message listener adapter]:::note
    G --> H[Listener method]:::primary

    I[createContainer topics]:::primary --> D
    D --> J[ConcurrentMessageListenerContainer]:::accent
    J --> K[Application sets MessageListener]:::note

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
```

애너테이션 경로에서 `KafkaListenerAnnotationBeanPostProcessor`는 리스너 메서드를 endpoint로 만들고, `KafkaListenerEndpointRegistry`가 해당 endpoint와 factory로 컨테이너를 만든 뒤 관리한다. 이 경로에서는 endpoint가 메시지 리스너 어댑터를 컨테이너에 연결한다.

반면 `createContainer(...)`는 topic·pattern·명시 파티션으로 빈 컨테이너를 만들 뿐이다. 따라서 호출자가 `setMessageListener(...)`를 설정해야 한다.

## 직접 컨테이너 만들기

공식 문서의 `createContainer("topic1", "topic2")`는 여러 토픽을 구독할 `ConcurrentMessageListenerContainer`를 만든다.

```java
@Bean
ConcurrentMessageListenerContainer<String, String> additionalContainer(
        ConcurrentKafkaListenerContainerFactory<String, String> factory) {

    ConcurrentMessageListenerContainer<String, String> container =
            factory.createContainer("topic1", "topic2");
    container.setMessageListener((MessageListener<String, String>) record -> {
        // record 처리
    });
    return container;
}
```

`createContainer`는 `String... topics` 외에도 `Pattern topicPattern`, `TopicPartitionOffset... topicsAndPartitions`를 받는다. 후자의 두 방식도 각각 패턴 구독 또는 특정 파티션 직접 할당을 지정할 뿐, 리스너 등록 책임은 호출자에게 남는다.

## 생성 이후의 맞춤 설정

factory 전체에 적용할 설정은 `ContainerCustomizer`로 둔다. 이는 container를 생성하고 factory·endpoint 설정을 반영한 **뒤** 실행된다.

```java
factory.setContainerCustomizer(container -> {
    // 이 factory가 만든 모든 container에 적용
});
```

특정 `@KafkaListener` 하나에만 생성 후 변경이 필요하면 `ContainerPostProcessor` Bean을 만들고, 애너테이션의 `containerPostProcessor`에 Bean 이름을 지정한다. **factory customizer는 모든 대상, post processor는 하나의 endpoint가 대상**이라는 차이가 있다.

```java
@Bean
ContainerPostProcessor<String, String,
        AbstractMessageListenerContainer<String, String>> customContainerPostProcessor() {
    return container -> {
        // 이 post processor를 지정한 listener container에만 적용
    };
}

@KafkaListener(topics = "orders", containerPostProcessor = "customContainerPostProcessor")
void listen(String value) {
}
```

## 라이브러리 소스 확인

`ConcurrentKafkaListenerContainerFactory#createContainerInstance`는 endpoint의 대상이 명시 파티션이면 그 파티션으로, topic 목록이면 그 topic으로, 그렇지 않으면 topic pattern으로 `ContainerProperties`를 만들고 `ConcurrentMessageListenerContainer`를 반환한다. 구현의 핵심은 다음과 같다.

```java
ContainerProperties properties = new ContainerProperties(topics.toArray(new String[0]));
return new ConcurrentMessageListenerContainer<>(getConsumerFactory(), properties);
```

이후 기반 구현체인 [`AbstractKafkaListenerContainerFactory#createListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerContainerFactory.java#L318-L337)는 다음 순서로 동작한다.

1. `createContainerInstance(endpoint)`로 대상에 맞는 컨테이너를 생성한다.
2. endpoint에 맞는 메시지 converter를 사용해 `endpoint.setupListenerContainer(...)`를 호출한다. 이 단계가 메시지 리스너를 연결한다.
3. factory의 `ContainerProperties`와 error handler 등을 `initializeContainer(...)`에서 복사·설정한다.
4. `ContainerCustomizer`, 이어서 endpoint별 `ContainerPostProcessor`를 적용한다.

```java
endpoint.setupListenerContainer(instance, this.recordMessageConverter);
initializeContainer(instance, endpoint);
customizeContainer(instance, endpoint);
```

따라서 customizer는 리스너를 등록하기 전의 hook이 아니라, **리스너와 공통 설정이 반영된 컨테이너를 마지막으로 조정하는 hook**이다. 직접 생성 경로도 같은 `initializeContainer`와 `customizeContainer`를 거치지만, endpoint의 리스너 연결 단계는 없다.

## 참고

- [공식 Reference: Container factory](https://docs.spring.io/spring-kafka/reference/4.1/kafka/container-factory.html)
- [ConcurrentKafkaListenerContainerFactory 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/ConcurrentKafkaListenerContainerFactory.java)
- [AbstractKafkaListenerContainerFactory 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerContainerFactory.java)
