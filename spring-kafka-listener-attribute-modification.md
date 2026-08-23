# `@KafkaListener` Attribute Modification

상위 문서: [Receiving Messages](spring-kafka-receiving-messages)
공식 문서: [`@KafkaListener` Annotation - Annotation Properties](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/listener-annotation.html#annotation-properties)
기준 버전: Spring Kafka **4.1.1**

> **`@KafkaListener` 속성은 공통 container factory 설정을 바꾸지 않고, 특정 리스너 하나의 consumer·컨테이너 설정만 덮어쓴다.**

## 사용 시점

여러 리스너가 하나의 `KafkaListenerContainerFactory`를 공유하지만, 특정 리스너에만 다른 consumer 그룹, poll 제한, 동시성 또는 시작 여부가 필요할 때 사용한다. 예를 들어 대부분의 리스너는 factory 기본 `max.poll.records`를 쓰되, 처리 시간이 긴 한 리스너만 더 작은 값을 써야 하는 경우다.

공통 정책을 바꾸려면 factory 설정을 변경한다. 반대로 한 리스너만 달라야 하면 애너테이션 속성을 사용한다. **`properties`는 해당 리스너가 생성하는 consumer에만 적용되며 factory 자체를 변경하지 않는다.**

## 무엇을 바꿀 수 있는가

| 목적 | 속성 | 결과 |
| --- | --- | --- |
| consumer group 지정 | `groupId` | 이 리스너의 `group.id`를 factory 설정보다 우선한다. |
| container ID와 group의 관계 제어 | `id`, `idIsGroup` | 기본적으로 `id`가 `group.id`가 된다. `idIsGroup = false`면 factory의 `group.id`를 유지한다. |
| consumer client ID 지정 | `clientIdPrefix` | factory의 `client.id`를 대체하는 접두어다. concurrency가 있으면 `-n` 접미사가 붙는다. |
| consumer 속성별 덮어쓰기 | `properties` | factory의 같은 consumer 속성을 이 리스너에 한해 덮어쓴다. |
| 병렬 container 수 | `concurrency` | factory 기본 concurrency를 이 리스너에 한해 덮어쓴다. |
| 자동 시작 여부 | `autoStartup` | factory 기본 auto-start 설정을 이 리스너에 한해 덮어쓴다. |

`groupId`가 없고 `idIsGroup`이 기본값 `true`이며 `id`가 있으면, `id`가 group ID로 사용된다. 따라서 `id`는 단순한 컨테이너 식별자라고만 보면 안 된다. **컨테이너 ID와 consumer group을 분리하려면 `groupId`를 명시하거나 `idIsGroup = false`를 지정해야 한다.**

```java
@KafkaListener(
        id = "invoice-listener",             // container ID
        groupId = "invoice-processors",      // consumer group
        clientIdPrefix = "invoice-consumer",
        concurrency = "3",
        autoStartup = "${invoice.listener.enabled:true}",
        topics = "invoices",
        properties = {
                "max.poll.interval.ms:60000",
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG + "=100"
        })
void receive(String invoice) {
    // 메시지 처리
}
```

위 선언은 factory의 기본값을 바꾸지 않는다. 이 endpoint에서 만든 consumer에만 `max.poll.interval.ms`와 `max.poll.records`가 적용되고, 세 개의 consumer container가 `invoice-consumer-0`부터의 client ID로 생성된다.

## `properties`의 범위와 제약

`properties`는 Java `Properties` 형식의 문자열 배열이다. 각 항목은 `key=value`, `key:value`, `key value` 중 하나로 쓴다. property placeholder `${...}`와 SpEL `#{...}`도 쓸 수 있으며, SpEL은 `String`, `String[]`, `Collection<String>`으로 해석되어야 한다.

```java
@KafkaListener(
        id = "slow-handler",
        topics = "orders",
        properties = {
                "max.poll.interval.ms:60000",
                "max.poll.records=100"
        })
void receive(String order) { }
```

<u>`properties`에 `group.id`와 `client.id`를 넣어도 적용되지 않는다.</u> 두 속성은 각각 `groupId`와 `clientIdPrefix`로 지정해야 한다. 이는 consumer 식별·그룹 설정이 다른 endpoint 속성과 충돌하지 않도록 Spring Kafka가 별도 경로로 처리하기 때문이다.

## 구성 요소와 적용 흐름

```mermaid
flowchart LR
    A[@KafkaListener attributes] --> B[KafkaListenerAnnotationBeanPostProcessor]
    B --> C[MethodKafkaListenerEndpoint]
    C --> D[KafkaListenerContainerFactory]
    D --> E[ContainerProperties]
    E --> F[ConsumerFactory]
    F --> G[KafkaConsumer for this listener]
```

애플리케이션 시작 시 `KafkaListenerAnnotationBeanPostProcessor`가 애너테이션 값을 해석한다. `groupId`, `clientIdPrefix`, `concurrency`, `autoStartup`, `properties`를 `MethodKafkaListenerEndpoint`에 저장하고, `KafkaListenerContainerFactory`가 endpoint 값으로 container와 consumer를 만든다. 즉 속성 변경은 메시지가 들어올 때가 아니라 **리스너 container를 만들기 전에** 결정된다.

## 라이브러리 소스 확인

[`KafkaListener`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListener.java)는 속성의 선언 계약이다. 실제 해석 구현체는 [`KafkaListenerAnnotationBeanPostProcessor`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java)다. 이 구현체는 `processKafkaListenerAnnotation(...)`에서 `endpoint.setGroupId(...)`, `setClientIdPrefix(...)`, `setConcurrency(...)`, `setAutoStartup(...)`, `setConsumerProperties(...)`를 호출한다.

```java
endpoint.setGroupId(getEndpointGroupId(kafkaListener, endpoint.getId()));
endpoint.setClientIdPrefix(resolveExpressionAsString(kafkaListener.clientIdPrefix(), "clientIdPrefix"));
endpoint.setConcurrency(resolveExpressionAsInteger(concurrency, "concurrency"));
resolveKafkaProperties(endpoint, kafkaListener.properties());
```

[`ConcurrentKafkaListenerContainerFactory`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/ConcurrentKafkaListenerContainerFactory.java)의 기반 클래스인 [`AbstractKafkaListenerContainerFactory`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerContainerFactory.java)는 endpoint의 group ID, client ID prefix, consumer properties를 새 container의 `ContainerProperties`에 복사한다. 이어 [`KafkaMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java)가 `ConsumerFactory.createConsumer(...)`에 전달한다.

기본 구현체인 [`DefaultKafkaConsumerFactory`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/DefaultKafkaConsumerFactory.java)는 consumer 설정을 병합할 때 `properties`의 `group.id`와 `client.id`를 제외한다. 그러므로 이 두 값을 `properties`로 우회해 변경할 수 없다.

## 참고

- [공식 `@KafkaListener` Annotation 문서](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/listener-annotation.html)
- [`@KafkaListener` Javadoc](https://docs.spring.io/spring-kafka/api/org/springframework/kafka/annotation/KafkaListener.html)
- [`@KafkaListener` Annotation](spring-kafka-listener-annotation)
- [Message Listener Containers](spring-kafka-message-listener-containers)
