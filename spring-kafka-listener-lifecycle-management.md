# `@KafkaListener` Lifecycle Management

상위 문서: [Receiving Messages](spring-kafka-receiving-messages)
공식 문서: [`@KafkaListener` Lifecycle Management](https://docs.spring.io/spring-kafka/reference/4.1/kafka/receiving-messages/kafkalistener-lifecycle.html)
기준 버전: Spring Kafka **4.1.1**

> **`@KafkaListener` 생명주기 관리는 등록된 리스너 컨테이너를 시작하거나 멈춰, 해당 리스너의 Kafka 메시지 수신을 제어하는 기능이다.**

## 사용 시점

애플리케이션이 시작되었다고 해서 모든 `@KafkaListener`가 곧바로 메시지를 받아서는 안 되는 경우에 사용한다. 예를 들어, 수신에 필요한 다른 구성 요소가 준비된 뒤에만 소비를 시작하거나 특정 리스너만 일시적으로 중지해야 할 때다.

`@KafkaListener`의 수신 제어는 리스너 메서드 자체가 아니라 <u>해당 메서드에 연결된 `MessageListenerContainer`</u>를 대상으로 한다. 하나의 리스너만 제어하려면 ID로 컨테이너를 찾고, 등록된 모든 애너테이션 리스너를 함께 제어하려면 레지스트리를 사용한다.

## 공식 동작

`@KafkaListener`로 생성된 리스너 컨테이너는 애플리케이션 컨텍스트의 bean이 아니다. Spring Kafka가 자동 선언하는 인프라 bean인 [`KafkaListenerEndpointRegistry`](https://docs.spring.io/spring-kafka/docs/4.1.1/api/org/springframework/kafka/config/KafkaListenerEndpointRegistry.html)에 등록되고, 이 레지스트리가 컨테이너의 생명주기를 관리한다.

- `autoStartup=true`인 컨테이너는 레지스트리가 자동 시작한다.
- `@KafkaListener`의 `autoStartup` 속성은 컨테이너 팩토리에 설정한 기본값을 **해당 리스너에 한해** 덮어쓴다.
- 레지스트리의 `start()`와 `stop()`은 등록된 컨테이너 전체를 시작하거나 중지한다.
- `id`로 얻은 개별 컨테이너의 `start()`와 `stop()`은 그 리스너의 수신만 제어한다.
- 모든 컨테이너 팩토리가 만든 컨테이너의 `phase`는 같아야 한다. phase가 다르면 레지스트리가 생명주기 순서를 일관되게 관리할 수 없다.

```java
@KafkaListener(id = "ordersListener", topics = "orders", autoStartup = "false")
public void listen(String order) {
    // 메시지 처리
}
```

위 리스너는 애플리케이션 컨텍스트 초기화 때 자동 시작하지 않는다. 이후 레지스트리에서 `ordersListener` 컨테이너를 찾아 시작할 수 있다.

```java
registry.getListenerContainer("ordersListener").start();
```

`getListenerContainer(id)`의 결과는 해당 ID가 없으면 `null`일 수 있다. 따라서 ID가 등록되어 있다는 전제가 없으면 null 여부를 확인해야 한다.

## 구성 요소와 호출 흐름

```mermaid
flowchart LR
    A[@KafkaListener 메서드]:::primary --> B[KafkaListenerAnnotationBeanPostProcessor]:::accent
    B --> C[KafkaListenerEndpoint]:::note
    C --> D[KafkaListenerEndpointRegistry]:::accent
    D --> E[MessageListenerContainer]:::primary
    E --> F[Kafka Consumer 수신 시작 또는 중지]:::note
    G[registry 또는 id로 찾은 container]:::primary --> D

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
```

1. [`KafkaListenerAnnotationBeanPostProcessor`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java)가 `@KafkaListener` 메서드를 찾아 endpoint를 구성한다.
2. endpoint는 리스너 컨테이너 팩토리를 통해 `MessageListenerContainer`가 된다.
3. [`KafkaListenerEndpointRegistry`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistry.java)가 컨테이너를 ID로 등록하고 `SmartLifecycle` 규칙에 따라 시작·중지를 수행한다.
4. 실제 컨테이너 구현체인 [`KafkaMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java) 또는 [`ConcurrentMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ConcurrentMessageListenerContainer.java)가 Consumer를 시작하거나 중지한다.

즉, `@KafkaListener`는 처리 메서드를 등록하는 선언이고, `KafkaListenerEndpointRegistry`는 그 선언으로 만들어진 컨테이너를 찾아 생명주기를 조정하는 관리 지점이다.

## 컨테이너 조회 범위

| API | 반환 범위 |
| --- | --- |
| `getListenerContainer(String id)` | 레지스트리가 관리하는 특정 컨테이너 하나 |
| `getListenerContainers()` | 레지스트리가 관리하는 컨테이너 전체 |
| `getAllListenerContainers()` | 레지스트리 관리 컨테이너와 애플리케이션 컨텍스트에 bean으로 선언한 컨테이너 전체 |
| `getListenerContainersMatching(...)` | ID 또는 ID·컨테이너 조건에 맞는 레지스트리 관리 컨테이너 전체 |

레지스트리는 자신이 관리하는 컨테이너만 생명주기 제어한다. `MessageListenerContainer`를 애플리케이션 bean으로 직접 선언한 경우에는 레지스트리 관리 대상이 아니며, 애플리케이션 컨텍스트에서 가져와야 한다. `getAllListenerContainers()`는 초기화된 prototype bean은 포함하지만, 아직 생성되지 않은 lazy bean을 초기화하지는 않는다.

`getListenerContainersMatching(...)`의 두 오버로드는 Spring Kafka 3.2에서 추가되었다. 하나는 ID만 받는 `Predicate<String>`이고, 다른 하나는 ID와 컨테이너 상태를 함께 받는 `BiPredicate<String, MessageListenerContainer>`다.

```java
Collection<MessageListenerContainer> runningRetryListeners =
        registry.getListenerContainersMatching(
                (id, container) -> id.startsWith("orders-retry-") && container.isRunning());
```

## 컨텍스트 초기화 이후 등록

`SmartLifecycle`에서 `autoStartup`은 애플리케이션 컨텍스트 초기화 중에만 고려된다. 따라서 컨텍스트가 refresh된 뒤 endpoint를 등록하면 기본적으로 `autoStartup=false`여도 컨테이너가 즉시 시작한다. prototype scope의 `@KafkaListener` bean 인스턴스를 컨텍스트 초기화 후 생성하는 경우가 이에 해당한다.

이 경우 <u>`KafkaListenerEndpointRegistry#setAlwaysStartAfterRefresh(false)`</u>로 바꾸면, 늦게 등록된 컨테이너에도 각 컨테이너의 `autoStartup` 값을 적용할 수 있다. 이 속성은 Spring Kafka 2.8.7부터 제공된다.

## 라이브러리 소스 확인

`KafkaListenerEndpointRegistry`는 `SmartLifecycle`을 구현하며, endpoint와 팩토리로 컨테이너를 만들고 ID를 키로 보관한다. [등록 구현](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistry.java#L205-L264)에서 컨테이너 생성과 ID 중복 검사를 확인할 수 있다.

```java
MessageListenerContainer container = createListenerContainer(endpoint, factory);
this.listenerContainers.put(id, container);
if (startImmediately) {
    startIfNecessary(container);
}
```

레지스트리의 `start()`는 보관한 모든 컨테이너에 `startIfNecessary()`를 적용하고, `stop()`은 모든 컨테이너에 `stop()`을 호출한다. [시작·중지 구현](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistry.java#L374-L432)이 이 호출 주체를 보여 준다.

개별 컨테이너는 `MessageListenerContainer` 계약의 `start()`와 `stop()`을 구현한다. 대표 구현체의 공통 기반인 [`AbstractMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/AbstractMessageListenerContainer.java#L545-L600)는 `start()`에서 리스너 계약과 group ID를 확인한 후 구체 구현의 `doStart()`를 호출한다. 따라서 레지스트리가 호출한 `start()`는 최종적으로 Consumer 수신을 시작하는 컨테이너 구현으로 이어진다.

## 참고

- [공식 Reference: `@KafkaListener` Lifecycle Management](https://docs.spring.io/spring-kafka/reference/4.1/kafka/receiving-messages/kafkalistener-lifecycle.html)
- [KafkaListenerEndpointRegistry Javadoc](https://docs.spring.io/spring-kafka/docs/4.1.1/api/org/springframework/kafka/config/KafkaListenerEndpointRegistry.html)
- [Spring Kafka 4.1.1 KafkaListenerEndpointRegistry 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistry.java)
