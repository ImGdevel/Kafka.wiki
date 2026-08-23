# Dynamically Creating Containers

상위 문서: [Using Spring for Apache Kafka](spring-kafka-using-spring)
공식 문서: [Dynamically Creating Containers](https://docs.spring.io/spring-kafka/reference/4.1/kafka/dynamic-containers.html)
기준 버전: Spring Kafka **4.1.1**

> **동적 컨테이너 생성은 실행 중에 정해진 토픽·group ID·리스너 조합으로 Kafka 수신을 새로 시작하는 기능이다.**

## 사용 시점

애플리케이션을 시작할 때 수신 대상이 모두 정해지지 않고, 실행 중에 새 토픽 또는 소비자 그룹을 추가해야 할 때 사용한다. 예를 들어 사용자가 추가한 테넌트별 토픽을 바로 소비하거나, 요청에 따라 독립된 consumer group으로 수신을 시작하는 경우다.

정적 `@KafkaListener`는 애플리케이션 초기화 때 선언한 설정으로 컨테이너를 만든다. 반면 이 기능은 다음 두 방식으로 **새 컨테이너 인스턴스**를 만든다.

| 방식 | 선택 기준 | 만들어지는 리스너 |
| --- | --- | --- |
| `ConcurrentKafkaListenerContainerFactory#createContainer()` | 리스너 구현체와 topic/group을 코드에서 직접 조립해야 할 때 | `MessageListener` 구현체 |
| prototype 범위의 `@KafkaListener` bean | 리스너 메서드는 애너테이션 방식으로 유지하면서 인스턴스별 ID·토픽을 바꿔야 할 때 | `@KafkaListener` 메서드의 어댑터 |

<u>실행 중에 만든 컨테이너도 Consumer를 점유하고 수신을 계속한다.</u> 따라서 더 이상 필요 없을 때의 `stop()`과, 레지스트리를 사용했다면 등록 해제까지 수명 주기를 함께 설계해야 한다.

## 구성 요소와 흐름

```mermaid
flowchart LR
    A[실행 중 결정된 topic과 group]:::primary --> B[컨테이너 팩토리 또는 prototype bean]:::accent
    B --> C[MessageListenerContainer]:::accent
    C --> D[Kafka Consumer]:::primary
    D --> E[Kafka 토픽에서 레코드 수신]:::note
    E --> F[MessageListener 또는 @KafkaListener 메서드]:::primary
    G[더 이상 필요 없음]:::note --> H[stop]:::accent
    H --> I[등록되어 있으면 unregister]:::primary

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
```

두 방식 모두 최종 실행 주체는 `MessageListenerContainer`다. 컨테이너가 Consumer를 실행해 레코드를 받고, 등록된 리스너 계약을 호출한다. `@KafkaListener` 방식에서는 Spring Kafka가 애너테이션 메서드를 컨테이너가 호출할 수 있는 리스너 어댑터로 연결한다.

## 방식 1: `MessageListener`를 직접 연결

`ConcurrentKafkaListenerContainerFactory`는 런타임에 `ConcurrentMessageListenerContainer`를 만들 수 있다. 만든 뒤 `ContainerProperties`에 리스너와 group ID를 설정하고, **직접 `start()`**한다.

```java
private ConcurrentMessageListenerContainer<String, String> createContainer(
        ConcurrentKafkaListenerContainerFactory<String, String> factory,
        String topic, String group) {

    ConcurrentMessageListenerContainer<String, String> container =
            factory.createContainer(topic);
    container.getContainerProperties().setMessageListener(new MyListener());
    container.getContainerProperties().setGroupId(group);
    container.setBeanName(group);
    container.start();
    return container;
}
```

위 코드는 공식 문서 예제를 필요한 부분만 옮긴 것이다. `MyListener`는 record 리스너 계약을 구현한다.

```java
public class MyListener implements MessageListener<String, String> {

    @Override
    public void onMessage(ConsumerRecord<String, String> data) {
        // 레코드 처리
    }
}
```

`MessageListener`는 처리 계약이고, 이 방식의 대표 구현체는 `MyListener`처럼 직접 만든 클래스다. `ConcurrentMessageListenerContainer`는 대표 컨테이너 구현체이며, 설정된 동시성만큼 `KafkaMessageListenerContainer` 자식을 만들어 수신을 실행한다.

## 방식 2: prototype `@KafkaListener` bean

`@KafkaListener`가 붙은 bean을 prototype 범위로 선언하면, `ApplicationContext#getBean()`으로 새 인스턴스를 요청할 때마다 해당 인스턴스의 리스너 컨테이너가 만들어진다. 공식 예제는 bean 속성값을 SpEL `__listener`로 참조해 인스턴스별 ID와 topic을 정한다.

```java
public class MyPojo {

    private final String id;
    private final String topic;

    public MyPojo(String id, String topic) {
        this.id = id;
        this.topic = topic;
    }

    public String getId() {
        return this.id;
    }

    public String getTopic() {
        return this.topic;
    }

    @KafkaListener(id = "#{__listener.id}", topics = "#{__listener.topic}")
    public void listen(String in) {
        // 메시지 처리
    }
}
```

```java
@Bean
@Scope(ConfigurableBeanFactory.SCOPE_PROTOTYPE)
MyPojo pojo(String id, String topic) {
    return new MyPojo(id, topic);
}

applicationContext.getBean(MyPojo.class, "one", "topic2");
applicationContext.getBean(MyPojo.class, "two", "topic3");
```

`@KafkaListener`의 <u>`id`는 컨테이너의 식별자이므로 반드시 고유해야 한다.</u> 같은 ID를 다시 쓰려면 기존 컨테이너를 먼저 중지하고 레지스트리에서 제거해야 한다.

## 생성·중지·등록 해제의 관계

두 방식은 컨테이너를 만드는 방식만 다르며, 수신 종료는 컨테이너에 `stop()`을 호출한다. prototype `@KafkaListener` 방식의 컨테이너는 `KafkaListenerEndpointRegistry`가 ID로 관리하므로, ID 재사용이 필요하면 `unregisterListenerContainer(id)`를 호출할 수 있다.

```java
MessageListenerContainer container = registry.getListenerContainer("one");
if (container != null) {
    container.stop();
    registry.unregisterListenerContainer("one");
}
```

**`unregisterListenerContainer()`는 컨테이너를 중지하지 않는다.** 이 메서드는 레지스트리의 ID 매핑만 제거한다. 따라서 실행 중인 컨테이너를 먼저 `stop()`하지 않으면 Consumer 수신이 계속될 수 있다.

## 라이브러리 소스 확인

[`ConcurrentKafkaListenerContainerFactory#createContainer(String...)`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/ConcurrentKafkaListenerContainerFactory.java)는 전달받은 topic들로 `ContainerProperties`를 만들고, [`ConcurrentMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ConcurrentMessageListenerContainer.java)를 생성한다. 즉 팩토리는 새 컨테이너의 공통 설정을 적용하는 생성 지점이고, 호출한 코드는 리스너·group ID를 채운 뒤 시작할 책임이 있다.

prototype `@KafkaListener` 경로에서는 [`KafkaListenerAnnotationBeanPostProcessor`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java)가 애너테이션을 endpoint로 바꾸고, [`KafkaListenerEndpointRegistry`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistry.java#L205-L264)가 팩토리로 컨테이너를 생성해 ID로 보관한다.

```java
MessageListenerContainer container = createListenerContainer(endpoint, factory);
this.listenerContainers.put(id, container);
```

같은 레지스트리의 [`unregisterListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistry.java#L289-L292)는 다음처럼 map에서만 제거한다.

```java
public MessageListenerContainer unregisterListenerContainer(String id) {
    return this.listenerContainers.remove(id);
}
```

## 참고

- [공식 Reference: Dynamically Creating Containers](https://docs.spring.io/spring-kafka/reference/4.1/kafka/dynamic-containers.html)
- [공식 동적 컨테이너 예제 소스](https://github.com/spring-projects/spring-kafka/tree/v4.1.1/spring-kafka-docs/src/main/java/org/springframework/kafka/jdocs/dynamic)
- [Message Listener Containers](spring-kafka-message-listener-containers)
- [`@KafkaListener` Lifecycle Management](spring-kafka-listener-lifecycle-management)
