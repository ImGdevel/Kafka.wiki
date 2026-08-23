# Container Thread Naming

상위 문서: [Receiving Messages](spring-kafka-receiving-messages)

공식 문서: [Container Thread Naming](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/container-thread-naming.html)

**문서 기준: Spring for Apache Kafka 4.1.1**

> **한 줄: 리스너 컨테이너는 Kafka 메시지를 받는 스레드의 이름을 정하며, 필요하면 컨테이너 ID를 바탕으로 그 이름을 바꿀 수 있다.**

## 사용 시점

- 여러 리스너 컨테이너가 실행되어 로그·스레드 덤프에서 어느 consumer가 동작하는지 구분해야 할 때 사용한다.
- executor가 만든 기본 이름 대신 리스너 ID처럼 식별 가능한 이름을 사용해야 할 때 `changeConsumerThreadName`과 `threadNameSupplier`를 설정한다.
- 스레드 수나 `concurrency`를 조절하는 기능은 아니다. **이 설정은 consumer가 실행되는 스레드의 이름만 변경한다.**

## 공식 동작

`TaskExecutor`가 consumer와 listener를 실행한다. `ConcurrentMessageListenerContainer`에서는 `concurrency`의 consumer마다 executor 스레드 하나가 필요하다. 따라서 여러 컨테이너에서 executor를 공유하는 경우, 전체 concurrency를 처리할 만큼의 스레드를 제공해야 한다.

executor를 설정하지 않으면 컨테이너마다 `SimpleAsyncTaskExecutor`를 사용한다. 기본 이름의 형식은 다음과 같다.

| 컨테이너 | 기본 스레드 이름 |
| --- | --- |
| 일반 컨테이너 | `<beanName>-C-<n>` |
| `ConcurrentMessageListenerContainer`의 consumer `m` | `<beanName>-<m>-C-<n>` |

`n`은 컨테이너가 시작될 때마다 증가한다. 예를 들어 bean 이름이 `container`이면 최초 시작에서는 `container-0-C-1`, 재시작 뒤에는 `container-0-C-2`처럼 된다.

버전 3.0.1부터는 어떤 executor를 사용하더라도 다음 두 속성으로 이름을 변경할 수 있다.

- `changeConsumerThreadName`: `true`일 때 이름 변경을 활성화한다. 기본값은 `false`다.
- `threadNameSupplier`: `Function<MessageListenerContainer, String>`이다. 기본 구현은 컨테이너의 `listenerId`를 반환한다.

<u>`threadNameSupplier`만 설정해도 이름은 바뀌지 않는다. `changeConsumerThreadName=true`가 함께 필요하다.</u>

## 처리 흐름

```mermaid
flowchart LR
    container[KafkaMessageListenerContainer 시작] --> executor[TaskExecutor가 consumer 작업 실행]
    executor --> initialize[ListenerConsumer 초기화]
    initialize --> enabled{changeConsumerThreadName?}
    enabled -- false --> original[executor 기본 스레드 이름 유지]
    enabled -- true --> supplier[threadNameSupplier에 컨테이너 전달]
    supplier --> renamed[반환값으로 현재 스레드 이름 변경]
    original --> consume[Kafka Consumer와 메시지 리스너 실행]
    renamed --> consume
```

## 라이브러리 소스 확인

[AbstractMessageListenerContainer](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/AbstractMessageListenerContainer.java)는 이 설정을 보관하는 추상 기반 클래스다. 기본 supplier는 `getListenerId()`를 반환한다.

```java
private boolean changeConsumerThreadName;

private Function<MessageListenerContainer, String> threadNameSupplier =
        container -> container.getListenerId();
```

대표 구현체인 [KafkaMessageListenerContainer](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java)는 시작 시 `ListenerConsumer`를 executor에 제출한다. 그 뒤 `ListenerConsumer.initialize()`가 설정을 검사하고, 활성화된 경우 현재 consumer 스레드의 이름을 supplier 반환값으로 바꾼다.

```java
if (KafkaMessageListenerContainer.this.thisOrParentContainer.isChangeConsumerThreadName()) {
    Thread.currentThread().setName(
            KafkaMessageListenerContainer.this.thisOrParentContainer.getThreadNameSupplier()
                    .apply(KafkaMessageListenerContainer.this));
}
```

호출 관계는 `KafkaMessageListenerContainer` → `TaskExecutor` → `ListenerConsumer.initialize()` → `threadNameSupplier.apply(container)` → `Thread.currentThread().setName(...)`이다. `ConcurrentMessageListenerContainer`가 만든 하위 `KafkaMessageListenerContainer`도 같은 초기화 경로를 사용한다.

## 참고

- [Spring Kafka Reference: Container Thread Naming](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/container-thread-naming.html)
- [Spring Kafka 4.1.1 AbstractMessageListenerContainer source](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/AbstractMessageListenerContainer.java)
- [Spring Kafka 4.1.1 KafkaMessageListenerContainer source](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java)
