# Starting `@KafkaListener`s in Sequence

상위 문서: [Receiving Messages](spring-kafka-receiving-messages)
공식 문서: [Starting `@KafkaListener`s in Sequence](https://docs.spring.io/spring-kafka/reference/4.1/kafka/receiving-messages/sequencing.html)
기준 버전: Spring Kafka **4.1.1**

> **`ContainerGroupSequencer`는 먼저 준비되어야 하는 리스너 그룹이 모두 idle 상태가 된 뒤, 다음 `@KafkaListener` 그룹을 시작한다.**

## 사용 시점

다른 토픽을 처리하기 전에 특정 토픽의 기존 레코드를 모두 반영해야 할 때 사용한다. 공식 문서의 예처럼, compacted topic의 내용을 메모리에 적재한 뒤 그 상태를 사용하는 다른 토픽의 처리를 시작하는 경우가 대표적이다.

이 기능은 **레코드 처리 순서를 보장하는 기능이 아니다.** 그룹 안의 컨테이너가 idle이 된 시점에 다음 그룹을 시작하는 *시작 순서 제어*다. 같은 파티션의 레코드 순서나 그룹 간 처리 완료 보장이 목적이라면 [Message Listener Containers](spring-kafka-message-listener-containers)의 파티션·동시성 모델과 별도로 설계해야 한다.

## 선언과 그룹 순서

`@KafkaListener`의 `containerGroup`에 같은 이름을 지정해 컨테이너를 그룹으로 묶고, `ContainerGroupSequencer` 생성자에 그룹명을 **시작할 순서대로** 전달한다. `KafkaListenerEndpointRegistry`는 등록된 리스너 컨테이너를 찾기 위해 필요하다.

```java
@KafkaListener(id = "load-1", topics = "catalog", containerGroup = "load")
void loadCatalog(String value) {
}

@KafkaListener(id = "process-1", topics = "orders", containerGroup = "process")
void processOrders(String value) {
}

@Bean
ContainerGroupSequencer sequencer(KafkaListenerEndpointRegistry registry) {
    return new ContainerGroupSequencer(registry, 5_000, "load", "process");
}
```

두 번째 인수 `5_000`은 컨테이너에 별도 값이 없을 때 적용할 idle event 간격(ms)이다. 위 구성에서는 `load`가 먼저 시작되고, `load`의 모든 컨테이너가 idle이 된 뒤 `process`가 시작된다.

```mermaid
flowchart LR
    S[ContainerGroupSequencer 시작] --> G1[load 그룹 컨테이너 시작]
    G1 --> R1[catalog 레코드 처리]
    R1 --> I1[모든 load 컨테이너 idle]
    I1 --> X1[load 그룹 중지]
    X1 --> G2[process 그룹 컨테이너 시작]
    G2 --> R2[orders 레코드 처리]
    R2 --> I2[마지막 그룹 idle]
    I2 --> K[기본값: process는 계속 실행]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class S,G1,G2 accent
    class R1,R2 primary
    class I1,I2,X1,K note
```

## 공식 동작

애플리케이션 컨텍스트 초기화 중 sequencer는 지정된 그룹의 컨테이너에 `autoStartup=false`를 설정하고, `idleEventInterval`이 없는 컨테이너에는 생성자에서 전달한 기본 idle 간격을 설정한다. 이후 sequencer가 시작되면 첫 번째 그룹만 시작한다.

`ListenerContainerIdleEvent`를 받으면 해당 자식 컨테이너를 중지한다. `ConcurrentMessageListenerContainer`라면 자식 컨테이너가 모두 중지된 후 부모 컨테이너도 중지한다. 현재 그룹의 모든 컨테이너가 중지되면 다음 그룹을 시작한다. 그룹 수와 그룹당 컨테이너 수에는 제한이 없다.

마지막 그룹은 idle이어도 기본적으로 중지하지 않는다. 마지막 그룹도 중지하려면 <u>`setStopLastGroupWhenIdle(true)`</u>를 설정한다.

```java
sequencer.setStopLastGroupWhenIdle(true);
```

## 구성 요소와 내부 호출

| 구성 요소 | 역할 |
| --- | --- |
| [`ContainerGroupSequencer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ContainerGroupSequencer.java) | 그룹 순서를 보관하고 idle 이벤트를 받아 컨테이너를 중지·다음 그룹을 시작한다. |
| [`ContainerGroup`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ContainerGroup.java) | 같은 `containerGroup`에 속한 `MessageListenerContainer`의 집합이다. `start()`와 `stop()`으로 구성 컨테이너를 함께 제어한다. |
| [`ListenerContainerIdleEvent`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/event/ListenerContainerIdleEvent.java) | 설정한 시간 동안 레코드를 받지 못한 컨테이너가 발행하는 이벤트다. sequencer가 다음 단계로 넘어갈 판단 신호로 사용한다. |

`ContainerGroupSequencer`는 `ApplicationListener<ListenerContainerIdleEvent>`와 `SmartLifecycle`을 구현한다. 즉, 컨테이너를 polling하는 구현체가 아니라 **컨테이너가 발행한 idle 이벤트를 받아 시작·중지 순서를 조정하는 조정자**다.

소스의 핵심 분기는 현재 그룹 소속 컨테이너의 idle 이벤트인지와 다음 그룹이 남았는지(또는 마지막 그룹 중지 옵션)를 확인하는 부분이다.

```java
if (this.running && inCurrentGroup
        && (Objects.requireNonNull(this.iterator).hasNext() || this.stopLastGroupWhenIdle)) {
    this.executor.execute(() -> container.stop(() -> {
        if (!parent.isChildRunning()) {
            this.executor.execute(() -> stopParentAndCheckGroup(parent));
        }
    }));
}
```

부모 컨테이너가 중지된 뒤 `currentGroup.allStopped()`가 참이면, 구현체는 iterator의 다음 `ContainerGroup`을 꺼내 `start()`한다. [이벤트 처리와 다음 그룹 시작 코드](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ContainerGroupSequencer.java#L120-L166)에서 이 호출 흐름을 확인할 수 있다.

### 4.1.1 소스에서 확인할 점

Reference는 모든 대상 컨테이너의 `autoStartup`을 `false`로 설정한다고 설명한다. 다만 4.1.1의 `initialize()` 구현을 그대로 보면 `idleEventInterval`이 `null`인 경우에만 기본 간격 설정과 `container.setAutoStartup(false)`를 같은 조건문 안에서 호출한다. 즉, idle 간격을 이미 명시한 컨테이너에는 이 메서드가 `autoStartup`을 다시 설정하지 않는다. 이는 문서 서술만으로는 드러나지 않는 구현 세부사항이며, 해당 조합을 사용할 때는 [초기화 코드](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ContainerGroupSequencer.java#L194-L214)를 확인해야 한다.

## 설정과 제약

- sequencer에 전달하는 그룹명은 `containerGroup` 값과 일치해야 하며, 순서가 곧 시작 순서다.
- idle event가 순차 전환의 기준이므로, <u>`idleEventInterval`</u>은 “기존 데이터 처리가 끝났다고 판단할 만큼 새 메시지가 없었던 시간”으로 정해야 한다. 너무 짧으면 아직 유입될 수 있는 메시지 사이에서 다음 그룹이 시작될 수 있다.
- 컨테이너에 이미 `idleEventInterval`이 있으면 공식 문서 기준으로 해당 값을 유지한다. 기본 간격은 없는 경우에만 적용한다.
- **4.1.1 소스에서는 idle 간격이 이미 설정된 컨테이너에 `autoStartup=false`를 자동 적용하지 않는다.** 순차 시작을 의도했다면 이 구현 조건을 반드시 확인한다.
- `containerGroup` 이름의 `Collection<MessageListenerContainer>` 빈 방식은 deprecated다. 현재는 그룹명에 `.group`을 붙인 `ContainerGroup` 빈을 사용한다. 예를 들어 `load` 그룹은 `load.group` 빈으로 제공된다.

## 참고

- [공식 Reference: Starting `@KafkaListener`s in Sequence](https://docs.spring.io/spring-kafka/reference/4.1/kafka/receiving-messages/sequencing.html)
- [ContainerGroupSequencer 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ContainerGroupSequencer.java)
- [ContainerGroup 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ContainerGroup.java)
