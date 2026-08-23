# Topic Naming

공식 문서: [Topic Naming](https://docs.spring.io/spring-kafka/reference/retrytopic/topic-naming.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄 요약:** retry와 DLT 토픽은 원본 토픽 뒤에 suffix와 delay 또는 index를 붙여 만들며, 같은 delay는 기본적으로 하나의 retry topic을 재사용한다.

## 기본 이름

기본 suffix는 retry가 `-retry`, DLT가 `-dlt`다. 예를 들어 `orders`는 `orders-retry-1000`, `orders-retry-2000`, `orders-dlt`처럼 확장된다. suffix 뒤 값은 delay가 기본이고, fixed delay에서 여러 topic을 쓰는 경우에는 index가 기본이다.

## 사용 시점

- 운영 토픽 이름만으로 retry 단계와 DLT를 구분해야 할 때
- fixed/exponential backoff에서 토픽 수를 줄이거나, 단계마다 분리해야 할 때
- 같은 원본 topic에 여러 listener를 둘 때 retry 토픽 충돌을 막아야 할 때

## 재사용 규칙

Spring Kafka **4.1부터 같은 delay 구간은 하나의 retry topic을 기본 재사용**한다. fixed delay의 기본도 single topic이다. 시도별 별도 topic이 필요하면 `sameIntervalTopicReuseStrategy = MULTIPLE_TOPICS`를 설정한다.

```java
@RetryableTopic(
        backOff = @BackOff(delay = 2_000),
        sameIntervalTopicReuseStrategy = SameIntervalTopicReuseStrategy.SINGLE_TOPIC,
        retryTopicSuffix = "-retry",
        dltTopicSuffix = "-dlt")
@KafkaListener(topics = "orders")
void listen(Order order) { }
```

exponential backoff는 `maxInterval`에 도달한 뒤 같은 최대 지연 구간을 하나의 topic으로 재사용할 수 있다. 장시간 재시도에서 topic 수를 크게 줄이는 선택이다.

```mermaid
flowchart LR
    A["orders"] --> B["orders-retry-1000"]
    B --> C["orders-retry-2000"]
    C --> D["orders-retry-16000<br />같은 지연 재사용"]
    D --> E["orders-dlt"]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,E primary
    class B,C accent
    class D note
```

## 사용자 정의 이름

`retryTopicSuffix`, `dltTopicSuffix`, `topicSuffixingStrategy` 또는 builder의 동등 메서드로 기본 규칙을 바꾼다. 더 복잡한 규칙은 `RetryTopicNamesProviderFactory`를 구현한다. 기본 구현체는 [SuffixingRetryTopicNamesProviderFactory](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/SuffixingRetryTopicNamesProviderFactory.java)다.

## 구현 연결

[DestinationTopic.Properties](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/DestinationTopic.java)가 각 endpoint의 suffix·delay 성격을 보유하고, `SuffixingRetryTopicNamesProviderFactory`가 이를 받아 원본 이름에서 retry/DLT 이름을 계산한다. [RetryTopicConfigurer](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurer.java)가 계산된 destination별 listener endpoint를 등록한다.

## 출처

- [Spring Kafka 4.1.1 Reference - Topic Naming](https://docs.spring.io/spring-kafka/reference/retrytopic/topic-naming.html)
- [SuffixingRetryTopicNamesProviderFactory (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/SuffixingRetryTopicNamesProviderFactory.java)
