# Multiple Listeners, Same Topic(s)

공식 문서: [Multiple Listeners, Same Topic(s)](https://docs.spring.io/spring-kafka/reference/retrytopic/multi-retry.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄 요약:** 하나의 원본 topic을 여러 listener가 구독한다면, listener마다 retry/DLT suffix를 달리해 retry 토픽을 분리한다.

## 사용 시점

- 서로 다른 consumer group 또는 처리 목적의 listener가 같은 원본 topic을 받아야 할 때
- 각 listener의 재시도 정책과 DLT를 독립적으로 운영해야 할 때

## 설정

Spring Kafka 3.0부터 같은 topic에 여러 listener를 설정할 수 있다. 단, retry/DLT topic 이름이 겹치지 않도록 **사용자 정의 suffix가 필수**다.

```java
@RetryableTopic(
        retryTopicSuffix = "-listener1",
        dltTopicSuffix = "-listener1-dlt",
        topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE)
@KafkaListener(id = "listener1", groupId = "group1", topics = "orders")
void listen1(String message) { }

@RetryableTopic(
        retryTopicSuffix = "-listener2",
        dltTopicSuffix = "-listener2-dlt",
        topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE)
@KafkaListener(id = "listener2", groupId = "group2", topics = "orders")
void listen2(String message) { }
```

`topicSuffixingStrategy`는 선택 사항이다. 프레임워크는 listener별로 별도의 retry topic 집합을 구성한다.

```mermaid
flowchart LR
    A["orders"] --> B["listener1"]
    A --> C["listener2"]
    B --> D["orders-listener1-0<br />orders-listener1-dlt"]
    C --> E["orders-listener2-0<br />orders-listener2-dlt"]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A primary
    class B,C accent
    class D,E note
```

## 구현 연결

각 `@KafkaListener` endpoint의 retry 설정은 [RetryTopicConfigurer](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurer.java)에서 별도 `DestinationTopic` 집합으로 구성된다. 토픽 이름 계산은 [SuffixingRetryTopicNamesProviderFactory](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/SuffixingRetryTopicNamesProviderFactory.java)가 담당하므로, suffix를 분리하면 두 listener의 retry destination도 분리된다.

## 출처

- [Spring Kafka 4.1.1 Reference - Multiple Listeners, Same Topic(s)](https://docs.spring.io/spring-kafka/reference/retrytopic/multi-retry.html)
- [RetryTopicConfigurer (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurer.java)
