# How the Pattern Works

공식 문서: [How the Pattern Works](https://docs.spring.io/spring-kafka/reference/retrytopic/how-the-pattern-works.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄 요약:** listener 처리가 실패하면 레코드를 다음 retry topic으로 발행하고, 약속된 시각이 된 뒤 다시 소비한다.

## 흐름

실패한 레코드에는 다음 retry 시각을 담은 backoff timestamp header가 붙는다. retry topic의 consumer가 그 시각보다 일찍 레코드를 만나면 해당 **파티션만 pause**한다. 시각이 되면 파티션을 resume하고 다시 listener에 전달한다. 모든 시도가 실패하면 DLT가 설정된 경우 DLT로 보낸다.

```mermaid
flowchart LR
    A["main topic<br />listener"] --> B["처리 실패"]
    B --> C["retry topic 발행<br />due timestamp 기록"]
    C --> D["retry consumer<br />partition pause"]
    D --> E["due 시각<br />partition resume"]
    E --> F["listener 재호출"]
    F --> G["성공 또는<br />다음 retry / DLT"]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,F primary
    class B,C,G accent
    class D,E note
```

예를 들어 `maxAttempts = 4`, 1초·2배 지수 backoff라면 원본 topic 뒤에 1초, 2초, 4초 retry topic과 DLT가 구성된다. `maxAttempts`에는 원본 topic에서의 최초 처리도 포함된다.

## 사용 시점

- 실패한 레코드가 다른 레코드의 즉시 처리를 막지 않아야 할 때
- 재처리 순서보다 지연 재시도와 격리가 더 중요할 때
- 재전달을 견딜 수 있도록 listener 처리를 멱등하게 만들 수 있을 때

<u>원본 topic의 strict ordering이 필요하면 사용하지 않는다.</u> retry topic으로 별도 발행하는 순간 원본 topic의 순서 보장은 유지되지 않는다.

## 구현 연결

[RetryTopicConfigurer](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurer.java)의 `processMainAndRetryListeners`가 원본 endpoint를 기준으로 retry·DLT endpoint와 topic 등록을 구성한다.

처리 중 예외가 나면 retry container의 `DefaultErrorHandler`와 `DeadLetterPublishingRecoverer`가 [DestinationTopicResolver](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/DestinationTopicResolver.java)가 선택한 다음 목적지로 레코드를 보낸다. retry listener 쪽의 [KafkaBackoffAwareMessageListenerAdapter](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/KafkaBackoffAwareMessageListenerAdapter.java)가 due 시각을 확인하고, [KafkaConsumerBackoffManager](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaConsumerBackoffManager.java)에게 파티션 backoff를 맡긴다.

## 설정 주의

- `AckMode`는 선택할 수 있지만 공식 문서는 `RECORD`를 권장한다.
- manual ack와 `asyncAcks=true`를 함께 쓰는 경우, `DefaultErrorHandler`의 `seekAfterError`는 `false`여야 한다. 4.1.1에서는 해당 조합에 대해 프레임워크가 `false`로 설정한다.
- batch listener와 container transaction은 non-blocking retry를 지원하지 않는다.

## 출처

- [Spring Kafka 4.1.1 Reference - How the Pattern Works](https://docs.spring.io/spring-kafka/reference/retrytopic/how-the-pattern-works.html)
- [RetryTopicConfigurer (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurer.java)
