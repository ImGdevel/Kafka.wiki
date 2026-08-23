# DLT Strategies

공식 문서: [DLT Strategies](https://docs.spring.io/spring-kafka/reference/retrytopic/dlt-strategies.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄 요약:** 모든 non-blocking retry를 소진한 레코드는 DLT로 보내고, DLT consumer의 실패 처리는 `DltStrategy`로 정한다.

## 사용 시점

처리할 수 없는 레코드를 원본·retry 처리 흐름에서 분리하고, 별도 점검·재처리 경로를 운영할 때 사용한다.

## 전략

- `ALWAYS_RETRY_ON_ERROR`: DLT listener가 실패하면 DLT에 다시 보낸다.
- `FAIL_ON_ERROR`: DLT listener 실패를 기록하고 해당 처리 흐름을 멈춘다.
- `NO_DLT`: retry를 모두 소진해도 DLT endpoint를 만들지 않는다.

DLT listener 실패 전략은 `@RetryableTopic(dltProcessingFailureStrategy = ...)` 또는 builder의 설정으로 선택한다. DLT 자체를 만들지 않으려면 annotation 또는 builder에서 별도 no-DLT 설정을 사용한다. DLT listener는 `@DltHandler`로 선언한다.

```mermaid
flowchart LR
    A["마지막 retry 실패"] --> B["DeadLetterPublishingRecoverer"]
    B --> C["DLT"]
    C --> D["@DltHandler"]
    D --> E["성공"]
    D --> F["실패"]
    F --> G["DltStrategy 적용"]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,C,D primary
    class B,G accent
    class E,F note
```

## 구현 관계

`RetryTopicConfigurer`가 DLT endpoint와 error handler를 구성한다. 해당 handler의 recoverer가 `DeadLetterPublishingRecoverer`를 통해 DLT record를 발행한다. `DltStrategy`는 DLT listener의 실패 후 다음 동작을 선택하는 설정이지, 비즈니스 오류를 자동으로 복구하는 구현체는 아니다.

## 출처

- [Spring Kafka 4.1.1 Reference - DLT Strategies](https://docs.spring.io/spring-kafka/reference/retrytopic/dlt-strategies.html)
- [DltStrategy (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/DltStrategy.java)
- [RetryTopicConfigurer (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurer.java)
