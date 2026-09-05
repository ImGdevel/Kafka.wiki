# Non-Blocking Retries

공식 문서: [Non-Blocking Retries](https://docs.spring.io/spring-kafka/reference/retrytopic.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄 요약:** non-blocking retry는 실패한 레코드를 retry topic으로 넘겨 지연 재처리하므로, 원본 listener thread를 backoff 동안 붙잡지 않는다.

`@RetryableTopic` 또는 `RetryTopicConfiguration`은 원본 topic, retry topic, DLT와 각 리스너 endpoint를 등록한다. retry topic으로 보내는 것은 별도 Kafka 발행이므로 원본 처리 순서는 유지되지 않으며, 수신 처리는 멱등성을 전제로 한다.

```mermaid
flowchart LR
    A["원본 topic listener"] --> B["처리 실패"]
    B --> C["다음 retry topic 발행"]
    C --> D["backoff 시점까지<br />파티션 pause"]
    D --> E["retry listener 재처리"]
    E --> F["성공 또는 다음 retry/DLT"]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,E primary
    class B,C,F accent
    class D note
```

## 공식 문서 내부 주제

1. [How the Pattern Works](spring-kafka-retry-pattern)
2. [Back Off Delay Precision](spring-kafka-retry-backoff-delay-precision)
3. [Configuration](spring-kafka-retry-configuration)
4. [Programmatic Construction](spring-kafka-retry-programmatic-construction)
5. [Features](spring-kafka-retry-features)
6. [Combining Blocking and Non-Blocking Retries](spring-kafka-retry-combining-blocking-non-blocking)
7. [Accessing Delivery Attempts](spring-kafka-retry-accessing-delivery-attempts)
8. [Topic Naming](spring-kafka-retry-topic-naming)
9. [Multiple Listeners, Same Topic(s)](spring-kafka-retry-multiple-listeners)
10. [DLT Strategies](spring-kafka-retry-dlt-strategies)
11. [Specifying a ListenerContainerFactory](spring-kafka-retry-listener-container-factory)
12. [Accessing Topics' Information at Runtime](spring-kafka-retry-runtime-topic-information)
13. [Changing KafkaBackOffException Logging Level](spring-kafka-retry-kafka-backoff-exception-logging)

## 구현 흐름 인덱스

상위 문서: [Spring Kafka 문서 인덱스](spring-kafka-docs)

- [RetryableTopic 등록과 컨테이너 생성](spring-kafka-retrytopic-registration)
- [RetryableTopic 실패 라우팅과 DLT](spring-kafka-retrytopic-routing)
- [RetryableTopic 지연과 파티션 Pause](spring-kafka-retrytopic-backoff)
- [RetryableTopic ErrorHandler와 Blocking Retry](spring-kafka-retrytopic-errorhandler)
- [RetryableTopic 트랜잭션과 AfterRollbackProcessor](spring-kafka-retrytopic-transactions)
- [RetryableTopic 커스터마이징 표면](spring-kafka-retrytopic-customization)

## 제약

- batch listener는 non-blocking retry를 지원하지 않는다.
- container transaction과 non-blocking retry는 함께 사용할 수 없다.
- retry topic으로 전달된 뒤에는 원본 레코드와의 strict ordering을 보장하지 않는다.

## 출처

- [Spring Kafka 4.1.1 Reference - Non-Blocking Retries](https://docs.spring.io/spring-kafka/reference/retrytopic.html)
- [RetryTopicConfigurer (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurer.java)
