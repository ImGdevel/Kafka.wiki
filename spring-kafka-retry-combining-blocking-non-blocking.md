# Combining Blocking and Non-Blocking Retries

공식 문서: [Combining Blocking and Non-Blocking Retries](https://docs.spring.io/spring-kafka/reference/retrytopic/retry-topic-combine-blocking.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄 요약:** 같은 레코드를 즉시 몇 번 재시도한 뒤에도 실패하면 retry topic으로 넘기거나, 예외에 따라 바로 DLT로 보낼 수 있다.

## 사용 시점

- 짧게 회복될 오류는 같은 consumer thread에서 즉시 재시도하고 싶을 때
- 즉시 재시도로 해결되지 않는 오류만 retry topic의 지연 재처리로 넘길 때
- 예외별로 blocking만, blocking+non-blocking, 즉시 DLT를 구분할 때

## 흐름

```mermaid
flowchart LR
    A["원본 listener 실패"] --> B["blocking retry"]
    B --> C["성공"]
    B --> D["blocking 횟수 소진"]
    D --> E["non-blocking retry topic"]
    D --> F["즉시 DLT"]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,B,D primary
    class E accent
    class C,F note
```

## 설정

`RetryTopicConfigurationSupport`를 상속한 설정에서 blocking 대상과 backoff를 정한다. 공식 기본 blocking backoff는 **지연 0, 9회 시도**다.

```java
@Override
protected void configureBlockingRetries(BlockingRetriesConfigurer blockingRetries) {
    blockingRetries
            .retryOn(OnlyBlockingException.class, BothException.class)
            .backOff(new FixedBackOff(50, 3));
}

@Override
protected void manageNonBlockingFatalExceptions(
        List<Class<? extends Throwable>> fatalExceptions) {
    fatalExceptions.add(SkipAllRetriesException.class);
}
```

| 예외 | 결과 |
| --- | --- |
| `OnlyBlockingException` | blocking 재시도 소진 뒤 DLT |
| `BothException` | blocking 재시도 소진 뒤 retry topic으로 전달 |
| `SkipAllRetriesException` | 최초 실패 뒤 바로 DLT |

**blocking 분류는 allowlist**다. 재시도할 예외를 직접 넣는다. 반면 non-blocking의 fatal 분류는 **denylist**다. 넣은 예외는 non-blocking retry를 건너뛴다. non-blocking 예외 분류 결과는 해당 topic의 retry 설정에도 영향을 받는다.

## 구현 연결

[RetryTopicConfigurationSupport](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurationSupport.java)가 `configureBlockingRetries`와 fatal 예외 목록 변경 훅을 제공한다. [RetryTopicConfigurer](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurer.java)는 non-blocking endpoint를 구성하며, blocking 단계의 실패 처리에는 listener container의 [DefaultErrorHandler](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultErrorHandler.java)가 사용된다.

## 출처

- [Spring Kafka 4.1.1 Reference - Combining Blocking and Non-Blocking Retries](https://docs.spring.io/spring-kafka/reference/retrytopic/retry-topic-combine-blocking.html)
- [RetryTopicConfigurationSupport (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurationSupport.java)
