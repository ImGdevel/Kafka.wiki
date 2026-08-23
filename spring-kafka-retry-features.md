# Features

공식 문서: [Features](https://docs.spring.io/spring-kafka/reference/retrytopic/features.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄 요약:** `@RetryableTopic` 또는 `RetryTopicConfiguration`으로 재시도 간격·대상 예외·토픽 생성·DLT 전달 방식을 한 묶음으로 정한다.

## 사용 시점

- 실패를 모두 재시도하지 않고 예외 종류별로 재시도 또는 즉시 DLT를 선택해야 할 때
- 재시도 횟수, backoff, 전체 제한 시간, retry/DLT 토픽 생성을 선언적으로 맞춰야 할 때
- DLT에 남기는 원본·예외 헤더의 크기와 보존 정책을 조절해야 할 때

## 설정 범위

대부분의 기능은 annotation과 `RetryTopicConfiguration` bean 양쪽에서 제공된다.

| 항목 | 공식 기본값·규칙 |
| --- | --- |
| backoff | `FixedBackOffPolicy`, 최대 3회 시도, 1초 간격 |
| `maxAttempts` | 최초 처리도 포함한다. `4`면 최초 1회와 재시도 3회다. |
| timeout | 기본값은 제한 없음(`-1`)이며, 기한 이후 예외가 발생하면 다음 retry 대신 DLT로 간다. |
| 예외 분류 | 기본은 모든 예외 재시도, 원인 예외 탐색은 기본 비활성화다. |
| 토픽 생성 | 기본 1 partition, replication factor `-1`(broker 기본값)으로 `KafkaAdmin`이 `NewTopic`을 처리한다. |

```java
@RetryableTopic(
        attempts = "5",
        backOff = @BackOff(delay = 1_000, multiplier = 2, maxDelay = 5_000),
        include = {TransientFailure.class},
        traversingCauses = "true",
        timeout = 30_000)
@KafkaListener(topics = "orders")
void listen(Order order) {
    // 처리 중 예외가 나면 예외 분류와 backoff 계획에 따라 retry/DLT로 진행
}
```

## 예외와 DLT

`include`/`exclude` 또는 builder의 `retryOn`/`notRetryOn`으로 대상 예외를 정한다. 전역 fatal 예외 목록은 `RetryTopicConfigurationSupport`를 상속한 설정에서 변경하며, 목록에 든 예외는 non-blocking retry 없이 DLT로 보낸다.

```mermaid
flowchart LR
    A["listener 예외"] --> B["예외 분류"]
    B --> C["retry 대상"]
    B --> D["fatal 또는 제외 대상"]
    C --> E["backoff 계획과<br />retry topic"]
    D --> F["DLT"]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,B primary
    class C,E accent
    class D,F note
```

## 헤더와 사용자 정의 DLT

기본 설정은 반복 retry로 레코드가 커지는 것을 막기 위해 **첫 original header와 마지막 exception header만** 남긴다. `RetryTopicConfigurationSupport.configureCustomizers`에서 `DeadLetterPublishingRecoverer`를 조정할 수 있다. 예외별 별도 DLT는 `exceptionBasedDltRouting` 또는 builder의 `dltRoutingRules`로 정의한다.

## 구현 연결

[RetryTopicConfigurationBuilder](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurationBuilder.java)가 annotation/builder 설정을 `RetryTopicConfiguration`으로 만들고, [RetryTopicConfigurer](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurer.java)가 그 설정으로 원본·retry·DLT listener endpoint를 등록한다. 실패 전달은 [DeadLetterPublishingRecovererFactory](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/DeadLetterPublishingRecovererFactory.java)가 만든 recoverer가 수행한다.

## 출처

- [Spring Kafka 4.1.1 Reference - Features](https://docs.spring.io/spring-kafka/reference/retrytopic/features.html)
- [RetryTopicConfigurationBuilder (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurationBuilder.java)
