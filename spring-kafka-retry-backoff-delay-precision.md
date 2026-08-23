# Back Off Delay Precision

공식 문서: [Back Off Delay Precision](https://docs.spring.io/spring-kafka/reference/retrytopic/back-off-delay-precision.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄 요약:** retry delay는 지정 시각보다 <u>절대 빨라지지 않지만</u>, consumer thread의 작업량 때문에 늦어질 수 있다.

## 보장 범위

non-blocking retry의 처리와 backoff는 consumer thread가 수행하므로 delay 정확도는 best-effort다. 프레임워크가 보장하는 경계는 하나다.

**레코드는 due 시각 이전에 처리되지 않는다.**

```mermaid
flowchart LR
    A["retry record"] --> B["due timestamp 확인"]
    B --> C["아직 이르면<br />partition pause"]
    C --> D["due 이후 resume"]
    D --> E["listener 처리"]
    F["commit / poll / 이전 처리"] -. "지연을 늘릴 수 있음" .-> E

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,B,E primary
    class C,D accent
    class F note
```

## 지연이 늘어나는 조건

- 같은 consumer가 앞선 레코드를 처리하는 시간이 다음 레코드의 backoff보다 길다.
- 약 1초 이하의 짧은 delay에서 offset commit 등 consumer thread의 유지 작업이 발생한다.
- retry topic consumer가 여러 partition을 담당한다. poll을 깨우고 `pollTimeout` 단위로 시간을 조정해야 한다.

## 사용 시점

- retry 시간이 SLA나 외부 rate limit과 맞아야 하는지 판단할 때
- 짧은 delay를 촘촘히 설정하기 전에 실제 허용 오차를 확인할 때
- due 시각에 가까운 처리가 필요해 retry consumer의 partition 할당을 설계할 때

consumer가 **한 partition만 처리**하면 대부분의 경우 due 시각에 가깝게 처리된다. 다만 정확한 스케줄러가 필요한 기능으로 해석하면 안 된다.

## 구현 연결

retry endpoint에는 [KafkaBackoffAwareMessageListenerAdapter](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/KafkaBackoffAwareMessageListenerAdapter.java)가 적용된다. 이 어댑터는 backoff header를 읽고 [KafkaConsumerBackoffManager](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaConsumerBackoffManager.java)에 전달한다.

[RetryTopicConfigurationSupport](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurationSupport.java)는 기본 `ContainerPartitionPausingBackOffManagerFactory`를 통해 pause/resume 구현을 조립한다. 따라서 delay 대기는 별도 worker가 아니라 listener container와 consumer thread의 상태 전환으로 실현된다.

## 출처

- [Spring Kafka 4.1.1 Reference - Back Off Delay Precision](https://docs.spring.io/spring-kafka/reference/retrytopic/back-off-delay-precision.html)
- [KafkaBackoffAwareMessageListenerAdapter (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/KafkaBackoffAwareMessageListenerAdapter.java)
