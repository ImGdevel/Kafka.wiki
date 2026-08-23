# Configuration

공식 문서: [Configuration](https://docs.spring.io/spring-kafka/reference/retrytopic/retry-config.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄 요약:** 보통은 `@KafkaListener`에 `@RetryableTopic`을 붙여 retry topic·DLT·consumer 구성을 자동 등록한다.

## 선택지

| 목적 | 구성 방식 |
| --- | --- |
| listener 하나를 빠르게 설정 | `@RetryableTopic` |
| 여러 topic에 공통 또는 선택적 규칙 적용 | `RetryTopicConfiguration` bean |
| infrastructure 전역 설정 노출 | `@EnableKafkaRetryTopic` |
| error handler·fatal exception 등 전역 동작 변경 | `RetryTopicConfigurationSupport` 상속 |

## 기본 구성

```java
@RetryableTopic(kafkaTemplate = "myRetryableTopicKafkaTemplate")
@KafkaListener(topics = "my-annotated-topic", groupId = "myGroupId")
public void processMessage(MyPojo message) {
    // 처리 중 예외가 발생하면 retry topic으로 전달된다.
}
```

`@RetryableTopic`은 필요 topic과 consumer를 기본값으로 구성한다. `kafkaTemplate`을 지정하지 않으면 이름이 `defaultRetryTopicKafkaTemplate`인 bean을 찾고, 없으면 예외가 발생한다. DLT 처리 메서드는 같은 클래스에 `@DltHandler`로 둔다. 없으면 기본 DLT consumer가 소비 사실을 로그로 남긴다.

## 사용 시점

- listener별 backoff·재시도 횟수·DLT 처리가 달라질 때는 annotation을 사용한다.
- 대상 topic을 include/exclude하고 재시도 조건을 코드로 재사용할 때는 configuration bean을 사용한다.
- 생성되는 error handler, container, fatal exception 같은 공통 동작을 바꿀 때만 전역 구성을 사용한다.

```mermaid
flowchart TD
    A["@KafkaListener"] --> B{"구성 원천"}
    B --> C["@RetryableTopic"]
    B --> D["RetryTopicConfiguration bean"]
    C --> E["RetryTopicConfigurer"]
    D --> E
    E --> F["원본 / retry / DLT endpoint 등록"]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,E primary
    class C,D accent
    class B,F note
```

## 전역 구성 제약

`@EnableKafkaRetryTopic`은 retry infrastructure bean을 가져오며 `@EnableKafka`도 포함한다. 반면 전역 세부 설정에는 `RetryTopicConfigurationSupport`를 상속한 `@Configuration` 하나를 사용한다.

<u>두 방식을 동시에 사용하지 않는다.</u> `@EnableKafkaRetryTopic`과 `RetryTopicConfigurationSupport` 상속은 중복 bean을 만들어 context 시작을 실패시킬 수 있다. 상속 방식을 쓸 때는 `@EnableKafka`를 사용한다.

같은 topic을 여러 `@KafkaListener`가 소비해도 topic별 non-blocking retry 구성은 하나만 적용된다. 여러 `@RetryableTopic`이 같은 topic을 대상으로 한다면 값이 모두 같아야 한다.

## 구현 연결

[KafkaListenerAnnotationBeanPostProcessor](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java)가 annotation listener endpoint를 만들고, [RetryTopicConfigurer](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurer.java)가 그 endpoint와 `RetryTopicConfiguration`을 받아 main·retry·DLT endpoint를 등록한다.

[RetryTopicConfigurationSupport](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurationSupport.java)의 `retryTopicConfigurer` bean 메서드는 `DestinationTopicResolver`, `DeadLetterPublishingRecovererFactory`, `ListenerContainerFactoryConfigurer`를 조립해 이 구성기를 만든다.

## 출처

- [Spring Kafka 4.1.1 Reference - Configuration](https://docs.spring.io/spring-kafka/reference/retrytopic/retry-config.html)
- [RetryTopicConfigurationSupport (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurationSupport.java)
