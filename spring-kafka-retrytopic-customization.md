# RetryableTopic 커스터마이징 표면

관련 문서: [등록과 컨테이너 생성](spring-kafka-retrytopic-registration), [실패 라우팅과 DLT](spring-kafka-retrytopic-routing), [지연과 파티션 pause](spring-kafka-retrytopic-backoff), [ErrorHandler와 blocking retry](spring-kafka-retrytopic-errorhandler)

소스: [RetryTopicConfigurationSupport](https://github.com/spring-projects/spring-kafka/blob/v3.3.11/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurationSupport.java), [RetryTopicComponentFactory](https://github.com/spring-projects/spring-kafka/blob/v3.3.11/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicComponentFactory.java), [RetryableTopic](https://github.com/spring-projects/spring-kafka/blob/v3.3.11/spring-kafka/src/main/java/org/springframework/kafka/annotation/RetryableTopic.java).

## 선택 단위

| 범위 | 도구 | 대상 |
| --- | --- | --- |
| listener 하나 | `@RetryableTopic` | attempts, backoff, timeout, 예외, suffix, DLT, concurrency, factory |
| topic 집합 | `RetryTopicConfigurationBuilder` | include/exclude topics, shared template, topic 생성, listener factory |
| 애플리케이션 전역 | `RetryTopicConfigurationSupport` | handler, recoverer factory, resolver, pause manager, global fatal 예외 |
| 구현 교체 | `RetryTopicComponentFactory` | 기본 component 구현과 clock/name provider 교체 |

전역 설정에는 한 개의 `RetryTopicConfigurationSupport` 상속 configuration만 둔다. 이 방식을 쓸 때는 `@EnableKafkaRetryTopic`을 함께 사용하지 않는다.

## Listener별 선언

```java
@RetryableTopic(
        attempts = "4",
        backoff = @Backoff(delay = 1_000, multiplier = 2.0, maxDelay = 8_000),
        include = TransientRemoteException.class,
        timeout = "60000",
        retryTopicSuffix = "-retry",
        dltTopicSuffix = "-dlt",
        topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_DELAY_VALUE,
        sameIntervalTopicReuseStrategy = SameIntervalTopicReuseStrategy.SINGLE_TOPIC,
        dltStrategy = DltStrategy.FAIL_ON_ERROR,
        listenerContainerFactory = "retryKafkaListenerContainerFactory",
        concurrency = "3")
@KafkaListener(topics = "orders")
public void consume(Order order) {
    // 실패 시 예외를 전파한다.
}

@DltHandler
public void consumeDlt(Order order) {
    // 보관, 보상, 알림, 승인 재처리.
}
```

사용 가능한 annotation 속성에는 `kafkaTemplate`, `autoCreateTopics`, `numPartitions`, `replicationFactor`, `include`/`exclude`, `traversingCauses`, 예외별 DLT routing, `autoStartDltHandler`도 있다. `include`와 `exclude`를 같은 configuration에 혼용하지 않는다. 내부 builder의 `retryOn`과 `notRetryOn`은 상반된 분류 모드라 함께 설정할 수 없다.

## 전역 hook의 실제 연결

`RetryTopicConfigurationSupport`는 application override를 만든 component에 연결한다.

```java
CustomizersConfigurer customizers = new CustomizersConfigurer();
configureCustomizers(customizers);
BlockingRetriesConfigurer blocking = new BlockingRetriesConfigurer();
configureBlockingRetries(blocking);

JavaUtils.INSTANCE
        .acceptIfNotNull(blocking.getBackOff(),
                listenerContainerFactoryConfigurer::setBlockingRetriesBackOff)
        .acceptIfNotNull(blocking.getRetryableExceptions(),
                listenerContainerFactoryConfigurer::setBlockingRetryableExceptions)
        .acceptIfNotNull(customizers.getErrorHandlerCustomizer(),
                listenerContainerFactoryConfigurer::setErrorHandlerCustomizer)
        .acceptIfNotNull(customizers.getListenerContainerCustomizer(),
                listenerContainerFactoryConfigurer::setContainerCustomizer);
```

| Override | 바꾸는 실제 component |
| --- | --- |
| `configureBlockingRetries` | 전용 `DefaultErrorHandler`의 blocking `BackOff`와 allowlist |
| `manageNonBlockingFatalExceptions` | `DefaultDestinationTopicResolver`의 fatal classifier |
| `configureCustomizers` | 생성된 `DefaultErrorHandler`, `ConcurrentMessageListenerContainer`, `DeadLetterPublishingRecoverer` |
| `configureDeadLetterPublishingContainerFactory` | header 함수, partition resolver, publisher creator, retry header 보존 |
| `configureListenerContainerFactoryConfigurer` | decorator/handler 생성 규칙 |
| `configureDestinationTopicResolver` | 목적지 선택 후처리 |
| `configureRetryTopicConfigurer` | endpoint 등록 단계 |
| `createComponentFactory` | 기본 factory가 만드는 component 구현 전체 |

## 목적지와 recoverer 조정

```java
@Override
protected Consumer<DeadLetterPublishingRecovererFactory>
        configureDeadLetterPublishingContainerFactory() {

    return factory -> {
        factory.setPartitionResolver((record, nextTopic) -> null);
        factory.setRetainAllRetryHeaderValues(true);
        factory.setHeadersFunction((record, exception) -> {
            Headers headers = new RecordHeaders();
            headers.add("x-domain-failure", "true".getBytes(StandardCharsets.UTF_8));
            return headers;
        });
    };
}
```

custom `Headers` 함수는 framework가 넣는 retry header를 대체하는 것이 아니라 추가 함수로 결합되는지, source version의 factory 구현을 확인해야 한다. 원본 topic/partition/offset, attempt, backoff timestamp, 예외 metadata는 재처리와 관측의 핵심 데이터이므로 무심코 제거하지 않는다.

## Component factory 교체

기본 `RetryTopicComponentFactory`는 다음을 만든다.

```text
DefaultDestinationTopicResolver
DeadLetterPublishingRecovererFactory
ListenerContainerFactoryConfigurer
SuffixingRetryTopicNamesProviderFactory
ContainerPartitionPausingBackOffManagerFactory
Clock.systemUTC()
```

topic naming 규칙, 목적지 저장/조회, clock, pause/resume 방식을 구현 수준에서 바꿔야 할 때만 `createComponentFactory()`를 override한다. 일반 예외 분류·header·partition 변경은 이보다 작은 hook을 우선 사용한다.

## 커스텀 검증

- 실제 생성 topic, endpoint ID, main listener ID, group ID를 시작 로그와 `KafkaListenerEndpointRegistry`로 확인한다.
- 원본/retry/DLT 각각에서 `CommonErrorHandler` class와 recoverer destination을 확인한다.
- retry header attempt/original timestamp/backoff timestamp을 테스트에서 검증한다.
- retry publish 실패, DLT handler 실패, scheduler pause 중 rebalance, consumer 재시작을 포함한 통합 테스트를 둔다.
