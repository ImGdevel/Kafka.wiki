# RetryableTopic ErrorHandler와 Blocking Retry

관련 문서: [등록과 컨테이너 생성](spring-kafka-retrytopic-registration), [실패 라우팅과 DLT](spring-kafka-retrytopic-routing), [커스터마이징 표면](spring-kafka-retrytopic-customization)

소스: [ListenerContainerFactoryConfigurer](https://github.com/spring-projects/spring-kafka/blob/v3.3.11/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/ListenerContainerFactoryConfigurer.java), [RetryTopicConfigurationSupport](https://github.com/spring-projects/spring-kafka/blob/v3.3.11/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurationSupport.java).

## 기존 handler와의 관계

프로젝트가 `ConcurrentKafkaListenerContainerFactory#setCommonErrorHandler(existingHandler)`를 호출했더라도, `@RetryableTopic`이 적용된 원본·retry·DLT 컨테이너는 그 handler를 최종적으로 사용하지 않는다. Spring Kafka가 decorator에서 새 `DefaultErrorHandler`를 만들고 생성된 컨테이너에 다시 넣는다.

기존 factory bean 자체는 변경하지 않는다. 같은 factory를 쓰는 RetryableTopic 없는 listener는 기존 handler를 계속 사용한다.

```mermaid
flowchart LR
    A[기존 listener container factory] --> B[delegate가 container 생성]
    B --> C[기존 handler가 있을 수 있는 container]
    C --> D[RetryTopic decorator]
    D --> E[새 DefaultErrorHandler]
    E --> F[container CommonErrorHandler 교체]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class D,E,F accent
    class A,B,C primary
```

## 실제 decorator 코드

`decorateFactory`가 반환하는 내부 factory는 delegate에게 컨테이너 생성을 먼저 맡긴 뒤 `decorate`를 실행한다.

```java
@Override
public ConcurrentMessageListenerContainer<?, ?> createListenerContainer(
        KafkaListenerEndpoint endpoint) {

    return decorate(this.delegate.createListenerContainer(endpoint));
}
```

`decorate`의 핵심이다.

```java
String mainListenerId = listenerContainer.getMainListenerId();
if (mainListenerId == null) {
    mainListenerId = listenerContainer.getListenerId();
}
CommonErrorHandler errorHandler = createErrorHandler(
        ListenerContainerFactoryConfigurer.this.deadLetterPublishingRecovererFactory
                .create(mainListenerId));

listenerContainer.setCommonErrorHandler(errorHandler);
setupBackoffAwareMessageListenerAdapter(listenerContainer);
return listenerContainer;
```

여기서 `create(mainListenerId)`가 listener별 목적지 체인을 조회하는 recoverer를 만든다. 기존 handler의 recoverer는 다음 retry topic의 이름·시도 횟수·DLT 전략을 알지 못하므로 이 전용 recoverer가 필요하다.

## 실제 handler 생성 코드

```java
protected CommonErrorHandler createErrorHandler(
        DeadLetterPublishingRecoverer deadLetterPublishingRecoverer) {

    DefaultErrorHandler errorHandler = createDefaultErrorHandlerInstance(
            deadLetterPublishingRecoverer);
    errorHandler.defaultFalse(this.retainStandardFatal);
    errorHandler.setCommitRecovered(true);
    errorHandler.setLogLevel(KafkaException.Level.DEBUG);
    if (this.blockingExceptionTypes != null) {
        errorHandler.addRetryableExceptions(this.blockingExceptionTypes);
    }
    this.errorHandlerCustomizer.accept(errorHandler);
    return errorHandler;
}

protected DefaultErrorHandler createDefaultErrorHandlerInstance(
        DeadLetterPublishingRecoverer deadLetterPublishingRecoverer) {

    return this.providedBlockingBackOff != null
            ? new DefaultErrorHandler(deadLetterPublishingRecoverer, this.providedBlockingBackOff)
            : new DefaultErrorHandler(deadLetterPublishingRecoverer);
}
```

`commitRecovered=true`은 recoverer가 다음 retry/DLT 발행에 성공해 handler가 복구 완료를 반환한 경우 source offset을 처리 완료로 commit하게 한다. publish가 실패하면 복구 성공이 아니므로 source record가 다시 전달될 수 있다.

## Blocking과 Non-blocking 분류

RetryableTopic에서 blocking retry는 기본적으로 꺼져 있다. `configureBlockingRetries`에 넣은 예외만 같은 source record를 현재 컨테이너에서 먼저 재시도한다. retry를 소진하면 recoverer가 non-blocking destination resolver로 넘긴다.

```java
@Configuration
class RetryConfig extends RetryTopicConfigurationSupport {

    @Override
    protected void configureBlockingRetries(BlockingRetriesConfigurer retries) {
        retries.retryOn(TransientDatabaseException.class)
                .backOff(new FixedBackOff(250L, 2L));
    }

    @Override
    protected void manageNonBlockingFatalExceptions(
            List<Class<? extends Throwable>> fatalExceptions) {
        fatalExceptions.add(InvalidOrderException.class);
    }
}
```

| 예외 | 흐름 |
| --- | --- |
| blocking allowlist만 포함 | 같은 파티션에서 blocking 재시도 소진 → retry topic 체인 |
| non-blocking fatal 목록만 포함 | blocking 없이 DLT 또는 NoOps |
| 두 목록 모두 포함 | blocking 재시도 소진 → DLT 또는 NoOps |
| 어느 목록에도 없음 | blocking 없이 retry topic 체인 |

blocking은 allowlist, non-blocking fatal은 denylist다. 긴 blocking backoff는 source partition을 붙잡고 consumer thread/처리량/`max.poll.interval.ms`에 영향을 준다. 긴 지연은 retry topic으로 옮기는 이유다.

## 전용 handler 조정

기존 factory의 handler를 바꾸는 대신, support class의 customizer로 RetryableTopic이 만든 handler를 조정한다.

```java
@Override
protected void configureCustomizers(CustomizersConfigurer customizers) {
    customizers.customizeErrorHandler(handler -> {
        handler.setSeekAfterError(false);
    });
}
```

이 customizer는 위 실제 생성 코드의 `errorHandlerCustomizer.accept(errorHandler)`에서 실행된다. recoverer의 목적지 선택 자체는 [실패 라우팅과 DLT](spring-kafka-retrytopic-routing)의 resolver/factory를 변경해야 한다.
