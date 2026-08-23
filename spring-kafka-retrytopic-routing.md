# RetryableTopic 실패 라우팅과 DLT

관련 문서: [ErrorHandler와 blocking retry](spring-kafka-retrytopic-errorhandler), [지연과 파티션 pause](spring-kafka-retrytopic-backoff), [커스터마이징 표면](spring-kafka-retrytopic-customization)

소스: [DeadLetterPublishingRecovererFactory](https://github.com/spring-projects/spring-kafka/blob/v3.3.11/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/DeadLetterPublishingRecovererFactory.java), [DefaultDestinationTopicResolver](https://github.com/spring-projects/spring-kafka/blob/v3.3.11/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/DefaultDestinationTopicResolver.java).

## 목적지 선택

RetryableTopic의 `DeadLetterPublishingRecoverer`는 일반적인 `<원본>.DLT` resolver를 쓰지 않는다. 현재 main listener ID, 현재 topic, retry attempt, 예외, 최초 실패 시각을 `DestinationTopicResolver`에 전달한다.

```java
private BiFunction<ConsumerRecord<?, ?>, Exception, TopicPartition> destinationResolver(
        String mainListenerId) {

    return (cr, ex) -> {
        if (SeekUtils.isBackoffException(ex)) {
            throw (NestedRuntimeException) ex;
        }

        DestinationTopic nextDestination = this.destinationTopicResolver
                .resolveDestinationTopic(mainListenerId, cr.topic(), getAttempts(cr), ex,
                        getOriginalTimestampHeaderLong(cr));

        return nextDestination.isNoOpsTopic()
                ? null
                : resolveTopicPartition(cr, nextDestination);
    };
}
```

backoff 예외는 다음 topic으로 전달하지 않고 다시 던진다. offset commit과 잘못된 retry chain 진행을 막는 분기다.

## Resolver의 실제 조건

```java
public DestinationTopic resolveDestinationTopic(String mainListenerId, String topic,
        Integer attempt, Exception e, long originalTimestamp) {

    DestinationTopicHolder holder = getDestinationHolderFor(mainListenerId, topic);
    return holder.getSourceDestination().isDltTopic()
            ? handleDltProcessingFailure(holder, e)
            : holder.getSourceDestination().shouldRetryOn(attempt, maybeUnwrapException(e))
                    && isNotFatalException(e)
                    && !isPastTimout(originalTimestamp, holder)
                ? resolveRetryDestination(mainListenerId, holder, e)
                : getDltOrNoOpsDestination(mainListenerId, topic, e);
}
```

결정 순서:

1. 현재 topic이 DLT면 DLT 실패 전략을 적용한다.
2. 아니면 attempt 수, retry 예외 분류, global fatal 분류, 전체 timeout을 모두 통과해야 retry 목적지를 선택한다.
3. 하나라도 통과하지 못하면 예외별 DLT 또는 `NoOps`를 찾는다.

`include`/`exclude`와 builder의 `retryOn`/`notRetryOn`은 2번의 topic별 분류에 영향을 준다. `manageNonBlockingFatalExceptions`는 global fatal 분류에 영향을 준다.

## Recoverer 생성과 headers

실제 factory는 원본/예외 metadata와 retry 전용 header 함수를 recoverer에 붙인다.

```java
DeadLetterPublishingRecoverer recoverer = this.dlpCreator.create(
        templateResolver(mainListenerId), destinationResolver(mainListenerId));
recoverer.setHeaderNamesSupplier(headerNamesSupplier);
recoverer.setHeadersFunction((record, ex) ->
        addHeaders(mainListenerId, record, ex, getAttempts(record)));
recoverer.setFailIfSendResultIsError(true);
recoverer.setAppendOriginalHeaders(false);
recoverer.setThrowIfNoDestinationReturned(false);
recoverer.setSkipSameTopicFatalExceptions(false);
```

`addHeaders`는 `DEFAULT_HEADER_ORIGINAL_TIMESTAMP`, `DEFAULT_HEADER_ATTEMPTS`, `DEFAULT_HEADER_BACKOFF_TIMESTAMP`를 넣는다. 일반 `DeadLetterPublishingRecoverer`는 원본 topic/partition/offset, consumer group, 예외 class/message/stack trace header도 유지한다.

기본값은 이전 retry header 값을 계속 누적하지 않는다. retry 전체 이력이 필요하면 `DeadLetterPublishingRecovererFactory#setRetainAllRetryHeaderValues(true)`를 설정한다.

## 파티션과 template

기본 `resolveTopicPartition`은 source record의 partition 번호를 목적지 topic에 그대로 준다. 해당 파티션이 없으면 recoverer가 producer에게 partition 선택을 맡길 수 있다. retry/DLT topic의 파티션 수가 원본보다 적다면 다음 customizer가 필요하다.

```java
@Override
protected Consumer<DeadLetterPublishingRecovererFactory>
        configureDeadLetterPublishingContainerFactory() {

    return factory -> factory.setPartitionResolver((record, nextTopic) -> null);
}
```

template도 목적지 topic에서 꺼낸 `KafkaOperations`를 사용한다. serializer, transaction capability, 전송 실패 정책이 retry forward에 직접 영향을 준다.

## DLT 실패 전략

| 전략 | DLT listener가 다시 실패했을 때 |
| --- | --- |
| `ALWAYS_RETRY_ON_ERROR` | 현재 DLT를 다시 목적지로 선택한다. 기본값이다. fatal 예외는 무한 loop를 피하기 위해 예외다. |
| `FAIL_ON_ERROR` | DLT 다음의 `NoOps`로 진행한다. recoverer는 더 발행하지 않고 source offset을 복구 처리한다. |
| `NO_DLT` | retry 소진 시 DLT endpoint 없이 `NoOps`로 끝난다. |

`@DltHandler`는 DLT endpoint의 listener method를 지정할 뿐 DLT handler의 실패를 자동 보상하지 않는다. `ALWAYS_RETRY_ON_ERROR`에는 poison record 식별, 알림, 중단 또는 수동 재처리 절차가 필요하다.
