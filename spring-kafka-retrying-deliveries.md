# Retrying Deliveries

상위 문서: [Receiving Messages](spring-kafka-receiving-messages)
공식 문서: [Retrying Deliveries](https://docs.spring.io/spring-kafka/reference/4.1/kafka/receiving-messages/retrying-deliveries.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄: 리스너가 예외를 던지면 `DefaultErrorHandler`가 같은 레코드를 다시 전달하거나, 정한 횟수 뒤 복구 처리로 넘긴다.**

## 이 페이지의 범위

`Retrying Deliveries` 공식 페이지 자체는 `DefaultErrorHandler`를 보라고 안내하는 짧은 연결 페이지다. 따라서 이 문서는 그 링크가 가리키는 [Handling Exceptions](https://docs.spring.io/spring-kafka/reference/4.1/kafka/annotation-error-handling.html)의 `DefaultErrorHandler` 설명 중, **실패한 메시지의 재전달**에 필요한 내용만 정리한다.

`@RetryableTopic`을 이용해 retry topic으로 넘기는 방식은 별도 기능인 [Non-Blocking Retries](https://docs.spring.io/spring-kafka/reference/4.1/retrytopic.html)다. 여기서 설명하는 방식은 현재 Consumer와 컨테이너 안에서 다시 전달하는 error handler 기반 재시도다.

## 사용 시점

일시적인 외부 시스템 오류처럼, **같은 레코드를 잠시 뒤 다시 처리하면 성공할 가능성이 있을 때** 사용한다. 리스너는 실패를 예외로 알리고, 컨테이너의 공통 오류 처리기가 재시도 횟수·간격·마지막 처리 방법을 결정한다.

- 재시도하는 동안 해당 Consumer의 처리가 지연될 수 있어도, 같은 소비 흐름에서 재처리하고 싶을 때 적합하다.
- 재시도 대기 중에도 다른 메시지를 계속 처리하거나, retry topic으로 분리해야 한다면 Non-Blocking Retries를 검토한다.
- <u>트랜잭션 컨테이너는 기본적으로 오류 처리기를 두지 않는다.</u> 예외가 트랜잭션을 롤백하도록 두며, 이 경우에는 `DefaultAfterRollbackProcessor`가 유사한 역할을 한다.

## 공식 동작

애너테이션 리스너가 예외를 던지면 예외는 컨테이너로 전달된다. 컨테이너는 먼저 보류 중인 offset 커밋을 처리한 뒤 `CommonErrorHandler`를 호출한다. `DefaultErrorHandler`는 record와 batch 리스너 모두에 사용할 수 있는 기본 구현체다.

```mermaid
flowchart LR
    consumer[Kafka Consumer poll] --> container[리스너 컨테이너]
    container --> listener[메시지 리스너]
    listener -->|정상 반환| commit[offset commit]
    listener -->|예외| handler[DefaultErrorHandler]
    handler --> retry{BackOff에<br />재시도 남음}
    retry -->|예| redelivery[실패 레코드부터<br />다시 전달]
    redelivery --> listener
    retry -->|아니오| recoverer[ConsumerRecordRecoverer]
    recoverer --> recovered[복구 완료 또는 기록]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef danger fill:#fee2e2,stroke:#dc2626,color:#7f1d1d,stroke-width:1px
    class consumer,container,listener,commit primary
    class handler,retry,redelivery accent
    class recoverer,recovered danger
```

기본 생성자는 `FixedBackOff(0L, 9L)`을 사용한다. 즉 최초 전달을 포함해 **최대 10회 실패한 뒤** 기본 recoverer가 레코드를 오류 로그에 기록한다. `FixedBackOff.UNLIMITED_ATTEMPTS`를 사용하면 사실상 무한 재시도가 된다.

아래 설정은 1초 간격으로 두 번 재전달한다. 최초 전달까지 합치면 최대 세 번 시도한 뒤, 별도 recoverer가 없으므로 실패 레코드를 로그에 기록한다.

```java
@Bean
ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
        ConsumerFactory<String, String> consumerFactory) {

    var factory = new ConcurrentKafkaListenerContainerFactory<String, String>();
    factory.setConsumerFactory(consumerFactory);
    factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
    factory.setCommonErrorHandler(new DefaultErrorHandler(new FixedBackOff(1000L, 2L)));
    return factory;
}
```

## 재전달과 offset

record 리스너에서 poll 결과 중 하나가 실패하면, 컨테이너는 그 전의 정상 레코드 offset을 커밋한다. `DefaultErrorHandler`는 실패 레코드와 아직 처리하지 않은 레코드가 다음 poll에서 다시 전달되도록 해당 파티션 위치를 되돌린다.

`seekAfterError=false`로 설정하면 위치를 실제로 seek하지 않는다. 컨테이너가 처리하지 못한 레코드를 보관했다가, Consumer를 살리기 위한 한 번의 pause된 `poll()` 뒤에 리스너로 다시 제출한다. **두 방식 모두 실패 레코드를 다시 전달한다는 결과는 같지만, Consumer 위치를 되돌리는 방식이 다르다.**

batch 리스너가 `BatchListenerFailedException`을 던지면 실패 레코드 앞의 offset을 커밋하고, 실패 레코드부터 다시 처리한다. 재시도가 끝나서 복구에 성공하면 실패 레코드의 offset을 커밋한 뒤 남은 레코드를 다시 전달한다. 반면 다른 예외를 던진 batch 리스너는 `FallbackBatchErrorHandler`로 처리되어 전체 in-memory batch를 재시도한다. <u>이 전체 batch 재시도 방식은 트랜잭션과 함께 사용할 수 없다.</u>

## 복구와 재시도 제외

`ConsumerRecordRecoverer`는 BackOff가 끝난 레코드를 처리하는 계약이다. 기본 recoverer는 로그만 남긴다. 예를 들어 `DeadLetterPublishingRecoverer`를 recoverer로 지정하면, 재시도 소진 후 failed record를 dead-letter topic에 발행할 수 있다.

```java
var handler = new DefaultErrorHandler(
        (record, exception) -> {
            // 재시도 소진 뒤의 복구 처리
        },
        new FixedBackOff(1000L, 2L));
```

기본적으로 `DeserializationException`, `MessageConversionException`, `ConversionException`, `MethodArgumentResolutionException`, `NoSuchMethodException`, `ClassCastException`은 재시도하지 않는다. 이런 오류는 같은 레코드를 다시 전달해도 해소될 가능성이 낮으므로 첫 실패에서 recoverer로 간다. `addNotRetryableExceptions()`로 유형을 추가할 수 있다.

recoverer도 예외를 던지면 실패 레코드는 다시 전달 대상에 포함된다. 이때 기본값은 BackOff 상태를 초기화해서 재시도부터 다시 시작하는 것이다. `resetStateOnRecoveryFailure=false`로 설정하면 복구 실패 뒤 BackOff 재시도를 건너뛴다.

## 대기와 관찰

`DefaultErrorHandler`의 `BackOff`는 재전달 전 대기 시간을 정한다. 기본 `BackOffHandler`는 컨테이너 스레드를 대기시킨다. 대기 시간이 `max.poll.interval.ms`보다 길 수 있다면 `ContainerPausingBackOffHandler`를 사용해 컨테이너를 pause했다가 재개할 수 있다. 실제 대기 해상도는 컨테이너의 `pollTimeout` 영향을 받는다.

`RetryListener`를 error handler에 등록하면 record 또는 batch의 실패 전달 횟수, 복구 성공, 복구 실패를 관찰할 수 있다. 이는 재시도 결과를 변경하지 않고 그 진행 상황을 받는 확장 지점이다.

## 라이브러리 소스 확인

[`CommonErrorHandler`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/CommonErrorHandler.java)는 컨테이너가 record·batch 오류를 오류 처리기에 전달하는 공통 계약이다. 대표 구현체인 [`DefaultErrorHandler`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultErrorHandler.java)는 `FailedBatchProcessor`를 상속하고 이 인터페이스를 구현한다.

```java
public class DefaultErrorHandler extends FailedBatchProcessor implements CommonErrorHandler {

    @Override
    public void handleRemaining(Exception exception, List<ConsumerRecord<?, ?>> records,
            Consumer<?, ?> consumer, MessageListenerContainer container) {

        SeekUtils.seekOrRecover(exception, records, consumer, container, isCommitRecovered(),
                getFailureTracker(), this.logger, getLogLevel());
    }
}
```

record 처리의 호출 관계는 `KafkaMessageListenerContainer` → `CommonErrorHandler.handleRemaining()` → `DefaultErrorHandler.handleRemaining()` → `SeekUtils.seekOrRecover()`다. `seekOrRecover()`는 `FailureTracker`의 BackOff 상태를 사용해 재전달할지 recoverer를 호출할지 정하고, 필요하면 Consumer 위치를 seek한다. batch의 구체적인 실패 레코드는 `DefaultErrorHandler.handleBatch()`에서 `FailedBatchProcessor`의 처리로 전달되며, 전체 batch fallback 구현체는 `FallbackBatchErrorHandler`다.

## 참고

- [공식 Reference: Retrying Deliveries](https://docs.spring.io/spring-kafka/reference/4.1/kafka/receiving-messages/retrying-deliveries.html)
- [공식 Reference: Handling Exceptions - DefaultErrorHandler](https://docs.spring.io/spring-kafka/reference/4.1/kafka/annotation-error-handling.html#default-eh)
- [Spring Kafka 4.1.1 DefaultErrorHandler 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultErrorHandler.java)
