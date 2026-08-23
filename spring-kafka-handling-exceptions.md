# Handling Exceptions

공식 문서: [Handling Exceptions](https://docs.spring.io/spring-kafka/reference/kafka/annotation-error-handling.html) · 기준 버전: Spring for Apache Kafka 4.1.1

**한 줄 요약: 리스너가 처리하지 못한 예외를 컨테이너가 받아, 재전달·복구(DLT 등)·중지·트랜잭션 롤백 중 하나로 결정하는 기능이다.**

## 사용 시점

- 일시 장애에는 같은 레코드를 잠시 뒤 다시 처리하고 싶을 때: `DefaultErrorHandler`와 `BackOff`.
- 계속 실패한 레코드를 건너뛰고 DLT 같은 별도 경로로 보내고 싶을 때: 복구기(`ConsumerRecordRecoverer`)를 둔 `DefaultErrorHandler`.
- 예외 종류에 따라 재시도와 컨테이너 중지를 나누고 싶을 때: `CommonDelegatingErrorHandler`.
- Kafka 트랜잭션을 사용하고 실패를 반드시 롤백해야 할 때: 컨테이너 오류 처리기 대신 `AfterRollbackProcessor`.
- 요청/응답 리스너에서 실패 응답을 만들거나, 메시지 변환 결과를 기준으로 보조 처리를 할 때: `@KafkaListener(errorHandler = "...")`.

## 두 오류 처리 지점

`KafkaListenerErrorHandler`와 `CommonErrorHandler`는 같은 역할이 아니다. 전자는 **애너테이션 메서드 호출 주변**, 후자는 **리스너 컨테이너의 소비·오프셋 처리 주변**의 확장 지점이다.

```mermaid
flowchart LR
    A[Kafka Consumer<br />ConsumerRecord] --> B[리스너 컨테이너]
    B --> C[메시지 어댑터]
    C --> D[@KafkaListener 메서드]
    D -->|예외| E[KafkaListenerErrorHandler<br />선택 사항]
    E -->|예외를 다시 던짐| F[CommonErrorHandler<br />컨테이너 범위]
    F --> G[재전달 · 복구 · 중지]
    D -->|트랜잭션 예외| H[트랜잭션 롤백]
    H --> I[AfterRollbackProcessor]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,B,C,D primary
    class E,F,I accent
    class G,H note
```

### `@KafkaListener` 오류 처리기

`errorHandler` 속성에는 `KafkaListenerErrorHandler` 빈 이름을 둔다. 이 함수형 인터페이스는 변환된 `Message<?>`와 `ListenerExecutionFailedException`을 받는다.

```java
@FunctionalInterface
public interface KafkaListenerErrorHandler {

    Object handleError(Message<?> message,
            ListenerExecutionFailedException exception) throws Exception;
}
```

- 반환값은 컨테이너 관점에서는 무시된다. 오류 처리기가 원래 예외 또는 새 예외를 던지면 그 예외가 컨테이너로 전달된다.
- `ConsumerAwareListenerErrorHandler`는 `Consumer`를, `ManualAckListenerErrorHandler`는 수동 ack 모드의 `Acknowledgment`까지 받는다.
- 이 지점에서 `Consumer.seek()`를 호출하면 안 된다. 컨테이너가 그 seek를 알지 못해 이후 오프셋 처리와 불일치할 수 있다.
- 원본 `ConsumerRecord`가 필요하면 `MessagingMessageConverter` 또는 `BatchMessagingMessageConverter`의 `rawRecordHeader`를 켜 `KafkaHeaders.RAW_DATA` 헤더로 받는다. 예를 들어 오류 처리기에서 `DeadLetterPublishingRecoverer`를 호출할 수 있다.

## 컨테이너 오류 처리기

`CommonErrorHandler`는 record·batch 리스너를 함께 다루는 컨테이너 계약이다. 컨테이너 팩토리에 설정하면 그 팩토리가 만드는 리스너에 적용된다.

```java
factory.setCommonErrorHandler(new DefaultErrorHandler(
        new FixedBackOff(1000L, 2L)));
```

처리기가 예외 없이 끝나면 컨테이너는 `isAckAfterHandle()` 값을 보고 처리된 레코드의 오프셋을 커밋할지 결정한다. 기본값은 `true`다. 컨테이너는 오류 처리기를 호출하기 전에 이미 보류 중인 오프셋 커밋을 수행한다.

| 구현체 | 처리 범위 | 선택 기준 |
| --- | --- | --- |
| `DefaultErrorHandler` | record와 batch | 재시도 후 레코드 복구가 기본 전략일 때 |
| `CommonContainerStoppingErrorHandler` | record와 batch | 예외가 나면 컨테이너를 멈추고 운영 개입을 기다릴 때 |
| `CommonDelegatingErrorHandler` | record와 batch | 예외 타입별로 다른 처리기를 선택할 때 |
| `CommonLoggingErrorHandler` | record와 batch | 재전달·seek 없이 예외만 기록할 때 |
| `CommonMixedErrorHandler` | record와 batch | record 리스너와 batch 리스너의 정책을 분리할 때 |

`CommonDelegatingErrorHandler`의 모든 delegate는 `ackAfterHandle`, `seekAfterError`처럼 처리 결과에 영향을 주는 속성이 서로 호환되어야 한다.

## 기본 재시도와 복구

`DefaultErrorHandler`는 `BackOff`가 허용하는 동안 실패 레코드를 재전달한다. `FixedBackOff(1000L, 2L)`은 1초 간격으로 **두 번 재시도**, 즉 처음 전달을 포함해 최대 세 번 처리한다. 횟수를 모두 쓰면 기본 복구기는 실패 레코드를 로그로 남긴다. 실제 DLT 발행처럼 다른 동작을 하려면 `ConsumerRecordRecoverer`를 제공한다.

```java
DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(template);
DefaultErrorHandler errorHandler =
        new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 2L));
```

- 기본 설정은 `FixedBackOff(0L, 9L)`이며, 최초 전달을 포함해 10번 실패한 뒤 복구한다.
- `FixedBackOff.UNLIMITED_ATTEMPTS`는 사실상 무한 재시도다.
- 역직렬화·메시지 변환·메서드 인자 해석처럼 재전달해도 해결될 가능성이 낮은 예외는 기본적으로 재시도하지 않고 즉시 복구기에 넘긴다. `addNotRetryableExceptions()`로 더 추가할 수 있다.
- `seekAfterError=false`이면 실제 seek 대신 컨테이너가 미처리 레코드를 보관했다가, consumer를 살리기 위한 pause된 `poll()` 뒤 리스너로 다시 전달한다.
- 긴 대기 시간이 `max.poll.interval.ms`를 넘길 수 있으면 `ContainerPausingBackOffHandler`를 사용한다. 이 구현체는 대기 동안 컨테이너를 pause하고 다시 resume한다. 실제 대기 해상도는 `pollTimeout`의 영향을 받는다.

### 구현체와 호출 경로

`CommonErrorHandler`는 인터페이스일 뿐이며, 기본 구현체인 [`DefaultErrorHandler`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultErrorHandler.java)가 record 실패를 `FailedRecordTracker`와 seek/복구 유틸리티에 연결한다.

```java
@Override
public void handleRemaining(Exception thrownException,
        List<ConsumerRecord<?, ?>> records, Consumer<?, ?> consumer,
        MessageListenerContainer container) {

    SeekUtils.seekOrRecover(thrownException, records, consumer, container,
            isCommitRecovered(), getFailureTracker(), this.logger, getLogLevel());
}
```

컨테이너의 실제 분기는 [`KafkaMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java)에 있다. `seeksAfterHandling()`이 참이면 실패 레코드와 같은 poll의 남은 레코드를 `handleRemaining()`에 넘긴다. 거짓이면 `handleOne()`의 반환값이 `false`일 때 컨테이너가 해당 레코드를 보관하여 다시 제출한다.

```java
this.commonErrorHandler.handleRemaining(rte, retryRecords, this.consumer,
        KafkaMessageListenerContainer.this.thisOrParentContainer);
```

즉 **`DefaultErrorHandler`가 재시도 정책을 판단하고, 컨테이너가 그 결과에 따라 seek 또는 보관된 레코드의 재전달을 수행한다.**

## Record·batch 차이

record 리스너에서 실패하면 `DefaultErrorHandler`는 실패 레코드와 그 뒤 미처리 레코드를 다시 받도록 처리한다. 실패 이전에 정상 처리된 레코드의 오프셋은 커밋될 수 있다.

batch 리스너는 실패 위치를 알 수 있도록 `BatchListenerFailedException`에 실패 `ConsumerRecord` 또는 인덱스를 넣어 던져야 한다. 그러면 실패 이전 오프셋을 커밋하고, 실패 레코드와 이후 레코드를 재전달하며, 복구에 성공하면 실패 레코드의 오프셋을 커밋한다. 다른 예외를 던지면 `FallbackBatchErrorHandler`가 메모리에 보관한 **전체 batch**를 재시도한다. 이 전체 batch 재시도 방식은 트랜잭션과 함께 쓸 수 없다.

`@RetryableTopic` 기반 Non-Blocking Retries는 batch 리스너를 지원하지 않는다. batch DLT 처리는 `DefaultErrorHandler`와 `DeadLetterPublishingRecoverer` 조합을 사용한다.

## 트랜잭션과 롤백 후 처리

트랜잭션 컨테이너는 기본적으로 `CommonErrorHandler`를 설정하지 않는다. 리스너 예외가 트랜잭션을 롤백하도록 두고, 롤백 뒤 처리는 `AfterRollbackProcessor`가 맡는다. 트랜잭션에서 사용자 정의 컨테이너 오류 처리기를 설정했다면, 롤백을 원할 경우 그 처리기가 예외를 다시 던져야 한다.

대표 구현체 [`DefaultAfterRollbackProcessor`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultAfterRollbackProcessor.java)는 기본적으로 실패 레코드를 포함한 미처리 레코드에 seek를 수행한다. record 리스너에서는 `BackOff`와 recoverer를 설정해 반복 실패 레코드를 복구할 수 있다. batch 리스너는 실패 레코드를 컨테이너가 알 수 없어 기본적으로 batch 전체를 다시 처리한다. `batchRecoverAfterRollback`을 켜면 반복 실패 batch를 복구할 수 있다.

## 전달 횟수와 DLT 정보

record 리스너에서는 `deliveryAttemptHeader=true`이고 `DeliveryAttemptAware` 구현체를 쓸 때 `KafkaHeaders.DELIVERY_ATTEMPT`를 활성화할 수 있다. 값은 1부터 증가한다. `DefaultErrorHandler`와 `DefaultAfterRollbackProcessor`가 이 기능을 지원한다.

`DeadLetterPublishingRecoverer`의 기본 목적지는 `<원본 토픽>-dlt`와 같은 partition이다. 따라서 기본 목적지를 쓴다면 DLT partition 수는 원본 이상이어야 한다. DLT 레코드에는 원본 topic·partition·offset과 예외 클래스·메시지·stack trace 등의 헤더가 추가된다.

## 공식 근거

- [Spring Kafka 4.1.1 Handling Exceptions](https://docs.spring.io/spring-kafka/reference/kafka/annotation-error-handling.html)
- [CommonErrorHandler 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/CommonErrorHandler.java)
- [DefaultErrorHandler 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultErrorHandler.java)
- [DefaultAfterRollbackProcessor 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultAfterRollbackProcessor.java)

## 연구 기록

- [CommonErrorHandler DLT 트랜잭션 실험](spring-kafka-common-error-handler-dlt-transaction-experiment)
