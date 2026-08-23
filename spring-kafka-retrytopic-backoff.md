# RetryableTopic 지연과 파티션 Pause

관련 문서: [실패 라우팅과 DLT](spring-kafka-retrytopic-routing), [등록과 컨테이너 생성](spring-kafka-retrytopic-registration), [커스터마이징 표면](spring-kafka-retrytopic-customization)

소스: [KafkaBackoffAwareMessageListenerAdapter](https://github.com/spring-projects/spring-kafka/blob/v3.3.11/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/KafkaBackoffAwareMessageListenerAdapter.java), [RetryTopicConfigurationSupport](https://github.com/spring-projects/spring-kafka/blob/v3.3.11/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurationSupport.java).

## 지연의 위치

retry record는 broker에서 delay queue처럼 보관되지 않는다. 실패 직후 retry topic에 기록되며 `DEFAULT_HEADER_BACKOFF_TIMESTAMP`가 다음 실행 시각을 담는다. retry consumer가 그 시각보다 빨리 poll하면 해당 파티션을 pause한다.

```mermaid
flowchart LR
    A[원본 처리 실패] --> B[retry topic 즉시 발행]
    B --> C[retry consumer poll]
    C --> D[backoff timestamp 검사]
    D --> E[이르면 partition pause]
    E --> F[scheduler가 resume]
    F --> G[같은 record 재소비]
    D --> H[시간 경과]
    H --> G

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class B,D,E,F accent
    class A,C,G,H primary
```

## 실제 listener adapter 코드

RetryableTopic decorator는 원래 message listener를 `KafkaBackoffAwareMessageListenerAdapter`로 감싼다. adapter의 record 수신 경로는 다음과 같다.

```java
@Override
public void onMessage(ConsumerRecord<K, V> consumerRecord,
        @Nullable Acknowledgment acknowledgment, @Nullable Consumer<?, ?> consumer) {

    maybeGetBackoffTimestamp(consumerRecord)
            .ifPresent(nextExecutionTimestamp -> this.kafkaConsumerBackoffManager
                    .backOffIfNecessary(createContext(consumerRecord,
                            nextExecutionTimestamp, consumer)));
    try {
        invokeDelegateOnMessage(consumerRecord, acknowledgment, consumer);
    }
    catch (Exception ex) {
        throw new TimestampedException(ex, Instant.now(this.clock));
    }
}

private KafkaConsumerBackoffManager.Context createContext(ConsumerRecord<K, V> data,
        long nextExecutionTimestamp, Consumer<?, ?> consumer) {

    return this.kafkaConsumerBackoffManager.createContext(nextExecutionTimestamp,
            this.listenerId, new TopicPartition(data.topic(), data.partition()), consumer);
}
```

시간이 아직 오지 않았으면 `backOffIfNecessary`가 delegate 호출 전에 `KafkaBackoffException`을 발생시킨다. 이 예외가 handler/recoverer까지 도달하더라도 RetryableTopic recoverer는 다음 topic으로 보내지 않고 다시 던진다. 그 결과 offset은 commit되지 않고 resume 뒤 같은 record가 재전달된다.

## 기본 pause 구현

`RetryTopicConfigurationSupport`는 기본 component factory가 `ContainerPartitionPausingBackOffManagerFactory`를 반환하면 scheduler 기반 handler를 주입한다.

```java
private void configurePartitionPausingFactory(
        ContainerPartitionPausingBackOffManagerFactory factory,
        @Nullable ListenerContainerRegistry registry, @Nullable TaskScheduler scheduler) {

    Assert.notNull(scheduler,
            "Either a RetryTopicSchedulerWrapper or TaskScheduler bean is required");
    factory.setBackOffHandler(new ContainerPausingBackOffHandler(
            new ListenerContainerPauseService(registry, scheduler)));
}
```

pause 대상은 consumer 전체가 아니라 `TopicPartition`이다. 같은 retry topic의 다른 파티션은 계속 처리할 수 있다. 단, 한 partition에서 가장 앞의 record가 아직 이르면 그 partition 뒤의 record도 함께 기다린다.

## 지연 정확도와 순서

- `delay`는 scheduler, poll, 리밸런스, broker/network 처리 시간의 영향을 받는 목표 시각이다. 정밀 타이머가 아니다.
- 원본 topic은 실패 record를 retry topic으로 보낸 뒤 다음 record를 계속 처리한다. 원본 파티션의 strict processing order는 깨진다.
- 같은 key의 선행 record가 retry 중일 때 후행 record가 원본에서 성공할 수 있다. 상태 변경 이벤트는 version, sequence, idempotency를 고려해야 한다.
- retry topic lag에는 실제 장애뿐 아니라 미래 실행 시각의 record도 포함된다. lag만으로 재시도 실패율을 판단하지 말고 attempt/header와 예정 시각을 같이 본다.

## 운영 설정

- retry topic retention은 최대 delay, 전체 `timeout`, 운영 재처리 기간보다 길어야 한다.
- retry topic partition 수를 충분히 두면 서로 다른 key/partition의 head-of-line blocking을 줄일 수 있다.
- retry listener의 concurrency는 retry topic partition 수를 넘겨도 병렬성이 늘지 않는다.
- scheduler thread pool은 동시에 pause된 partition과 resume 작업량을 감당해야 한다.
- 긴 지연을 `DefaultErrorHandler`의 blocking backoff로 구현하지 않는다. 그 방식은 source partition과 consumer 처리 시간을 점유한다.
