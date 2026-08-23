# RetryableTopic 트랜잭션과 AfterRollbackProcessor

관련 문서: [ErrorHandler와 blocking retry](spring-kafka-retrytopic-errorhandler), [실패 라우팅과 DLT](spring-kafka-retrytopic-routing)

소스: [Spring Kafka transactions 문서](https://docs.spring.io/spring-kafka/reference/kafka/transactions.html), [DefaultAfterRollbackProcessor](https://github.com/spring-projects/spring-kafka/blob/v3.3.11/spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultAfterRollbackProcessor.java).

## 공식 제약

Spring Kafka는 non-blocking retry와 container transaction을 결합할 수 없다고 명시한다. `@RetryableTopic` 경로에서 listener가 예외를 던지면 전용 error handler가 다음 retry topic으로 publish하고 record를 recovered로 처리한다. 이 경우 container transaction은 rollback 경로가 아니라 commit 성공 경로가 된다.

```text
RetryableTopic
listener 예외 → 전용 DefaultErrorHandler → retry/DLT publish 성공 → recovered offset commit

Container transaction
listener 예외 → transaction rollback → AfterRollbackProcessor → seek 또는 recover
```

둘을 동시에 “동일한 실패 처리 체인”으로 설계하면 누가 offset commit, seek, rollback, recovery publish를 책임지는지 충돌한다.

## DefaultAfterRollbackProcessor의 역할

`DefaultAfterRollbackProcessor`는 RetryableTopic 내부 component가 아니다. container가 시작한 transaction이 rollback된 뒤 호출되는 별도 component다.

실제 생성자 코드에서 recoverer, backoff, transaction에 offset을 보낼 `KafkaOperations`, `commitRecovered`를 받는다.

```java
public DefaultAfterRollbackProcessor(@Nullable BiConsumer<ConsumerRecord<?, ?>, Exception> recoverer,
        BackOff backOff, @Nullable BackOffHandler backOffHandler,
        @Nullable KafkaOperations<?, ?> kafkaOperations, boolean commitRecovered) {

    super(recoverer, backOff, backOffHandler);
    this.kafkaTemplate = kafkaOperations;
    super.setCommitRecovered(commitRecovered);
    checkConfig();
    this.backOff = backOff;
    this.recoverer = (records, ex) -> {
        if (recoverer != null && !records.isEmpty()) {
            records.spliterator().forEachRemaining(record -> recoverer.accept(record, ex));
        }
    };
}
```

`commitRecovered=true`이면 transactional `KafkaOperations`가 필수다. record listener의 기본 rollback 처리기는 seek하여 실패 record를 다시 받도록 한다. backoff가 끝나면 recoverer를 호출하고, 설정에 따라 recovered offset을 transaction에 보낸다.

## KafkaTemplate transaction

retry forward에 쓰는 `KafkaOperations`/`KafkaTemplate`이 transaction-capable producer factory를 사용하면 transaction 경계도 따져야 한다.

- active Kafka transaction 안의 `KafkaTemplate` send는 그 transaction에 참여한다.
- transaction-capable template을 active transaction 밖에서 호출하면 기본적으로 `IllegalStateException`이 날 수 있다.
- non-transactional retry forward가 의도라면 template의 `allowNonTransactional` 여부와 producer factory 구성을 명시적으로 검증한다.

RetryableTopic은 원본 소비, 다음 topic 발행, source offset commit을 container transaction으로 원자화해 주는 기능이 아니다. forward publish 성공 뒤 source offset commit 전에 프로세스가 중단되면 동일 record가 두 번 retry topic으로 발행될 수 있다.

## 선택 기준

| 요구 | 우선 경로 |
| --- | --- |
| 긴 지연, 원본 partition 격리, 외부 API 일시 오류 | RetryableTopic |
| consume-process-produce EOS, rollback 후 seek 재처리 | container transaction + AfterRollbackProcessor |
| 짧은 일시 오류의 즉시 재시도 | DefaultErrorHandler blocking retry |

각 경로의 DLT/보상 정책을 섞지 않는다. transaction listener의 recoverer와 RetryableTopic recoverer는 별도 구성으로 유지한다.
