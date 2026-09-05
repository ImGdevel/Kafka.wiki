# 트랜잭션 재시도와 DLT

상위 문서: [Kafka 트랜잭션](kafka-transactions)

기준: Spring Kafka 4.1.1 문서와 구현. 아래 Java 코드는 String key/value 리스너를 위한 구성 조각이며 Kafka 브로커에서 실행 검증하지 않았다.

## 실패 경로 선택

| 방식 | 입력 처리 위치 | 출력 처리 | 적용 경계 |
|---|---|---|---|
| 트랜잭션 rollback 후 재조회 | 실패 처리를 확정하지 않음 | 취소된 결과 제외 | 컨테이너 + AfterRollbackProcessor |
| 실패 입력을 DLT로 확정 | 복구한 입력 offset 진행 | DLT 발행을 복구 transaction에 포함 가능 | 새 Kafka transaction |
| retry topic으로 전달 | 다음 토픽에서 재시도 | 원래 토픽 처리와 다른 단계 | Non-Blocking Retries |

Non-Blocking Retries는 Spring의 container transaction과 함께 사용할 수 없다. `@RetryableTopic`을 붙여두고 기존 출력·offset의 rollback 의미가 유지된다고 가정하지 않는다. 트랜잭션을 유지하며 같은 입력을 재처리하려면 rollback processor의 backoff와 복구 정책을 사용한다. [Spring 4.1.1 Transactions](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka-docs/src/main/antora/modules/ROOT/pages/kafka/transactions.adoc)

## Rollback 이후

리스너 예외가 컨테이너로 전달되면 기존 Kafka transaction을 rollback하고 `DefaultAfterRollbackProcessor`가 실패·미처리 레코드를 다시 조회하도록 consumer 위치를 조정한다. record 리스너에서는 실패 레코드별 재시도 횟수와 복구를 다룰 수 있다. batch 기본 동작은 batch 전체 재처리다.

커스텀 오류 처리기가 예외를 삼키고 정상 반환하면 rollback 대신 성공 경로로 갈 수 있다. transaction을 사용하는 컨테이너에는 별도 common error handler를 무심코 추가하지 않고, rollback 뒤 정책을 어디에서 적용하는지 확인한다. [After Rollback Processor](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka-docs/src/main/antora/modules/ROOT/pages/kafka/annotation-error-handling.adoc)

## DLT와 offset의 한 번의 확정

재시도 소진 후 원래 transaction은 이미 취소된 상태다. 복구를 새 transaction에서 실행하면 DLT 레코드와 원본 입력의 다음 offset을 함께 commit할 수 있다. 조건은 transaction-capable template, recovery에 참여하는 같은 factory, `commitRecovered=true`, 그리고 복구 실패의 예외 전달이다.

```java
@Bean
DefaultAfterRollbackProcessor<String, String> rollbackProcessor(
        KafkaTemplate<String, String> template) {
    var recoverer = new DeadLetterPublishingRecoverer(template,
            (record, exception) -> new TopicPartition(
                    record.topic() + "-dlt", record.partition()));
    recoverer.setFailIfSendResultIsError(true);

    // 첫 처리 + 재시도 두 번 뒤 복구. 일시 오류 대기 시간은 1초.
    return new DefaultAfterRollbackProcessor<String, String>(
            recoverer, new FixedBackOff(1000L, 2L), template, true);
}

// transactionalFactory를 구성할 때 추가한다.
factory.setAfterRollbackProcessor(rollbackProcessor);
```

이 template은 컨테이너 manager와 같은 factory를 사용하며 `allowNonTransactional`은 기본 false를 유지한다. 원본과 같은 partition 번호로 DLT에 보내므로 예제의 DLT는 원본과 같거나 더 많은 partition을 미리 준비한다. 파티션 수가 다르면 resolver 또는 검증 동작에 따라 실제 배치가 달라질 수 있으므로 운영에서 기본 라우팅에 의존하지 않는다.

4.1.1의 rollback processor는 recoverer가 성공한 뒤 복구한 레코드의 `offset + 1`과 consumer group metadata를 transaction에 추가한다. DLT recoverer는 이미 template transaction이 있으면 여기에 참여한다. DLT 발행에 별도 로컬 transaction을 강제로 열어 먼저 commit하거나 다른 factory를 쓰면 이 원자성 조건을 벗어난다. [Rollback processor 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultAfterRollbackProcessor.java), [DLT recoverer 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/DeadLetterPublishingRecoverer.java)

DLT로 보낸 결과를 읽는 consumer에도 `read_committed`가 필요하다. 여기서 성공한 복구는 원래 비즈니스 처리가 성공했다는 뜻이 아니라 실패 레코드를 별도 처리 대상으로 넘기고 원본 group을 진행시켰다는 뜻이다.

## 복구 실패

| 실패 | 처리 원칙 | 관측 |
|---|---|---|
| DLT 권한 거절·직렬화 실패 | recoverer 예외를 전달해 offset 확정 방지 | 발행 실패 원인, source 재전달 |
| DLT 발행 성공 뒤 recovery commit 실패 | 결과를 불확실한 commit으로 취급 | committed DLT와 원본 group offset 함께 확인 |
| recoverer 예외를 catch 후 반환 | 복구 성공으로 오인할 위험 | custom recoverer의 예외 처리 검토 |
| 복구 실패 반복 | 재시도 상태와 backoff 확인 | recovery failure 횟수, lag, 중지 정책 |

4.1.1 recoverer 구현에서 `failIfSendResultIsError` 기본값은 true다. 예제는 이 요구를 명시적으로 유지한다. 전송 future의 오류를 감추는 설정이나 사용자 callback은 source offset만 앞서 나가는 경로를 만들 수 있다.

recoverer가 예외를 던지면 실패 레코드는 다시 seek 대상에 포함된다. 기본적으로 recovery 실패 뒤 backoff 상태를 재설정해 다시 전달·재시도를 거친다. 프로세스 재시작에도 현재 메모리의 시도 횟수가 영구 보존된다고 가정하지 않는다. 업무상 최대 시도가 절대 제한이어야 한다면 별도 영속 상태 정책이 필요하다.

## 오류 분류와 대기

역직렬화·메시지 변환·메서드 인자 해석·타입 오류처럼 같은 데이터를 다시 읽어 해결되기 어려운 예외는 기본 fatal 분류에 포함되며 즉시 recoverer로 간다. 업무 예외를 추가하거나 분류 map을 교체할 수 있다. 일시적인 외부 장애와 영구적인 입력 오류를 같은 무한 재시도로 처리하지 않는다.

`FixedBackOff(1000L, 2L)`의 2는 첫 시도를 제외한 재시도 횟수다. fatal 분류와 recovery 실패 재설정 때문에 모든 오류에서 총 호출이 항상 3회라는 뜻은 아니다. 긴 대기는 poll 주기와 컨테이너 종료 응답성에도 영향을 준다. backoff를 정할 때 `max.poll.interval.ms`와 실제 처리·전송 대기 시간을 함께 계산한다.

역직렬화 실패 DLT에는 원래 byte 배열이 담길 수 있다. 위 String 전용 예제는 그 경로를 포괄하지 않는다. `ErrorHandlingDeserializer`와 byte[]를 처리할 수 있는 DLT serializer/template 선택을 추가로 구성해야 한다. [공식 dead-letter 처리](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka-docs/src/main/antora/modules/ROOT/pages/kafka/annotation-error-handling.adoc)

## Batch 복구

batch는 프레임워크가 실패한 단일 레코드를 알지 못하므로 기본적으로 전체 batch가 다시 전달된다. 3.2 이후의 `ContainerProperties.setBatchRecoverAfterRollback(true)`는 반복 실패하는 batch 전체의 복구를 허용한다. 이는 성공 가능했던 다른 레코드까지 원래 경로에서 skip할 수 있는 정책이다.

레코드별 격리가 필요하면 record listener 또는 `BatchToRecordAdapter`의 복구 동작을 검토한다. batch에서 인덱스 하나만 실패했다고 자체 offset을 앞당기면 아직 확정되지 않은 다른 레코드를 건너뛸 수 있다. DLT로 옮긴 원본 topic·partition·offset과 business event ID를 보존해 재처리 범위를 명확히 한다.

## 검증 시나리오

1. 정상 레코드는 DLT 없이 출력과 source offset이 진행되는지 확인한다.
2. 일시 오류를 두 번 발생시키고 세 번째에 성공시켜 DLT 없이 복구되는지 확인한다.
3. 영구 오류를 발생시켜 DLT와 복구 offset이 같은 transaction에서 확정되는지 확인한다.
4. DLT 전송을 거절해 source가 복구 완료로 처리되지 않는지 확인한다.
5. recovery transaction 진행 중 종료해 committed DLT와 source offset의 일관성을 확인한다.
6. DLT를 원본으로 재발행했을 때 ID 중복 처리와 재실패 정책을 확인한다.

DLT는 replay 자체를 자동으로 안전하게 만드는 기능이 아니다. 원래 실패 원인의 수정, 대상 group과 토픽, event ID 유지, replay 감사 기록을 운영 정책으로 정한다.

## 연결 문서

- [DLT 도착 이후 복구 운영](dlt-recovery)
- [리스너와 offset 처리](transaction-spring-container)
- [Producer 경계와 cache](transaction-spring-producer)
- [DB 중복 방지와 Outbox](transaction-database-outbox)
- [Spring retry topic 트랜잭션 제한](spring-kafka-retrytopic-transactions)
