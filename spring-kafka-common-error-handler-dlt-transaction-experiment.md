# CommonErrorHandler DLT 트랜잭션 실험

관련 공식 문서: [Transactions](https://docs.spring.io/spring-kafka/reference/kafka/transactions.html), [Handling Exceptions](https://docs.spring.io/spring-kafka/reference/kafka/annotation-error-handling.html)
실험 환경: Spring Kafka **3.3.11**, Embedded Kafka

> **한 줄 요약:** transactional `DeadLetterPublishingRecoverer`의 DLT 발행은 리스너 transaction commit 실패와 함께 abort되어 `read_committed` consumer에게 보이지 않았다.

## 질문

리스너 컨테이너가 Kafka 트랜잭션으로 동작할 때, `CommonErrorHandler`의 `DeadLetterPublishingRecoverer`가 발행한 DLT는 원본 offset commit과 하나의 원자적 작업인가?

## 구성

- 리스너 컨테이너에 `KafkaTransactionManager`를 연결한다.
- 리스너는 항상 예외를 던진다.
- `DefaultErrorHandler`는 재시도 없이 즉시 RECOVER하고 `DeadLetterPublishingRecoverer`를 호출한다.
- recoverer는 transactional 옵션을 `true`로 생성한다.
- producer decorator가 **리스너 group의 `commitTransaction()`만 한 번 실패**시킨다.
- DLT consumer는 `read_committed`로 읽는다.

```kotlin
val recoverer = DeadLetterPublishingRecoverer(
    { kafkaTemplate },
    true,
) { record, _ -> TopicPartition("${record.topic()}-dlt", record.partition()) }

DefaultErrorHandler(recoverer, FixedBackOff(0, 0))
```

## 관측 흐름

```mermaid
flowchart LR
    A["Listener container TX"] --> B["CommonErrorHandler<br />RECOVER"]
    B --> C["DLT publish"]
    B --> E["원본 offset 포함<br />listener TX commit"]
    E --> F["commit 실패 · rollback"]
    F --> G["원본 record 재전달"]
    G --> H["두 번째 listener TX에서<br />DLT 발행과 commit"]
    H --> I["read_committed consumer가<br />DLT record 수신"]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,E,H primary
    class B,C accent
    class F,G,I note
```

## 결과

1. 첫 listener delivery에서 DLT send를 관측했다.
2. 이어지는 listener transaction commit을 강제로 실패시켰다.
3. 원본의 두 번째 delivery를 **error handler 진입 전**에 멈췄다. 따라서 두 번째 DLT send는 아직 일어나지 않았다.
4. 이 시점에 `read_committed` DLT delivery 수는 `0`이었다.
5. 두 번째 delivery를 재개하고 정상 commit한 뒤에만 DLT consumer가 한 건을 받았다.

| 항목 | 결과 |
| --- | --- |
| 첫 transaction의 DLT record | abort, `read_committed`에서 미관측 |
| 원본 offset | rollback |
| 원본 record | 재전달됨 |
| 두 번째 transaction의 DLT record | commit 뒤 한 건 수신 |
| DLT + offset 원자성 | 이 실험 구성에서 유지됨 |

**첫 DLT send가 호출되었더라도 listener transaction이 abort되면 DLT record는 확정되지 않았다.** 이 실험에서는 DLT 발행과 원본 offset commit이 같은 listener transaction 결과를 공유한다.

## 관측 로그

아래는 같은 실행에서 남긴 핵심 로그다. 두 번째 delivery를 멈춘 시점의 `FIRST_TX_ASSERTED`가 직접 근거다.

```text
event=SOURCE_DELIVERY payload=poison deliveries=1
event=DLT_SEND topic=common-error-handler-tx-dlt sends=1
event=LISTENER_TX_COMMIT_FAILED group=g-common-error-handler
event=SOURCE_DELIVERY payload=poison deliveries=2
event=SECOND_DELIVERY_BLOCKED payload=poison
event=FIRST_TX_ASSERTED dltSends=1 dltReadCommitted=0 sourceDeliveries=2
event=SECOND_DELIVERY_RELEASED payload=poison
event=DLT_SEND topic=common-error-handler-tx-dlt sends=2
event=DLT_READ_COMMITTED payload=poison deliveries=1
```

`DLT_SEND=1` 뒤 commit을 실패시켰고, 두 번째 DLT 발행을 막은 상태에서 `dltReadCommitted=0`을 확인했다. 따라서 첫 send는 Kafka broker로 전송 요청까지 갔지만, 첫 listener transaction의 commit 결과로 확정되지 않았다.

## 캡처

![Embedded Kafka 통합 테스트 결과: 1 test, 0 failures, 100% successful](common-error-handler-dlt-transaction-test.png)

캡처는 실행 성공 여부만 보여 준다. 원자성 판단의 근거는 위의 **관측 로그와 `dltReadCommitted=0` assertion**이다.

## 재현 코드

[통합 테스트 소스](https://github.com/ImGdevel/Kafka/blob/main/kafka-retry-dlt/src/test/kotlin/com/study/kafka/retry/commonerrorhandlertx/CommonErrorHandlerDltTransactionTest.kt)

```powershell
.\gradlew.bat :kafka-retry-dlt:test --tests "com.study.kafka.retry.commonerrorhandlertx.CommonErrorHandlerDltTransactionTest"
```

결과: `1 test`, `0 failures`, `BUILD SUCCESSFUL`.

## 범위

이 결과는 이 저장소의 Spring Kafka 3.3.11, 위 recoverer·container 설정, Embedded Kafka에서 재현한 동작이다. 라이브러리 업그레이드 또는 recoverer·container 설정 변경 뒤에는 같은 테스트를 다시 실행해 확인한다.

`transactional = true`로 만든 recoverer, 동일 `KafkaTemplate`/`KafkaTransactionManager` 기반 리스너 컨테이너를 대상으로 한다. recoverer·template·container 설정을 변경하면 같은 관측 절차를 다시 실행한다.

## 출처

- [Spring Kafka Reference - Transactions](https://docs.spring.io/spring-kafka/reference/kafka/transactions.html)
- [Spring Kafka Reference - After Rollback Processor](https://docs.spring.io/spring-kafka/reference/kafka/annotation-error-handling.html)
- [DeadLetterPublishingRecoverer (3.3.11)](https://github.com/spring-projects/spring-kafka/blob/v3.3.11/spring-kafka/src/main/java/org/springframework/kafka/listener/DeadLetterPublishingRecoverer.java)
