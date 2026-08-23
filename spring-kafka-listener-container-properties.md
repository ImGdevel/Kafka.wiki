# Listener Container Properties

상위 문서: [Using Spring for Apache Kafka](spring-kafka-using-spring)
공식 문서: [Listener Container Properties](https://docs.spring.io/spring-kafka/reference/4.1/kafka/container-props.html)
기준 버전: Spring Kafka **4.1.1**

> **한 줄: `ContainerProperties`는 리스너 컨테이너가 어디서 메시지를 받고, 언제 offset을 확정하며, 언제 멈추고 관측할지를 정하는 설정 묶음이다.**

## 사용 시점

리스너 컨테이너의 기본 동작만으로 부족해, offset 커밋 시점·poll 간격·중지 시점·인증 오류 회복·관측 방식을 조정할 때 사용한다. `@KafkaListener`를 쓰더라도 팩토리가 만드는 컨테이너가 이 설정을 사용한다.

모든 값을 한꺼번에 정하는 설정 파일이 아니다. 예를 들어 **처리 성공 뒤 offset을 언제 확정할지**가 문제면 `ackMode`와 커밋 설정을, Consumer가 poll하지 않는 상태를 감지하려면 `monitorInterval`·`noPollThreshold`를 확인한다.

## 구성 요소와 흐름

```mermaid
flowchart LR
    P[ContainerProperties]:::accent --> C[KafkaMessageListenerContainer]:::primary
    C --> K[Kafka Consumer poll]:::primary
    K --> L[MessageListener 호출]:::accent
    L --> A[AckMode에 따른 offset 처리]:::note
    A --> O[commitSync 또는 commitAsync]:::primary
    P --> M[중지·idle·monitor·metrics 설정]:::note
    M --> C

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
```

`ContainerProperties`는 구독 대상을 받는 생성자와 리스너 설정을 함께 가진다. 토픽 배열, 토픽 패턴, 명시 파티션은 **서로 배타적이며 하나는 반드시 제공**해야 한다. 실제 실행 구현체인 `KafkaMessageListenerContainer`는 이 객체를 읽어 Consumer와 `ListenerConsumer`를 만들고, `poll()`한 레코드를 리스너에 전달한다. 여러 Consumer가 필요하면 `ConcurrentMessageListenerContainer`가 같은 설정을 자식 `KafkaMessageListenerContainer`들에 적용한다.

## 공식 설정 목록: 무엇을 정하는가

아래 기본값은 모두 공식 Reference 4.1.1의 표를 따른다. 설정은 관심사별로 묶어 읽는 편이 낫다.

### 구독·Consumer 식별·기동

| 속성 | 기본값 | 동작 |
| --- | --- | --- |
| `topics` / `topicPattern` / `topicPartitions` | 필수 | 구독 토픽, 정규식 토픽, 또는 명시 파티션. 서로 배타적이다. |
| `groupId` | `null` | Consumer Factory의 `group.id`를 덮어쓴다. `@KafkaListener`의 `id` 또는 `groupId`로 자동 설정될 수 있다. |
| `clientId` | 빈 문자열 | Consumer `client.id` 접두사. 동시 컨테이너는 Consumer별로 `-n` 접미사를 붙인다. |
| `kafkaConsumerProperties` | 없음 | Consumer Factory에 둔 임의의 Consumer 속성을 컨테이너별로 덮어쓴다. |
| `listenerTaskExecutor` | `SimpleAsyncTaskExecutor` | Consumer 스레드를 실행한다. |
| `consumerStartTimeout` | 30초 | Consumer 시작을 기다린 뒤 오류 로그를 남기기까지의 시간이다. |
| `missingTopicsFatal` | `false` | `true`이면 지정 토픽이 브로커에 없을 때 시작하지 않는다. |
| `topicCheckTimeout` | 30초 | `missingTopicsFatal=true`일 때 `describeTopics` 완료를 기다리는 시간이다. |
| `assignmentCommitOption` | `LATEST_ONLY_NO_TX` | 파티션 할당 직후 초기 위치를 커밋할지 정한다. 기본값은 `auto.offset.reset=latest`인 경우에만, 트랜잭션 밖에서 커밋한다. |

### offset 확정과 트랜잭션

| 속성 | 기본값 | 동작 |
| --- | --- | --- |
| `ackMode` | `BATCH` | pending offset을 언제 확정할지 정한다. 상세 의미는 [Manually Committing Offsets](spring-kafka-manually-committing-offsets)를 따른다. |
| `ackCount` | 1 | `COUNT`, `COUNT_TIME` 모드에서 커밋 전 처리할 레코드 수다. |
| `ackTime` | 5000ms | `TIME`, `COUNT_TIME` 모드에서 pending offset을 커밋하기 전 최대 시간이다. |
| `asyncAcks` | `false` | 수동 ack의 순서가 뒤섞이는 것을 허용한다. 빈 offset 구간이 채워질 때까지 Consumer를 pause하고 커밋을 미룬다. |
| `syncCommits` | `true` | `true`면 `commitSync()`, `false`면 `commitAsync()`를 사용한다. |
| `syncCommitTimeout` | `null` | 동기 커밋 제한 시간. 미설정이면 `default.api.timeout.ms`, 없으면 60초를 사용한다. |
| `commitCallback` | `null` | `syncCommits=false`일 때 커밋 완료 뒤 호출한다. |
| `commitRetries` | 3 | 동기 커밋에서 `RetriableCommitFailedException` 발생 시 재시도 횟수다. 즉 기본값은 총 4회 시도다. |
| `commitLogLevel` | `DEBUG` | offset 커밋 로그 레벨이다. |
| `offsetAndMetadataProvider` | `null` | 커밋할 `OffsetAndMetadata`를 만든다. 미설정이면 빈 metadata를 사용한다. |
| `kafkaAwareTransactionManager` | `null` | Kafka 트랜잭션 관리자를 제공한다. |
| `transactionManager` | `null` | **3.2부터 deprecated**. `kafkaAwareTransactionManager`를 사용한다. |
| `eosMode` | `V2` | exactly-once semantics 모드다. |
| `batchRecoverAfterRollback` | `false` | batch 리스너 트랜잭션 rollback 뒤 batch recovery를 켠다. |
| `subBatchPerPartition` | `false` | batch 리스너에 `poll()` 결과를 파티션별 sub-batch로 나누어 전달한다. |
| `stopContainerWhenFenced` | `false` | `ProducerFencedException`이 발생하면 컨테이너를 중지한다. |
| `fixTxOffsets` | `false` | transactional producer를 `read_committed`로 읽을 때 끝 offset lag가 실제보다 크게 보이는 Kafka 문제를 보정한다. `isolation.level=read_committed`와 `max.poll.records > 1`일 때만 보정된다. |

**`asyncAcks=true`는 처리 순서가 바뀌어도 앞선 offset이 누락되지 않도록 Consumer를 멈출 수 있는 선택이다.** 처리량만을 위해 켜는 설정이 아니며, 공식 문서에서 `nack()`과 함께 사용할 수 없다고 명시한다.

### poll·pause·stop과 오류 회복

| 속성 | 기본값 | 동작 |
| --- | --- | --- |
| `pollTimeout` | 5000ms | `Consumer.poll()`에 전달하는 timeout이다. |
| `pollTimeoutWhilePaused` | 100ms | pause 상태에서의 `Consumer.poll()` timeout이다. |
| `idleBetweenPolls` | 0 | poll 사이 Consumer 스레드를 잠시 쉰다. batch 처리 시간과 이 값의 합은 `max.poll.interval.ms`보다 작아야 한다. |
| `pauseImmediate` | `false` | pause 요청 뒤 현재 record까지만 처리하고 멈춘다. `false`면 이전 poll의 레코드를 모두 처리한 뒤 멈춘다. 남은 레코드는 메모리에 보관했다가 resume 시 전달한다. |
| `stopImmediate` | `false` | stop 요청 뒤 현재 record까지만 처리하고 멈춘다. `false`면 이전 poll의 레코드를 모두 처리한 뒤 멈춘다. |
| `shutdownTimeout` | 10000ms | `stop()`이 Consumer 종료와 container stopped event 발행 전에 기다리는 최대 시간이다. |
| `authExceptionRetryInterval` | `null` | `AuthenticationException`·`AuthorizationException` 뒤 poll 사이에 대기할 시간. `null`이면 두 예외는 치명적이어서 컨테이너가 중지된다. |
| `restartAfterAuthExceptions` | `false` | 인증·인가 예외로 중지된 컨테이너를 다시 시작한다. |
| `checkDeserExWhenKeyNull` / `checkDeserExWhenValueNull` | `false` | key/value가 `null`일 때도 역직렬화 예외 header를 항상 검사한다. delegating deserializer 등에서 `ErrorHandlingDeserializer` 사용 여부를 알 수 없을 때 쓴다. |
| `onlyLogRecordMetadata` | `false` | `true`이면 오류·debug 로그에 전체 record 대신 `topic-partition@offset`만 남긴다. |
| `deliveryAttemptHeader` | `false` | delivery attempt header를 추가한다. |

`pauseImmediate`와 `stopImmediate`는 "현재 poll 결과를 끝까지 처리할지"를 정하는 설정이다. <u>둘 다 리스너 실행 중인 현재 record를 중간에 취소하지는 않는다.</u>

### idle·무응답 감지와 관측

| 속성 | 기본값 | 동작 |
| --- | --- | --- |
| `idleEventInterval` | `null` | 설정하면 `ListenerContainerIdleEvent`를 발행한다. |
| `idleBeforeDataMultiplier` | 5.0 | 첫 record를 받기 전에는 idle event 간격에 이 값을 곱한다. record를 받은 뒤에는 적용하지 않는다. |
| `idlePartitionEventInterval` | `null` | 설정하면 `ListenerContainerIdlePartitionEvent`를 발행한다. |
| `monitorInterval` | 30초 | Consumer thread의 무응답 여부를 검사하는 간격이다. |
| `noPollThreshold` | 3.0 | `pollTimeout`에 곱해 `NonResponsiveConsumerEvent`의 기준을 만든다. |
| `scheduler` | `ThreadPoolTaskScheduler` | Consumer monitor task를 실행한다. |
| `micrometerEnabled` | `true` | Consumer thread용 Micrometer timer를 유지한다. |
| `micrometerTags` | 빈 map | Micrometer metric에 붙일 정적 tag다. |
| `micrometerTagsProvider` | `null` | 각 `ConsumerRecord`로 동적 tag를 만든다. |
| `observationEnabled` | `false` | Micrometer Observation을 켠다. |
| `observationConvention` | `null` | record 정보를 바탕으로 timer와 trace의 동적 tag를 추가한다. |
| `logContainerConfig` | `false` | `true`이면 모든 container 속성을 INFO 로그로 남긴다. |

`NonResponsiveConsumerEvent`의 기준은 개념적으로 `noPollThreshold × pollTimeout`이다. 기본값이면 약 15초 동안 poll하지 않은 상태를 기준으로 보며, 실제 점검은 `monitorInterval`마다 수행한다.

### 리스너·확장 지점

| 속성 | 기본값 | 동작 |
| --- | --- | --- |
| `messageListener` | `null` | Kafka에서 받은 record를 처리할 `MessageListener` 계열 구현체다. |
| `adviceChain` | `null` | 리스너를 순서대로 감싸 호출할 Spring AOP `Advice` 체인이다. |
| `consumerRebalanceListener` | `null` | 파티션 revoke·assign 때 호출할 Consumer rebalance listener다. |

컨테이너 공통 부모인 `AbstractMessageListenerContainer`에는 다음 속성도 있다.

| 속성 | 기본값 | 동작 |
| --- | --- | --- |
| `afterRollbackProcessor` | `DefaultAfterRollbackProcessor` | 트랜잭션 rollback 뒤 호출한다. |
| `commonErrorHandler` | 조건부 | transaction manager가 없으면 기본 `DefaultErrorHandler`, `DefaultAfterRollbackProcessor`가 있는 transaction manager 환경에서는 `null`이다. |
| `recordInterceptor` / `batchInterceptor` | `null` | 각각 record/batch 리스너 호출 전 인터셉트한다. |
| `interceptBeforeTx` | `true` | interceptor를 트랜잭션 시작 전 호출할지 정한다. |
| `applicationEventPublisher` | application context | 컨테이너 이벤트를 발행한다. |

`batchErrorHandler`는 deprecated이며 `commonErrorHandler`를 사용한다. `recordInterceptor`는 record 리스너에만, `batchInterceptor`는 batch 리스너에만 적용된다.

## 라이브러리 소스 확인

[`ContainerProperties`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ContainerProperties.java)는 [`ConsumerProperties`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ConsumerProperties.java)를 상속하고 `ackMode`의 기본값을 `BATCH`로 둔다. 생성자는 구독 대상을 받아 `ConsumerProperties`에 넘긴다.

```java
public class ContainerProperties extends ConsumerProperties {

    private AckMode ackMode = AckMode.BATCH;

    public ContainerProperties(String... topics) {
        super(topics);
    }
}
```

[`AbstractMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/AbstractMessageListenerContainer.java#L510-L535)는 `setupMessageListener()`로 `messageListener`를 `ContainerProperties`에 넣고, `start()`가 `doStart()`를 호출하는 공통 실행 틀을 제공한다. 구현체인 [`KafkaMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L629-L899)의 내부 `ListenerConsumer`는 이 설정에서 `ackMode`, `syncCommits`, `pauseImmediate`, `stopImmediate` 등을 읽어 poll·리스너 호출·commit의 실제 동작을 결정한다.

```mermaid
flowchart LR
    CP[ContainerProperties] --> AM[AbstractMessageListenerContainer]
    AM --> KMLC[KafkaMessageListenerContainer]
    KMLC --> LC[ListenerConsumer]
    LC --> PC[poll·listener 호출·commit]
```

`ConcurrentMessageListenerContainer`의 구현체는 `concurrency`개의 `KafkaMessageListenerContainer`를 자식으로 관리한다. 이 속성은 `ContainerProperties` 표가 아니라 concurrent container 고유 속성으로, 기본값은 1이다.

## 참고

- [공식 Reference: Listener Container Properties](https://docs.spring.io/spring-kafka/reference/4.1/kafka/container-props.html)
- [ContainerProperties 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ContainerProperties.java)
- [AbstractMessageListenerContainer 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/AbstractMessageListenerContainer.java)
- [KafkaMessageListenerContainer 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java)
