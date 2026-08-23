# Exactly Once Semantics

상위 문서: [Using Spring for Apache Kafka](spring-kafka-using-spring)
공식 문서: [Exactly Once Semantics](https://docs.spring.io/spring-kafka/reference/4.1/kafka/exactly-once.html)
기준 버전: Spring Kafka **4.1.1**

> **한 줄: 리스너가 읽은 메시지의 처리 결과·다음 Kafka 메시지 발행·offset 확정을 하나의 Kafka 트랜잭션으로 묶어, `read → process → write` 결과가 한 번만 보이게 한다.**

## 사용 시점

입력 토픽의 메시지를 처리한 뒤 다른 Kafka 토픽에 결과를 발행하고, **결과 메시지와 입력 offset을 함께 확정해야 할 때** 사용한다. 예를 들어 입력 이벤트를 변환해 출력 토픽으로 전달하는 파이프라인에서, 출력은 성공했는데 offset이 확정되지 않거나 그 반대인 중간 상태를 피하는 용도다.

이는 "리스너 메서드가 단 한 번만 실행된다"는 기능이 아니다. 공식 문서가 보장하는 범위는 `read → process → write` **시퀀스의 결과**이며, read와 process 자체는 at-least-once다. 따라서 처리 코드가 Kafka 밖으로 보내는 HTTP 요청·데이터베이스 변경까지 자동으로 exactly-once가 되는 것은 아니다.

## 공식 동작

리스너 컨테이너에 `KafkaAwareTransactionManager`를 설정하면 컨테이너가 리스너 호출 **전에** Kafka 트랜잭션을 시작한다. 리스너 안에서 수행한 `KafkaTemplate` 작업은 그 트랜잭션에 참여한다.

| 리스너 처리 결과 | 컨테이너가 하는 일 | Kafka에 보이는 결과 |
| --- | --- | --- |
| 정상 반환 | offset을 `producer.sendOffsetsToTransaction()`으로 트랜잭션에 넣고 transaction manager가 commit한다. | 출력 record와 입력 offset이 함께 확정된다. |
| 예외 발생 | 트랜잭션을 rollback하고 Consumer 위치를 되돌린다. | 트랜잭션에서 보이지 않는 출력은 폐기되고, 다음 `poll()`에서 record를 다시 가져온다. |

record 리스너는 record마다, batch 리스너는 batch마다 이 처리를 적용한다. 반복 실패 record의 처리 정책은 별도의 [After-rollback Processor](https://docs.spring.io/spring-kafka/reference/4.1/kafka/annotation-error-handling.html#after-rollback)에서 다룬다.

## 구성 요소와 흐름

```mermaid
flowchart LR
    I[입력 토픽 record]:::primary --> C[리스너 컨테이너]:::accent
    C --> T[Kafka 트랜잭션 시작]:::accent
    T --> L[리스너 처리]:::primary
    L --> K[KafkaTemplate 출력 발행]:::primary
    K --> O[offset를 트랜잭션에 추가]:::note
    O --> S[트랜잭션 commit]:::success
    L -->|예외| R[트랜잭션 rollback]:::danger
    R --> P[Consumer 위치 복원]:::note
    P --> I

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    classDef success fill:#dcfce7,stroke:#16a34a,color:#14532d,stroke-width:1px
    classDef danger fill:#fee2e2,stroke:#dc2626,color:#7f1d1d,stroke-width:1px
```

`KafkaAwareTransactionManager`는 컨테이너에게 Kafka 트랜잭션을 제어할 수 있음을 알리는 계약이다. 대표 구현체인 [`KafkaTransactionManager`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/transaction/KafkaTransactionManager.java)는 하나의 `ProducerFactory`를 대상으로 동작하며, transaction-capable `ProducerFactory`가 아니면 생성할 수 없다. `KafkaTemplate`은 thread-bound producer를 자동 감지하여 같은 트랜잭션에 참여한다.

## 버전·브로커 제약

Spring for Apache Kafka 3.0부터는 `EOSMode.V2`만 지원한다. <u>Kafka broker 2.5 이상이 필요하다.</u>

`V2`는 offset과 함께 보낸 Consumer metadata로 broker가 producer fencing 여부를 판단하는 방식이다. 따라서 이전 방식과 달리 `group.id/topic/partition` 조합마다 producer를 만들 필요가 없다. `ContainerProperties.EOSMode`의 유일한 값도 [`V2`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ContainerProperties.java#L185-L196)다.

## 라이브러리 소스 확인

컨테이너의 실행 구현체는 [`KafkaMessageListenerContainer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java)다. 이 구현체는 `ContainerProperties`의 `KafkaAwareTransactionManager`로 `TransactionTemplate`을 만들고, record 리스너를 호출할 때 다음처럼 트랜잭션 안에서 실행한다.

```java
transactionTemplate.executeWithoutResult((status) -> {
    if (this.kafkaTxManager != null) {
        this.producer = getTxProducer();
    }
    RuntimeException aborted = doInvokeRecordListener(cRecord, iterator);
    if (aborted != null) {
        throw aborted;
    }
});
```

성공 경로에서는 컨테이너가 pending offset을 만들고 아래 호출로 transaction에 추가한다. 이 호출은 일반 Consumer offset commit이 아니라 **producer transaction의 일부**다.

```java
prod.sendOffsetsToTransaction(commits, this.consumer.groupMetadata());
```

[`KafkaTransactionManager`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/transaction/KafkaTransactionManager.java)는 commit 시 `KafkaResourceHolder.commit()`을, rollback 시 `KafkaResourceHolder.rollback()`을 호출한다. 따라서 호출 관계는 `KafkaMessageListenerContainer → TransactionTemplate → KafkaTransactionManager → KafkaResourceHolder`이며, 그 안에서 `KafkaTemplate`이 같은 producer를 사용한다.

## 참고

- [Exactly Once Semantics 공식 문서](https://docs.spring.io/spring-kafka/reference/4.1/kafka/exactly-once.html)
- [KIP-447: Producer scalability for exactly once semantics](https://cwiki.apache.org/confluence/display/KAFKA/KIP-447%3A+Producer+scalability+for+exactly+once+semantics)
- [KIP-732: Deprecate eos-alpha and replace eos-beta with eos-v2](https://cwiki.apache.org/confluence/display/KAFKA/KIP-732%3A+Deprecate+eos-alpha+and+replace+eos-beta+with+eos-v2)
