# Transactions

상위 문서: [Using Spring for Apache Kafka](spring-kafka-using-spring)
공식 문서: [Transactions](https://docs.spring.io/spring-kafka/reference/kafka/transactions.html)
기준 버전: Spring Kafka **4.1.1**

> **Kafka 트랜잭션은 여러 Kafka 전송과 소비한 offset을 한 단위로 확정하거나 취소하게 한다.**

## 사용 시점

한 처리에서 여러 레코드를 보내며 **전부 보이거나 전부 보이지 않아야 할 때**, 또는 메시지를 소비한 뒤 다른 Kafka 레코드를 발행하면서 소비 offset까지 함께 확정해야 할 때 사용한다. Spring Kafka는 `KafkaTransactionManager`, 트랜잭션 리스너 컨테이너, `KafkaTemplate`의 로컬 트랜잭션, 다른 Spring 트랜잭션 관리자와의 동기화를 제공한다.

Kafka와 데이터베이스를 함께 변경한다고 해서 하나의 분산 트랜잭션이 자동으로 만들어지는 것은 아니다. 동기화는 두 트랜잭션의 **commit 순서**를 정할 뿐이며, 먼저 commit한 쪽 뒤에 다른 쪽 commit이 실패하면 보상 처리는 애플리케이션의 책임이다.

## 트랜잭션을 켜는 조건

`DefaultKafkaProducerFactory`에 `transactionIdPrefix`를 설정하면 트랜잭션을 지원한다. 이때 factory는 하나의 공유 Producer 대신 트랜잭션 Producer를 cache한다. 호출자가 Producer를 `close()`하면 실제로 닫지 않고 cache로 돌려보내며, 새 Producer의 `transactional.id`는 `transactionIdPrefix + n`(`n`은 0부터 증가)이다.

```mermaid
flowchart LR
    app[애플리케이션] --> pf[DefaultKafkaProducerFactory]
    pf --> id[transactional.id<br/>prefix + suffix]
    pf --> producer[트랜잭션 Kafka Producer]
    producer --> tx[beginTransaction]
    tx --> sends[KafkaTemplate send]
    sends --> result{처리 결과}
    result -->|정상| commit[commitTransaction]
    result -->|예외| abort[abortTransaction]
    commit --> cache[Producer cache로 반환]
    abort --> cache
```

`EOSMode.V2`만 지원되는 현재 모델에서는 consumer-initiated transaction도 포함해 **각 애플리케이션 인스턴스의 `transactionIdPrefix`가 고유해야 한다.** 같은 ID를 여러 인스턴스가 쓰면 producer fencing 위험이 있다. 유휴 Producer가 broker의 `transactional.id.expiration.ms`보다 오래 남아 fencing되는 것을 피하려면 <u>`maxAge`를 그 값보다 작게</u> 설정할 수 있다.

Spring Boot에서는 `spring.kafka.producer.transaction-id-prefix`를 설정하면 `KafkaTransactionManager` bean을 자동 구성하고 listener container에 연결한다.

## `KafkaTransactionManager`로 시작하는 트랜잭션

[`KafkaTransactionManager`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/transaction/KafkaTransactionManager.java)는 Spring `PlatformTransactionManager` 구현체다. transaction-capable `ProducerFactory`를 생성자에 제공하고, `@Transactional` 또는 `TransactionTemplate`로 시작한다. 트랜잭션 안의 `KafkaTemplate`은 **같은 `ProducerFactory`**를 사용해야 같은 Producer에 참여한다.

```java
@Transactional("kafkaTransactionManager")
public void publish() {
    this.kafkaTemplate.send("orders", "order-42", "created");
    this.kafkaTemplate.send("audit", "order-42", "published");
}
```

정상 종료하면 manager가 Kafka transaction을 commit하고, 예외가 나면 rollback한다. 위 두 `send()`는 각각 독립적으로 확정되지 않는다.

### 내부 구현과 호출

`KafkaTransactionManager`의 대표 구현 흐름은 Spring transaction interceptor → `KafkaTransactionManager` → `ProducerFactoryUtils.getTransactionalResourceHolder(...)` → `Producer.beginTransaction()`이다. manager는 transaction-capable factory를 강제한다.

```java
Assert.isTrue(producerFactory.transactionCapable(),
        "The 'ProducerFactory' must support transactions");
```

[`KafkaTemplate`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaTemplate.java)는 현재 thread에 묶인 Producer 또는 transaction resource holder에서 Producer를 얻는다. 따라서 template의 `send()`가 transaction 경계를 직접 만들기보다, manager가 만든 경계에 참여한다.

## 다른 transaction manager와 동기화

producer-only transaction에서 DB 갱신과 Kafka 전송을 함께 할 수 있다. 예를 들어 `DataSourceTransactionManager`가 `@Transactional`을 시작하면 `KafkaTemplate`이 여기에 Kafka transaction을 동기화한다. 메서드가 끝날 때 기본 순서는 **DB commit 후 Kafka commit**이다.

Kafka를 먼저 commit하려면 바깥 `@Transactional`은 DB manager, 안쪽 `@Transactional`은 `KafkaTransactionManager`를 사용한 중첩 메서드로 구성한다. 동기화된 두 번째 commit이 실패하면 예외가 호출자에게 전달되므로, 이미 commit된 첫 번째 자원에 대한 보상 정책이 필요하다.

## Consumer-initiated transaction

listener container에 `KafkaTransactionManager`를 설정하면 컨테이너가 Kafka transaction을 시작한다. 리스너가 소비한 레코드를 처리하고 `KafkaTemplate`으로 결과를 보내면, 결과 레코드와 source offset이 같은 Kafka transaction에서 확정된다.

```mermaid
flowchart LR
    record[Kafka record] --> container[Transactional listener container]
    container --> begin[Kafka transaction 시작]
    begin --> listener[listener 처리]
    listener --> send[KafkaTemplate send]
    send --> offsets[소비 offset을 transaction에 추가]
    offsets --> done{listener 결과}
    done -->|정상| commit[결과와 offset commit]
    done -->|예외| rollback[transaction rollback]
```

container가 transaction을 시작한 뒤 다른 transaction도 함께 시작해야 하면 listener 메서드에 다른 manager의 `@Transactional`을 붙인다. `ChainedKafkaTransactionManager`는 deprecated이므로 이 구성을 사용한다. **Non-Blocking Retries는 container transaction과 결합할 수 없다.** listener 예외 시 container transaction은 retry topic으로 보내는 처리가 성공해 commit되므로 rollback 재처리 경로와 다르다.

## `KafkaTemplate.executeInTransaction()` 로컬 트랜잭션

별도 transaction manager 없이 전송 묶음만 트랜잭션으로 만들려면 `executeInTransaction()`을 사용한다.

```java
boolean result = template.executeInTransaction(operations -> {
    operations.sendDefault("thing1", "thing2");
    operations.sendDefault("cat", "hat");
    return true;
});
```

callback이 정상 반환하면 commit, 예외를 던지면 abort한다. callback의 `operations`는 별도 객체가 아니라 template 자신이다. **이미 `KafkaTransactionManager` 또는 동기화 transaction이 진행 중이어도 그것에 참여하지 않고 새 nested Kafka transaction을 만든다.**

[`KafkaTemplate.executeInTransaction`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaTemplate.java)의 4.1.1 구현은 callback 실패와 commit 실패를 구분한다. callback에서 예외가 나면 abort를 시도하고 원래 예외를 전달한다. commit 자체의 예외는 내부 `SkipAbortException` 경로로 전달하며 **abort를 추가로 호출하지 않는다.** 마지막에는 스레드 바인딩을 제거하고 Producer를 반환 또는 정리한다. 모든 commit 예외를 catch해 abort로 바꾸는 의사 코드는 실제 구현과 다르다.

바깥 manager transaction과 별도의 로컬 transaction을 만드는 것은 가능하지만, 같은 template의 `executeInTransaction()` callback에서 다시 `executeInTransaction()`을 호출하는 것은 금지된다. 로컬 transaction이 먼저 commit한 뒤 바깥 transaction이 실패해도 이미 commit한 전송은 되돌아가지 않는다. [Producer 트랜잭션 심화](transaction-spring-producer)

## `transactional.id` suffix와 Producer 수

3.2부터 [`TransactionIdSuffixStrategy`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/TransactionIdSuffixStrategy.java)가 suffix를 관리한다. 대표 구현체 [`DefaultTransactionIdSuffixStrategy`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/DefaultTransactionIdSuffixStrategy.java)는 `maxCache > 0`이면 정해진 범위의 suffix를 재사용하고, 그렇지 않으면 증가하는 suffix를 만든다.

`maxCache`를 정해진 개수로 두면 그 suffix가 모두 사용 중일 때 `NoProducerAvailableException`이 발생한다. 이 경우 적절한 backoff의 `RetryTemplate`로 획득을 재시도할 수 있다. `ConcurrentMessageListenerContainer`와 transaction manager에서 `maxCache`를 켰다면 <u>`maxCache >= concurrency`</u>여야 한다. nested transaction도 쓰면 동시에 필요한 Producer 수만큼 더 크게 잡아야 한다.

## Transactional template의 비트랜잭션 전송

transaction-capable factory를 쓰는 `KafkaTemplate`은 기본적으로 transaction 안에서만 전송할 수 있다. `@Transactional`, `TransactionTemplate`, `executeInTransaction()`, transaction listener container 중 어느 경계도 없으면 `IllegalStateException`을 던진다.

의도적으로 비트랜잭션 전송도 허용하려면 `KafkaTemplate.setAllowNonTransactional(true)`를 설정한다. 이 경우 template은 `ProducerFactory.createNonTransactionalProducer()`를 호출한다. **같은 transactional template에서 어떤 send가 transaction 없이 실행될 수 있게 되므로, 이 옵션은 경계가 명확한 경우에만 사용한다.**

## Batch listener 실패

transaction 중 listener가 실패하면 `AfterRollbackProcessor`가 rollback 뒤 동작한다. 기본 처리기는 record listener에서 실패 레코드가 다시 전달되도록 seek하지만, batch listener는 어느 레코드가 실패했는지 알 수 없어 **batch 전체를 다시 전달한다.**

batch를 유지하면서 레코드 단위로 오류를 다뤄야 하면 factory에 `BatchToRecordAdapter`를 설정한다. 대표 구현체 [`DefaultBatchToRecordAdapter`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/DefaultBatchToRecordAdapter.java)는 batch listener를 한 record씩 호출하고 `ConsumerRecordRecoverer`로 실패 레코드를 처리할 수 있다.

## 참고

- [Kafka 트랜잭션 문서 인덱스](kafka-transactions)
- [Spring Producer 트랜잭션](transaction-spring-producer)
- [Spring 리스너와 offset](transaction-spring-container)
- [DB 동기화와 Outbox](transaction-database-outbox)
- [트랜잭션 재시도와 DLT](transaction-retry-dlt)
- [공식 Transactions 문서](https://docs.spring.io/spring-kafka/reference/kafka/transactions.html)
- [DefaultKafkaProducerFactory 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/DefaultKafkaProducerFactory.java)
- [KafkaTransactionManager 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/transaction/KafkaTransactionManager.java)
- [KafkaTemplate 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaTemplate.java)
