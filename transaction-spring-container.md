# Spring 리스너와 트랜잭션

상위 문서: [Kafka 트랜잭션](kafka-transactions)

기준: Spring Kafka 4.1.1. 아래 구성은 API와 소스에 근거한 예시이며 브로커 통합 실행 결과는 아니다.

## 원자적 처리 범위

트랜잭션 컨테이너는 리스너 호출 전에 Kafka 트랜잭션을 시작하고, 리스너가 성공하면 입력 offset을 같은 트랜잭션으로 보낸 뒤 commit한다. 같은 ProducerFactory를 사용하는 template의 출력이 여기에 참여한다. 결과적으로 Kafka에 확정되는 출력과 입력 처리 위치를 묶을 수 있다. 리스너 함수의 호출 횟수나 외부 DB·HTTP 작업 횟수까지 한 번으로 만들지는 않는다. [Spring 4.1.1 EOS](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka-docs/src/main/antora/modules/ROOT/pages/kafka/exactly-once.adoc)

```mermaid
flowchart TD
    poll[입력 레코드 조회] --> begin[컨테이너 Kafka 트랜잭션 시작]
    begin --> invoke[리스너 처리와 결과 전송]
    invoke --> offsets[처리 offset을 트랜잭션에 추가]
    offsets --> commit[출력과 offset commit]
    invoke --> abort[리스너 예외로 rollback]
    abort --> seek[AfterRollbackProcessor의 위치 복구]
    seek --> poll
    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px;
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px;
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2;
    class poll,begin,invoke,offsets primary;
    class commit accent;
    class abort,seek note;
```

Kafka 자체의 abort는 consumer의 로컬 position을 되돌리지 않는다. 위 흐름에서 재처리를 가능하게 하는 추가 동작은 Spring의 rollback 후 seek다. 출력 소비자는 `isolation.level=read_committed`여야 취소된 출력을 제외한다. 비트랜잭션으로 입력에 들어온 레코드도 이 격리 수준에서 읽히므로, 격리 설정이 입력 생산자의 트랜잭션 사용을 강제하는 것은 아니다.

## 명시적 컨테이너 구성

`consumerFactory`에는 auto commit을 끄고 필요한 역직렬화기와 `read_committed`를 구성한다. `kafkaManager`와 결과를 보내는 template은 같은 transaction-capable factory를 사용한다.

```java
@Bean
ConcurrentKafkaListenerContainerFactory<String, String> transactionalFactory(
        ConsumerFactory<String, String> consumerFactory,
        KafkaTransactionManager<String, String> kafkaManager) {
    var factory = new ConcurrentKafkaListenerContainerFactory<String, String>();
    factory.setConsumerFactory(consumerFactory);
    factory.setConcurrency(3);
    factory.getContainerProperties().setKafkaAwareTransactionManager(kafkaManager);
    return factory;
}

@KafkaListener(topics = "orders-in", groupId = "orders-transform",
        containerFactory = "transactionalFactory")
public void transform(ConsumerRecord<String, String> record) {
    kafkaTemplate.send("orders-out", record.key(), record.value().toUpperCase(Locale.ROOT));
}
```

이 레코드 리스너는 정상 반환으로 처리를 알리며, 입력 offset을 직접 `commitSync()`하거나 별도 producer에 추가하지 않는다. 컨테이너가 관리하는 consumer를 외부 스레드에서 사용하는 구성도 피한다. Boot 자동 구성 사용 시에는 위 factory를 직접 선언하는 대신 prefix 속성으로 설정할 수 있지만, 실제 listener가 어떤 factory를 참조하는지는 확인해야 한다. [Transactions](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka-docs/src/main/antora/modules/ROOT/pages/kafka/transactions.adoc), [ContainerProperties API](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ContainerProperties.java)

## record와 batch

| 형태 | 성공 경계 | rollback 후 기본 동작 | 설계 부담 |
|---|---|---|---|
| record listener | 개별 리스너 처리에 맞춘 트랜잭션 | 실패 레코드와 미처리 레코드의 재조회 | 실패 처리와 복구 기준을 레코드별로 정의 |
| batch listener | 리스너에 전달된 batch | batch 전체 재처리 | 이미 수행한 외부 효과도 반복될 수 있음 |
| BatchToRecordAdapter | batch 전달을 레코드 호출로 변환 | adapter/recoverer 정책의 영향 | 내부 복구 성공을 전체 rollback과 혼동하지 않음 |

batch에서 앞부분의 비즈니스 처리가 성공했더라도 batch 트랜잭션이 취소되면 그 트랜잭션의 Kafka 출력은 확정되지 않는다. 반대로 별도 DB 트랜잭션으로 이미 commit한 변경은 Kafka rollback에 따라 되돌아가지 않는다. batch 전체 skip을 허용하는 `batchRecoverAfterRollback`은 독립적인 손실 허용 정책이므로 [재시도와 DLT](transaction-retry-dlt)에서 다룬다.

## 예외 전달과 재처리

리스너가 예외를 잡아 로그만 남기고 반환하면 컨테이너는 성공으로 받아들일 수 있다. 커스텀 common error handler를 등록한 경우에도 rollback이 필요하면 예외를 다시 던져야 한다. handler에서 DLT에 보내고 정상 반환하도록 만든 경로는 실패 후 rollback 경로와 의미가 다르다.

retry 과정에서 같은 입력이 여러 번 처리되는 것은 EOS 위반의 증거가 아니다. Kafka에 commit된 결과의 중복 여부, 취소된 결과의 가시성, group의 확정 offset을 함께 봐야 한다. 함수 진입 로그 개수만으로 EOS를 판정하지 않는다. [오류 처리와 rollback](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka-docs/src/main/antora/modules/ROOT/pages/kafka/annotation-error-handling.adoc)

## EOS V2와 리밸런스

Spring Kafka 3.0 이후는 EOS V2만 지원한다. offset과 함께 consumer group metadata를 보내기 때문에 broker는 이전 group 세대의 처리 결과를 걸러낼 수 있다. 과거 방식처럼 group·topic·partition마다 전용 producer를 두는 구성이 필요하지 않으며 인스턴스마다 prefix가 고유해야 한다. 문서의 EOS V2 최소 broker 2.5 조건은 이 프로토콜 기능의 조건이다. 현재 Spring과 Kafka client 조합 전체의 지원 범위를 그 숫자 하나로 판정하지 않는다. [EOS V2 설명](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka-docs/src/main/antora/modules/ROOT/pages/kafka/exactly-once.adoc)

리스너 처리 시간이 길어 consumer가 group에서 이탈하면 offset 전송/commit이 실패할 수 있다. `max.poll.interval.ms`, poll당 처리량, Kafka transaction timeout은 서로 다른 제한이다. 외부 API timeout과 재시도를 합친 최악의 처리 시간을 먼저 제한하고 poll 크기와 concurrency를 조정한다. timeout을 늘리는 것만으로 stale consumer를 정상적인 소유자로 만들 수는 없다.

fencing 예외는 일반 데이터 오류처럼 무한 재시도할 대상이 아니다. prefix 중복, group 소유권 변경, ID 만료를 구분해 로그를 확인한다. `stopContainerWhenFenced` 같은 컨테이너 중지 정책과 재시작 운영 절차도 함께 검토한다. [ContainerProperties](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/ContainerProperties.java)

## 실패 주입 확인

| 주입 지점 | 관측 대상 | 기대하는 경계 |
|---|---|---|
| 출력 send 후 리스너 예외 | 출력의 committed 가시성, source group offset | 해당 처리 출력과 offset 모두 미확정 |
| 처리 중 인스턴스 종료 | 재시작 후 처리와 출력 | 입력 재처리 가능, 취소된 출력은 제외 |
| consumer 리밸런스 | offset commit 오류와 새 소유자 처리 | 이전 소유자가 임의로 offset 확정하지 않음 |
| 예외를 잡고 정상 반환 | 출력과 group offset | 성공 취급 위험을 재현 |
| DB commit 뒤 Kafka 실패 | DB와 Kafka의 차이 | 외부 DB 원자성 부재 확인 |

확인은 독립 테스트 토픽과 group을 사용하고 business event ID를 기록한다. 입력을 수동 재발행한 경우와 rollback 재처리를 구분해야 결과의 중복 원인을 판별할 수 있다.

## 연결 문서

- [Producer 트랜잭션과 cache](transaction-spring-producer)
- [DB 동기화와 Outbox](transaction-database-outbox)
- [재시도와 DLT 복구](transaction-retry-dlt)
