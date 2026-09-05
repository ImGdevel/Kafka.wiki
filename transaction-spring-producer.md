# Spring Producer 트랜잭션

상위 문서: [Kafka 트랜잭션](kafka-transactions) · 관련 문서: [Spring Transactions](spring-kafka-transactions)

기준: Spring Kafka 4.1.1 공식 문서와 같은 태그의 구현 소스. 예제는 구성 조각이며 이 문서에서 브로커 통합 실행을 검증하지 않았다.

## 경계 선택

| 시작 방식 | 참여 범위 | 종료 책임 |
|---|---|---|
| Kafka manager를 지정한 `@Transactional` | 같은 스레드에서 같은 ProducerFactory를 사용하는 template | Spring transaction interceptor |
| Kafka manager를 사용하는 `TransactionTemplate` | 명시한 callback 내부 | TransactionTemplate |
| `KafkaTemplate.executeInTransaction()` | 해당 template의 로컬 callback | KafkaTemplate |
| 트랜잭션 리스너 컨테이너 | 리스너 실행, 결과 전송, 입력 offset | 리스너 컨테이너 |

전송 성공과 트랜잭션 확정은 다르다. `send()`의 future가 성공하거나 `flush()`가 끝났어도 아직 commit 전이면 결과를 확정한 것이 아니다. 호출자에게 성공을 돌려줄 위치는 필요한 트랜잭션 경계가 종료된 뒤여야 한다.

## Factory와 manager 구성

아래 메서드는 동일한 factory 객체로 manager와 template을 만드는 구성의 핵심이다. `producerProperties`에는 bootstrap servers와 key/value serializer 등 일반 Kafka producer 설정이 이미 들어 있다고 가정한다.

```java
DefaultKafkaProducerFactory<String, String> producerFactory(
        Map<String, Object> producerProperties, String instanceId) {
    var factory = new DefaultKafkaProducerFactory<String, String>(producerProperties);
    factory.setTransactionIdPrefix("orders-" + instanceId + "-");
    factory.setMaxAge(Duration.ofHours(12));
    factory.setTransactionIdSuffixStrategy(new DefaultTransactionIdSuffixStrategy(8));
    return factory;
}

// 실제 @Bean 구성에서 같은 pf를 두 생성자에 주입한다.
KafkaTransactionManager<String, String> manager = new KafkaTransactionManager<>(pf);
KafkaTemplate<String, String> template = new KafkaTemplate<>(pf);
```

`instanceId`는 동시에 실행되는 인스턴스마다 달라야 한다. 예시의 12시간과 suffix 8개는 기본값이나 권장 고정값이 아니다. 브로커의 ID 만료 시간과 최대 동시 트랜잭션 수를 확인해 정한다. Spring Boot 자동 구성에서는 `spring.kafka.producer.transaction-id-prefix`를 제공하면 manager와 기본 리스너 factory 연결을 구성한다. 직접 선언한 factory나 manager까지 같은 방식으로 연결됐다고 가정하지 않는다. [Spring 4.1.1 Transactions](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka-docs/src/main/antora/modules/ROOT/pages/kafka/transactions.adoc)

## 선언형 트랜잭션

```java
@Transactional(transactionManager = "kafkaTransactionManager", rollbackFor = Exception.class)
public void publishOrder(String orderId, String payload) {
    kafkaTemplate.send("orders", orderId, payload);
    kafkaTemplate.send("order-audit", orderId, "published");
}
```

두 template 전송이 같은 manager의 factory에 참여하면 둘은 같은 Kafka 트랜잭션에 속한다. Spring 프록시를 통과해 호출되는 public 서비스 메서드라는 전제다. 같은 객체 내부의 직접 호출로 트랜잭션을 시작하는 설계를 피하고, checked exception까지 취소할 요구라면 위처럼 rollback 규칙을 명시한다. [Spring 선언형 트랜잭션](https://docs.spring.io/spring-framework/reference/data-access/transaction/declarative/annotations.html)

리스너 컨테이너가 이미 Kafka 트랜잭션을 시작했다면 일반 template 전송은 거기에 참여한다. 전송마다 새 로컬 트랜잭션을 만들면 원래 입력 offset과 출력의 결합이 깨진다. 외부 스레드에 작업을 넘기거나 비동기 작업을 시작하고 메서드를 먼저 반환하는 것도 같은 스레드의 경계를 자동으로 확장하지 않는다. [KafkaTemplate의 producer 선택](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaTemplate.java)

## 로컬 트랜잭션

```java
kafkaTemplate.executeInTransaction(operations -> {
    operations.send("orders", "order-42", "created");
    operations.send("order-audit", "order-42", "created");
    return null;
});
```

이 callback은 manager가 이미 시작한 Kafka 트랜잭션에 합류하지 않고 별도 producer로 트랜잭션을 시작한다. 안쪽 로컬 트랜잭션이 commit한 뒤 바깥쪽이 rollback해도 안쪽 전송은 취소되지 않는다. DB의 savepoint 기반 nested transaction과도 다르다. 동일 template의 `executeInTransaction()` 안에서 다시 같은 메서드를 호출하는 것은 허용되지 않는다.

4.1.1 구현은 callback 예외와 commit 예외를 구분한다.

| 실패 지점 | 구현 동작 | 해석 |
|---|---|---|
| begin | producer 정리 후 예외 전달 | callback 미실행 |
| callback | abort 시도 후 원래 예외 전달 | abort 예외는 suppressed 예외로 보존 |
| commit | 내부 `SkipAbortException` 경로로 원인 전달, abort 생략 | commit 오류를 무조건 abort로 전환하지 않음 |
| 종료 | 스레드 바인딩 제거, producer 반환 또는 정리 | 다음 작업에 현재 경계를 넘기지 않음 |

따라서 `try { callback; commit; } catch { abort; }`만으로 실제 구현을 설명하면 commit 실패 처리가 틀린다. commit 오류 뒤 비즈니스 요청 전체를 즉시 다시 실행하는 것 역시 결과 불확실성이나 이미 확정된 외부 작업을 고려해야 한다. [4.1.1 KafkaTemplate 구현](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaTemplate.java)

## Producer cache와 suffix

트랜잭션 factory는 producer를 cache한다. 정상적인 wrapper의 `close()`는 매번 소켓을 닫는 대신 producer를 재사용하도록 돌려준다. suffix 전략은 이 producer들이 사용하는 transactional ID의 접미사를 관리한다.

| 설정 | 의미 | 실패 또는 비용 |
|---|---|---|
| `DefaultTransactionIdSuffixStrategy(0)` | 증가하는 suffix 생성 | 동시 사용량 제한 장치가 아님 |
| `DefaultTransactionIdSuffixStrategy(n)` | prefix마다 제한된 suffix 재사용 | 모두 사용 중이면 `NoProducerAvailableException` |
| `maxAge` | 오래된 cache producer를 다음 사용 시 갱신 | 지나치게 짧으면 초기화 비용 증가 |
| 인스턴스별 prefix | 동시에 실행되는 writer의 ID 분리 | 겹치면 서로 fencing 가능 |

리스너 concurrency가 4라면 bounded suffix는 최소 4개가 필요하다. 각 리스너가 동시에 로컬 트랜잭션을 하나씩 추가로 열면 단순한 최대 동시 사용 예산은 8개가 된다. 같은 factory를 사용하는 HTTP 요청이나 배치 publisher가 있으면 그 사용량도 더한다. 이 계산은 해당 작업이 모두 겹친다는 가정이며 처리량 목표를 대신하지 않는다.

suffix 고갈은 브로커가 느려서 발생하는 timeout과 구분한다. 획득 단계에서 제한된 backoff 재시도가 가능하지만, 이미 시작한 비즈니스 트랜잭션 전체를 동일 재시도기로 감싸는 것은 별도 결정이다. cache 크기를 늘리기 전 producer를 오래 잡고 있는 외부 API 호출, 중첩 트랜잭션, 동시 요청 증가를 확인한다. [Suffix 전략](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/DefaultTransactionIdSuffixStrategy.java)

`maxAge`는 broker의 `transactional.id.expiration.ms`보다 작게 잡아 오래 유휴 상태인 producer의 재사용 위험을 줄이는 설정이다. 진행 중인 트랜잭션의 제한인 `transaction.timeout.ms`와는 목적이 다르다. [ProducerFactory 구현](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/DefaultKafkaProducerFactory.java)

## 경계 밖 전송

transaction-capable template은 기본적으로 경계 밖에서 전송하면 예외를 던진다. `setAllowNonTransactional(true)`는 별도 비트랜잭션 producer를 사용해 이 전송을 허용한다. 이 설정을 활성화한 template에서 전송이 성공했다는 사실만으로 트랜잭션 참여를 확인할 수 없다. 경계가 반드시 필요한 서비스에서는 기본 동작을 유지하는 편이 누락을 발견하기 쉽다.

## 확인 항목

- 같은 factory 객체를 manager와 template이 사용하는가.
- manager 선택, 프록시 호출, rollback 규칙이 명시되어 있는가.
- 리스너 안의 로컬 트랜잭션이 offset과 출력의 결합을 분리하지 않는가.
- bounded suffix가 모든 동시 사용 경로를 수용하는가.
- send future의 성공과 commit 완료를 따로 관측하는가.

## 연결 문서

- [컨테이너와 offset 처리](transaction-spring-container)
- [DB 동기화와 Outbox](transaction-database-outbox)
- [재시도와 DLT 복구](transaction-retry-dlt)
