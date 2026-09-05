# Kafka Operations

상위 문서: [Kafka 문서 인덱스](Home) / [Spring Kafka 공식 문서](spring-kafka-docs)
공식 문서: [Sending Messages](https://docs.spring.io/spring-kafka/reference/4.1/kafka/sending-messages.html)
기준 버전: Spring Kafka **4.1.1** · 확인일: **2026-09-06**

> **애플리케이션은 Kafka 작업 인터페이스로 전송을 요청하고, 템플릿은 Producer를 선택해 결과와 트랜잭션 경계를 처리한다.**

## 범위

이 페이지의 Operation은 Spring Kafka의 **KafkaOperations 인터페이스**를 뜻한다. 기존 [메시지 전송](spring-kafka-sending-messages)과 [트랜잭션](spring-kafka-transactions)을 연결하는 API 기준 문서다. 클러스터 운영 항목은 마지막의 운영 문서에서 분리한다.

4.1.1은 문서·소스 확인 기준이며 현재 앱의 Spring Boot 3.5.9 의존성과 호환성을 검증했다는 뜻은 아니다.

애플리케이션이 발행 계약에 의존하도록 구성할 때 사용한다. 인터페이스로 주입해도 실제 전송·자원 관리·트랜잭션 지원은 구현체와 ProducerFactory 설정에 의해 결정된다. 대표 구현체는 KafkaTemplate이다. [공개 계약 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaOperations.java)

## 공개 작업

| 작업 | 입력과 결과 | 경계 |
| --- | --- | --- |
| `send(...)` | 토픽·key·값 또는 레코드/메시지 → 전송 결과 future | 트랜잭션을 스스로 시작하지 않음 |
| `sendDefault(...)` | 기본 토픽으로 전송 | 기본 토픽 사전 설정 필요 |
| `execute(...)` | Producer를 받는 callback → 사용자 반환값 | 낮은 수준 Producer 작업 접근 |
| `executeInTransaction(...)` | KafkaOperations를 받는 callback → 사용자 반환값 | 새 로컬 Kafka 트랜잭션 |
| `sendOffsetsToTransaction(...)` | 다음 소비 offset과 consumer group metadata | 진행 중인 트랜잭션에 offset 추가 |
| `flush()` | 대기 중인 전송 완료 대기 | 트랜잭션 commit과 별개 |
| `partitionsFor(...)`, `metrics()` | 파티션 정보, Producer 지표 | 클러스터 관리 API가 아님 |
| `receive(...)` | 토픽·파티션·offset → 레코드 | 템플릿에 ConsumerFactory 별도 설정 |

계약에는 트랜잭션 지원 여부를 확인하는 `isTransactional()`과 현재 호출 스레드의 상태를 확인하는 `inTransaction()`도 있다. **지원 가능 상태와 현재 실행 중인 트랜잭션은 다르다.** 전체 시그니처는 [KafkaOperations v4.1.1](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaOperations.java) 기준이다.

## 전송 완료

아래는 기존 KafkaOperations bean을 사용하는 발행 메서드 예제다. 토픽 `order-events`가 존재하고 key/value에 String 직렬화가 설정되어 있다고 가정한다.

```java
CompletableFuture<SendResult<String, String>> publish(
        KafkaOperations<String, String> operations, String orderId) {
    return operations.send("order-events", orderId, "order-created");
}
```

호출자는 반환된 future로 성공·실패를 처리한다. 결과에는 원래 레코드와 topic/partition/offset 등의 메타데이터가 들어 있다. **트랜잭션 안에서 개별 전송 future가 성공해도 트랜잭션 commit 성공을 뜻하지 않는다.** 비동기 발행의 결과 처리와 `flush()` 사용은 [공식 Sending Messages](https://docs.spring.io/spring-kafka/reference/4.1/kafka/sending-messages.html), commit과 전송 완료의 관계는 [KafkaProducer 4.1 JavaDoc](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html) 기준이다.

## 트랜잭션 경계

일반 `send()`는 트랜잭션 관리자나 리스너 컨테이너가 시작한 경계에 참여할 수 있다. 이 경우 템플릿과 관리자가 같은 ProducerFactory를 사용해야 한다. 반면 `executeInTransaction()`은 기존 관리자 트랜잭션과 별개로 로컬 트랜잭션을 시작한다. [공식 Transactions](https://docs.spring.io/spring-kafka/reference/4.1/kafka/transactions.html)

```java
void publishTogether(KafkaOperations<String, String> operations, String orderId) {
    operations.executeInTransaction(tx -> {
        tx.send("order-events", orderId, "order-created");
        tx.send("order-audit", orderId, "creation-requested");
        return null;
    });
}
```

예제 조건은 transaction-capable ProducerFactory, 존재하는 두 토픽, String 직렬화다. callback 정상 종료 뒤 commit하고, callback에서 예외가 발생하면 abort를 시도한다. 출력 소비자는 `isolation.level=read_committed`여야 abort된 출력을 제외한다. 이는 성공 경로를 보여주는 예제이며 timeout·fencing 대응은 [Kafka Transaction](kafka-transactions)에서 다룬다.

소스에서 `execute()`는 Producer를 callback에 넘길 뿐 begin/commit을 호출하지 않는다. `executeInTransaction()`은 Producer 생성 → begin → callback → commit → 자원 반환을 수행한다. **동일 템플릿에서 `executeInTransaction()`을 재귀적으로 중첩하는 호출은 거부한다.** 기존 관리자 트랜잭션 안의 독립 로컬 트랜잭션과 구분한다. commit 자체의 예외도 단순 callback 실패와 다른 경로로 전파한다. [KafkaTemplate 구현](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaTemplate.java)

## 구현 흐름

```mermaid
flowchart LR
    A[애플리케이션]:::primary --> B[KafkaOperations 계약]:::primary
    B --> C[KafkaTemplate]:::accent
    C --> D[현재 트랜잭션 Producer <br /> 또는 Factory에서 획득]:::note
    D --> E[Kafka Producer send]:::primary
    E --> F[전송 callback]:::primary
    F --> G[전송 결과 future 완료]:::primary
    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
```

템플릿은 내부 전송 callback에서 future를 완료한다. 트랜잭션 Producer 선택은 현재 스레드의 로컬 자원과 Spring 트랜잭션 자원을 확인한다. [KafkaTemplate v4.1.1](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaTemplate.java)

기본 Factory는 비트랜잭션 Producer를 공유하고, 트랜잭션 Producer는 재사용을 위해 캐시한다. 따라서 서비스가 주입받은 Producer를 임의로 닫거나 템플릿 callback 밖에 보관하는 설계는 피한다. 뒤 문장은 자원 소유권에 대한 설계 판단이다. [DefaultKafkaProducerFactory v4.1.1](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/DefaultKafkaProducerFactory.java)

## 설정과 제약

- 트랜잭션 템플릿은 기본적으로 트랜잭션 밖 전송을 거부한다. `allowNonTransactional=true`는 비트랜잭션 전송도 허용하므로 호출별 경계를 확인한다.
- RoutingKafkaTemplate은 토픽으로 Factory를 고른다. transactions, `execute`, `flush`, `metrics`는 지원하지 않는다.
- 특정 offset 조회는 [템플릿으로 수신](spring-kafka-kafka-template-to-receive), 지속적인 구독 처리는 [메시지 수신](spring-kafka-receiving-messages)으로 구분한다.

제약 근거: [Transactions](https://docs.spring.io/spring-kafka/reference/4.1/kafka/transactions.html), [Sending Messages](https://docs.spring.io/spring-kafka/reference/4.1/kafka/sending-messages.html). Reference URL이 최신 경로로 리다이렉트될 수 있으므로 API 확인에는 **v4.1.1 소스**를 함께 사용한다.

## 검증 기준

공개 API와 호출 경로는 v4.1.1 소스에 대조했다. 예제는 해당 API를 사용하는 메서드 조각이며 빌드·broker 발행 실행 검증은 수행하지 않았다.

## 관련 문서

| 범위 | 문서 |
| --- | --- |
| Kafka 전송 원자성 | [Kafka Transaction](kafka-transactions) |
| 이벤트 표현 형식 | [Kafka CloudEvents](kafka-cloudevents) |
| 토픽 관리 | [토픽 구성](spring-kafka-configuring-topics) |
| 클러스터 설정 | [Kafka 설정 옵션](kafka-configurations) |
| 장애·처리 지연 | [복제와 ISR](replication-isr), [Consumer Lag](monitoring-consumer-lag) |
| 처리량 | [성능 튜닝](performance-tuning) |
