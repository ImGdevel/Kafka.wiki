# Kafka Transaction

상위 문서: [Kafka 문서 인덱스](Home)
공식 문서: [Kafka Design](https://kafka.apache.org/41/design/design/), [KafkaProducer JavaDoc](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html)
기준 버전: Apache Kafka **4.1** / Java client **4.1.2**, Spring Kafka 연결 설명 **4.1.1** · 확인일: **2026-09-06**

> **Producer는 여러 Kafka 출력과 소비 offset을 같은 트랜잭션에 넣어 함께 확정하거나 취소한다.**

Kafka 4.1 JavaDoc가 표시하는 client 버전은 4.1.2다. Spring Kafka의 실제 의존 client 버전을 의미하지 않는다. 이 기준 버전들은 현재 앱의 Spring Boot 3.5.9 의존성과 호환성을 검증했다는 뜻은 아니다. 기존 [Spring Transactions](spring-kafka-transactions)는 프레임워크 구성, 이 페이지는 Kafka의 보장 범위와 실패 의미를 다룬다.

## 사용 시점

여러 토픽·파티션에 기록한 결과의 commit 여부를 함께 결정하거나, 입력을 처리한 뒤 출력과 입력 offset을 함께 확정하는 흐름에 사용한다. 서로 다른 Kafka 클러스터나 외부 데이터베이스를 하나의 Kafka 트랜잭션에 넣을 수는 없다.

| 기능 | 해결하는 문제 | 남는 문제 |
| --- | --- | --- |
| 멱등 Producer | Producer 재시도로 같은 레코드가 중복 저장되는 문제 | 애플리케이션이 같은 업무를 다시 발행하는 중복 |
| Kafka 트랜잭션 | 여러 출력과 포함한 offset의 commit/abort 결정 | 외부 DB·HTTP 부작용 |
| Kafka EOS 처리 | 입력 offset과 Kafka 출력의 불일치 | 처리 코드 자체의 재실행 |

이 구분은 [공식 Message Delivery Semantics](https://kafka.apache.org/41/design/design/)를 기준으로 한다. 이벤트 ID 기반 중복 제거는 별도의 업무 설계다. [CloudEvents](kafka-cloudevents)의 이벤트 식별자도 Kafka 트랜잭션을 자동으로 활성화하지 않는다.

## Producer 수명과 트랜잭션

1. `transactional.id`를 지정하고 Producer를 생성한다.
2. `initTransactions()`로 이전 인스턴스의 미완료 작업을 정리하고 Producer ID/epoch를 준비한다.
3. 각 처리 단위에서 `beginTransaction()` 후 출력 레코드를 전송한다.
4. 소비와 발행을 묶는 경우 다음 소비 offset과 현재 consumer group metadata를 추가한다.
5. 성공하면 commit, 취소 가능한 실패면 abort한다. Producer 하나에는 열린 트랜잭션 하나만 존재한다.

아래는 **성공 경로 의사 코드**다. `records`의 레코드를 모두 처리했고 consumer의 자동·수동 독립 offset commit을 사용하지 않는 조건이다. 출력 토픽·직렬화·예외 처리는 생략했다.

```text
producer.initTransactions()                 // Producer 초기화 시 한 번
producer.beginTransaction()                // 처리 단위마다
for each record in records:
    producer.send(transformedRecord)
producer.sendOffsetsToTransaction(
    records.nextOffsets(), consumer.groupMetadata())
producer.commitTransaction()
```

offset은 마지막 처리 레코드 자체가 아니라 **다음에 소비할 위치**다. 일부만 처리했다면 전체 `records.nextOffsets()`를 넘기면 안 된다. API 계약과 group metadata 요구 사항은 [KafkaProducer 4.1 JavaDoc](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html) 기준이다.

```mermaid
flowchart LR
    A[입력 레코드]:::primary --> B[트랜잭션 시작]:::accent
    B --> C[처리와 Kafka 출력]:::primary
    C --> D[다음 입력 offset 추가]:::note
    D --> E[commit]:::accent
    E --> F[출력과 offset 확정]:::primary
    C --> G[취소 가능한 실패]:::note
    G --> H[abort]:::primary
    H --> I[입력 재처리 준비]:::primary
    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#0f172a,stroke-dasharray:3 2
```

## 소비자가 보는 결과

`isolation.level=read_committed`는 commit된 트랜잭션 레코드만 반환하고 abort된 레코드는 제외한다. 기본값인 `read_uncommitted`에서는 abort된 레코드도 읽을 수 있다. 비트랜잭션 레코드는 어느 모드에서도 읽기 대상이다.

읽기는 offset 순서를 따르므로, 열린 트랜잭션이 있으면 해당 파티션의 **LSO(Last Stable Offset)** 경계에서 대기할 수 있다. 그 뒤에 있는 다른 레코드도 보류될 수 있다. 따라서 read committed의 지연은 consumer 처리 속도뿐 아니라 아직 종료되지 않은 트랜잭션과 함께 확인한다. commit된 여러 파티션의 결과가 하나의 `poll()`에 모두 담긴다는 뜻은 아니다. [Consumer Configs: isolation.level](https://kafka.apache.org/41/configuration/consumer-configs/#isolation.level)

abort는 Consumer의 로컬 위치를 자동으로 되돌리는 API가 아니다. 직접 Consumer를 제어하면 재처리 위치를 복구해야 한다. Spring의 트랜잭션 컨테이너는 실패 후 재전달을 위한 처리를 제공한다. **리스너가 두 번 실행될 수 있어도 commit된 Kafka 처리 결과를 한 번으로 유지하는 것이 EOS의 범위다.** [Spring Exactly Once Semantics](https://docs.spring.io/spring-kafka/reference/4.1/kafka/exactly-once.html)

## 설정

| 설정 | 적용 대상 | 의미 |
| --- | --- | --- |
| `transactional.id` | Producer | 재시작을 포함한 트랜잭션 식별과 이전 Producer fencing |
| `enable.idempotence` | Producer | 재시도 중복 방지; 트랜잭션 설정은 멱등성을 요구 |
| `acks=all` | Producer | 멱등성과 함께 사용하는 확인 조건 |
| `retries>0`, `max.in.flight.requests.per.connection<=5` | Producer | 멱등성과 호환되는 조건 |
| `transaction.timeout.ms` | Producer | 트랜잭션 timeout 요청; broker 최대값 이내 |
| `isolation.level=read_committed` | Consumer | commit된 트랜잭션 결과만 소비 |
| `enable.auto.commit=false` | 입력 Consumer | 출력과 분리된 자동 offset 확정 방지 |

멱등성 기본 활성 여부와 설정 충돌 조건은 [Producer Configs](https://kafka.apache.org/41/configuration/producer-configs/) 기준이다. 입력 offset은 트랜잭션에 포함하며 별도 `commitSync`/`commitAsync`로 확정하지 않는다.

트랜잭션 상태 토픽은 broker의 `transaction.state.log.replication.factor`, `transaction.state.log.min.isr`에 영향을 받는다. 4.1 기본값은 각각 3과 2이며, 내부 토픽 생성은 필요한 broker 수를 충족해야 한다. 단일 broker 실습을 위한 완화 설정을 운영 기본값으로 옮기지 않는다. [Broker Configs](https://kafka.apache.org/41/configuration/broker-configs/)

## 실패와 재처리

| 상황 | 판단 |
| --- | --- |
| 동일 `transactional.id`의 다른 Producer 활성화 | 이전 Producer는 fencing될 수 있음; 해당 Producer를 종료하고 ID 충돌 점검 |
| 처리 중 취소 가능한 오류 | abort 후 입력 재처리 위치 복구 |
| commit 응답 timeout | commit 실패 확정이 아님; 같은 commit 재시도 또는 Producer 종료 |
| abort 응답 timeout | 같은 abort 재시도 또는 Producer 종료 |
| 먼저 commit된 외부 DB와 Kafka commit 실패 | DB 변경은 남음; 보상·재발행 경로 필요 |

**commit timeout 뒤 abort로 전환하거나, abort timeout 뒤 commit으로 전환하지 않는다.** 이미 해당 요청이 broker에 도달했을 수 있다. 치명적 오류와 취소 가능한 오류를 구별해야 하므로 모든 예외를 같은 재시도 루프로 처리하지 않는다. [KafkaProducer 4.1.2 고정 소스의 commit/abort 계약](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java)

## Spring Kafka 연결

ProducerFactory에 인스턴스별 고유 `transactionIdPrefix`를 설정한다. 관리형 트랜잭션은 KafkaTransactionManager와 같은 Factory를 쓰는 템플릿을 연결하고, 국소적인 발행 묶음은 `executeInTransaction()`을 사용한다. 트랜잭션 리스너 컨테이너가 offset을 추가하므로 리스너가 중복으로 offset API를 호출할 필요는 없다. [Kafka Operations](kafka-operations)

DB와 Kafka의 동기화는 두 자원의 commit 순서를 관리한다. **두 자원의 원자적 commit을 보장하지 않는다.** DB 먼저 commit 후 Kafka가 실패하는 경로를 고려해야 한다. [공식 Spring Transactions](https://docs.spring.io/spring-kafka/reference/4.1/kafka/transactions.html)

| 연결 주제 | 문서 |
| --- | --- |
| Spring 설정과 로컬 트랜잭션 | [Spring Transactions](spring-kafka-transactions) |
| 컨테이너가 만드는 처리 보장 | [Exactly Once Semantics](spring-kafka-exactly-once-semantics) |
| 프로젝트 실습 | [멱등 Producer와 EOS](idempotent-producer-exactly-once) |
| DB 변경과 발행 분리 | [Outbox 패턴](notification-outbox-pattern) |
| 이벤트 형식과 식별 | [Kafka CloudEvents](kafka-cloudevents) |

## 검증 기준

문서 검토와 broker 실행 검증은 구분한다. 이 페이지는 공식 문서·버전 고정 소스 대조를 수행했으며 아래 시나리오는 실습 확인 항목이다.

- 두 출력 토픽을 같은 트랜잭션으로 commit/abort하고 read committed 결과 비교.
- 입력 offset을 함께 전송한 뒤 abort하여 group의 commit 위치가 전진하지 않는지 확인.
- 열린 트랜잭션 뒤의 레코드가 commit/abort 전후로 언제 반환되는지 확인.
- 동일 ID Producer 두 개로 fencing과 이전 Producer 종료 동작 확인.
