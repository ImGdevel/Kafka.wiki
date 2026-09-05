# DB 동기화와 Transactional Outbox

상위 문서: [Kafka 트랜잭션](kafka-transactions) · 적용 사례: [알림 Outbox](notification-outbox-pattern)

기준: Spring Kafka 4.1.1의 transaction synchronization과 Debezium의 공식 Outbox 문서. SQL과 서비스 코드는 실패 경계를 설명하는 예시이며 실제 DB·broker 통합 실행 결과가 아니다.

## 두 자원의 확정

Kafka 트랜잭션은 같은 Kafka 클러스터의 출력과 consumer offset을 묶는다. DB commit은 별도 자원의 결정이다. Spring이 두 manager를 동기화해도 하나의 prepare/commit 프로토콜로 합쳐지는 것은 아니다. 어느 자원을 먼저 commit할지 선택하면 실패했을 때 남는 상태가 달라진다. [Spring transaction synchronization](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka-docs/src/main/antora/modules/ROOT/pages/kafka/transactions.adoc)

| 흐름 | 첫 commit | 두 번째 commit 실패 | 남는 상태 |
|---|---|---|---|
| producer 서비스의 DB transaction에 Kafka 동기화 | DB | Kafka | DB는 변경됐지만 이벤트는 미확정 또는 결과 불확실 |
| 바깥 DB 메서드에서 안쪽 Kafka manager 메서드 호출 | Kafka | DB | 이벤트는 보이지만 DB 변경은 실패 가능 |
| Kafka 컨테이너 + 리스너의 DB transaction | DB | 컨테이너 Kafka | DB 변경 뒤 입력 재처리 가능 |
| DB 변경 + outbox insert를 한 DB transaction에 저장 | DB 내부에서 함께 | 후속 Kafka 발행 지연/실패 | 발행할 의도가 DB에 남음 |

두 번째 commit 실패 예외를 받았다는 사실은 첫 번째 commit을 되돌렸다는 뜻이 아니다. Spring 4.1.1은 동기화된 두 번째 transaction commit 실패를 호출자에게 전달한다. 호출자가 요청 전체를 재시도할 수 있으므로 서비스의 요청 ID와 이벤트 ID 정책이 필요하다.

## DB 우선

```java
@Transactional(transactionManager = "dbTransactionManager", rollbackFor = Exception.class)
public void createOrder(String orderId, String eventId) {
    orderRepository.insert(orderId);
    kafkaTemplate.send("orders", orderId, eventId);
}
```

DB transaction이 시작되고 transaction-capable template이 Kafka transaction을 동기화한다. 메서드 실행 뒤 DB commit, Kafka commit 순서다. 코드의 `send()`가 DB commit보다 먼저 호출돼도 Kafka의 commit 순서는 달라지지 않는다. 동일 이벤트를 재발행할 필요가 있을 때 ID를 새로 생성하면 downstream 중복 제거를 어렵게 만든다.

DB commit 직후 프로세스가 종료되면 동기화 callback이 끝까지 실행되지 않을 수 있다. 이 실패는 메서드 내부의 try/catch만으로 복구할 수 없다. DB 상태에서 누락 이벤트를 재구성할 수 있는지, 발행 의도가 별도 영속 기록으로 남는지가 설계 기준이다.

## Kafka 우선

공식 문서는 바깥 DB manager 메서드에서 안쪽 Kafka manager 메서드를 호출하는 구성을 제시한다. 안쪽 호출은 별도 Spring bean의 프록시를 통과해야 한다. 안쪽 Kafka commit 이후 바깥 DB commit이 실패하면 Kafka 이벤트는 이미 보일 수 있다.

```java
// DB 서비스 bean
@Transactional("dbTransactionManager")
public void updateOrder(String orderId) {
    orderRepository.markReady(orderId);
    kafkaPublisher.publishReady(orderId); // 다른 bean의 프록시 호출
}

// Kafka publisher bean
@Transactional("kafkaTransactionManager")
public void publishReady(String orderId) {
    kafkaTemplate.send("orders", orderId, "ready");
}
```

Kafka 우선으로 바꿔도 실패 창이 사라지지는 않는다. 소비자가 이벤트를 받자마자 DB를 조회하는 흐름이라면 아직 DB commit 전일 수도 있다. 순서 변경은 비즈니스가 감당할 불일치를 선택하는 것이며 XA의 대체 구현이 아니다. [공식 JDBC 동기화 예제](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka-docs/src/main/antora/modules/ROOT/pages/tips.adoc)

## Consumer와 DB 중복 방지

Kafka 컨테이너가 바깥 Kafka transaction을 만들고 리스너가 DB transaction을 열면 DB commit 후 Kafka 출력과 입력 offset이 commit된다. 이 사이의 실패로 입력이 재전달되면 DB 작업이 다시 실행될 수 있다.

DB 효과를 보호하는 예시 정책은 다음과 같다. 아래는 처리 순서를 보여주는 의사 SQL이며 DB별 충돌 처리 문법은 별도 적용한다.

```text
BEGIN DATABASE TRANSACTION
  INSERT processed_event(consumer_name, event_id)
    with UNIQUE(consumer_name, event_id)
  IF this event was not processed:
    UPDATE business_state
COMMIT DATABASE TRANSACTION
```

중복 기록과 비즈니스 변경은 같은 DB transaction에 들어가야 한다. 메모리 set이나 Kafka offset만을 중복 기록으로 사용하면 프로세스 재시작 또는 수동 replay 정책에 취약하다. event ID는 원래 비즈니스 이벤트의 정체성을 나타내고, consumer 이름은 서로 다른 처리 목적이 같은 이벤트를 각자 처리할 수 있게 한다. 이 방식은 애플리케이션 설계 예이며 Kafka가 생성해 주는 기능은 아니다.

Kafka 출력도 만드는 리스너라면 중복 DB 이벤트를 단순히 무시하고 반환하는 정책이 적절한지 추가 확인한다. 첫 시도에서 DB는 commit했지만 Kafka 출력은 abort됐을 수 있다. 이 경우 DB 변경은 생략하되 동일한 출력 이벤트를 복원해 전송하거나, DB outbox가 출력을 책임지도록 해야 한다. DB 멱등성만 추가하고 출력 생성을 건너뛰면 이벤트 누락으로 바뀔 수 있다.

## Outbox의 원자성

Outbox는 비즈니스 변경과 발행할 이벤트를 같은 DB transaction에 기록한다. 이후 relay 또는 CDC가 outbox를 읽어 Kafka로 보낸다. 원자적인 부분은 DB 변경과 발행 의도 저장이다. DB와 Kafka가 동시에 보이는 보장은 아니며, 발행 지연과 relay 복구가 존재한다.

```mermaid
flowchart LR
    request[비즈니스 요청] --> dbtx[DB 트랜잭션]
    dbtx --> state[비즈니스 데이터]
    dbtx --> outbox[Outbox 이벤트]
    outbox --> relay[Relay 또는 CDC]
    relay --> kafka[Kafka 토픽]
    kafka --> consumer[멱등 소비자]
    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px;
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px;
    class request,dbtx,state,relay,kafka,consumer primary;
    class outbox accent;
```

Debezium의 relational Outbox Event Router는 기본 outbox의 `id`를 이벤트 ID header로, `aggregateid`를 Kafka key로 사용한다. ID는 중복 제거에, aggregate key는 같은 개체의 파티션 배치에 활용된다. router가 비즈니스 transaction을 생성하거나 소비자의 중복 부작용을 제거하는 것은 아니다. [Debezium Outbox Event Router](https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html)

| 항목 | 결정 사항 |
|---|---|
| 이벤트 ID | 원본 이벤트마다 고유하고 발행 재시도에도 유지 |
| aggregate key | 순서를 유지할 업무 단위. key만으로 토픽 간 총순서는 보장하지 않음 |
| payload | 발행 시 다시 조회하지 않아도 원래 이벤트를 복원할 정보 |
| relay 진행 위치 | Kafka 전송 성공과 진행 위치 저장 사이의 실패 처리 |
| 재처리 | 중복 가능성을 포함한 replay 정책과 소비자 멱등성 |
| 정리 | 미발행 상태를 삭제하지 않는 보존 정책, CDC 복구 가능 범위 |

단순 polling relay에서 send 성공 뒤 DB의 발행 완료 표시 전에 죽으면 다시 발행할 수 있다. 반대로 완료 표시를 먼저 저장하면 Kafka 전송 전 장애에서 누락될 수 있다. Kafka transaction을 relay에 추가했다고 DB의 완료 표시까지 자동으로 묶이지 않는다. CDC 방식에서는 커넥터의 offset 저장과 지원되는 전달 보장을 별도 확인한다. Outbox라는 이름만으로 모든 relay 구현에 동일한 EOS를 가정하지 않는다.

## 선택과 검증

DB와 Kafka가 잠시 어긋나도 재조회·보상으로 복구할 수 있고 그 실패 경로가 구현돼 있다면 transaction synchronization을 선택할 수 있다. DB commit 이후 이벤트 누락을 영속 기록에서 복구해야 한다면 outbox가 직접적인 발행 의도 기록을 제공한다. 이는 위 실패 창에서 도출한 설계 판단이다.

검증에서는 DB commit 후 프로세스 종료, Kafka commit 응답 단절, relay의 send 후 종료, 동일 event ID 재입력을 분리한다. DB row 수, outbox 미발행 수, consumer dedup 기록, Kafka의 committed 이벤트 수를 함께 비교한다. 성공 요청만 연속 전송하는 시험으로 두 자원의 실패 경계를 확인할 수는 없다.

## 연결 문서

- [Spring 리스너와 offset](transaction-spring-container)
- [재시도와 DLT](transaction-retry-dlt)
- [알림 Outbox 적용](notification-outbox-pattern)
