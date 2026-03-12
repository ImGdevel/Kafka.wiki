# Outbox Pattern 구현 (kafka-notification)

이 문서는 kafka-notification에 적용된 Transactional Outbox Pattern의 설계와 구현을 기록한다.
패턴의 동기, DB 스키마, OutboxRelay 동작, Kafka TX 원자화, 장애 시나리오를 다룬다.

<br />

## 1. 왜 Outbox Pattern이 필요한가

### 문제: DB 트랜잭션과 Kafka 발행의 원자성

```java
// 단순 구현 — 원자성 없음
@Transactional
public void accept(Request request) {
    requestRepository.save(entity);    // DB 커밋
    kafkaTemplate.send(topic, event);  // 별도 네트워크 I/O
}
```

이 코드에서 두 가지 고장이 생긴다.

**고장 1: DB 커밋 성공 + Kafka 전송 실패**

```
requestRepository.save() → DB 커밋 성공
kafkaTemplate.send()     → Kafka 브로커 다운 → 예외
@Transactional rollback  → DB에 저장된 요청 사라짐
→ 클라이언트는 202를 받았는데 알림은 없음 (유실)
```

**고장 2: Kafka 전송 성공 + DB 커밋 실패**

```
kafkaTemplate.send()     → Kafka 전송 성공 (이미 브로커에 기록)
requestRepository.save() → DB 예외
@Transactional rollback  → DB 롤백
→ Worker는 이벤트를 처리하나, Producer DB에는 기록 없음 (상태 불일치)
```

### 해결: Transactional Outbox

```
DB 트랜잭션 안에서 Kafka 이벤트를 outbox_events 테이블에 저장한다.
OutboxRelay가 주기적으로 outbox_events를 읽어 Kafka에 발행한다.
```

- DB 트랜잭션 = "이벤트를 발행해야 한다"는 의지의 영속화
- Kafka 발행 = OutboxRelay가 별도로 처리 (HTTP 요청과 분리)
- DB와 Kafka 발행 사이의 원자성 문제가 Outbox 레코드 단위로 분리됨

<br />

## 2. DB 스키마

### `outbox_events` 테이블

```sql
CREATE TABLE outbox_events (
    id               BIGSERIAL    PRIMARY KEY,
    notification_id  VARCHAR(36)  NOT NULL,
    topic            VARCHAR(100) NOT NULL,
    payload          TEXT         NOT NULL,          -- JSON 직렬화된 이벤트
    published        BOOLEAN      NOT NULL DEFAULT false,
    created_at       TIMESTAMP    NOT NULL DEFAULT now(),
    published_at     TIMESTAMP
);

-- OutboxRelay 폴링 성능을 위한 부분 인덱스
CREATE INDEX idx_outbox_unpublished ON outbox_events (published, id)
    WHERE published = false;
```

필드 설명:

| 필드 | 설명 |
|---|---|
| `notification_id` | `notification_requests`와 연결하는 비즈니스 키 |
| `topic` | 발행 대상 토픽 (`notification.requested`) |
| `payload` | `NotificationRequestedEvent` JSON 직렬화 |
| `published` | `false` = 미발행, `true` = 발행 완료 |
| `published_at` | 발행 완료 시각 |

### 접수 트랜잭션

```java
@Transactional("transactionManager")
public NotificationAcceptedResponse accept(NotificationRequest request) {
    String notificationId = UUID.randomUUID().toString();
    String traceId = UUID.randomUUID().toString();

    NotificationRequestedEvent event = new NotificationRequestedEvent(
        notificationId, traceId, request.channel(),
        request.recipient(), request.subject(), request.body(), request.templateCode()
    );

    // 같은 트랜잭션에서 두 테이블에 원자적으로 저장
    requestRepository.save(NotificationRequestEntity.accepted(event));
    outboxRepository.save(OutboxEventEntity.of(notificationId, REQUESTED, serialize(event)));

    return new NotificationAcceptedResponse(notificationId, traceId, "ACCEPTED");
}
```

두 INSERT가 같은 DB 트랜잭션에 묶인다.
트랜잭션 커밋 → 두 레코드 모두 영속화.
트랜잭션 롤백 → 두 레코드 모두 사라짐. Kafka 발행은 시도조차 되지 않음.

<br />

## 3. OutboxRelay 동작

### 코드

```java
@Scheduled(fixedDelayString = "${app.notification.outbox.poll-interval-ms:1000}")
@Transactional("transactionManager")
public void relay() {
    List<OutboxEventEntity> batch = outboxRepository
        .findUnpublishedWithLock(PageRequest.of(0, batchSize));

    if (batch.isEmpty()) return;

    for (OutboxEventEntity outbox : batch) {
        kafkaTemplate.executeInTransaction(ops -> {
            NotificationRequestedEvent event = objectMapper.readValue(
                outbox.getPayload(), NotificationRequestedEvent.class
            );
            ops.send(outbox.getTopic(), outbox.getNotificationId(), event);
            outbox.markPublished();  // JPA dirty mark
            return null;
        });
    }
}
```

### 동작 단계

```
[1초 주기 스케줄]
  ↓
outbox_events WHERE published=false
  LIMIT batchSize FOR UPDATE (PESSIMISTIC_WRITE)
  ↓
[각 레코드마다]
  kafkaTemplate.executeInTransaction:
    ├── payload 역직렬화 → NotificationRequestedEvent
    ├── ops.send(topic, key, event)    ← Kafka TX 내에 버퍼링 (아직 미노출)
    └── outbox.markPublished()         ← JPA dirty mark (JPA TX 대상)
  executeInTransaction 반환 → Kafka TX commit
                              → 메시지가 브로커에 visible
  ↓
relay() 반환 → @Transactional("transactionManager") JPA TX commit
              → published=true, published_at 영속화
```

### 핵심 설계 포인트

**PESSIMISTIC_WRITE 락:**

```java
@Lock(LockModeType.PESSIMISTIC_WRITE)
@Query("SELECT o FROM OutboxEventEntity o WHERE o.published = false ORDER BY o.id ASC")
List<OutboxEventEntity> findUnpublishedWithLock(Pageable pageable);
```

다중 인스턴스 또는 스케줄 중복 실행 시 동일 레코드를 중복 발행하지 않도록 행 단위 락을 건다.

**Kafka TX 적용 이유:**

`send().get()` 방식 대신 `executeInTransaction()`을 쓰는 이유:

| 방식 | send 가시성 | 실패 시 결과 |
|---|---|---|
| `send().get()` | 즉시 visible | send 성공 + markPublished 실패 → 중복 발행 |
| `executeInTransaction()` | TX 커밋 후 visible | TX 실패 시 메시지 미노출, outbox 미발행 유지 → 재시도 |

`read_committed` 소비자는 TX 커밋 전 메시지를 볼 수 없다.
따라서 TX가 중간에 실패해도 Worker가 미완료 메시지를 처리하는 일이 없다.

<br />

## 4. 장애 시나리오

### 시나리오 1: OutboxRelay 중 앱 크래시

```
outbox_events 조회 + 락 획득
kafkaTemplate.executeInTransaction:
  ops.send() ← 여기서 크래시
→ Kafka TX abort (미전송)
→ JPA TX rollback (published=false 유지)
→ 재기동 후 다음 릴레이 주기에 재시도
```

결과: 메시지 유실 없음. 중복 없음.

### 시나리오 2: Kafka TX 커밋 성공 + JPA TX 실패

```
executeInTransaction → Kafka TX commit → 메시지 visible
relay() 반환 직전 JPA TX 실패
→ outbox_events.published = false (롤백)
→ 다음 릴레이에 동일 레코드 재조회 → 재발행
→ notification.requested 토픽에 동일 메시지 2개
```

이 시나리오에서 중복이 발생한다.
그러나 Worker의 Pillar 3 게이트(`processedRepository.existsByNotificationId()`)가 두 번째 메시지를 차단한다.

### 시나리오 3: Kafka 브로커 다운

```
executeInTransaction → Kafka TX 실패 → RuntimeException
→ relay() 메서드 전체에 예외 전파
→ @Transactional("transactionManager") rollback
→ outbox_events.published = false 유지
→ 다음 릴레이 주기에 재시도
```

결과: Kafka가 복구될 때까지 outbox_events에 레코드가 쌓인다.
복구 후 릴레이가 밀린 레코드를 배치로 처리한다.

### 시나리오 4: DB 브로커 다운

```
outboxRepository.findUnpublishedWithLock() → DB 예외
→ relay() 예외 전파 → 스케줄 1회 실패 (무시, 다음 주기에 재시도)
```

결과: DB가 복구될 때까지 릴레이가 중단되나, 메시지 유실은 없다.

<br />

## 5. 보장 수준 정리

| 관점 | 보장 수준 | 이유 |
|---|---|---|
| DB 저장과 이벤트 발행 원자성 | At-Least-Once | Kafka TX 커밋 + JPA TX 실패 시 재발행 가능 |
| Worker가 보는 메시지 | At-Least-Once (중복 감소) | executeInTransaction으로 미완료 TX 차단 |
| 외부 알림 전송 횟수 | Exactly-Once | Worker Pillar 3 + Pillar 4 조합 |

<br />

## 6. 설정

### application.yaml (Producer 앱)

```yaml
spring:
  kafka:
    producer:
      # OutboxRelay가 Kafka TX를 사용하기 위한 prefix
      transaction-id-prefix: ${APP_NOTIFICATION_OUTBOX_TX_ID_PREFIX:notification-outbox-tx-}
      acks: all
      retries: 3
      properties:
        enable.idempotence: true
        max.in.flight.requests.per.connection: 5

app:
  notification:
    outbox:
      poll-interval-ms: ${APP_NOTIFICATION_OUTBOX_POLL_INTERVAL_MS:1000}
      batch-size: ${APP_NOTIFICATION_OUTBOX_BATCH_SIZE:100}
```

### 주의: @Transactional 한정자

`transaction-id-prefix`를 설정하면 Spring Boot이 `KafkaTransactionManager` 빈을 자동으로 생성한다.
기존 `JpaTransactionManager`와 두 개가 공존하므로 `@Transactional`만 사용하면 `NoUniqueBeanDefinitionException`이 발생한다.

```java
// ❌ 잘못된 사용: TM 충돌
@Transactional
public void relay() { ... }

// ✅ 올바른 사용: JPA TM 명시
@Transactional("transactionManager")
public void relay() { ... }
```

이 규칙은 Producer 앱의 모든 `@Transactional`에 적용된다.

<br />

## 7. 관련 문서

- [비동기 아키텍처 개요](notification-architecture) — 전체 흐름, 토픽 설계, DB 스키마
- [EOS 구현 검토 및 개선 기록](notification-eos-analysis) — 5-Pillar 분석, 장애 시나리오별 보장 수준
