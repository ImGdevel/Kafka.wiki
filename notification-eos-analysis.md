# kafka-notification EOS 구현 검토

이 문서는 5-Pillar EOS 구현이 완료된 후, "진정한 EOS가 달성되었는가"를 Pillar별로 코드 수준에서 검토하고 세 가지 개선을 적용한 기록이다.

<br />

## 핵심 결론: EOS 달성 수준

| 관점 | 수준 | 설명 |
|---|---|---|
| **비즈니스 결과** | Exactly-Once | 외부 알림 전송은 중복 없이 1회만 수행됨 |
| **Kafka 토픽 메시지** | At-Least-Once (개선 전) → 거의 Exactly-Once (개선 후) | `notification.requested` 토픽에 중복 메시지가 생길 수 있음 |
| **상태 추적** | Eventually Consistent | `notification_requests` 상태는 멱등 UPDATE로 최종 일관성 보장 |

<br />

## Pillar별 상세 분석

---

### Pillar 1 — Outbox Pattern: 개선 전 허점 → 개선 후 완화

**개선 전 코드:**

```java
@Transactional
public void relay() {
    kafkaTemplate.send(topic, key, event).get(); // non-transactional send (즉시 visible)
    outbox.markPublished();                       // JPA TX 대상
}
```

**문제: send 성공 + markPublished 실패 시 중복 발행**

```
1. kafkaTemplate.send().get() 성공 → 브로커에 즉시 visible
2. outbox.markPublished() 실패 → @Transactional 롤백 → outbox.published = false
3. 다음 relay 주기에 동일 레코드 재조회 → 동일 메시지 중복 발행
```

**개선 후 코드:**

```java
@Transactional("transactionManager")
public void relay() {
    kafkaTemplate.executeInTransaction(ops -> {
        ops.send(topic, key, event);  // Kafka TX 내 전송 (TX 커밋 전 미노출)
        outbox.markPublished();
        return null;
    });
}
```

**개선 효과:**

- TX 커밋 전 메시지는 `read_committed` 소비자에게 보이지 않음
- send + markPublished가 Kafka TX 범위 내에서 실행됨
- Kafka TX 실패 시 JPA TX도 롤백 → 다음 주기에 재시도

**남은 한계:**

Kafka TX 커밋 후 JPA TX 실패 시, 아웃박스는 미발행으로 남고 메시지는 토픽에 존재한다.
이 경우 다음 relay에서 재발행되지만 Worker의 Pillar 3 게이트가 보호한다.

**순수 Kafka EOS를 위해 추가로 필요한 것:**

Producer 앱이 `read_committed` 환경에서 send + DB commit을 진정한 2PC로 묶으려면
XA 트랜잭션 또는 Transactional Outbox + `read_committed` 의 조합만으로는 한계가 있다.
실무에서는 Worker Pillar 3을 최종 방어선으로 인정하는 설계를 채택한다.

---

### Pillar 2 — Kafka TX + MANUAL ack: 올바름

**핵심 질문: ack.acknowledge() 호출 위치가 @Transactional 메서드 내부인데 트랜잭션 커밋 순서는?**

```java
@Transactional("transactionManager")  // JPA TX
public void handle(NotificationRequestedEvent event, Acknowledgment ack) {
    kafkaTemplate.send(SENT, ...)      // Kafka TX에 추가
    processedRepository.save(...)      // JPA TX에 추가
    ack.acknowledge();                 // sendOffsetsToTransaction() (Kafka TX에 offset 추가)
    // 메서드 반환 ↓
    // Spring AOP: JPA TX commit
    // Listener Container: Kafka TX commit
}
```

**실제 커밋 순서:**

```
1. ack.acknowledge() → sendOffsetsToTransaction() (Kafka TX에 offset 추가, TX 아직 열려 있음)
2. 메서드 반환 → Spring AOP @Transactional → JPA TX commit
3. Listener Container → KafkaTransactionManager → Kafka TX commit (result + offset 확정)
```

JPA TX는 Kafka TX보다 먼저 커밋된다.

- JPA TX 실패 → 예외 전파 → Kafka TX 롤백 → offset 미커밋 → 재전달 → Pillar 3 보호
- Kafka TX 실패 → DB에 processed_notifications 존재 → 재전달 시 Pillar 3 스킵

**KafkaTransactionManager 자동 연결:**

`transaction-id-prefix: notification-worker-tx-` 설정만으로 Spring Boot 3.5.9가
KafkaTransactionManager를 자동 생성하고 KafkaListenerContainerFactory에 연결한다.

**`@Transactional("transactionManager")` 명시 필수:**

JPA TM과 Kafka TM 두 개가 공존하므로 `@Transactional`만 사용하면
`NoUniqueBeanDefinitionException` 발생. 명시적 지정이 필수다.
Producer 앱에서도 `transaction-id-prefix` 추가 후 동일하게 명시 필요.

---

### Pillar 3 — 멱등 소비: 올바름

**게이트 동작:**

```java
if (processedRepository.existsByNotificationId(event.notificationId())) {
    ack.acknowledge();  // Kafka TX에 포함되어 offset 확정
    return;
}
```

**주요 장애 시나리오:**

| 시나리오 | DB 상태 | Kafka TX | 결과 |
|---|---|---|---|
| 정상 처리 | save 성공 | commit 성공 | offset 확정 |
| JPA save 성공 + Kafka TX 실패 | 레코드 존재 | offset 미커밋 | 재전달 → existsByNotificationId=true → skip |
| JPA save 실패 | 레코드 없음 | 예외 전파 → 롤백 | 재전달 → 재처리 |

`processed_notifications.notification_id`가 PK(UNIQUE)이므로 DB 레벨에서도 중복 저장이 차단된다.

---

### Pillar 4 — 멱등 전송: 개선 전 한계 → 개선 후 구조화

**개선 전 구현의 한계:**

```java
private final Set<String> sentIds = ConcurrentHashMap.newKeySet(); // JVM 메모리
```

Worker 재시작 시 `sentIds` 초기화 → 재전달 메시지에 대해 dedup 불가.

**왜 문제가 없었는가:**

Worker 재시작 후 동일 메시지 재전달 시 `processedRepository.existsByNotificationId()` = true이면
Pillar 3에서 스킵 → `sender.send()` 호출 자체가 없음 → Pillar 4는 실행조차 되지 않음.

Pillar 4의 역할: 같은 JVM 세션 내에서 일어나는 재시도(maxAttempts 루프 내)에 대한 부가적 최적화.

**개선 후 구조:**

```java
// SentNotificationStore 인터페이스 (domain 모듈)
public interface SentNotificationStore {
    boolean hasSent(String notificationId);
    void recordSent(String notificationId);
}

// DbSentNotificationStore (worker 모듈)
public boolean hasSent(String notificationId) {
    if (inMemoryCache.contains(notificationId)) return true;  // 1차: in-memory
    return repository.existsByNotificationId(notificationId); // 2차: DB
}
```

**개선 효과:**

- 구현체 교체 가능한 확장점 마련 (향후 Redis SET 기반으로 교체 가능)
- cross-restart 후에도 `processed_notifications` 기반 dedup 제공
- 비즈니스 EOS에는 영향 없음 (Pillar 3이 이미 동일 보호)

---

### Pillar 5 — 프로듀서 멱등성: 올바름

Producer 앱과 Worker 앱 모두 동일하게 설정:

```yaml
acks: all
retries: 3
properties:
  enable.idempotence: true
  max.in.flight.requests.per.connection: 5
```

- 브로커가 동일 ProducerID + sequence의 중복 배치를 탐지하여 1회만 기록
- Worker의 Kafka TX와 결합하면 result 이벤트도 exactly-once로 브로커에 기록됨
- 앱 재시작 시 ProducerID/epoch이 바뀌므로 크로스-세션 중복은 브로커 레벨에서 미보호 → Pillar 3 보완

---

## 전체 EOS 흐름

```
[HTTP POST] → @Transactional("transactionManager") { notification_requests + outbox_events }
    ← 원자적 저장

[OutboxRelay] → executeInTransaction { send + markPublished }
    ← Kafka TX 커밋 전 메시지 미노출 (개선)
    ← TX 실패 시 outbox 미발행 유지 → 재시도

[Worker Listener] → MANUAL ack + Kafka TX
    ← consume + result publish + offset을 원자 커밋

[Worker Service] → @Transactional("transactionManager") + Pillar 3 gate
    ← JPA TX commit → Kafka TX commit 순서 보장
    ← 재전달 시 existsByNotificationId 스킵

[Sandbox Sender] → SentNotificationStore (DbSentNotificationStore)
    ← in-memory + DB 기반 dedup

[NotificationResultListener] → 개선된 멱등 UPDATE (ACCEPTED 상태 가드)
    ← 재전달 시 스킵
```

---

## "완벽한 EOS"인가?

**YES — 비즈니스 결과 기준**: 외부 알림은 중복 없이 정확히 1회 전송된다.

**거의 YES — Kafka 토픽 기준 (개선 후)**: `executeInTransaction` 적용으로 중복 메시지 발생 빈도가 대폭 감소했으나, Kafka TX 커밋 + JPA TX 실패 시 재발행 가능성은 남아 있다.

**YES — 상태 추적**: `notification_requests` 상태는 ACCEPTED 가드가 적용된 멱등 UPDATE로 최종 일관성 보장.

---

## 적용된 개선 목록

| # | 대상 | 변경 내용 | 효과 |
|---|---|---|---|
| 1 | `OutboxRelay` | `send().get()` → `executeInTransaction()` | Kafka 토픽 레벨 중복 감소 |
| 1 | `application.yaml` (producer) | `transaction-id-prefix` 추가 | OutboxRelay TX 지원 |
| 1 | `@Transactional` 전체 | `("transactionManager")` 명시 | TM 충돌 해결 |
| 2 | `NotificationQueryService` | ACCEPTED 상태 가드 추가 | 불필요한 중복 UPDATE 방지 |
| 3 | `SentNotificationStore` | 인터페이스 분리 | 구현체 교체 가능한 확장점 |
| 3 | `DbSentNotificationStore` | in-memory + DB 복합 저장소 | cross-restart dedup 보완 |

관련 커밋: `improve(notification): [Pillar1 개선]`, `[Pillar2 개선]`, `[Pillar4 개선]`
